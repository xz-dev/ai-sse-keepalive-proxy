package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"log"
	"mime"
	"net"
	"net/http"
	"net/http/httputil"
	"net/url"
	"os"
	"os/signal"
	"path"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"
)

const (
	defaultMaxBody  = 16 << 20
	maxSSEEventSize = 64 << 10
)

type config struct {
	upstream              *url.URL
	listen                string
	wait                  time.Duration
	idle                  time.Duration
	maxBody               int64
	requireNoDefaultRoute bool
	wsPingInterval        time.Duration
	wsPingTimeout         time.Duration
	wsHandshakeTimeout    time.Duration
	wsResponsesKeepalive  bool
	// Deployment fixes this at 25s; tests may substitute a scaled duration.
	wsResponsesKeepaliveInterval time.Duration
}

type proxy struct {
	cfg         config
	fallback    *httputil.ReverseProxy
	decodeSlots chan struct{}
	client      *http.Client
	wsTransport *http.Transport
	wsMu        sync.Mutex
	wsSessions  map[*wsSession]struct{}
	wsClosing   bool
}

type streamKind int

const (
	streamNone streamKind = iota
	streamResponses
	streamChat
	streamMessages
)

func main() {
	if len(os.Args) == 2 && os.Args[1] == "healthcheck" {
		if err := healthcheck(os.Getenv("LISTEN_ADDR")); err != nil {
			log.Print(err)
			os.Exit(1)
		}
		return
	}
	cfg, err := loadConfig()
	if err != nil {
		log.Fatal(err)
	}
	p := newProxy(cfg)
	if cfg.requireNoDefaultRoute {
		if err := waitForNoDefaultRoute(os.DirFS("/proc/net"), 5*time.Second); err != nil {
			log.Fatal(err)
		}
	}
	srv := &http.Server{
		Addr:              cfg.listen,
		Handler:           logging(p),
		ReadHeaderTimeout: 10 * time.Second,
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	listener, err := net.Listen("tcp", cfg.listen)
	if err != nil {
		log.Fatal(err)
	}
	log.Printf("listening on %s", listener.Addr())
	if err := serve(ctx, srv, listener, 10*time.Second, p.closeAllWS); err != nil {
		log.Fatal(err)
	}
}

func serve(ctx context.Context, srv *http.Server, listener net.Listener, shutdownTimeout time.Duration, closeWS func()) error {
	result := make(chan error, 1)
	go func() { result <- srv.Serve(listener) }()

	select {
	case err := <-result:
		if errors.Is(err, http.ErrServerClosed) {
			return nil
		}
		return err
	case <-ctx.Done():
	}

	// Tear down hijacked WS sessions before the HTTP drain — srv.Shutdown does
	// not wait for hijacked connections. closeAllWS terminates all registered
	// sessions concurrently under their own close grace and joins them before
	// returning, so it is synchronous here and bounded by each session's grace,
	// not serialized across N sessions.
	if closeWS != nil {
		closeWS()
	}
	shutdownCtx, cancel := context.WithTimeout(context.Background(), shutdownTimeout)
	err := srv.Shutdown(shutdownCtx)
	cancel()
	if err != nil {
		_ = srv.Close()
	}
	serveErr := <-result
	if err != nil && !errors.Is(err, context.DeadlineExceeded) {
		return err
	}
	if serveErr != nil && !errors.Is(serveErr, http.ErrServerClosed) {
		return serveErr
	}
	return nil
}

func healthcheck(listen string) error {
	if listen == "" {
		listen = ":8080"
	}
	if !strings.Contains(listen, ":") {
		listen = ":" + listen
	}
	_, port, err := net.SplitHostPort(listen)
	if err != nil || port == "" {
		return fmt.Errorf("invalid LISTEN_ADDR %q", listen)
	}
	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.Proxy = nil
	client := &http.Client{Timeout: 2 * time.Second, Transport: transport}
	resp, err := client.Get("http://127.0.0.1:" + port + "/healthz")
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("healthcheck returned %s", resp.Status)
	}
	return nil
}

func loadConfig() (config, error) {
	raw := os.Getenv("UPSTREAM_URL")
	if raw == "" {
		return config{}, errors.New("UPSTREAM_URL is required")
	}
	u, err := url.Parse(raw)
	if err != nil || u.Scheme != "http" || u.Host == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" {
		return config{}, errors.New("UPSTREAM_URL must be a plain http URL without userinfo, query, or fragment")
	}
	wait, err := envDuration("HEADER_WAIT", 2*time.Second)
	if err != nil {
		return config{}, err
	}
	idle, err := envDuration("IDLE_INTERVAL", 15*time.Second)
	if err != nil {
		return config{}, err
	}
	maxBody, err := envPositiveInt("MAX_INSPECT_BODY_BYTES", defaultMaxBody)
	if err != nil {
		return config{}, err
	}
	listen := os.Getenv("LISTEN_ADDR")
	if listen == "" {
		listen = ":8080"
	}
	requireNoDefaultRoute, err := envBool("REQUIRE_NO_DEFAULT_ROUTE", false)
	if err != nil {
		return config{}, err
	}
	wsPingInterval, err := envDurationAllowZero("WS_PING_INTERVAL", 0)
	if err != nil {
		return config{}, err
	}
	wsPingTimeout, err := envDuration("WS_PING_TIMEOUT", 5*time.Second)
	if err != nil {
		return config{}, err
	}
	wsHandshakeTimeout, err := envDuration("WS_HANDSHAKE_TIMEOUT", 10*time.Second)
	if err != nil {
		return config{}, err
	}
	wsResponsesKeepalive, err := envBool("WS_RESPONSES_KEEPALIVE", false)
	if err != nil {
		return config{}, err
	}
	if wsPingInterval > 0 && wsPingTimeout >= wsPingInterval {
		return config{}, errors.New("WS_PING_TIMEOUT must be less than WS_PING_INTERVAL")
	}
	return config{
		upstream: u, listen: listen, wait: wait, idle: idle, maxBody: maxBody,
		requireNoDefaultRoute: requireNoDefaultRoute,
		wsPingInterval:        wsPingInterval, wsPingTimeout: wsPingTimeout,
		wsHandshakeTimeout:   wsHandshakeTimeout,
		wsResponsesKeepalive: wsResponsesKeepalive, wsResponsesKeepaliveInterval: defaultWSResponsesKeepaliveInterval,
	}, nil
}

func envDurationAllowZero(name string, fallback time.Duration) (time.Duration, error) {
	raw := os.Getenv(name)
	if raw == "" {
		return fallback, nil
	}
	d, err := time.ParseDuration(raw)
	if err != nil || d < 0 {
		return 0, fmt.Errorf("%s must be a non-negative Go duration", name)
	}
	return d, nil
}

func envBool(name string, fallback bool) (bool, error) {
	raw := os.Getenv(name)
	if raw == "" {
		return fallback, nil
	}
	value, err := strconv.ParseBool(raw)
	if err != nil {
		return false, fmt.Errorf("%s must be true or false", name)
	}
	return value, nil
}

func waitForNoDefaultRoute(fsys fs.FS, timeout time.Duration) error {
	deadline := time.Now().Add(timeout)
	for {
		v4, err4 := fs.ReadFile(fsys, "route")
		v6, err6 := fs.ReadFile(fsys, "ipv6_route")
		if err4 == nil && err6 == nil && !hasDefaultRoute(v4, v6) {
			return nil
		}
		if time.Now().After(deadline) {
			return errors.New("default-route isolation check failed")
		}
		time.Sleep(50 * time.Millisecond)
	}
}

func hasDefaultRoute(v4, v6 []byte) bool {
	for _, line := range strings.Split(string(v4), "\n") {
		fields := strings.Fields(line)
		if len(fields) >= 8 && fields[1] == "00000000" && fields[7] == "00000000" && fields[3] != "0000" {
			return true
		}
	}
	for _, line := range strings.Split(string(v6), "\n") {
		fields := strings.Fields(line)
		if len(fields) >= 10 && fields[0] == strings.Repeat("0", 32) && fields[1] == "00" && fields[9] != "lo" {
			return true
		}
	}
	return false
}

func envDuration(name string, fallback time.Duration) (time.Duration, error) {
	raw := os.Getenv(name)
	if raw == "" {
		return fallback, nil
	}
	d, err := time.ParseDuration(raw)
	if err != nil || d <= 0 {
		return 0, fmt.Errorf("%s must be a positive Go duration", name)
	}
	return d, nil
}

func envPositiveInt(name string, fallback int64) (int64, error) {
	raw := os.Getenv(name)
	if raw == "" {
		return fallback, nil
	}
	n, err := strconv.ParseInt(raw, 10, 64)
	if err != nil || n <= 0 {
		return 0, fmt.Errorf("%s must be a positive integer", name)
	}
	return n, nil
}

func newProxy(cfg config) *proxy {
	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.Proxy = nil
	transport.DisableCompression = true
	rp := &httputil.ReverseProxy{
		Transport: transport,
		Rewrite: func(pr *httputil.ProxyRequest) {
			pr.SetURL(cfg.upstream)
			pr.Out.Host = cfg.upstream.Host
			for _, h := range []string{"Forwarded", "X-Forwarded-For", "X-Forwarded-Host", "X-Forwarded-Proto"} {
				pr.Out.Header[h] = append([]string(nil), pr.In.Header.Values(h)...)
			}
		},
	}
	client := &http.Client{
		Transport: transport,
		CheckRedirect: func(*http.Request, []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}
	return &proxy{cfg: cfg, fallback: rp, client: client, wsTransport: transport, decodeSlots: make(chan struct{}, 2)}
}

type inspectMode int

const (
	modePassThrough inspectMode = iota
	modeStream
	modeNonStream
)

func (p *proxy) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.URL.Path == "/healthz" {
		w.Header().Set("Content-Type", "text/plain; charset=utf-8")
		w.WriteHeader(http.StatusOK)
		_, _ = io.WriteString(w, "ok\n")
		return
	}
	if streamsResponsesUpload(r) {
		rejection, inspectable := p.prepareCompressedUpload(w, r)
		if rejection != 0 {
			rejectUpload(w, rejection)
			return
		}
		if inspectable {
			p.serveResponsesUpload(w, r)
			return
		}
		p.servePassThrough(w, r)
		return
	}
	kind, body, mode, rejection := p.inspect(w, r)
	if rejection != 0 {
		rejectUpload(w, rejection)
		return
	}
	if mode == modePassThrough && isWSUpgrade(r) {
		p.serveWebSocket(w, r)
		return
	}
	switch mode {
	case modeStream:
		r.Body = io.NopCloser(bytes.NewReader(body))
		p.serveStream(w, r, kind)
	case modeNonStream:
		p.serveNonStream(w, r)
	default:
		p.servePassThrough(w, r)
	}
}

func streamsResponsesUpload(r *http.Request) bool {
	return kindFor(r.Method, r.URL.Path) == streamResponses && !isWSUpgrade(r) && r.Body != nil && isJSON(r.Header.Get("Content-Type"))
}

func (p *proxy) servePassThrough(w http.ResponseWriter, r *http.Request) {
	if decoded, ok := r.Body.(*decodedRequestBody); ok {
		// ReverseProxy must not close the decoder before an early response is relayed.
		defer decoded.Close()
		r.Body = io.NopCloser(decoded)
		if r.ProtoMajor == 1 {
			if err := http.NewResponseController(w).EnableFullDuplex(); err != nil && !errors.Is(err, http.ErrNotSupported) {
				w.WriteHeader(http.StatusBadGateway)
				return
			}
		}
		relay := *p.fallback
		relay.Transport = decoded.transport(p.wsTransport)
		relay.ErrorHandler = uploadProxyError
		relay.ServeHTTP(w, r)
		return
	}
	p.fallback.ServeHTTP(w, r)
}

func (p *proxy) inspect(w http.ResponseWriter, r *http.Request) (streamKind, []byte, inspectMode, int) {
	kind := kindFor(r.Method, r.URL.Path)
	if kind == streamNone || r.Body == nil || !isJSON(r.Header.Get("Content-Type")) {
		return streamNone, nil, modePassThrough, 0
	}
	if kind == streamResponses && !isWSUpgrade(r) {
		rejection, inspectable := p.prepareCompressedUpload(w, r)
		if rejection != 0 {
			return streamNone, nil, modePassThrough, rejection
		}
		if !inspectable {
			return streamNone, nil, modePassThrough, 0
		}
	}
	decoded, compressed := r.Body.(*decodedRequestBody)
	body, err := io.ReadAll(io.LimitReader(r.Body, p.cfg.maxBody+1))
	if err != nil && compressed {
		_ = r.Body.Close()
		return streamNone, nil, modePassThrough, compressedUploadErrorStatus(err)
	}
	if err != nil || int64(len(body)) > p.cfg.maxBody {
		if compressed {
			decoded.prefix = bytes.NewReader(body)
			return streamNone, nil, modePassThrough, 0
		}
		r.Body = struct {
			io.Reader
			io.Closer
		}{io.MultiReader(bytes.NewReader(body), r.Body), r.Body}
		return streamNone, nil, modePassThrough, 0
	}
	_ = r.Body.Close()
	r.Body = io.NopCloser(bytes.NewReader(body))
	// A zero length would make ReverseProxy drop Body and permit POST retries.
	if compressed && len(body) > 0 {
		r.ContentLength = int64(len(body))
	}
	var envelope struct {
		Stream     *bool           `json:"stream"`
		Background json.RawMessage `json:"background"`
	}
	if json.Unmarshal(body, &envelope) != nil {
		return streamNone, nil, modePassThrough, 0
	}
	if envelope.Stream != nil && *envelope.Stream {
		// Background responses carry the standard resume contract: an early
		// 200 or a synthetic heartbeat frame would consume the client's
		// cursor before the real task exists (design D7). Only an exact JSON
		// boolean true opts in; other values keep foreground behavior.
		if kind == streamResponses && string(bytes.TrimSpace(envelope.Background)) == "true" {
			return streamNone, nil, modePassThrough, 0
		}
		return kind, body, modeStream, 0
	}
	return kind, body, modeNonStream, 0
}

type uploadInspection struct {
	mode  inspectMode
	err   error
	early bool
}

// maxUploadPrimerBytes is a fixed startup window, not an eligibility prefix.
// It preserves small-upload compressed validation while keeping large uploads
// streaming; no classification is made until JSON EOF.
const maxUploadPrimerBytes = 4 << 10

type uploadPrimer struct {
	prefix     []byte
	scanner    jsonUploadScanner
	inspection *uploadInspection
}

func primeUpload(body io.Reader, limit int64) uploadPrimer {
	buf := make([]byte, 0, int(limit))
	var primer uploadPrimer
	for int64(len(buf)) < limit {
		n, err := body.Read(buf[len(buf):cap(buf)])
		if n > 0 {
			if !primer.scanner.invalid {
				primer.scanner.Write(buf[len(buf) : len(buf)+n])
			}
			buf = buf[:len(buf)+n]
		}
		if err == nil {
			continue
		}
		mode := modePassThrough
		if errors.Is(err, io.EOF) {
			mode = primer.scanner.finish()
		}
		primer.inspection = &uploadInspection{mode: mode, err: err}
		break
	}
	primer.prefix = buf
	return primer
}

// inspectingUploadBody validates the plaintext upload as the transport streams
// it upstream. It deliberately keeps only fixed-size JSON parser state.
type inspectingUploadBody struct {
	prefix  []byte
	body    io.ReadCloser
	scanner jsonUploadScanner
	done    chan uploadInspection
	once    sync.Once
}

func newInspectingUploadBody(body io.ReadCloser, primer uploadPrimer) *inspectingUploadBody {
	return &inspectingUploadBody{prefix: primer.prefix, body: body, scanner: primer.scanner, done: make(chan uploadInspection, 1)}
}

func (b *inspectingUploadBody) Read(p []byte) (int, error) {
	if len(b.prefix) != 0 {
		n := copy(p, b.prefix)
		b.prefix = b.prefix[n:]
		return n, nil
	}
	n, err := b.body.Read(p)
	if n > 0 && !b.scanner.invalid {
		b.scanner.Write(p[:n])
	}
	if err != nil {
		mode := modePassThrough
		if errors.Is(err, io.EOF) {
			mode = b.scanner.finish()
		}
		b.once.Do(func() { b.done <- uploadInspection{mode: mode, err: err} })
	}
	return n, err
}

func (b *inspectingUploadBody) Close() error {
	return b.body.Close()
}

// serveResponsesUpload starts large upstream POSTs after only a fixed-size
// primer, scans the same plaintext bytes that the transport consumes, and
// chooses the heartbeat mode only when the complete JSON document is validated.
func (p *proxy) serveResponsesUpload(w http.ResponseWriter, r *http.Request) {
	if r.ProtoMajor == 1 {
		if err := http.NewResponseController(w).EnableFullDuplex(); err != nil && !errors.Is(err, http.ErrNotSupported) {
			w.WriteHeader(http.StatusBadGateway)
			return
		}
	}
	primerLimit := min(maxUploadPrimerBytes, p.cfg.maxBody+1)
	if primerLimit < 1 {
		primerLimit = maxUploadPrimerBytes
	}
	_, compressed := r.Body.(*decodedRequestBody)
	primer := primeUpload(r.Body, primerLimit)
	if primer.inspection != nil {
		_ = r.Body.Close()
		inspection := *primer.inspection
		if inspection.err != nil && !errors.Is(inspection.err, io.EOF) {
			writeUpstreamError(w, inspection.err)
			return
		}
		req := p.newUpstreamRequest(r)
		req.Body = io.NopCloser(bytes.NewReader(primer.prefix))
		if compressed && len(primer.prefix) > 0 {
			req.ContentLength = int64(len(primer.prefix))
		}
		result := p.startUpstream(req)
		p.serveInspectedResponsesUpload(w, r, result, inspection)
		return
	}

	req := p.newUpstreamRequest(r)
	inspecting := newInspectingUploadBody(req.Body, primer)
	req.Body = io.NopCloser(inspecting)
	client := p.client
	if decoded, ok := r.Body.(*decodedRequestBody); ok {
		decodedClient := *p.client
		decodedClient.Transport = decoded.transport(p.wsTransport)
		client = &decodedClient
	}
	result := startUpstream(client, req, inspecting)
	defer inspecting.Close()
	select {
	case inspection := <-inspecting.done:
		if inspection.early && r.ProtoMajor == 1 {
			// After relaying the response, unblock the transport's pending upload read before Close drains it.
			defer func() { _ = http.NewResponseController(w).SetReadDeadline(time.Now()) }()
		}
		p.serveInspectedResponsesUpload(w, r, result, inspection)
	case <-r.Context().Done():
		drainResult(result)
	}
}

func (p *proxy) serveInspectedResponsesUpload(w http.ResponseWriter, r *http.Request, result chan upstreamResult, inspection uploadInspection) {
	var upload *uploadError
	if errors.As(inspection.err, &upload) {
		drainResult(result)
		writeUpstreamError(w, inspection.err)
		return
	}
	switch inspection.mode {
	case modeStream:
		p.serveStreamResult(w, r, streamResponses, result)
	case modeNonStream:
		p.serveNonStreamResult(w, r, result)
	default:
		p.relayTransparentResult(w, r, result)
	}
}

func (p *proxy) relayTransparentResult(w http.ResponseWriter, r *http.Request, result <-chan upstreamResult) {
	select {
	case got := <-result:
		p.relayUpstreamResult(w, got)
	case <-r.Context().Done():
		drainResult(result)
	}
}

func (p *proxy) relayUpstreamResult(w http.ResponseWriter, got upstreamResult) {
	if got.err != nil {
		writeUpstreamError(w, got.err)
		return
	}
	if got.response == nil {
		http.Error(w, "bad gateway", http.StatusBadGateway)
		return
	}
	defer got.response.Body.Close()
	copyHeader(w.Header(), got.response.Header)
	w.WriteHeader(got.response.StatusCode)
	if err := http.NewResponseController(w).Flush(); err != nil && !errors.Is(err, http.ErrNotSupported) {
		panic(http.ErrAbortHandler)
	}
	if _, err := io.Copy(flushResponseWriter{w}, got.response.Body); err != nil {
		panic(http.ErrAbortHandler)
	}
}

type flushResponseWriter struct{ http.ResponseWriter }

func (w flushResponseWriter) Write(p []byte) (int, error) {
	n, err := w.ResponseWriter.Write(p)
	if f, ok := w.ResponseWriter.(http.Flusher); ok {
		f.Flush()
	}
	return n, err
}

func writeUpstreamError(w http.ResponseWriter, err error) {
	var upload *uploadError
	if errors.As(err, &upload) {
		rejectUpload(w, compressedUploadErrorStatus(upload))
		return
	}
	w.WriteHeader(http.StatusBadGateway)
}

func kindFor(method, path string) streamKind {
	if method != http.MethodPost {
		return streamNone
	}
	switch path {
	case "/v1/responses", "/responses", "/backend-api/codex/responses":
		return streamResponses
	case "/v1/chat/completions":
		return streamChat
	case "/v1/messages", "/antigravity/v1/messages":
		return streamMessages
	default:
		return streamNone
	}
}

func isJSON(contentType string) bool {
	mediaType, _, err := mime.ParseMediaType(contentType)
	return err == nil && (mediaType == "application/json" || strings.HasSuffix(mediaType, "+json"))
}

type upstreamResult struct {
	response *http.Response
	err      error
}

func (p *proxy) newUpstreamRequest(r *http.Request) *http.Request {
	req := r.Clone(r.Context())
	req.URL = joinURL(p.cfg.upstream, r.URL)
	req.Host = p.cfg.upstream.Host
	req.RequestURI = ""
	req.Header = r.Header.Clone()
	removeHopHeaders(req.Header)
	req.Header.Set("Accept-Encoding", "identity")
	req.GetBody = nil
	return req
}

func startUpstream(client *http.Client, req *http.Request, inspecting *inspectingUploadBody) chan upstreamResult {
	result := make(chan upstreamResult, 1)
	go func() {
		resp, err := client.Do(req)
		if inspecting != nil {
			// Publish whichever happened first, even if the handler wakes after both events.
			inspecting.once.Do(func() { inspecting.done <- uploadInspection{mode: modePassThrough, early: true} })
		}
		result <- upstreamResult{resp, err}
	}()
	return result
}

func (p *proxy) startUpstream(req *http.Request) chan upstreamResult {
	return startUpstream(p.client, req, nil)
}

func (p *proxy) serveStream(w http.ResponseWriter, r *http.Request, kind streamKind) {
	result := p.startUpstream(p.newUpstreamRequest(r))
	p.serveStreamResult(w, r, kind, result)
}

func (p *proxy) serveStreamResult(w http.ResponseWriter, r *http.Request, kind streamKind, result chan upstreamResult) {
	timer := time.NewTimer(p.cfg.wait)
	defer timer.Stop()
	select {
	case got := <-result:
		p.handleBeforeThreshold(w, r, kind, got, timer)
	case <-timer.C:
		select {
		case got := <-result:
			p.handleAtThreshold(w, r, kind, got)
		default:
			p.handleAfterThreshold(w, r, kind, result)
		}
	case <-r.Context().Done():
		drainResult(result)
	}
}

// serveNonStream proxies a non-streaming completion while keeping the
// downstream connection warm with 103 Early Hints interim responses whenever
// the upstream stays silent longer than cfg.idle. Interim 1xx frames are the
// only protocol-legal bytes a server may emit before a final non-stream
// response; NGINX 1.29.0+ can forward 103 with early_hints enabled. Other
// intermediaries may consume it (cloudflared 2026.9.3 does), so end-to-end
// forwarding and deadline behavior must be verified separately.
// Clients speaking HTTP/1.0 get plain passthrough because 1xx is undefined
// there.
func (p *proxy) serveNonStream(w http.ResponseWriter, r *http.Request) {
	result := p.startUpstream(p.newUpstreamRequest(r))
	p.serveNonStreamResult(w, r, result)
}

func (p *proxy) serveNonStreamResult(w http.ResponseWriter, r *http.Request, result chan upstreamResult) {
	heartbeat := time.NewTicker(p.cfg.idle)
	defer heartbeat.Stop()
	canInterim := r.ProtoAtLeast(1, 1)
	for {
		select {
		case got := <-result:
			if got.err != nil {
				http.Error(w, "bad gateway", http.StatusBadGateway)
				return
			}
			defer got.response.Body.Close()
			copyHeader(w.Header(), got.response.Header)
			w.WriteHeader(got.response.StatusCode)
			_, _ = io.Copy(w, got.response.Body)
			return
		case <-heartbeat.C:
			if !canInterim {
				continue
			}
			// WriteHeader(1xx) flushes the server's buffered writer itself;
			// a manual Flush would latch a final 200 instead.
			w.WriteHeader(http.StatusEarlyHints)
		case <-r.Context().Done():
			drainResult(result)
			return
		}
	}
}

func drainResult(result <-chan upstreamResult) {
	go func() {
		got := <-result
		if got.response != nil {
			got.response.Body.Close()
		}
	}()
}

func (p *proxy) handleBeforeThreshold(w http.ResponseWriter, r *http.Request, kind streamKind, got upstreamResult, timer *time.Timer) {
	if got.err != nil {
		http.Error(w, "bad gateway", http.StatusBadGateway)
		return
	}
	defer got.response.Body.Close()
	if !validSSE(got.response) {
		copyHeader(w.Header(), got.response.Header)
		w.WriteHeader(got.response.StatusCode)
		_, _ = io.Copy(w, got.response.Body)
		return
	}

	reads := streamReads(r.Context(), got.response.Body)
	p.handleBeforeThresholdReads(w, r, kind, reads, newTerminalDetector(kind), got.response, timer)
}

func (p *proxy) handleAtThreshold(w http.ResponseWriter, r *http.Request, kind streamKind, got upstreamResult) {
	if got.err != nil {
		http.Error(w, "bad gateway", http.StatusBadGateway)
		return
	}
	defer got.response.Body.Close()
	if !validSSE(got.response) {
		copyHeader(w.Header(), got.response.Header)
		w.WriteHeader(got.response.StatusCode)
		_, _ = io.Copy(w, got.response.Body)
		return
	}

	reads := streamReads(r.Context(), got.response.Body)
	detector := newTerminalDetector(kind)
	select {
	case rr := <-reads:
		p.handleInitialRead(w, r, kind, reads, detector, got.response, rr)
	default:
		p.openSlow(w, detector)
		p.copySSEAfter(w, r, kind, reads, p.cfg.idle, detector)
	}
}

func (p *proxy) handleBeforeThresholdReads(w http.ResponseWriter, r *http.Request, kind streamKind, reads <-chan readResult, detector *terminalDetector, resp *http.Response, timer *time.Timer) {
	select {
	case rr := <-reads:
		p.handleInitialRead(w, r, kind, reads, detector, resp, rr)
	case <-timer.C:
		select {
		case rr := <-reads:
			p.handleInitialRead(w, r, kind, reads, detector, resp, rr)
		default:
			p.openSlow(w, detector)
			p.copySSEAfter(w, r, kind, reads, p.cfg.idle, detector)
		}
	case <-r.Context().Done():
	}
}

func (p *proxy) handleInitialRead(w http.ResponseWriter, r *http.Request, kind streamKind, reads <-chan readResult, detector *terminalDetector, resp *http.Response, rr readResult) {
	copyHeader(w.Header(), resp.Header)
	w.Header().Del("Content-Length")
	w.WriteHeader(resp.StatusCode)
	if detector.forward(w, r, rr) {
		p.copySSEAfter(w, r, kind, reads, p.cfg.idle, detector)
	}
}

func (p *proxy) openSlow(w http.ResponseWriter, detector *terminalDetector) {
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("X-Accel-Buffering", "no")
	w.WriteHeader(http.StatusOK)
	detector.prefixed = true
	writeFrame(w, keepaliveFrame(detector.kind))
}

func (p *proxy) handleAfterThreshold(w http.ResponseWriter, r *http.Request, kind streamKind, result <-chan upstreamResult) {
	detector := newTerminalDetector(kind)
	p.openSlow(w, detector)
	lastWrite := time.Now()
	timer := time.NewTimer(p.cfg.idle)
	defer timer.Stop()
	var errorFrames <-chan []byte
	for {
		select {
		case got := <-result:
			result = nil // The upstream response arrives only once.
			if got.err != nil {
				writeFrame(w, errorFrame(kind))
				return
			}
			defer got.response.Body.Close()
			if !validSSE(got.response) {
				// Reading an error body must not block the downstream writer's
				// heartbeat or cancellation handling. The buffered result lets
				// the reader finish even if the client disconnects first.
				frames := make(chan []byte, 1)
				errorFrames = frames
				go func() { frames <- clientErrorFrame(kind, got.response) }()
				continue
			}
			remaining := p.cfg.idle - time.Since(lastWrite)
			p.copySSEAfter(w, r, kind, streamReads(r.Context(), got.response.Body), remaining, detector)
			return
		case frame := <-errorFrames:
			if frame == nil {
				frame = errorFrame(kind)
			}
			writeFrame(w, frame)
			return
		case <-timer.C:
			if !writeFrame(w, keepaliveFrame(kind)) {
				return
			}
			lastWrite = time.Now()
			timer.Reset(p.cfg.idle)
		case <-r.Context().Done():
			if result != nil {
				drainResult(result)
			}
			return
		}
	}
}

func validSSE(resp *http.Response) bool {
	mediaType, _, err := mime.ParseMediaType(resp.Header.Get("Content-Type"))
	encoding := strings.TrimSpace(resp.Header.Get("Content-Encoding"))
	return err == nil && resp.StatusCode >= 200 && resp.StatusCode < 300 && mediaType == "text/event-stream" && (encoding == "" || strings.EqualFold(encoding, "identity"))
}

type readResult struct {
	data []byte
	err  error
}

type terminalDetector struct {
	kind     streamKind
	buffer   []byte
	terminal bool
	started  bool // Resolved the upstream Responses preamble.
	prefixed bool // A heartbeat preceded the upstream bytes.
	// Responses keeps only data values in buffer. Comments never consume the payload budget.
	pending  bool // A non-comment field since the last blank line.
	afterCR  bool
	field    int  // Matched bytes of "data:", or -1 for another field.
	lostData bool // The current payload exceeded the detection limit.
}

func newTerminalDetector(kind streamKind) *terminalDetector {
	return &terminalDetector{kind: kind}
}

func (d *terminalDetector) Write(chunk []byte) {
	if d.terminal || len(chunk) == 0 {
		return
	}
	if d.kind == streamResponses {
		d.writeResponses(chunk)
		return
	}
	if len(d.buffer)+len(chunk) > maxSSEEventSize {
		d.buffer = d.buffer[:0]
		if len(chunk) > maxSSEEventSize {
			chunk = chunk[len(chunk)-maxSSEEventSize:]
		}
	}
	d.buffer = append(d.buffer, chunk...)
	for {
		end, size := sseEventEnd(d.buffer)
		if end < 0 {
			return
		}
		event := d.buffer[:end]
		d.buffer = d.buffer[end+size:]
		if isTerminalEvent(d.kind, event) {
			d.terminal = true
			d.buffer = nil
			return
		}
	}
}

func sseEventEnd(data []byte) (int, int) {
	lf := bytes.Index(data, []byte("\n\n"))
	cr := bytes.Index(data, []byte("\r\r"))
	crlf := bytes.Index(data, []byte("\r\n\r\n"))
	end, size := -1, 0
	for _, candidate := range []struct {
		end  int
		size int
	}{{lf, 2}, {cr, 2}, {crlf, 4}} {
		if candidate.end >= 0 && (end < 0 || candidate.end < end) {
			end, size = candidate.end, candidate.size
		}
	}
	return end, size
}

func (d *terminalDetector) canHeartbeat() bool {
	if d.terminal || d.pending || d.field != 0 {
		return false
	}
	if d.kind == streamResponses && !d.started {
		// A possible BOM is safe only if we have not forwarded it.
		return d.prefixed || len(d.buffer) == 0
	}
	return true
}

func (d *terminalDetector) forward(w http.ResponseWriter, r *http.Request, rr readResult) bool {
	data := rr.data
	if d.kind == streamResponses && !d.started {
		// After a startup comment, a BOM would become part of the first SSE field name.
		bom := []byte("\ufeff")
		if len(d.buffer) != 0 {
			data = append(d.buffer, data...)
			d.buffer = nil
		}
		if rr.err == nil && len(data) < len(bom) && bytes.HasPrefix(bom, data) {
			d.buffer = data
			return d.prefixed || len(rr.data) == 0 || writeFrame(w, rr.data)
		}
		d.started = true
		data = bytes.TrimPrefix(data, bom)
		if d.prefixed {
			rr.data = data
		}
	}
	d.Write(data)
	if len(rr.data) > 0 && !writeFrame(w, rr.data) {
		return false
	}
	if rr.err == nil {
		return true
	}
	if !errors.Is(rr.err, io.EOF) && r.Context().Err() == nil && !d.terminal {
		frame := errorFrame(d.kind)
		if d.kind == streamResponses && (d.pending || d.field != 0) {
			// Only a known JSON whitespace prefix can safely precede the error payload.
			if d.lostData || len(bytes.Trim(d.buffer, " \t\r\n")) != 0 {
				panic(http.ErrAbortHandler)
			}
			// Reset an unfinished event name without dispatching an empty event to SDKs.
			prefix := "event:\n"
			if d.field != 0 || d.afterCR {
				prefix = "\n" + prefix
			}
			frame = append([]byte(prefix), frame...)
		}
		writeFrame(w, frame)
	}
	return false
}

func (d *terminalDetector) writeResponses(chunk []byte) {
	const field = "data:"
	for _, b := range chunk {
		if d.afterCR && b == '\n' {
			d.afterCR = false
			continue
		}
		d.afterCR = b == '\r'
		if b == '\r' || b == '\n' {
			if d.field == 0 {
				if len(d.buffer) != 0 && !d.lostData && isTerminalResponse(d.buffer) {
					d.terminal = true
					d.buffer = nil
					return
				}
				d.buffer = d.buffer[:0]
				d.pending, d.lostData = false, false
			} else if d.field == len("data") {
				d.appendResponseByte('\n') // A bare data field has an empty value.
			}
			d.field = 0
			continue
		}
		if d.field == 0 && b != ':' {
			d.pending = true
		}
		if d.field < 0 {
			continue
		}
		if d.field < len(field) {
			if b != field[d.field] {
				d.field = -1
				continue
			}
			d.field++
			if d.field == len(field) {
				// Separate data lines; the first LF is harmless JSON whitespace.
				d.appendResponseByte('\n')
			}
			continue
		}
		d.appendResponseByte(b)
	}
}

func (d *terminalDetector) appendResponseByte(b byte) {
	if len(d.buffer) == maxSSEEventSize {
		d.lostData = true
		return
	}
	d.buffer = append(d.buffer, b)
}

func isTerminalResponse(payload []byte) bool {
	var event struct {
		Type string `json:"type"`
	}
	if json.Unmarshal(payload, &event) != nil {
		return false
	}
	return event.Type == "error" || event.Type == "response.completed" || event.Type == "response.failed" || event.Type == "response.incomplete"
}

func isTerminalEvent(kind streamKind, raw []byte) bool {
	var eventName string
	var dataLines []string
	normalized := strings.ReplaceAll(strings.ReplaceAll(string(raw), "\r\n", "\n"), "\r", "\n")
	for _, line := range strings.Split(normalized, "\n") {
		if strings.HasPrefix(line, "event:") {
			eventName = strings.TrimSpace(strings.TrimPrefix(line, "event:"))
		}
		if strings.HasPrefix(line, "data:") {
			dataLines = append(dataLines, strings.TrimSpace(strings.TrimPrefix(line, "data:")))
		}
	}
	payload := strings.Join(dataLines, "\n")
	switch kind {
	case streamChat:
		if payload == "[DONE]" {
			return true
		}
		var event struct {
			Error json.RawMessage `json:"error"`
		}
		return json.Unmarshal([]byte(payload), &event) == nil && len(event.Error) > 0 && string(event.Error) != "null"
	case streamResponses:
		return isTerminalResponse([]byte(payload))
	case streamMessages:
		if eventName == "error" || eventName == "message_stop" {
			return true
		}
		var event struct {
			Type string `json:"type"`
		}
		return json.Unmarshal([]byte(payload), &event) == nil && (event.Type == "error" || event.Type == "message_stop")
	default:
		return false
	}
}

func streamReads(ctx context.Context, body io.Reader) <-chan readResult {
	reads := make(chan readResult, 1)
	go func() {
		buf := make([]byte, 32<<10)
		for {
			n, err := body.Read(buf)
			chunk := append([]byte(nil), buf[:n]...)
			select {
			case reads <- readResult{chunk, err}:
			case <-ctx.Done():
				return
			}
			if err != nil {
				return
			}
		}
	}()
	return reads
}

func (p *proxy) copySSEAfter(w http.ResponseWriter, r *http.Request, kind streamKind, reads <-chan readResult, firstIdle time.Duration, detector *terminalDetector) {
	if firstIdle <= 0 {
		firstIdle = time.Nanosecond
	}
	timer := time.NewTimer(firstIdle)
	defer timer.Stop()
	for {
		select {
		case rr := <-reads:
			if !detector.forward(w, r, rr) {
				return
			}
			resetTimer(timer, p.cfg.idle)
		case <-timer.C:
			select {
			case rr := <-reads:
				if !detector.forward(w, r, rr) {
					return
				}
			default:
				if detector.canHeartbeat() {
					if !detector.started {
						detector.prefixed = true
					}
					if !writeFrame(w, keepaliveFrame(kind)) {
						return
					}
				}
			}
			resetTimer(timer, p.cfg.idle)
		case <-r.Context().Done():
			return
		}
	}
}

func writeFrame(w http.ResponseWriter, data []byte) bool {
	if _, err := w.Write(data); err != nil {
		return false
	}
	if f, ok := w.(http.Flusher); ok {
		f.Flush()
	}
	return true
}

func keepaliveFrame(kind streamKind) []byte {
	switch kind {
	case streamResponses, streamChat:
		// SSE comment frame: protocol-level keepalive, invisible to data consumers
		// (a Responses business event here would invent response state)
		return []byte(": keepalive\n\n")
	case streamMessages:
		return []byte("event: ping\ndata: {\"type\":\"ping\"}\n\n")
	default:
		return nil
	}
}

func errorFrame(kind streamKind) []byte {
	switch kind {
	case streamResponses:
		return []byte("data: {\"type\":\"error\",\"code\":null,\"message\":\"Upstream stream failed before completion.\",\"param\":null}\n\n")
	case streamChat:
		return []byte("data: {\"error\":{\"message\":\"Upstream stream failed before completion.\",\"type\":\"stream_error\"}}\n\n")
	case streamMessages:
		return []byte("event: error\ndata: {\"type\":\"error\",\"error\":{\"type\":\"api_error\",\"message\":\"Upstream stream failed before completion.\"}}\n\n")
	default:
		return nil
	}
}

// passthroughStatuses are the approved late-error disclosure boundary:
// sub2api's client-error passthrough set, plus 429 for quota/rate limits.
// 401/403 stay hidden because they describe gateway-internal credentials.
var passthroughStatuses = map[int]bool{400: true, 404: true, 409: true, 422: true, 429: true}

const maxErrorBodyBytes = 64 << 10

// clientErrorFrame extracts only message and optional string code/type from a
// complete, bounded JSON error. Everything else keeps the generic frame.
func clientErrorFrame(kind streamKind, resp *http.Response) []byte {
	encoding := strings.TrimSpace(resp.Header.Get("Content-Encoding"))
	if !passthroughStatuses[resp.StatusCode] || !isJSON(resp.Header.Get("Content-Type")) ||
		(encoding != "" && !strings.EqualFold(encoding, "identity")) || resp.ContentLength > maxErrorBodyBytes {
		return nil
	}
	// Read one extra byte so an artificial LimitReader EOF cannot turn a
	// truncated prefix into an apparently complete JSON document.
	body, err := io.ReadAll(io.LimitReader(resp.Body, maxErrorBodyBytes+1))
	if err != nil || len(body) > maxErrorBodyBytes {
		return nil
	}
	var env map[string]json.RawMessage
	if json.Unmarshal(body, &env) != nil {
		return nil
	}
	var details map[string]json.RawMessage
	_ = json.Unmarshal(env["error"], &details)
	var message, errType, upstreamCode string
	_ = json.Unmarshal(details["message"], &message)
	if message == "" {
		_ = json.Unmarshal(env["message"], &message)
	}
	if message == "" {
		return nil
	}
	_ = json.Unmarshal(details["type"], &errType)
	_ = json.Unmarshal(details["code"], &upstreamCode)
	code := fmt.Sprintf("http_%d", resp.StatusCode)
	if upstreamCode != "" {
		code = upstreamCode
	}
	if errType == "" {
		errType = "invalid_request_error"
	}
	// Structs (not maps) keep field order identical to errorFrame's shapes.
	var event any
	switch kind {
	case streamResponses:
		event = struct {
			Type    string  `json:"type"`
			Code    string  `json:"code"`
			Message string  `json:"message"`
			Param   *string `json:"param"`
		}{"error", code, message, nil}
	case streamChat:
		type chatError struct {
			Message string `json:"message"`
			Type    string `json:"type"`
			Code    string `json:"code"`
		}
		event = struct {
			Error chatError `json:"error"`
		}{chatError{message, errType, code}}
	case streamMessages:
		type messagesError struct {
			Type    string `json:"type"`
			Message string `json:"message"`
		}
		event = struct {
			Type  string        `json:"type"`
			Error messagesError `json:"error"`
		}{"error", messagesError{errType, message}}
	default:
		return nil
	}
	data, err := json.Marshal(event)
	if err != nil {
		return nil
	}
	if kind == streamMessages {
		return []byte("event: error\ndata: " + string(data) + "\n\n")
	}
	return []byte("data: " + string(data) + "\n\n")
}

func resetTimer(timer *time.Timer, d time.Duration) {
	if !timer.Stop() {
		select {
		case <-timer.C:
		default:
		}
	}
	timer.Reset(d)
}

func joinURL(base, request *url.URL) *url.URL {
	out := *request
	out.Scheme = base.Scheme
	out.Host = base.Host
	if base.Path != "" && base.Path != "/" {
		out.Path = strings.TrimRight(base.Path, "/") + "/" + strings.TrimLeft(request.Path, "/")
		out.RawPath = ""
	}
	return &out
}

func removeHopHeaders(h http.Header) {
	for _, name := range headerTokens(h, "Connection") {
		h.Del(name)
	}
	for _, name := range []string{"Connection", "Proxy-Connection", "Keep-Alive", "Proxy-Authenticate", "Proxy-Authorization", "Te", "Trailer", "Transfer-Encoding", "Upgrade"} {
		h.Del(name)
	}
}

func copyHeader(dst, src http.Header) {
	clean := src.Clone()
	removeHopHeaders(clean)
	for k, values := range clean {
		dst[k] = append([]string(nil), values...)
	}
}

type logWriter struct {
	http.ResponseWriter
	status int
}

func (w *logWriter) WriteHeader(status int) {
	if w.status == 0 {
		w.status = status
	}
	w.ResponseWriter.WriteHeader(status)
}

func (w *logWriter) Write(p []byte) (int, error) {
	if w.status == 0 {
		w.status = http.StatusOK
	}
	return w.ResponseWriter.Write(p)
}

func (w *logWriter) Flush() { _ = http.NewResponseController(w.ResponseWriter).Flush() }

func (w *logWriter) Hijack() (net.Conn, *bufio.ReadWriter, error) {
	return http.NewResponseController(w.ResponseWriter).Hijack()
}

func (w *logWriter) Unwrap() http.ResponseWriter { return w.ResponseWriter }

func requestLogPath(r *http.Request) string {
	// URL.Path is already decoded. Never echo a partial ID split by an escaped slash.
	base, tail, found := strings.Cut(r.URL.Path, "/responses/")
	if found && tail != "" {
		route := path.Clean(base + "/responses")
		switch route {
		case "/responses", "/v1/responses", "/backend-api/codex/responses":
			if r.Method == http.MethodPost && (tail == "compact" || tail == "input_tokens") {
				return route + "/" + tail
			}
			if strings.HasSuffix(strings.TrimRight(tail, "/"), "/cancel") {
				return route + "/[redacted]/cancel"
			}
			return route + "/[redacted]"
		}
	}
	return r.URL.EscapedPath()
}

func logging(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		lw := &logWriter{ResponseWriter: w}
		next.ServeHTTP(lw, r)
		status := lw.status
		if status == 0 {
			status = http.StatusOK
		}
		log.Printf("method=%s path=%s status=%d duration=%s", r.Method, requestLogPath(r), status, time.Since(start).Round(time.Millisecond))
	})
}
