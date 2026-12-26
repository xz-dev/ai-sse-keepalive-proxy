package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/coder/websocket"
)

const (
	wsCopyBufferSize = 32 << 10
	// Only the top-level type envelope is inspected. The cap is metadata memory,
	// not a message-size limit; a large create with leading type still classifies.
	wsTypeInspectCap = 4 << 10

	defaultWSResponsesKeepaliveInterval = 25 * time.Second
)

var wsResponsesKeepaliveBody = []byte(`{"type":"keepalive"}`)

// wsRejection carries a preserved non-101 upstream handshake response so the
// caller can forward the upstream's real status/headers/body to the client
// instead of the truncated diagnostic websocket.Dial exposes. The body is
// captured synchronously inside RoundTrip (bounded) because http.Client.Do
// discards and closes any response returned alongside an error.
type wsRejection struct {
	status    string
	code      int
	header    http.Header
	body      []byte
	truncated bool
}

func (r *wsRejection) Error() string {
	return fmt.Sprintf("upstream rejected websocket upgrade: %s", r.status)
}

const wsRejectionBodyCap = 64 << 10

// wsDialTransport intercepts the upstream handshake response before
// websocket.Dial's diagnostic path can truncate the body. A non-101 response
// is read fully (bounded) into a wsRejection error so the caller can replay
// the real status/headers/body; a 101 body passes through as the hijacked
// stream the library expects.
type wsDialTransport struct {
	base     http.RoundTripper
	upgraded io.Closer // one dial; force-close a stalled cancellation handshake
}

func (t *wsDialTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	resp, err := t.base.RoundTrip(req)
	if err != nil {
		return nil, err
	}
	if resp.StatusCode == http.StatusSwitchingProtocols {
		t.upgraded = resp.Body
		return resp, nil
	}
	// Read the whole rejection body now — once we return an error the client
	// drops this response and its body is closed.
	body, readErr := io.ReadAll(io.LimitReader(resp.Body, wsRejectionBodyCap+1))
	truncated := int64(len(body)) > wsRejectionBodyCap
	if truncated {
		body = body[:wsRejectionBodyCap]
	}
	_ = resp.Body.Close()
	if readErr != nil {
		return nil, readErr
	}
	return nil, &wsRejection{
		status: resp.Status, code: resp.StatusCode,
		header: resp.Header.Clone(), body: body, truncated: truncated,
	}
}

func isWSUpgrade(r *http.Request) bool {
	return strings.EqualFold(strings.TrimSpace(r.Header.Get("Upgrade")), "websocket") &&
		headerContainsToken(r.Header.Get("Connection"), "upgrade")
}

func headerContainsToken(header, token string) bool {
	for _, part := range strings.Split(header, ",") {
		if strings.EqualFold(strings.TrimSpace(part), token) {
			return true
		}
	}
	return false
}

func headerTokens(h http.Header, name string) []string {
	var out []string
	for _, v := range h.Values(name) {
		for _, part := range strings.Split(v, ",") {
			if tok := strings.TrimSpace(part); tok != "" {
				out = append(out, tok)
			}
		}
	}
	return out
}

// Each leg negotiates these fields independently.
func removeWSHandshakeHeaders(header http.Header) {
	for _, h := range []string{
		"Sec-WebSocket-Key", "Sec-WebSocket-Version", "Sec-WebSocket-Protocol",
		"Sec-WebSocket-Extensions", "Sec-WebSocket-Accept",
	} {
		header.Del(h)
	}
}

type wsSession struct {
	id            uint64
	client        *websocket.Conn
	upstream      *websocket.Conn
	upstreamWire  io.Closer
	uploading     atomic.Bool
	clientEnd     chan relayEnd
	done          chan struct{}
	closeOnce     sync.Once
	pingAttempts  atomic.Int64
	pongConfirmed atomic.Int64
	pongMissed    atomic.Int64
	appMsgs       atomic.Int64
	appBytes      atomic.Int64
	keepaliveMsgs atomic.Int64
	lastDownWrite atomic.Int64 // unix nano of last successful client-bound write

	// responsesTurn is nil unless the operator enabled the Responses heartbeat
	// on one of the three exact Responses WS paths. downWriteMu serializes the
	// relay's downstream application messages with synthetic whole messages.
	responsesTurn *wsResponsesTurnTracker
	downWriteMu   sync.Mutex
}

var wsSessionSeq atomic.Uint64

// wsResponsesTurnTracker tracks at most one recognized Responses turn. It
// stores times and a small state machine only — never payload, history, ids,
// credentials, or a request queue. Once overlap or unclassifiable traffic makes
// the active lifecycle ambiguous, injection stays off for that socket; relaying
// is unaffected. Sequential turns on a clean socket remain eligible.
type wsResponsesTurnTracker struct {
	mu               sync.Mutex
	active           bool
	ambiguous        bool
	cancelPending    bool
	lastActivity     time.Time
	lastDownstream   time.Time
	lastTerminal     time.Time
	lastBusyTerminal time.Time
	changed          chan struct{}
}

func newWSResponsesTurnTracker() *wsResponsesTurnTracker {
	return &wsResponsesTurnTracker{changed: make(chan struct{}, 1)}
}

func (t *wsResponsesTurnTracker) signalLocked() {
	select {
	case t.changed <- struct{}{}:
	default:
	}
}

func wsResponsesTerminalEvent(typ string) bool {
	switch typ {
	case "response.completed", "response.failed", "response.incomplete", "response.cancelled":
		return true
	default:
		return false
	}
}

// clientMessage runs only after the client message was forwarded upstream
// successfully. started is when its first frame was accepted for relay.
func (t *wsResponsesTurnTracker) clientMessage(messageType websocket.MessageType, typ string, typed bool, started, forwarded time.Time) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.ambiguous {
		return
	}
	if messageType != websocket.MessageText || !typed {
		// Even an idle socket may now carry a create beyond the inspection cap.
		t.active = false
		t.ambiguous = true
		t.signalLocked()
		return
	}
	switch typ {
	case "response.create":
		if t.active || t.cancelPending || !t.lastBusyTerminal.Before(started) {
			// Overlapping creates — including one pipelined before cancellation
			// reaches a terminal boundary — are relayed but never receive synthetic
			// events: without ids or a queue the proxy cannot prove which turn a
			// later terminal ended.
			t.active = false
			t.ambiguous = true
			t.signalLocked()
			return
		}
		if !t.lastTerminal.Before(started) {
			// A fast upstream may finish while a large create is still uploading.
			// Do not resurrect that already-terminal turn at upload EOF.
			return
		}
		t.active = true
		t.lastActivity = forwarded
		if !t.lastDownstream.Before(started) {
			// If the first real event raced a large upload, silence is measured
			// from that event rather than incorrectly restarting the idle clock.
			t.lastActivity = t.lastDownstream
		}
		t.signalLocked()
	case "response.cancel":
		if t.active {
			// Cancellation ends injection immediately. It becomes a safe boundary
			// only when the upstream's terminal/error arrives; a create pipelined
			// before then is ambiguous because a later terminal cannot be attributed.
			t.active = false
			t.cancelPending = true
			t.signalLocked()
		}
	default:
		if t.active {
			t.active = false
			t.ambiguous = true
			t.signalLocked()
		}
	}
}

// Called with the downstream writer locked. A peer can start the next turn
// before Close returns, but delivery-based silence starts only after it returns.
func (t *wsResponsesTurnTracker) finishDownstream(kind websocket.MessageType, inspect *wsTypeInspector, flush func() error) error {
	typ, typed := inspect.messageType()
	terminal := kind == websocket.MessageText && typed && (typ == "error" || wsResponsesTerminalEvent(typ))
	if terminal {
		t.downstreamMessage(kind, typ, typed, time.Now())
	}
	if err := flush(); err != nil {
		return err
	}
	if !terminal {
		t.downstreamMessage(kind, typ, typed, time.Now())
	}
	return nil
}

func (t *wsResponsesTurnTracker) downstreamMessage(messageType websocket.MessageType, typ string, typed bool, at time.Time) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.ambiguous {
		return
	}
	if messageType == websocket.MessageText && typed && (typ == "error" || wsResponsesTerminalEvent(typ)) {
		t.lastTerminal = at
		if t.active || t.cancelPending {
			t.lastBusyTerminal = at
		}
		t.cancelPending = false
		if t.active {
			t.active = false
		}
		t.signalLocked()
		return
	}
	if messageType == websocket.MessageText && typed && strings.HasPrefix(typ, "response.") && typ != "response.create" && typ != "response.cancel" {
		t.lastDownstream = at
		if t.active {
			t.lastActivity = at
		}
		t.signalLocked()
		return
	}
	// This may be a terminal racing the first create's final fragment.
	t.active = false
	t.ambiguous = true
	t.signalLocked()
}

func (t *wsResponsesTurnTracker) nextDelay(now time.Time, interval time.Duration) time.Duration {
	t.mu.Lock()
	defer t.mu.Unlock()
	if !t.active {
		return interval
	}
	delay := interval - now.Sub(t.lastActivity)
	if delay < 0 {
		return 0
	}
	return delay
}

func (t *wsResponsesTurnTracker) due(now time.Time, interval time.Duration) bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.active && !now.Before(t.lastActivity.Add(interval))
}

func (t *wsResponsesTurnTracker) sent(at time.Time) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.active {
		t.lastActivity = at
	}
	t.signalLocked()
}

// wsTypeInspector keeps at most wsTypeInspectCap leading bytes from one text
// message. The cap bounds metadata inspection only; the relay continues to
// stream the rest of the message without copying it.
type wsTypeInspector struct {
	buf       []byte
	truncated bool
}

func (i *wsTypeInspector) observe(p []byte) {
	if i == nil || i.truncated {
		return
	}
	n := min(cap(i.buf)-len(i.buf), len(p))
	i.truncated = n < len(p)
	i.buf = append(i.buf, p[:n]...)
}

func (i *wsTypeInspector) messageType() (string, bool) {
	if i == nil {
		return "", false
	}
	dec := json.NewDecoder(bytes.NewReader(i.buf))
	tok, err := dec.Token()
	if err != nil {
		return "", false
	}
	delim, ok := tok.(json.Delim)
	if !ok || delim != '{' {
		return "", false
	}
	var typ string
	for dec.More() {
		tok, err = dec.Token()
		if i.truncated && (err == io.ErrUnexpectedEOF || err == io.EOF) {
			return typ, typ != ""
		}
		if err != nil {
			return "", false
		}
		key, ok := tok.(string)
		if !ok {
			return "", false
		}
		if key == "type" {
			if typ != "" || dec.Decode(&typ) != nil || typ == "" {
				return "", false
			}
			continue
		}
		var skip json.RawMessage
		if err := dec.Decode(&skip); err != nil {
			if i.truncated && (err == io.ErrUnexpectedEOF || err == io.EOF) {
				return typ, typ != ""
			}
			return "", false
		}
	}
	end, err := dec.Token()
	if i.truncated && err == io.EOF {
		return typ, typ != ""
	}
	return typ, err == nil && end == json.Delim('}') && typ != "" && len(bytes.Trim(i.buf[dec.InputOffset():], " \t\r\n")) == 0
}

// serveWebSocket terminates one client↔proxy and one proxy↔upstream WebSocket,
// relaying application messages in both directions and emitting downstream
// Pings that are independent of AI turn progress.
func (p *proxy) serveWebSocket(w http.ResponseWriter, r *http.Request) {
	if p.cfg.wsPingInterval <= 0 {
		// Feature disabled: preserve the legacy opaque tunnel.
		p.fallback.ServeHTTP(w, r)
		return
	}

	// Upstream-first admission: dial the fixed upstream with the client's
	// handshake-relevant headers before committing a 101 to the client.
	upstreamURL := joinURL(p.cfg.upstream, r.URL)
	upstreamURL.Scheme = "ws"
	upHeader := r.Header.Clone()
	removeHopHeaders(upHeader)
	removeWSHandshakeHeaders(upHeader)
	subprotocols := headerTokens(r.Header, "Sec-WebSocket-Protocol")

	// Transparent extension negotiation: offer permessage-deflate on the
	// upstream leg only when the client asked for it, and accept it on the
	// downstream leg only when the client offered it. The proxy terminates
	// compression per-leg (never copies raw compressed frames); this preserves
	// whatever the client and upstream would have negotiated end-to-end.
	clientWantsDeflate := false
	for _, tok := range headerTokens(r.Header, "Sec-WebSocket-Extensions") {
		if name, _, _ := strings.Cut(tok, ";"); strings.EqualFold(strings.TrimSpace(name), "permessage-deflate") {
			clientWantsDeflate = true
			break
		}
	}
	dialCompression := websocket.CompressionDisabled
	if clientWantsDeflate {
		dialCompression = websocket.CompressionContextTakeover
	}

	dialCtx, dialCancel := context.WithTimeout(r.Context(), p.cfg.wsHandshakeTimeout)
	defer dialCancel()
	dial := &wsDialTransport{base: p.wsTransport}
	upConn, handshake, err := websocket.Dial(dialCtx, upstreamURL.String(), &websocket.DialOptions{
		HTTPClient:      &http.Client{Transport: dial},
		HTTPHeader:      upHeader,
		Host:            p.cfg.upstream.Host,
		Subprotocols:    subprotocols,
		CompressionMode: dialCompression,
	})
	if err != nil {
		var rej *wsRejection
		if errors.As(err, &rej) {
			if rej.truncated {
				log.Printf("ws rejection body truncated at %d bytes", wsRejectionBodyCap)
			}
			copyHeader(w.Header(), rej.header)
			// Recompute Content-Length for the (possibly truncated) captured body.
			w.Header().Set("Content-Length", fmt.Sprintf("%d", len(rej.body)))
			w.WriteHeader(rej.code)
			_, _ = w.Write(rej.body)
			return
		}
		http.Error(w, "bad gateway", http.StatusBadGateway)
		return
	}
	copyHeader(w.Header(), handshake.Header)
	removeWSHandshakeHeaders(w.Header())
	w.Header().Del("Content-Length") // A 101 response has no HTTP body.
	selectedSub := upConn.Subprotocol()
	// Operator-approved: no proxy-side cap; the backend's own read limit governs.
	upConn.SetReadLimit(-1)

	var acceptSubs []string
	if selectedSub != "" {
		acceptSubs = []string{selectedSub}
	}
	acceptCompression := websocket.CompressionDisabled
	if clientWantsDeflate {
		acceptCompression = websocket.CompressionContextTakeover
	}
	clientConn, err := websocket.Accept(w, r, &websocket.AcceptOptions{
		Subprotocols:       acceptSubs,
		InsecureSkipVerify: true, // preserve transparent admission: upstream decides Origin policy
		CompressionMode:    acceptCompression,
	})
	if err != nil {
		_ = upConn.CloseNow()
		return
	}
	clientConn.SetReadLimit(-1)

	var responsesTurn *wsResponsesTurnTracker
	responsesKeepaliveInterval := defaultWSResponsesKeepaliveInterval
	if p.cfg.wsResponsesKeepalive && isResponsesWSPath(r.URL.Path) {
		if p.cfg.wsResponsesKeepaliveInterval > 0 {
			responsesKeepaliveInterval = p.cfg.wsResponsesKeepaliveInterval
		}
		responsesTurn = newWSResponsesTurnTracker()
	}

	s := &wsSession{
		id:            wsSessionSeq.Add(1),
		client:        clientConn,
		upstream:      upConn,
		upstreamWire:  dial.upgraded,
		clientEnd:     make(chan relayEnd, 1),
		done:          make(chan struct{}),
		responsesTurn: responsesTurn,
	}
	s.lastDownWrite.Store(time.Now().UnixNano())
	p.registerWS(s)
	start := time.Now()
	log.Printf("ws open id=%d path=%s subproto=%q", s.id, requestLogPath(r), selectedSub)
	defer func() {
		s.terminate()
		p.unregisterWS(s)
		log.Printf("ws close id=%d duration=%s msgs=%d bytes=%d keepalives=%d pings=%d pongs=%d missed=%d",
			s.id, time.Since(start).Round(time.Millisecond), s.appMsgs.Load(), s.appBytes.Load(),
			s.keepaliveMsgs.Load(), s.pingAttempts.Load(), s.pongConfirmed.Load(), s.pongMissed.Load())
	}()

	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		end := s.relay(clientConn, upConn) // client -> upstream
		s.clientEnd <- end                 // publish before competing for closeOnce
		s.terminateWith(end, true)
	}()
	go func() {
		defer wg.Done()
		end := s.relay(upConn, clientConn) // upstream -> client
		s.terminateWith(end, false)
	}()
	go s.heartbeat(p.cfg)
	if s.responsesTurn != nil {
		go s.responsesKeepalive(responsesKeepaliveInterval)
	}
	wg.Wait()
}

func isResponsesWSPath(path string) bool {
	switch path {
	case "/responses", "/v1/responses", "/backend-api/codex/responses":
		return true
	default:
		return false
	}
}

// relay copies messages from src to dst: one reader per leg, one writer per
// destination, streaming through a bounded buffer. Backpressure pauses
// forwarding rather than buffering whole messages. It reports how the source
// ended so the peer sees a faithful close status, not a fabricated 1000.
type relayEnd struct {
	code        websocket.StatusCode // wire close code when src ended with a close frame
	clean       bool                 // true when src ended with a close frame
	writeFailed bool                 // destination failed, source may still be readable
}

// Don't block writing a final partial read once the source has already failed.
// A legitimate last chunk may still arrive alongside message EOF.
type wsMessageReader struct {
	io.Reader
	failed  bool
	inspect *wsTypeInspector
}

func (r *wsMessageReader) Read(p []byte) (int, error) {
	n, err := r.Reader.Read(p)
	if n > 0 {
		r.inspect.observe(p[:n])
	}
	if err != nil && err != io.EOF {
		r.failed = true
		return 0, err
	}
	return n, err
}

func (s *wsSession) relay(src, dst *websocket.Conn) relayEnd {
	// No proxy-local write deadline: a blocked destination parks in Copy
	// (bounded buffer) until the peer reads, errors, or the session is
	// terminated; lifecycle belongs to the peers and cancellation.
	buf := make([]byte, wsCopyBufferSize)
	inspectBuf := make([]byte, 0, wsTypeInspectCap)
	for {
		typ, reader, err := src.Reader(context.Background())
		if err != nil {
			var ce websocket.CloseError
			if errors.As(err, &ce) {
				return relayEnd{code: ce.Code, clean: true}
			}
			return relayEnd{clean: false} // abrupt transport failure -> 1006 downstream
		}
		started := time.Now()
		var inspect *wsTypeInspector
		if s.responsesTurn != nil && typ == websocket.MessageText {
			inspectBuf = inspectBuf[:0]
			inspect = &wsTypeInspector{buf: inspectBuf}
		}
		if dst == s.upstream {
			s.uploading.Store(true)
			select {
			case <-s.done:
				return relayEnd{}
			default:
			}
		}
		lockDownstream := dst == s.client && s.responsesTurn != nil
		if lockDownstream {
			s.downWriteMu.Lock()
		}
		writer, err := dst.Writer(context.Background(), typ)
		if err != nil {
			if lockDownstream {
				s.downWriteMu.Unlock()
			}
			return relayEnd{writeFailed: true}
		}
		source := &wsMessageReader{Reader: reader, inspect: inspect}
		n, copyErr := io.CopyBuffer(writer, source, buf)
		if copyErr != nil {
			if lockDownstream {
				s.downWriteMu.Unlock()
			}
			// Never close a partial message writer: Close would send FIN.
			if source.failed {
				code := websocket.CloseStatus(copyErr)
				return relayEnd{code: code, clean: code != -1}
			}
			return relayEnd{writeFailed: true}
		}
		if lockDownstream {
			err = s.responsesTurn.finishDownstream(typ, inspect, writer.Close)
			s.downWriteMu.Unlock()
		} else {
			err = writer.Close()
		}
		if err != nil {
			return relayEnd{writeFailed: true}
		}
		if s.responsesTurn != nil && dst == s.upstream {
			messageType, typed := inspect.messageType()
			s.responsesTurn.clientMessage(typ, messageType, typed, started, time.Now())
		}
		if dst == s.upstream {
			s.uploading.Store(false)
		}
		s.appMsgs.Add(1)
		s.appBytes.Add(n)
		if dst == s.client {
			s.lastDownWrite.Store(time.Now().UnixNano())
		}
	}
}

// heartbeat emits downstream Pings on the configured interval whenever recent
// application output has not already kept the direction active. A Ping that
// returns an error is an unconfirmed probe, never by itself grounds for
// eviction; the persistent relay readers observe real transport failure.
func (s *wsSession) heartbeat(cfg config) {
	ticker := time.NewTicker(cfg.wsPingInterval)
	defer ticker.Stop()
	for {
		select {
		case <-s.done:
			return
		case <-ticker.C:
			if time.Since(time.Unix(0, s.lastDownWrite.Load())) < cfg.wsPingInterval {
				continue
			}
			s.pingAttempts.Add(1)
			ctx, cancel := context.WithTimeout(context.Background(), cfg.wsPingTimeout)
			err := s.client.Ping(ctx)
			cancel()
			if err != nil {
				s.pongMissed.Add(1)
			} else {
				s.pongConfirmed.Add(1)
			}
		}
	}
}

// responsesKeepalive emits one neutral downstream application message after
// each full interval without a real downstream Responses event. It uses one
// rearmed timer rather than a ticker, so shutdown or a terminal event cannot
// leave a backlog of stale ticks. Synthetic writes deliberately do not update
// lastDownWrite: the control Ping/Pong probe cadence remains independent.
func (s *wsSession) responsesKeepalive(interval time.Duration) {
	timer := time.NewTimer(interval)
	defer timer.Stop()
	delay := s.responsesTurn.nextDelay(time.Now(), interval)
	for {
		resetTimer(timer, delay)
		select {
		case <-s.done:
			return
		case <-s.responsesTurn.changed:
			// Recompute immediately on arm, disarm, or a real event.
		case <-timer.C:
			if !s.downWriteMu.TryLock() {
				// Drop this tick. A real message owns the writer until its final fragment.
				delay = interval
				continue
			}
			err := s.writeResponsesKeepalive(interval)
			s.downWriteMu.Unlock()
			if err != nil {
				return
			}
		}
		delay = s.responsesTurn.nextDelay(time.Now(), interval)
	}
}

func (s *wsSession) writeResponsesKeepalive(interval time.Duration) error {
	select {
	case <-s.done:
		return context.Canceled
	default:
	}
	if !s.responsesTurn.due(time.Now(), interval) {
		return nil
	}
	if err := s.client.Write(context.Background(), websocket.MessageText, wsResponsesKeepaliveBody); err != nil {
		return err
	}
	s.keepaliveMsgs.Add(1)
	s.responsesTurn.sent(time.Now())
	return nil
}

// Leave the data message unfinished. A Close control frame flushes preceding
// fragments and tells the upstream the client went away. A bare TCP drop can
// look like a complete message to older WebSocket readers (coder/websocket#578).
func (s *wsSession) cancelUpload(end relayEnd, fromClient bool) {
	// CloseNow waits for an in-progress Close, so bound it at the wire.
	force := time.AfterFunc(2*time.Second, func() { _ = s.upstreamWire.Close() })
	defer force.Stop()
	code := websocket.StatusGoingAway
	if fromClient && end.clean {
		code = end.code
	} else if !fromClient && end.writeFailed {
		// Acknowledging a client Close can fail the reverse write before
		// Reader returns its code. Wake the reader, but reserve time for
		// upstream Close if the upload is blocked writing a fragment.
		_ = s.client.CloseNow()
		select {
		case client := <-s.clientEnd:
			if client.clean {
				code = client.code
			}
		case <-time.After(time.Second):
		}
	}
	_ = s.upstream.Close(code, "")
}

// Local shutdown uses the same teardown as either relay.
func (s *wsSession) terminate() {
	s.terminateWith(relayEnd{code: websocket.StatusNormalClosure, clean: true}, false)
}

// terminateWith tears the pair down, forwarding the real close status to the
// client when the upstream ended with a close frame, or dropping the socket
// (abnormal 1006) when the upstream died on the transport.
func (s *wsSession) terminateWith(end relayEnd, fromClient bool) {
	s.closeOnce.Do(func() {
		close(s.done)
		// A client-bound write failure can win teardown while an upload is open.
		if s.uploading.Load() {
			s.cancelUpload(end, fromClient)
		} else {
			_ = s.upstream.CloseNow()
		}
		if fromClient || !end.clean {
			// Abrupt upstream failure: don't fabricate a clean close; let the
			// client observe abnormal closure.
			_ = s.client.CloseNow()
			return
		}
		// Forward the peer's real close code so a graceful upstream close stays
		// faithful. Close blocks until the close handshake completes or fails;
		// give it a bounded window then force the socket so relays can't hang on
		// a peer that never answers the close frame.
		done := make(chan struct{})
		go func() {
			_ = s.client.Close(end.code, "")
			close(done)
		}()
		select {
		case <-done:
		case <-time.After(2 * time.Second):
		}
		_ = s.client.CloseNow()
	})
}

func (p *proxy) registerWS(s *wsSession) {
	p.wsMu.Lock()
	if p.wsClosing {
		// closeAllWS already snapshotted; a session that registered after the
		// snapshot would escape termination. Terminate it inline so a shutdown
		// cannot strand a hijacked socket.
		p.wsMu.Unlock()
		s.terminate()
		return
	}
	if p.wsSessions == nil {
		p.wsSessions = make(map[*wsSession]struct{})
	}
	p.wsSessions[s] = struct{}{}
	p.wsMu.Unlock()
}

func (p *proxy) unregisterWS(s *wsSession) {
	p.wsMu.Lock()
	defer p.wsMu.Unlock()
	delete(p.wsSessions, s)
}

// closeAllWS terminates every registered WS session concurrently under the
// shared shutdown deadline. Sessions that register after the snapshot are
// caught by the wsClosing flag inside registerWS and terminated inline.
func (p *proxy) closeAllWS() {
	p.wsMu.Lock()
	p.wsClosing = true
	sessions := make([]*wsSession, 0, len(p.wsSessions))
	for s := range p.wsSessions {
		sessions = append(sessions, s)
	}
	p.wsMu.Unlock()
	var wg sync.WaitGroup
	for _, s := range sessions {
		wg.Add(1)
		go func(s *wsSession) {
			defer wg.Done()
			s.terminate()
		}(s)
	}
	wg.Wait()
}
