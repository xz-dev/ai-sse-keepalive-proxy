package main

import (
	"bufio"
	"bytes"
	"compress/gzip"
	"compress/zlib"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"os/exec"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/fstest"
	"testing/synctest"
	"time"

	"github.com/andybalholm/brotli"
	"github.com/klauspost/compress/zstd"
)

func testProxy(t *testing.T, upstream http.Handler, wait, idle time.Duration, maxBody int64) (*httptest.Server, *httptest.Server) {
	t.Helper()
	up := httptest.NewServer(upstream)
	u, err := url.Parse(up.URL)
	if err != nil {
		t.Fatal(err)
	}
	p := httptest.NewServer(newProxy(config{upstream: u, wait: wait, idle: idle, maxBody: maxBody}))
	t.Cleanup(p.Close)
	t.Cleanup(up.Close)
	return p, up
}

func request(t *testing.T, client *http.Client, method, target, contentType, body string) *http.Response {
	t.Helper()
	req, err := http.NewRequest(method, target, strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	if contentType != "" {
		req.Header.Set("Content-Type", contentType)
	}
	resp, err := client.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	return resp
}

func readAll(t *testing.T, resp *http.Response) string {
	t.Helper()
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatal(err)
	}
	return string(body)
}

func TestEligibleClientIsFixedUpstream(t *testing.T) {
	var proxyHits atomic.Int32
	poisonedProxy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		proxyHits.Add(1)
		http.Error(w, "proxy used", http.StatusBadGateway)
	}))
	defer poisonedProxy.Close()
	t.Setenv("HTTP_PROXY", poisonedProxy.URL)
	t.Setenv("HTTPS_PROXY", poisonedProxy.URL)
	t.Setenv("NO_PROXY", "")

	var upstreamHits atomic.Int32
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		upstreamHits.Add(1)
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = io.WriteString(w, "data: ok\n\n")
	}))
	defer upstream.Close()
	u, _ := url.Parse(upstream.URL)
	p := newProxy(config{upstream: u, wait: time.Second, idle: time.Second, maxBody: defaultMaxBody})
	transport, ok := p.client.Transport.(*http.Transport)
	if !ok || transport.Proxy != nil || !transport.DisableCompression {
		t.Fatalf("transport=%T proxyDisabled=%v disableCompression=%v", p.client.Transport, transport.Proxy == nil, transport.DisableCompression)
	}
	fallbackTransport, ok := p.fallback.Transport.(*http.Transport)
	if !ok || fallbackTransport.Proxy != nil || !fallbackTransport.DisableCompression {
		t.Fatalf("fallback transport=%T proxyDisabled=%v disableCompression=%v", p.fallback.Transport, fallbackTransport.Proxy == nil, fallbackTransport.DisableCompression)
	}
	front := httptest.NewServer(p)
	defer front.Close()

	resp := request(t, http.DefaultClient, http.MethodPost, front.URL+"/v1/responses", "application/json", `{"stream":true}`)
	if resp.StatusCode != http.StatusOK || readAll(t, resp) != "data: ok\n\n" {
		t.Fatal("eligible request failed")
	}
	if upstreamHits.Load() != 1 || proxyHits.Load() != 0 {
		t.Fatalf("upstream hits=%d proxy hits=%d", upstreamHits.Load(), proxyHits.Load())
	}
}

func TestEligibleRedirectIsReturnedWithoutFollowing(t *testing.T) {
	var targetHits atomic.Int32
	target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		targetHits.Add(1)
		w.WriteHeader(http.StatusNoContent)
	}))
	defer target.Close()

	p, _ := testProxy(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Location", target.URL+"/escaped")
		w.Header().Set("X-Redirect", "kept")
		w.WriteHeader(http.StatusTemporaryRedirect)
		_, _ = io.WriteString(w, "redirect body")
	}), time.Second, time.Second, defaultMaxBody)
	client := *http.DefaultClient
	client.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	resp := request(t, &client, http.MethodPost, p.URL+"/v1/responses", "application/json", `{"stream":true}`)
	if resp.StatusCode != http.StatusTemporaryRedirect || resp.Header.Get("X-Redirect") != "kept" || readAll(t, resp) != "redirect body" {
		t.Fatal("redirect response not preserved")
	}
	if targetHits.Load() != 0 {
		t.Fatalf("redirect target hits=%d", targetHits.Load())
	}
}

func TestNonStreamHeartbeatKeepsConnectionWarm(t *testing.T) {
	release := make(chan struct{})
	p, _ := testProxy(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		<-release
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"ok":true}`)
	}), 50*time.Millisecond, 80*time.Millisecond, defaultMaxBody)

	addr := strings.TrimPrefix(p.URL, "http://")
	conn, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	body := `{"stream":false}`
	_, _ = fmt.Fprintf(conn, "POST /v1/chat/completions HTTP/1.1\r\nHost: %s\r\nContent-Type: application/json\r\nContent-Length: %d\r\nConnection: close\r\n\r\n%s", addr, len(body), body)

	go func() {
		time.Sleep(200 * time.Millisecond)
		close(release)
	}()
	_ = conn.SetReadDeadline(time.Now().Add(3 * time.Second))
	raw, err := io.ReadAll(conn)
	if err != nil {
		t.Fatal(err)
	}
	text := string(raw)
	if got := strings.Count(text, "HTTP/1.1 103 Early Hints"); got < 2 {
		t.Fatalf("interim 103 heartbeats = %d, want >=2; raw=%q", got, text)
	}
	if !strings.Contains(text, "HTTP/1.1 200 OK") || !strings.HasSuffix(text, `{"ok":true}`) {
		t.Fatalf("final response missing or corrupted: %q", text)
	}
	if strings.Index(text, "103 Early Hints") > strings.Index(text, "200 OK") {
		t.Fatalf("interim arrived after final: %q", text)
	}
}

func TestNonStreamTransparentAndFixedUpstream(t *testing.T) {
	body := `{"stream":false,"value":"exact"}`
	var upstreamHost string
	p, up := testProxy(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		got, _ := io.ReadAll(r.Body)
		if string(got) != body {
			t.Errorf("body = %q", got)
		}
		if r.Host != upstreamHost {
			t.Errorf("host = %q, want %q", r.Host, upstreamHost)
		}
		if r.Header.Get("Authorization") != "Bearer kept" || r.Header.Get("X-Request-ID") != "req-1" {
			t.Errorf("forwarded headers missing: %v", r.Header)
		}
		w.Header().Set("X-Upstream", "yes")
		w.WriteHeader(http.StatusTeapot)
		_, _ = io.WriteString(w, "unchanged")
	}), 50*time.Millisecond, 30*time.Millisecond, defaultMaxBody)
	u, _ := url.Parse(up.URL)
	upstreamHost = u.Host

	req, _ := http.NewRequest(http.MethodPost, p.URL+"/v1/chat/completions", strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer kept")
	req.Header.Set("X-Request-ID", "req-1")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	if resp.StatusCode != http.StatusTeapot || resp.Header.Get("X-Upstream") != "yes" || readAll(t, resp) != "unchanged" {
		t.Fatalf("response not transparent: status=%d headers=%v", resp.StatusCode, resp.Header)
	}
}

func TestFastSSEIdleAndFrequentData(t *testing.T) {
	t.Run("idle heartbeat and real data", func(t *testing.T) {
		p, _ := testProxy(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "text/event-stream")
			_, _ = io.WriteString(w, "data: first\n\n")
			w.(http.Flusher).Flush()
			time.Sleep(35 * time.Millisecond)
			_, _ = io.WriteString(w, "data: last\n\n")
		}), 100*time.Millisecond, 15*time.Millisecond, defaultMaxBody)
		resp := request(t, http.DefaultClient, http.MethodPost, p.URL+"/v1/responses", "application/json", `{"stream":true}`)
		body := readAll(t, resp)
		middle := strings.TrimSuffix(strings.TrimPrefix(body, "data: first\n\n"), "data: last\n\n")
		if resp.StatusCode != 200 || !strings.HasPrefix(body, "data: first\n\n") || !strings.HasSuffix(body, "data: last\n\n") || middle == "" || strings.ReplaceAll(middle, ": keepalive\n\n", "") != "" {
			t.Fatalf("unexpected stream: %q", body)
		}
	})

	t.Run("frequent data suppresses heartbeat", func(t *testing.T) {
		for _, path := range []string{"/v1/chat/completions", "/v1/responses"} {
			t.Run(path, func(t *testing.T) {
				p, _ := testProxy(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					w.Header().Set("Content-Type", "text/event-stream")
					for i := range 5 {
						fmt.Fprintf(w, "data: %d\n\n", i)
						w.(http.Flusher).Flush()
						time.Sleep(5 * time.Millisecond)
					}
				}), 100*time.Millisecond, 20*time.Millisecond, defaultMaxBody)
				resp := request(t, http.DefaultClient, http.MethodPost, p.URL+path, "application/json", `{"stream":true}`)
				body := readAll(t, resp)
				if body != "data: 0\n\ndata: 1\n\ndata: 2\n\ndata: 3\n\ndata: 4\n\n" {
					t.Fatalf("heartbeat emitted during active stream: %q", body)
				}
			})
		}
	})
}

func TestImmediateHeadersDelayedFirstBodyStartsNearThreshold(t *testing.T) {
	wait := 25 * time.Millisecond
	p, _ := testProxy(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(http.StatusOK)
		w.(http.Flusher).Flush()
		time.Sleep(80 * time.Millisecond)
		_, _ = io.WriteString(w, "data: real\n\n")
	}), wait, time.Second, defaultMaxBody)

	start := time.Now()
	resp := request(t, http.DefaultClient, http.MethodPost, p.URL+"/v1/responses", "application/json", `{"stream":true}`)
	reader := bufio.NewReader(resp.Body)
	first, err := reader.ReadString('\n')
	if err != nil {
		t.Fatal(err)
	}
	elapsed := time.Since(start)
	resp.Body.Close()
	if first != ": keepalive\n" || elapsed < wait/2 || elapsed > 70*time.Millisecond {
		t.Fatalf("first=%q elapsed=%s", first, elapsed)
	}
}

func TestSlowStartupAllShapes(t *testing.T) {
	cases := []struct {
		path string
		want string
	}{
		{"/v1/responses", `: keepalive`},
		{"/responses", `: keepalive`},
		{"/backend-api/codex/responses", `: keepalive`},
		{"/v1/chat/completions", `: keepalive`},
		{"/v1/messages", "event: ping\ndata: {\"type\":\"ping\"}"},
		{"/antigravity/v1/messages", "event: ping\ndata: {\"type\":\"ping\"}"},
	}
	for _, tc := range cases {
		t.Run(tc.path, func(t *testing.T) {
			p, _ := testProxy(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				time.Sleep(35 * time.Millisecond)
				w.Header().Set("Content-Type", "text/event-stream")
				_, _ = io.WriteString(w, "data: real\n\n")
			}), 10*time.Millisecond, time.Second, defaultMaxBody)
			resp := request(t, http.DefaultClient, http.MethodPost, p.URL+tc.path, "application/json", `{"stream":true}`)
			body := readAll(t, resp)
			if resp.StatusCode != 200 || body != tc.want+"\n\ndata: real\n\n" {
				t.Fatalf("status=%d body=%q", resp.StatusCode, body)
			}
		})
	}
}

// readFrame returns one complete SSE frame including its blank-line terminator.
func readFrame(t *testing.T, r *bufio.Reader) string {
	t.Helper()
	var frame strings.Builder
	for {
		line, err := r.ReadString('\n')
		frame.WriteString(line)
		if err != nil {
			t.Fatalf("frame=%q err=%v", frame.String(), err)
		}
		if line == "\n" {
			return frame.String()
		}
	}
}

// Responses heartbeats are transport-only SSE comments: flushed promptly at
// the startup threshold and on each idle interval, never a fabricated
// Responses business event, and never altering the real events' bytes/order.
func TestResponsesHeartbeatsAreComments(t *testing.T) {
	const (
		heartbeat = ": keepalive\n\n"
		created   = "event: response.created\ndata: {\"type\":\"response.created\",\"response\":{\"id\":\"resp_1\"}}\n\n"
		completed = "event: response.completed\ndata: {\"type\":\"response.completed\",\"response\":{\"id\":\"resp_1\"}}\n\n"
		wait      = 25 * time.Millisecond
	)
	for _, path := range []string{"/v1/responses", "/responses", "/backend-api/codex/responses"} {
		for _, headersFirst := range []bool{false, true} {
			name := path + " delayed headers"
			if headersFirst {
				name = path + " immediate headers delayed first body"
			}
			t.Run(name, func(t *testing.T) {
				release := make(chan struct{})
				p, _ := testProxy(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					// Consuming the body lets the server notice cancellation while silent.
					_, _ = io.Copy(io.Discard, r.Body)
					w.Header().Set("Content-Type", "text/event-stream")
					if headersFirst {
						w.WriteHeader(http.StatusOK)
						w.(http.Flusher).Flush()
					}
					select {
					case <-release:
					case <-r.Context().Done():
						return
					}
					_, _ = io.WriteString(w, created+completed)
				}), wait, time.Second, defaultMaxBody)
				start := time.Now()
				resp := request(t, http.DefaultClient, http.MethodPost, p.URL+path, "application/json", `{"stream":true}`)
				defer resp.Body.Close()
				reader := bufio.NewReader(resp.Body)
				first := readFrame(t, reader)
				elapsed := time.Since(start)
				if resp.StatusCode != 200 || resp.Header.Get("Content-Type") != "text/event-stream" || first != heartbeat || elapsed < wait/2 || elapsed > wait+200*time.Millisecond {
					t.Fatalf("status=%d first=%q want %q elapsed=%s", resp.StatusCode, first, heartbeat, elapsed)
				}
				close(release)
				rest, err := io.ReadAll(reader)
				if err != nil || string(rest) != created+completed {
					t.Fatalf("rest=%q err=%v", rest, err)
				}
			})
		}
		t.Run(path+" post-creation idle", func(t *testing.T) {
			release := make(chan struct{})
			p, _ := testProxy(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "text/event-stream")
				_, _ = io.WriteString(w, created)
				w.(http.Flusher).Flush()
				select {
				case <-release:
				case <-r.Context().Done():
					return
				}
				_, _ = io.WriteString(w, completed)
			}), time.Second, 10*time.Millisecond, defaultMaxBody)
			resp := request(t, http.DefaultClient, http.MethodPost, p.URL+path, "application/json", `{"stream":true}`)
			defer resp.Body.Close()
			reader := bufio.NewReader(resp.Body)
			if got := readFrame(t, reader); got != created {
				t.Fatalf("first frame=%q want %q", got, created)
			}
			for range 3 {
				if got := readFrame(t, reader); got != heartbeat {
					t.Fatalf("idle frame=%q want %q", got, heartbeat)
				}
			}
			close(release)
			rest, err := io.ReadAll(reader)
			tail := string(rest)
			for strings.HasPrefix(tail, heartbeat) {
				tail = strings.TrimPrefix(tail, heartbeat)
			}
			if err != nil || tail != completed {
				t.Fatalf("rest=%q err=%v", rest, err)
			}
		})
	}
}

func TestSlowUpstreamFailuresAreGenericInBand(t *testing.T) {
	for _, tc := range []struct {
		name        string
		path        string
		contentType string
		status      int
		want        string
	}{
		{"status", "/v1/responses", "text/event-stream", 503, `"type":"error"`},
		{"non-sse", "/v1/messages", "application/json", 200, "event: error"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p, _ := testProxy(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				time.Sleep(25 * time.Millisecond)
				w.Header().Set("Content-Type", tc.contentType)
				w.WriteHeader(tc.status)
				_, _ = io.WriteString(w, "SECRET UPSTREAM DETAIL")
			}), 5*time.Millisecond, time.Second, defaultMaxBody)
			resp := request(t, http.DefaultClient, http.MethodPost, p.URL+tc.path, "application/json", `{"stream":true}`)
			body := readAll(t, resp)
			if resp.StatusCode != 200 || !strings.Contains(body, tc.want) || strings.Contains(body, "SECRET") {
				t.Fatalf("status=%d body=%q", resp.StatusCode, body)
			}
		})
	}
}

func TestSlowUpstreamClientErrorsCarryRealReasonInBand(t *testing.T) {
	const reason = "You have insufficient credits to make this request."
	for _, tc := range []struct {
		name   string
		path   string
		status int
		body   string
		want   string
	}{
		{"responses 400 openai shape", "/v1/responses", 400,
			`{"error":{"message":"` + reason + `","type":"invalid_request_error","code":"insufficient_quota"}}`,
			`data: {"type":"error","code":"insufficient_quota","message":"` + reason + `","param":null}` + "\n\n"},
		{"responses 429 top-level message", "/v1/responses", 429,
			`{"message":"` + reason + `"}`,
			`data: {"type":"error","code":"http_429","message":"` + reason + `","param":null}` + "\n\n"},
		{"chat 404", "/v1/chat/completions", 404,
			`{"error":{"message":"` + reason + `","type":"not_found_error"}}`,
			`data: {"error":{"message":"` + reason + `","type":"not_found_error","code":"http_404"}}` + "\n\n"},
		{"messages 422 anthropic shape", "/v1/messages", 422,
			`{"type":"error","error":{"type":"invalid_request_error","message":"` + reason + `"}}`,
			"event: error\ndata: " + `{"type":"error","error":{"type":"invalid_request_error","message":"` + reason + `"}}` + "\n\n"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p, _ := testProxy(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				time.Sleep(25 * time.Millisecond)
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(tc.status)
				_, _ = io.WriteString(w, tc.body)
			}), 5*time.Millisecond, time.Second, defaultMaxBody)
			resp := request(t, http.DefaultClient, http.MethodPost, p.URL+tc.path, "application/json", `{"stream":true}`)
			body := readAll(t, resp)
			if resp.StatusCode != 200 || !strings.HasSuffix(body, tc.want) {
				t.Fatalf("status=%d body=%q\nwant suffix %q", resp.StatusCode, body, tc.want)
			}
		})
	}
}

func TestSlowUpstreamInternalErrorsStayGeneric(t *testing.T) {
	for _, tc := range []struct {
		name        string
		status      int
		contentType string
		body        string
	}{
		{"401 credential", 401, "application/json", `{"error":{"message":"SECRET bad key"}}`},
		{"403 credential", 403, "application/json", `{"error":{"message":"SECRET forbidden"}}`},
		{"500 upstream", 500, "application/json", `{"error":{"message":"SECRET internal"}}`},
		{"400 non-json", 400, "text/plain", "SECRET plain"},
		{"400 json without message", 400, "application/json", `{"error":{"code":"SECRET"}}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p, _ := testProxy(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				time.Sleep(25 * time.Millisecond)
				w.Header().Set("Content-Type", tc.contentType)
				w.WriteHeader(tc.status)
				_, _ = io.WriteString(w, tc.body)
			}), 5*time.Millisecond, time.Second, defaultMaxBody)
			resp := request(t, http.DefaultClient, http.MethodPost, p.URL+"/v1/responses", "application/json", `{"stream":true}`)
			body := readAll(t, resp)
			if resp.StatusCode != 200 || !strings.HasSuffix(body, string(errorFrame(streamResponses))) || strings.Contains(body, "SECRET") {
				t.Fatalf("status=%d body=%q", resp.StatusCode, body)
			}
		})
	}
}

func TestLateClientErrorBodyKeepsHeartbeatsAndCancels(t *testing.T) {
	releaseHeaders := make(chan struct{})
	releaseBody := make(chan struct{})
	headersReady := make(chan struct{})
	cancelled := make(chan struct{})
	p, _ := testProxy(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		<-releaseHeaders
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(400)
		w.(http.Flusher).Flush()
		close(headersReady)
		select {
		case <-releaseBody:
			_, _ = io.WriteString(w, `{"message":"late reason"}`)
		case <-r.Context().Done():
			close(cancelled)
		}
	}), 5*time.Millisecond, 10*time.Millisecond, defaultMaxBody)
	defer close(releaseBody)
	resp := request(t, http.DefaultClient, http.MethodPost, p.URL+"/v1/responses", "application/json", `{"stream":true}`)
	defer resp.Body.Close()
	frames := make(chan string, 32)
	go func() {
		defer close(frames)
		scanner := bufio.NewScanner(resp.Body)
		for scanner.Scan() {
			if scanner.Text() != "" {
				frames <- scanner.Text()
			}
		}
	}()
	<-frames // Startup frame commits HTTP 200 before upstream headers.
	close(releaseHeaders)
	<-headersReady
	deadline := time.NewTimer(250 * time.Millisecond)
	defer deadline.Stop()
	for count := 0; count < 3; {
		select {
		case frame, ok := <-frames:
			if !ok || frame != ": keepalive" {
				t.Fatalf("unexpected frame while error body stalled: %q", frame)
			}
			count++
		case <-deadline.C:
			t.Fatal("SSE heartbeats stopped while reading late error body")
		}
	}
	_ = resp.Body.Close()
	select {
	case <-cancelled:
	case <-time.After(time.Second):
		t.Fatal("client cancellation did not cancel the upstream body read")
	}
}

func TestLateClientErrorBodyValidation(t *testing.T) {
	prefix := `{"message":"visible reason"}`
	padded := prefix + strings.Repeat(" ", maxErrorBodyBytes-len(prefix))
	for _, tc := range []struct {
		name     string
		body     string
		encoding string
		want     bool
	}{
		{"exact cap", padded, "", true},
		{"overflow after valid prefix", padded + "NOT JSON", "", false},
		{"top-level message and string error", `{"message":"visible reason","error":"description"}`, "", true},
		{"nested message and numeric type", `{"error":{"message":"visible reason","type":123,"code":{}}}`, "", true},
		{"nested message and numeric top-level message", `{"message":123,"error":{"message":"visible reason"}}`, "", true},
		{"compressed response not decoded", prefix, "gzip", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			resp := &http.Response{StatusCode: 409, Header: http.Header{"Content-Type": {"application/json"}}, Body: io.NopCloser(strings.NewReader(tc.body)), ContentLength: -1}
			resp.Header.Set("Content-Encoding", tc.encoding)
			frame := clientErrorFrame(streamResponses, resp)
			if got := strings.Contains(string(frame), `"message":"visible reason"`); got != tc.want {
				t.Fatalf("message exposed=%v, want=%v", got, tc.want)
			}
		})
	}
}

func TestLateClientErrorIncompleteBodyStaysGeneric(t *testing.T) {
	prefix := `{"message":"must not be exposed"}`
	body := prefix + strings.Repeat(" ", maxErrorBodyBytes-len(prefix))
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("Content-Length", fmt.Sprint(maxErrorBodyBytes+100))
		w.WriteHeader(400)
		_, _ = io.WriteString(w, body)
	}))
	defer upstream.Close()
	resp := request(t, http.DefaultClient, http.MethodGet, upstream.URL, "", "")
	defer resp.Body.Close()
	if frame := clientErrorFrame(streamResponses, resp); frame != nil {
		t.Fatalf("incomplete response exposed details: %q", frame)
	}
}

func TestFastInvalidResponsePreserved(t *testing.T) {
	p, _ := testProxy(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("X-Reason", "kept")
		w.WriteHeader(429)
		_, _ = io.WriteString(w, `{"detail":"normal path"}`)
	}), 100*time.Millisecond, time.Second, defaultMaxBody)
	resp := request(t, http.DefaultClient, http.MethodPost, p.URL+"/v1/responses", "application/json", `{"stream":true}`)
	if resp.StatusCode != 429 || resp.Header.Get("X-Reason") != "kept" || readAll(t, resp) != `{"detail":"normal path"}` {
		t.Fatal("fast invalid response not preserved")
	}
}

func TestServeWaitsForActiveHandler(t *testing.T) {
	started := make(chan struct{})
	release := make(chan struct{})
	srv := &http.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		close(started)
		<-release
		_, _ = io.WriteString(w, "done")
	})}
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- serve(ctx, srv, listener, time.Second, nil) }()

	response := make(chan *http.Response, 1)
	go func() {
		resp, _ := http.Get("http://" + listener.Addr().String())
		response <- resp
	}()
	select {
	case <-started:
	case <-time.After(time.Second):
		t.Fatal("handler did not start")
	}
	cancel()
	select {
	case err := <-done:
		t.Fatalf("serve returned while handler blocked: %v", err)
	case <-time.After(30 * time.Millisecond):
	}
	close(release)
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(time.Second):
		t.Fatal("serve did not finish after handler release")
	}
	resp := <-response
	if resp == nil || readAll(t, resp) != "done" {
		t.Fatal("active response did not finish")
	}
}

func TestIdleHeartbeatScopeAndBOM(t *testing.T) {
	for _, tc := range []struct {
		name  string
		kind  streamKind
		parts []string
		want  string
	}{
		{"split BOM then LF", streamResponses, []string{"\xef", "\xbb", "\xbf\n"}, "\ufeff\n: keepalive\n\n"},
		{"BOM then terminal", streamResponses, []string{"\xef\xbb", "\xbfdata: {\"type\":\"response.completed\"}\n\n"}, "\ufeffdata: {\"type\":\"response.completed\"}\n\n"},
		{"later BOM is a field", streamResponses, []string{"\n", "\ufeff\n"}, "\n: keepalive\n\n\ufeff\n"},
		{"Chat unchanged", streamChat, []string{"data: {"}, "data: {" + string(keepaliveFrame(streamChat))},
		{"Messages unchanged", streamMessages, []string{"event: message_start\n"}, "event: message_start\n" + string(keepaliveFrame(streamMessages))},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				reads := make(chan readResult)
				go func() {
					for _, part := range tc.parts {
						reads <- readResult{data: []byte(part)}
						time.Sleep(1500 * time.Millisecond)
					}
					reads <- readResult{err: io.EOF}
				}()
				w := httptest.NewRecorder()
				r := httptest.NewRequest(http.MethodPost, "/", nil)
				newProxy(config{idle: time.Second}).copySSEAfter(w, r, tc.kind, reads, time.Second, newTerminalDetector(tc.kind))
				if got := w.Body.String(); got != tc.want {
					t.Fatalf("got %q, want %q", got, tc.want)
				}
			})
		})
	}
}

func TestResponsesBOMAfterStartupComment(t *testing.T) {
	const terminal = "data: {\"type\":\"error\",\"message\":\"failed\"}\n\n"
	const comment = ": keepalive\n\n"
	for _, tc := range []struct {
		name  string
		parts []string
		pause bool
		want  string
	}{
		{"terminal", []string{"\ufeff" + terminal}, false, terminal},
		{"split terminal", []string{"\xef", "\xbb", "\xbf" + terminal}, true, comment + terminal},
		{"not BOM", []string{"\xef\xbb", "\x80\n\n" + terminal}, false, "\xef\xbb\x80\n\n" + terminal},
		{"later BOM", []string{"\n", "\ufeff" + terminal}, false, "\n\ufeff" + terminal + string(errorFrame(streamResponses))},
		{"incomplete prefix", []string{"\xef", "\xbb"}, false, "\xef\xbb\nevent:\n" + string(errorFrame(streamResponses))},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				reads := make(chan readResult)
				go func() {
					time.Sleep(1500 * time.Millisecond)
					for i, part := range tc.parts {
						reads <- readResult{data: []byte(part)}
						if i == 0 && tc.pause {
							time.Sleep(1500 * time.Millisecond) // No BOM bytes have reached the client.
						}
					}
					reads <- readResult{err: io.ErrUnexpectedEOF}
				}()
				w := httptest.NewRecorder()
				r := httptest.NewRequest(http.MethodPost, "/v1/responses", nil)
				p := newProxy(config{idle: time.Second})
				p.handleBeforeThresholdReads(w, r, streamResponses, reads, newTerminalDetector(streamResponses), nil, time.NewTimer(time.Second))
				if got := w.Body.String(); got != comment+tc.want {
					t.Fatalf("got %q, want %q", got, comment+tc.want)
				}
			})
		})
	}
}

func TestIdleHeartbeatAfterStandaloneComment(t *testing.T) {
	const created = "data: {\"type\":\"response.created\"}\n\n"
	const completed = "data: {\"type\":\"response.completed\"}\n\n"
	const pulses = ": keepalive\n\n: keepalive\n\n"
	for _, tc := range []struct {
		name, before, during, after string
	}{
		{"complete", ": checkpoint\n", pulses, ""},
		{"multiple", ":\r\n: checkpoint\r", pulses, "\n"},
		{"unfinished", ": check", "", "point\n"},
		{"pending event name", "event: response.completed\n: checkpoint\n", "", ""},
		{"pending data", "data:\n: checkpoint\n", "", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				reads := make(chan readResult)
				go func() {
					reads <- readResult{data: []byte(created + tc.before)}
					time.Sleep(2500 * time.Millisecond)
					reads <- readResult{data: []byte(tc.after + completed), err: io.EOF}
				}()
				w := httptest.NewRecorder()
				r := httptest.NewRequest(http.MethodPost, "/v1/responses", nil)
				p := newProxy(config{idle: time.Second})
				p.copySSEAfter(w, r, streamResponses, reads, time.Second, newTerminalDetector(streamResponses))
				if got, want := w.Body.String(), created+tc.before+tc.during+tc.after+completed; got != want {
					t.Fatalf("got %q, want %q", got, want)
				}
			})
		})
	}
}

func TestIdleHeartbeatWaitsForEventBoundary(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const fields = "event: response.created\r\ndata: {\"type\":\"response.created\"}\r\n"
		const heartbeat = ": keepalive\n\n"
		large := "data: " + strings.Repeat("x", maxSSEEventSize-len("data: \n")) + "\n"
		reads := make(chan readResult)
		go func() {
			// One CRLF ends a field, not the event. Pause between every byte.
			for i := range len(fields) {
				reads <- readResult{data: []byte{fields[i]}}
				time.Sleep(1500 * time.Millisecond)
			}
			// A CR on the blank line completes the event even if its optional LF is delayed.
			for _, part := range []string{"\r", "\n", large, "\n", "data: next\n\r", "data: x\r\r", "\n"} {
				reads <- readResult{data: []byte(part)}
				time.Sleep(1500 * time.Millisecond)
			}
			reads <- readResult{err: io.EOF}
		}()
		w := httptest.NewRecorder()
		r := httptest.NewRequest(http.MethodPost, "/v1/responses", nil)
		p := newProxy(config{idle: time.Second})
		p.copySSEAfter(w, r, streamResponses, reads, time.Second, newTerminalDetector(streamResponses))
		want := strings.Join([]string{fields + "\r", "\n", large + "\n", "data: next\n\r", "data: x\r\r", "\n", ""}, heartbeat)
		if w.Body.String() != want {
			t.Fatalf("expected heartbeats only between events, got %d in %d bytes", strings.Count(w.Body.String(), heartbeat), w.Body.Len())
		}
	})
}

func TestTerminalEventsSuppressSyntheticFrames(t *testing.T) {
	cases := []struct {
		name      string
		path      string
		parts     []string
		synthetic string
	}{
		{"responses", "/v1/responses", []string{"data: {\"type\":\"response.comp", "leted\"}\n\n", "data: trailing\n\n"}, ": keepalive"},
		{"chat", "/v1/chat/completions", []string{"data: [DO", "NE]\n\n", "data: trailing\n\n"}, ": keepalive"},
		{"messages", "/v1/messages", []string{"event: message_", "stop\ndata: {\"type\":\"message_stop\"}\n\n", "data: trailing\n\n"}, "event: ping"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			release := make(chan struct{})
			p, _ := testProxy(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "text/event-stream")
				for i, part := range tc.parts {
					_, _ = io.WriteString(w, part)
					w.(http.Flusher).Flush()
					if i == 0 {
						time.Sleep(time.Millisecond)
					}
				}
				<-release
			}), 100*time.Millisecond, 10*time.Millisecond, defaultMaxBody)
			resp := request(t, http.DefaultClient, http.MethodPost, p.URL+tc.path, "application/json", `{"stream":true}`)
			time.Sleep(35 * time.Millisecond)
			close(release)
			want := strings.Join(tc.parts, "")
			if body := readAll(t, resp); body != want || strings.Contains(body, tc.synthetic) {
				t.Fatalf("body=%q want=%q", body, want)
			}
		})
	}
}

func TestResponsesReadFailureAfterIdleComment(t *testing.T) {
	const created = "data: {\"type\":\"response.created\"}\n\n"
	for name, fragment := range map[string]string{
		"comment":           ": checkpoint",
		"two comments":      ": one\r\n: two",
		"named event":       "event: response.completed\n",
		"empty data":        "data:\n: checkpoint\n",
		"bare data":         "data",
		"JSON whitespace":   "data: \t\r\ndata:\t",
		"oversized comment": ":" + strings.Repeat("x", maxSSEEventSize),
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				reads := make(chan readResult)
				go func() {
					for part := range slices.Chunk([]byte(created+fragment), 32<<10) {
						reads <- readResult{data: part}
					}
					time.Sleep(1500 * time.Millisecond)
					reads <- readResult{err: io.ErrUnexpectedEOF}
				}()
				w := httptest.NewRecorder()
				r := httptest.NewRequest(http.MethodPost, "/v1/responses", nil)
				p := newProxy(config{idle: time.Second})
				p.copySSEAfter(w, r, streamResponses, reads, time.Second, newTerminalDetector(streamResponses))
				want := created + strings.TrimSuffix(fragment, "\n") + "\nevent:\n" + string(errorFrame(streamResponses))
				if w.Body.String() != want {
					t.Errorf("error not isolated after %d pending bytes: %.120q", len(fragment), w.Body.String())
				}
			})
		})
	}
}

func TestResponsesReadFailureCannotDispatchPartialData(t *testing.T) {
	const completed = "data: {\"type\":\"response.completed\"}"
	for _, fragment := range []string{
		completed, completed + "\r\n: checkpoint", completed + "\n:" + strings.Repeat("x", maxSSEEventSize),
		"data: \u00a0", "data:" + strings.Repeat(" ", maxSSEEventSize),
	} {
		p, _ := testProxy(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "text/event-stream")
			w.Header().Set("Content-Length", fmt.Sprint(len(fragment)+1))
			_, _ = io.WriteString(w, fragment)
		}), time.Second, time.Second, defaultMaxBody)
		resp := request(t, http.DefaultClient, http.MethodPost, p.URL+"/v1/responses", "application/json", `{"stream":true}`)
		body, err := io.ReadAll(resp.Body)
		resp.Body.Close()
		if !errors.Is(err, io.ErrUnexpectedEOF) || string(body) != fragment {
			t.Errorf("partial event: received %d of %d bytes, err=%v", len(body), len(fragment), err)
		}
	}
}

func TestTerminalEventsSuppressGenericErrors(t *testing.T) {
	cases := []struct {
		kind     streamKind
		terminal string
	}{
		{streamResponses, "data: {\"type\":\"response.failed\"}\n\n"},
		{streamResponses, "data: {\"type\":\"error\",\"message\":\"failed\"}\n\n"},
		{streamChat, "data: [DONE]\n\n"},
		{streamChat, "data: {\"error\":{\"message\":\"failed\"}}\n\n"},
		{streamMessages, "data: {\"type\":\"message_stop\"}\n\n"},
		{streamMessages, "event: error\ndata: {\"type\":\"error\"}\n\n"},
	}
	for _, tc := range cases {
		recorder := httptest.NewRecorder()
		request := httptest.NewRequest(http.MethodPost, "/", nil)
		reads := make(chan readResult, 2)
		reads <- readResult{data: []byte(tc.terminal)}
		reads <- readResult{data: []byte("data: trailing\n\n"), err: errors.New("upstream broke")}
		p := newProxy(config{idle: time.Second})
		p.copySSEAfter(recorder, request, tc.kind, reads, time.Second, newTerminalDetector(tc.kind))
		if got, want := recorder.Body.String(), tc.terminal+"data: trailing\n\n"; got != want {
			t.Fatalf("kind=%d body=%q want=%q", tc.kind, got, want)
		}
	}
}

func TestResponsesTrailingBytesCannotHideTerminal(t *testing.T) {
	const terminal = "data: {\"type\":\"response.completed\"}\n\n"
	parts := []string{
		"data:\n:" + strings.Repeat("x", 32761),
		strings.Repeat("x", 16383) + "\n",
		terminal + ":" + strings.Repeat("x", 16384) + "\n\n",
	}
	synctest.Test(t, func(t *testing.T) {
		reads := make(chan readResult)
		go func() {
			for _, part := range parts {
				reads <- readResult{data: []byte(part)}
			}
			time.Sleep(1500 * time.Millisecond)
			reads <- readResult{err: io.ErrUnexpectedEOF}
		}()
		w := httptest.NewRecorder()
		r := httptest.NewRequest(http.MethodPost, "/v1/responses", nil)
		p := newProxy(config{idle: time.Second})
		p.copySSEAfter(w, r, streamResponses, reads, time.Second, newTerminalDetector(streamResponses))
		if want := strings.Join(parts, ""); w.Body.String() != want {
			t.Fatalf("expected only %d upstream bytes, got %d; suffix: %q", len(want), w.Body.Len(), w.Body.String()[min(len(want), w.Body.Len()):])
		}
	})
}

func TestOversizedCommentCannotHideTerminalEvent(t *testing.T) {
	prefix := ":" + strings.Repeat("x", maxSSEEventSize-4) + "dat"
	for _, tail := range []string{"a: ignored", "data: ignored"} {
		d := newTerminalDetector(streamResponses)
		d.Write([]byte(prefix[:32<<10]))
		d.Write([]byte(prefix[32<<10:]))
		d.Write([]byte(tail + "\ndata: {\"type\":\"response.completed\"}\n\n"))
		if !d.terminal {
			t.Errorf("comment continuation %q hid the terminal event", tail)
		}
	}
}

func TestTerminalDetectorBufferIsBounded(t *testing.T) {
	detector := newTerminalDetector(streamResponses)
	detector.Write([]byte("data:"))
	detector.Write(bytes.Repeat([]byte("x"), maxSSEEventSize+1))
	if len(detector.buffer) > maxSSEEventSize || !detector.lostData || detector.canHeartbeat() {
		t.Fatalf("buffer=%d lostData=%t heartbeat=%t", len(detector.buffer), detector.lostData, detector.canHeartbeat())
	}
	detector.Write([]byte("\r\n\r"))
	if !detector.canHeartbeat() || detector.terminal {
		t.Fatal("oversized event did not end at a blank line")
	}
	// A delayed LF and a subsequent multiline terminal must not inherit the overflow.
	for _, b := range []byte("\ndata\rdata: {\"type\":\r\ndata: \"response.failed\"}\n\r") {
		detector.Write([]byte{b})
	}
	if !detector.terminal {
		t.Fatal("lost the next terminal event")
	}
}

func TestStartupTimerConsumesReadyEOF(t *testing.T) {
	p := newProxy(config{wait: time.Millisecond, idle: time.Second})
	for range 100 {
		recorder := httptest.NewRecorder()
		request := httptest.NewRequest(http.MethodPost, "/v1/responses", nil)
		reads := make(chan readResult, 1)
		reads <- readResult{err: io.EOF}
		timer := time.NewTimer(0)
		p.handleBeforeThresholdReads(recorder, request, streamResponses, reads, newTerminalDetector(streamResponses), &http.Response{StatusCode: http.StatusOK, Header: http.Header{"Content-Type": {"text/event-stream"}}}, timer)
		if body := recorder.Body.String(); body != "" {
			t.Fatalf("startup frame after ready EOF: %q", body)
		}
	}
}

func TestExactSyntheticFrames(t *testing.T) {
	cases := []struct {
		kind streamKind
		want string
	}{
		{streamResponses, ": keepalive\n\n"},
		{streamChat, ": keepalive\n\n"},
		{streamMessages, "event: ping\ndata: {\"type\":\"ping\"}\n\n"},
	}
	for _, tc := range cases {
		if got := string(keepaliveFrame(tc.kind)); got != tc.want {
			t.Fatalf("kind=%d keepalive=%q want=%q", tc.kind, got, tc.want)
		}
	}
	errorCases := []struct {
		kind streamKind
		want string
	}{
		{streamResponses, "data: {\"type\":\"error\",\"code\":null,\"message\":\"Upstream stream failed before completion.\",\"param\":null}\n\n"},
		{streamChat, "data: {\"error\":{\"message\":\"Upstream stream failed before completion.\",\"type\":\"stream_error\"}}\n\n"},
		{streamMessages, "event: error\ndata: {\"type\":\"error\",\"error\":{\"type\":\"api_error\",\"message\":\"Upstream stream failed before completion.\"}}\n\n"},
	}
	for _, tc := range errorCases {
		if got := string(errorFrame(tc.kind)); got != tc.want {
			t.Fatalf("kind=%d frame=%q want=%q", tc.kind, got, tc.want)
		}
	}
}

func zstdSkippableFrame(payload []byte) []byte {
	out := []byte{0x50, 0x2a, 0x4d, 0x18, 0, 0, 0, 0}
	binary.LittleEndian.PutUint32(out[4:], uint32(len(payload)))
	return append(out, payload...)
}

func TestCompressedResponsesZstdSkippableFramesAreQuiet(t *testing.T) {
	if os.Getenv("ZSTD_SKIPPABLE_HELPER") == "1" {
		var wire []byte
		wire = append(wire, zstdSkippableFrame([]byte("leading metadata"))...)
		wire = append(wire, compressedUpload(t, "zstd", []byte("first part,"))...)
		wire = append(wire, zstdSkippableFrame([]byte("middle metadata"))...)
		wire = append(wire, compressedUpload(t, "zstd", []byte("second part"))...)
		wire = append(wire, zstdSkippableFrame(nil)...)
		decoder, err := uploadReader("zstd", bufio.NewReader(bytes.NewReader(wire)))
		if err != nil {
			os.Exit(2)
		}
		decoded, err := io.ReadAll(decoder)
		if err != nil || string(decoded) != "first part,second part" {
			os.Exit(3)
		}
		os.Exit(0)
	}
	cmd := exec.Command(os.Args[0], "-test.run=^TestCompressedResponsesZstdSkippableFramesAreQuiet$")
	cmd.Env = append(os.Environ(), "ZSTD_SKIPPABLE_HELPER=1")
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("skippable-frame fixture did not decode: %v; output %q", err, out)
	}
	if bytes.Contains(out, []byte("Skipping frame")) {
		t.Fatalf("zstd decoder amplified valid skippable frames to stderr: %q", out)
	}
}

func compressedUpload(t *testing.T, coding string, plain []byte) []byte {
	t.Helper()
	var buf bytes.Buffer
	switch coding {
	case "zstd":
		w, err := zstd.NewWriter(&buf, zstd.WithEncoderLevel(zstd.EncoderLevelFromZstd(3)), zstd.WithEncoderConcurrency(1))
		if err != nil {
			t.Fatal(err)
		}
		if _, err := w.Write(plain); err != nil {
			t.Fatal(err)
		}
		if err := w.Close(); err != nil {
			t.Fatal(err)
		}
	case "gzip":
		w := gzip.NewWriter(&buf)
		if _, err := w.Write(plain); err != nil {
			t.Fatal(err)
		}
		if err := w.Close(); err != nil {
			t.Fatal(err)
		}
	case "deflate":
		w := zlib.NewWriter(&buf)
		if _, err := w.Write(plain); err != nil {
			t.Fatal(err)
		}
		if err := w.Close(); err != nil {
			t.Fatal(err)
		}
	case "br":
		w := brotli.NewWriter(&buf)
		if _, err := w.Write(plain); err != nil {
			t.Fatal(err)
		}
		if err := w.Close(); err != nil {
			t.Fatal(err)
		}
	default:
		t.Fatalf("unknown test coding %q", coding)
	}
	return buf.Bytes()
}

type uploadObservation struct {
	body             []byte
	readErr          error
	contentEncoding  string
	contentLength    int64
	transferEncoding []string
}

func TestCompressedResponsesUploadsDecodeAndKeepalive(t *testing.T) {
	plain := []byte(`{"stream":true,"input":"exact json bytes"}`)
	const frame = "data: {\"type\":\"response.completed\"}\n\n"
	for _, path := range []string{"/v1/responses", "/responses", "/backend-api/codex/responses"} {
		t.Run(path, func(t *testing.T) {
			for _, coding := range []string{"zstd", "gzip", "deflate", "br"} {
				t.Run(coding, func(t *testing.T) {
					observed := make(chan uploadObservation, 1)
					var calls atomic.Int32
					p, _ := testProxy(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
						calls.Add(1)
						body, err := io.ReadAll(r.Body)
						observed <- uploadObservation{
							body:             body,
							readErr:          err,
							contentEncoding:  r.Header.Get("Content-Encoding"),
							contentLength:    r.ContentLength,
							transferEncoding: append([]string(nil), r.TransferEncoding...),
						}
						time.Sleep(25 * time.Millisecond)
						w.Header().Set("Content-Type", "text/event-stream")
						_, _ = io.WriteString(w, frame)
					}), 5*time.Millisecond, time.Second, defaultMaxBody)
					compressed := compressedUpload(t, coding, plain)
					req, err := http.NewRequest(http.MethodPost, p.URL+path, bytes.NewReader(compressed))
					if err != nil {
						t.Fatal(err)
					}
					req.Header.Set("Content-Type", "application/json")
					req.Header.Set("Content-Encoding", coding)
					resp, err := http.DefaultClient.Do(req)
					if err != nil {
						t.Fatal(err)
					}
					body := readAll(t, resp)
					if resp.StatusCode != http.StatusOK || body != ": keepalive\n\n"+frame {
						t.Fatalf("status=%d body=%q", resp.StatusCode, body)
					}
					got := <-observed
					if got.readErr != nil || !bytes.Equal(got.body, plain) {
						t.Fatalf("upstream body len=%d err=%v, want exact decoded JSON", len(got.body), got.readErr)
					}
					if got.contentEncoding != "" || got.contentLength != int64(len(plain)) || len(got.transferEncoding) != 0 {
						t.Fatalf("wire metadata encoding=%q length=%d transfer=%v", got.contentEncoding, got.contentLength, got.transferEncoding)
					}
					if calls.Load() != 1 {
						t.Fatalf("upstream calls=%d", calls.Load())
					}
				})
			}
		})
	}
}

func TestCompressedResponsesHeartbeatGate(t *testing.T) {
	compressed := compressedUpload(t, "zstd", []byte(`{"stream":true,"background":true}`))
	t.Run("background stream has no synthetic frame", func(t *testing.T) {
		observed := make(chan uploadObservation, 1)
		const frame = "data: {\"type\":\"response.completed\"}\n\n"
		p, _ := testProxy(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			body, err := io.ReadAll(r.Body)
			observed <- uploadObservation{body: body, readErr: err, contentEncoding: r.Header.Get("Content-Encoding"), contentLength: r.ContentLength, transferEncoding: append([]string(nil), r.TransferEncoding...)}
			time.Sleep(25 * time.Millisecond)
			w.Header().Set("Content-Type", "text/event-stream")
			_, _ = io.WriteString(w, frame)
		}), 5*time.Millisecond, time.Second, defaultMaxBody)
		req, _ := http.NewRequest(http.MethodPost, p.URL+"/v1/responses", bytes.NewReader(compressed))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Content-Encoding", "zstd")
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		if body := readAll(t, resp); resp.StatusCode != http.StatusOK || body != frame {
			t.Fatalf("status=%d body=%q", resp.StatusCode, body)
		}
		got := <-observed
		plain := []byte(`{"stream":true,"background":true}`)
		if got.readErr != nil || !bytes.Equal(got.body, plain) || got.contentEncoding != "" || got.contentLength != int64(len(plain)) || len(got.transferEncoding) != 0 {
			t.Fatalf("background upload body len=%d encoding=%q length=%d transfer=%v err=%v", len(got.body), got.contentEncoding, got.contentLength, got.transferEncoding, got.readErr)
		}
	})

	t.Run("non-stream keeps final HTTP response", func(t *testing.T) {
		plain := []byte(`{"stream":false,"input":"kept"}`)
		compressed := compressedUpload(t, "gzip", plain)
		observed := make(chan uploadObservation, 1)
		p, _ := testProxy(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			body, err := io.ReadAll(r.Body)
			observed <- uploadObservation{body: body, readErr: err, contentEncoding: r.Header.Get("Content-Encoding"), contentLength: r.ContentLength, transferEncoding: append([]string(nil), r.TransferEncoding...)}
			time.Sleep(25 * time.Millisecond)
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(207)
			_, _ = io.WriteString(w, `{"ok":true}`)
		}), 5*time.Millisecond, 10*time.Millisecond, defaultMaxBody)
		req, _ := http.NewRequest(http.MethodPost, p.URL+"/v1/responses", bytes.NewReader(compressed))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Content-Encoding", "gzip")
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		if body := readAll(t, resp); resp.StatusCode != 207 || body != `{"ok":true}` {
			t.Fatalf("status=%d body=%q", resp.StatusCode, body)
		}
		got := <-observed
		if got.readErr != nil || !bytes.Equal(got.body, plain) || got.contentEncoding != "" || got.contentLength != int64(len(plain)) || len(got.transferEncoding) != 0 {
			t.Fatalf("non-stream upload body len=%d encoding=%q length=%d transfer=%v err=%v", len(got.body), got.contentEncoding, got.contentLength, got.transferEncoding, got.readErr)
		}
	})
}

func TestLargeResponsesEligibilityUsesCompleteJSON(t *testing.T) {
	pad := strings.Repeat("x", 2048)
	valid := []byte(`{"stream":true,"pad":"` + pad + `"}`)
	background := []byte(`{"stream":true,"pad":"` + pad + `","background":true}`)
	trailingGarbage := append(append([]byte(nil), valid...), ' ', 'x')
	const frame = "data: {\"type\":\"response.completed\"}\n\n"
	cases := []struct {
		name      string
		plain     []byte
		coding    string
		heartbeat bool
	}{
		{"identity valid foreground", valid, "", true},
		{"gzip valid foreground", valid, "gzip", true},
		{"gzip trailing garbage", trailingGarbage, "gzip", false},
		{"gzip background", background, "gzip", false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			observed := make(chan []byte, 1)
			p, _ := testProxy(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				body, err := io.ReadAll(r.Body)
				if err != nil {
					t.Errorf("upstream read: %v", err)
				}
				observed <- body
				time.Sleep(25 * time.Millisecond)
				w.Header().Set("Content-Type", "text/event-stream")
				_, _ = io.WriteString(w, frame)
			}), 5*time.Millisecond, time.Second, 32)
			wire := tc.plain
			if tc.coding != "" {
				wire = compressedUpload(t, tc.coding, tc.plain)
			}
			req, _ := http.NewRequest(http.MethodPost, p.URL+"/v1/responses", bytes.NewReader(wire))
			req.Header.Set("Content-Type", "application/json")
			if tc.coding != "" {
				req.Header.Set("Content-Encoding", tc.coding)
			}
			resp, err := http.DefaultClient.Do(req)
			if err != nil {
				t.Fatal(err)
			}
			body := readAll(t, resp)
			want := frame
			if tc.heartbeat {
				want = ": keepalive\n\n" + frame
			}
			if resp.StatusCode != http.StatusOK || body != want {
				t.Fatalf("status=%d body=%q want=%q", resp.StatusCode, body, want)
			}
			if got := <-observed; !bytes.Equal(got, tc.plain) {
				t.Fatalf("upstream body len=%d want %d", len(got), len(tc.plain))
			}
		})
	}
}

func TestResponsesEarlySSEBeforeUploadEOFStaysTransparent(t *testing.T) {
	plain := []byte(`{"stream":true,"pad":"` + strings.Repeat("x", 2048) + `"}`)
	const firstFrame = "data: {\"type\":\"response.created\"}\n\n"
	const finalFrame = "data: {\"type\":\"response.completed\"}\n\n"
	frameSent := make(chan struct{})
	p, _ := testProxy(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if err := http.NewResponseController(w).EnableFullDuplex(); err != nil {
			t.Errorf("upstream full duplex: %v", err)
			return
		}
		var one [1]byte
		if _, err := r.Body.Read(one[:]); err != nil {
			t.Errorf("upstream first read: %v", err)
			return
		}
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = io.WriteString(w, firstFrame)
		w.(http.Flusher).Flush()
		close(frameSent)
		if _, err := io.Copy(io.Discard, r.Body); err != nil {
			t.Errorf("upstream remaining read: %v", err)
			return
		}
		time.Sleep(25 * time.Millisecond)
		_, _ = io.WriteString(w, finalFrame)
	}), 5*time.Millisecond, 5*time.Millisecond, 32)

	bodyReader, bodyWriter := io.Pipe()
	split := 512
	go func() {
		if _, err := bodyWriter.Write(plain[:split]); err != nil {
			return
		}
		select {
		case <-frameSent:
		case <-time.After(1500 * time.Millisecond):
			_ = bodyWriter.CloseWithError(errors.New("no early upstream frame"))
			return
		}
		if _, err := bodyWriter.Write(plain[split:]); err != nil {
			return
		}
		_ = bodyWriter.Close()
	}()
	req, _ := http.NewRequest(http.MethodPost, p.URL+"/v1/responses", bodyReader)
	req.Header.Set("Content-Type", "application/json")
	client := &http.Client{Timeout: 3 * time.Second}
	resp, err := client.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	first := make([]byte, len(firstFrame))
	if _, err := io.ReadFull(resp.Body, first); err != nil {
		t.Fatalf("first frame: %v", err)
	}
	if string(first) != firstFrame {
		t.Fatalf("first bytes=%q want exact upstream frame", first)
	}
	rest, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatal(err)
	}
	if got := string(first) + string(rest); got != firstFrame+finalFrame {
		t.Fatalf("body=%q, want transparent early SSE without heartbeat", got)
	}
}

func TestCompressedResponsesLargerThanInspectionStreamsOnce(t *testing.T) {
	plain := []byte(`{"stream":true,"pad":"` + strings.Repeat("x", 512) + `"}`)
	compressed := compressedUpload(t, "gzip", plain)
	observed := make(chan uploadObservation, 1)
	var calls atomic.Int32
	const frame = "data: {\"type\":\"response.completed\"}\n\n"
	p, _ := testProxy(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		body, err := io.ReadAll(r.Body)
		observed <- uploadObservation{
			body:             body,
			readErr:          err,
			contentEncoding:  r.Header.Get("Content-Encoding"),
			contentLength:    r.ContentLength,
			transferEncoding: append([]string(nil), r.TransferEncoding...),
		}
		time.Sleep(25 * time.Millisecond)
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = io.WriteString(w, frame)
	}), 5*time.Millisecond, time.Second, 32)
	req, _ := http.NewRequest(http.MethodPost, p.URL+"/v1/responses", bytes.NewReader(compressed))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Content-Encoding", "gzip")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	if body := readAll(t, resp); resp.StatusCode != http.StatusOK || body != ": keepalive\n\n"+frame {
		t.Fatalf("oversized-inspection valid foreground stream lost heartbeat or changed response: status=%d body=%q", resp.StatusCode, body)
	}
	got := <-observed
	if got.readErr != nil || !bytes.Equal(got.body, plain) {
		t.Fatalf("upstream body len=%d err=%v, want exact streamed JSON", len(got.body), got.readErr)
	}
	if got.contentEncoding != "" || got.contentLength != -1 || !slices.Contains(got.transferEncoding, "chunked") {
		t.Fatalf("streamed wire metadata encoding=%q length=%d transfer=%v", got.contentEncoding, got.contentLength, got.transferEncoding)
	}
	if calls.Load() != 1 {
		t.Fatalf("upstream calls=%d", calls.Load())
	}
}

func TestCompressedResponsesLargerThanInspectionStreamsBeforeUploadEOF(t *testing.T) {
	const alphabet = "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789"
	var pad strings.Builder
	state := 1
	for range 4096 {
		state = (state*1103515245 + 12345) & 0x7fffffff
		pad.WriteByte(alphabet[state%len(alphabet)])
	}
	plain := []byte(`{"stream":true,"pad":"` + pad.String() + `"}`)
	var compressedBuf bytes.Buffer
	gzipWriter := gzip.NewWriter(&compressedBuf)
	for pos := 0; pos < len(plain); pos += 512 {
		end := min(pos+512, len(plain))
		if _, err := gzipWriter.Write(plain[pos:end]); err != nil {
			t.Fatal(err)
		}
		if err := gzipWriter.Flush(); err != nil {
			t.Fatal(err)
		}
	}
	if err := gzipWriter.Close(); err != nil {
		t.Fatal(err)
	}
	compressed := compressedBuf.Bytes()
	if len(compressed) < 1024 {
		t.Fatalf("test fixture compressed too well: %d bytes", len(compressed))
	}

	upstreamStarted := make(chan struct{})
	type copyOutcome struct {
		n   int64
		err error
	}
	outcome := make(chan copyOutcome, 1)
	p, _ := testProxy(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		close(upstreamStarted)
		n, err := io.Copy(io.Discard, r.Body)
		outcome <- copyOutcome{n, err}
		w.WriteHeader(http.StatusNoContent)
	}), time.Second, time.Second, 32)

	bodyReader, bodyWriter := io.Pipe()
	half := len(compressed) / 2
	go func() {
		if _, err := bodyWriter.Write(compressed[:half]); err != nil {
			return
		}
		select {
		case <-upstreamStarted:
		case <-time.After(1500 * time.Millisecond):
			_ = bodyWriter.CloseWithError(errors.New("upstream did not start before upload EOF"))
			return
		}
		if _, err := bodyWriter.Write(compressed[half:]); err != nil {
			return
		}
		_ = bodyWriter.Close()
	}()

	req, _ := http.NewRequest(http.MethodPost, p.URL+"/v1/responses", bodyReader)
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Content-Encoding", "gzip")
	client := &http.Client{Timeout: 3 * time.Second}
	resp, err := client.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	_ = readAll(t, resp)
	if resp.StatusCode != http.StatusNoContent {
		t.Fatalf("status=%d", resp.StatusCode)
	}
	got := <-outcome
	if got.err != nil || got.n != int64(len(plain)) {
		t.Fatalf("upstream streamed %d bytes err=%v, want %d", got.n, got.err, len(plain))
	}
}

type repeatZeroReader struct{}

func (repeatZeroReader) Read(p []byte) (int, error) {
	for i := range p {
		p[i] = '0'
	}
	return len(p), nil
}

func TestIdentityResponsesUploadHasNoEncodedCap(t *testing.T) {
	outcome := make(chan int64, 1)
	p, _ := testProxy(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n, err := io.Copy(io.Discard, r.Body)
		if err != nil {
			t.Errorf("upstream read: %v", err)
		}
		outcome <- n
		w.WriteHeader(http.StatusNoContent)
	}), time.Second, time.Second, 32)
	const size = maxEncodedBodyBytes + 1
	req, _ := http.NewRequest(http.MethodPost, p.URL+"/v1/responses", io.LimitReader(repeatZeroReader{}, size))
	req.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	_ = readAll(t, resp)
	upstreamBytes := <-outcome
	if resp.StatusCode != http.StatusNoContent || upstreamBytes != size {
		t.Fatalf("status=%d upstream bytes=%d", resp.StatusCode, upstreamBytes)
	}
}

func TestCompressedResponsesMalformedRejectedBeforeUpstream(t *testing.T) {
	plain := []byte(`{"stream":true}`)
	for _, coding := range []string{"zstd", "gzip", "deflate", "br"} {
		t.Run(coding, func(t *testing.T) {
			valid := compressedUpload(t, coding, plain)
			variants := map[string][]byte{
				"truncated": valid[:len(valid)/2],
				"trailing":  append(append([]byte(nil), valid...), "junk"...),
			}
			for name, corrupt := range variants {
				t.Run(name, func(t *testing.T) {
					var calls atomic.Int32
					p, _ := testProxy(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
						calls.Add(1)
						w.WriteHeader(http.StatusNoContent)
					}), time.Second, time.Second, defaultMaxBody)
					req, _ := http.NewRequest(http.MethodPost, p.URL+"/v1/responses", bytes.NewReader(corrupt))
					req.Header.Set("Content-Type", "application/json")
					req.Header.Set("Content-Encoding", coding)
					resp, err := http.DefaultClient.Do(req)
					if err != nil {
						t.Fatal(err)
					}
					_ = readAll(t, resp)
					if resp.StatusCode != http.StatusBadRequest || calls.Load() != 0 {
						t.Fatalf("status=%d upstream calls=%d", resp.StatusCode, calls.Load())
					}
				})
			}
		})
	}
}

func TestCompressedResponsesLimitsRejectedBeforeUpstream(t *testing.T) {
	t.Run("decoded exact cap accepted", func(t *testing.T) {
		plain := bytes.Repeat([]byte("0"), int(maxEncodedBodyBytes))
		compressed := compressedUpload(t, "gzip", plain)
		outcome := make(chan int64, 1)
		p, _ := testProxy(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			n, err := io.Copy(io.Discard, r.Body)
			if err != nil {
				t.Errorf("upstream read: %v", err)
			}
			outcome <- n
			w.WriteHeader(http.StatusNoContent)
		}), time.Second, time.Second, defaultMaxBody)
		req, _ := http.NewRequest(http.MethodPost, p.URL+"/v1/responses", bytes.NewReader(compressed))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Content-Encoding", "gzip")
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		_ = readAll(t, resp)
		if n := <-outcome; resp.StatusCode != http.StatusNoContent || n != maxEncodedBodyBytes {
			t.Fatalf("status=%d upstream bytes=%d", resp.StatusCode, n)
		}
	})

	t.Run("decoded cap", func(t *testing.T) {
		plain := bytes.Repeat([]byte("0"), int(maxEncodedBodyBytes)+1)
		compressed := compressedUpload(t, "gzip", plain)
		var calls, complete atomic.Int32
		p, _ := testProxy(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			calls.Add(1)
			if _, err := io.Copy(io.Discard, r.Body); err == nil {
				complete.Add(1)
			}
		}), time.Second, time.Second, defaultMaxBody)
		req, _ := http.NewRequest(http.MethodPost, p.URL+"/v1/responses", bytes.NewReader(compressed))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Content-Encoding", "gzip")
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		_ = readAll(t, resp)
		if resp.StatusCode != http.StatusRequestEntityTooLarge || calls.Load() != 1 || complete.Load() != 0 {
			t.Fatalf("status=%d upstream calls=%d complete=%d", resp.StatusCode, calls.Load(), complete.Load())
		}
	})

	t.Run("declared wire cap", func(t *testing.T) {
		var calls atomic.Int32
		p, _ := testProxy(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			calls.Add(1)
			w.WriteHeader(http.StatusNoContent)
		}), time.Second, time.Second, defaultMaxBody)
		u, _ := url.Parse(p.URL)
		conn, err := net.Dial("tcp", u.Host)
		if err != nil {
			t.Fatal(err)
		}
		defer conn.Close()
		_ = conn.SetDeadline(time.Now().Add(2 * time.Second))
		_, _ = fmt.Fprintf(conn, "POST /v1/responses HTTP/1.1\r\nHost: %s\r\nContent-Type: application/json\r\nContent-Encoding: gzip\r\nContent-Length: %d\r\nConnection: close\r\n\r\n", u.Host, maxEncodedBodyBytes+1)
		resp, err := http.ReadResponse(bufio.NewReader(conn), &http.Request{Method: http.MethodPost})
		if err != nil {
			t.Fatal(err)
		}
		_ = readAll(t, resp)
		if resp.StatusCode != http.StatusRequestEntityTooLarge || calls.Load() != 0 {
			t.Fatalf("status=%d upstream calls=%d", resp.StatusCode, calls.Load())
		}
	})
}

func TestCompressedResponsesUnsafeOrAmbiguousStayUntouched(t *testing.T) {
	plain := []byte(`{"stream":true}`)
	compressed := compressedUpload(t, "gzip", plain)
	cases := []struct {
		name     string
		path     string
		encoding string
		headers  map[string]string
	}{
		{"unknown coding", "/v1/responses", "xgzip", nil},
		{"multiple codings", "/v1/responses", "gzip, gzip", nil},
		{"digest", "/v1/responses", "gzip", map[string]string{"Content-Digest": "sha-256=:aa==:"}},
		{"signature", "/v1/responses", "gzip", map[string]string{"Signature": "sig1=:aa==:", "Signature-Input": `sig1=("content-digest");created=1`}},
		{"unrelated route", "/v1/chat/completions", "gzip", nil},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			observed := make(chan uploadObservation, 1)
			p, _ := testProxy(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				body, err := io.ReadAll(r.Body)
				observed <- uploadObservation{body: body, readErr: err, contentEncoding: r.Header.Get("Content-Encoding"), contentLength: r.ContentLength}
				w.WriteHeader(207)
				_, _ = io.WriteString(w, "untouched")
			}), 5*time.Millisecond, time.Second, defaultMaxBody)
			req, _ := http.NewRequest(http.MethodPost, p.URL+tc.path, bytes.NewReader(compressed))
			req.Header.Set("Content-Type", "application/json")
			req.Header.Set("Content-Encoding", tc.encoding)
			for name, value := range tc.headers {
				req.Header.Set(name, value)
			}
			resp, err := http.DefaultClient.Do(req)
			if err != nil {
				t.Fatal(err)
			}
			if body := readAll(t, resp); resp.StatusCode != 207 || body != "untouched" {
				t.Fatalf("status=%d body=%q", resp.StatusCode, body)
			}
			got := <-observed
			if got.readErr != nil || !bytes.Equal(got.body, compressed) || got.contentEncoding != tc.encoding || got.contentLength != int64(len(compressed)) {
				t.Fatalf("upstream body len=%d encoding=%q length=%d err=%v", len(got.body), got.contentEncoding, got.contentLength, got.readErr)
			}
		})
	}
}

func TestCompressedResponsesOpaqueCodingIsNotInspected(t *testing.T) {
	plain := []byte(`{"stream":true}`)
	const frame = "data: {\"type\":\"response.completed\"}\n\n"
	cases := []struct {
		name    string
		headers map[string]string
	}{
		{"unknown coding", map[string]string{"Content-Encoding": "xgzip"}},
		{"multiple codings", map[string]string{"Content-Encoding": "gzip, gzip"}},
		{"signed coding", map[string]string{"Content-Encoding": "gzip", "Content-Digest": "sha-256=:aa==:"}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			observed := make(chan uploadObservation, 1)
			p, _ := testProxy(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				body, err := io.ReadAll(r.Body)
				observed <- uploadObservation{body: body, readErr: err, contentEncoding: r.Header.Get("Content-Encoding"), contentLength: r.ContentLength}
				time.Sleep(25 * time.Millisecond)
				w.Header().Set("Content-Type", "text/event-stream")
				_, _ = io.WriteString(w, frame)
			}), 5*time.Millisecond, time.Second, defaultMaxBody)
			req, _ := http.NewRequest(http.MethodPost, p.URL+"/v1/responses", bytes.NewReader(plain))
			req.Header.Set("Content-Type", "application/json")
			for name, value := range tc.headers {
				req.Header.Set(name, value)
			}
			resp, err := http.DefaultClient.Do(req)
			if err != nil {
				t.Fatal(err)
			}
			if body := readAll(t, resp); resp.StatusCode != http.StatusOK || body != frame {
				t.Fatalf("opaque representation was inspected: status=%d body=%q", resp.StatusCode, body)
			}
			got := <-observed
			if got.readErr != nil || !bytes.Equal(got.body, plain) || got.contentEncoding != tc.headers["Content-Encoding"] || got.contentLength != int64(len(plain)) {
				t.Fatalf("upstream body len=%d encoding=%q length=%d err=%v", len(got.body), got.contentEncoding, got.contentLength, got.readErr)
			}
		})
	}
}

func TestCompressedResponsesDecoderAdmission(t *testing.T) {
	p := newProxy(config{maxBody: 32})
	makeRequest := func() *http.Request {
		r := httptest.NewRequest(http.MethodPost, "/v1/responses", bytes.NewReader(compressedUpload(t, "gzip", bytes.Repeat([]byte(" "), 128))))
		r.Header.Set("Content-Type", "application/json")
		r.Header.Set("Content-Encoding", "gzip")
		return r
	}
	for range 2 {
		var active []*http.Request
		for range cap(p.decodeSlots) {
			r := makeRequest()
			if _, _, _, status := p.inspect(nil, r); status != 0 {
				t.Fatalf("unexpected rejection: %d", status)
			}
			active = append(active, r)
		}
		w := httptest.NewRecorder()
		p.ServeHTTP(w, makeRequest())
		if w.Code != http.StatusServiceUnavailable {
			t.Fatalf("decoder saturation: %d", w.Code)
		}
		for _, r := range active {
			r.Body.Close()
			r.Body.Close() // Both Transport and ReverseProxy may close a request.
		}
	}
}

func TestCompressedResponsesDecoderSlotsFollowUploadEOF(t *testing.T) {
	plain := []byte(`{"stream":true,"pad":"` + strings.Repeat("x", 8192) + `"}`)
	wire := compressedUpload(t, "deflate", plain)
	started, finished := make(chan struct{}, 2), make(chan struct{}, 2)
	var uploads sync.WaitGroup
	defer uploads.Wait()
	release := make(chan struct{})
	defer close(release)
	var probes atomic.Int32
	p, _ := testProxy(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Has("probe") {
			probes.Add(1)
			w.WriteHeader(http.StatusNoContent)
			return
		}
		started <- struct{}{}
		body, err := io.ReadAll(r.Body)
		if err != nil || !bytes.Equal(body, plain) {
			t.Errorf("upload: len=%d err=%v", len(body), err)
		}
		if r.URL.Query().Has("sse") {
			w.Header().Set("Content-Type", "text/event-stream")
			io.WriteString(w, ": ready\n\n")
			w.(http.Flusher).Flush()
		}
		finished <- struct{}{}
		<-release
	}), time.Minute, time.Minute, defaultMaxBody)
	client := p.Client()
	client.Timeout = 5 * time.Second
	var writers []*io.PipeWriter
	for _, suffix := range []string{"", "?sse"} {
		r, w := io.Pipe()
		defer w.Close()
		writers = append(writers, w)
		req, _ := http.NewRequest(http.MethodPost, p.URL+"/v1/responses"+suffix, r)
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Content-Encoding", "deflate")
		uploads.Go(func() {
			resp, err := client.Do(req)
			if err != nil {
				t.Error(err)
				return
			}
			defer resp.Body.Close()
			io.Copy(io.Discard, resp.Body)
		})
		// Send the zlib trailer but withhold HTTP EOF.
		if _, err := w.Write(wire); err != nil {
			t.Fatal(err)
		}
	}
	probe := func(ready chan struct{}, status int, calls int32) {
		t.Helper()
		for range 2 {
			select {
			case <-ready:
			case <-time.After(3 * time.Second):
				t.Fatal("waiting for upstream uploads")
			}
		}
		req, _ := http.NewRequest(http.MethodPost, p.URL+"/v1/responses?probe", bytes.NewReader(compressedUpload(t, "gzip", []byte(`{}`))))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Content-Encoding", "gzip")
		resp, err := client.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		if body := readAll(t, resp); resp.StatusCode != status || probes.Load() != calls {
			t.Fatalf("probe: status=%d calls=%d body=%q", resp.StatusCode, probes.Load(), body)
		}
	}
	probe(started, http.StatusServiceUnavailable, 0)
	for _, w := range writers {
		w.Close()
	}
	probe(finished, http.StatusNoContent, 1)
}

func TestCompressedResponsesDecoderEOFReplay(t *testing.T) {
	p := newProxy(config{maxBody: 32})
	plain := bytes.Repeat([]byte("x"), 33)
	r := httptest.NewRequest(http.MethodPost, "/v1/responses", bytes.NewReader(compressedUpload(t, "gzip", plain)))
	r.Header.Set("Content-Type", "application/json")
	r.Header.Set("Content-Encoding", "gzip")
	if _, _, _, status := p.inspect(nil, r); status != 0 {
		t.Fatalf("unexpected rejection: %d", status)
	}
	defer r.Body.Close()
	if got, err := io.ReadAll(r.Body); err != nil || !bytes.Equal(got, plain) {
		t.Fatalf("replay: got=%q err=%v", got, err)
	}
	if r.Body.(*decodedRequestBody).decoder != nil || len(p.decodeSlots) != 0 {
		t.Fatal("decoder retained after EOF")
	}
	if n, err := r.Body.Read(make([]byte, 1)); n != 0 || err != io.EOF {
		t.Fatalf("repeat read: n=%d err=%v", n, err)
	}
}

func TestCompressedResponsesSlotReuse(t *testing.T) {
	p, _ := testProxy(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if _, err := io.Copy(io.Discard, r.Body); err != nil {
			t.Error(err)
		}
		w.WriteHeader(http.StatusNoContent)
	}), time.Second, time.Second, 32)
	body := compressedUpload(t, "gzip", bytes.Repeat([]byte(" "), 512))
	for i := range 4 {
		req, _ := http.NewRequest(http.MethodPost, p.URL+"/v1/responses", bytes.NewReader(body))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Content-Encoding", "gzip")
		resp, err := p.Client().Do(req)
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		if resp.StatusCode != http.StatusNoContent {
			t.Fatalf("upload %d: %d", i+1, resp.StatusCode)
		}
	}
}

func TestCompressedResponsesChunkedZstdWireLimit(t *testing.T) {
	var header = []byte{0x50, 0x2a, 0x4d, 0x18, 0, 0, 0, 0}
	binary.LittleEndian.PutUint32(header[4:], uint32(maxEncodedBodyBytes))
	wire := io.MultiReader(bytes.NewReader(header), bytes.NewReader(make([]byte, maxEncodedBodyBytes)))
	r := httptest.NewRequest(http.MethodPost, "/v1/responses", wire)
	r.Header.Set("Content-Type", "application/json")
	r.Header.Set("Content-Encoding", "zstd")
	w := httptest.NewRecorder()
	newProxy(config{maxBody: 32}).ServeHTTP(w, r)
	if w.Code != http.StatusRequestEntityTooLarge {
		t.Fatalf("status=%d", w.Code)
	}
}

func TestCompressedResponsesEmptyBodyNotRetried(t *testing.T) {
	var calls atomic.Int32
	var first string
	p, _ := testProxy(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodGet {
			first = r.RemoteAddr
			w.WriteHeader(http.StatusNoContent)
			return
		}
		if calls.Add(1) != 1 {
			w.WriteHeader(http.StatusConflict)
			return
		}
		if first != r.RemoteAddr {
			t.Error("test did not reuse the upstream connection")
		}
		if data, err := io.ReadAll(r.Body); len(data) != 0 || err != nil {
			t.Errorf("empty upload: %d, %v", len(data), err)
		}
		conn, _, err := w.(http.Hijacker).Hijack()
		if err != nil {
			t.Error(err)
			return
		}
		conn.Close()
	}), time.Second, time.Second, 32)
	resp, err := p.Client().Get(p.URL + "/warm")
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	req, _ := http.NewRequest(http.MethodPost, p.URL+"/v1/responses", bytes.NewReader(compressedUpload(t, "gzip", nil)))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Content-Encoding", "gzip")
	req.Header.Set("Idempotency-Key", "test")
	resp, err = p.Client().Do(req)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if calls.Load() != 1 || resp.StatusCode != http.StatusBadGateway {
		t.Fatalf("calls=%d, status=%d", calls.Load(), resp.StatusCode)
	}
}

func TestCompressedResponsesEarlyUpstreamRejectionDoesNotWaitForTail(t *testing.T) {
	for _, n := range []int{0, 17, 8192} {
		t.Run(fmt.Sprint(n), func(t *testing.T) { checkEarlyUploadEnd(t, n) })
	}
}

func checkEarlyUploadEnd(t *testing.T, size int) {
	plain := []byte(`{"stream":true,"pad":"` + strings.Repeat("x", 1024) + `"}`)
	var compressedBuf bytes.Buffer
	gzipWriter := gzip.NewWriter(&compressedBuf)
	for pos := 0; pos < len(plain); pos += 128 {
		end := min(pos+128, len(plain))
		if _, err := gzipWriter.Write(plain[pos:end]); err != nil {
			t.Fatal(err)
		}
		if err := gzipWriter.Flush(); err != nil {
			t.Fatal(err)
		}
	}
	if err := gzipWriter.Close(); err != nil {
		t.Fatal(err)
	}
	compressed := compressedBuf.Bytes()

	upstreamBody := strings.Repeat("x", size)
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var one [1]byte
		if _, err := r.Body.Read(one[:]); err != nil {
			t.Errorf("upstream prefix read: %v", err)
			return
		}
		if size == 0 {
			conn, _, err := w.(http.Hijacker).Hijack()
			if err != nil {
				t.Error(err)
				return
			}
			conn.Close()
			return
		}
		w.Header().Set("Connection", "close")
		w.Header().Set("Content-Length", fmt.Sprint(len(upstreamBody)))
		w.WriteHeader(http.StatusRequestEntityTooLarge)
		_, _ = io.WriteString(w, upstreamBody)
		w.(http.Flusher).Flush()
	}))
	defer up.Close()
	u, _ := url.Parse(up.URL)
	px := newProxy(config{upstream: u, wait: time.Second, idle: time.Second, maxBody: 32})
	front := httptest.NewServer(px)
	defer front.Close()
	fu, _ := url.Parse(front.URL)

	conn, err := net.Dial("tcp", fu.Host)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	_ = conn.SetDeadline(time.Now().Add(2 * time.Second))
	_, _ = fmt.Fprintf(conn, "POST /v1/responses HTTP/1.1\r\nHost: %s\r\nContent-Type: application/json\r\nContent-Encoding: gzip\r\nContent-Length: %d\r\n\r\n", fu.Host, len(compressed))
	if _, err := conn.Write(compressed[:len(compressed)-1]); err != nil {
		t.Fatal(err)
	}
	resp, err := http.ReadResponse(bufio.NewReader(conn), &http.Request{Method: http.MethodPost})
	if err != nil {
		t.Fatalf("upstream rejection waited for the withheld tail: %v", err)
	}
	want := http.StatusRequestEntityTooLarge
	if size == 0 {
		want = http.StatusBadGateway
	}
	if body := readAll(t, resp); resp.StatusCode != want || body != upstreamBody {
		t.Fatalf("status=%d body length=%d", resp.StatusCode, len(body))
	}
	deadline := time.Now().Add(time.Second)
	for len(px.decodeSlots) != 0 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	if got := len(px.decodeSlots); got != 0 {
		t.Fatalf("decoder slots still held: %d", got)
	}
}

func TestCompressedResponsesExpectContinueEarly413BodySurvives(t *testing.T) {
	const responseBody = "upstream rejection body"
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	upstreamErr := make(chan error, 1)
	go func() {
		conn, err := listener.Accept()
		if err != nil {
			upstreamErr <- err
			return
		}
		defer conn.Close()
		_ = conn.SetDeadline(time.Now().Add(2 * time.Second))
		req, err := http.ReadRequest(bufio.NewReader(conn))
		if err != nil {
			upstreamErr <- err
			return
		}
		if got := req.Header.Get("Expect"); got != "100-continue" {
			upstreamErr <- fmt.Errorf("Expect=%q", got)
			return
		}
		if _, err := fmt.Fprintf(conn, "HTTP/1.1 413 Payload Too Large\r\nConnection: close\r\nContent-Length: %d\r\n\r\n", len(responseBody)); err != nil {
			upstreamErr <- err
			return
		}
		time.Sleep(100 * time.Millisecond)
		if _, err := io.WriteString(conn, responseBody); err != nil {
			upstreamErr <- err
			return
		}
		upstreamErr <- nil
	}()

	front := httptest.NewServer(newProxy(config{
		upstream: &url.URL{Scheme: "http", Host: listener.Addr().String()},
		wait:     time.Second,
		idle:     time.Second,
		maxBody:  32,
	}))
	defer front.Close()
	plain := bytes.Repeat([]byte(" "), 1024)
	compressed := compressedUpload(t, "gzip", plain)
	req, _ := http.NewRequest(http.MethodPost, front.URL+"/v1/responses", bytes.NewReader(compressed))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Content-Encoding", "gzip")
	req.Header.Set("Expect", "100-continue")
	resp, err := front.Client().Do(req)
	if err != nil {
		t.Fatal(err)
	}
	if body := readAll(t, resp); resp.StatusCode != http.StatusRequestEntityTooLarge || body != responseBody {
		t.Fatalf("status=%d body=%q", resp.StatusCode, body)
	}
	if err := <-upstreamErr; err != nil {
		t.Fatal(err)
	}
}

func TestCompressedResponsesUpgradePostDoesNotHoldDecoderSlot(t *testing.T) {
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, "websocket rejected", http.StatusBadRequest)
	}))
	defer up.Close()
	u, _ := url.Parse(up.URL)
	px := newProxy(config{
		upstream: u, wait: time.Second, idle: time.Second, maxBody: 16,
		wsPingInterval: 100 * time.Millisecond, wsPingTimeout: 20 * time.Millisecond, wsHandshakeTimeout: time.Second,
	})
	front := httptest.NewServer(px)
	defer front.Close()
	fu, _ := url.Parse(front.URL)

	plain := []byte(`{"stream":true,"pad":"` + strings.Repeat("x", 256) + `"}`)
	compressed := compressedUpload(t, "gzip", plain)
	conn, err := net.Dial("tcp", fu.Host)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	_ = conn.SetDeadline(time.Now().Add(2 * time.Second))
	_, _ = fmt.Fprintf(conn, "POST /v1/responses HTTP/1.1\r\nHost: %s\r\nContent-Type: application/json\r\nContent-Encoding: gzip\r\nContent-Length: %d\r\nConnection: Upgrade\r\nUpgrade: websocket\r\n\r\n", fu.Host, len(compressed))
	if _, err := conn.Write(compressed); err != nil {
		t.Fatal(err)
	}
	resp, err := http.ReadResponse(bufio.NewReader(conn), &http.Request{Method: http.MethodPost})
	if err != nil {
		t.Fatal(err)
	}
	_ = readAll(t, resp)
	if resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("status=%d", resp.StatusCode)
	}
	if got := len(px.decodeSlots); got != 0 {
		t.Fatalf("decoder slots still held: %d", got)
	}
}

func TestCompressedResponsesSocketCloseWithoutPendingReadDoesNotInterrupt(t *testing.T) {
	slots := make(chan struct{}, 1)
	slots <- struct{}{}
	interrupted := make(chan struct{}, 1)
	body := &decodedRequestBody{
		limit:   &io.LimitedReader{R: io.NopCloser(bytes.NewReader(nil)), N: 1},
		slots:   slots,
		decoder: io.NopCloser(bytes.NewReader([]byte("x"))),
		wire:    bufio.NewReader(bytes.NewReader(nil)),
		interrupt: func() {
			interrupted <- struct{}{}
		},
	}
	client, server := net.Pipe()
	defer server.Close()
	conn := &uploadConn{Conn: client, body: body}
	if err := conn.Close(); err != nil {
		t.Fatal(err)
	}
	select {
	case <-interrupted:
		t.Fatal("socket close interrupted the downstream read with no decoder read pending")
	default:
	}
	if _, err := body.Read(make([]byte, 1)); !errors.Is(err, io.ErrClosedPipe) {
		t.Fatalf("future read err=%v, want %v", err, io.ErrClosedPipe)
	}
	if err := body.Close(); err != nil {
		t.Fatal(err)
	}
	if got := len(slots); got != 0 {
		t.Fatalf("decoder slots still held: %d", got)
	}
}

func TestCompressedResponsesLateOverflow(t *testing.T) {
	var calls, complete atomic.Int32
	p, _ := testProxy(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		if _, err := io.Copy(io.Discard, r.Body); err == nil {
			complete.Add(1)
		}
	}), time.Second, time.Second, 8<<20)
	payload := bytes.Repeat([]byte(" "), int(maxEncodedBodyBytes)+1)
	wire := compressedUpload(t, "gzip", payload)
	req, _ := http.NewRequest(http.MethodPost, p.URL+"/v1/responses", bytes.NewReader(wire))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Content-Encoding", "gzip")
	resp, err := p.Client().Do(req)
	if err != nil {
		t.Fatal(err)
	}
	_ = readAll(t, resp)
	p.Close()
	if resp.StatusCode != http.StatusRequestEntityTooLarge || calls.Load() != 1 || complete.Load() != 0 {
		t.Fatalf("status=%d calls=%d complete=%d", resp.StatusCode, calls.Load(), complete.Load())
	}
}

func TestCompressedResponsesInvalidHeaderDoesNotWaitForTail(t *testing.T) {
	var calls atomic.Int32
	p, _ := testProxy(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		w.WriteHeader(http.StatusNoContent)
	}), time.Second, time.Second, defaultMaxBody)
	u, _ := url.Parse(p.URL)
	conn, err := net.Dial("tcp", u.Host)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	_ = conn.SetDeadline(time.Now().Add(2 * time.Second))
	_, _ = fmt.Fprintf(conn, "POST /v1/responses HTTP/1.1\r\nHost: %s\r\nContent-Type: application/json\r\nContent-Encoding: gzip\r\nContent-Length: 100\r\n\r\n", u.Host)
	if _, err := conn.Write([]byte("0123456789")); err != nil {
		t.Fatal(err)
	}
	resp, err := http.ReadResponse(bufio.NewReader(conn), &http.Request{Method: http.MethodPost})
	if err != nil {
		t.Fatalf("local rejection waited for the withheld tail: %v", err)
	}
	_ = readAll(t, resp)
	if resp.StatusCode != http.StatusBadRequest || calls.Load() != 0 {
		t.Fatalf("status=%d upstream calls=%d", resp.StatusCode, calls.Load())
	}
}

func TestCompressedResponsesLateCorruptionDoesNotCompleteUpstream(t *testing.T) {
	plain := []byte(`{"stream":true,"pad":"` + strings.Repeat("x", 512) + `"}`)
	compressed := compressedUpload(t, "gzip", plain)
	compressed[len(compressed)-1] ^= 0xff
	type readOutcome struct {
		n   int
		err error
	}
	outcome := make(chan readOutcome, 1)
	p, _ := testProxy(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(r.Body)
		outcome <- readOutcome{len(body), err}
		http.Error(w, "incomplete upload", http.StatusInternalServerError)
	}), 5*time.Millisecond, time.Second, 32)
	req, _ := http.NewRequest(http.MethodPost, p.URL+"/v1/responses", bytes.NewReader(compressed))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Content-Encoding", "gzip")
	client := &http.Client{Timeout: 2 * time.Second}
	resp, err := client.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	_ = readAll(t, resp)
	if resp.StatusCode != http.StatusBadRequest {
		t.Errorf("late corruption status=%d, want 400", resp.StatusCode)
	}
	select {
	case got := <-outcome:
		if got.err == nil {
			t.Fatalf("upstream read a corrupt streamed body as complete (%d bytes)", got.n)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("upstream did not observe the aborted upload")
	}
}

func TestCompressedResponsesCancellationClosesUpstream(t *testing.T) {
	plain := []byte(`{"stream":true}`)
	compressed := compressedUpload(t, "zstd", plain)
	cancelled := make(chan struct{})
	p, _ := testProxy(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		w.(http.Flusher).Flush()
		<-r.Context().Done()
		close(cancelled)
	}), 5*time.Millisecond, time.Second, defaultMaxBody)
	ctx, cancel := context.WithCancel(context.Background())
	req, _ := http.NewRequestWithContext(ctx, http.MethodPost, p.URL+"/v1/responses", bytes.NewReader(compressed))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Content-Encoding", "zstd")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	cancel()
	resp.Body.Close()
	select {
	case <-cancelled:
	case <-time.After(time.Second):
		t.Fatal("compressed stream cancellation did not close upstream")
	}
}

func TestCompressedSSEIsInvalid(t *testing.T) {
	t.Run("fast response preserved", func(t *testing.T) {
		p, _ := testProxy(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "text/event-stream")
			w.Header().Set("Content-Encoding", "gzip")
			w.Header().Set("X-Upstream", "kept")
			w.WriteHeader(http.StatusAccepted)
			_, _ = io.WriteString(w, "compressed bytes")
		}), time.Second, time.Second, defaultMaxBody)
		client := &http.Client{Transport: &http.Transport{DisableCompression: true}}
		resp := request(t, client, http.MethodPost, p.URL+"/v1/responses", "application/json", `{"stream":true}`)
		if resp.StatusCode != http.StatusAccepted || resp.Header.Get("Content-Encoding") != "gzip" || resp.Header.Get("X-Upstream") != "kept" || readAll(t, resp) != "compressed bytes" {
			t.Fatal("compressed fast response changed")
		}
	})

	t.Run("slow response gets in-band error", func(t *testing.T) {
		p, _ := testProxy(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			time.Sleep(25 * time.Millisecond)
			w.Header().Set("Content-Type", "text/event-stream")
			w.Header().Set("Content-Encoding", "br")
			_, _ = io.WriteString(w, "compressed bytes")
		}), 5*time.Millisecond, time.Second, defaultMaxBody)
		resp := request(t, http.DefaultClient, http.MethodPost, p.URL+"/v1/responses", "application/json", `{"stream":true}`)
		body := readAll(t, resp)
		if resp.StatusCode != http.StatusOK || !strings.HasSuffix(body, string(errorFrame(streamResponses))) || strings.Contains(body, "compressed bytes") {
			t.Fatalf("status=%d body=%q", resp.StatusCode, body)
		}
	})
}

func TestEOFAndCancellationStop(t *testing.T) {
	t.Run("EOF has no trailing heartbeat", func(t *testing.T) {
		p, _ := testProxy(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "text/event-stream")
			_, _ = io.WriteString(w, "data: done\n\n")
		}), 100*time.Millisecond, 5*time.Millisecond, defaultMaxBody)
		resp := request(t, http.DefaultClient, http.MethodPost, p.URL+"/v1/responses", "application/json", `{"stream":true}`)
		if body := readAll(t, resp); body != "data: done\n\n" {
			t.Fatalf("body=%q", body)
		}
	})

	t.Run("cancel closes upstream", func(t *testing.T) {
		cancelled := make(chan struct{})
		p, _ := testProxy(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "text/event-stream")
			w.(http.Flusher).Flush()
			<-r.Context().Done()
			close(cancelled)
		}), 5*time.Millisecond, time.Second, defaultMaxBody)
		ctx, cancel := context.WithCancel(context.Background())
		req, _ := http.NewRequestWithContext(ctx, http.MethodPost, p.URL+"/v1/responses", strings.NewReader(`{"stream":true}`))
		req.Header.Set("Content-Type", "application/json")
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		cancel()
		resp.Body.Close()
		select {
		case <-cancelled:
		case <-time.After(time.Second):
			t.Fatal("upstream context not cancelled")
		}
	})

	t.Run("cancel during post-creation idle closes upstream", func(t *testing.T) {
		cancelled := make(chan struct{})
		p, _ := testProxy(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "text/event-stream")
			_, _ = io.WriteString(w, "data: {\"type\":\"response.created\"}\n\n")
			w.(http.Flusher).Flush()
			<-r.Context().Done()
			close(cancelled)
		}), time.Second, 5*time.Millisecond, defaultMaxBody)
		resp := request(t, http.DefaultClient, http.MethodPost, p.URL+"/v1/responses", "application/json", `{"stream":true}`)
		reader := bufio.NewReader(resp.Body)
		readFrame(t, reader) // real creation
		readFrame(t, reader) // idle heartbeat
		resp.Body.Close()
		select {
		case <-cancelled:
		case <-time.After(time.Second):
			t.Fatal("upstream context not cancelled during idle")
		}
	})
}

func TestIneligibleMalformedAndBodyCapPassThrough(t *testing.T) {
	var calls atomic.Int32
	p, _ := testProxy(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		body, _ := io.ReadAll(r.Body)
		w.WriteHeader(207)
		_, _ = w.Write(body)
	}), 10*time.Millisecond, time.Second, 12)
	cases := []struct {
		path string
		ct   string
		body string
	}{
		{"/other", "application/json", `{"stream":true}`},
		{"/v1/responses", "application/json", `{"stream":`},
		{"/v1/responses", "text/plain", `{"stream":true}`},
		{"/v1/responses", "application/json", `{"stream":true,"long":"preserved"}`},
	}
	for _, tc := range cases {
		resp := request(t, http.DefaultClient, http.MethodPost, p.URL+tc.path, tc.ct, tc.body)
		if resp.StatusCode != 207 || readAll(t, resp) != tc.body {
			t.Fatalf("pass-through failed for %q", tc.body)
		}
	}
	if calls.Load() != int32(len(cases)) {
		t.Fatalf("calls=%d", calls.Load())
	}
}

func TestHopHeadersStripped(t *testing.T) {
	p, _ := testProxy(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("X-Remove-Me") != "" || r.Header.Get("Connection") != "" || r.Header.Get("Upgrade") != "" {
			t.Errorf("request hop headers leaked: %v", r.Header)
		}
		if r.Header.Get("Accept-Encoding") != "identity" {
			t.Errorf("Accept-Encoding=%q", r.Header.Get("Accept-Encoding"))
		}
		w.Header().Set("Connection", "X-Response-Hop")
		w.Header().Set("X-Response-Hop", "remove")
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = io.WriteString(w, "data: ok\n\n")
	}), 100*time.Millisecond, time.Second, defaultMaxBody)
	req, _ := http.NewRequest(http.MethodPost, p.URL+"/v1/responses", strings.NewReader(`{"stream":true}`))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Connection", "X-Remove-Me")
	req.Header.Set("X-Remove-Me", "secret")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	if resp.Header.Get("X-Response-Hop") != "" {
		t.Fatalf("response hop header leaked: %v", resp.Header)
	}
	_ = readAll(t, resp)
}

func TestHealthAndHealthcheck(t *testing.T) {
	p, _ := testProxy(t, http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}), time.Second, time.Second, defaultMaxBody)
	resp := request(t, http.DefaultClient, http.MethodGet, p.URL+"/healthz", "", "")
	if resp.StatusCode != 200 || readAll(t, resp) != "ok\n" {
		t.Fatal("health endpoint failed")
	}
	u, _ := url.Parse(p.URL)
	if err := healthcheck(u.Host); err != nil {
		t.Fatal(err)
	}
	if err := healthcheck(u.Port()); err != nil {
		t.Fatal(err)
	}
}

func TestKindForProtocolAliases(t *testing.T) {
	cases := map[string]streamKind{
		"/v1/responses":                streamResponses,
		"/responses":                   streamResponses,
		"/backend-api/codex/responses": streamResponses,
		"/v1/chat/completions":         streamChat,
		"/v1/messages":                 streamMessages,
		"/antigravity/v1/messages":     streamMessages,
	}
	for path, want := range cases {
		if got := kindFor(http.MethodPost, path); got != want {
			t.Errorf("kindFor(POST, %q) = %d, want %d", path, got, want)
		}
	}
	for _, path := range []string{"/v1/responses/response-id", "/backend-api/codex/responses/response-id", "/antigravity/v1/messages/count_tokens"} {
		if got := kindFor(http.MethodPost, path); got != streamNone {
			t.Errorf("kindFor(POST, %q) = %d, want none", path, got)
		}
	}
	if got := kindFor(http.MethodGet, "/responses"); got != streamNone {
		t.Errorf("kindFor(GET, /responses) = %d, want none", got)
	}
}

func TestRouteParsersAndGate(t *testing.T) {
	v4Default := []byte("Iface Destination Gateway Flags RefCnt Use Metric Mask MTU Window IRTT\neth0 00000000 0100000A 0003 0 0 0 00000000 0 0 0\n")
	v6Default := []byte(strings.Repeat("0", 32) + " 00 " + strings.Repeat("0", 32) + " 00 " + strings.Repeat("0", 32) + " 00000000 00000000 00000001 00000003 eth0\n")
	if !hasDefaultRoute(v4Default, nil) || !hasDefaultRoute(nil, v6Default) {
		t.Fatal("default route not detected")
	}
	nonDefaultV4 := []byte("Iface Destination Gateway Flags RefCnt Use Metric Mask MTU Window IRTT\neth0 00000000 0100000A 0003 0 0 0 000000FF 0 0 0\n")
	if hasDefaultRoute(nonDefaultV4, nil) {
		t.Fatal("0.0.0.0/8 must not be treated as default")
	}
	loopbackV6 := bytes.Replace(v6Default, []byte("eth0"), []byte("lo"), 1)
	if hasDefaultRoute([]byte("Iface Destination\n"), loopbackV6) {
		t.Fatal("loopback IPv6 default must be allowed")
	}
	fsys := fstest.MapFS{
		"route":      {Data: []byte("Iface Destination\n")},
		"ipv6_route": {Data: loopbackV6},
	}
	if err := waitForNoDefaultRoute(fsys, time.Millisecond); err != nil {
		t.Fatal(err)
	}
}

func TestBackgroundStreamDelayedUpstreamErrorStaysRealHTTP(t *testing.T) {
	for _, path := range []string{"/v1/responses", "/backend-api/codex/responses"} {
		t.Run(path, func(t *testing.T) {
			const errBody = `{"error":{"message":"insufficient credits","type":"invalid_request_error","code":"insufficient_quota"}}`
			p, _ := testProxy(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				time.Sleep(40 * time.Millisecond) // silent past HEADER_WAIT below
				w.Header().Set("Content-Type", "application/json")
				w.Header().Set("X-Upstream-Reason", "kept")
				w.WriteHeader(http.StatusTooManyRequests)
				_, _ = io.WriteString(w, errBody)
			}), 5*time.Millisecond, time.Second, defaultMaxBody)
			resp := request(t, http.DefaultClient, http.MethodPost, p.URL+path, "application/json", `{"stream":true,"background":true}`)
			got := readAll(t, resp)
			if resp.StatusCode != http.StatusTooManyRequests || resp.Header.Get("X-Upstream-Reason") != "kept" || got != errBody {
				t.Fatalf("status=%d header=%q body=%q", resp.StatusCode, resp.Header.Get("X-Upstream-Reason"), got)
			}
		})
	}
}

func TestBackgroundStreamSilentSuccessHasNoSyntheticFrames(t *testing.T) {
	const frame1 = "data: {\"type\":\"response.created\",\"response\":{\"id\":\"resp_bg1\"}}\n\n"
	const frame2 = "data: {\"type\":\"response.completed\"}\n\n"
	release := make(chan struct{})
	p, _ := testProxy(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		time.Sleep(40 * time.Millisecond) // silent past HEADER_WAIT below
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = io.WriteString(w, frame1)
		w.(http.Flusher).Flush()
		select {
		case <-release:
		case <-r.Context().Done():
			return
		}
		_, _ = io.WriteString(w, frame2)
	}), 5*time.Millisecond, time.Second, defaultMaxBody)
	released := false
	defer func() {
		if !released {
			close(release)
		}
	}()
	resp := request(t, http.DefaultClient, http.MethodPost, p.URL+"/v1/responses", "application/json", `{"stream":true,"background":true}`)
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK || resp.Header.Get("Content-Type") != "text/event-stream" {
		t.Fatalf("status=%d content-type=%q", resp.StatusCode, resp.Header.Get("Content-Type"))
	}
	first := make(chan string, 1)
	go func() {
		data, _ := io.ReadAll(io.LimitReader(resp.Body, int64(len(frame1))))
		first <- string(data)
	}()
	select {
	case got := <-first:
		if got != frame1 {
			t.Fatalf("first frame=%q want %q", got, frame1)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("no real upstream frame arrived")
	}
	select {
	case <-release:
		t.Fatal("first frame arrived only after upstream finished")
	default:
	}
	close(release)
	released = true
	rest, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatal(err)
	}
	if got := frame1 + string(rest); got != frame1+frame2 || strings.Contains(got, "response.in_progress") {
		t.Fatalf("body=%q", got)
	}
}

func TestKeepaliveExceptionClassificationIsExact(t *testing.T) {
	t.Run("foreground responses startup frame remains", func(t *testing.T) {
		p, _ := testProxy(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			time.Sleep(40 * time.Millisecond)
			w.Header().Set("Content-Type", "text/event-stream")
			_, _ = io.WriteString(w, "data: real\n\n")
		}), 5*time.Millisecond, time.Second, defaultMaxBody)
		resp := request(t, http.DefaultClient, http.MethodPost, p.URL+"/v1/responses", "application/json", `{"stream":true}`)
		body := readAll(t, resp)
		if resp.StatusCode != 200 || body != ": keepalive\n\ndata: real\n\n" {
			t.Fatalf("status=%d body=%q", resp.StatusCode, body)
		}
	})
	t.Run("string background value stays foreground", func(t *testing.T) {
		const reason = "insufficient credits"
		p, _ := testProxy(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			time.Sleep(40 * time.Millisecond)
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusTooManyRequests)
			_, _ = io.WriteString(w, `{"error":{"message":"`+reason+`"}}`)
		}), 5*time.Millisecond, time.Second, defaultMaxBody)
		resp := request(t, http.DefaultClient, http.MethodPost, p.URL+"/v1/responses", "application/json", `{"stream":true,"background":"true"}`)
		body := readAll(t, resp)
		if resp.StatusCode != 200 || !strings.Contains(body, reason) || !strings.Contains(body, `"type":"error"`) {
			t.Fatalf("status=%d body=%q", resp.StatusCode, body)
		}
	})
	t.Run("chat background stream keeps keepalive", func(t *testing.T) {
		p, _ := testProxy(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			time.Sleep(40 * time.Millisecond)
			w.Header().Set("Content-Type", "text/event-stream")
			_, _ = io.WriteString(w, "data: real\n\n")
		}), 5*time.Millisecond, time.Second, defaultMaxBody)
		resp := request(t, http.DefaultClient, http.MethodPost, p.URL+"/v1/chat/completions", "application/json", `{"stream":true,"background":true}`)
		body := readAll(t, resp)
		if resp.StatusCode != 200 || !strings.Contains(body, ": keepalive") || !strings.Contains(body, "data: real") {
			t.Fatalf("status=%d body=%q", resp.StatusCode, body)
		}
	})
	t.Run("background non-stream keeps final response", func(t *testing.T) {
		p, _ := testProxy(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			time.Sleep(40 * time.Millisecond)
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(207)
			_, _ = io.WriteString(w, `{"ok":true}`)
		}), 5*time.Millisecond, 10*time.Millisecond, defaultMaxBody)
		resp := request(t, http.DefaultClient, http.MethodPost, p.URL+"/v1/responses", "application/json", `{"stream":false,"background":true}`)
		if resp.StatusCode != 207 || readAll(t, resp) != `{"ok":true}` {
			t.Fatalf("status=%d", resp.StatusCode)
		}
	})
}

func TestStandardResumeGetAndCancelStayTransparent(t *testing.T) {
	type upstreamCall struct {
		method, path, query string
	}
	calls := make(chan upstreamCall, 4)
	p, _ := testProxy(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls <- upstreamCall{r.Method, r.URL.Path, r.URL.RawQuery}
		if r.Method == http.MethodGet {
			w.Header().Set("Content-Type", "text/event-stream")
			_, _ = io.WriteString(w, "data: {\"type\":\"response.created\"}\n\ndata: {\"type\":\"response.completed\"}\n\n")
			return
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(200)
		_, _ = io.WriteString(w, `{"status":"cancelled"}`)
	}), time.Second, time.Second, defaultMaxBody)

	t.Run("resume GET keeps exact path and query", func(t *testing.T) {
		resp := request(t, http.DefaultClient, http.MethodGet, p.URL+"/v1/responses/resp_bg1?stream=true&starting_after=17", "", "")
		body := readAll(t, resp)
		call := <-calls
		if call.method != http.MethodGet || call.path != "/v1/responses/resp_bg1" || call.query != "stream=true&starting_after=17" {
			t.Fatalf("upstream saw %+v", call)
		}
		want := "data: {\"type\":\"response.created\"}\n\ndata: {\"type\":\"response.completed\"}\n\n"
		if resp.StatusCode != 200 || body != want || strings.Contains(body, "response.in_progress") {
			t.Fatalf("status=%d body=%q", resp.StatusCode, body)
		}
	})
	t.Run("cancel POST stays transparent", func(t *testing.T) {
		resp := request(t, http.DefaultClient, http.MethodPost, p.URL+"/v1/responses/resp_bg1/cancel", "application/json", `{}`)
		body := readAll(t, resp)
		call := <-calls
		if call.method != http.MethodPost || call.path != "/v1/responses/resp_bg1/cancel" {
			t.Fatalf("upstream saw %+v", call)
		}
		if resp.StatusCode != 200 || body != `{"status":"cancelled"}` {
			t.Fatalf("status=%d body=%q", resp.StatusCode, body)
		}
	})
}

func TestResumeGetClientCancelReachesUpstream(t *testing.T) {
	cancelled := make(chan struct{})
	p, _ := testProxy(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		w.(http.Flusher).Flush()
		<-r.Context().Done()
		close(cancelled)
	}), time.Second, time.Second, defaultMaxBody)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	req, _ := http.NewRequestWithContext(ctx, http.MethodGet, p.URL+"/v1/responses/resp_bg1?stream=true&starting_after=3", nil)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	cancel()
	resp.Body.Close()
	select {
	case <-cancelled:
	case <-time.After(time.Second):
		t.Fatal("client cancellation did not reach upstream")
	}
}

func TestWebSocketStyleUpgradePassThrough(t *testing.T) {
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !strings.EqualFold(r.Header.Get("Upgrade"), "testproto") {
			t.Errorf("upgrade=%q", r.Header.Get("Upgrade"))
		}
		hj, ok := w.(http.Hijacker)
		if !ok {
			t.Fatal("upstream cannot hijack")
		}
		conn, rw, err := hj.Hijack()
		if err != nil {
			t.Error(err)
			return
		}
		defer conn.Close()
		_, _ = rw.WriteString("HTTP/1.1 101 Switching Protocols\r\nConnection: Upgrade\r\nUpgrade: testproto\r\n\r\n")
		_ = rw.Flush()
		line, _ := rw.ReadString('\n')
		_, _ = rw.WriteString("echo:" + line)
		_ = rw.Flush()
	}))
	defer up.Close()
	u, _ := url.Parse(up.URL)
	front := httptest.NewServer(newProxy(config{upstream: u, wait: time.Second, idle: time.Second, maxBody: defaultMaxBody}))
	defer front.Close()
	fu, _ := url.Parse(front.URL)
	conn, err := net.Dial("tcp", fu.Host)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	fmt.Fprintf(conn, "GET /socket HTTP/1.1\r\nHost: %s\r\nConnection: Upgrade\r\nUpgrade: testproto\r\n\r\n", fu.Host)
	rw := bufio.NewReadWriter(bufio.NewReader(conn), bufio.NewWriter(conn))
	resp, err := http.ReadResponse(rw.Reader, &http.Request{Method: http.MethodGet})
	if err != nil {
		t.Fatal(err)
	}
	if resp.StatusCode != http.StatusSwitchingProtocols {
		t.Fatalf("status=%d", resp.StatusCode)
	}
	_, _ = rw.WriteString("hello\n")
	_ = rw.Flush()
	line, err := rw.ReadString('\n')
	if err != nil || line != "echo:hello\n" {
		t.Fatalf("line=%q err=%v", line, err)
	}
}
