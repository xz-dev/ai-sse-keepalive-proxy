package main

import (
	"bytes"
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/coder/websocket"
)

type wsKeepaliveFixture struct {
	frontURL string
	upstream chan string
	events   chan string
	front    *httptest.Server
	up       *httptest.Server
	proxy    *proxy
}

// startWSKeepaliveFixture accepts one upstream socket, reports complete client
// messages to the fixture. Test cases control downstream events through the
// events channel. The fixture may buffer small test messages; the proxy still streams them.
func startWSKeepaliveFixture(t *testing.T, interval time.Duration, enabled bool) *wsKeepaliveFixture {
	t.Helper()
	return startWSKeepaliveFixtureWithPing(t, interval, enabled, time.Minute)
}

func startWSKeepaliveFixtureWithPing(t *testing.T, interval time.Duration, enabled bool, pingInterval time.Duration) *wsKeepaliveFixture {
	t.Helper()
	f := &wsKeepaliveFixture{
		upstream: make(chan string, 8),
		events:   make(chan string, 8),
	}
	f.up = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := websocket.Accept(w, r, &websocket.AcceptOptions{CompressionMode: websocket.CompressionContextTakeover})
		if err != nil {
			return
		}
		defer conn.CloseNow()
		conn.SetReadLimit(-1)
		go func() {
			for {
				select {
				case event := <-f.events:
					if err := conn.Write(r.Context(), websocket.MessageText, []byte(event)); err != nil {
						return
					}
				case <-r.Context().Done():
					return
				}
			}
		}()
		for {
			_, reader, err := conn.Reader(r.Context())
			if err != nil {
				return
			}
			data, err := io.ReadAll(reader)
			if err != nil {
				return
			}
			f.upstream <- string(data)
		}
	}))
	t.Cleanup(f.up.Close)
	u, err := url.Parse(f.up.URL)
	if err != nil {
		t.Fatal(err)
	}
	cfg := wsProxyCfg(u)
	cfg.wsPingInterval = pingInterval
	if pingInterval > 0 && cfg.wsPingTimeout >= pingInterval {
		cfg.wsPingTimeout = pingInterval / 2
	}
	cfg.wsResponsesKeepalive = enabled
	cfg.wsResponsesKeepaliveInterval = interval
	f.proxy = newProxy(cfg)
	f.front = httptest.NewServer(f.proxy)
	t.Cleanup(f.front.Close)
	f.frontURL = "ws" + f.front.URL[4:]
	return f
}

func dialWSKeepalive(t *testing.T, f *wsKeepaliveFixture, path string) *websocket.Conn {
	t.Helper()
	return dialWSKeepaliveMode(t, f, path, websocket.CompressionDisabled, nil)
}

func dialWSKeepaliveMode(t *testing.T, f *wsKeepaliveFixture, path string, compression websocket.CompressionMode, onPing func(context.Context, []byte) bool) *websocket.Conn {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	conn, _, err := websocket.Dial(ctx, f.frontURL+path, &websocket.DialOptions{
		HTTPHeader:      http.Header{"User-Agent": []string{"unversioned-fixture"}},
		CompressionMode: compression,
		OnPingReceived:  onPing,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.CloseNow() })
	conn.SetReadLimit(-1)
	return conn
}

func expectUpstreamWSMessage(t *testing.T, f *wsKeepaliveFixture, want string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	select {
	case got := <-f.upstream:
		if got != want {
			t.Fatalf("upstream message=%q want %q", got, want)
		}
	case <-ctx.Done():
		t.Fatalf("upstream did not receive %q", want)
	}
}

// wsTextMessages owns the client reader for the whole test. Unlike a read
// with a timeout context, an idle assertion does not poison the socket, so the
// same connection can continue after "no heartbeat" checks.
func wsTextMessages(conn *websocket.Conn) <-chan string {
	messages := make(chan string, 32)
	go func() {
		defer close(messages)
		for {
			typ, data, err := conn.Read(context.Background())
			if err != nil {
				return
			}
			if typ == websocket.MessageText {
				messages <- string(data)
			}
		}
	}()
	return messages
}

func readWSChannel(t *testing.T, messages <-chan string, timeout time.Duration) string {
	t.Helper()
	select {
	case got, ok := <-messages:
		if !ok {
			t.Fatal("websocket reader ended")
		}
		return got
	case <-time.After(timeout):
		t.Fatal("timed out waiting for websocket message")
		return ""
	}
}

func expectWSChannelTimeout(t *testing.T, messages <-chan string, timeout time.Duration) {
	t.Helper()
	select {
	case got, ok := <-messages:
		if !ok {
			t.Fatal("websocket reader ended")
		}
		t.Fatalf("unexpected websocket message %q", got)
	case <-time.After(timeout):
	}
}

// Regression for #65 startup silence: on each exact Responses WS path the
// proxy emits the neutral OpenCode-shaped application heartbeat before the
// first real event, never sends it upstream, and stops after the terminal.
func TestWSResponsesBusyWriterSkipsTickAndStops(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := &wsSession{responsesTurn: newWSResponsesTurnTracker(), done: make(chan struct{})}
		s.responsesTurn.clientMessage(websocket.MessageText, "response.create", true, time.Now(), time.Now())
		s.downWriteMu.Lock()
		defer s.downWriteMu.Unlock()
		stopped := make(chan struct{})
		go func() {
			defer close(stopped)
			s.responsesKeepalive(time.Second)
		}()
		time.Sleep(3 * time.Second)
		close(s.done)
		synctest.Wait()
		select {
		case <-stopped:
		default:
			t.Fatal("heartbeat waited for the busy writer during shutdown")
		}
	})
}

func TestWSResponsesKeepaliveStartupSilence(t *testing.T) {
	const (
		interval = 40 * time.Millisecond
		create   = `{"type":"response.create","model":"m","input":"x"}`
		created  = `{"type":"response.created","response":{"id":"resp_1"}}`
		complete = `{"type":"response.completed","response":{"id":"resp_1"}}`
	)
	for _, path := range []string{"/responses", "/v1/responses", "/backend-api/codex/responses"} {
		t.Run(path, func(t *testing.T) {
			f := startWSKeepaliveFixture(t, interval, true)
			conn := dialWSKeepalive(t, f, path)
			messages := wsTextMessages(conn)
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			defer cancel()
			if err := conn.Write(ctx, websocket.MessageText, []byte(create)); err != nil {
				t.Fatal(err)
			}
			expectUpstreamWSMessage(t, f, create)

			if got := readWSChannel(t, messages, 2*time.Second); got != `{"type":"keepalive"}` {
				t.Fatalf("first downstream message=%q, want exact keepalive", got)
			}
			f.events <- created
			f.events <- complete
			if got := readWSChannel(t, messages, 2*time.Second); got != created {
				t.Fatalf("created=%q", got)
			}
			if got := readWSChannel(t, messages, 2*time.Second); got != complete {
				t.Fatalf("completed=%q", got)
			}
			expectWSChannelTimeout(t, messages, 3*interval)
			select {
			case extra := <-f.upstream:
				t.Fatalf("proxy wrote synthetic or replayed traffic upstream: %q", extra)
			default:
			}
		})
	}
}

func TestWSResponsesAmbiguousCreateDisablesLaterTicks(t *testing.T) {
	for _, overlap := range []bool{false, true} {
		tracker := newWSResponsesTurnTracker()
		start := time.Now()
		if overlap {
			tracker.clientMessage(websocket.MessageText, "response.create", true, start, start)
			// The first turn ends after the second upload starts but before its FIN.
			tracker.downstreamMessage(websocket.MessageText, "response.completed", true, start.Add(2*time.Second))
		}
		tracker.clientMessage(websocket.MessageText, "response.create", overlap, start.Add(time.Second), start.Add(3*time.Second))
		tracker.clientMessage(websocket.MessageText, "response.create", true, start.Add(4*time.Second), start.Add(5*time.Second))
		if tracker.due(start.Add(time.Minute), time.Second) {
			t.Errorf("unresolved earlier create allowed heartbeat (overlap=%t)", overlap)
		}
	}
}

func TestWSResponsesSilenceStartsAtFlush(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		tr := newWSResponsesTurnTracker()
		create := func() { tr.clientMessage(websocket.MessageText, "response.create", true, time.Now(), time.Now()) }
		create()
		delta := &wsTypeInspector{buf: []byte(`{"type":"response.output_text.delta"}`)}
		if err := tr.finishDownstream(websocket.MessageText, delta, func() error {
			time.Sleep(24 * time.Second)
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		interval := 25 * time.Second
		if delay := tr.nextDelay(time.Now(), interval); delay != interval {
			t.Fatalf("remaining silence: %v", delay)
		}
		terminal := &wsTypeInspector{buf: []byte(`{"type":"response.completed"}`)}
		if err := tr.finishDownstream(websocket.MessageText, terminal, func() error {
			time.Sleep(time.Millisecond)
			create()
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		if !tr.due(time.Now().Add(interval), interval) {
			t.Fatal("next turn lost while FIN was returning")
		}
	})
}

func TestWSResponsesUnknownTerminalDuringUpload(t *testing.T) {
	tracker := newWSResponsesTurnTracker()
	start := time.Now()
	tracker.downstreamMessage(websocket.MessageText, "", false, start.Add(time.Second))
	tracker.clientMessage(websocket.MessageText, "response.create", true, start, start.Add(2*time.Second))
	if tracker.due(start.Add(time.Minute), time.Second) {
		t.Fatal("unknown response during upload allowed a late heartbeat")
	}
}

func TestWSTypeInspectorRejectsAmbiguousEnvelopes(t *testing.T) {
	for _, msg := range []string{
		`{"type":"response.create","type":"response.cancel"}`,
		`{"type":"response.create"} {}`,
		`{"type":"response.create"}` + "\v",
		`{"type":"response.create","input":"`,
		`{"pad":"` + strings.Repeat("x", wsTypeInspectCap) + `","type":"response.create"}`,
	} {
		i := &wsTypeInspector{buf: make([]byte, 0, wsTypeInspectCap)}
		i.observe([]byte(msg))
		if typ, ok := i.messageType(); ok {
			t.Errorf("ambiguous envelope accepted as %q", typ)
		}
	}
}

func TestWSTypeInspectorLeadingTypeLargeMessage(t *testing.T) {
	inspector := &wsTypeInspector{buf: make([]byte, 0, wsTypeInspectCap)}
	inspector.observe([]byte(`{"type":"response.create","input":"`))
	inspector.observe(bytes.Repeat([]byte("x"), wsTypeInspectCap))
	inspector.observe([]byte(`"}`))
	typ, ok := inspector.messageType()
	if !ok || typ != "response.create" {
		t.Fatalf("leading type=%q ok=%t", typ, ok)
	}

	inspector = &wsTypeInspector{buf: make([]byte, 0, wsTypeInspectCap)}
	inspector.observe([]byte(`{"input":{"type":"nested"},"type":"response.create"}`))
	typ, ok = inspector.messageType()
	if !ok || typ != "response.create" {
		t.Fatalf("nested prefix confused top-level type=%q ok=%t", typ, ok)
	}
}

func TestWSResponsesKeepaliveMidTurnGapAndLateError(t *testing.T) {
	const (
		interval = 40 * time.Millisecond
		create   = `{"type":"response.create","model":"m","input":"x"}`
		created  = `{"type":"response.created","response":{"id":"resp_1"}}`
		delta    = `{"type":"response.output_text.delta","delta":"x"}`
	)
	for _, tc := range []struct {
		name  string
		first string
		final string
	}{
		{"mid-turn gap", created, `{"type":"response.completed","response":{"id":"resp_1"}}`},
		{"late error", created, `{"type":"error","status":504,"error":{"message":"late"}}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := startWSKeepaliveFixture(t, interval, true)
			conn := dialWSKeepalive(t, f, "/v1/responses")
			messages := wsTextMessages(conn)
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			defer cancel()
			if err := conn.Write(ctx, websocket.MessageText, []byte(create)); err != nil {
				t.Fatal(err)
			}
			expectUpstreamWSMessage(t, f, create)
			f.events <- tc.first
			if got := readWSChannel(t, messages, 2*time.Second); got != tc.first {
				t.Fatalf("first event=%q", got)
			}
			// A real event resets the idle interval even when the first event was
			// already delivered; the next message during silence is synthetic.
			if got := readWSChannel(t, messages, 2*time.Second); got != `{"type":"keepalive"}` {
				t.Fatalf("mid-turn message=%q, want exact keepalive", got)
			}
			f.events <- delta
			if got := readWSChannel(t, messages, 2*time.Second); got != delta {
				t.Fatalf("delta=%q", got)
			}
			f.events <- tc.final
			if got := readWSChannel(t, messages, 2*time.Second); got != tc.final {
				t.Fatalf("final event changed: %q", got)
			}
			expectWSChannelTimeout(t, messages, 3*interval)
		})
	}
}

func TestWSResponsesKeepaliveDisabledAndIneligiblePath(t *testing.T) {
	const (
		interval = 35 * time.Millisecond
		create   = `{"type":"response.create","model":"m","input":"x"}`
		complete = `{"type":"response.completed","response":{"id":"resp_1"}}`
	)
	for _, tc := range []struct {
		name    string
		path    string
		enabled bool
	}{
		{"disabled exact path", "/v1/responses", false},
		{"unrelated path", "/v1/chat/completions", true},
		{"trailing slash is not exact", "/v1/responses/", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := startWSKeepaliveFixture(t, interval, tc.enabled)
			conn := dialWSKeepalive(t, f, tc.path)
			messages := wsTextMessages(conn)
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			defer cancel()
			if err := conn.Write(ctx, websocket.MessageText, []byte(create)); err != nil {
				t.Fatal(err)
			}
			expectUpstreamWSMessage(t, f, create)
			expectWSChannelTimeout(t, messages, 3*interval)
			f.events <- complete
			if got := readWSChannel(t, messages, 2*time.Second); got != complete {
				t.Fatalf("terminal not forwarded unchanged: %q", got)
			}
		})
	}
}

// A terminal observed before the next create is a clean turn boundary: the
// socket can be reused and the next unambiguous turn gets its own idle timer.
func TestWSResponsesKeepaliveSequentialTurnAfterTerminal(t *testing.T) {
	const (
		interval = 35 * time.Millisecond
		create1  = `{"type":"response.create","input":"one"}`
		create2  = `{"type":"response.create","input":"two"}`
		complete = `{"type":"response.completed","response":{"id":"resp_1"}}`
	)
	f := startWSKeepaliveFixture(t, interval, true)
	conn := dialWSKeepalive(t, f, "/responses")
	messages := wsTextMessages(conn)
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := conn.Write(ctx, websocket.MessageText, []byte(create1)); err != nil {
		t.Fatal(err)
	}
	expectUpstreamWSMessage(t, f, create1)
	f.events <- complete
	if got := readWSChannel(t, messages, 2*time.Second); got != complete {
		t.Fatalf("terminal=%q", got)
	}
	if err := conn.Write(ctx, websocket.MessageText, []byte(create2)); err != nil {
		t.Fatal(err)
	}
	expectUpstreamWSMessage(t, f, create2)
	if got := readWSChannel(t, messages, 2*time.Second); got != `{"type":"keepalive"}` {
		t.Fatalf("second turn first message=%q, want keepalive", got)
	}
}

// Creates pipelined before the prior terminal/cancellation boundary are
// transparently relayed but are not eligible for synthetic application events.
func TestWSResponsesKeepaliveTurnBoundaryRaces(t *testing.T) {
	const (
		interval = 35 * time.Millisecond
		create1  = `{"type":"response.create","input":"one"}`
		create2  = `{"type":"response.create","input":"two"}`
		cancel   = `{"type":"response.cancel"}`
		complete = `{"type":"response.completed","response":{"id":"resp_1"}}`
	)
	write := func(conn *websocket.Conn, body string) {
		t.Helper()
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		if err := conn.Write(ctx, websocket.MessageText, []byte(body)); err != nil {
			t.Fatal(err)
		}
	}

	t.Run("second create before terminal", func(t *testing.T) {
		f := startWSKeepaliveFixture(t, interval, true)
		conn := dialWSKeepalive(t, f, "/responses")
		messages := wsTextMessages(conn)
		write(conn, create1)
		expectUpstreamWSMessage(t, f, create1)
		write(conn, create2)
		expectUpstreamWSMessage(t, f, create2)
		expectWSChannelTimeout(t, messages, 3*interval)
		f.events <- complete
		if got := readWSChannel(t, messages, 2*time.Second); got != complete {
			t.Fatalf("terminal=%q", got)
		}
	})

	t.Run("cancel stops then terminal re-enables next turn", func(t *testing.T) {
		f := startWSKeepaliveFixture(t, interval, true)
		conn := dialWSKeepalive(t, f, "/responses")
		messages := wsTextMessages(conn)
		write(conn, create1)
		expectUpstreamWSMessage(t, f, create1)
		write(conn, cancel)
		expectUpstreamWSMessage(t, f, cancel)
		expectWSChannelTimeout(t, messages, 2*interval)
		f.events <- complete
		if got := readWSChannel(t, messages, 2*time.Second); got != complete {
			t.Fatalf("terminal=%q", got)
		}
		write(conn, create2)
		expectUpstreamWSMessage(t, f, create2)
		if got := readWSChannel(t, messages, 2*time.Second); got != `{"type":"keepalive"}` {
			t.Fatalf("post-cancel turn message=%q, want keepalive", got)
		}
	})

	t.Run("create pipelined before cancellation terminal is ambiguous", func(t *testing.T) {
		f := startWSKeepaliveFixture(t, interval, true)
		conn := dialWSKeepalive(t, f, "/responses")
		messages := wsTextMessages(conn)
		write(conn, create1)
		expectUpstreamWSMessage(t, f, create1)
		write(conn, cancel)
		expectUpstreamWSMessage(t, f, cancel)
		write(conn, create2)
		expectUpstreamWSMessage(t, f, create2)
		expectWSChannelTimeout(t, messages, 3*interval)
		f.events <- complete
		if got := readWSChannel(t, messages, 2*time.Second); got != complete {
			t.Fatalf("terminal=%q", got)
		}
	})
}

// A leading type is enough for an arbitrarily large create: inspection stays
// bounded while both terminated legs carry compressed, fragmented plaintext.
func TestWSResponsesKeepaliveCompressedFragmentedLargeCreate(t *testing.T) {
	const interval = 50 * time.Millisecond
	f := startWSKeepaliveFixture(t, interval, true)
	conn := dialWSKeepaliveMode(t, f, "/v1/responses", websocket.CompressionContextTakeover, nil)
	messages := wsTextMessages(conn)

	input := strings.Repeat("a", (8<<20)+1)
	create := `{"type":"response.create","input":"` + input + `"}`
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	defer cancel()
	writer, err := conn.Writer(ctx, websocket.MessageText)
	if err != nil {
		t.Fatal(err)
	}
	for len(create) > 0 {
		n := min(len(create), 64<<10)
		if _, err := writer.Write([]byte(create[:n])); err != nil {
			t.Fatalf("fragmented upload write: %v", err)
		}
		create = create[n:]
	}
	if err := writer.Close(); err != nil {
		t.Fatal(err)
	}

	select {
	case got := <-f.upstream:
		if len(got) <= 8<<20 || !strings.HasPrefix(got, `{"type":"response.create","input":"`) {
			t.Fatalf("large create corrupted: len=%d prefix=%.40q", len(got), got)
		}
	case <-ctx.Done():
		t.Fatal("upstream did not receive fragmented large create")
	}
	if got := readWSChannel(t, messages, 3*time.Second); got != `{"type":"keepalive"}` {
		t.Fatalf("post-upload message=%q, want keepalive", got)
	}
}

// Synthetic application writes are downstream traffic but not evidence of real
// upstream output. They must not reset the separate control Ping cadence.
func TestWSResponsesKeepaliveDoesNotResetControlPingClock(t *testing.T) {
	const interval = 35 * time.Millisecond
	f := startWSKeepaliveFixture(t, interval, true)
	conn := dialWSKeepalive(t, f, "/v1/responses")
	messages := wsTextMessages(conn)
	f.proxy.wsMu.Lock()
	if len(f.proxy.wsSessions) != 1 {
		f.proxy.wsMu.Unlock()
		t.Fatalf("sessions=%d, want 1", len(f.proxy.wsSessions))
	}
	var session *wsSession
	for session = range f.proxy.wsSessions {
	}
	f.proxy.wsMu.Unlock()
	before := session.lastDownWrite.Load()

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	create := `{"type":"response.create","input":"x"}`
	if err := conn.Write(ctx, websocket.MessageText, []byte(create)); err != nil {
		t.Fatal(err)
	}
	expectUpstreamWSMessage(t, f, create)
	if got := readWSChannel(t, messages, 2*time.Second); got != `{"type":"keepalive"}` {
		t.Fatalf("message=%q, want keepalive", got)
	}
	if after := session.lastDownWrite.Load(); after != before {
		t.Fatalf("synthetic keepalive reset control-ping clock: before=%d after=%d", before, after)
	}
}
