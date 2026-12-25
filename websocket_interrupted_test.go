package main

import (
	"bytes"
	"compress/flate"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"testing"
	"time"

	"github.com/coder/websocket"
)

// Hold the client reader after the library acknowledged Close but before
// it can return the peer's code to the relay.
type delayedCloseListener struct {
	net.Listener
	hold    <-chan struct{}
	entered chan struct{}
}

func (l delayedCloseListener) Accept() (net.Conn, error) {
	c, err := l.Listener.Accept()
	if err != nil {
		return nil, err
	}
	return &delayedCloseConn{c, l}, nil
}

type delayedCloseConn struct {
	net.Conn
	gate delayedCloseListener
}

func (c *delayedCloseConn) Close() error {
	err := c.Conn.Close()
	close(c.gate.entered)
	<-c.gate.hold
	return err
}

// The Go 1.26 inflater can defer the CloseError until after coder closes the
// socket. Capture the masked Close on the actual upstream leg as well.
type uploadCloseListener struct{ net.Listener }

type uploadCloseConn struct {
	net.Conn
	tail [8]byte
}

func (l uploadCloseListener) Accept() (net.Conn, error) {
	c, err := l.Listener.Accept()
	if err != nil {
		return nil, err
	}
	return &uploadCloseConn{Conn: c}, nil
}

func (c *uploadCloseConn) Read(p []byte) (int, error) {
	n, err := c.Conn.Read(p)
	k := min(n, len(c.tail))
	copy(c.tail[:], c.tail[k:])
	copy(c.tail[len(c.tail)-k:], p[n-k:n])
	return n, err
}

func (c *uploadCloseConn) goingAway() bool {
	b := c.tail
	return b[0] == 0x88 && b[1] == 0x82 && binary.BigEndian.Uint16(b[6:])^binary.BigEndian.Uint16(b[2:4]) == uint16(websocket.StatusGoingAway)
}

// Use real upgrades on both legs. Only the sender goes below the WebSocket
// API, to disconnect at a deterministic point inside a frame.
func TestWSInterruptedMessage(t *testing.T) {
	for _, upload := range []bool{true, false} {
		faults := []string{"aligned", "partial", "fragment", "deflate", "complete"}
		if upload {
			faults = append(faults, "no-ack", "reverse-write", "peer-close", "close-race")
		}
		for _, fault := range faults {
			t.Run(fmt.Sprintf("upload=%t/%s", upload, fault), func(t *testing.T) {
				ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				defer cancel()
				backend := make(chan *websocket.Conn, 1)
				rawBackend := make(chan net.Conn, 1)
				up := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					conn, err := websocket.Accept(w, r, &websocket.AcceptOptions{CompressionMode: websocket.CompressionContextTakeover})
					if err != nil {
						t.Error(err)
						return
					}
					backend <- conn
				}))
				up.Config.ConnState = func(c net.Conn, state http.ConnState) {
					if state == http.StateHijacked {
						rawBackend <- c
					}
				}
				if upload && fault == "deflate" {
					up.Listener = uploadCloseListener{up.Listener}
				}
				up.Start()
				defer up.Close()
				u, _ := url.Parse(up.URL)
				cfg := wsProxyCfg(u)
				cfg.wsPingInterval = time.Minute
				p := newProxy(cfg)
				front := httptest.NewUnstartedServer(p)
				hold := make(chan struct{})
				entered := make(chan struct{})
				if fault == "close-race" {
					front.Listener = delayedCloseListener{front.Listener, hold, entered}
				}
				gate := &controlledWriteGate{entered: make(chan struct{}), release: make(chan struct{}), closed: make(chan struct{})}
				if fault == "reverse-write" {
					front.Listener = &controlledWriteListener{Listener: front.Listener, gate: gate}
				}
				front.Start()
				defer front.Close()
				defer func() {
					if hold != nil {
						close(hold)
					}
				}()
				rawClient := make(chan net.Conn, 1)
				tr := &http.Transport{DialContext: func(ctx context.Context, network, addr string) (net.Conn, error) {
					conn, err := new(net.Dialer).DialContext(ctx, network, addr)
					rawClient <- conn
					return conn, err
				}}
				mode := websocket.CompressionDisabled
				if fault == "deflate" {
					mode = websocket.CompressionContextTakeover
				}
				client, resp, err := websocket.Dial(ctx, "ws"+front.URL[4:]+"/responses", &websocket.DialOptions{
					HTTPClient: &http.Client{Transport: tr}, CompressionMode: mode,
				})
				if err != nil {
					t.Fatal(err)
				}
				defer client.CloseNow()
				server := <-backend
				defer server.CloseNow()
				if fault == "deflate" && resp.Header.Get("Sec-WebSocket-Extensions") == "" {
					t.Fatal("expected compression negotiation")
				}
				sender, receiver, wire := client, server, <-rawClient
				if !upload {
					sender, receiver, wire = server, client, <-rawBackend
				}
				receiver.SetReadLimit(-1)
				if err := sender.Write(ctx, websocket.MessageText, []byte("ready")); err != nil {
					t.Fatal(err)
				}
				if _, data, err := receiver.Read(ctx); err != nil || string(data) != "ready" {
					t.Fatalf("prior message: %d bytes, err=%v", len(data), err)
				}

				plain := bytes.Repeat([]byte("abc中"), 32000)
				payload := bytes.Clone(plain)
				op := byte(0x81) // FIN + text
				cut := 4 * wsCopyBufferSize
				switch fault {
				case "partial":
					cut += 16000
				case "fragment", "peer-close", "reverse-write", "close-race":
					op = 0x01 // the continuation never arrives
					cut = len(payload)
				case "deflate":
					op |= 0x40
					var b bytes.Buffer
					z, _ := flate.NewWriter(&b, flate.NoCompression)
					_, _ = z.Write(plain)
					_ = z.Flush()
					payload = bytes.Clone(b.Bytes()[:b.Len()-4])
					_ = z.Close()
				case "complete":
					cut = len(payload)
				}
				header := binary.BigEndian.AppendUint64([]byte{op, 127}, uint64(len(payload)))
				if upload {
					header[1] |= 0x80
					key := []byte{0x82, 0xa1, 0x5d, 0x79}
					header = append(header, key...)
					for i := range payload {
						payload[i] ^= key[i%4]
					}
				}
				if err := wire.SetWriteDeadline(time.Now().Add(3 * time.Second)); err != nil {
					t.Fatal(err)
				}
				if _, err := wire.Write(append(header, payload[:cut]...)); err != nil {
					t.Fatal(err)
				}
				if fault == "reverse-write" || fault == "peer-close" || fault == "close-race" {
					_, rd, err := server.Reader(ctx)
					if err != nil {
						t.Fatal(err)
					}
					if _, err := io.CopyN(io.Discard, rd, 1024); err != nil {
						t.Fatal(err)
					}
					want := websocket.StatusGoingAway
					if fault == "reverse-write" {
						// Fail only the proxy's client-bound write. The upload is still open.
						gate.closeOnce.Do(func() { close(gate.closed) })
						if err := server.Write(ctx, websocket.MessageText, []byte("prior reply")); err != nil {
							t.Fatal(err)
						}
					} else {
						want = websocket.StatusPolicyViolation
						if err := client.Close(want, "private"); err != nil {
							t.Fatal(err)
						}
					}
					if fault == "close-race" {
						select {
						case <-entered:
						case <-ctx.Done():
							t.Fatal("client did not acknowledge close")
						}
						p.wsMu.Lock()
						var done <-chan struct{}
						for s := range p.wsSessions {
							done = s.done
						}
						p.wsMu.Unlock()
						if err := server.Write(ctx, websocket.MessageText, []byte("prior reply")); err != nil {
							t.Fatal(err)
						}
						select {
						case <-done:
						case <-ctx.Done():
							t.Fatal("reverse relay did not start teardown")
						}
						close(hold)
						hold = nil
					}
					_, err = io.Copy(io.Discard, rd)
					var ce websocket.CloseError
					if !errors.As(err, &ce) || ce.Code != want || ce.Reason != "" {
						t.Fatalf("expected upstream close %d without reason, got %v", want, err)
					}
					return
				}
				_ = wire.Close()
				if fault == "no-ack" {
					// Drain the wire without answering the Close. The proxy must
					// force teardown before the library's 5s handshake timeout.
					peer := <-rawBackend
					if err := peer.SetReadDeadline(time.Now().Add(4 * time.Second)); err != nil {
						t.Fatal(err)
					}
					if n, err := io.Copy(io.Discard, peer); err != nil || n == 0 {
						t.Fatalf("stalled cancellation: %d bytes, err=%v", n, err)
					}
					return
				}
				typ, got, err := receiver.Read(ctx)
				if fault == "complete" {
					if err != nil || typ != websocket.MessageText || !bytes.Equal(got, plain) {
						t.Fatalf("lost final message: %d bytes, err=%v", len(got), err)
					}
					return
				}
				if err == nil || ctx.Err() != nil || websocket.CloseStatus(err) == websocket.StatusNormalClosure {
					t.Fatalf("interrupted message: %d bytes, err=%v", len(got), err)
				}
				if upload && fault == "deflate" {
					peer := (<-rawBackend).(*uploadCloseConn)
					if !peer.goingAway() {
						t.Fatalf("missing masked 1001 Close without reason on upstream wire: %v", err)
					}
					if !errors.Is(err, net.ErrClosed) && websocket.CloseStatus(err) != websocket.StatusGoingAway {
						t.Fatalf("unexpected compressed upload termination: %v", err)
					}
				} else if upload && websocket.CloseStatus(err) != websocket.StatusGoingAway {
					t.Fatalf("upstream did not receive the upload cancellation: %v", err)
				}
				if upload && fault != "deflate" && len(got) == 0 {
					t.Fatal("expected streamed fragments before the interruption")
				}
				if !bytes.HasPrefix(plain, got) {
					t.Fatalf("corrupted prefix (%d bytes)", len(got))
				}
			})
		}
	}
}
