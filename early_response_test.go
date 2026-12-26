package main

import (
	"bufio"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"syscall"
	"testing"
	"time"
)

func TestInspectionBeforeEarlyResponseWins(t *testing.T) {
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		w.WriteHeader(http.StatusNoContent)
	}))
	defer up.Close()
	body := newInspectingUploadBody(io.NopCloser(strings.NewReader(`{"stream":true}`)), uploadPrimer{})
	req, err := http.NewRequest(http.MethodPost, up.URL, io.NopCloser(body))
	if err != nil {
		t.Fatal(err)
	}
	// Let both notifications arrive before consuming the inspection.
	got := <-startUpstream(up.Client(), req, body)
	if got.err != nil {
		t.Fatal(got.err)
	}
	defer got.response.Body.Close()
	if inspection := <-body.done; inspection.early || inspection.mode != modeStream {
		t.Fatalf("completed inspection lost: %+v", inspection)
	}
}

func TestResponsesEarlyRejectionWire(t *testing.T) {
	for _, truncated := range []bool{false, true} {
		t.Run(fmt.Sprintf("truncated=%v", truncated), func(t *testing.T) {
			up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if _, err := io.CopyN(io.Discard, r.Body, 1); err != nil {
					t.Error(err)
					return
				}
				c, _, err := w.(http.Hijacker).Hijack()
				if err != nil {
					t.Error(err)
					return
				}
				defer c.Close()
				fmt.Fprint(c, "HTTP/1.1 413 Payload Too Large\r\nConnection: close\r\n")
				if truncated {
					fmt.Fprint(c, "Transfer-Encoding: chunked\r\n\r\n4\r\npart\r\n")
				} else {
					fmt.Fprint(c, "Content-Length: 0\r\n\r\n")
				}
				// Signal EOF without resetting the socket over unread upload bytes.
				if err := c.(*net.TCPConn).CloseWrite(); err != nil {
					t.Error(err)
				}
				_ = c.SetReadDeadline(time.Now().Add(2 * time.Second))
				_, _ = io.Copy(io.Discard, c)
			}))
			defer up.Close()
			u, _ := url.Parse(up.URL)
			front := httptest.NewServer(newProxy(config{upstream: u, wait: time.Second, idle: time.Second, maxBody: 32}))
			defer front.Close()
			conn, err := net.Dial("tcp", front.Listener.Addr().String())
			if err != nil {
				t.Fatal(err)
			}
			defer conn.Close()
			_ = conn.SetDeadline(time.Now().Add(2 * time.Second))
			fmt.Fprintf(conn, "POST /v1/responses HTTP/1.1\r\nHost: test\r\nContent-Type: application/json\r\nContent-Length: 20000\r\n\r\n%s", strings.Repeat(" ", 8192))
			resp, err := http.ReadResponse(bufio.NewReader(conn), &http.Request{Method: http.MethodPost})
			if err != nil {
				t.Fatal(err)
			}
			defer resp.Body.Close()
			body, err := io.ReadAll(resp.Body)
			if resp.StatusCode != 413 {
				t.Fatalf("status=%d", resp.StatusCode)
			}
			if truncated {
				// Aborting with an unfinished upload can reset the downstream TCP connection.
				if string(body) != "part" || !(errors.Is(err, io.ErrUnexpectedEOF) || errors.Is(err, syscall.ECONNRESET)) {
					t.Fatalf("body=%q err=%v", body, err)
				}
			} else if len(body) != 0 || err != nil {
				t.Fatalf("body=%q err=%v", body, err)
			}
		})
	}
}
