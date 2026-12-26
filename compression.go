package main

import (
	"bufio"
	"bytes"
	"compress/gzip"
	"compress/zlib"
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/andybalholm/brotli"
	"github.com/klauspost/compress/zstd"
)

// Only decoded uploads have this additional budget. Identity admission stays unchanged.
const maxEncodedBodyBytes int64 = 16 << 20

func uploadReader(coding string, src *bufio.Reader) (io.ReadCloser, error) {
	switch coding {
	case "gzip":
		return gzip.NewReader(src)
	case "deflate":
		return zlib.NewReader(src)
	case "br":
		return io.NopCloser(brotli.NewReader(src)), nil
	case "zstd":
		d, err := zstd.NewReader(src, zstd.WithDecoderConcurrency(1),
			zstd.WithDecoderMaxMemory(uint64(maxEncodedBodyBytes)), zstd.WithDecodeBuffersBelow(0))
		if err != nil {
			return nil, err
		}
		return d.IOReadCloser(), nil
	default:
		return nil, errors.New("unsupported coding")
	}
}

// Distinguish a request read failure from an upstream transport failure after dispatch.
type uploadError struct{ error }

func (e *uploadError) Unwrap() error { return e.error }

// Transport can wait for its upload writer before returning a disconnect.
// Wake that reader at socket close, without imposing an upload timeout.
type uploadConn struct {
	net.Conn
	body *decodedRequestBody
}

func (c *uploadConn) Close() error {
	err := c.Conn.Close()
	b := c.body
	b.mu.Lock()
	defer b.mu.Unlock()
	if !b.closed && !b.complete {
		b.disconnected = true
		if b.readDone != nil {
			b.interrupt()
		}
	}
	return err
}

func (b *decodedRequestBody) transport(base *http.Transport) *http.Transport {
	// Never let this upload's interrupt callback follow a pooled socket to another request.
	t := base.Clone()
	t.DisableKeepAlives = true
	t.DialContext = func(ctx context.Context, network, addr string) (net.Conn, error) {
		conn, err := base.DialContext(ctx, network, addr)
		if err != nil {
			return nil, err
		}
		return &uploadConn{Conn: conn, body: b}, nil
	}
	return t
}

type decodedRequestBody struct {
	limit        *io.LimitedReader
	disconnected bool
	prefix       *bytes.Reader
	slots        chan struct{}
	decoder      io.ReadCloser
	wire         *bufio.Reader
	interrupt    func()
	mu           sync.Mutex
	once         sync.Once
	closed       bool
	readDone     chan struct{}
	complete     bool
}

func (b *decodedRequestBody) Read(p []byte) (n int, err error) {
	b.mu.Lock()
	if b.closed {
		b.mu.Unlock()
		return 0, http.ErrBodyReadAfterClose
	}
	if b.disconnected {
		b.mu.Unlock()
		return 0, io.ErrClosedPipe
	}
	// A bounded inspection can leave a prefix to replay even after EOF.
	if b.prefix != nil && b.prefix.Len() > 0 {
		b.mu.Unlock()
		return b.prefix.Read(p)
	}
	b.prefix = nil
	if b.complete {
		b.mu.Unlock()
		return 0, io.EOF
	}
	done := make(chan struct{})
	b.readDone = done
	b.mu.Unlock()
	defer func() {
		b.mu.Lock()
		if b.limit.N == 0 {
			err = &uploadError{&http.MaxBytesError{Limit: maxEncodedBodyBytes}}
		} else if b.disconnected && err != nil {
			err = io.ErrClosedPipe
		}
		if err == io.EOF {
			b.complete = true
			b.releaseDecoder()
		}
		b.readDone = nil
		close(done)
		b.mu.Unlock()
	}()

	n, err = b.decoder.Read(p)
	if err == io.EOF {
		// zlib stops at its trailer; require the end of the HTTP body as well.
		if _, err = b.wire.ReadByte(); err == nil {
			err = errors.New("trailing data after compressed stream")
		}
	}
	if err != nil && err != io.EOF {
		return n, &uploadError{err}
	}
	return n, err
}

// Read releases at validated EOF; Close waits for any pending Read first.
func (b *decodedRequestBody) releaseDecoder() {
	if b.decoder != nil {
		_ = b.decoder.Close()
		b.decoder = nil
		<-b.slots
	}
}

func (b *decodedRequestBody) Close() error {
	b.once.Do(func() {
		b.mu.Lock()
		b.closed = true
		done := b.readDone
		interrupt := b.interrupt
		complete := b.complete
		b.mu.Unlock()
		if !complete && interrupt != nil {
			interrupt()
		}
		if done != nil {
			<-done
		}
		b.releaseDecoder()
	})
	return nil
}

func hasSignedOrDigestedBody(r *http.Request) bool {
	for _, name := range []string{"Content-Digest", "Repr-Digest", "Digest", "Content-MD5", "Signature", "Signature-Input", "X-Amz-Content-Sha256"} {
		if len(r.Header.Values(name)) != 0 {
			return true
		}
	}
	return len(r.Trailer) != 0 || strings.HasPrefix(strings.ToLower(r.Header.Get("Authorization")), "aws4-") || r.URL.Query().Has("X-Amz-Signature")
}

// Decode a single known coding. An opaque representation cannot be inspected as JSON.
func (p *proxy) prepareCompressedUpload(w http.ResponseWriter, r *http.Request) (int, bool) {
	values := r.Header.Values("Content-Encoding")
	if len(values) == 0 {
		return 0, true
	}
	if len(values) != 1 {
		return 0, false
	}
	coding := strings.ToLower(strings.TrimSpace(values[0]))
	if coding == "identity" {
		return 0, true
	}
	if (coding != "gzip" && coding != "deflate" && coding != "br" && coding != "zstd") || hasSignedOrDigestedBody(r) {
		return 0, false
	}
	if r.ContentLength > maxEncodedBodyBytes {
		return http.StatusRequestEntityTooLarge, false
	}
	select {
	case p.decodeSlots <- struct{}{}:
	default:
		return http.StatusServiceUnavailable, false
	}
	// Keep the wire count outside codecs that translate limit errors into EOF.
	limit := &io.LimitedReader{R: r.Body, N: maxEncodedBodyBytes + 1}
	wire := bufio.NewReader(limit)
	decoder, err := uploadReader(coding, wire)
	if err != nil {
		<-p.decodeSlots
		if limit.N == 0 {
			return http.StatusRequestEntityTooLarge, false
		}
		return compressedUploadErrorStatus(err), false
	}
	interrupt := func() {
		_ = http.NewResponseController(w).SetReadDeadline(time.Now())
	}
	r.Body = &decodedRequestBody{limit: limit, slots: p.decodeSlots, decoder: http.MaxBytesReader(nil, decoder, maxEncodedBodyBytes), wire: wire, interrupt: interrupt}
	r.Header.Del("Content-Encoding")
	r.Header.Del("Content-Length")
	r.ContentLength = -1
	r.GetBody = nil
	r.TransferEncoding = nil
	return 0, true
}

func compressedUploadErrorStatus(err error) int {
	var limit *http.MaxBytesError
	if errors.As(err, &limit) || errors.Is(err, zstd.ErrWindowSizeExceeded) || errors.Is(err, zstd.ErrDecoderSizeExceeded) {
		return http.StatusRequestEntityTooLarge
	}
	return http.StatusBadRequest
}

func uploadProxyError(w http.ResponseWriter, _ *http.Request, err error) {
	var upload *uploadError
	if errors.As(err, &upload) {
		rejectUpload(w, compressedUploadErrorStatus(upload))
		return
	}
	w.WriteHeader(http.StatusBadGateway)
}

func rejectUpload(w http.ResponseWriter, status int) {
	// Do not let a rejected fixed-length upload tie up the connection while its
	// unread tail is drained after the response has already been determined.
	_ = http.NewResponseController(w).SetReadDeadline(time.Now())
	if status == http.StatusServiceUnavailable {
		http.Error(w, "upload decoder busy", status)
	} else if status == http.StatusRequestEntityTooLarge {
		http.Error(w, "request body too large", status)
	} else {
		http.Error(w, "invalid compressed request body", status)
	}
}
