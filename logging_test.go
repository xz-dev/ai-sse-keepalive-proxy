package main

import (
	"bytes"
	"log"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestLoggingResponsesPaths(t *testing.T) {
	var logs bytes.Buffer
	defer log.SetOutput(log.Writer())
	log.SetOutput(&logs)
	for _, tc := range []struct{ method, target, want string }{
		{"GET", "/v1/responses/secret?stream=true&starting_after=secret", "/v1/responses/[redacted]"},
		{"POST", "/responses/opaque/cancel?token=secret", "/responses/[redacted]/cancel"},
		{"POST", "/backend-api/codex/respon%73es/sec%2Fret/%63ancel", "/backend-api/codex/responses/[redacted]/cancel"},
		{"GET", "/v1%2Fresponses%2Fsecret%3Fmore", "/v1/responses/[redacted]"},
		{"GET", "/v1//responses//secret/extra", "/v1/responses/[redacted]"},
		{"GET", "/responses/secret/../other", "/responses/[redacted]"},
		{"POST", "/v1/responses?token=secret", "/v1/responses"},
		{"POST", "/v1/responses/compact", "/v1/responses/compact"},
		{"GET", "/v1/responses-other/id", "/v1/responses-other/id"},
		{"GET", "/healthz?token=secret", "/healthz"},
	} {
		logs.Reset()
		r := httptest.NewRequest(tc.method, tc.target, nil)
		before := *r.URL
		logging(http.HandlerFunc(func(w http.ResponseWriter, got *http.Request) {
			if *got.URL != before || got.RequestURI != tc.target {
				t.Fatal("request changed before forwarding")
			}
			w.WriteHeader(http.StatusAccepted)
		})).ServeHTTP(httptest.NewRecorder(), r)
		if *r.URL != before || r.RequestURI != tc.target {
			t.Fatal("request changed after logging")
		}
		want := "method=" + tc.method + " path=" + tc.want + " status=202 duration="
		if !strings.Contains(logs.String(), want) || strings.Contains(logs.String(), "secret") {
			t.Errorf("%s: got %q, want %q", tc.target, logs.String(), want)
		}
	}
}
