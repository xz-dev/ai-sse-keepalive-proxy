module github.com/xz-dev/ai-sse-keepalive-proxy

go 1.26

require (
	github.com/andybalholm/brotli v1.3.0
	github.com/coder/websocket v1.8.17
	github.com/klauspost/compress v1.20.5
)

// Remove when a release includes coder/websocket#579 (truncated message reads).
// The fork's pseudo-version reflects its tags, not the v1.8.17 base of the PR.
replace github.com/coder/websocket v1.8.17 => github.com/Grivn/websocket v1.8.16-0.20261218162544-33c22cbfdf34
