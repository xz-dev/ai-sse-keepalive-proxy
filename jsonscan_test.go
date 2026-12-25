package main

import (
	"strings"
	"testing"
)

func scanJSONChunks(input string, size int) inspectMode {
	var scanner jsonUploadScanner
	for pos := 0; pos < len(input); pos += size {
		end := pos + size
		if end > len(input) {
			end = len(input)
		}
		scanner.Write([]byte(input[pos:end]))
	}
	return scanner.finish()
}

func TestJSONUploadScannerClassification(t *testing.T) {
	cases := []struct {
		name  string
		input string
		want  inspectMode
	}{
		{"stream", `{"stream":true}`, modeStream},
		{"whitespace", " \n\t{\"stream\" : true}\r\n ", modeStream},
		{"background", `{"stream":true,"background":true}`, modePassThrough},
		{"background false", `{"stream":true,"background":false}`, modeStream},
		{"background string", `{"stream":true,"background":"true"}`, modeStream},
		{"background repeated", `{"stream":true,"background":true,"background":false}`, modePassThrough},
		{"mixed case background", `{"stream":true,"Background":true}`, modePassThrough},
		{"cursor", `{"stream":true,"starting_after":0}`, modePassThrough},
		{"utf8", `{"stream":true,"input":"你好"}`, modeStream},
		{"bad utf8", "{\"stream\":true,\"input\":\"\xff\"}", modePassThrough},
		{"stream false", `{"stream":false}`, modeNonStream},
		{"stream missing", `{"input":"x"}`, modeNonStream},
		{"stream null", `{"stream":null}`, modeNonStream},
		{"stream string", `{"stream":"true"}`, modePassThrough},
		{"stream object", `{"stream":{}}`, modePassThrough},
		{"duplicate false last", `{"stream":true,"stream":false}`, modePassThrough},
		{"duplicate true last", `{"stream":false,"stream":true}`, modePassThrough},
		{"duplicate null last", `{"stream":true,"stream":null}`, modePassThrough},
		{"duplicate bad first", `{"stream":"true","stream":true}`, modePassThrough},
		{"nested stream", `{"input":{"stream":true,"background":true}}`, modeNonStream},
		{"escaped stream key", `{"st\u0072eam":true}`, modeStream},
		{"literal folded cursor", `{"stream":true,"ſtarting_after":0}`, modePassThrough},
		{"escaped folded cursor", `{"stream":true,"\u017ftarting_after":0}`, modePassThrough},
		{"literal folded alias", `{"stream":true,"ſtream":false}`, modePassThrough},
		{"escaped folded alias", `{"stream":true,"\u017ftream":false}`, modePassThrough},
		{"escaped background key", `{"stream":true,"backg\u0072ound":true}`, modePassThrough},
		{"escaped newline is not n", `{"stream":true,"backgrou\nd":true}`, modeStream},
		{"trailing garbage", `{"stream":true} x`, modePassThrough},
		{"truncated", `{"stream":true`, modePassThrough},
		{"root array", `[{"stream":true}]`, modePassThrough},
		{"empty", ``, modePassThrough},
		{"valid number field", `{"stream":true,"n":-12.5e+2}`, modeStream},
		{"bad leading zero", `{"stream":true,"n":01}`, modePassThrough},
		{"bad fraction", `{"stream":true,"n":1.}`, modePassThrough},
		{"bad exponent", `{"stream":true,"n":1e+}`, modePassThrough},
		{"bad escape", `{"stream":true,"s":"\x"}`, modePassThrough},
		{"raw control", "{\"stream\":true,\"s\":\"a\n\"}", modePassThrough},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			for _, size := range []int{1, 3, 4096} {
				if got := scanJSONChunks(tc.input, size); got != tc.want {
					t.Fatalf("chunk %d: mode=%d want %d", size, got, tc.want)
				}
			}
		})
	}
}

func TestJSONUploadScannerLargeStringDoesNotCopyValue(t *testing.T) {
	input := `{"stream":true,"input":"` + strings.Repeat("x", 1<<20) + `","background":false}`
	for _, size := range []int{1, 997, 32 << 10} {
		if got := scanJSONChunks(input, size); got != modeStream {
			t.Fatalf("chunk %d: mode=%d", size, got)
		}
	}
}

func TestJSONUploadScannerStreamingWriteDoesNotAllocate(t *testing.T) {
	var scanner jsonUploadScanner
	scanner.Write([]byte(`{"stream":true,"input":"`))
	chunk := []byte(strings.Repeat("x", 4096))
	if allocs := testing.AllocsPerRun(100, func() {
		scanner.Write(chunk)
	}); allocs != 0 {
		t.Fatalf("scanner write allocations=%v", allocs)
	}
}

func TestJSONUploadScannerDepthBound(t *testing.T) {
	input := `{"stream":true,"nested":` + strings.Repeat("[", maxInspectJSONDepth) + strings.Repeat("]", maxInspectJSONDepth) + `}`
	if got := scanJSONChunks(input, 4096); got != modePassThrough {
		t.Fatalf("over-deep mode=%d", got)
	}
	input = `{"stream":true,"nested":` + strings.Repeat("[", maxInspectJSONDepth-2) + strings.Repeat("]", maxInspectJSONDepth-2) + `}`
	if got := scanJSONChunks(input, 4096); got != modeStream {
		t.Fatalf("bounded-depth mode=%d", got)
	}
}
