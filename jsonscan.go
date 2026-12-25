package main

import (
	"strings"
	"unicode/utf8"
)

// maxInspectJSONDepth bounds the parser stack independently of upload size.
// Deeper JSON is passed through without heartbeat eligibility.
const maxInspectJSONDepth = 128

const (
	jsonRootValue uint8 = iota
	jsonRootEnd
	jsonObjKeyOrEnd
	jsonObjKey
	jsonObjColon
	jsonObjValue
	jsonObjCommaOrEnd
	jsonArrValueOrEnd
	jsonArrValue
	jsonArrCommaOrEnd
)

const (
	jsonScalarNone uint8 = iota
	jsonScalarString
	jsonScalarLiteral
	jsonScalarNumber
)

const (
	jsonLitTrue uint8 = iota
	jsonLitFalse
	jsonLitNull
)

const (
	jsonNumNegative uint8 = iota
	jsonNumZero
	jsonNumInteger
	jsonNumFractionStart
	jsonNumFraction
	jsonNumExponentStart
	jsonNumExponentSign
	jsonNumExponent
)

const (
	jsonValueMissing uint8 = iota
	jsonValueTrue
	jsonValueFalse
	jsonValueNull
	jsonValueOther
)

const (
	uploadKeyNone uint8 = iota
	uploadKeyStream
	uploadKeyBackground
	uploadKeyAmbiguous
	uploadKeyOther
)

// jsonUploadScanner validates one JSON value in fixed storage while the upload
// is forwarded. Only unambiguous top-level control fields can enable heartbeats.
type jsonUploadScanner struct {
	stack      [maxInspectJSONDepth]uint8
	depth      int
	root       uint8
	scalar     uint8
	stringKey  bool
	escape     bool
	unicode    int
	unicodeVal int
	literal    uint8
	literalPos int
	number     uint8
	key        uploadKeyMatcher
	currentKey uint8

	invalid    bool
	rootObject bool
	stream     uint8
	background uint8
	runeBytes  [utf8.UTFMax]byte
	runeSize   int
}

type uploadKeyMatcher struct {
	// A Unicode fold can use more bytes than the corresponding ASCII key.
	buf [len("starting_after") * utf8.UTFMax]byte
	n   int
}

func (m *uploadKeyMatcher) reset() { m.n = 0 }

func (m *uploadKeyMatcher) feed(c byte) {
	if m.n < len(m.buf) {
		m.buf[m.n] = c
		m.n++
	} else {
		m.n = len(m.buf) + 1
	}
}

func (m *uploadKeyMatcher) result() uint8 {
	if m.n > len(m.buf) {
		return uploadKeyOther
	}
	key := string(m.buf[:m.n])
	switch key {
	case "stream":
		return uploadKeyStream
	case "background":
		return uploadKeyBackground
	}
	if strings.EqualFold(key, "stream") || strings.EqualFold(key, "background") || strings.EqualFold(key, "starting_after") {
		return uploadKeyAmbiguous
	}
	return uploadKeyOther
}

func isJSONSpace(c byte) bool {
	return c == ' ' || c == '\t' || c == '\n' || c == '\r'
}

func isJSONDelimiter(c byte) bool {
	return isJSONSpace(c) || c == ',' || c == ']' || c == '}'
}

func (s *jsonUploadScanner) Write(p []byte) {
	for _, c := range p {
		if s.invalid {
			return
		}
		if c >= utf8.RuneSelf || s.runeSize != 0 {
			s.runeBytes[s.runeSize] = c
			s.runeSize++
			part := s.runeBytes[:s.runeSize]
			if utf8.FullRune(part) {
				if !utf8.Valid(part) {
					s.invalid = true
					return
				}
				s.runeSize = 0
			}
		}
		s.step(c)
	}
}

func (s *jsonUploadScanner) step(c byte) {
	if s.scalar == jsonScalarNumber {
		if s.consumeNumber(c) {
			return
		}
		if !isJSONDelimiter(c) || !s.finishNumber() {
			s.invalid = true
			return
		}
	} else if s.scalar != jsonScalarNone {
		s.consumeScalar(c)
		return
	}

	if isJSONSpace(c) {
		return
	}
	if s.depth == 0 {
		if s.root != jsonRootValue {
			s.invalid = true
			return
		}
		s.startValue(c)
		return
	}

	ctx := s.stack[s.depth-1]
	switch ctx {
	case jsonObjKeyOrEnd:
		if c == '}' {
			s.closeContainer()
		} else if c == '"' {
			s.startString(true)
		} else {
			s.invalid = true
		}
	case jsonObjKey:
		if c == '"' {
			s.startString(true)
		} else {
			s.invalid = true
		}
	case jsonObjColon:
		if c == ':' {
			s.stack[s.depth-1] = jsonObjValue
		} else {
			s.invalid = true
		}
	case jsonObjCommaOrEnd:
		if c == ',' {
			s.stack[s.depth-1] = jsonObjKey
		} else if c == '}' {
			s.closeContainer()
		} else {
			s.invalid = true
		}
	case jsonArrValueOrEnd:
		if c == ']' {
			s.closeContainer()
		} else {
			s.startValue(c)
		}
	case jsonArrValue:
		s.startValue(c)
	case jsonArrCommaOrEnd:
		if c == ',' {
			s.stack[s.depth-1] = jsonArrValue
		} else if c == ']' {
			s.closeContainer()
		} else {
			s.invalid = true
		}
	default:
		s.startValue(c)
	}
}

func (s *jsonUploadScanner) startValue(c byte) {
	switch c {
	case '{':
		s.recordValue(jsonValueOther)
		if s.depth == maxInspectJSONDepth {
			s.invalid = true
			return
		}
		if s.depth == 0 {
			s.rootObject = true
		}
		s.stack[s.depth] = jsonObjKeyOrEnd
		s.depth++
	case '[':
		s.recordValue(jsonValueOther)
		if s.depth == maxInspectJSONDepth {
			s.invalid = true
			return
		}
		s.stack[s.depth] = jsonArrValueOrEnd
		s.depth++
	case '"':
		s.recordValue(jsonValueOther)
		s.startString(false)
	case 't':
		s.startLiteral(jsonLitTrue)
	case 'f':
		s.startLiteral(jsonLitFalse)
	case 'n':
		s.startLiteral(jsonLitNull)
	case '-':
		s.recordValue(jsonValueOther)
		s.scalar = jsonScalarNumber
		s.number = jsonNumNegative
	default:
		if c >= '0' && c <= '9' {
			s.recordValue(jsonValueOther)
			s.scalar = jsonScalarNumber
			if c == '0' {
				s.number = jsonNumZero
			} else {
				s.number = jsonNumInteger
			}
		} else {
			s.invalid = true
		}
	}
}

func (s *jsonUploadScanner) startString(key bool) {
	s.scalar = jsonScalarString
	s.stringKey = key
	s.escape = false
	s.unicode = 0
	s.unicodeVal = 0
	if key {
		s.key.reset()
	}
}

func (s *jsonUploadScanner) startLiteral(kind uint8) {
	s.scalar = jsonScalarLiteral
	s.literal = kind
	s.literalPos = 1
}

func literalText(kind uint8) string {
	switch kind {
	case jsonLitTrue:
		return "true"
	case jsonLitFalse:
		return "false"
	default:
		return "null"
	}
}

func (s *jsonUploadScanner) consumeScalar(c byte) {
	if s.scalar == jsonScalarString {
		s.consumeString(c)
		return
	}
	want := literalText(s.literal)
	if s.literalPos >= len(want) || c != want[s.literalPos] {
		s.invalid = true
		return
	}
	s.literalPos++
	if s.literalPos == len(want) {
		s.scalar = jsonScalarNone
		switch s.literal {
		case jsonLitTrue:
			s.recordValue(jsonValueTrue)
		case jsonLitFalse:
			s.recordValue(jsonValueFalse)
		default:
			s.recordValue(jsonValueNull)
		}
		s.finishValue()
	}
}

func (s *jsonUploadScanner) consumeString(c byte) {
	if s.unicode != 0 {
		var digit int
		switch {
		case c >= '0' && c <= '9':
			digit = int(c - '0')
		case c >= 'a' && c <= 'f':
			digit = int(c-'a') + 10
		case c >= 'A' && c <= 'F':
			digit = int(c-'A') + 10
		default:
			s.invalid = true
			return
		}
		s.unicodeVal = s.unicodeVal*16 + digit
		s.unicode--
		if s.unicode == 0 && s.stringKey {
			var encoded [utf8.UTFMax]byte
			for _, b := range utf8.AppendRune(encoded[:0], rune(s.unicodeVal)) {
				s.key.feed(b)
			}
		}
		return
	}
	if s.escape {
		s.escape = false
		switch c {
		case '"', '\\', '/', 'b', 'f', 'n', 'r', 't':
			if s.stringKey {
				var decoded byte
				switch c {
				case 'b':
					decoded = '\b'
				case 'f':
					decoded = '\f'
				case 'n':
					decoded = '\n'
				case 'r':
					decoded = '\r'
				case 't':
					decoded = '\t'
				default:
					decoded = c
				}
				s.key.feed(decoded)
			}
		case 'u':
			s.unicode = 4
			s.unicodeVal = 0
		default:
			s.invalid = true
		}
		return
	}
	switch {
	case c == '"':
		s.scalar = jsonScalarNone
		if s.stringKey {
			s.currentKey = s.key.result()
			if s.depth == 0 || s.stack[s.depth-1] != jsonObjKeyOrEnd && s.stack[s.depth-1] != jsonObjKey {
				s.invalid = true
				return
			}
			s.stack[s.depth-1] = jsonObjColon
		} else {
			s.finishValue()
		}
	case c == '\\':
		s.escape = true
	case c < 0x20:
		s.invalid = true
	case s.stringKey:
		s.key.feed(c)
	}
}

func (s *jsonUploadScanner) consumeNumber(c byte) bool {
	switch s.number {
	case jsonNumNegative:
		if c == '0' {
			s.number = jsonNumZero
			return true
		}
		if c >= '1' && c <= '9' {
			s.number = jsonNumInteger
			return true
		}
	case jsonNumZero:
		if c == '.' {
			s.number = jsonNumFractionStart
			return true
		}
		if c == 'e' || c == 'E' {
			s.number = jsonNumExponentStart
			return true
		}
	case jsonNumInteger:
		if c >= '0' && c <= '9' {
			return true
		}
		if c == '.' {
			s.number = jsonNumFractionStart
			return true
		}
		if c == 'e' || c == 'E' {
			s.number = jsonNumExponentStart
			return true
		}
	case jsonNumFractionStart:
		if c >= '0' && c <= '9' {
			s.number = jsonNumFraction
			return true
		}
	case jsonNumFraction:
		if c >= '0' && c <= '9' {
			return true
		}
		if c == 'e' || c == 'E' {
			s.number = jsonNumExponentStart
			return true
		}
	case jsonNumExponentStart:
		if c == '+' || c == '-' {
			s.number = jsonNumExponentSign
			return true
		}
		if c >= '0' && c <= '9' {
			s.number = jsonNumExponent
			return true
		}
	case jsonNumExponentSign:
		if c >= '0' && c <= '9' {
			s.number = jsonNumExponent
			return true
		}
	case jsonNumExponent:
		if c >= '0' && c <= '9' {
			return true
		}
	}
	return false
}

func (s *jsonUploadScanner) finishNumber() bool {
	switch s.number {
	case jsonNumZero, jsonNumInteger, jsonNumFraction, jsonNumExponent:
		s.scalar = jsonScalarNone
		s.finishValue()
		return true
	default:
		return false
	}
}

func (s *jsonUploadScanner) closeContainer() {
	s.depth--
	s.finishValue()
}

func (s *jsonUploadScanner) finishValue() {
	if s.depth == 0 {
		if s.root != jsonRootValue {
			s.invalid = true
			return
		}
		s.root = jsonRootEnd
		return
	}
	switch s.stack[s.depth-1] {
	case jsonObjValue:
		s.stack[s.depth-1] = jsonObjCommaOrEnd
	case jsonArrValueOrEnd, jsonArrValue:
		s.stack[s.depth-1] = jsonArrCommaOrEnd
	default:
		s.invalid = true
	}
}

func (s *jsonUploadScanner) topLevelObjectValue() bool {
	return s.depth == 1 && s.stack[0] == jsonObjValue
}

func (s *jsonUploadScanner) recordValue(kind uint8) {
	if !s.topLevelObjectValue() {
		return
	}
	switch s.currentKey {
	case uploadKeyStream:
		s.invalid = s.stream != jsonValueMissing || kind == jsonValueOther
		s.stream = kind
	case uploadKeyBackground:
		// Only boolean true selects background mode (D7); never coerce strings.
		s.invalid = s.background != jsonValueMissing
		s.background = kind
	case uploadKeyAmbiguous:
		s.invalid = true
	}
}

// finish requires a complete, unambiguous JSON object.
func (s *jsonUploadScanner) finish() inspectMode {
	if s.scalar == jsonScalarNumber && !s.finishNumber() {
		s.invalid = true
	}
	if s.invalid || s.scalar != jsonScalarNone || s.depth != 0 || s.root != jsonRootEnd || !s.rootObject || s.runeSize != 0 {
		return modePassThrough
	}
	if s.stream == jsonValueTrue {
		if s.background == jsonValueTrue {
			return modePassThrough
		}
		return modeStream
	}
	return modeNonStream
}
