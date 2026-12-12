package protocol

import (
	"bytes"
	"fmt"
	"io"
	"math"
	"strconv"
	"testing"
)

func TestParseIntBoundaries(t *testing.T) {
	maximum := strconv.Itoa(math.MaxInt)
	minimum := strconv.Itoa(math.MinInt)
	positiveOverflow := strconv.FormatUint(uint64(math.MaxInt)+1, 10)
	negativeOverflow := "-" + strconv.FormatUint(uint64(math.MaxInt)+2, 10)
	for _, tc := range []struct {
		text    string
		want    int
		invalid bool
	}{
		{text: maximum, want: math.MaxInt},
		{text: minimum, want: math.MinInt},
		{text: "000" + maximum, want: math.MaxInt},
		{text: "-000" + minimum[1:], want: math.MinInt},
		{text: "-0"},
		{text: "012", want: 12},
		{text: "+12", invalid: true},
		{text: "+-12", invalid: true},
		{text: "-", invalid: true},
		{text: "", invalid: true},
		{text: "1x", invalid: true},
		{text: positiveOverflow, invalid: true},
		{text: negativeOverflow, invalid: true},
		{text: "18446744073709551617", invalid: true},
	} {
		t.Run(tc.text, func(t *testing.T) {
			got, err := ParseInt([]byte(tc.text))
			if tc.invalid {
				if err == nil {
					t.Errorf("ParseInt returned %d, want error", got)
				}
			} else if err != nil || got != tc.want {
				t.Errorf("ParseInt returned %d, %v, want %d", got, err, tc.want)
			}
		})
	}
}

func TestRequestLengthBoundaries(t *testing.T) {
	for _, parser := range []struct {
		name  string
		parse func([]byte) (*Request, int, error)
	}{
		{"ordinary", ParseOneRequest},
		{"fast", ParseOneRequestFast},
		{"stream", func(data []byte) (*Request, int, error) {
			req, err := NewParser(bytes.NewReader(data)).ParseRequest()
			return req, 0, err
		}},
	} {
		t.Run(parser.name, func(t *testing.T) {
			for _, test := range []struct {
				name, frame, want string
			}{
				{"array", fmt.Sprintf("*%d\r\n", uint64(math.MaxInt)+1), "invalid array length"},
				{"bulk", fmt.Sprintf("*1\r\n$%d\r\n", uint64(math.MaxInt)+1), "invalid bulk string length"},
				{"bulk_terminator", fmt.Sprintf("*1\r\n$%d\r\n", math.MaxInt), "invalid bulk string length"},
			} {
				t.Run(test.name, func(t *testing.T) {
					defer func() {
						if panicValue := recover(); panicValue != nil {
							t.Errorf("parser panicked: %v", panicValue)
						}
					}()
					req, consumed, err := parser.parse([]byte(test.frame))
					defer ReleaseRequest(req)
					if req != nil || consumed != 0 || err == nil || err.Error() != test.want {
						t.Errorf("parser returned %v, %d, %v, want %q", req, consumed, err, test.want)
					}
				})
			}
		})
	}
}
func TestLargeIncompleteSliceRequest(t *testing.T) {
	for _, parse := range []func([]byte) (*Request, int, error){ParseOneRequest, ParseOneRequestFast} {
		for _, frame := range []string{
			fmt.Sprintf("*%d\r\n", math.MaxInt),
			fmt.Sprintf("*1\r\n$%d\r\n", math.MaxInt-2),
		} {
			req, n, err := parse([]byte(frame))
			if req != nil || n != 0 || err != nil {
				t.Errorf("incomplete frame returned %v, %d, %v", req, n, err)
			}
			ReleaseRequest(req)
		}
	}
}

func TestStreamRejectsUnrepresentableArgumentStorage(t *testing.T) {
	input := fmt.Sprintf("*%d\r\n$4\r\nPING\r\n", math.MaxInt)
	req, err := NewParser(bytes.NewBufferString(input)).ParseRequest()
	defer ReleaseRequest(req)
	if req != nil || err != errInvalidArrayLength {
		t.Errorf("stream returned %v, %v", req, err)
	}
}

func TestStreamAllocatesFromReceivedData(t *testing.T) {
	for _, tc := range []struct {
		request string
		want    error
	}{
		{fmt.Sprintf("*%d\r\n$4\r\nPING\r\n", math.MaxInt/32), io.EOF},
		{fmt.Sprintf("*1\r\n$%d\r\n", math.MaxInt-2), io.EOF},
		{fmt.Sprintf("*1\r\n$%d\r\nx", math.MaxInt-2), io.ErrUnexpectedEOF},
	} {
		req, err := NewParser(bytes.NewBufferString(tc.request)).ParseRequest()
		ReleaseRequest(req)
		if req != nil || err != tc.want {
			t.Fatalf("truncated stream returned %v, %v, want %v", req, err, tc.want)
		}
	}
}

func TestSliceParsersPreserveArgumentOwnership(t *testing.T) {
	frame := []byte("*2\r\n$4\r\necho\r\n$1\r\nx\r\n")
	fast, _, fastErr := ParseOneRequestFast(frame)
	defer ReleaseRequest(fast)
	ordinary, _, ordinaryErr := ParseOneRequest(frame)
	defer ReleaseRequest(ordinary)
	if fastErr != nil || ordinaryErr != nil || fast == nil || ordinary == nil {
		t.Fatalf("parsers returned %v and %v", fastErr, ordinaryErr)
	}
	frame[bytes.IndexByte(frame, 'e')] = 'z'
	frame[bytes.IndexByte(frame, 'x')] = 'y'
	if fast.Cmd != "ECHO" || ordinary.Cmd != "ECHO" || string(fast.Args[0]) != "y" || string(ordinary.Args[0]) != "x" {
		t.Errorf("unexpected ownership: fast %v, ordinary %v", fast, ordinary)
	}
}

func TestLegacyLengthAndEmptyCommandSyntax(t *testing.T) {
	for _, input := range []string{"*+1\r\n$4\r\nPING\r\n", "*1\r\n$+4\r\nPING\r\n", "*1\r\n$0\r\n\r\n"} {
		req, n, err := ParseOneRequest([]byte(input))
		if req == nil || n != len(input) || err != nil {
			t.Errorf("ordinary parser rejected %q: %v", input, err)
		}
		ReleaseRequest(req)
		req, n, err = ParseOneRequestFast([]byte(input))
		if req != nil || n != 0 || err == nil {
			t.Errorf("fast parser accepted %q", input)
		}
		ReleaseRequest(req)
	}
}
