package protocol

import (
	"bytes"
	"strings"
	"testing"
)

func TestParseOneRequestFast_RejectsOversizedBulk(t *testing.T) {
	limits := ParseLimits{MaxBulkLen: 4}

	_, _, err := limits.ParseOneRequestFast([]byte("*1\r\n$5\r\nHELLO\r\n"))
	if err == nil || !strings.Contains(err.Error(), "invalid bulk string length") {
		t.Fatalf("err=%v", err)
	}
}

func TestParseOneRequestFast_RejectsOversizedArray(t *testing.T) {
	limits := ParseLimits{MaxArrayLen: 1}

	_, _, err := limits.ParseOneRequestFast([]byte("*2\r\n$3\r\nGET\r\n$1\r\na\r\n"))
	if err == nil || !strings.Contains(err.Error(), "invalid array length") {
		t.Fatalf("err=%v", err)
	}
}

func TestParser_RejectsOversizedBulkWithoutReadingBody(t *testing.T) {
	limits := ParseLimits{MaxBulkLen: 4}

	p := limits.NewParser(bytes.NewBufferString("*1\r\n$5\r\n"))
	_, err := p.ParseRequest()
	if err == nil || !strings.Contains(err.Error(), "invalid bulk string length") {
		t.Fatalf("err=%v", err)
	}
}

// Every parser entry point must observe only its own limits, including when
// requests from different configurations are interleaved.
func TestRequestParserLimitsIsolation(t *testing.T) {
	narrow := ParseLimits{MaxBulkLen: 4, MaxArrayLen: 2}
	wide := ParseLimits{MaxBulkLen: 5, MaxArrayLen: 3}
	parse := []struct {
		name    string
		request func(ParseLimits, []byte) (*Request, error)
	}{
		{"stream", func(limits ParseLimits, data []byte) (*Request, error) {
			return limits.NewParser(bytes.NewReader(data)).ParseRequest()
		}},
		{"ordinary", func(limits ParseLimits, data []byte) (*Request, error) {
			req, _, err := limits.ParseOneRequest(data)
			return req, err
		}},
		{"fast", func(limits ParseLimits, data []byte) (*Request, error) {
			req, _, err := limits.ParseOneRequestFast(data)
			return req, err
		}},
	}
	for _, parser := range parse {
		t.Run(parser.name, func(t *testing.T) {
			for _, frame := range []struct {
				name, payload, rejection string
				args                     int
			}{
				{"bulk", "*2\r\n$4\r\nECHO\r\n$5\r\n12345\r\n", "invalid bulk string length", 1},
				{"array", "*3\r\n$4\r\nMGET\r\n$1\r\na\r\n$1\r\nb\r\n", "invalid array length", 2},
			} {
				t.Run(frame.name, func(t *testing.T) {
					for _, limits := range []ParseLimits{wide, narrow, wide, {}} {
						req, err := parser.request(limits, []byte(frame.payload))
						if limits == narrow {
							if req != nil || err == nil || err.Error() != frame.rejection {
								t.Errorf("narrow limits returned %v, %v; want %q", req, err, frame.rejection)
							}
						} else if err != nil || req == nil || len(req.Args) != frame.args {
							t.Errorf("limits %+v returned %v, %v; want %d arguments", limits, req, err, frame.args)
						}
						ReleaseRequest(req)
					}
				})
			}
		})
	}
}
