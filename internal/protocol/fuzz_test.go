package protocol

import (
	"bytes"
	"errors"
	"io"
	"strconv"
	"testing"
)

func FuzzParseOneRequestFast(f *testing.F) {
	limits := ParseLimits{MaxBulkLen: 64 << 10, MaxArrayLen: 1024}
	f.Add([]byte("*1\r\n$4\r\nPING\r\n"))
	f.Add([]byte("*2\r\n$3\r\nGET\r\n$1\r\na\r\n"))
	f.Add([]byte("*3\r\n$3\r\nSET\r\n$1\r\na\r\n$1\r\nb\r\n"))
	f.Add([]byte("*3\r\n$4\r\necho\r\n$0\r\n\r\n$-1\r\n"))
	f.Add([]byte("*+1\r\n$4\r\nPING\r\n"))
	f.Add([]byte("*1\r\n$0\r\n\r\n"))
	f.Add([]byte("*2\r\n$4\r\nPING\r\n$1\r\n"))

	f.Fuzz(func(t *testing.T, data []byte) {
		fast, fastN, fastErr := limits.ParseOneRequestFast(data)
		defer ReleaseRequest(fast)
		ordinary, ordinaryN, ordinaryErr := limits.ParseOneRequest(data)
		defer ReleaseRequest(ordinary)
		switch {
		case fastErr == nil && fast != nil:
			if ordinaryErr != nil || ordinaryN != fastN || fastN < 1 || fastN > len(data) {
				t.Fatalf("fast consumed %d; ordinary consumed %d with %v", fastN, ordinaryN, ordinaryErr)
			}
			assertEquivalentRequests(t, fast, ordinary)
		case fastErr == nil:
			if fastN != 0 || ordinary != nil || ordinaryN != 0 || ordinaryErr != nil {
				t.Fatal("incomplete request was handled differently")
			}
		case fast != nil || fastN != 0:
			t.Fatal("fast parser consumed bytes on error")
		}
	})
}

func FuzzCompleteRequestParserAgreement(f *testing.F) {
	f.Add([]byte("set"), []byte("k"), []byte("value"))
	f.Add([]byte("echo"), []byte{}, []byte{0, '\r', '\n', 0xff})
	f.Fuzz(func(t *testing.T, cmd, first, second []byte) {
		limits := ParseLimits{MaxBulkLen: 64 << 10, MaxArrayLen: 3}
		if len(cmd) == 0 || len(cmd) > limits.MaxBulkLen || len(first) > limits.MaxBulkLen || len(second) > limits.MaxBulkLen {
			t.Skip()
		}
		data := []byte("*3\r\n")
		for _, body := range [][]byte{cmd, first, second} {
			data = append(data, '$')
			data = strconv.AppendInt(data, int64(len(body)), 10)
			data = append(data, '\r', '\n')
			data = append(data, body...)
			data = append(data, '\r', '\n')
		}
		// A second request confirms no slice parser consumes beyond the frame.
		withTail := append(bytes.Clone(data), "*1\r\n$4\r\nPING\r\n"...)
		fast, fastN, fastErr := limits.ParseOneRequestFast(withTail)
		defer ReleaseRequest(fast)
		ordinary, ordinaryN, ordinaryErr := limits.ParseOneRequest(withTail)
		defer ReleaseRequest(ordinary)
		parser := limits.NewParser(bytes.NewReader(withTail))
		stream, streamErr := parser.ParseRequest()
		defer ReleaseRequest(stream)
		if fastErr != nil || ordinaryErr != nil || streamErr != nil || fastN != len(data) || ordinaryN != len(data) {
			t.Fatalf("frame length=%d fast=(%d,%v) ordinary=(%d,%v) stream=%v", len(data), fastN, fastErr, ordinaryN, ordinaryErr, streamErr)
		}
		assertEquivalentRequests(t, fast, ordinary)
		assertEquivalentRequests(t, fast, stream)
		tail, tailErr := parser.ParseRequest()
		defer ReleaseRequest(tail)
		if tailErr != nil || tail == nil || tail.Cmd != "PING" || len(tail.Args) != 0 {
			t.Fatalf("stream did not consume exactly one frame: %v, %v", tail, tailErr)
		}

		// A stream reports EOF for an incomplete frame. Slice parsers request more data.
		truncated := data[:len(data)-1]
		fastPartial, fastN, fastErr := limits.ParseOneRequestFast(truncated)
		defer ReleaseRequest(fastPartial)
		ordinaryPartial, ordinaryN, ordinaryErr := limits.ParseOneRequest(truncated)
		defer ReleaseRequest(ordinaryPartial)
		streamPartial, streamErr := limits.NewParser(bytes.NewReader(truncated)).ParseRequest()
		defer ReleaseRequest(streamPartial)
		if fastPartial != nil || fastN != 0 || fastErr != nil ||
			ordinaryPartial != nil || ordinaryN != 0 || ordinaryErr != nil ||
			streamPartial != nil || (!errors.Is(streamErr, io.EOF) && !errors.Is(streamErr, io.ErrUnexpectedEOF)) {
			t.Fatal("truncated request did not follow parser contracts")
		}
	})
}

func assertEquivalentRequests(t *testing.T, first, second *Request) {
	t.Helper()
	if first == nil || second == nil || first.Cmd != second.Cmd || len(first.Args) != len(second.Args) {
		t.Fatalf("requests differ: %v and %v", first, second)
	}
	for i := range first.Args {
		if !bytes.Equal(first.Args[i], second.Args[i]) {
			t.Fatalf("argument %d differs: %q and %q", i, first.Args[i], second.Args[i])
		}
	}
}
