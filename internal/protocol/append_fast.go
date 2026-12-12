package protocol

import (
	"slices"
	"strconv"
)

func AppendSimpleString(dst []byte, s string) []byte {
	dst = append(dst, SimpleString)
	dst = append(dst, s...)
	dst = append(dst, '\r', '\n')
	return dst
}

func AppendErrorString(dst []byte, s string) []byte {
	dst = append(dst, Error)
	dst = append(dst, s...)
	dst = append(dst, '\r', '\n')
	return dst
}

func AppendInteger(dst []byte, v int64) []byte {
	dst = append(dst, Integer)
	dst = strconv.AppendInt(dst, v, 10)
	dst = append(dst, '\r', '\n')
	return dst
}

func AppendNull(dst []byte) []byte {
	dst = append(dst, BulkString)
	dst = append(dst, '-', '1')
	dst = append(dst, '\r', '\n')
	return dst
}

// ReserveBulk appends a complete bulk string frame. The caller must fill
// the returned payload before sending the frame.
func ReserveBulk(dst []byte, n int) (frame, payload []byte) {
	return appendBulk(dst, n, nil)
}

func AppendBulkBytes(dst []byte, b []byte) []byte {
	frame, _ := appendBulk(dst, len(b), b)
	return frame
}

func appendBulk(dst []byte, n int, src []byte) (frame, payload []byte) {
	var header [24]byte
	header[0] = BulkString
	prefix := append(strconv.AppendInt(header[:1], int64(n), 10), '\r', '\n')
	start := len(dst) + len(prefix)
	end := start + n
	frame = slices.Grow(dst, len(prefix)+n+2)[:end+2]
	payload = frame[start:end:end]
	// The input may overlap either delimiter. Move the payload first.
	copy(payload, src)
	copy(frame[len(dst):start], prefix)
	frame[end], frame[end+1] = '\r', '\n'
	return frame, payload
}
