package database

import (
	"bytes"
	"testing"
)

func TestBitRangeReference(t *testing.T) {
	db := NewDatabase(0)
	t.Cleanup(func() { _ = db.Close() })
	key := []byte("window")
	data := []byte{0xff, 0x81, 0x01, 0, 0x5a, 0xff, 0x80, 0x01, 0xaa, 0xfc, 0xff}
	if err := db.SetStringBytes(key, data); err != nil {
		t.Fatal(err)
	}
	// Indices are inclusive. Translating negative bounds and filtering indices
	// provides a reference independent of the production range normalizer.
	inRange := func(position, size, lo, hi int) bool {
		if lo < 0 {
			lo += size
		}
		if hi < 0 {
			hi += size
		}
		return lo <= position && position <= hi
	}
	for _, window := range [][2]int{{-100, -100}, {-100, 4}, {-10, -2}, {7, 9}, {7, 23}, {9, 9}, {0, 100}, {10, 1}, {100, 101}} {
		lo, hi := window[0], window[1]
		var wantBytes []byte
		var wantCount int64
		for i, value := range data {
			if inRange(i, len(data), lo, hi) {
				wantBytes = append(wantBytes, value)
				for bit := 0; bit < 8; bit++ {
					wantCount += int64((value >> bit) & 1)
				}
			}
		}
		if got, err := db.GetRangeStringBytes(key, lo, hi); got != string(wantBytes) || err != nil {
			t.Errorf("GETRANGE %v = %x, %v; want %x", window, got, err, wantBytes)
		}
		if got, err := db.BitCountStringBytes(key, &lo, &hi); got != wantCount || err != nil {
			t.Errorf("BITCOUNT %v = %d, %v; want %d", window, got, err, wantCount)
		}
		for _, unit := range []struct {
			name string
			bits int
		}{{"BYTE", 8}, {"BIT", 1}} {
			for bit := 0; bit <= 1; bit++ {
				want := int64(-1)
				for i := 0; i < len(data)*8; i++ {
					if inRange(i/unit.bits, len(data)*8/unit.bits, lo, hi) && int(data[i/8]>>(7-i%8)&1) == bit {
						want = int64(i)
						break
					}
				}
				start, end := int64(lo), int64(hi)
				if got, err := db.BitPosStringBytes(key, bit, &start, &end, unit.name); got != want || err != nil {
					t.Errorf("BITPOS %d %v %s = %d, %v; want %d", bit, window, unit.name, got, err, want)
				}
			}
		}
	}

	ones := []byte("ones")
	if err := db.SetStringBytes(ones, []byte{0xff, 0xff}); err != nil {
		t.Fatal(err)
	}
	zero := int64(0)
	for _, tc := range []struct {
		key   []byte
		start *int64
		want  int64
	}{{ones, nil, 16}, {ones, &zero, -1}, {[]byte("missing"), nil, 0}, {[]byte("missing"), &zero, -1}} {
		if got, err := db.BitPosStringBytes(tc.key, 0, tc.start, nil, ""); got != tc.want || err != nil {
			t.Errorf("BITPOS zero on %s with start %v = %d, %v; want %d", tc.key, tc.start != nil, got, err, tc.want)
		}
	}
}

func TestBitOpAliasingAndTail(t *testing.T) {
	db := NewDatabase(0)
	t.Cleanup(func() { _ = db.Close() })
	dest, short, missing := []byte("dest"), []byte("short"), []byte("missing")
	prefix := bytes.Repeat([]byte{0xa5}, 8)
	left := append(prefix, 0xa5, 0x01, 0xff)
	if err := db.SetStringBytes(short, []byte{0x0f, 0xf0}); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		op      string
		sources [][]byte
		want    []byte
	}{
		{"AND", [][]byte{dest, short}, append([]byte{0x05, 0xa0}, make([]byte, 9)...)},
		{"OR", [][]byte{dest, short, missing}, append([]byte{0xaf, 0xf5}, left[2:]...)},
		{"XOR", [][]byte{dest, short}, append([]byte{0xaa, 0x55}, left[2:]...)},
		{"XOR", [][]byte{dest, dest}, make([]byte, len(left))},
		{"NOT", [][]byte{dest}, append(bytes.Repeat([]byte{0x5a}, 9), 0xfe, 0x00)},
	} {
		if err := db.SetStringBytes(dest, left); err != nil {
			t.Fatal(err)
		}
		before, err := db.GetRangeStringBytes(dest, 0, -1)
		if err != nil {
			t.Fatal(err)
		}
		if n, err := db.BitOpStringBytes(tc.op, dest, tc.sources); n != int64(len(tc.want)) || err != nil {
			t.Fatalf("BITOP %s length = %d, %v; want %d", tc.op, n, err, len(tc.want))
		}
		copyOut, ok, err := db.GetStringBytesCopy(dest)
		if !ok || err != nil || !bytes.Equal(copyOut, tc.want) {
			t.Fatalf("BITOP %s result = %x, %v; want %x", tc.op, copyOut, err, tc.want)
		}
		copyOut[0] ^= 0xff
		after, err := db.GetRangeStringBytes(dest, 0, -1)
		if after != string(tc.want) || before != string(left) || err != nil {
			t.Errorf("BITOP %s changed a detached result: before=%x after=%x err=%v", tc.op, before, after, err)
		}
		if err := db.SetStringBytes(dest, bytes.Repeat([]byte{0x3c}, len(left))); err != nil {
			t.Fatal(err)
		}
		if after != string(tc.want) || before != string(left) {
			t.Errorf("BITOP %s range result aliases later SET: before=%x after=%x", tc.op, before, after)
		}
	}
}
