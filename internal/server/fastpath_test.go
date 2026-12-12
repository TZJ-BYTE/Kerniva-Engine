package server

import (
	"bytes"
	"fmt"
	"testing"

	"github.com/TZJ-BYTE/Kerniva/internal/database"
	"github.com/TZJ-BYTE/Kerniva/internal/datastruct"
)

func TestFastPath_SET_GET(t *testing.T) {
	db := database.NewDatabase(0)

	var buf []byte
	buf, ok := fastPathExecute(buf, db, "SET", [][]byte{[]byte("k"), []byte("value")})
	if !ok {
		t.Fatalf("expected handled")
	}
	if string(buf) != "+OK\r\n" {
		t.Fatalf("unexpected resp: %q", string(buf))
	}

	buf = buf[:0]
	buf, ok = fastPathExecute(buf, db, "GET", [][]byte{[]byte("k")})
	if !ok {
		t.Fatalf("expected handled")
	}
	if string(buf) != "$5\r\nvalue\r\n" {
		t.Fatalf("unexpected resp: %q", string(buf))
	}
}

func TestFastPath_GET_Null(t *testing.T) {
	db := database.NewDatabase(0)

	var buf []byte
	buf, ok := fastPathExecute(buf, db, "GET", [][]byte{[]byte("missing")})
	if !ok {
		t.Fatalf("expected handled")
	}
	if string(buf) != "$-1\r\n" {
		t.Fatalf("unexpected resp: %q", string(buf))
	}
}

func TestFastPath_INCR(t *testing.T) {
	db := database.NewDatabase(0)

	var buf []byte
	buf, ok := fastPathExecute(buf, db, "INCR", [][]byte{[]byte("counter")})
	if !ok {
		t.Fatalf("expected handled")
	}
	if string(buf) != ":1\r\n" {
		t.Fatalf("unexpected resp: %q", string(buf))
	}

	v, exists := db.Get("counter")
	if !exists {
		t.Fatalf("expected counter exists")
	}
	switch vv := v.Value.(type) {
	case *datastruct.String:
		if vv.Data != "1" {
			t.Fatalf("unexpected stored value: %#v", v.Value)
		}
	case *datastruct.BytesString:
		if string(vv.Data) != "1" {
			t.Fatalf("unexpected stored value: %#v", v.Value)
		}
	default:
		t.Fatalf("unexpected stored value: %#v", v.Value)
	}
}

func TestFastPath_INCR_NotInt(t *testing.T) {
	db := database.NewDatabase(0)
	_ = db.Set("counter", &datastruct.DataValue{Value: &datastruct.String{Data: "x"}})

	var buf []byte
	buf, ok := fastPathExecute(buf, db, "INCR", [][]byte{[]byte("counter")})
	if !ok {
		t.Fatalf("expected handled")
	}
	if string(buf) != "-ERR value is not an integer or out of range\r\n" {
		t.Fatalf("unexpected resp: %q", string(buf))
	}
}

func TestFastPathGETOwnsFramedPayload(t *testing.T) {
	db := database.NewDatabase(0)
	defer db.Close()
	args := [][]byte{[]byte("key")}
	const prefix = "+OK\r\n"
	for _, n := range []int{0, 1, 9, 10, 99, 100, 4097} {
		value := bytes.Repeat([]byte{0, '\r', '\n', 255}, n/4+1)[:n]
		if err := db.SetStringBytes(args[0], value); err != nil {
			t.Fatal(err)
		}
		want := fmt.Sprintf("%s$%d\r\n%s\r\n", prefix, n, value)
		for _, size := range []int{len(prefix), len(want) - 1, len(want) + 16} {
			dst := append(make([]byte, 0, size), prefix...)
			got, handled := fastPathExecute(dst, db, "GET", args)
			if !handled || string(got) != want {
				t.Fatalf("n=%d cap=%d: unexpected frame of length %d", n, size, len(got))
			}
			clear(got)
			if stored, found, err := db.GetStringCopy(args[0]); err != nil || !found || stored != string(value) {
				t.Fatalf("n=%d cap=%d: modifying the response changed storage", n, size)
			}
		}
	}
	if _, err := db.HSet("hash", "field", "value"); err != nil {
		t.Fatal(err)
	}
	got, handled := fastPathExecute([]byte(prefix), db, "GET", [][]byte{[]byte("hash")})
	if !handled || !bytes.HasPrefix(got, []byte(prefix+"-WRONGTYPE ")) {
		t.Fatalf("wrong type appended %q", got)
	}
}
