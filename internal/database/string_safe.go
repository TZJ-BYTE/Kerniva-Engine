package database

import (
	"io"

	"github.com/TZJ-BYTE/Kerniva/internal/datastruct"
)

// borrowStringBytes returns a read-only view valid until the matching key or
// exclusive operation lock is released. Public methods must copy escaping bytes.
func (db *Database) borrowStringBytes(key []byte) ([]byte, bool, error) {
	dv, exists := db.getLiveValue(bytesToString(key))
	if !exists {
		return nil, false, nil
	}
	return stringBytesView(dv)
}

func stringBytesView(dv *datastruct.DataValue) ([]byte, bool, error) {
	switch v := dv.Value.(type) {
	case *datastruct.String:
		return stringToBytesRO(v.Data), true, nil
	case *datastruct.BytesString:
		return v.Data, true, nil
	default:
		return nil, false, errWrongType
	}
}

// CopyStringTo calls reserve once on a hit, including for an empty value.
// reserve runs under the key lock and must not reenter the database. It owns
// the destination and never receives a reference to the stored bytes.
func (db *Database) CopyStringTo(key []byte, reserve func(int) []byte) (bool, error) {
	var hit bool
	var readErr error
	if db.readResident(bytesToString(key), func(v *datastruct.DataValue) {
		hit, readErr = copyResidentString(v, reserve)
	}) {
		return hit, readErr
	}
	stripe := db.beginKeyRead(bytesToString(key))
	defer db.endKeyOperation(stripe, false)
	if db.closed {
		return false, errDatabaseClosed
	}
	value, _ := db.getLiveValue(bytesToString(key))
	return copyResidentString(value, reserve)
}

func copyResidentString(value *datastruct.DataValue, reserve func(int) []byte) (bool, error) {
	if value == nil {
		return false, nil
	}
	data, found, err := stringBytesView(value)
	if found && copy(reserve(len(data)), data) != len(data) {
		return true, io.ErrShortBuffer
	}
	return found, err
}

func (db *Database) GetStringBytesCopy(key []byte) ([]byte, bool, error) {
	var data []byte
	found, err := db.CopyStringTo(key, func(n int) []byte {
		data = make([]byte, n)
		return data
	})
	return data, found, err
}

func (db *Database) GetStringCopy(key []byte) (string, bool, error) {
	data, found, err := db.GetStringBytesCopy(key)
	return bytesToString(data), found, err
}
