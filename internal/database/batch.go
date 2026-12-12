package database

import (
	"fmt"
	"time"

	"github.com/TZJ-BYTE/Kerniva/internal/datastruct"
)

func (db *Database) mSetStringBytesLocked(args [][]byte) error {
	if len(args) < 2 || len(args)%2 != 0 {
		return fmt.Errorf("ERR wrong number of arguments for 'mset' command")
	}

	if err := db.checkMemoryLimit(); err != nil {
		return err
	}

	// operationMu covers the entire batch. getShard captures each key once,
	// and repeated keys replace the pending write before the atomic commit.
	now := time.Now().UnixMilli()
	for i := 0; i < len(args); i += 2 {
		key := bytesToString(args[i])
		sh := db.getShard(key)
		sh.lock.Lock()
		dv := sh.putString(key, sh.data[key], args[i+1], 0, now)
		sh.lock.Unlock()
		if err := db.recordChange(key, dv); err != nil {
			return err
		}
	}
	return nil
}

// The caller holds operationMu exclusively, so values stay stable while copied.
func (db *Database) mGetStringsLocked(keys [][]byte, strict bool) ([]string, []bool, error) {
	out := make([]string, len(keys))
	var present []bool
	if strict {
		present = make([]bool, len(keys))
	}
	type expiration struct {
		index int
		at    int64
	}
	var expirations []expiration

	for i, key := range keys {
		dv, exists := db.getLiveValue(bytesToString(key))
		if !exists {
			continue
		}

		switch v := dv.Value.(type) {
		case *datastruct.String:
			out[i] = v.Data
		case *datastruct.BytesString:
			out[i] = string(v.Data)
		case nil:
			continue
		default:
			if strict {
				return nil, nil, errWrongType
			}
			continue
		}
		if strict {
			present[i] = true
		} else if dv.ExpireTime > 0 && out[i] != "" {
			expirations = append(expirations, expiration{index: i, at: dv.ExpireTime})
		}
	}

	// The lenient API also excludes values that expire during the batch.
	if len(expirations) != 0 {
		now := time.Now().UnixMilli()
		for _, expires := range expirations {
			if now > expires.at {
				out[expires.index] = ""
			}
		}
	}
	return out, present, nil
}

func (db *Database) MSetNXStringBytes(args [][]byte) (_ bool, err error) {
	if err = db.lockMutation(); err != nil {
		return
	}
	defer db.unlockMutation(&err)

	if len(args) < 2 || len(args)%2 != 0 {
		return false, fmt.Errorf("ERR wrong number of arguments for 'msetnx' command")
	}

	for i := 0; i < len(args); i += 2 {
		if db.existsLocked(bytesToString(args[i])) {
			return false, nil
		}
	}
	if err := db.mSetStringBytesLocked(args); err != nil {
		return false, err
	}
	return true, nil
}

func (db *Database) MSetStringBytes(args [][]byte) (err error) {
	if err = db.lockMutation(); err != nil {
		return
	}
	defer db.unlockMutation(&err)
	return db.mSetStringBytesLocked(args)
}

func (db *Database) MGetStrings(keys [][]byte) (result0 []string) {
	if db.lockOpen() != nil {
		return
	}
	defer db.operationMu.Unlock()
	values, _, _ := db.mGetStringsLocked(keys, false)
	return values
}

func (db *Database) MGetStringCopies(keys [][]byte) (result0 []string, result1 []bool, err error) {
	if err = db.lockOpen(); err != nil {
		return
	}
	defer db.operationMu.Unlock()
	return db.mGetStringsLocked(keys, true)
}
