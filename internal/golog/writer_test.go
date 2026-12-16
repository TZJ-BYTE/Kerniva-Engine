package golog

import (
	"bytes"
	"encoding/binary"
	"errors"
	"hash/crc32"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/TZJ-BYTE/Kerniva/internal/rustengine"
)

func emptyRecovery(string, func([]byte, []byte) error) (rustengine.GoLogRecovery, error) {
	return rustengine.GoLogRecovery{}, nil
}

func openTestWriter(t *testing.T, directory string, opts Options) *Writer {
	t.Helper()
	w, err := openWithRecovery(directory, opts, nil, emptyRecovery)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = w.Close()
	})
	return w
}

func requireFile(t *testing.T, path string) []byte {
	t.Helper()
	value, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	return value
}

func TestFrameEncoding(t *testing.T) {
	ops := []WriteOp{
		{Key: []byte{'a', 0}, Value: []byte{42}},
		{Key: []byte("b"), Value: []byte("ignored"), Delete: true},
	}
	frame, err := encodeFrame(nil, 1, ops, false)
	if err != nil {
		t.Fatal(err)
	}
	expected := []byte{
		1, 0, 0, 0, 0, 0, 0, 0, // sequence
		2, 0, 0, 0, // operation count
		1, 2, 0, 0, 0, 1, 0, 0, 0, 'a', 0, 42, // put
		2, 1, 0, 0, 0, 0, 0, 0, 0, 'b', // delete
	}
	if got := frame[8:]; !bytes.Equal(got, expected) {
		t.Fatalf("payload = %x, expected %x", got, expected)
	}
	length := binary.LittleEndian.Uint32(frame[:4])
	crc := binary.LittleEndian.Uint32(frame[4:8])
	if int(length) != len(expected) || crc != crc32.ChecksumIEEE(expected) {
		t.Fatalf("wrong frame header: size=%d crc=%08x", length, crc)
	}
	reset, err := encodeFrame(frame, 2, nil, true)
	if err != nil {
		t.Fatal(err)
	}
	if len(reset) != 8+12+9 || reset[20] != 3 {
		t.Fatalf("invalid reset frame %x", reset)
	}
}

func TestWriterExcludesSecondOwnerAndSealsBySize(t *testing.T) {
	directory := t.TempDir()
	w := openTestWriter(t, directory, Options{SegmentBytes: 50, Sync: true})
	first := countActiveSyncs(w)
	second, err := openWithRecovery(directory, Options{}, nil, emptyRecovery)
	if err == nil {
		_ = second.Close()
		t.Fatal("second writer acquired the same directory")
	}
	if err := w.Put([]byte("key"), []byte("first")); err != nil {
		t.Fatal(err)
	}
	if err := w.Put([]byte("key"), []byte("second")); err != nil {
		t.Fatal(err)
	}
	if first.syncs != 1 {
		t.Fatalf("first segment synced %d times, want one commit sync", first.syncs)
	}
	firstFrame := requireFile(t, filepath.Join(directory, "log-00000000000000000001-00000000000000000001.seg"))
	active := requireFile(t, filepath.Join(directory, activeName))
	if !bytes.HasPrefix(firstFrame, []byte(logMagic)) || !bytes.HasSuffix(firstFrame, []byte("first")) || !bytes.HasSuffix(active, []byte("second")) {
		t.Fatalf("invalid sealed/active data: %x / %x", firstFrame, active)
	}
	stats := w.Stats()
	if stats.LastSequence != 2 || stats.SyncCount != 2 || stats.ActiveBytes != uint64(len(active)) || stats.SealedSegments != 1 || stats.SealedBytes != uint64(len(firstFrame)) {
		t.Fatalf("unexpected writer stats: %+v", stats)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	sealedLast := requireFile(t, filepath.Join(directory, "log-00000000000000000002-00000000000000000002.seg"))
	if !bytes.Equal(sealedLast, active) {
		t.Fatal("graceful close changed the last active segment")
	}
	if err := w.Reset(); err == nil {
		t.Fatal("closed writer accepted reset")
	}
}

func TestStatsSealBetweenActiveAndDirectory(t *testing.T) {
	for _, tc := range []struct {
		name       string
		active     []string
		laterSeals int
	}{
		{"seal without a new write", []string{"eight", "nine"}, 0},
		{"empty active header", nil, 1},
		{"multiple rotations", []string{"eight"}, 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			// Earlier segments were reclaimed after a snapshot.
			old := testSegment(t, 5, "five", "six", "seven")
			active := testSegment(t, 8, tc.active...)
			if err := os.WriteFile(filepath.Join(dir, "log-00000000000000000005-00000000000000000007.seg"), old, 0o600); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(filepath.Join(dir, activeName), active, 0o600); err != nil {
				t.Fatal(err)
			}
			last := uint64(7 + len(tc.active))
			recovered := func(string, func([]byte, []byte) error) (rustengine.GoLogRecovery, error) {
				return rustengine.GoLogRecovery{LastSequence: last, ActiveEnd: uint64(len(active))}, nil
			}
			w, err := openWithRecovery(dir, Options{Sync: true, MaxAge: time.Hour}, nil, recovered)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = w.Close() })
			if err := os.Mkdir(filepath.Join(dir, "log-00000000000000000001-00000000000000000004.seg"), 0o700); err != nil {
				t.Fatal(err)
			}
			before := Stats{LastSequence: last, ActiveBytes: uint64(len(active)), SealedSegments: 1, SealedBytes: uint64(len(old))}
			if got := w.Stats(); got != before {
				t.Fatalf("recovered: got %+v, want %+v", got, before)
			}
			// Rotate after sampling the active bytes, just before listing.
			// A timer can do this even when the sequence number never changes.
			got := w.statsWithReadDir(func(path string) ([]os.DirEntry, error) {
				if err := w.Seal(); err != nil {
					t.Fatal(err)
				}
				for i := 0; i < tc.laterSeals; i++ {
					if err := w.Put([]byte("k"), []byte("later")); err != nil {
						t.Fatal(err)
					}
					if err := w.Seal(); err != nil {
						t.Fatal(err)
					}
				}
				return os.ReadDir(path)
			})
			if got != before {
				t.Fatalf("overlapping seal: got %+v, want %+v", got, before)
			}
			after := before
			if len(tc.active) > 0 {
				after.SealedSegments++
				after.SealedBytes += after.ActiveBytes
			}
			after.ActiveBytes = uint64(len(logMagic))
			for i := 0; i < tc.laterSeals; i++ {
				after.LastSequence++
				after.SyncCount++
				after.SealedSegments++
				after.SealedBytes += uint64(len(testSegment(t, after.LastSequence, "later")))
			}
			if next := w.Stats(); next != after {
				t.Fatalf("after seal: got %+v, want %+v", next, after)
			}
		})
	}
}

func TestStatsWithoutSealedPrefix(t *testing.T) {
	w := openTestWriter(t, t.TempDir(), Options{Sync: true})
	noScan := func(string) ([]os.DirEntry, error) {
		t.Fatal("unexpected directory scan before first seal")
		return nil, nil
	}
	if got := w.statsWithReadDir(noScan); got != (Stats{ActiveBytes: uint64(len(logMagic))}) {
		t.Fatalf("empty writer: %+v", got)
	}
	if err := w.Put([]byte("k"), []byte("first")); err != nil {
		t.Fatal(err)
	}
	want := Stats{LastSequence: 1, ActiveBytes: uint64(len(testSegment(t, 1, "first"))), SyncCount: 1}
	if got := w.statsWithReadDir(noScan); got != want {
		t.Fatalf("first active file: got %+v, want %+v", got, want)
	}
	if err := w.Seal(); err != nil {
		t.Fatal(err)
	}
	want.SealedSegments = 1
	want.SealedBytes = want.ActiveBytes
	want.ActiveBytes = uint64(len(logMagic))
	if got := w.Stats(); got != want {
		t.Fatalf("first sealed file: got %+v, want %+v", got, want)
	}
}

func countActiveSyncs(w *Writer) *commitFile {
	w.mu.Lock()
	defer w.mu.Unlock()
	file := &commitFile{activeFile: w.active, syncBefore: func(int) error { return nil }}
	w.active = file
	return file
}

func TestSealSyncsOnlyWhenNeeded(t *testing.T) {
	for _, tc := range []struct {
		name string
		opts Options
	}{{"direct", Options{Sync: true}}, {"queued", Options{Sync: true, GroupMax: 8}}, {"none", Options{}}} {
		t.Run(tc.name, func(t *testing.T) {
			w := openTestWriter(t, t.TempDir(), tc.opts)
			for _, seal := range []func() error{w.Seal, w.Close} {
				file := countActiveSyncs(w)
				if err := w.Reset(); err != nil {
					t.Fatal(err)
				}
				if (file.syncs == 1) != tc.opts.Sync {
					t.Fatalf("unexpected commit sync count %d", file.syncs)
				}
				if err := seal(); err != nil {
					t.Fatal(err)
				}
				if file.syncs != 1 {
					t.Fatalf("one-frame segment synced %d times", file.syncs)
				}
			}
		})
	}
}

func TestSealRecoveredPrefixRequiresSync(t *testing.T) {
	dir := t.TempDir()
	prefix := testSegment(t, 1, "before-restart")
	if err := os.WriteFile(filepath.Join(dir, activeName), prefix, 0o600); err != nil {
		t.Fatal(err)
	}
	recovered := func(string, func([]byte, []byte) error) (rustengine.GoLogRecovery, error) {
		return rustengine.GoLogRecovery{LastSequence: 1, ActiveEnd: uint64(len(prefix))}, nil
	}
	w, err := openWithRecovery(dir, Options{Sync: true, MaxAge: time.Hour}, nil, recovered)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = w.Close() })
	file := countActiveSyncs(w)
	file.syncBefore = func(int) error { return errInjectedCommit }
	if err := w.Seal(); !errors.Is(err, errInjectedCommit) {
		t.Fatalf("recovered prefix skipped sync or lost error: %v", err)
	}
	if stats := w.Stats(); stats.Fault == "" || stats.SealedSegments != 0 || stats.SyncCount != 0 {
		t.Fatalf("failed seal published recovery data: %+v", stats)
	}
	if err := w.Reset(); !errors.Is(err, errInjectedCommit) {
		t.Fatalf("writer lost seal fault: %v", err)
	}
}

func TestSealAfterCommitRollback(t *testing.T) {
	dir := t.TempDir()
	w := openTestWriter(t, dir, Options{Sync: true})
	file := countActiveSyncs(w)
	file.syncBefore = func(n int) error {
		if n == 2 {
			return errInjectedCommit
		}
		return nil
	}
	if err := w.Put([]byte("k"), []byte("saved")); err != nil {
		t.Fatal(err)
	}
	if err := w.Reset(); !errors.Is(err, errInjectedCommit) {
		t.Fatalf("failed sync returned %v", err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	if file.syncs != 3 || w.Stats().SyncCount != 1 {
		t.Fatalf("expected commit, failed sync and rollback sync, got %d calls", file.syncs)
	}
	got := requireFile(t, filepath.Join(dir, "log-00000000000000000001-00000000000000000001.seg"))
	if !bytes.Equal(got, testSegment(t, 1, "saved")) {
		t.Fatalf("rollback sealed unexpected bytes: %x", got)
	}
}

func TestReopenTruncatesUnconfirmedTail(t *testing.T) {
	directory := t.TempDir()
	first, err := encodeFrame(nil, 1, []WriteOp{{Key: []byte("key"), Value: []byte("original")}}, false)
	if err != nil {
		t.Fatal(err)
	}
	activePath := filepath.Join(directory, activeName)
	prefix := append([]byte(logMagic), first...)
	if err := os.WriteFile(activePath, append(bytes.Clone(prefix), []byte("unconfirmed-tail")...), 0o600); err != nil {
		t.Fatal(err)
	}
	recovered := func(string, func([]byte, []byte) error) (rustengine.GoLogRecovery, error) {
		return rustengine.GoLogRecovery{LastSequence: 1, ActiveEnd: uint64(len(prefix))}, nil
	}
	reopened, err := openWithRecovery(directory, Options{}, nil, recovered)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = reopened.Close() })
	if got := requireFile(t, activePath); !bytes.Equal(got, prefix) {
		t.Fatalf("active prefix was changed: %x", got)
	}
	file := countActiveSyncs(reopened)
	if err := reopened.Delete([]byte("key")); err != nil {
		t.Fatal(err)
	}
	newFrame := requireFile(t, activePath)[len(prefix):]
	if sequence := binary.LittleEndian.Uint64(newFrame[8:16]); sequence != 2 {
		t.Fatalf("reopened writer used sequence %d", sequence)
	}
	if newFrame[20] != 2 {
		t.Fatalf("reopened writer used record type %d", newFrame[20])
	}
	// The unsynced delete invalidates the sync done by recovery's truncate.
	if err := reopened.Close(); err != nil || file.syncs != 1 {
		t.Fatalf("close after tail repair: syncs=%d err=%v", file.syncs, err)
	}
}

func TestAgeSealsWithoutAdditionalWrites(t *testing.T) {
	t.Run("sync", func(t *testing.T) { checkAgeSeal(t, true) })
	t.Run("none", func(t *testing.T) { checkAgeSeal(t, false) })
}

func checkAgeSeal(t *testing.T, commitSync bool) {
	directory := t.TempDir()
	w := openTestWriter(t, directory, Options{Sync: commitSync, MaxAge: 20 * time.Millisecond})
	file := countActiveSyncs(w)
	if err := w.Reset(); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(3 * time.Second)
	for {
		stats := w.Stats()
		if stats.Fault != "" {
			t.Fatalf("age sealing failed: %s", stats.Fault)
		}
		if stats.SealedSegments == 1 && stats.ActiveBytes == uint64(len(logMagic)) {
			if file.syncs != 1 {
				t.Fatalf("aged segment synced %d times", file.syncs)
			}
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("age worker did not seal: %+v", stats)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func TestAppendFailurePoisonsWriterWhenRollbackFails(t *testing.T) {
	w := openTestWriter(t, t.TempDir(), Options{Sync: true})
	if err := w.Put([]byte("first"), []byte("complete")); err != nil {
		t.Fatal(err)
	}
	if err := w.active.Close(); err != nil {
		t.Fatal(err)
	}
	if err := w.Put([]byte("second"), []byte("rejected")); err == nil {
		t.Fatal("invalid active descriptor accepted a write")
	}
	fail := w.Stats()
	if fail.LastSequence != 1 || fail.SyncCount != 1 || fail.Fault == "" {
		t.Fatalf("writer advanced sequence on failure: %+v", fail)
	}
	if err := w.Reset(); err == nil || err.Error() != fail.Fault {
		t.Fatalf("writer did not preserve the original poison error: %v", err)
	}
}

func TestPartialActiveHeaderRepairRequiresMagicPrefix(t *testing.T) {
	for _, tc := range []struct {
		name   string
		header string
		repair bool
	}{
		{name: "empty", repair: true},
		{name: "magic prefix", header: "KGLL", repair: true},
		{name: "foreign header", header: "wrong"},
		{name: "complete header", header: logMagic},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			path := filepath.Join(dir, activeName)
			if err := os.WriteFile(path, []byte(tc.header), 0o600); err != nil {
				t.Fatal(err)
			}
			w, err := openWithRecovery(dir, Options{}, nil, emptyRecovery)
			if !tc.repair {
				if err == nil {
					_ = w.Close()
					t.Fatal("conflicting file was overwritten")
				}
				if got := requireFile(t, path); string(got) != tc.header {
					t.Fatalf("conflicting file changed: %x", got)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			defer w.Close()
			if got := requireFile(t, path); string(got) != logMagic {
				t.Fatalf("active file was not repaired: %x", got)
			}
		})
	}
}
