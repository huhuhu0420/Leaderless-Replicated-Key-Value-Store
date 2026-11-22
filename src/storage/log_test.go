package storage

import (
	"bytes"
	"errors"
	"math/rand/v2"
	"slices"
	"testing"

	"dynamo/core"
)

// ---- helpers ----

// object returns a one-sibling Object written by n1 with the given counter.
func object(value string, counter uint64) core.Object {
	return core.Object{
		Siblings: []core.Sibling{{Dot: core.Dot{Node: "n1", Counter: counter}, Value: []byte(value)}},
		Clock:    core.VClock{"n1": counter},
	}
}

func openLog(t *testing.T, f File) *Log {
	t.Helper()
	l, err := OpenLog(f, "n1", core.NoFailpoints{})
	if err != nil {
		t.Fatalf("OpenLog: %v", err)
	}
	return l
}

func put(t *testing.T, l *Log, key, value string, counter uint64) {
	t.Helper()
	if err := l.Put(key, object(value, counter)); err != nil {
		t.Fatalf("Put(%q): %v", key, err)
	}
}

// wantValue fails unless key holds exactly one sibling with value, or, when
// value is "", unless key is absent.
func wantValue(t *testing.T, l *Log, key, value string) {
	t.Helper()
	obj, ok := l.Get(key)
	if value == "" {
		if ok {
			t.Errorf("Get(%q) = %+v, want absent", key, obj)
		}
		return
	}
	if !ok || len(obj.Siblings) != 1 || string(obj.Siblings[0].Value) != value {
		t.Errorf("Get(%q) = %+v (found %v), want one sibling %q", key, obj, ok, value)
	}
}

func fileSize(t *testing.T, f File) int {
	t.Helper()
	b, err := f.ReadAll()
	if err != nil {
		t.Fatalf("ReadAll: %v", err)
	}
	return len(b)
}

func encode(t *testing.T, key, value string, counter uint64) []byte {
	t.Helper()
	b, err := encodeRecord(record{Key: key, Obj: object(value, counter)})
	if err != nil {
		t.Fatalf("encodeRecord: %v", err)
	}
	return b
}

// crashOn crashes on the first hit of one failpoint.
type crashOn struct {
	name string
	hit  bool
}

func (c *crashOn) Hit(_ core.NodeID, name string) bool {
	if name != c.name || c.hit {
		return false
	}
	c.hit = true
	return true
}

// ---- record encoding ----

func TestDecodeRecordRoundTrip(t *testing.T) {
	b := encode(t, "k", "v1", 3)
	r, size, ok := decodeRecord(b)
	if !ok || r.Key != "k" || r.Deleted || size != len(b) {
		t.Fatalf("decodeRecord = (%+v, size %d, ok %v), want (k, %d, true)", r, size, ok, len(b))
	}
	if string(r.Obj.Siblings[0].Value) != "v1" || r.Obj.Clock["n1"] != 3 {
		t.Errorf("decoded object = %+v", r.Obj)
	}
}

// Every proper prefix of a record is incomplete, wherever the cut falls:
// inside the header, inside the payload, or one byte short.
func TestDecodeRecordRejectsEveryPrefix(t *testing.T) {
	b := encode(t, "k", "v1", 1)
	for n := 0; n < len(b); n++ {
		if _, _, ok := decodeRecord(b[:n]); ok {
			t.Errorf("prefix of %d/%d bytes decoded as a full record", n, len(b))
		}
	}
}

// A record followed by more bytes reports only its own size.
func TestDecodeRecordIgnoresTrailingBytes(t *testing.T) {
	first := encode(t, "a", "v1", 1)
	b := append(append([]byte{}, first...), encode(t, "b", "v2", 2)...)
	if _, size, ok := decodeRecord(b); !ok || size != len(first) {
		t.Errorf("size = %d (ok %v), want %d", size, ok, len(first))
	}
}

// A flipped bit anywhere in the payload is caught by the checksum.
func TestDecodeRecordRejectsCorruptPayload(t *testing.T) {
	b := encode(t, "k", "v1", 1)
	for i := headerSize; i < len(b); i++ {
		bad := bytes.Clone(b)
		bad[i] ^= 0x01
		if _, _, ok := decodeRecord(bad); ok {
			t.Errorf("byte %d flipped, record still accepted", i)
		}
	}
}

// ---- normal operation ----

func TestLogEmptyFile(t *testing.T) {
	l := openLog(t, &MemFile{})
	wantValue(t, l, "k", "")
}

func TestLogPutGet(t *testing.T) {
	l := openLog(t, &MemFile{})
	put(t, l, "k", "v1", 1)
	wantValue(t, l, "k", "v1")
}

// Put returns only after the record is synced.
func TestLogPutIsSynced(t *testing.T) {
	f := &MemFile{}
	l := openLog(t, f)
	put(t, l, "k", "v1", 1)
	if len(f.pending) != 0 || len(f.synced) == 0 {
		t.Errorf("after Put: %d synced, %d pending bytes; want all synced", len(f.synced), len(f.pending))
	}
}

func TestLogReopenRestoresEveryKey(t *testing.T) {
	f := &MemFile{}
	l := openLog(t, f)
	put(t, l, "a", "va", 1)
	put(t, l, "b", "vb", 2)

	l = openLog(t, f)
	wantValue(t, l, "a", "va")
	wantValue(t, l, "b", "vb")
}

// Each record holds the whole Object, so the last record of a key wins.
func TestLogReopenLastRecordWins(t *testing.T) {
	f := &MemFile{}
	l := openLog(t, f)
	put(t, l, "k", "old", 1)
	put(t, l, "k", "new", 2)

	l = openLog(t, f)
	wantValue(t, l, "k", "new")
}

// The full Object survives the round trip, including several siblings and
// a clock entry with no sibling left (an overwritten write).
func TestLogReopenKeepsWholeObject(t *testing.T) {
	f := &MemFile{}
	l := openLog(t, f)
	want := core.Object{
		Siblings: []core.Sibling{
			{Dot: core.Dot{Node: "n1", Counter: 2}, Value: []byte("a")},
			{Dot: core.Dot{Node: "n2", Counter: 1}, Value: []byte("b")},
		},
		Clock: core.VClock{"n1": 2, "n2": 1, "n3": 5},
	}
	if err := l.Put("k", want); err != nil {
		t.Fatal(err)
	}

	got, _ := openLog(t, f).Get("k")
	if len(got.Siblings) != 2 || got.Siblings[0].Dot != want.Siblings[0].Dot ||
		got.Siblings[1].Dot != want.Siblings[1].Dot ||
		string(got.Siblings[0].Value) != "a" || string(got.Siblings[1].Value) != "b" {
		t.Errorf("siblings = %+v, want %+v", got.Siblings, want.Siblings)
	}
	if len(got.Clock) != 3 || got.Clock["n3"] != 5 {
		t.Errorf("clock = %v, want %v", got.Clock, want.Clock)
	}
}

// Neither the Object passed to Put nor the one returned by Get shares
// memory with what the Log stores.
func TestLogDoesNotShareMemory(t *testing.T) {
	l := openLog(t, &MemFile{})
	obj := object("v1", 1)
	if err := l.Put("k", obj); err != nil {
		t.Fatal(err)
	}
	obj.Siblings[0].Value[0] = 'X'
	obj.Clock["n1"] = 99

	got, _ := l.Get("k")
	got.Siblings[0].Value[0] = 'Y'
	got.Clock["n1"] = 98

	again, _ := l.Get("k")
	if string(again.Siblings[0].Value) != "v1" || again.Clock["n1"] != 1 {
		t.Errorf("stored object changed to %+v", again)
	}
}

// ---- failpoints ----

// Crash before fsync: Put fails, nothing new is synced, and the in-memory
// index is not updated.
func TestLogFailpointBeforeFsync(t *testing.T) {
	f := &MemFile{}
	l := openLog(t, f)
	put(t, l, "a", "va", 1)
	synced := len(f.synced)

	l.fp = &crashOn{name: core.FPStorageBeforeFsync}
	if err := l.Put("b", object("vb", 2)); !errors.Is(err, ErrCrashed) {
		t.Fatal("Put succeeded through a crash")
	}
	if len(f.synced) != synced {
		t.Errorf("synced grew from %d to %d bytes", synced, len(f.synced))
	}
	wantValue(t, l, "b", "")
}

// Crash mid-record: only part of the record was written, and it never
// shows up after recovery even if those bytes reached the disk.
func TestLogFailpointMidRecord(t *testing.T) {
	f := &MemFile{}
	l := openLog(t, f)
	put(t, l, "a", "va", 1)
	good := fileSize(t, f)

	l.fp = &crashOn{name: core.FPStorageMidRecord}
	if err := l.Put("b", object("vb", 2)); !errors.Is(err, ErrCrashed) {
		t.Fatal("Put succeeded through a crash")
	}
	if len(f.pending) == 0 || len(f.pending) >= len(encode(t, "b", "vb", 2)) {
		t.Fatalf("%d pending bytes, want part of one record", len(f.pending))
	}
	f.Sync() // worst case: the torn half reached the disk

	l = openLog(t, f)
	wantValue(t, l, "a", "va")
	wantValue(t, l, "b", "")
	if got := fileSize(t, f); got != good {
		t.Errorf("file is %d bytes after recovery, want %d (torn tail truncated)", got, good)
	}
}

// ---- recovery ----

// Cut the unsynced tail at every possible byte. Synced records always
// survive; an unsynced record survives only if all of it reached the disk;
// and recovery always leaves the file ending on a record boundary.
func TestLogRecoverAtEveryCut(t *testing.T) {
	a := encode(t, "a", "va", 1)
	b := encode(t, "b", "vb", 2)
	c := encode(t, "c", "vc", 3)
	tail := append(append([]byte{}, b...), c...)

	for cut := 0; cut <= len(tail); cut++ {
		f := &MemFile{synced: bytes.Clone(a)}
		f.synced = append(f.synced, tail[:cut]...)

		l := openLog(t, f)
		wantB, wantC, wantSize := "", "", len(a)
		if cut >= len(b) {
			wantB, wantSize = "vb", len(a)+len(b)
		}
		if cut == len(tail) {
			wantC, wantSize = "vc", len(a)+len(tail)
		}
		wantValue(t, l, "a", "va")
		wantValue(t, l, "b", wantB)
		wantValue(t, l, "c", wantC)
		if got := fileSize(t, f); got != wantSize {
			t.Errorf("cut %d: file is %d bytes after recovery, want %d", cut, got, wantSize)
		}
	}
}

// After a torn tail is truncated, new records are readable on the next
// recovery. Without the truncation they would sit behind the torn bytes and
// be dropped with them.
func TestLogAppendAfterTruncatedTail(t *testing.T) {
	a := encode(t, "a", "va", 1)
	b := encode(t, "b", "vb", 2)
	f := &MemFile{synced: append(bytes.Clone(a), b[:len(b)/2]...)}

	l := openLog(t, f)
	put(t, l, "c", "vc", 3)

	l = openLog(t, f)
	wantValue(t, l, "a", "va")
	wantValue(t, l, "b", "")
	wantValue(t, l, "c", "vc")
}

// A corrupted last record is treated like a torn one.
func TestLogCorruptLastRecord(t *testing.T) {
	a := encode(t, "a", "va", 1)
	b := encode(t, "b", "vb", 2)
	b[len(b)-1] ^= 0xFF
	f := &MemFile{synced: append(bytes.Clone(a), b...)}

	l := openLog(t, f)
	wantValue(t, l, "a", "va")
	wantValue(t, l, "b", "")
	if got := fileSize(t, f); got != len(a) {
		t.Errorf("file is %d bytes, want %d", got, len(a))
	}
}

// ---- Delete (tombstones) ----

// Delete removes the key from Get and Keys right away, and the tombstone is
// synced before Delete returns.
func TestLogDelete(t *testing.T) {
	f := &MemFile{}
	l := openLog(t, f)
	put(t, l, "a", "va", 1)
	put(t, l, "b", "vb", 2)

	if err := l.Delete("a"); err != nil {
		t.Fatalf("Delete: %v", err)
	}
	wantValue(t, l, "a", "")
	wantValue(t, l, "b", "vb")
	if got := l.Keys(""); !slices.Equal(got, []string{"b"}) {
		t.Errorf("Keys = %v, want [b]", got)
	}
	if len(f.pending) != 0 {
		t.Errorf("%d bytes still pending after Delete, want tombstone synced", len(f.pending))
	}
}

// A deleted key stays deleted after reopen: replay must apply the tombstone,
// not store an empty object under the key.
func TestLogDeleteSurvivesReopen(t *testing.T) {
	f := &MemFile{}
	l := openLog(t, f)
	put(t, l, "a", "va", 1)
	put(t, l, "b", "vb", 2)
	if err := l.Delete("a"); err != nil {
		t.Fatalf("Delete: %v", err)
	}

	l = openLog(t, f)
	wantValue(t, l, "a", "")
	wantValue(t, l, "b", "vb")
	if got := l.Keys(""); !slices.Equal(got, []string{"b"}) {
		t.Errorf("Keys after reopen = %v, want [b]", got)
	}
}

// Put after Delete brings the key back, and so does replay, since the later
// record wins.
func TestLogPutAfterDelete(t *testing.T) {
	f := &MemFile{}
	l := openLog(t, f)
	put(t, l, "a", "v1", 1)
	if err := l.Delete("a"); err != nil {
		t.Fatalf("Delete: %v", err)
	}
	put(t, l, "a", "v2", 2)
	wantValue(t, l, "a", "v2")

	l = openLog(t, f)
	wantValue(t, l, "a", "v2")
}

// Deleting a key that is not stored succeeds and writes nothing.
func TestLogDeleteMissingKey(t *testing.T) {
	f := &MemFile{}
	l := openLog(t, f)
	put(t, l, "a", "va", 1)
	size := fileSize(t, f)

	if err := l.Delete("nope"); err != nil {
		t.Errorf("Delete of a missing key = %v, want nil", err)
	}
	if got := fileSize(t, f); got != size {
		t.Errorf("file grew from %d to %d bytes", size, got)
	}
	wantValue(t, l, "a", "va")
}

// A crash while writing the tombstone: Delete fails, the key is still
// visible, and after recovery the key is still there (the torn tombstone
// is truncated, not applied).
func TestLogDeleteCrash(t *testing.T) {
	for _, fp := range []string{core.FPStorageMidRecord, core.FPStorageBeforeFsync} {
		t.Run(fp, func(t *testing.T) {
			f := &MemFile{}
			l := openLog(t, f)
			put(t, l, "a", "va", 1)

			l.fp = &crashOn{name: fp}
			if err := l.Delete("a"); !errors.Is(err, ErrCrashed) {
				t.Fatalf("Delete = %v, want ErrCrashed", err)
			}
			wantValue(t, l, "a", "va")

			f.Crash(rand.New(rand.NewPCG(1, 2)))
			if fp == core.FPStorageMidRecord {
				// MidRecord never writes the whole tombstone, so even if every
				// pending byte reached the disk the key must come back.
				wantValue(t, openLog(t, f), "a", "va")
			} else {
				// BeforeFsync: the tombstone may or may not have reached the
				// disk; either way recovery yields a valid state.
				l = openLog(t, f)
				if obj, ok := l.Get("a"); ok && (len(obj.Siblings) != 1 || string(obj.Siblings[0].Value) != "va") {
					t.Errorf("Get(a) after recovery = %+v, want va or absent", obj)
				}
			}
		})
	}
}

// ---- Keys ----

// Keys returns only matching keys, sorted, whatever the insertion order.
func TestLogKeysPrefixSorted(t *testing.T) {
	l := openLog(t, &MemFile{})
	for i, k := range []string{"hint/n3/b", "user", "hint/n2/z", "hint/n3/a", "hint/n30/x"} {
		put(t, l, k, "v", uint64(i+1))
	}

	cases := []struct {
		prefix string
		want   []string
	}{
		{"hint/n3/", []string{"hint/n3/a", "hint/n3/b"}},
		{"hint/", []string{"hint/n2/z", "hint/n3/a", "hint/n3/b", "hint/n30/x"}},
		{"", []string{"hint/n2/z", "hint/n3/a", "hint/n3/b", "hint/n30/x", "user"}},
		{"missing/", nil},
	}
	for _, c := range cases {
		if got := l.Keys(c.prefix); len(got) != len(c.want) || !slices.Equal(got, c.want) {
			t.Errorf("Keys(%q) = %v, want %v", c.prefix, got, c.want)
		}
	}
}

// Keys after reopen sees exactly what replay rebuilt.
func TestLogKeysAfterReopen(t *testing.T) {
	f := &MemFile{}
	l := openLog(t, f)
	put(t, l, "hint/n2/a", "v", 1)
	put(t, l, "hint/n2/b", "v", 2)
	put(t, l, "k", "v", 3)

	l = openLog(t, f)
	if got := l.Keys("hint/"); !slices.Equal(got, []string{"hint/n2/a", "hint/n2/b"}) {
		t.Errorf("Keys(hint/) after reopen = %v", got)
	}
}

// ---- MemFile ----

// Crash keeps synced bytes, and keeps some prefix of the pending ones.
func TestMemFileCrashKeepsPrefix(t *testing.T) {
	for seed := uint64(0); seed < 50; seed++ {
		f := &MemFile{}
		f.Write([]byte("synced"))
		f.Sync()
		f.Write([]byte("pending"))

		f.Crash(rand.New(rand.NewPCG(seed, 0)))
		got, _ := f.ReadAll()
		if !bytes.HasPrefix(got, []byte("synced")) || !bytes.HasPrefix([]byte("syncedpending"), got) {
			t.Errorf("seed %d: after crash file = %q", seed, got)
		}
		if len(f.pending) != 0 {
			t.Errorf("seed %d: %d pending bytes left after crash", seed, len(f.pending))
		}
	}
}

// Over many seeds, Crash produces every outcome: nothing kept, a partial
// tail, and everything kept.
func TestMemFileCrashCoversAllOutcomes(t *testing.T) {
	var none, some, all bool
	for seed := uint64(0); seed < 200; seed++ {
		f := &MemFile{}
		f.Write([]byte("pending"))
		f.Crash(rand.New(rand.NewPCG(seed, 0)))
		switch n := len(f.synced); {
		case n == 0:
			none = true
		case n == len("pending"):
			all = true
		default:
			some = true
		}
	}
	if !none || !some || !all {
		t.Errorf("outcomes seen: none=%v some=%v all=%v, want all three", none, some, all)
	}
}

// Same seed, same crash.
func TestMemFileCrashDeterministic(t *testing.T) {
	run := func() []byte {
		f := &MemFile{}
		f.Write([]byte("0123456789"))
		f.Crash(rand.New(rand.NewPCG(7, 0)))
		b, _ := f.ReadAll()
		return b
	}
	if a, b := run(), run(); !bytes.Equal(a, b) {
		t.Errorf("same seed gave %q and %q", a, b)
	}
}

// Log and MemFile together: after a crash at any seed, recovery never
// fails, never loses a synced key, and never returns a partial record.
func TestLogRecoverAfterRandomCrash(t *testing.T) {
	for seed := uint64(0); seed < 100; seed++ {
		f := &MemFile{}
		l := openLog(t, f)
		put(t, l, "a", "va", 1)

		l.fp = &crashOn{name: core.FPStorageBeforeFsync}
		l.Put("b", object("vb", 2)) // whole record written, not synced
		f.Crash(rand.New(rand.NewPCG(seed, 0)))

		l = openLog(t, f)
		wantValue(t, l, "a", "va")
		if obj, ok := l.Get("b"); ok && string(obj.Siblings[0].Value) != "vb" {
			t.Errorf("seed %d: b = %+v, want absent or vb", seed, obj)
		}
	}
}
