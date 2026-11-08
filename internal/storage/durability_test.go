package storage

import (
	"encoding/binary"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/Sifr-Dev/Flux/internal/record"
)

// TestAppendFailureRollsBackIndex forces the data write to fail and checks that
// neither the offset nor the sparse index advanced. A dangling index entry
// would make later fetches skip a batch after the log became writable again.
func TestAppendFailureRollsBackIndex(t *testing.T) {
	dir := t.TempDir()
	cfg := DefaultConfig()
	cfg.IndexIntervalBytes = 1
	l, err := Open(dir, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()

	ts := time.Now().UnixMilli()
	if _, err := l.Append(makeBatch(t, 0, 2, ts, 8)); err != nil {
		t.Fatal(err)
	}
	entriesBefore := l.IndexEntryCount()
	nextBefore := l.NextOffset()

	// Make the active segment read-only so the next WriteAt fails while the
	// index file stays writable.
	active := l.active
	orig := active.file
	ro, err := os.Open(orig.Name())
	if err != nil {
		t.Fatal(err)
	}
	active.file = ro
	_, appendErr := l.Append(makeBatch(t, 0, 2, ts+1, 8))
	active.file = orig
	if closeErr := ro.Close(); closeErr != nil {
		t.Fatal(closeErr)
	}
	if appendErr == nil {
		t.Fatal("append to a read-only segment unexpectedly succeeded")
	}
	if got := l.IndexEntryCount(); got != entriesBefore {
		t.Fatalf("index entries after failed append = %d, want %d", got, entriesBefore)
	}
	if got, want := active.indexSize, int64(entriesBefore*8); got != want {
		t.Fatalf("index file size after rollback = %d, want %d", got, want)
	}
	if got := l.NextOffset(); got != nextBefore {
		t.Fatalf("next offset after failed append = %d, want %d", got, nextBefore)
	}

	// The log must still be usable: the next append gets the failed batch's
	// offset and every record stays reachable.
	res, err := l.Append(makeBatch(t, 0, 2, ts+2, 8))
	if err != nil {
		t.Fatal(err)
	}
	if res.BaseOffset != nextBefore {
		t.Fatalf("append after failure base = %d, want %d", res.BaseOffset, nextBefore)
	}
	fr, err := l.Fetch(0, 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	recs, err := record.DecodeBatchSet(fr.Records)
	if err != nil {
		t.Fatal(err)
	}
	if len(recs) != 4 {
		t.Fatalf("decoded %d records, want 4", len(recs))
	}
	for i, r := range recs {
		if r.Offset != int64(i) {
			t.Fatalf("record %d offset = %d", i, r.Offset)
		}
	}
}

// TestRollSealsDirtySegment checks the interval policy's bookkeeping: once a
// segment is sealed, it must not be left waiting for the periodic sync loop
// that only knows about the active segment.
func TestRollSealsDirtySegment(t *testing.T) {
	dir := t.TempDir()
	cfg := DefaultConfig()
	cfg.Fsync = FsyncInterval
	cfg.FsyncInterval = time.Hour
	cfg.SegmentBytes = 100
	l, err := Open(dir, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()

	ts := time.Now().UnixMilli()
	if _, err := l.Append(makeBatch(t, 0, 1, ts, 8)); err != nil {
		t.Fatal(err)
	}
	if len(l.dirty) != 1 {
		t.Fatalf("dirty segments after first append = %d, want 1", len(l.dirty))
	}
	if _, err := l.Append(makeBatch(t, 0, 1, ts+1, 8)); err != nil {
		t.Fatal(err)
	}
	if l.SegmentCount() < 2 {
		t.Fatalf("expected a roll, segment count = %d", l.SegmentCount())
	}
	if _, dirty := l.dirty[l.segs[0]]; dirty {
		t.Fatal("sealed segment was left dirty after a roll")
	}
	if len(l.dirty) != 1 {
		t.Fatalf("dirty segments after roll = %d, want only the active segment", len(l.dirty))
	}
	if err := l.Sync(); err != nil {
		t.Fatal(err)
	}
	if len(l.dirty) != 0 {
		t.Fatalf("dirty segments after Sync = %d, want 0", len(l.dirty))
	}
}

// TestOpenRejectsOffsetGap builds a second segment whose base does not continue
// the first segment and checks that Open refuses it instead of serving a log
// with holes.
func TestOpenRejectsOffsetGap(t *testing.T) {
	dir := t.TempDir()
	cfg := DefaultConfig()
	cfg.SegmentBytes = 100
	l, err := Open(dir, cfg)
	if err != nil {
		t.Fatal(err)
	}
	ts := time.Now().UnixMilli()
	for i := 0; i < 4; i++ {
		if _, err := l.Append(makeBatch(t, 0, 1, ts+int64(i), 8)); err != nil {
			t.Fatal(err)
		}
	}
	bases := l.SegmentBases()
	if len(bases) < 2 {
		t.Fatalf("setup produced %d segments", len(bases))
	}
	if err := l.Close(); err != nil {
		t.Fatal(err)
	}

	last := bases[len(bases)-1]
	data, err := os.ReadFile(SegmentPath(dir, last))
	if err != nil {
		t.Fatal(err)
	}
	// Base offset sits outside the CRC-protected region, so moving the batch
	// (and the segment base) leaves a structurally valid segment.
	gapBase := last + 5
	binary.BigEndian.PutUint64(data[0:8], uint64(gapBase))
	if err := os.WriteFile(SegmentPath(dir, gapBase), data, 0o644); err != nil {
		t.Fatal(err)
	}
	idx, err := os.ReadFile(IndexPath(dir, last))
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(IndexPath(dir, gapBase), idx, 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(SegmentPath(dir, last)); err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(IndexPath(dir, last)); err != nil {
		t.Fatal(err)
	}

	_, err = Open(dir, cfg)
	if err == nil {
		t.Fatal("Open accepted a log with a gap between segments")
	}
	if !strings.Contains(err.Error(), "starts at offset") {
		t.Fatalf("unexpected error: %v", err)
	}
}
