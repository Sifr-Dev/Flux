package storage

import (
	"context"
	"encoding/binary"
	"math"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/Sifr-Dev/Flux/internal/record"
)

func makeBatch(t *testing.T, base int64, n int, ts int64, valueSize int) []byte {
	t.Helper()
	recs := make([]record.Record, n)
	val := make([]byte, valueSize)
	for i := range val {
		val[i] = byte('a' + i%26)
	}
	for i := 0; i < n; i++ {
		recs[i] = record.Record{Timestamp: ts + int64(i), Value: val}
	}
	b, err := record.Build(recs, record.BuildOptions{BaseOffset: base, Timestamp: ts})
	if err != nil {
		t.Fatalf("build batch: %v", err)
	}
	return b
}

func TestAppendFetchRoundtrip(t *testing.T) {
	dir := t.TempDir()
	cfg := DefaultConfig()
	cfg.SegmentBytes = 4096 // force several segments
	cfg.IndexIntervalBytes = 128
	l, err := Open(dir, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()

	ts := time.Now().UnixMilli()
	var wantOffsets []int64
	for i := 0; i < 50; i++ {
		b := makeBatch(t, 0, 5, ts+int64(i*10), 32)
		res, err := l.Append(b)
		if err != nil {
			t.Fatalf("append %d: %v", i, err)
		}
		if res.BaseOffset != int64(i*5) {
			t.Fatalf("append %d base = %d, want %d", i, res.BaseOffset, i*5)
		}
		wantOffsets = append(wantOffsets, res.BaseOffset)
	}
	if got, want := l.NextOffset(), int64(250); got != want {
		t.Fatalf("next offset = %d, want %d", got, want)
	}
	if l.SegmentCount() < 2 {
		t.Fatalf("expected multiple segments, got %d", l.SegmentCount())
	}

	// Fetch from every 17th offset and verify decoded absolute offsets.
	for off := int64(0); off < 250; off += 17 {
		fr, err := l.Fetch(off, 4096)
		if err != nil {
			t.Fatalf("fetch %d: %v", off, err)
		}
		if fr.HighWatermark != 250 {
			t.Fatalf("high watermark = %d, want 250", fr.HighWatermark)
		}
		recs, err := record.DecodeBatchSet(fr.Records)
		if err != nil {
			t.Fatalf("decode at %d: %v", off, err)
		}
		if len(recs) == 0 {
			t.Fatalf("no records at offset %d", off)
		}
		if recs[0].Offset > off || recs[len(recs)-1].Offset < off {
			t.Fatalf("fetch %d returned offsets [%d,%d]", off, recs[0].Offset, recs[len(recs)-1].Offset)
		}
		for i := 1; i < len(recs); i++ {
			if recs[i].Offset != recs[i-1].Offset+1 {
				t.Fatalf("non-contiguous offsets %d -> %d", recs[i-1].Offset, recs[i].Offset)
			}
		}
	}

	if _, err := l.Fetch(250, 4096); err != nil {
		t.Fatalf("fetch at end: %v", err)
	}
	if _, err := l.Fetch(251, 4096); err == nil {
		t.Fatal("expected out-of-range error past the end")
	}
	if _, err := l.Fetch(-1, 4096); err == nil {
		t.Fatal("expected out-of-range error below the start")
	}

	// Reopen and verify the same state.
	if err := l.Close(); err != nil {
		t.Fatal(err)
	}
	l2, err := Open(dir, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer l2.Close()
	if l2.NextOffset() != 250 {
		t.Fatalf("after reopen next = %d", l2.NextOffset())
	}
	if l2.RecoveredBytes() != 0 {
		t.Fatalf("clean reopen truncated %d bytes", l2.RecoveredBytes())
	}
	fr, err := l2.Fetch(100, 2048)
	if err != nil {
		t.Fatal(err)
	}
	recs, err := record.DecodeBatchSet(fr.Records)
	if err != nil || len(recs) == 0 || recs[0].Offset > 100 {
		t.Fatalf("post-reopen fetch: recs=%d err=%v", len(recs), err)
	}
}

func TestRecoveryTruncatesPartialTail(t *testing.T) {
	dir := t.TempDir()
	cfg := DefaultConfig()
	l, err := Open(dir, cfg)
	if err != nil {
		t.Fatal(err)
	}
	ts := time.Now().UnixMilli()
	for i := 0; i < 5; i++ {
		if _, err := l.Append(makeBatch(t, 0, 10, ts+int64(i), 16)); err != nil {
			t.Fatal(err)
		}
	}
	if err := l.Close(); err != nil {
		t.Fatal(err)
	}

	// Simulate a crash mid-append: write the first 60% of a valid batch.
	partial := makeBatch(t, 0, 10, ts+100, 16)
	path := SegmentPath(dir, 0)
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_APPEND, 0)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.Write(partial[:len(partial)*3/5]); err != nil {
		t.Fatal(err)
	}
	f.Close()

	l2, err := Open(dir, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer l2.Close()
	if l2.NextOffset() != 50 {
		t.Fatalf("next offset after partial-tail recovery = %d, want 50", l2.NextOffset())
	}
	if got := l2.RecoveredBytes(); got != int64(len(partial)*3/5) {
		t.Fatalf("recovered bytes = %d, want %d", got, len(partial)*3/5)
	}
	// The log must still be appendable.
	res, err := l2.Append(makeBatch(t, 0, 1, ts+200, 16))
	if err != nil {
		t.Fatal(err)
	}
	if res.BaseOffset != 50 {
		t.Fatalf("append after recovery base = %d, want 50", res.BaseOffset)
	}
}

func TestRecoveryTruncatesCorruptCRC(t *testing.T) {
	dir := t.TempDir()
	cfg := DefaultConfig()
	l, err := Open(dir, cfg)
	if err != nil {
		t.Fatal(err)
	}
	ts := time.Now().UnixMilli()
	for i := 0; i < 3; i++ {
		if _, err := l.Append(makeBatch(t, 0, 4, ts+int64(i), 8)); err != nil {
			t.Fatal(err)
		}
	}
	if err := l.Close(); err != nil {
		t.Fatal(err)
	}

	// Read the file, flip one payload byte in the last batch, write it back.
	path := SegmentPath(dir, 0)
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	data[len(data)-1] ^= 0xff
	if err := os.WriteFile(path, data, 0o644); err != nil {
		t.Fatal(err)
	}

	l2, err := Open(dir, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer l2.Close()
	if l2.NextOffset() != 8 {
		t.Fatalf("next offset = %d, want 8 (last batch dropped)", l2.NextOffset())
	}
	if l2.RecoveredBytes() == 0 {
		t.Fatal("expected nonzero recovered bytes")
	}
}

func TestRecoveryDropsEverythingAfterCorruption(t *testing.T) {
	dir := t.TempDir()
	cfg := DefaultConfig()
	l, err := Open(dir, cfg)
	if err != nil {
		t.Fatal(err)
	}
	ts := time.Now().UnixMilli()
	for i := 0; i < 4; i++ {
		if _, err := l.Append(makeBatch(t, 0, 4, ts+int64(i), 8)); err != nil {
			t.Fatal(err)
		}
	}
	if err := l.Close(); err != nil {
		t.Fatal(err)
	}
	path := SegmentPath(dir, 0)
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	// Corrupt the second batch's CRC field and keep data after it.
	firstLen := 12 + int(binary.BigEndian.Uint32(data[8:12]))
	data[firstLen+18] ^= 0x01
	if err := os.WriteFile(path, data, 0o644); err != nil {
		t.Fatal(err)
	}
	l2, err := Open(dir, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer l2.Close()
	if l2.NextOffset() != 4 {
		t.Fatalf("next offset = %d, want 4 (truncate at first corrupt batch)", l2.NextOffset())
	}
	if _, err := l2.Fetch(4, 1024); err != nil {
		t.Fatalf("fetch after truncation: %v", err)
	}
}

func TestTimestampLookup(t *testing.T) {
	dir := t.TempDir()
	cfg := DefaultConfig()
	l, err := Open(dir, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	base := int64(1_700_000_000_000)
	for i := 0; i < 10; i++ {
		if _, err := l.Append(makeBatch(t, 0, 10, base+int64(i*1000), 4)); err != nil {
			t.Fatal(err)
		}
	}
	if got, _ := l.OffsetForTimestamp(TimestampEarliest); got != 0 {
		t.Fatalf("earliest = %d", got)
	}
	if got, _ := l.OffsetForTimestamp(TimestampLatest); got != 100 {
		t.Fatalf("latest = %d", got)
	}
	if got, _ := l.OffsetForTimestamp(base + 5000); got != 50 {
		t.Fatalf("timestamp lookup = %d, want 50", got)
	}
	if got, _ := l.OffsetForTimestamp(base + 5001); got != 51 {
		t.Fatalf("timestamp lookup = %d, want 51", got)
	}
	if got, _ := l.OffsetForTimestamp(base + 999999); got != -1 {
		t.Fatalf("past-end timestamp = %d, want -1", got)
	}
}

func TestRetentionBySize(t *testing.T) {
	dir := t.TempDir()
	cfg := DefaultConfig()
	cfg.SegmentBytes = 400
	cfg.RetentionBytes = 900
	cfg.RetentionCheckInterval = time.Hour
	l, err := Open(dir, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	ts := time.Now().UnixMilli()
	for i := 0; i < 30; i++ {
		if _, err := l.Append(makeBatch(t, 0, 5, ts+int64(i), 16)); err != nil {
			t.Fatal(err)
		}
	}
	if l.SegmentCount() < 3 {
		t.Fatalf("expected several segments, got %d", l.SegmentCount())
	}
	removed, bytes, err := l.EnforceRetention()
	if err != nil {
		t.Fatal(err)
	}
	if removed == 0 || bytes == 0 {
		t.Fatalf("retention removed %d segments / %d bytes", removed, bytes)
	}
	if l.Size() > cfg.RetentionBytes {
		t.Fatalf("size after retention = %d > %d", l.Size(), cfg.RetentionBytes)
	}
	if l.LogStartOffset() == 0 {
		t.Fatal("log start offset did not advance")
	}
	if _, err := l.Fetch(0, 1024); err == nil {
		t.Fatal("fetch before log start should fail")
	}
	if _, err := l.Fetch(l.LogStartOffset(), 1024); err != nil {
		t.Fatalf("fetch at log start: %v", err)
	}
}

func TestRetentionByTime(t *testing.T) {
	dir := t.TempDir()
	cfg := DefaultConfig()
	cfg.SegmentBytes = 300
	cfg.RetentionTime = time.Minute
	l, err := Open(dir, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	old := time.Now().Add(-2 * time.Hour).UnixMilli()
	for i := 0; i < 10; i++ {
		if _, err := l.Append(makeBatch(t, 0, 5, old+int64(i), 16)); err != nil {
			t.Fatal(err)
		}
	}
	removed, _, err := l.EnforceRetention()
	if err != nil {
		t.Fatal(err)
	}
	if removed == 0 {
		t.Fatal("expected old segments to expire")
	}
	if _, err := l.Fetch(0, 1024); err == nil {
		t.Fatal("old data should no longer be fetchable")
	}
}

func TestConcurrentAppendFetch(t *testing.T) {
	dir := t.TempDir()
	cfg := DefaultConfig()
	l, err := Open(dir, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	done := make(chan struct{})
	go func() {
		defer close(done)
		for i := 0; i < 200; i++ {
			if _, err := l.Fetch(int64(i), 1024); err != nil {
				// Offsets may not exist yet while the writer races ahead.
				if _, ok := err.(*ErrOffsetOutOfRange); !ok {
					t.Errorf("fetch: %v", err)
				}
			}
		}
	}()
	ts := time.Now().UnixMilli()
	for i := 0; i < 100; i++ {
		if _, err := l.Append(makeBatch(t, 0, 2, ts+int64(i), 8)); err != nil {
			t.Fatal(err)
		}
	}
	<-done
	if l.NextOffset() != 200 {
		t.Fatalf("next = %d", l.NextOffset())
	}
	_ = ctx
}

func TestWaitForData(t *testing.T) {
	dir := t.TempDir()
	l, err := Open(dir, DefaultConfig())
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	go func() {
		time.Sleep(50 * time.Millisecond)
		_, _ = l.Append(makeBatch(t, 0, 1, time.Now().UnixMilli(), 4))
	}()
	start := time.Now()
	if !l.WaitForData(context.Background(), 0, 2*time.Second) {
		t.Fatal("wait timed out")
	}
	if time.Since(start) < 30*time.Millisecond {
		t.Fatal("wait returned before data was appended")
	}
	if l.WaitForData(context.Background(), 1, 50*time.Millisecond) {
		t.Fatal("wait should time out at the end offset")
	}
}

func TestRejectsBadBatch(t *testing.T) {
	l, err := Open(t.TempDir(), DefaultConfig())
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	if _, err := l.Append([]byte("not a batch")); err == nil {
		t.Fatal("expected error for short batch")
	}
	b := makeBatch(t, 0, 2, time.Now().UnixMilli(), 4)
	b[len(b)-1] ^= 0xff
	if _, err := l.Append(b); err == nil {
		t.Fatal("expected CRC error")
	}
	if l.NextOffset() != 0 {
		t.Fatalf("bad append advanced offset to %d", l.NextOffset())
	}
}

func TestAppendAfterCloseFails(t *testing.T) {
	l, err := Open(t.TempDir(), DefaultConfig())
	if err != nil {
		t.Fatal(err)
	}
	if err := l.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := l.Append(makeBatch(t, 0, 1, time.Now().UnixMilli(), 8)); err == nil {
		t.Fatal("append after close unexpectedly succeeded")
	}
}

// TestAppendRollsBeforeAddressingOverflow pushes the active segment to the
// edge of the 32-bit sparse-index range without allocating 2 GiB. The append
// must roll to a fresh segment instead of truncating the relative offset or
// segment position to int32.
func TestAppendRollsBeforeAddressingOverflow(t *testing.T) {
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

	l.mu.Lock()
	// Simulate a segment that is one batch away from the int32 position
	// limit. Appending the next batch must roll first.
	l.active.size = math.MaxInt32 - 8
	l.mu.Unlock()

	res, err := l.Append(makeBatch(t, 0, 2, ts+1, 8))
	if err != nil {
		t.Fatalf("append near addressing limit: %v", err)
	}
	if res.BaseOffset != 2 {
		t.Fatalf("base offset = %d, want 2", res.BaseOffset)
	}
	if l.SegmentCount() != 2 {
		t.Fatalf("segments = %d, want 2 (expected a roll)", l.SegmentCount())
	}
	l.mu.RLock()
	activeBase := l.active.base
	activeSize := l.active.size
	l.mu.RUnlock()
	if activeBase != 2 {
		t.Fatalf("active base = %d, want 2", activeBase)
	}
	if activeSize != int64(len(makeBatch(t, 0, 2, ts+1, 8))) {
		t.Fatalf("active size = %d, want one batch", activeSize)
	}
}

func TestEmptySegmentAndIndexFiles(t *testing.T) {
	dir := t.TempDir()
	l, err := Open(dir, DefaultConfig())
	if err != nil {
		t.Fatal(err)
	}
	_ = l.Close()
	if _, err := os.Stat(filepath.Join(dir, "00000000000000000000.index")); err != nil {
		t.Fatal(err)
	}
	l2, err := Open(dir, DefaultConfig())
	if err != nil {
		t.Fatal(err)
	}
	defer l2.Close()
	if l2.NextOffset() != 0 || l2.SegmentCount() != 1 {
		t.Fatalf("empty reopen: next=%d segments=%d", l2.NextOffset(), l2.SegmentCount())
	}
}
