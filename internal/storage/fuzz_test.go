package storage

import (
	"math/rand"
	"testing"
	"time"

	"github.com/Sifr-Dev/Flux/internal/record"
)

// FuzzAppend checks that no arbitrary byte string can make Append or a
// subsequent Fetch panic. Validation is expected to reject garbage; the log
// must stay consistent either way.
func FuzzAppend(f *testing.F) {
	seed := makeBatch(&testing.T{}, 0, 4, time.Now().UnixMilli(), 16)
	f.Add(seed)
	f.Add([]byte{})
	f.Add(make([]byte, 61))
	f.Fuzz(func(t *testing.T, data []byte) {
		dir := t.TempDir()
		cfg := DefaultConfig()
		cfg.SegmentBytes = 4096
		l, err := Open(dir, cfg)
		if err != nil {
			t.Fatal(err)
		}
		defer l.Close()
		res, err := l.Append(data)
		if err != nil {
			if l.NextOffset() != 0 {
				t.Fatalf("rejected append advanced next offset to %d", l.NextOffset())
			}
			return
		}
		if res.BaseOffset != 0 {
			t.Fatalf("base offset = %d, want 0", res.BaseOffset)
		}
		fr, err := l.Fetch(0, 1<<20)
		if err != nil {
			t.Fatalf("fetch after accepted append: %v", err)
		}
		if _, err := record.DecodeBatchSet(fr.Records); err != nil {
			t.Fatalf("decode accepted batch: %v", err)
		}
	})
}

// TestAppendRandomPayloads is a deterministic companion to FuzzAppend so the
// basic invariant is exercised by a normal `go test` run as well.
func TestAppendRandomPayloads(t *testing.T) {
	rnd := rand.New(rand.NewSource(1))
	l, err := Open(t.TempDir(), DefaultConfig())
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	for i := 0; i < 2000; i++ {
		b := make([]byte, rnd.Intn(200))
		rnd.Read(b)
		if i%10 == 0 && len(b) >= record.HeaderLen {
			// Occasionally present a structurally plausible magic byte so the
			// CRC path is exercised rather than only the length checks.
			b[16] = 2
		}
		_, _ = l.Append(b)
	}
	if l.NextOffset() != 0 {
		t.Fatalf("garbage advanced the log to %d", l.NextOffset())
	}
}
