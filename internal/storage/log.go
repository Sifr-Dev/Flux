package storage

import (
	"context"
	"errors"
	"fmt"
	"math"
	"os"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/Sifr-Dev/Flux/internal/record"
)

// ErrEmptyBatch is returned for a batch with no records.
var ErrEmptyBatch = errors.New("storage: empty record batch")

// Log is one partition: an ordered set of segments plus the active tail.
// All offsets returned are absolute partition offsets.
type Log struct {
	dir string
	cfg Config

	mu       sync.RWMutex
	segs     []*segment
	active   *segment
	nextOff  int64
	logStart int64
	size     int64
	// dirty holds segments with appends not yet fsynced. It is only used by
	// the interval policy; "always" syncs inline and "never" never syncs.
	dirty  map[*segment]struct{}
	closed bool

	waitMu sync.Mutex
	waitCh chan struct{}

	stop     chan struct{}
	stopOnce sync.Once
	wg       sync.WaitGroup

	recoveredBytes int64
}

// Open opens (or creates) a partition log in dir.
func Open(dir string, cfg Config) (*Log, error) {
	if err := cfg.validate(); err != nil {
		return nil, err
	}
	if err := ensureDir(dir); err != nil {
		return nil, err
	}
	l := &Log{dir: dir, cfg: cfg, waitCh: make(chan struct{}), stop: make(chan struct{}), dirty: make(map[*segment]struct{})}

	bases, err := listSegments(dir)
	if err != nil {
		return nil, err
	}
	sort.Slice(bases, func(i, j int) bool { return bases[i] < bases[j] })
	for _, base := range bases {
		s, err := openSegment(dir, base, cfg.IndexIntervalBytes)
		if err != nil {
			l.closeSegmentsLocked()
			return nil, err
		}
		l.segs = append(l.segs, s)
		l.size += s.size
		l.recoveredBytes += s.truncatedBytes
	}
	if err := l.validateSegments(); err != nil {
		l.closeSegmentsLocked()
		return nil, err
	}
	if len(l.segs) == 0 {
		s, err := createSegment(dir, 0)
		if err != nil {
			return nil, err
		}
		l.segs = append(l.segs, s)
		l.active = s
		l.nextOff = 0
		l.logStart = 0
		if err := syncDir(dir); err != nil {
			l.closeSegmentsLocked()
			return nil, err
		}
	} else {
		l.active = l.segs[len(l.segs)-1]
		l.nextOff = l.active.base
		if l.active.lastOff >= l.active.base {
			l.nextOff = l.active.lastOff + 1
		}
		l.logStart = l.segs[0].base
		if l.active.size >= cfg.SegmentBytes {
			if _, err := l.rollLocked(); err != nil {
				l.closeSegmentsLocked()
				return nil, err
			}
		}
	}
	if len(l.segs) > 0 {
		l.logStart = l.segs[0].base
	}

	if cfg.Fsync == FsyncInterval {
		l.wg.Add(1)
		go l.fsyncLoop()
	}
	if cfg.RetentionBytes > 0 || cfg.RetentionTime > 0 {
		l.wg.Add(1)
		go l.retentionLoop()
	}
	return l, nil
}

// validateSegments checks that the opened segments form one contiguous offset
// range. A gap can only come from corruption or from mixing data directories;
// serving a log with holes would silently skip records, so it is rejected.
func (l *Log) validateSegments() error {
	for i := 1; i < len(l.segs); i++ {
		prev, cur := l.segs[i-1], l.segs[i]
		if prev.lastOff < prev.base {
			return fmt.Errorf("storage: empty non-tail segment at base %d", prev.base)
		}
		if cur.base != prev.lastOff+1 {
			return fmt.Errorf("storage: segment %s starts at offset %d, previous segment ends at %d", cur.path, cur.base, prev.lastOff)
		}
	}
	return nil
}

func (l *Log) closeSegmentsLocked() {
	for _, s := range l.segs {
		_ = s.close()
	}
	l.segs = nil
	l.active = nil
}

func listSegments(dir string) ([]int64, error) {
	ents, err := os.ReadDir(dir)
	if err != nil {
		return nil, err
	}
	var bases []int64
	for _, e := range ents {
		name := e.Name()
		if !strings.HasSuffix(name, ".log") || len(name) != 24 {
			continue
		}
		base, err := strconv.ParseInt(strings.TrimSuffix(name, ".log"), 10, 64)
		if err != nil || base < 0 {
			continue
		}
		bases = append(bases, base)
	}
	return bases, nil
}

// Dir returns the partition directory.
func (l *Log) Dir() string { return l.dir }

// NextOffset returns the offset that the next append will receive.
func (l *Log) NextOffset() int64 {
	l.mu.RLock()
	defer l.mu.RUnlock()
	return l.nextOff
}

// LogStartOffset returns the earliest retained offset.
func (l *Log) LogStartOffset() int64 {
	l.mu.RLock()
	defer l.mu.RUnlock()
	return l.logStart
}

// Size returns the total number of bytes in the log.
func (l *Log) Size() int64 {
	l.mu.RLock()
	defer l.mu.RUnlock()
	return l.size
}

// SegmentCount returns the number of segments.
func (l *Log) SegmentCount() int {
	l.mu.RLock()
	defer l.mu.RUnlock()
	return len(l.segs)
}

// RecoveredBytes is the total number of trailing bytes truncated during the
// last Open. Non-zero means a crash left a partial append.
func (l *Log) RecoveredBytes() int64 { return l.recoveredBytes }

// AppendResult describes a successful append.
type AppendResult struct {
	BaseOffset int64
	LastOffset int64
	Bytes      int
}

// Append validates and stores one record batch. The slice is modified in place
// (base offset) and retained by the log, so the caller must not reuse it.
func (l *Log) Append(b []byte) (AppendResult, error) {
	if len(b) > l.cfg.MaxBatchBytes {
		return AppendResult{}, fmt.Errorf("%w: %d > %d", ErrTooLarge, len(b), l.cfg.MaxBatchBytes)
	}
	h, err := record.Validate(b)
	if err != nil {
		return AppendResult{}, err
	}
	if h.RecordCount <= 0 {
		return AppendResult{}, ErrEmptyBatch
	}

	l.mu.Lock()
	defer l.mu.Unlock()
	if l.closed {
		return AppendResult{}, errors.New("storage: log closed")
	}
	if l.active == nil {
		// Open always creates or recovers a segment, so this is an internal
		// invariant violation rather than a recoverable state. Return an error
		// instead of dereferencing nil and taking the process down.
		return AppendResult{}, errors.New("storage: log has no active segment")
	}
	// Segment positions and sparse-index offsets are 32-bit. Reject a batch
	// that cannot be addressed inside one segment instead of wrapping.
	if int64(len(b)) > int64(math.MaxInt32)-record.HeaderLen {
		return AppendResult{}, fmt.Errorf("%w: %d bytes exceeds 32-bit segment addressing", ErrTooLarge, len(b))
	}
	// Roll before appending when the active segment would exceed the target
	// size or run out of addressable relative offsets.
	if l.active.size > 0 {
		overflows := l.active.size+int64(len(b)) > int64(math.MaxInt32) ||
			l.nextOff-l.active.base > int64(math.MaxInt32)
		if overflows || l.active.size+int64(len(b)) > l.cfg.SegmentBytes {
			if _, err := l.rollLocked(); err != nil {
				return AppendResult{}, err
			}
		}
	}
	base := l.nextOff
	record.PatchBaseOffset(b, base)
	h.BaseOffset = base

	pos := l.active.size
	relOffset := base - l.active.base
	// The sparse index stores both fields as int32. The roll above normally
	// guarantees both fit; check explicitly anyway so an unusual segment state
	// can never wrap the cast and corrupt the index.
	if pos < 0 || pos > math.MaxInt32 || relOffset < 0 || relOffset > math.MaxInt32 {
		return AppendResult{}, fmt.Errorf("%w: segment position %d / offset %d exceeds 32-bit index addressing", ErrTooLarge, pos, relOffset)
	}
	needIndex := len(l.active.index) == 0 ||
		pos-int64(l.active.index[len(l.active.index)-1].pos) >= l.cfg.IndexIntervalBytes
	if needIndex {
		if err := l.active.addIndexEntry(int32(relOffset), int32(pos)); err != nil {
			return AppendResult{}, err
		}
	}
	if err := l.active.append(b, h); err != nil {
		if needIndex {
			// Do not leave an index entry pointing at bytes that were never
			// written.
			l.active.removeLastIndexEntry()
		}
		return AppendResult{}, err
	}
	l.nextOff = base + int64(h.LastOffsetDelta) + 1
	l.size += int64(len(b))

	if l.cfg.Fsync == FsyncAlways {
		if err := l.active.sync(); err != nil {
			return AppendResult{}, err
		}
	} else if l.cfg.Fsync == FsyncInterval {
		l.dirty[l.active] = struct{}{}
	}
	l.notify()
	return AppendResult{BaseOffset: base, LastOffset: l.nextOff - 1, Bytes: len(b)}, nil
}

func (l *Log) rollLocked() (*segment, error) {
	base := l.nextOff
	if l.active != nil && l.active.size == 0 && l.active.base == base {
		return l.active, nil
	}
	// Seal the previous active segment durably before it stops being the
	// target of the periodic fsync loop.
	if l.active != nil {
		if _, dirty := l.dirty[l.active]; dirty {
			if err := l.active.sync(); err != nil {
				return nil, err
			}
			delete(l.dirty, l.active)
		}
	}
	s, err := createSegment(l.dir, base)
	if err != nil {
		return nil, err
	}
	l.segs = append(l.segs, s)
	l.active = s
	if err := syncDir(l.dir); err != nil {
		return nil, err
	}
	return s, nil
}

// FetchResult is one partition's fetch response payload.
type FetchResult struct {
	Records       []byte
	HighWatermark int64
	LogStart      int64
}

// Fetch reads whole batches starting at offset, up to maxBytes. At least one
// batch is returned when the offset exists, even if it exceeds maxBytes; this
// matches Kafka's behaviour so consumers can always make progress.
func (l *Log) Fetch(offset int64, maxBytes int) (FetchResult, error) {
	l.mu.RLock()
	defer l.mu.RUnlock()
	res := FetchResult{Records: []byte{}, HighWatermark: l.nextOff, LogStart: l.logStart}
	if offset < l.logStart || offset > l.nextOff {
		return res, &ErrOffsetOutOfRange{Requested: offset, LogStart: l.logStart, Next: l.nextOff}
	}
	if offset == l.nextOff || len(l.segs) == 0 {
		return res, nil
	}
	if maxBytes <= 0 {
		maxBytes = 1 << 20
	}
	si := sort.Search(len(l.segs), func(i int) bool { return l.segs[i].base > offset }) - 1
	if si < 0 {
		si = 0
	}
	var out []byte
	for ; si < len(l.segs); si++ {
		s := l.segs[si]
		start := 0
		if len(out) == 0 {
			start = s.findBatch(offset)
			if start < 0 {
				continue
			}
		}
		for i := start; i < len(s.batches); i++ {
			m := &s.batches[i]
			b, err := s.read(m)
			if err != nil {
				return res, err
			}
			if l.cfg.VerifyOnRead {
				if _, err := record.Validate(b); err != nil {
					return res, err
				}
			}
			out = append(out, b...)
			if len(out) >= maxBytes {
				res.Records = out
				return res, nil
			}
		}
	}
	res.Records = out
	return res, nil
}

// TimestampEarliest and TimestampLatest are the Kafka sentinel timestamps.
const (
	TimestampLatest   int64 = -1
	TimestampEarliest int64 = -2
)

// OffsetForTimestamp resolves an offset by record timestamp. It returns -1
// when no record is at or after ts.
func (l *Log) OffsetForTimestamp(ts int64) (int64, error) {
	l.mu.RLock()
	defer l.mu.RUnlock()
	switch ts {
	case TimestampLatest:
		return l.nextOff, nil
	case TimestampEarliest:
		return l.logStart, nil
	}
	for _, s := range l.segs {
		if s.maxTS < ts || len(s.batches) == 0 {
			continue
		}
		for i := range s.batches {
			m := &s.batches[i]
			if m.maxTimestamp < ts {
				continue
			}
			b, err := s.read(m)
			if err != nil {
				return -1, err
			}
			recs, err := record.DecodeRecords(b)
			if err != nil {
				return -1, err
			}
			for _, r := range recs {
				if r.Timestamp >= ts {
					return r.Offset, nil
				}
			}
		}
	}
	return -1, nil
}

// WaitForData blocks until data at or after offset exists, the timeout
// expires, or ctx is cancelled. It returns true when new data is available.
func (l *Log) WaitForData(ctx context.Context, offset int64, maxWait time.Duration) bool {
	l.waitMu.Lock()
	ch := l.waitCh
	l.waitMu.Unlock()

	timer := time.NewTimer(maxWait)
	defer timer.Stop()
	for {
		l.mu.RLock()
		avail := l.nextOff > offset
		closed := l.closed
		l.mu.RUnlock()
		if avail || closed {
			return avail
		}
		select {
		case <-ch:
			l.waitMu.Lock()
			ch = l.waitCh
			l.waitMu.Unlock()
		case <-timer.C:
			return false
		case <-ctx.Done():
			return false
		case <-l.stop:
			return false
		}
	}
}

func (l *Log) notify() {
	l.waitMu.Lock()
	close(l.waitCh)
	l.waitCh = make(chan struct{})
	l.waitMu.Unlock()
}

// EnforceRetention deletes the oldest sealed segments until both retention
// limits are satisfied. It never deletes the active segment.
func (l *Log) EnforceRetention() (removed int, bytes int64, err error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	now := time.Now().UnixMilli()
	for len(l.segs) > 1 {
		oldest := l.segs[0]
		expired := l.cfg.RetentionTime > 0 && oldest.maxTS > 0 &&
			now-oldest.maxTS > l.cfg.RetentionTime.Milliseconds()
		oversize := l.cfg.RetentionBytes > 0 && l.size > l.cfg.RetentionBytes
		if !expired && !oversize {
			break
		}
		if err := oldest.close(); err != nil {
			return removed, bytes, err
		}
		delete(l.dirty, oldest)
		if err := oldest.remove(); err != nil {
			return removed, bytes, err
		}
		l.segs = l.segs[1:]
		l.size -= oldest.size
		l.logStart = l.segs[0].base
		removed++
		bytes += oldest.size
	}
	if removed > 0 {
		if err := syncDir(l.dir); err != nil {
			return removed, bytes, err
		}
	}
	return removed, bytes, nil
}

func (l *Log) fsyncLoop() {
	defer l.wg.Done()
	t := time.NewTicker(l.cfg.FsyncInterval)
	defer t.Stop()
	for {
		select {
		case <-t.C:
			l.mu.Lock()
			for s := range l.dirty {
				if err := s.sync(); err != nil {
					// Keep the segment dirty and try again next tick.
					continue
				}
				delete(l.dirty, s)
			}
			l.mu.Unlock()
		case <-l.stop:
			return
		}
	}
}

func (l *Log) retentionLoop() {
	defer l.wg.Done()
	t := time.NewTicker(l.cfg.RetentionCheckInterval)
	defer t.Stop()
	for {
		select {
		case <-t.C:
			_, _, _ = l.EnforceRetention()
		case <-l.stop:
			return
		}
	}
}

// Sync forces every appended segment and index to stable storage.
func (l *Log) Sync() error {
	l.mu.Lock()
	defer l.mu.Unlock()
	for s := range l.dirty {
		if err := s.sync(); err != nil {
			return err
		}
		delete(l.dirty, s)
	}
	if l.active == nil {
		return nil
	}
	return l.active.sync()
}

// Close stops background work, syncs and closes all segment files.
func (l *Log) Close() error {
	var firstErr error
	l.stopOnce.Do(func() {
		close(l.stop)
		l.wg.Wait()
		l.mu.Lock()
		l.closed = true
		for _, s := range l.segs {
			if err := s.close(); err != nil && firstErr == nil {
				firstErr = err
			}
		}
		l.dirty = make(map[*segment]struct{})
		l.mu.Unlock()
		l.notify()
	})
	return firstErr
}

// SegmentBases returns the base offsets of all segments, oldest first.
func (l *Log) SegmentBases() []int64 {
	l.mu.RLock()
	defer l.mu.RUnlock()
	out := make([]int64, len(l.segs))
	for i, s := range l.segs {
		out[i] = s.base
	}
	return out
}

// BatchCount returns the total stored batch count.
func (l *Log) BatchCount() int {
	l.mu.RLock()
	defer l.mu.RUnlock()
	n := 0
	for _, s := range l.segs {
		n += len(s.batches)
	}
	return n
}

// IndexEntryCount returns the number of persisted sparse index entries.
func (l *Log) IndexEntryCount() int {
	l.mu.RLock()
	defer l.mu.RUnlock()
	n := 0
	for _, s := range l.segs {
		n += len(s.index)
	}
	return n
}
