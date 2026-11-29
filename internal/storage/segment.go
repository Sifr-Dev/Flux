package storage

import (
	"bufio"
	"encoding/binary"
	"fmt"
	"io"
	"os"
	"sort"

	"github.com/Sifr-Dev/Flux/internal/record"
)

// batchMeta is an in-memory description of one stored batch. Keeping these
// makes offset and timestamp lookups O(log n) at the cost of ~40 bytes per
// batch; a batch usually holds tens to thousands of records.
type batchMeta struct {
	baseOffset   int64
	lastOffset   int64
	maxTimestamp int64
	pos          int64
	size         int32
}

// indexEntry is one sparse offset index entry (Kafka's 8-byte layout).
type indexEntry struct {
	relOffset int32
	pos       int32
}

// segment is one log file plus its sparse index.
type segment struct {
	base      int64
	path      string
	indexPath string
	file      *os.File
	indexFile *os.File
	size      int64
	indexSize int64
	index     []indexEntry
	batches   []batchMeta
	maxTS     int64
	lastOff   int64
	// truncatedBytes records how many trailing bytes recovery removed.
	truncatedBytes int64
}

func createSegment(dir string, base int64) (*segment, error) {
	s := &segment{base: base, path: SegmentPath(dir, base), indexPath: IndexPath(dir, base), lastOff: base - 1}
	f, err := openFile(s.path, true)
	if err != nil {
		return nil, err
	}
	s.file = f
	ix, err := openFile(s.indexPath, true)
	if err != nil {
		f.Close()
		return nil, err
	}
	s.indexFile = ix
	return s, nil
}

// openSegment opens and recovers an existing segment.
func openSegment(dir string, base int64, indexInterval int64) (*segment, error) {
	s := &segment{base: base, path: SegmentPath(dir, base), indexPath: IndexPath(dir, base), lastOff: base - 1}
	f, err := openFile(s.path, false)
	if err != nil {
		return nil, err
	}
	s.file = f
	ix, err := openFile(s.indexPath, true)
	if err != nil {
		f.Close()
		return nil, err
	}
	s.indexFile = ix

	size, maxTS, lastOff, batches, truncated, err := recoverSegment(f)
	if err != nil {
		f.Close()
		ix.Close()
		return nil, err
	}
	s.size = size
	s.maxTS = maxTS
	s.lastOff = lastOff
	s.batches = batches
	if truncated > 0 {
		// Recovery drops bytes after the last valid batch. This is expected
		// after a crash during an append; record it on the segment for
		// diagnostics.
		s.truncatedBytes = truncated
	}
	if len(batches) > 0 && batches[0].baseOffset != base {
		f.Close()
		ix.Close()
		return nil, fmt.Errorf("storage: segment %s starts at offset %d, expected %d", s.path, batches[0].baseOffset, base)
	}
	if err := s.rebuildIndex(indexInterval); err != nil {
		f.Close()
		ix.Close()
		return nil, err
	}
	return s, nil
}

func (s *segment) rebuildIndex(indexInterval int64) error {
	s.index = s.index[:0]
	var next int64
	for _, b := range s.batches {
		if b.pos >= next {
			s.index = append(s.index, indexEntry{relOffset: int32(b.baseOffset - s.base), pos: int32(b.pos)})
			next = b.pos + indexInterval
		}
	}
	if err := s.indexFile.Truncate(0); err != nil {
		return err
	}
	if _, err := s.indexFile.Seek(0, io.SeekStart); err != nil {
		return err
	}
	buf := make([]byte, 8*len(s.index))
	for i, e := range s.index {
		binary.BigEndian.PutUint32(buf[i*8:], uint32(e.relOffset))
		binary.BigEndian.PutUint32(buf[i*8+4:], uint32(e.pos))
	}
	if _, err := s.indexFile.Write(buf); err != nil {
		return err
	}
	s.indexSize = int64(len(buf))
	return nil
}

// DefaultIndexInterval matches Config.IndexIntervalBytes default. It is used
// when rebuilding an index on open; normal appends use the live config.
const DefaultIndexInterval = 4096

// recoverSegment scans a segment from the start, validating every batch. It
// returns the valid prefix length and truncates any partial or corrupt tail.
func recoverSegment(f *os.File) (size, maxTS, lastOff int64, batches []batchMeta, truncated int64, err error) {
	st, err := f.Stat()
	if err != nil {
		return 0, 0, 0, nil, 0, err
	}
	total := st.Size()
	sr := io.NewSectionReader(f, 0, total)
	br := bufio.NewReaderSize(sr, 1<<20)
	var pos int64
	var hdr [record.HeaderLen]byte

	truncated = 0
	lastOff = -1
	for {
		remaining := total - pos
		if remaining < int64(record.HeaderLen) {
			break
		}
		if _, err := io.ReadFull(br, hdr[:]); err != nil {
			break
		}
		batchLen := int64(binary.BigEndian.Uint32(hdr[8:12]))
		totalLen := batchLen + 12
		if batchLen < record.HeaderLen-12 || totalLen > remaining {
			break
		}
		if totalLen > int64(64<<20) {
			break
		}
		buf := make([]byte, totalLen)
		copy(buf, hdr[:])
		if _, err := io.ReadFull(br, buf[record.HeaderLen:]); err != nil {
			break
		}
		h, verr := record.Validate(buf)
		if verr != nil {
			break
		}
		if len(batches) > 0 {
			expected := batches[len(batches)-1].lastOffset + 1
			if h.BaseOffset != expected {
				break
			}
		}
		last := h.BaseOffset + int64(h.LastOffsetDelta)
		batches = append(batches, batchMeta{
			baseOffset:   h.BaseOffset,
			lastOffset:   last,
			maxTimestamp: h.MaxTimestamp,
			pos:          pos,
			size:         int32(totalLen),
		})
		if h.MaxTimestamp > maxTS {
			maxTS = h.MaxTimestamp
		}
		lastOff = last
		pos += totalLen
	}
	if pos < total {
		truncated = total - pos
		if err := f.Truncate(pos); err != nil {
			return 0, 0, 0, nil, 0, err
		}
		if err := f.Sync(); err != nil {
			return 0, 0, 0, nil, 0, err
		}
	}
	return pos, maxTS, lastOff, batches, truncated, nil
}

// append writes a pre-validated, base-offset-patched batch. The caller holds
// the log lock.
func (s *segment) append(b []byte, h record.Header) error {
	pos := s.size
	n, err := s.file.WriteAt(b, pos)
	if err != nil {
		_ = s.file.Truncate(pos)
		return err
	}
	if n != len(b) {
		_ = s.file.Truncate(pos)
		return io.ErrShortWrite
	}
	last := h.BaseOffset + int64(h.LastOffsetDelta)
	s.batches = append(s.batches, batchMeta{
		baseOffset:   h.BaseOffset,
		lastOffset:   last,
		maxTimestamp: h.MaxTimestamp,
		pos:          pos,
		size:         int32(len(b)),
	})
	s.size += int64(len(b))
	if h.MaxTimestamp > s.maxTS {
		s.maxTS = h.MaxTimestamp
	}
	s.lastOff = last
	return nil
}

func (s *segment) addIndexEntry(relOffset int32, pos int32) error {
	e := indexEntry{relOffset: relOffset, pos: pos}
	var buf [8]byte
	binary.BigEndian.PutUint32(buf[0:], uint32(e.relOffset))
	binary.BigEndian.PutUint32(buf[4:], uint32(e.pos))
	if _, err := s.indexFile.WriteAt(buf[:], s.indexSize); err != nil {
		return err
	}
	s.index = append(s.index, e)
	s.indexSize += 8
	return nil
}

// removeLastIndexEntry rolls back the most recent addIndexEntry. Callers use
// it when the data append that was supposed to follow the entry failed, so the
// sparse index never points at bytes that do not exist.
func (s *segment) removeLastIndexEntry() {
	if len(s.index) == 0 {
		return
	}
	s.index = s.index[:len(s.index)-1]
	s.indexSize -= 8
	if s.indexSize < 0 {
		s.indexSize = 0
	}
	_ = s.indexFile.Truncate(s.indexSize)
}

// lookupPos returns the file position at or before rel using the sparse index.
func (s *segment) lookupPos(rel int32) int64 {
	i := sort.Search(len(s.index), func(i int) bool { return s.index[i].relOffset > rel }) - 1
	if i < 0 {
		return 0
	}
	return int64(s.index[i].pos)
}

// findBatch returns the index of the first batch containing offset, using the
// sparse index to narrow the search and the in-memory batch table to finish it.
func (s *segment) findBatch(offset int64) int {
	if offset > s.lastOff || len(s.batches) == 0 {
		return -1
	}
	pos := s.lookupPos(int32(offset - s.base))
	i := sort.Search(len(s.batches), func(i int) bool { return s.batches[i].pos >= pos })
	if i == len(s.batches) {
		i = len(s.batches) - 1
	}
	for ; i < len(s.batches); i++ {
		if s.batches[i].lastOffset >= offset {
			return i
		}
	}
	return -1
}

// read returns the raw bytes of one batch.
func (s *segment) read(m *batchMeta) ([]byte, error) {
	buf := make([]byte, m.size)
	n, err := s.file.ReadAt(buf, m.pos)
	if err != nil && err != io.EOF {
		return nil, err
	}
	if n != int(m.size) {
		return nil, io.ErrUnexpectedEOF
	}
	return buf, nil
}

func (s *segment) sync() error {
	if err := s.indexFile.Sync(); err != nil {
		return err
	}
	return s.file.Sync()
}

func (s *segment) close() error {
	var firstErr error
	if err := s.indexFile.Sync(); err != nil {
		firstErr = err
	}
	if err := s.file.Sync(); err != nil && firstErr == nil {
		firstErr = err
	}
	if err := s.indexFile.Close(); err != nil && firstErr == nil {
		firstErr = err
	}
	if err := s.file.Close(); err != nil && firstErr == nil {
		firstErr = err
	}
	return firstErr
}

// remove deletes the segment files.
func (s *segment) remove() error {
	if err := os.Remove(s.path); err != nil {
		return err
	}
	if err := os.Remove(s.indexPath); err != nil && !os.IsNotExist(err) {
		return err
	}
	return nil
}
