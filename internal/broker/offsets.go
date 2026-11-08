package broker

import (
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"
	"sync"
)

// OffsetStore persists committed consumer offsets in an append-only journal.
// Each record is length-prefixed, CRC32C checked and contains a small JSON
// payload. A crash can leave a partial tail; replay truncates it. The journal
// is compacted by rewriting a snapshot once it grows past compactThreshold.
type OffsetStore struct {
	mu        sync.Mutex
	path      string
	file      *os.File
	size      int64
	fsync     bool
	data      map[string]map[string]map[int32]offsetEntry
	compacted int
}

type offsetEntry struct {
	Offset   int64  `json:"o"`
	Metadata string `json:"m,omitempty"`
}

type offsetRecord struct {
	Group     string `json:"g"`
	Topic     string `json:"t"`
	Partition int32  `json:"p"`
	Offset    int64  `json:"o"`
	Metadata  string `json:"m,omitempty"`
}

const (
	offsetHeaderLen  = 8
	compactThreshold = 8 << 20
)

var crcTable = crc32.MakeTable(crc32.Castagnoli)

// OpenOffsetStore opens and replays an offset journal.
func OpenOffsetStore(path string, fsync bool) (*OffsetStore, error) {
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return nil, err
	}
	f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE, 0o644)
	if err != nil {
		return nil, err
	}
	s := &OffsetStore{
		path:  path,
		file:  f,
		fsync: fsync,
		data:  make(map[string]map[string]map[int32]offsetEntry),
	}
	if err := s.replay(); err != nil {
		f.Close()
		return nil, err
	}
	return s, nil
}

func (s *OffsetStore) replay() error {
	st, err := s.file.Stat()
	if err != nil {
		return err
	}
	total := st.Size()
	if total == 0 {
		return nil
	}
	buf := make([]byte, total)
	if _, err := io.ReadFull(s.file, buf); err != nil {
		return err
	}
	var off int64
	for off+offsetHeaderLen <= total {
		n := int64(binary.BigEndian.Uint32(buf[off : off+4]))
		crc := binary.BigEndian.Uint32(buf[off+4 : off+8])
		if n <= 0 || off+offsetHeaderLen+n > total {
			break
		}
		payload := buf[off+offsetHeaderLen : off+offsetHeaderLen+n]
		if crc32.Checksum(payload, crcTable) != crc {
			break
		}
		var rec offsetRecord
		if err := json.Unmarshal(payload, &rec); err != nil {
			break
		}
		s.apply(rec)
		off += offsetHeaderLen + n
	}
	if off < total {
		if err := s.file.Truncate(off); err != nil {
			return err
		}
	}
	s.size = off
	_, err = s.file.Seek(off, io.SeekStart)
	return err
}

func (s *OffsetStore) apply(rec offsetRecord) {
	topics := s.data[rec.Group]
	if topics == nil {
		topics = make(map[string]map[int32]offsetEntry)
		s.data[rec.Group] = topics
	}
	parts := topics[rec.Topic]
	if parts == nil {
		parts = make(map[int32]offsetEntry)
		topics[rec.Topic] = parts
	}
	parts[rec.Partition] = offsetEntry{Offset: rec.Offset, Metadata: rec.Metadata}
}

// Commit stores one partition offset.
func (s *OffsetStore) Commit(group, topic string, partition int32, offset int64, metadata string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	rec := offsetRecord{Group: group, Topic: topic, Partition: partition, Offset: offset, Metadata: metadata}
	payload, err := json.Marshal(rec)
	if err != nil {
		return err
	}
	var hdr [offsetHeaderLen]byte
	binary.BigEndian.PutUint32(hdr[0:4], uint32(len(payload)))
	binary.BigEndian.PutUint32(hdr[4:8], crc32.Checksum(payload, crcTable))
	if _, err := s.file.Write(hdr[:]); err != nil {
		return err
	}
	if _, err := s.file.Write(payload); err != nil {
		return err
	}
	s.size += int64(offsetHeaderLen + len(payload))
	if s.fsync {
		if err := s.file.Sync(); err != nil {
			return err
		}
	}
	s.apply(rec)
	if s.size > compactThreshold {
		return s.compactLocked()
	}
	return nil
}

// Fetch returns a committed offset. A zero offset with ok=false means the
// group has not committed that partition yet.
func (s *OffsetStore) Fetch(group, topic string, partition int32) (int64, string, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	topics, ok := s.data[group]
	if !ok {
		return -1, "", false
	}
	parts, ok := topics[topic]
	if !ok {
		return -1, "", false
	}
	e, ok := parts[partition]
	if !ok {
		return -1, "", false
	}
	return e.Offset, e.Metadata, true
}

// GroupOffsets returns a copy of every committed offset for a group.
func (s *OffsetStore) GroupOffsets(group string) map[string]map[int32]offsetEntry {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make(map[string]map[int32]offsetEntry)
	for t, parts := range s.data[group] {
		m := make(map[int32]offsetEntry, len(parts))
		for p, e := range parts {
			m[p] = e
		}
		out[t] = m
	}
	return out
}

// Compact rewrites the journal as a snapshot.
func (s *OffsetStore) Compact() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.compactLocked()
}

func (s *OffsetStore) compactLocked() error {
	tmp := s.path + ".tmp"
	f, err := os.OpenFile(tmp, os.O_RDWR|os.O_CREATE|os.O_TRUNC, 0o644)
	if err != nil {
		return err
	}
	var size int64
	for group, topics := range s.data {
		for topic, parts := range topics {
			for pid, e := range parts {
				payload, err := json.Marshal(offsetRecord{Group: group, Topic: topic, Partition: pid, Offset: e.Offset, Metadata: e.Metadata})
				if err != nil {
					f.Close()
					return err
				}
				var hdr [offsetHeaderLen]byte
				binary.BigEndian.PutUint32(hdr[0:4], uint32(len(payload)))
				binary.BigEndian.PutUint32(hdr[4:8], crc32.Checksum(payload, crcTable))
				if _, err := f.Write(hdr[:]); err != nil {
					f.Close()
					return err
				}
				if _, err := f.Write(payload); err != nil {
					f.Close()
					return err
				}
				size += int64(offsetHeaderLen + len(payload))
			}
		}
	}
	if err := f.Sync(); err != nil {
		f.Close()
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}
	if err := s.file.Close(); err != nil {
		return err
	}
	if err := os.Rename(tmp, s.path); err != nil {
		return err
	}
	nf, err := os.OpenFile(s.path, os.O_RDWR, 0o644)
	if err != nil {
		return err
	}
	if _, err := nf.Seek(size, io.SeekStart); err != nil {
		nf.Close()
		return err
	}
	s.file = nf
	s.size = size
	s.compacted++
	if d, err := os.Open(filepath.Dir(s.path)); err == nil {
		_ = d.Sync()
		_ = d.Close()
	}
	return nil
}

// Close syncs and closes the journal.
func (s *OffsetStore) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.file == nil {
		return nil
	}
	err := s.file.Sync()
	if e := s.file.Close(); err == nil {
		err = e
	}
	s.file = nil
	return err
}

var _ = errors.New
var _ = fmt.Sprintf
