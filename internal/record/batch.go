// Package record implements the Kafka v2 record batch format used by Flux.
//
// Flux stores the exact record-batch bytes it receives on Produce, after
// validating the CRC and assigning a base offset. Fetch returns those same
// bytes, so consumers see the standard Kafka v2 format.
package record

import (
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"math"
)

// Batch layout constants for magic v2.
const (
	// HeaderLen is the fixed portion of a v2 record batch: everything before
	// the record array. The record count is the first 4 bytes after it.
	HeaderLen = 61

	// CRCOffset is the byte at which the CRC-protected region begins.
	CRCOffset = 21

	magicV2 = 2
)

var (
	ErrShortBatch     = errors.New("record: batch shorter than header")
	ErrBadMagic       = errors.New("record: unsupported magic byte")
	ErrBadCRC         = errors.New("record: CRC mismatch")
	ErrBadLength      = errors.New("record: invalid batch length")
	ErrCompressed     = errors.New("record: compressed batches are not supported")
	ErrBadRecord      = errors.New("record: malformed record")
	ErrBadOffsetDelta = errors.New("record: last offset delta does not match the record count")
)

// CRC32C is the Castagnoli polynomial used by Kafka record batches.
var crcTable = crc32.MakeTable(crc32.Castagnoli)

// Header is the parsed fixed portion of a v2 batch.
type Header struct {
	BaseOffset           int64
	BatchLength          int32
	PartitionLeaderEpoch int32
	Magic                int8
	CRC                  uint32
	Attributes           int16
	LastOffsetDelta      int32
	FirstTimestamp       int64
	MaxTimestamp         int64
	ProducerID           int64
	ProducerEpoch        int16
	BaseSequence         int32
	RecordCount          int32
}

// Compression reports the compression codec encoded in the attributes.
// 0 is none; 1 gzip, 2 snappy, 3 lz4, 4 zstd.
func (h Header) Compression() int16 { return h.Attributes & 0x7 }

// Transactional reports whether the batch is part of a transaction.
func (h Header) Transactional() bool { return h.Attributes&0x10 != 0 }

// ControlBatch reports whether this is a control batch.
func (h Header) ControlBatch() bool { return h.Attributes&0x20 != 0 }

// ParseHeader parses and validates the fixed batch header. It does not verify
// the CRC; use Validate for that.
func ParseHeader(b []byte) (Header, error) {
	if len(b) < HeaderLen {
		return Header{}, ErrShortBatch
	}
	h := Header{
		BaseOffset:           int64(binary.BigEndian.Uint64(b[0:8])),
		BatchLength:          int32(binary.BigEndian.Uint32(b[8:12])),
		PartitionLeaderEpoch: int32(binary.BigEndian.Uint32(b[12:16])),
		Magic:                int8(b[16]),
		CRC:                  binary.BigEndian.Uint32(b[17:21]),
		Attributes:           int16(binary.BigEndian.Uint16(b[21:23])),
		LastOffsetDelta:      int32(binary.BigEndian.Uint32(b[23:27])),
		FirstTimestamp:       int64(binary.BigEndian.Uint64(b[27:35])),
		MaxTimestamp:         int64(binary.BigEndian.Uint64(b[35:43])),
		ProducerID:           int64(binary.BigEndian.Uint64(b[43:51])),
		ProducerEpoch:        int16(binary.BigEndian.Uint16(b[51:53])),
		BaseSequence:         int32(binary.BigEndian.Uint32(b[53:57])),
		RecordCount:          int32(binary.BigEndian.Uint32(b[57:61])),
	}
	if h.Magic != magicV2 {
		return h, fmt.Errorf("%w: %d", ErrBadMagic, h.Magic)
	}
	if h.BatchLength < HeaderLen-12 {
		return h, ErrBadLength
	}
	return h, nil
}

// Validate checks the header, full length and CRC32C checksum.
func Validate(b []byte) (Header, error) {
	h, err := ParseHeader(b)
	if err != nil {
		return h, err
	}
	if int64(len(b)) != int64(h.BatchLength)+12 {
		return h, fmt.Errorf("%w: header says %d, buffer has %d", ErrBadLength, int64(h.BatchLength)+12, len(b))
	}
	if h.Compression() != 0 {
		return h, fmt.Errorf("%w: codec %d", ErrCompressed, h.Compression())
	}
	if crc32.Checksum(b[CRCOffset:], crcTable) != h.CRC {
		return h, ErrBadCRC
	}
	if h.RecordCount < 0 || h.RecordCount > 1_000_000 {
		return h, ErrBadRecord
	}
	if h.RecordCount > 0 && h.LastOffsetDelta != h.RecordCount-1 {
		// Kafka assigns one consecutive offset per record. Accepting a larger
		// delta would leave holes in the partition offset space; a smaller one
		// would make records unreachable.
		return h, fmt.Errorf("%w: %d records, last delta %d", ErrBadOffsetDelta, h.RecordCount, h.LastOffsetDelta)
	}
	return h, nil
}

// BatchSize returns the total byte size encoded in a header.
func BatchSize(b []byte) (int, error) {
	if len(b) < 12 {
		return 0, ErrShortBatch
	}
	n := int64(binary.BigEndian.Uint32(b[8:12])) + 12
	if n < HeaderLen || n > math.MaxInt32*2 {
		return 0, ErrBadLength
	}
	return int(n), nil
}

// PatchBaseOffset overwrites the base offset in place. The base offset is
// outside the CRC-protected region, which is exactly how Kafka assigns offsets
// to client-built batches.
func PatchBaseOffset(b []byte, off int64) {
	binary.BigEndian.PutUint64(b[0:8], uint64(off))
}

// Record is a decoded record. Offset and Timestamp are absolute.
type Record struct {
	Offset     int64
	Timestamp  int64
	Attributes int8
	Key        []byte
	Value      []byte
	Headers    []HeaderKV
}

// HeaderKV is a record header.
type HeaderKV struct {
	Key   []byte
	Value []byte
}

// DecodeRecords parses the record array of a validated batch.
func DecodeRecords(b []byte) ([]Record, error) {
	h, err := ParseHeader(b)
	if err != nil {
		return nil, err
	}
	if int64(len(b)) < int64(h.BatchLength)+12 {
		return nil, ErrBadLength
	}
	if h.Compression() != 0 {
		return nil, fmt.Errorf("%w: codec %d", ErrCompressed, h.Compression())
	}
	body := b[HeaderLen : int64(h.BatchLength)+12]
	recs := make([]Record, 0, h.RecordCount)
	if len(body) < 4 {
		return nil, ErrBadRecord
	}
	count := int32(binary.BigEndian.Uint32(body[0:4]))
	if count != h.RecordCount {
		return nil, fmt.Errorf("%w: header count %d, body count %d", ErrBadRecord, h.RecordCount, count)
	}
	body = body[4:]
	for i := int32(0); i < count; i++ {
		recLen, n := binary.Varint(body)
		if n <= 0 || recLen < 0 || int64(len(body)-n) < recLen {
			return nil, ErrBadRecord
		}
		rec := body[n : n+int(recLen)]
		r, err := decodeRecord(rec)
		if err != nil {
			return nil, err
		}
		r.Offset = h.BaseOffset + r.Offset
		r.Timestamp = h.FirstTimestamp + r.Timestamp
		if h.FirstTimestamp == -1 {
			r.Timestamp = -1
		}
		recs = append(recs, r)
		body = body[n+int(recLen):]
	}
	if len(body) != 0 {
		return nil, fmt.Errorf("%w: %d trailing bytes", ErrBadRecord, len(body))
	}
	return recs, nil
}

func decodeRecord(b []byte) (Record, error) {
	var r Record
	if len(b) < 1 {
		return r, ErrBadRecord
	}
	// attributes, currently unused
	r.Attributes = int8(b[0])
	b = b[1:]
	td, n := binary.Varint(b)
	if n <= 0 {
		return r, ErrBadRecord
	}
	b = b[n:]
	od, n := binary.Varint(b)
	if n <= 0 {
		return r, ErrBadRecord
	}
	b = b[n:]
	r.Timestamp, r.Offset = td, od

	kl, n := binary.Varint(b)
	if n <= 0 || kl < -1 {
		return r, ErrBadRecord
	}
	b = b[n:]
	if kl >= 0 {
		if int64(len(b)) < kl {
			return r, ErrBadRecord
		}
		r.Key = append([]byte(nil), b[:kl]...)
		b = b[kl:]
	}
	vl, n := binary.Varint(b)
	if n <= 0 || vl < -1 {
		return r, ErrBadRecord
	}
	b = b[n:]
	if vl >= 0 {
		if int64(len(b)) < vl {
			return r, ErrBadRecord
		}
		r.Value = append([]byte(nil), b[:vl]...)
		b = b[vl:]
	}
	hc, n := binary.Varint(b)
	if n <= 0 || hc < 0 {
		return r, ErrBadRecord
	}
	b = b[n:]
	for i := int64(0); i < hc; i++ {
		hkl, n := binary.Varint(b)
		if n <= 0 || hkl < 0 || int64(len(b)-n) < hkl {
			return r, ErrBadRecord
		}
		b = b[n:]
		hk := append([]byte(nil), b[:hkl]...)
		b = b[hkl:]
		hvl, n := binary.Varint(b)
		if n <= 0 || hvl < -1 || (hvl >= 0 && int64(len(b)-n) < hvl) {
			return r, ErrBadRecord
		}
		b = b[n:]
		var hv []byte
		if hvl >= 0 {
			hv = append([]byte(nil), b[:hvl]...)
			b = b[hvl:]
		}
		r.Headers = append(r.Headers, HeaderKV{Key: hk, Value: hv})
	}
	if len(b) != 0 {
		return r, ErrBadRecord
	}
	return r, nil
}

// BuildOptions controls the record batch builder used by the client.
type BuildOptions struct {
	BaseOffset      int64
	Timestamp       int64 // milliseconds; 0 means now per record
	ProducerID      int64
	ProducerEpoch   int16
	BaseSequence    int32
	PartitionLeader int32
}

// Build encodes records into a single uncompressed v2 batch.
func Build(recs []Record, opts BuildOptions) ([]byte, error) {
	if len(recs) == 0 {
		return nil, errors.New("record: empty batch")
	}
	if len(recs) > math.MaxInt32 {
		return nil, errors.New("record: too many records")
	}
	first := opts.Timestamp
	if first == 0 {
		first = recs[0].Timestamp
	}
	if first == 0 {
		return nil, errors.New("record: timestamp required")
	}
	maxTS := first

	var body []byte
	for i, r := range recs {
		ts := r.Timestamp
		if ts == 0 {
			ts = first
		}
		if ts > maxTS {
			maxTS = ts
		}
		rec := encodeRecord(ts-first, int64(i), r)
		var lb [binary.MaxVarintLen64]byte
		n := binary.PutVarint(lb[:], int64(len(rec)))
		body = append(body, lb[:n]...)
		body = append(body, rec...)
	}

	total := HeaderLen + 4 + len(body)
	out := make([]byte, total)
	binary.BigEndian.PutUint64(out[0:8], uint64(opts.BaseOffset))
	binary.BigEndian.PutUint32(out[8:12], uint32(total-12))
	binary.BigEndian.PutUint32(out[12:16], uint32(opts.PartitionLeader))
	out[16] = magicV2
	// CRC filled below.
	binary.BigEndian.PutUint16(out[21:23], 0) // attributes: no compression, create time
	binary.BigEndian.PutUint32(out[23:27], uint32(len(recs)-1))
	binary.BigEndian.PutUint64(out[27:35], uint64(first))
	binary.BigEndian.PutUint64(out[35:43], uint64(maxTS))
	binary.BigEndian.PutUint64(out[43:51], uint64(opts.ProducerID))
	binary.BigEndian.PutUint16(out[51:53], uint16(opts.ProducerEpoch))
	binary.BigEndian.PutUint32(out[53:57], uint32(opts.BaseSequence))
	binary.BigEndian.PutUint32(out[57:61], uint32(len(recs)))
	binary.BigEndian.PutUint32(out[61:65], uint32(len(recs)))
	copy(out[65:], body)
	crc := crc32.Checksum(out[CRCOffset:], crcTable)
	binary.BigEndian.PutUint32(out[17:21], crc)
	return out, nil
}

func encodeRecord(tsDelta, offDelta int64, r Record) []byte {
	b := make([]byte, 0, 16+len(r.Key)+len(r.Value))
	b = append(b, 0) // attributes
	var tmp [binary.MaxVarintLen64]byte
	n := binary.PutVarint(tmp[:], tsDelta)
	b = append(b, tmp[:n]...)
	n = binary.PutVarint(tmp[:], offDelta)
	b = append(b, tmp[:n]...)
	if r.Key == nil {
		n = binary.PutVarint(tmp[:], -1)
		b = append(b, tmp[:n]...)
	} else {
		n = binary.PutVarint(tmp[:], int64(len(r.Key)))
		b = append(b, tmp[:n]...)
		b = append(b, r.Key...)
	}
	if r.Value == nil {
		n = binary.PutVarint(tmp[:], -1)
		b = append(b, tmp[:n]...)
	} else {
		n = binary.PutVarint(tmp[:], int64(len(r.Value)))
		b = append(b, tmp[:n]...)
		b = append(b, r.Value...)
	}
	n = binary.PutVarint(tmp[:], int64(len(r.Headers)))
	b = append(b, tmp[:n]...)
	for _, h := range r.Headers {
		n = binary.PutVarint(tmp[:], int64(len(h.Key)))
		b = append(b, tmp[:n]...)
		b = append(b, h.Key...)
		if h.Value == nil {
			n = binary.PutVarint(tmp[:], -1)
		} else {
			n = binary.PutVarint(tmp[:], int64(len(h.Value)))
		}
		b = append(b, tmp[:n]...)
		b = append(b, h.Value...)
	}
	return b
}

// ApproxRecordSize is a cheap estimate used by the client batcher.
func ApproxRecordSize(key, value []byte) int {
	return 16 + len(key) + len(value)
}

// DecodeBatchSet decodes a concatenation of record batches, which is what a
// Fetch response carries. Batches must exactly tile the buffer.
func DecodeBatchSet(b []byte) ([]Record, error) {
	var out []Record
	for len(b) > 0 {
		if len(b) < HeaderLen {
			return nil, ErrShortBatch
		}
		size, err := BatchSize(b)
		if err != nil {
			return nil, err
		}
		if size > len(b) {
			return nil, ErrBadLength
		}
		recs, err := DecodeRecords(b[:size])
		if err != nil {
			return nil, err
		}
		out = append(out, recs...)
		b = b[size:]
	}
	return out, nil
}
