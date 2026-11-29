package protocol

import (
	"encoding/binary"
	"errors"
	"fmt"
	"math"
)

// ErrShortRead indicates a truncated message. The decoder latches the first
// error, so callers can decode a whole struct and check Err once.
var ErrShortRead = errors.New("protocol: truncated message")

// Encoder writes the Kafka primitive types. All values are big-endian.
type Encoder struct {
	buf []byte
}

// NewEncoder returns an encoder backed by a growable buffer.
func NewEncoder() *Encoder { return &Encoder{buf: make([]byte, 0, 256)} }

// Data returns the encoded bytes. The slice is owned by the encoder.
func (e *Encoder) Data() []byte { return e.buf }

// Int8 appends an int8.
func (e *Encoder) Int8(v int8) *Encoder {
	e.buf = append(e.buf, byte(v))
	return e
}

// Bool appends a boolean.
func (e *Encoder) Bool(v bool) *Encoder {
	if v {
		e.buf = append(e.buf, 1)
	} else {
		e.buf = append(e.buf, 0)
	}
	return e
}

// Int16 appends an int16.
func (e *Encoder) Int16(v int16) *Encoder {
	e.buf = binary.BigEndian.AppendUint16(e.buf, uint16(v))
	return e
}

// Int32 appends an int32.
func (e *Encoder) Int32(v int32) *Encoder {
	e.buf = binary.BigEndian.AppendUint32(e.buf, uint32(v))
	return e
}

// Uint32 appends a uint32.
func (e *Encoder) Uint32(v uint32) *Encoder {
	e.buf = binary.BigEndian.AppendUint32(e.buf, v)
	return e
}

// Int64 appends an int64.
func (e *Encoder) Int64(v int64) *Encoder {
	e.buf = binary.BigEndian.AppendUint64(e.buf, uint64(v))
	return e
}

// String appends a non-null string (int16 length prefix).
func (e *Encoder) String(s string) *Encoder {
	e.Int16(int16(len(s)))
	e.buf = append(e.buf, s...)
	return e
}

// NullableString appends a nullable string. A nil pointer encodes -1.
func (e *Encoder) NullableString(s *string) *Encoder {
	if s == nil {
		e.Int16(-1)
		return e
	}
	return e.String(*s)
}

// Bytes appends nullable bytes (int32 length prefix, -1 for nil).
func (e *Encoder) Bytes(b []byte) *Encoder {
	if b == nil {
		e.Int32(-1)
		return e
	}
	e.Int32(int32(len(b)))
	e.buf = append(e.buf, b...)
	return e
}

// ArrayLen writes an array length prefix.
func (e *Encoder) ArrayLen(n int) *Encoder { return e.Int32(int32(n)) }

// Raw appends uninterpreted bytes.
func (e *Encoder) Raw(b []byte) *Encoder {
	e.buf = append(e.buf, b...)
	return e
}

// CompactString appends a compact (uvarint length + 1) string.
func (e *Encoder) CompactString(s string) *Encoder {
	e.uvarint(uint64(len(s)) + 1)
	e.buf = append(e.buf, s...)
	return e
}

// CompactNullableString appends a compact nullable string.
func (e *Encoder) CompactNullableString(s *string) *Encoder {
	if s == nil {
		e.uvarint(0)
		return e
	}
	return e.CompactString(*s)
}

// CompactArrayLen writes a compact array length (uvarint n+1).
func (e *Encoder) CompactArrayLen(n int) *Encoder {
	e.uvarint(uint64(n) + 1)
	return e
}

// CompactBytes appends compact nullable bytes.
func (e *Encoder) CompactBytes(b []byte) *Encoder {
	if b == nil {
		e.uvarint(0)
		return e
	}
	e.uvarint(uint64(len(b)) + 1)
	e.buf = append(e.buf, b...)
	return e
}

// TaggedFields appends an empty tagged-field section.
func (e *Encoder) TaggedFields() *Encoder {
	e.uvarint(0)
	return e
}

func (e *Encoder) uvarint(v uint64) {
	var tmp [binary.MaxVarintLen64]byte
	n := binary.PutUvarint(tmp[:], v)
	e.buf = append(e.buf, tmp[:n]...)
}

// Decoder reads the Kafka primitive types. The first error is latched and all
// subsequent reads return zero values.
type Decoder struct {
	buf []byte
	off int
	err error
	max int
}

// NewDecoder wraps b.
func NewDecoder(b []byte) *Decoder {
	return &Decoder{buf: b, max: 64 << 20}
}

// Err returns the first decoding error, if any.
func (d *Decoder) Err() error { return d.err }

// Remaining returns the number of unread bytes.
func (d *Decoder) Remaining() int { return len(d.buf) - d.off }

func (d *Decoder) fail(err error) {
	if d.err == nil {
		d.err = err
	}
}

func (d *Decoder) need(n int) bool {
	if d.err != nil {
		return false
	}
	if n < 0 || d.off+n > len(d.buf) {
		d.fail(fmt.Errorf("%w: need %d bytes, have %d", ErrShortRead, n, len(d.buf)-d.off))
		return false
	}
	return true
}

// Int8 reads an int8.
func (d *Decoder) Int8() int8 {
	if !d.need(1) {
		return 0
	}
	v := int8(d.buf[d.off])
	d.off++
	return v
}

// Bool reads a boolean.
func (d *Decoder) Bool() bool { return d.Int8() != 0 }

// Int16 reads an int16.
func (d *Decoder) Int16() int16 {
	if !d.need(2) {
		return 0
	}
	v := int16(binary.BigEndian.Uint16(d.buf[d.off:]))
	d.off += 2
	return v
}

// Int32 reads an int32.
func (d *Decoder) Int32() int32 {
	if !d.need(4) {
		return 0
	}
	v := int32(binary.BigEndian.Uint32(d.buf[d.off:]))
	d.off += 4
	return v
}

// Uint32 reads a uint32.
func (d *Decoder) Uint32() uint32 {
	if !d.need(4) {
		return 0
	}
	v := binary.BigEndian.Uint32(d.buf[d.off:])
	d.off += 4
	return v
}

// Int64 reads an int64.
func (d *Decoder) Int64() int64 {
	if !d.need(8) {
		return 0
	}
	v := int64(binary.BigEndian.Uint64(d.buf[d.off:]))
	d.off += 8
	return v
}

// String reads a non-null string.
func (d *Decoder) String() string {
	n := d.Int16()
	if d.err != nil {
		return ""
	}
	if n < 0 {
		d.fail(fmt.Errorf("protocol: unexpected null string"))
		return ""
	}
	if !d.need(int(n)) {
		return ""
	}
	s := string(d.buf[d.off : d.off+int(n)])
	d.off += int(n)
	return s
}

// NullableString reads a nullable string.
func (d *Decoder) NullableString() *string {
	n := d.Int16()
	if d.err != nil {
		return nil
	}
	if n == -1 {
		return nil
	}
	if n < 0 || !d.need(int(n)) {
		return nil
	}
	s := string(d.buf[d.off : d.off+int(n)])
	d.off += int(n)
	return &s
}

// Bytes reads nullable bytes. The returned slice references the input buffer.
func (d *Decoder) Bytes() []byte {
	n := d.Int32()
	if d.err != nil {
		return nil
	}
	if n == -1 {
		return nil
	}
	if n < 0 || int(n) > d.max {
		d.fail(fmt.Errorf("protocol: invalid bytes length %d", n))
		return nil
	}
	if !d.need(int(n)) {
		return nil
	}
	b := d.buf[d.off : d.off+int(n)]
	d.off += int(n)
	return b
}

// ArrayLen reads an int32 array length. It returns -1 for null arrays and
// rejects lengths that cannot possibly fit in the remaining buffer.
func (d *Decoder) ArrayLen() int {
	n := d.Int32()
	if d.err != nil {
		return 0
	}
	if n == -1 {
		return -1
	}
	if n < 0 || int(n) > d.max || int(n) > d.Remaining() {
		d.fail(fmt.Errorf("protocol: invalid array length %d", n))
		return 0
	}
	return int(n)
}

// CompactString reads a compact string.
func (d *Decoder) CompactString() string {
	n := d.uvarint()
	if d.err != nil {
		return ""
	}
	if n == 0 {
		d.fail(fmt.Errorf("protocol: unexpected null compact string"))
		return ""
	}
	n--
	if n > uint64(d.Remaining()) {
		d.fail(ErrShortRead)
		return ""
	}
	s := string(d.buf[d.off : d.off+int(n)])
	d.off += int(n)
	return s
}

// CompactNullableString reads a compact nullable string.
func (d *Decoder) CompactNullableString() *string {
	n := d.uvarint()
	if d.err != nil {
		return nil
	}
	if n == 0 {
		return nil
	}
	n--
	if n > uint64(d.Remaining()) {
		d.fail(ErrShortRead)
		return nil
	}
	s := string(d.buf[d.off : d.off+int(n)])
	d.off += int(n)
	return &s
}

// CompactArrayLen reads a compact array length.
func (d *Decoder) CompactArrayLen() int {
	n := d.uvarint()
	if d.err != nil {
		return 0
	}
	if n == 0 {
		return -1
	}
	n--
	if n > uint64(d.max) || n > uint64(d.Remaining()) {
		d.fail(fmt.Errorf("protocol: invalid compact array length %d", n))
		return 0
	}
	return int(n)
}

// CompactBytes reads compact nullable bytes.
func (d *Decoder) CompactBytes() []byte {
	n := d.uvarint()
	if d.err != nil {
		return nil
	}
	if n == 0 {
		return nil
	}
	n--
	if n > uint64(d.Remaining()) || n > uint64(d.max) {
		d.fail(ErrShortRead)
		return nil
	}
	b := d.buf[d.off : d.off+int(n)]
	d.off += int(n)
	return b
}

// TaggedFields consumes a tagged field section, skipping unknown tags.
func (d *Decoder) TaggedFields() {
	n := d.uvarint()
	if d.err != nil {
		return
	}
	for i := uint64(0); i < n; i++ {
		_ = d.uvarint() // tag id
		size := d.uvarint()
		if d.err != nil {
			return
		}
		if size > uint64(d.Remaining()) {
			d.fail(ErrShortRead)
			return
		}
		d.off += int(size)
	}
}

func (d *Decoder) uvarint() uint64 {
	if d.err != nil {
		return 0
	}
	v, n := binary.Uvarint(d.buf[d.off:])
	if n <= 0 {
		d.fail(fmt.Errorf("protocol: bad uvarint"))
		return 0
	}
	d.off += n
	return v
}

// RemainingBytes returns the unread portion without copying.
func (d *Decoder) RemainingBytes() []byte { return d.buf[d.off:] }

// Skip advances n bytes.
func (d *Decoder) Skip(n int) {
	if d.need(n) {
		d.off += n
	}
}

// MaxMessageSize is the hard cap on a single request frame (100 MiB).
const MaxMessageSize = 100 << 20

var _ = math.MaxInt32
