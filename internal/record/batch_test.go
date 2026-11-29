package record

import (
	"bytes"
	"encoding/binary"
	"errors"
	"hash/crc32"
	"testing"
)

func build(t *testing.T, n int) []byte {
	t.Helper()
	recs := make([]Record, n)
	for i := range recs {
		recs[i] = Record{
			Timestamp: 1_700_000_000_000 + int64(i),
			Key:       []byte("key"),
			Value:     bytes.Repeat([]byte("v"), 100),
			Headers:   []HeaderKV{{Key: []byte("h"), Value: []byte("1")}},
		}
	}
	b, err := Build(recs, BuildOptions{Timestamp: 1_700_000_000_000, ProducerID: 5, ProducerEpoch: 2, BaseSequence: 9})
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func TestBuildValidateDecode(t *testing.T) {
	b := build(t, 10)
	h, err := Validate(b)
	if err != nil {
		t.Fatal(err)
	}
	if h.RecordCount != 10 || h.LastOffsetDelta != 9 || h.ProducerID != 5 || h.BaseSequence != 9 {
		t.Fatalf("header: %+v", h)
	}
	if h.Compression() != 0 || h.Transactional() || h.ControlBatch() {
		t.Fatalf("attributes: %+v", h)
	}
	recs, err := DecodeRecords(b)
	if err != nil {
		t.Fatal(err)
	}
	if len(recs) != 10 {
		t.Fatalf("decoded %d records", len(recs))
	}
	if recs[0].Key == nil || string(recs[0].Key) != "key" {
		t.Fatalf("key: %q", recs[0].Key)
	}
	if len(recs[0].Headers) != 1 || string(recs[0].Headers[0].Key) != "h" {
		t.Fatalf("headers: %+v", recs[0].Headers)
	}
	for i, r := range recs {
		if r.Offset != int64(i) {
			t.Fatalf("record %d offset %d", i, r.Offset)
		}
	}
}

func TestValidityChecks(t *testing.T) {
	b := build(t, 3)
	if _, err := Validate(b[:30]); err == nil {
		t.Fatal("short batch accepted")
	}
	if _, err := Validate(append(append([]byte{}, b...), 0)); err == nil {
		t.Fatal("trailing byte accepted")
	}
	bad := append([]byte{}, b...)
	bad[17] ^= 0xff
	if _, err := Validate(bad); err == nil {
		t.Fatal("bad CRC accepted")
	}
	badMagic := append([]byte{}, b...)
	badMagic[16] = 1
	if _, err := Validate(badMagic); err == nil {
		t.Fatal("bad magic accepted")
	}
	compressed := append([]byte{}, b...)
	compressed[22] = 1 // gzip, in the low byte of attributes
	if _, err := Validate(compressed); err == nil {
		t.Fatal("compressed batch accepted")
	}
}

func TestPatchBaseOffset(t *testing.T) {
	b := build(t, 2)
	PatchBaseOffset(b, 500)
	h, err := Validate(b)
	if err != nil {
		t.Fatal(err)
	}
	if h.BaseOffset != 500 {
		t.Fatalf("base offset %d", h.BaseOffset)
	}
	recs, err := DecodeRecords(b)
	if err != nil {
		t.Fatal(err)
	}
	if recs[0].Offset != 500 {
		t.Fatalf("record offset %d", recs[0].Offset)
	}
}

func TestDecodeBatchSet(t *testing.T) {
	a := build(t, 2)
	PatchBaseOffset(a, 0)
	b := build(t, 3)
	PatchBaseOffset(b, 2)
	set := append(append([]byte{}, a...), b...)
	recs, err := DecodeBatchSet(set)
	if err != nil {
		t.Fatal(err)
	}
	if len(recs) != 5 || recs[4].Offset != 4 {
		t.Fatalf("batch set: %d records, last offset %d", len(recs), recs[len(recs)-1].Offset)
	}
	if _, err := DecodeBatchSet(set[:len(set)-1]); err == nil {
		t.Fatal("truncated batch set accepted")
	}
}

func TestNullKeyAndValue(t *testing.T) {
	recs := []Record{{Timestamp: 1000, Key: nil, Value: nil}}
	b, err := Build(recs, BuildOptions{Timestamp: 1000})
	if err != nil {
		t.Fatal(err)
	}
	out, err := DecodeRecords(b)
	if err != nil {
		t.Fatal(err)
	}
	if out[0].Key != nil || out[0].Value != nil {
		t.Fatalf("nulls not preserved: %+v", out[0])
	}
}

func TestBuildRejectsEmpty(t *testing.T) {
	if _, err := Build(nil, BuildOptions{Timestamp: 1}); err == nil {
		t.Fatal("empty batch accepted")
	}
}

func TestValidateRejectsOffsetDeltaGap(t *testing.T) {
	b := build(t, 3)
	binary.BigEndian.PutUint32(b[23:27], 10) // lastOffsetDelta, outside the CRC
	crc := crc32.Checksum(b[CRCOffset:], crcTable)
	binary.BigEndian.PutUint32(b[17:21], crc)
	if _, err := Validate(b); !errors.Is(err, ErrBadOffsetDelta) {
		t.Fatalf("offset delta gap: err = %v, want ErrBadOffsetDelta", err)
	}
}
