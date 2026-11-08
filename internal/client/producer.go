package client

import (
	"context"
	"errors"
	"fmt"
	"hash/fnv"
	"sync"
	"time"

	"github.com/Sifr-Dev/Flux/internal/protocol"
	"github.com/Sifr-Dev/Flux/internal/record"
)

// ProducerConfig configures a producer.
type ProducerConfig struct {
	Topic     string
	Acks      int16
	BatchSize int
	// MaxBatchBytes flushes a partition buffer before this many approximate
	// record bytes accumulate.
	MaxBatchBytes int
	// Partitioner is "hash" (default) or "roundrobin".
	Partitioner string
	// Idempotent allocates a producer id and tracks per-partition sequences.
	Idempotent bool
}

// DefaultProducerConfig returns sensible producer defaults.
func DefaultProducerConfig(topic string) ProducerConfig {
	return ProducerConfig{Topic: topic, Acks: 1, BatchSize: 100, MaxBatchBytes: 1 << 20, Partitioner: "hash"}
}

// Producer batches records per partition and sends them as Kafka v2 batches.
type Producer struct {
	c   *Client
	cfg ProducerConfig

	mu         sync.Mutex
	parts      []int32
	bufs       map[int32]*partBuf
	nextPart   int
	producerID int64
	epoch      int16
	seqs       map[int32]int32
	closed     bool
}

type partBuf struct {
	recs  []record.Record
	bytes int
}

// NewProducer creates a producer. Metadata is fetched on first use.
func NewProducer(c *Client, cfg ProducerConfig) *Producer {
	if cfg.BatchSize <= 0 {
		cfg.BatchSize = 100
	}
	if cfg.MaxBatchBytes <= 0 {
		cfg.MaxBatchBytes = 1 << 20
	}
	if cfg.Partitioner == "" {
		cfg.Partitioner = "hash"
	}
	return &Producer{c: c, cfg: cfg, bufs: make(map[int32]*partBuf), seqs: make(map[int32]int32)}
}

// Topic returns the producer's topic.
func (p *Producer) Topic() string { return p.cfg.Topic }

func (p *Producer) ensureParts(ctx context.Context) error {
	p.mu.Lock()
	if len(p.parts) > 0 {
		p.mu.Unlock()
		return nil
	}
	p.mu.Unlock()
	parts, err := p.c.TopicPartitions(ctx, p.cfg.Topic)
	if err != nil {
		return err
	}
	if len(parts) == 0 {
		return fmt.Errorf("producer: topic %s has no partitions", p.cfg.Topic)
	}
	p.mu.Lock()
	p.parts = parts
	p.mu.Unlock()
	return nil
}

// pickPartition chooses a partition for a record. Callers must hold p.mu: it
// advances the round-robin cursor and reads the partition list.
func (p *Producer) pickPartition(key []byte) int32 {
	if len(p.parts) == 0 {
		// ensureParts guarantees at least one partition; this guard keeps a
		// programming error from becoming a divide-by-zero panic.
		return 0
	}
	if p.cfg.Partitioner == "roundrobin" || len(key) == 0 {
		idx := p.nextPart
		p.nextPart = (p.nextPart + 1) % len(p.parts)
		return p.parts[idx]
	}
	h := fnv.New32a()
	_, _ = h.Write(key)
	return p.parts[int(h.Sum32()%uint32(len(p.parts)))]
}

// Send appends a record to the partition buffer and flushes when the batch is
// full. It returns once the record is buffered, not when it is acknowledged.
func (p *Producer) Send(ctx context.Context, key, value []byte) error {
	if err := p.ensureParts(ctx); err != nil {
		return err
	}
	now := time.Now().UnixMilli()
	rec := record.Record{Timestamp: now, Key: key, Value: value}
	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		return errors.New("producer: closed")
	}
	part := p.pickPartition(key)
	b := p.bufs[part]
	if b == nil {
		b = &partBuf{}
		p.bufs[part] = b
	}
	b.recs = append(b.recs, rec)
	b.bytes += record.ApproxRecordSize(key, value)
	flush := len(b.recs) >= p.cfg.BatchSize || b.bytes >= p.cfg.MaxBatchBytes
	var batch []record.Record
	if flush {
		batch = b.recs
		p.bufs[part] = &partBuf{}
	}
	p.mu.Unlock()
	if flush {
		_, err := p.sendBatch(ctx, map[int32][]record.Record{part: batch})
		return err
	}
	return nil
}

// Flush sends all buffered records.
func (p *Producer) Flush(ctx context.Context) error {
	p.mu.Lock()
	bufs := p.bufs
	p.bufs = make(map[int32]*partBuf)
	p.mu.Unlock()
	batches := make(map[int32][]record.Record, len(bufs))
	for part, b := range bufs {
		if len(b.recs) > 0 {
			batches[part] = b.recs
		}
	}
	if len(batches) == 0 {
		return nil
	}
	_, err := p.sendBatch(ctx, batches)
	return err
}

// Close flushes and marks the producer closed.
func (p *Producer) Close(ctx context.Context) error {
	err := p.Flush(ctx)
	p.mu.Lock()
	p.closed = true
	p.mu.Unlock()
	return err
}

// ProduceSync sends one record immediately and returns its base offset. It is
// safe to call concurrently with Send and other ProduceSync calls.
func (p *Producer) ProduceSync(ctx context.Context, key, value []byte) (int64, error) {
	if err := p.ensureParts(ctx); err != nil {
		return -1, err
	}
	p.mu.Lock()
	part := p.pickPartition(key)
	p.mu.Unlock()
	rec := record.Record{Timestamp: time.Now().UnixMilli(), Key: key, Value: value}
	offs, err := p.sendBatch(ctx, map[int32][]record.Record{part: []record.Record{rec}})
	if err != nil {
		return -1, err
	}
	return offs[part], nil
}

// SendBatch sends an explicit batch of key/value records, bypassing the
// producer's internal buffering. Useful for benchmark tooling.
func (p *Producer) SendBatch(ctx context.Context, key, value []byte, n int) (map[int32]int64, error) {
	if n <= 0 {
		return nil, fmt.Errorf("producer: batch size must be positive, got %d", n)
	}
	if err := p.ensureParts(ctx); err != nil {
		return nil, err
	}
	p.mu.Lock()
	recs := make([]record.Record, n)
	ts := time.Now().UnixMilli()
	for i := range recs {
		recs[i] = record.Record{Timestamp: ts, Key: key, Value: value}
	}
	part := p.pickPartition(key)
	p.mu.Unlock()
	return p.sendBatch(ctx, map[int32][]record.Record{part: recs})
}

func (p *Producer) sendBatch(ctx context.Context, batches map[int32][]record.Record) (map[int32]int64, error) {
	ver := p.c.version(protocol.APIProduce)
	if ver > 3 {
		ver = 3
	}
	if ver < 0 {
		return nil, errors.New("producer: broker does not support Produce")
	}
	if p.cfg.Idempotent && p.cfg.Acks != -1 {
		// Kafka only enables idempotence with acks=all, because the producer
		// needs the broker's sequence validation to rule out duplicates.
		return nil, errors.New("producer: idempotence requires acks=-1")
	}
	if p.cfg.Idempotent {
		p.mu.Lock()
		if p.producerID == 0 {
			p.mu.Unlock()
			id, epoch, err := p.c.initProducerID(ctx)
			if err != nil {
				return nil, fmt.Errorf("producer: InitProducerId: %w", err)
			}
			p.mu.Lock()
			p.producerID, p.epoch = id, epoch
		}
		p.mu.Unlock()
	}

	// Snapshot the idempotent identity once so a concurrent epoch bump cannot
	// half-apply to this request.
	p.mu.Lock()
	idempotent := p.cfg.Idempotent
	producerID := int64(-1)
	producerEpoch := int16(-1)
	if idempotent {
		producerID = p.producerID
		producerEpoch = p.epoch
	}
	p.mu.Unlock()

	pp := make([]protocol.ProducePartition, 0, len(batches))
	total := 0
	for part, recs := range batches {
		baseSeq := int32(0)
		if idempotent {
			p.mu.Lock()
			baseSeq = p.seqs[part]
			p.mu.Unlock()
		}
		b, err := record.Build(recs, record.BuildOptions{
			Timestamp:     recs[0].Timestamp,
			ProducerID:    producerID,
			ProducerEpoch: producerEpoch,
			BaseSequence:  baseSeq,
		})
		if err != nil {
			return nil, err
		}
		if total+len(b) > 32<<20 {
			return nil, fmt.Errorf("producer: batch set too large (%d bytes)", total+len(b))
		}
		total += len(b)
		pp = append(pp, protocol.ProducePartition{Index: part, Records: b})
	}
	var txn *string
	req := protocol.ProduceRequest{Acks: p.cfg.Acks, TimeoutMs: 10_000, TransactionalID: txn,
		Topics: []protocol.ProduceTopic{{Name: p.cfg.Topic, Partitions: pp}}}

	if p.cfg.Acks == 0 {
		if err := p.c.sendNoResponse(ctx, protocol.APIProduce, ver, func(e *protocol.Encoder) {
			req.Encode(e, ver)
		}); err != nil {
			return nil, err
		}
		if idempotent {
			p.mu.Lock()
			for part := range batches {
				p.seqs[part] += int32(len(batches[part]))
			}
			p.mu.Unlock()
		}
		return nil, nil
	}
	var resp protocol.ProduceResponse
	err := p.c.doCtx(ctx, protocol.APIProduce, ver, func(e *protocol.Encoder) {
		req.Encode(e, ver)
	}, func(d *protocol.Decoder) error {
		return resp.Decode(d, ver)
	})
	if err != nil {
		return nil, err
	}
	offsets := make(map[int32]int64, len(pp))
	for _, t := range resp.Topics {
		for _, pr := range t.Partitions {
			if pr.ErrorCode != protocol.ErrNone {
				return nil, fmt.Errorf("produce %s/%d: %w", t.Name, pr.Index, pr.ErrorCode)
			}
			offsets[pr.Index] = pr.BaseOffset
			if idempotent {
				p.mu.Lock()
				p.seqs[pr.Index] += int32(len(batches[pr.Index]))
				p.mu.Unlock()
			}
		}
	}
	return offsets, nil
}

// InitProducerID exposes producer id allocation for tests and tooling.
func (c *Client) InitProducerID(ctx context.Context) (int64, int16, error) {
	return c.initProducerID(ctx)
}
