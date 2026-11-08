package client

import (
	"context"
	"time"

	"github.com/Sifr-Dev/Flux/internal/protocol"
	"github.com/Sifr-Dev/Flux/internal/record"
)

// Message is one consumed record.
type Message struct {
	Topic     string
	Partition int32
	Offset    int64
	Timestamp int64
	Key       []byte
	Value     []byte
	Headers   []record.HeaderKV
}

// FetchResult is one Fetch round.
type FetchResult struct {
	Messages      []Message
	Next          map[int32]int64
	HighWatermark map[int32]int64
	Errors        map[int32]protocol.ErrorCode
}

// Fetch reads from the given per-partition offsets. The returned Next map
// contains the offset to request next; it only advances for records returned.
func (c *Client) Fetch(ctx context.Context, topic string, offsets map[int32]int64, maxWait time.Duration, maxBytes int32) (FetchResult, error) {
	ver := c.version(protocol.APIFetch)
	if ver > 4 {
		ver = 4
	}
	if ver < 0 {
		return FetchResult{}, protocol.ErrUnsupportedVersion
	}
	if maxBytes <= 0 {
		maxBytes = 8 << 20
	}
	perPart := maxBytes
	if n := int32(len(offsets)); n > 1 {
		perPart = maxBytes / n
		if perPart < 1024 {
			perPart = 1024
		}
	}
	parts := make([]protocol.FetchPartition, 0, len(offsets))
	for part, off := range offsets {
		parts = append(parts, protocol.FetchPartition{Partition: part, FetchOffset: off, MaxBytes: perPart})
	}
	minBytes := int32(1)
	if maxWait <= 0 {
		minBytes = 0
	}
	req := protocol.FetchRequest{
		ReplicaID: -1,
		MaxWaitMs: int32(maxWait / time.Millisecond),
		MinBytes:  minBytes,
		MaxBytes:  maxBytes,
		Topics:    []protocol.FetchTopic{{Topic: topic, Partitions: parts}},
	}
	var resp protocol.FetchResponse
	err := c.doCtx(ctx, protocol.APIFetch, ver, func(e *protocol.Encoder) {
		req.Encode(e, ver)
	}, func(d *protocol.Decoder) error {
		return resp.Decode(d, ver)
	})
	if err != nil {
		return FetchResult{}, err
	}
	out := FetchResult{
		Next:          make(map[int32]int64, len(offsets)),
		HighWatermark: make(map[int32]int64),
		Errors:        make(map[int32]protocol.ErrorCode),
	}
	for _, t := range resp.Topics {
		for _, p := range t.Partitions {
			out.HighWatermark[p.Partition] = p.HighWatermark
			out.Next[p.Partition] = offsets[p.Partition]
			if p.ErrorCode != protocol.ErrNone {
				out.Errors[p.Partition] = p.ErrorCode
				continue
			}
			recs, err := record.DecodeBatchSet(p.Records)
			if err != nil {
				out.Errors[p.Partition] = protocol.ErrCorruptMessage
				continue
			}
			next := offsets[p.Partition]
			for _, r := range recs {
				if r.Offset < offsets[p.Partition] {
					continue
				}
				out.Messages = append(out.Messages, Message{
					Topic: t.Topic, Partition: p.Partition, Offset: r.Offset,
					Timestamp: r.Timestamp, Key: r.Key, Value: r.Value, Headers: r.Headers,
				})
				next = r.Offset + 1
			}
			out.Next[p.Partition] = next
		}
	}
	return out, nil
}

// ConsumerConfig configures a partition consumer without a group.
type ConsumerConfig struct {
	Topic     string
	Partition int32
	// Offset is the next offset to fetch. Use -1 for latest and -2 for
	// earliest; both are resolved on the first call.
	Offset   int64
	MaxWait  time.Duration
	MaxBytes int32
}

// Consumer reads one partition sequentially.
type Consumer struct {
	c       *Client
	cfg     ConsumerConfig
	next    int64
	inited  bool
	pending []Message
}

// NewConsumer creates a partition consumer.
func NewConsumer(c *Client, cfg ConsumerConfig) *Consumer {
	if cfg.MaxWait <= 0 {
		cfg.MaxWait = 500 * time.Millisecond
	}
	if cfg.MaxBytes <= 0 {
		cfg.MaxBytes = 8 << 20
	}
	return &Consumer{c: c, cfg: cfg, next: cfg.Offset}
}

// Init resolves earliest/latest offsets.
func (c *Consumer) Init(ctx context.Context) error {
	if c.inited {
		return nil
	}
	if c.next < 0 {
		offs, err := c.c.ListOffsets(ctx, c.cfg.Topic, []int32{c.cfg.Partition}, c.next)
		if err != nil {
			return err
		}
		c.next = offs[c.cfg.Partition]
	}
	c.inited = true
	return nil
}

// Next fetches up to maxMessages records. An empty slice means no records were
// available within MaxWait.
func (c *Consumer) Next(ctx context.Context, maxMessages int) ([]Message, error) {
	if err := c.Init(ctx); err != nil {
		return nil, err
	}
	if maxMessages <= 0 {
		maxMessages = 1000
	}
	// Serve already-fetched records first. This avoids re-reading records that
	// a fetch returned beyond the caller's requested batch size.
	if len(c.pending) == 0 {
		res, err := c.c.Fetch(ctx, c.cfg.Topic, map[int32]int64{c.cfg.Partition: c.next}, c.cfg.MaxWait, c.cfg.MaxBytes)
		if err != nil {
			return nil, err
		}
		if code, ok := res.Errors[c.cfg.Partition]; ok {
			return nil, code
		}
		if len(res.Messages) == 0 {
			return nil, nil
		}
		c.next = res.Messages[len(res.Messages)-1].Offset + 1
		c.pending = res.Messages
	}
	n := maxMessages
	if n > len(c.pending) {
		n = len(c.pending)
	}
	out := c.pending[:n]
	c.pending = c.pending[n:]
	return out, nil
}

// Offset returns the next offset the consumer will fetch.
func (c *Consumer) Offset() int64 { return c.next }

// SetOffset overrides the next fetch offset.
func (c *Consumer) SetOffset(off int64) { c.next = off; c.inited = true }
