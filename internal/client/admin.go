package client

import (
	"context"
	"fmt"

	"github.com/Sifr-Dev/Flux/internal/protocol"
	"github.com/Sifr-Dev/Flux/internal/record"
)

// TopicMetadata describes one topic from a Metadata response.
type TopicMetadata struct {
	Name       string
	ErrorCode  protocol.ErrorCode
	Partitions []PartitionMetadata
}

// PartitionMetadata describes one partition.
type PartitionMetadata struct {
	Partition int32
	Leader    int32
	Replicas  []int32
	ISR       []int32
}

// Topics fetches metadata for the named topics; an empty list fetches all.
func (c *Client) Topics(ctx context.Context, names []string) ([]TopicMetadata, error) {
	ver := c.version(protocol.APIMetadata)
	req := protocol.MetadataRequest{Topics: names, TopicsNull: len(names) == 0, AllowAutoCreate: true}
	var resp protocol.MetadataResponse
	err := c.doCtx(ctx, protocol.APIMetadata, ver, func(e *protocol.Encoder) {
		req.Encode(e, ver)
	}, func(d *protocol.Decoder) error {
		return resp.Decode(d, ver)
	})
	if err != nil {
		return nil, err
	}
	out := make([]TopicMetadata, 0, len(resp.Topics))
	for _, t := range resp.Topics {
		tm := TopicMetadata{Name: t.Name, ErrorCode: t.ErrorCode}
		for _, p := range t.Partitions {
			tm.Partitions = append(tm.Partitions, PartitionMetadata{
				Partition: p.Partition, Leader: p.LeaderID, Replicas: p.Replicas, ISR: p.ISR,
			})
		}
		out = append(out, tm)
	}
	return out, nil
}

// ListTopics returns all topic names.
func (c *Client) ListTopics(ctx context.Context) ([]string, error) {
	topics, err := c.Topics(ctx, nil)
	if err != nil {
		return nil, err
	}
	names := make([]string, 0, len(topics))
	for _, t := range topics {
		if t.ErrorCode == protocol.ErrNone {
			names = append(names, t.Name)
		}
	}
	return names, nil
}

// TopicPartitions returns the partition ids for one topic, requesting metadata
// (which may auto-create the topic on the broker when enabled).
func (c *Client) TopicPartitions(ctx context.Context, topic string) ([]int32, error) {
	topics, err := c.Topics(ctx, []string{topic})
	if err != nil {
		return nil, err
	}
	for _, t := range topics {
		if t.Name != topic {
			continue
		}
		if t.ErrorCode != protocol.ErrNone {
			return nil, fmt.Errorf("topic %s: %v", topic, t.ErrorCode)
		}
		ids := make([]int32, 0, len(t.Partitions))
		for _, p := range t.Partitions {
			ids = append(ids, p.Partition)
		}
		return ids, nil
	}
	return nil, fmt.Errorf("topic %s: not in metadata response", topic)
}

// CreateTopic creates a topic with the given partition count.
func (c *Client) CreateTopic(ctx context.Context, name string, partitions int32) error {
	ver := c.version(protocol.APICreateTopics)
	if ver > 2 {
		ver = 2
	}
	req := protocol.CreateTopicsRequest{
		Topics: []protocol.CreatableTopic{{
			Name: name, NumPartitions: partitions, ReplicationFactor: 1,
		}},
		TimeoutMs: 10_000,
	}
	var resp protocol.CreateTopicsResponse
	err := c.doCtx(ctx, protocol.APICreateTopics, ver, func(e *protocol.Encoder) {
		req.Encode(e, ver)
	}, func(d *protocol.Decoder) error {
		return resp.Decode(d, ver)
	})
	if err != nil {
		return err
	}
	for _, t := range resp.Topics {
		if t.ErrorCode != protocol.ErrNone {
			msg := t.ErrorCode.Error()
			if t.ErrorMessage != nil && *t.ErrorMessage != "" {
				msg = *t.ErrorMessage
			}
			return fmt.Errorf("create topic %s: %s", t.Name, msg)
		}
	}
	return nil
}

// ListOffsets resolves offsets by timestamp (-1 latest, -2 earliest).
func (c *Client) ListOffsets(ctx context.Context, topic string, partitions []int32, timestamp int64) (map[int32]int64, error) {
	ver := c.version(protocol.APIListOffsets)
	if ver > 2 {
		ver = 2
	}
	lp := make([]protocol.ListOffsetsPartition, 0, len(partitions))
	for _, p := range partitions {
		lp = append(lp, protocol.ListOffsetsPartition{Partition: p, Timestamp: timestamp})
	}
	req := protocol.ListOffsetsRequest{ReplicaID: -1, Topics: []protocol.ListOffsetsTopic{{Name: topic, Partitions: lp}}}
	var resp protocol.ListOffsetsResponse
	err := c.doCtx(ctx, protocol.APIListOffsets, ver, func(e *protocol.Encoder) {
		req.Encode(e, ver)
	}, func(d *protocol.Decoder) error {
		return resp.Decode(d, ver)
	})
	if err != nil {
		return nil, err
	}
	out := make(map[int32]int64)
	for _, t := range resp.Topics {
		for _, p := range t.Partitions {
			if p.ErrorCode != protocol.ErrNone {
				return nil, fmt.Errorf("list offsets %s/%d: %v", t.Name, p.Partition, p.ErrorCode)
			}
			out[p.Partition] = p.Offset
		}
	}
	return out, nil
}

// TopicDescription is used by the CLI's topic describe command.
type TopicDescription struct {
	Name       string
	Partitions []PartitionDescription
}

// PartitionDescription includes offsets and approximate retained size.
type PartitionDescription struct {
	Partition int32
	Leader    int32
	Earliest  int64
	Latest    int64
	Lag       int64
}

// DescribeTopic returns partition offsets for a topic.
func (c *Client) DescribeTopic(ctx context.Context, topic string) (TopicDescription, error) {
	topics, err := c.Topics(ctx, []string{topic})
	if err != nil {
		return TopicDescription{}, err
	}
	var meta *TopicMetadata
	for i := range topics {
		if topics[i].Name == topic {
			meta = &topics[i]
		}
	}
	if meta == nil {
		return TopicDescription{}, fmt.Errorf("topic %s not found", topic)
	}
	if meta.ErrorCode != protocol.ErrNone {
		return TopicDescription{}, fmt.Errorf("topic %s: %v", topic, meta.ErrorCode)
	}
	ids := make([]int32, 0, len(meta.Partitions))
	for _, p := range meta.Partitions {
		ids = append(ids, p.Partition)
	}
	earliest, err := c.ListOffsets(ctx, topic, ids, -2)
	if err != nil {
		return TopicDescription{}, err
	}
	latest, err := c.ListOffsets(ctx, topic, ids, -1)
	if err != nil {
		return TopicDescription{}, err
	}
	d := TopicDescription{Name: topic}
	for _, p := range meta.Partitions {
		d.Partitions = append(d.Partitions, PartitionDescription{
			Partition: p.Partition,
			Leader:    p.Leader,
			Earliest:  earliest[p.Partition],
			Latest:    latest[p.Partition],
			Lag:       latest[p.Partition] - earliest[p.Partition],
		})
	}
	return d, nil
}

// ListedGroup is a group summary.
type ListedGroup struct {
	GroupID      string
	ProtocolType string
}

// ListGroups returns active groups.
func (c *Client) ListGroups(ctx context.Context) ([]ListedGroup, error) {
	ver := c.version(protocol.APIListGroups)
	if ver > 1 {
		ver = 1
	}
	var resp protocol.ListGroupsResponse
	err := c.doCtx(ctx, protocol.APIListGroups, ver, func(e *protocol.Encoder) {
		(&protocol.ListGroupsRequest{}).Encode(e, ver)
	}, func(d *protocol.Decoder) error {
		return resp.Decode(d, ver)
	})
	if err != nil {
		return nil, err
	}
	if resp.ErrorCode != protocol.ErrNone {
		return nil, resp.ErrorCode
	}
	out := make([]ListedGroup, 0, len(resp.Groups))
	for _, g := range resp.Groups {
		out = append(out, ListedGroup{GroupID: g.GroupID, ProtocolType: g.ProtocolType})
	}
	return out, nil
}

// GroupDescription is the result of DescribeGroups.
type GroupDescription struct {
	GroupID      string
	State        string
	Protocol     string
	ProtocolType string
	Members      []GroupMember
}

// GroupMember is one group member with decoded assignor payloads left raw.
type GroupMember struct {
	MemberID   string
	ClientID   string
	ClientHost string
	Metadata   []byte
	Assignment []byte
}

// DescribeGroups returns details for the named groups.
func (c *Client) DescribeGroups(ctx context.Context, groups []string) ([]GroupDescription, error) {
	ver := c.version(protocol.APIDescribeGroups)
	if ver > 1 {
		ver = 1
	}
	req := protocol.DescribeGroupsRequest{Groups: groups}
	var resp protocol.DescribeGroupsResponse
	err := c.doCtx(ctx, protocol.APIDescribeGroups, ver, func(e *protocol.Encoder) {
		req.Encode(e, ver)
	}, func(d *protocol.Decoder) error {
		return resp.Decode(d, ver)
	})
	if err != nil {
		return nil, err
	}
	out := make([]GroupDescription, 0, len(resp.Groups))
	for _, g := range resp.Groups {
		gd := GroupDescription{GroupID: g.GroupID, State: g.State, Protocol: g.ProtocolData, ProtocolType: g.ProtocolType}
		for _, m := range g.Members {
			gd.Members = append(gd.Members, GroupMember{
				MemberID: m.MemberID, ClientID: m.ClientID, ClientHost: m.ClientHost,
				Metadata: m.Metadata, Assignment: m.Assignment,
			})
		}
		out = append(out, gd)
	}
	return out, nil
}

// CommittedOffset reads a committed group offset (-1 if none).
func (c *Client) CommittedOffset(ctx context.Context, group, topic string, partitions []int32) (map[int32]int64, error) {
	ver := c.version(protocol.APIOffsetFetch)
	if ver > 1 {
		ver = 1
	}
	req := protocol.OffsetFetchRequest{GroupID: group, Topics: []protocol.OffsetFetchTopic{{Name: topic, Partitions: partitions}}}
	var resp protocol.OffsetFetchResponse
	err := c.doCtx(ctx, protocol.APIOffsetFetch, ver, func(e *protocol.Encoder) {
		req.Encode(e, ver)
	}, func(d *protocol.Decoder) error {
		return resp.Decode(d, ver)
	})
	if err != nil {
		return nil, err
	}
	out := make(map[int32]int64)
	for _, t := range resp.Topics {
		for _, p := range t.Partitions {
			if p.ErrorCode != protocol.ErrNone {
				return nil, p.ErrorCode
			}
			out[p.Partition] = p.Offset
		}
	}
	return out, nil
}

// initProducerID allocates an idempotent producer identity.
func (c *Client) initProducerID(ctx context.Context) (int64, int16, error) {
	ver := c.version(protocol.APIInitProducerID)
	req := protocol.InitProducerIDRequest{TransactionTimeoutMs: 60_000}
	var resp protocol.InitProducerIDResponse
	err := c.doCtx(ctx, protocol.APIInitProducerID, ver, func(e *protocol.Encoder) {
		req.Encode(e, ver)
	}, func(d *protocol.Decoder) error {
		return resp.Decode(d, ver)
	})
	if err != nil {
		return 0, 0, err
	}
	if resp.ErrorCode != protocol.ErrNone {
		return 0, 0, resp.ErrorCode
	}
	return resp.ProducerID, resp.ProducerEpoch, nil
}

// decodeRecords is a small helper shared by consumers.
func decodeRecords(b []byte) ([]record.Record, error) { return record.DecodeBatchSet(b) }
