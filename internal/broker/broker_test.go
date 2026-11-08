package broker

import (
	"bufio"
	"context"
	"encoding/binary"
	"fmt"
	"io"
	"net"
	"sort"
	"sync"
	"testing"
	"time"

	"github.com/Sifr-Dev/Flux/internal/client"
	"github.com/Sifr-Dev/Flux/internal/protocol"
	"github.com/Sifr-Dev/Flux/internal/record"
)

func testBroker(t *testing.T) *Broker {
	t.Helper()
	cfg := DefaultConfig(t.TempDir())
	cfg.Listen = "127.0.0.1:0"
	cfg.Groups.MinSessionTimeout = 300 * time.Millisecond
	cfg.Groups.MaxSessionTimeout = 30 * time.Second
	cfg.Groups.ReapInterval = 100 * time.Millisecond
	cfg.Groups.InitialRebalanceDelay = 400 * time.Millisecond
	b, err := Start(cfg)
	if err != nil {
		t.Fatalf("start broker: %v", err)
	}
	t.Cleanup(func() {
		if err := b.Close(); err != nil {
			t.Errorf("close broker: %v", err)
		}
	})
	return b
}

func testClient(t *testing.T, b *Broker) *client.Client {
	t.Helper()
	c, err := client.New(client.DefaultConfig(b.Addr()))
	if err != nil {
		t.Fatalf("client: %v", err)
	}
	t.Cleanup(func() { c.Close() })
	return c
}

func produceN(t *testing.T, c *client.Client, topic string, n, batch int) {
	t.Helper()
	p := client.NewProducer(c, client.ProducerConfig{
		Topic: topic, Acks: 1, BatchSize: batch, Partitioner: "roundrobin",
	})
	ctx := context.Background()
	for i := 0; i < n; i++ {
		if err := p.Send(ctx, nil, []byte(fmt.Sprintf("value-%06d", i))); err != nil {
			t.Fatalf("send %d: %v", i, err)
		}
	}
	if err := p.Flush(ctx); err != nil {
		t.Fatalf("flush: %v", err)
	}
}

func consumeAll(t *testing.T, c *client.Client, topic string, parts []int32) []client.Message {
	t.Helper()
	ctx := context.Background()
	offsets := make(map[int32]int64, len(parts))
	for _, p := range parts {
		offsets[p] = 0
	}
	var out []client.Message
	for i := 0; i < 20; i++ {
		res, err := c.Fetch(ctx, topic, offsets, 100*time.Millisecond, 8<<20)
		if err != nil {
			t.Fatalf("fetch: %v", err)
		}
		for part, next := range res.Next {
			offsets[part] = next
		}
		out = append(out, res.Messages...)
		if len(out) > 0 && len(res.Messages) == 0 {
			break
		}
	}
	return out
}

func TestProduceFetchMetadata(t *testing.T) {
	b := testBroker(t)
	c := testClient(t, b)
	ctx := context.Background()
	if err := c.CreateTopic(ctx, "events", 2); err != nil {
		t.Fatal(err)
	}
	produceN(t, c, "events", 100, 10)

	parts, err := c.TopicPartitions(ctx, "events")
	if err != nil {
		t.Fatal(err)
	}
	if len(parts) != 2 {
		t.Fatalf("partitions: %v", parts)
	}
	latest, err := c.ListOffsets(ctx, "events", parts, -1)
	if err != nil {
		t.Fatal(err)
	}
	if latest[0]+latest[1] != 100 {
		t.Fatalf("latest offsets %v, want 100 total", latest)
	}

	msgs := consumeAll(t, c, "events", parts)
	if len(msgs) != 100 {
		t.Fatalf("consumed %d messages, want 100", len(msgs))
	}
	seen := make(map[string]bool)
	perPartition := make(map[int32]int64)
	for _, m := range msgs {
		seen[string(m.Value)] = true
		if m.Offset != perPartition[m.Partition] {
			t.Fatalf("partition %d offset %d, want %d", m.Partition, m.Offset, perPartition[m.Partition])
		}
		perPartition[m.Partition]++
	}
	if len(seen) != 100 {
		t.Fatalf("unique values = %d", len(seen))
	}

	d, err := c.DescribeTopic(ctx, "events")
	if err != nil {
		t.Fatal(err)
	}
	if d.Partitions[0].Earliest != 0 || d.Partitions[0].Lag == 0 {
		t.Fatalf("describe: %+v", d.Partitions[0])
	}

	// Out-of-range fetch must come back as a protocol error.
	res, err := c.Fetch(ctx, "events", map[int32]int64{0: 10_000}, 0, 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	if res.Errors[0] != protocol.ErrOffsetOutOfRange {
		t.Fatalf("expected OFFSET_OUT_OF_RANGE, got %v", res.Errors)
	}
}

func TestCreateTopicErrors(t *testing.T) {
	cfg := DefaultConfig(t.TempDir())
	cfg.Listen = "127.0.0.1:0"
	cfg.AutoCreate = false
	cfg.Groups.MinSessionTimeout = 300 * time.Millisecond
	b, err := Start(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer b.Close()
	c := testClient(t, b)
	ctx := context.Background()
	if err := c.CreateTopic(ctx, "ok", 1); err != nil {
		t.Fatal(err)
	}
	if err := c.CreateTopic(ctx, "ok", 1); err == nil {
		t.Fatal("duplicate topic creation succeeded")
	}
	if err := c.CreateTopic(ctx, "bad name", 1); err == nil {
		t.Fatal("invalid topic name accepted")
	}
	topics, err := c.Topics(ctx, []string{"missing"})
	if err != nil {
		t.Fatal(err)
	}
	if topics[0].ErrorCode != protocol.ErrUnknownTopicOrPartition {
		t.Fatalf("missing topic error = %v", topics[0].ErrorCode)
	}
}

func TestProducerRejectsEmptyBatch(t *testing.T) {
	b := testBroker(t)
	c := testClient(t, b)
	ctx := context.Background()
	if err := c.CreateTopic(ctx, "emptybatch", 1); err != nil {
		t.Fatal(err)
	}
	p := client.NewProducer(c, client.ProducerConfig{Topic: "emptybatch", Acks: 1})
	if _, err := p.SendBatch(ctx, nil, []byte("v"), 0); err == nil {
		t.Fatal("SendBatch(0) accepted an empty batch")
	}
}

func TestAcksModes(t *testing.T) {
	b := testBroker(t)
	c := testClient(t, b)
	ctx := context.Background()
	if err := c.CreateTopic(ctx, "acks", 1); err != nil {
		t.Fatal(err)
	}
	for _, acks := range []int16{0, 1, -1} {
		p := client.NewProducer(c, client.ProducerConfig{Topic: "acks", Acks: acks, BatchSize: 1})
		off, err := p.ProduceSync(ctx, nil, []byte{byte(acks)})
		if err != nil {
			t.Fatalf("acks=%d: %v", acks, err)
		}
		if acks != 0 && off < 0 {
			t.Fatalf("acks=%d offset %d", acks, off)
		}
	}
	deadline := time.Now().Add(3 * time.Second)
	for {
		latest, err := c.ListOffsets(ctx, "acks", []int32{0}, -1)
		if err != nil {
			t.Fatal(err)
		}
		if latest[0] == 3 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("acks test: latest offset %d, want 3", latest[0])
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func TestLongPollWakesOnProduce(t *testing.T) {
	b := testBroker(t)
	c := testClient(t, b)
	ctx := context.Background()
	if err := c.CreateTopic(ctx, "lp", 1); err != nil {
		t.Fatal(err)
	}
	start := time.Now()
	done := make(chan client.FetchResult, 1)
	go func() {
		res, err := c.Fetch(ctx, "lp", map[int32]int64{0: 0}, 2*time.Second, 1<<20)
		if err != nil {
			t.Errorf("long poll fetch: %v", err)
		}
		done <- res
	}()
	time.Sleep(200 * time.Millisecond)
	p := client.NewProducer(c, client.ProducerConfig{Topic: "lp", Acks: 1, BatchSize: 1})
	if _, err := p.ProduceSync(ctx, nil, []byte("wake")); err != nil {
		t.Fatal(err)
	}
	select {
	case res := <-done:
		if len(res.Messages) != 1 || string(res.Messages[0].Value) != "wake" {
			t.Fatalf("long poll returned %+v", res.Messages)
		}
		if elapsed := time.Since(start); elapsed > 1500*time.Millisecond {
			t.Fatalf("long poll took %s", elapsed)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("long poll did not return")
	}

	// A poll with no data returns after max wait.
	start = time.Now()
	res, err := c.Fetch(ctx, "lp", map[int32]int64{0: 1}, 250*time.Millisecond, 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	if len(res.Messages) != 0 {
		t.Fatalf("expected no messages, got %d", len(res.Messages))
	}
	if elapsed := time.Since(start); elapsed < 200*time.Millisecond || elapsed > 2*time.Second {
		t.Fatalf("empty long poll took %s", elapsed)
	}
}

// ---------------------------------------------------------------------------
// Raw protocol helpers, used to exercise the wire format and group fencing.
// ---------------------------------------------------------------------------

type rawConn struct {
	nc   net.Conn
	br   *bufio.Reader
	bw   *bufio.Writer
	corr int32
}

func dialRaw(t *testing.T, addr string) *rawConn {
	t.Helper()
	nc, err := net.DialTimeout("tcp", addr, 2*time.Second)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	r := &rawConn{nc: nc, br: bufio.NewReader(nc), bw: bufio.NewWriter(nc)}
	t.Cleanup(func() { nc.Close() })
	return r
}

func (r *rawConn) roundTrip(t *testing.T, api, ver int16, encode func(*protocol.Encoder), decode func(*protocol.Decoder, int16) error) {
	t.Helper()
	r.corr++
	cid := "raw-test"
	h := protocol.RequestHeader{APIKey: api, APIVersion: ver, CorrelationID: r.corr, ClientID: &cid}
	e := protocol.NewEncoder()
	h.Encode(e)
	encode(e)
	payload := e.Data()
	var lb [4]byte
	binary.BigEndian.PutUint32(lb[:], uint32(len(payload)))
	_ = r.nc.SetDeadline(time.Now().Add(10 * time.Second))
	if _, err := r.bw.Write(lb[:]); err != nil {
		t.Fatal(err)
	}
	if _, err := r.bw.Write(payload); err != nil {
		t.Fatal(err)
	}
	if err := r.bw.Flush(); err != nil {
		t.Fatal(err)
	}
	var sz [4]byte
	if _, err := io.ReadFull(r.br, sz[:]); err != nil {
		t.Fatalf("read size: %v", err)
	}
	n := int(binary.BigEndian.Uint32(sz[:]))
	buf := make([]byte, n)
	if _, err := io.ReadFull(r.br, buf); err != nil {
		t.Fatalf("read body: %v", err)
	}
	d := protocol.NewDecoder(buf)
	got := d.Int32()
	if got != r.corr {
		t.Fatalf("correlation %d, want %d", got, r.corr)
	}
	if err := decode(d, ver); err != nil {
		t.Fatalf("decode response: %v", err)
	}
	if d.Remaining() != 0 {
		t.Fatalf("%d unread response bytes", d.Remaining())
	}
}

func TestApiVersionsNegotiationRaw(t *testing.T) {
	b := testBroker(t)
	r := dialRaw(t, b.Addr())
	var resp protocol.ApiVersionsResponse
	r.roundTrip(t, protocol.APIApiVersions, 3, func(e *protocol.Encoder) {
		(&protocol.ApiVersionsRequest{ClientSoftwareName: "kcat", ClientSoftwareVersion: "1.7"}).Encode(e, 3)
	}, func(d *protocol.Decoder, v int16) error {
		return resp.Decode(d, v)
	})
	if resp.ErrorCode != protocol.ErrNone {
		t.Fatalf("ApiVersions v3 error %v", resp.ErrorCode)
	}
	found := false
	for _, a := range resp.APIs {
		if a.APIKey == protocol.APIProduce && a.MaxVersion == 3 {
			found = true
		}
	}
	if !found {
		t.Fatalf("Produce v3 not advertised: %+v", resp.APIs)
	}

	// Unsupported ApiVersions version: v0 body with UNSUPPORTED_VERSION.
	rawConn := dialRaw(t, b.Addr())
	var v0 protocol.ApiVersionsResponse
	rawConn.roundTrip(t, protocol.APIApiVersions, 12, func(e *protocol.Encoder) {}, func(d *protocol.Decoder, v int16) error {
		return v0.Decode(d, 0)
	})
	if v0.ErrorCode != protocol.ErrUnsupportedVersion {
		t.Fatalf("unsupported ApiVersions error = %v", v0.ErrorCode)
	}
}

func TestIdempotentProduceAndFencing(t *testing.T) {
	b := testBroker(t)
	c := testClient(t, b)
	ctx := context.Background()
	if err := c.CreateTopic(ctx, "idem", 1); err != nil {
		t.Fatal(err)
	}
	build := func(epoch int16, seq int32, n int) []byte {
		recs := make([]record.Record, n)
		for i := range recs {
			recs[i] = record.Record{Timestamp: time.Now().UnixMilli(), Value: []byte("v")}
		}
		bb, err := record.Build(recs, record.BuildOptions{Timestamp: recs[0].Timestamp, ProducerID: 42, ProducerEpoch: epoch, BaseSequence: seq})
		if err != nil {
			t.Fatal(err)
		}
		return bb
	}
	produce := func(epoch int16, seq int32) (protocol.ProduceResponse, *rawConn) {
		r := dialRaw(t, b.Addr())
		var resp protocol.ProduceResponse
		batch := build(epoch, seq, 3)
		req := protocol.ProduceRequest{Acks: 1, TimeoutMs: 5000, Topics: []protocol.ProduceTopic{{
			Name: "idem", Partitions: []protocol.ProducePartition{{Index: 0, Records: batch}},
		}}}
		r.roundTrip(t, protocol.APIProduce, 3, func(e *protocol.Encoder) {
			req.Encode(e, 3)
		}, func(d *protocol.Decoder, v int16) error {
			return resp.Decode(d, v)
		})
		return resp, r
	}

	resp, _ := produce(0, 0)
	p := resp.Topics[0].Partitions[0]
	if p.ErrorCode != protocol.ErrNone || p.BaseOffset != 0 {
		t.Fatalf("first append: %+v", p)
	}
	// Exact retry: same producer/epoch/sequence is deduplicated.
	resp, _ = produce(0, 0)
	p = resp.Topics[0].Partitions[0]
	if p.ErrorCode != protocol.ErrNone || p.BaseOffset != 0 {
		t.Fatalf("duplicate append: %+v", p)
	}
	latest, err := c.ListOffsets(ctx, "idem", []int32{0}, -1)
	if err != nil {
		t.Fatal(err)
	}
	if latest[0] != 3 {
		t.Fatalf("duplicate stored: latest=%d, want 3", latest[0])
	}
	// Correct next sequence is accepted.
	resp, _ = produce(0, 3)
	if got := resp.Topics[0].Partitions[0]; got.ErrorCode != protocol.ErrNone || got.BaseOffset != 3 {
		t.Fatalf("next seq: %+v", got)
	}
	// Gap is rejected.
	resp, _ = produce(0, 10)
	if got := resp.Topics[0].Partitions[0]; got.ErrorCode != protocol.ErrOutOfOrderSequence {
		t.Fatalf("gap sequence: %+v", got)
	}
	// New epoch fences the old one.
	resp, _ = produce(1, 0)
	if got := resp.Topics[0].Partitions[0]; got.ErrorCode != protocol.ErrNone {
		t.Fatalf("epoch bump: %+v", got)
	}
	resp, _ = produce(0, 1)
	if got := resp.Topics[0].Partitions[0]; got.ErrorCode != protocol.ErrInvalidProducerEpoch {
		t.Fatalf("old epoch: %+v", got)
	}
}

func TestCompressedBatchRejected(t *testing.T) {
	b := testBroker(t)
	c := testClient(t, b)
	ctx := context.Background()
	if err := c.CreateTopic(ctx, "comp", 1); err != nil {
		t.Fatal(err)
	}
	recs := []record.Record{{Timestamp: time.Now().UnixMilli(), Value: []byte("v")}}
	batch, err := record.Build(recs, record.BuildOptions{Timestamp: recs[0].Timestamp, ProducerID: -1, ProducerEpoch: -1, BaseSequence: -1})
	if err != nil {
		t.Fatal(err)
	}
	// Set gzip in the low attribute byte; the CRC is checked after the codec
	// check in record.Validate, so this is a codec rejection test.
	batch[22] = 1
	r := dialRaw(t, b.Addr())
	var resp protocol.ProduceResponse
	req := protocol.ProduceRequest{Acks: 1, TimeoutMs: 1000, Topics: []protocol.ProduceTopic{{
		Name: "comp", Partitions: []protocol.ProducePartition{{Index: 0, Records: batch}},
	}}}
	r.roundTrip(t, protocol.APIProduce, 3, func(e *protocol.Encoder) {
		req.Encode(e, 3)
	}, func(d *protocol.Decoder, v int16) error {
		return resp.Decode(d, v)
	})
	if got := resp.Topics[0].Partitions[0].ErrorCode; got != protocol.ErrUnsupportedCompression {
		t.Fatalf("compressed batch: %v", got)
	}
}

// ---------------------------------------------------------------------------
// Consumer group tests
// ---------------------------------------------------------------------------

func joinRaw(t *testing.T, addr, group, member, protocolName string, sessionMs int32) (protocol.JoinGroupResponse, *rawConn) {
	r := dialRaw(t, addr)
	var resp protocol.JoinGroupResponse
	req := protocol.JoinGroupRequest{
		GroupID: group, SessionTimeoutMs: sessionMs, RebalanceTimeoutMs: 5000,
		MemberID: member, ProtocolType: "consumer",
		Protocols: []protocol.GroupProtocol{{Name: protocolName, Metadata: []byte{0, 0, 0, 0, 0, 0}}},
	}
	r.roundTrip(t, protocol.APIJoinGroup, 2, func(e *protocol.Encoder) {
		req.Encode(e, 2)
	}, func(d *protocol.Decoder, v int16) error {
		return resp.Decode(d, v)
	})
	return resp, r
}

func TestGroupJoinAssignmentAndFencing(t *testing.T) {
	b := testBroker(t)
	c := testClient(t, b)
	ctx := context.Background()
	if err := c.CreateTopic(ctx, "g", 4); err != nil {
		t.Fatal(err)
	}

	type joinResult struct {
		resp protocol.JoinGroupResponse
		conn *rawConn
	}
	ch := make(chan joinResult, 1)
	go func() {
		resp, conn := joinRaw(t, b.Addr(), "grp", "", "range", 1000)
		ch <- joinResult{resp, conn}
	}()
	time.Sleep(150 * time.Millisecond)
	resp2, conn2 := joinRaw(t, b.Addr(), "grp", "", "range", 1000)
	res1 := <-ch
	if res1.resp.ErrorCode != protocol.ErrNone || resp2.ErrorCode != protocol.ErrNone {
		t.Fatalf("join errors: %v / %v", res1.resp.ErrorCode, resp2.ErrorCode)
	}
	if res1.resp.GenerationID != resp2.GenerationID {
		t.Fatalf("generation mismatch: %d vs %d", res1.resp.GenerationID, resp2.GenerationID)
	}
	gen := res1.resp.GenerationID
	var leader, follower protocol.JoinGroupResponse
	var leaderConn, followerConn *rawConn
	if res1.resp.Leader == res1.resp.MemberID {
		leader, leaderConn = res1.resp, res1.conn
		follower, followerConn = resp2, conn2
	} else {
		leader, leaderConn = resp2, conn2
		follower, followerConn = res1.resp, res1.conn
	}
	if len(leader.Members) != 2 {
		t.Fatalf("leader sees %d members, want 2", len(leader.Members))
	}

	// Leader assigns two partitions to each member.
	assign := func(pid int32) []byte {
		e := protocol.NewEncoder()
		e.Int16(0)
		e.ArrayLen(1)
		e.String("g")
		e.ArrayLen(2)
		e.Int32(pid)
		e.Int32(pid + 1)
		e.Bytes([]byte{})
		return e.Data()
	}
	memberIDs := []string{leader.MemberID, follower.MemberID}
	sort.Strings(memberIDs)
	syncReq := protocol.SyncGroupRequest{GroupID: "grp", Generation: gen, MemberID: leader.MemberID}
	syncReq.Assignments = []protocol.SyncAssignment{
		{MemberID: memberIDs[0], Assignment: assign(0)},
		{MemberID: memberIDs[1], Assignment: assign(2)},
	}
	var lsync protocol.SyncGroupResponse
	leaderConn.roundTrip(t, protocol.APISyncGroup, 1, func(e *protocol.Encoder) {
		syncReq.Encode(e, 1)
	}, func(d *protocol.Decoder, v int16) error {
		return lsync.Decode(d, v)
	})
	if lsync.ErrorCode != protocol.ErrNone {
		t.Fatalf("leader sync: %v", lsync.ErrorCode)
	}
	var fsync protocol.SyncGroupResponse
	followerConn.roundTrip(t, protocol.APISyncGroup, 1, func(e *protocol.Encoder) {
		(&protocol.SyncGroupRequest{GroupID: "grp", Generation: gen, MemberID: follower.MemberID}).Encode(e, 1)
	}, func(d *protocol.Decoder, v int16) error {
		return fsync.Decode(d, v)
	})
	if fsync.ErrorCode != protocol.ErrNone || len(fsync.Assignment) == 0 {
		t.Fatalf("follower sync: %v", fsync.ErrorCode)
	}

	// Old generation heartbeat is fenced.
	var hb protocol.HeartbeatResponse
	leaderConn.roundTrip(t, protocol.APIHeartbeat, 1, func(e *protocol.Encoder) {
		(&protocol.HeartbeatRequest{GroupID: "grp", Generation: gen - 1, MemberID: leader.MemberID}).Encode(e, 1)
	}, func(d *protocol.Decoder, v int16) error {
		return hb.Decode(d, v)
	})
	if hb.ErrorCode != protocol.ErrIllegalGeneration {
		t.Fatalf("stale heartbeat: %v", hb.ErrorCode)
	}

	// Old generation commit is fenced.
	var oc protocol.OffsetCommitResponse
	leaderConn.roundTrip(t, protocol.APIOffsetCommit, 2, func(e *protocol.Encoder) {
		(&protocol.OffsetCommitRequest{GroupID: "grp", Generation: gen - 1, MemberID: leader.MemberID,
			Topics: []protocol.OffsetCommitTopic{{Name: "g", Partitions: []protocol.OffsetCommitPartition{{Partition: 0, Offset: 1}}}}}).Encode(e, 2)
	}, func(d *protocol.Decoder, v int16) error {
		return oc.Decode(d, v)
	})
	if got := oc.Topics[0].Partitions[0].ErrorCode; got != protocol.ErrIllegalGeneration {
		t.Fatalf("stale commit: %v", got)
	}

	// Current generation commit succeeds and is readable.
	var oc2 protocol.OffsetCommitResponse
	leaderConn.roundTrip(t, protocol.APIOffsetCommit, 2, func(e *protocol.Encoder) {
		(&protocol.OffsetCommitRequest{GroupID: "grp", Generation: gen, MemberID: leader.MemberID,
			Topics: []protocol.OffsetCommitTopic{{Name: "g", Partitions: []protocol.OffsetCommitPartition{{Partition: 0, Offset: 1}}}}}).Encode(e, 2)
	}, func(d *protocol.Decoder, v int16) error {
		return oc2.Decode(d, v)
	})
	if got := oc2.Topics[0].Partitions[0].ErrorCode; got != protocol.ErrNone {
		t.Fatalf("commit: %v", got)
	}
	offs, err := c.CommittedOffset(ctx, "grp", "g", []int32{0})
	if err != nil {
		t.Fatal(err)
	}
	if offs[0] != 1 {
		t.Fatalf("committed offset = %d, want 1", offs[0])
	}

	// Follower leaves; the leader is told to rebalance and a new generation is
	// issued on rejoin, fencing the old one.
	var lv protocol.LeaveGroupResponse
	followerConn.roundTrip(t, protocol.APILeaveGroup, 1, func(e *protocol.Encoder) {
		(&protocol.LeaveGroupRequest{GroupID: "grp", MemberID: follower.MemberID}).Encode(e, 1)
	}, func(d *protocol.Decoder, v int16) error {
		return lv.Decode(d, v)
	})
	if lv.ErrorCode != protocol.ErrNone {
		t.Fatalf("leave: %v", lv.ErrorCode)
	}
	var hb2 protocol.HeartbeatResponse
	leaderConn.roundTrip(t, protocol.APIHeartbeat, 1, func(e *protocol.Encoder) {
		(&protocol.HeartbeatRequest{GroupID: "grp", Generation: gen, MemberID: leader.MemberID}).Encode(e, 1)
	}, func(d *protocol.Decoder, v int16) error {
		return hb2.Decode(d, v)
	})
	if hb2.ErrorCode != protocol.ErrRebalanceInProgress {
		t.Fatalf("heartbeat after leave: %v", hb2.ErrorCode)
	}
	rejoin, _ := joinRaw(t, b.Addr(), "grp", leader.MemberID, "range", 1000)
	if rejoin.ErrorCode != protocol.ErrNone {
		t.Fatalf("rejoin: %v", rejoin.ErrorCode)
	}
	if rejoin.GenerationID <= gen {
		t.Fatalf("generation did not advance: %d <= %d", rejoin.GenerationID, gen)
	}
	if len(rejoin.Members) != 1 {
		t.Fatalf("rejoin members = %d, want 1", len(rejoin.Members))
	}
	var hb3 protocol.HeartbeatResponse
	leaderConn.roundTrip(t, protocol.APIHeartbeat, 1, func(e *protocol.Encoder) {
		(&protocol.HeartbeatRequest{GroupID: "grp", Generation: gen, MemberID: leader.MemberID}).Encode(e, 1)
	}, func(d *protocol.Decoder, v int16) error {
		return hb3.Decode(d, v)
	})
	if hb3.ErrorCode != protocol.ErrIllegalGeneration {
		t.Fatalf("old generation after rejoin: %v", hb3.ErrorCode)
	}
}

func TestGroupMemberExpiry(t *testing.T) {
	b := testBroker(t)
	resp, conn := joinRaw(t, b.Addr(), "expire", "", "range", 1000)
	if resp.ErrorCode != protocol.ErrNone {
		t.Fatalf("join: %v", resp.ErrorCode)
	}
	deadline := time.Now().Add(5 * time.Second)
	for {
		groups := b.groups.List()
		if len(groups) == 1 && groups[0].State == "Empty" && groups[0].Members == 0 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("member not expired: %+v", groups)
		}
		time.Sleep(100 * time.Millisecond)
	}
	var hb protocol.HeartbeatResponse
	conn.roundTrip(t, protocol.APIHeartbeat, 1, func(e *protocol.Encoder) {
		(&protocol.HeartbeatRequest{GroupID: "expire", Generation: resp.GenerationID, MemberID: resp.MemberID}).Encode(e, 1)
	}, func(d *protocol.Decoder, v int16) error {
		return hb.Decode(d, v)
	})
	if hb.ErrorCode != protocol.ErrUnknownMemberID {
		t.Fatalf("expired member heartbeat: %v", hb.ErrorCode)
	}
}

func TestGroupConsumerEndToEnd(t *testing.T) {
	b := testBroker(t)
	c1 := testClient(t, b)
	c2 := testClient(t, b)
	ctx := context.Background()
	if err := c1.CreateTopic(ctx, "jobs", 4); err != nil {
		t.Fatal(err)
	}
	produceN(t, c1, "jobs", 200, 20)

	cfg := client.DefaultGroupConsumerConfig("workers", "jobs")
	cfg.SessionTimeout = 2 * time.Second
	cfg.HeartbeatInterval = 400 * time.Millisecond
	cfg.RebalanceTimeout = 5 * time.Second
	cfg.StartFrom = -2
	cfg.MaxWait = 100 * time.Millisecond
	g1 := client.NewGroupConsumer(c1, cfg)
	g2 := client.NewGroupConsumer(c2, cfg)
	if err := g1.Start(ctx); err != nil {
		t.Fatalf("g1 start: %v", err)
	}
	defer g1.Close(ctx)
	if err := g2.Start(ctx); err != nil {
		t.Fatalf("g2 start: %v", err)
	}
	defer g2.Close(ctx)

	var a1, a2 map[string][]int32
	deadline0 := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline0) {
		a1, a2 = g1.Assignment(), g2.Assignment()
		if len(a1["jobs"])+len(a2["jobs"]) == 4 && len(a1["jobs"]) > 0 && len(a2["jobs"]) > 0 {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	if len(a1["jobs"])+len(a2["jobs"]) != 4 {
		t.Fatalf("assignment: %v / %v", a1, a2)
	}
	if len(a1["jobs"]) == 0 || len(a2["jobs"]) == 0 {
		t.Fatalf("assignments not balanced: %v / %v", a1, a2)
	}

	seen := make(map[string]int)
	deadline := time.Now().Add(20 * time.Second)
	for len(seen) < 200 && time.Now().Before(deadline) {
		for _, g := range []*client.GroupConsumer{g1, g2} {
			msgs, err := g.Poll(ctx, 50)
			if err != nil {
				t.Fatalf("poll: %v", err)
			}
			for _, m := range msgs {
				seen[string(m.Value)]++
			}
		}
	}
	if len(seen) != 200 {
		t.Fatalf("saw %d unique messages, want 200", len(seen))
	}
	for v, n := range seen {
		if n != 1 {
			t.Fatalf("message %s consumed %d times", v, n)
		}
	}
	if err := g1.Commit(ctx); err != nil {
		t.Fatalf("commit g1: %v", err)
	}
	if err := g2.Commit(ctx); err != nil {
		t.Fatalf("commit g2: %v", err)
	}

	// A third client joining triggers a rebalance. Both original members must
	// keep working and the topic stays fully consumed exactly once.
	c3 := testClient(t, b)
	g3 := client.NewGroupConsumer(c3, cfg)
	if err := g3.Start(ctx); err != nil {
		t.Fatalf("g3 start: %v", err)
	}
	defer g3.Close(ctx)
	deadline = time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		total := len(g1.Assignment()["jobs"]) + len(g2.Assignment()["jobs"]) + len(g3.Assignment()["jobs"])
		if total == 4 && len(g3.Assignment()["jobs"]) > 0 {
			break
		}
		time.Sleep(100 * time.Millisecond)
	}
	total := len(g1.Assignment()["jobs"]) + len(g2.Assignment()["jobs"]) + len(g3.Assignment()["jobs"])
	if total != 4 {
		t.Fatalf("post-rebalance assignment covers %d partitions: %v %v %v",
			total, g1.Assignment(), g2.Assignment(), g3.Assignment())
	}
	for _, g := range []*client.GroupConsumer{g1, g2, g3} {
		if _, err := g.Poll(ctx, 1); err != nil {
			t.Fatalf("poll after rebalance: %v", err)
		}
	}
}

func TestCommitPersistenceAcrossRestart(t *testing.T) {
	dir := t.TempDir()
	cfg := DefaultConfig(dir)
	cfg.Listen = "127.0.0.1:0"
	cfg.Groups.MinSessionTimeout = 300 * time.Millisecond
	cfg.Groups.ReapInterval = 100 * time.Millisecond
	cfg.Groups.InitialRebalanceDelay = 400 * time.Millisecond
	b, err := Start(cfg)
	if err != nil {
		t.Fatal(err)
	}
	caddr := b.Addr()
	c, err := client.New(client.DefaultConfig(caddr))
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	if err := c.CreateTopic(ctx, "persist", 1); err != nil {
		t.Fatal(err)
	}
	produceN(t, c, "persist", 20, 5)
	gcfg := client.DefaultGroupConsumerConfig("durable", "persist")
	gcfg.StartFrom = -2
	gcfg.SessionTimeout = 1 * time.Second
	gcfg.HeartbeatInterval = 200 * time.Millisecond
	g := client.NewGroupConsumer(c, gcfg)
	if err := g.Start(ctx); err != nil {
		t.Fatal(err)
	}
	got := 0
	for got < 20 {
		msgs, err := g.Poll(ctx, 5)
		if err != nil {
			t.Fatal(err)
		}
		got += len(msgs)
	}
	if err := g.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	if err := g.Close(ctx); err != nil {
		t.Fatal(err)
	}
	c.Close()
	if err := b.Close(); err != nil {
		t.Fatal(err)
	}

	b2, err := Start(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer b2.Close()
	c2, err := client.New(client.DefaultConfig(b2.Addr()))
	if err != nil {
		t.Fatal(err)
	}
	defer c2.Close()
	offs, err := c2.CommittedOffset(ctx, "durable", "persist", []int32{0})
	if err != nil {
		t.Fatal(err)
	}
	if offs[0] != 20 {
		t.Fatalf("committed offset after restart = %d, want 20", offs[0])
	}
	latest, err := c2.ListOffsets(ctx, "persist", []int32{0}, -1)
	if err != nil {
		t.Fatal(err)
	}
	if latest[0] != 20 {
		t.Fatalf("latest offset after restart = %d, want 20", latest[0])
	}
}

// TestIdempotentProducerRequiresAcksAll checks that the bundled producer
// refuses a combination Kafka does not allow (idempotence with acks != all).
func TestIdempotentProducerRequiresAcksAll(t *testing.T) {
	b := testBroker(t)
	c := testClient(t, b)
	ctx := context.Background()
	if err := c.CreateTopic(ctx, "idem-acks", 1); err != nil {
		t.Fatal(err)
	}
	bad := client.NewProducer(c, client.ProducerConfig{
		Topic: "idem-acks", Acks: 1, BatchSize: 1, Idempotent: true,
	})
	if err := bad.Send(ctx, nil, []byte("v")); err == nil {
		t.Fatal("idempotent producer with acks=1 unexpectedly succeeded")
	}

	good := client.NewProducer(c, client.ProducerConfig{
		Topic: "idem-acks", Acks: -1, BatchSize: 10, Idempotent: true,
	})
	for i := 0; i < 25; i++ {
		if err := good.Send(ctx, nil, []byte("v")); err != nil {
			t.Fatalf("send %d: %v", i, err)
		}
	}
	if err := good.Flush(ctx); err != nil {
		t.Fatalf("flush: %v", err)
	}
	latest, err := c.ListOffsets(ctx, "idem-acks", []int32{0}, -1)
	if err != nil {
		t.Fatal(err)
	}
	if latest[0] != 25 {
		t.Fatalf("stored %d records, want 25", latest[0])
	}
}

// TestConcurrentProduceSync exercises shared producer state from several
// goroutines. Run under -race, it guards the partitioner cursor and the
// idempotent identity snapshot.
func TestConcurrentProduceSync(t *testing.T) {
	b := testBroker(t)
	c := testClient(t, b)
	ctx := context.Background()
	if err := c.CreateTopic(ctx, "concurrent", 4); err != nil {
		t.Fatal(err)
	}
	p := client.NewProducer(c, client.ProducerConfig{
		Topic: "concurrent", Acks: 1, BatchSize: 100, Partitioner: "roundrobin", MaxBatchBytes: 4 << 20,
	})
	const goroutines, per = 8, 50
	var wg sync.WaitGroup
	errs := make(chan error, goroutines)
	for i := 0; i < goroutines; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < per; j++ {
				if _, err := p.ProduceSync(ctx, nil, []byte("value")); err != nil {
					errs <- err
					return
				}
			}
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatalf("produce: %v", err)
	}
	parts, err := c.TopicPartitions(ctx, "concurrent")
	if err != nil {
		t.Fatal(err)
	}
	latest, err := c.ListOffsets(ctx, "concurrent", parts, -1)
	if err != nil {
		t.Fatal(err)
	}
	var stored int64
	for _, off := range latest {
		stored += off
	}
	if stored != goroutines*per {
		t.Fatalf("stored %d records, want %d", stored, goroutines*per)
	}
}
