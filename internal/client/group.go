package client

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"sync"
	"time"

	"github.com/Sifr-Dev/Flux/internal/protocol"
)

// GroupConsumerConfig configures a consumer-group member.
type GroupConsumerConfig struct {
	GroupID           string
	Topics            []string
	ClientID          string
	SessionTimeout    time.Duration
	RebalanceTimeout  time.Duration
	HeartbeatInterval time.Duration
	// StartFrom is used when the group has no committed offset: -1 latest,
	// -2 earliest, or a millisecond timestamp.
	StartFrom int64
	Assignor  string // "range" (default) or "sticky"
	MaxWait   time.Duration
	MaxBytes  int32
}

// DefaultGroupConsumerConfig returns group consumer defaults.
func DefaultGroupConsumerConfig(group string, topics ...string) GroupConsumerConfig {
	return GroupConsumerConfig{
		GroupID:           group,
		Topics:            topics,
		ClientID:          "flux-consumer",
		SessionTimeout:    10 * time.Second,
		RebalanceTimeout:  30 * time.Second,
		HeartbeatInterval: 3 * time.Second,
		StartFrom:         -1,
		Assignor:          "range",
		MaxWait:           500 * time.Millisecond,
		MaxBytes:          8 << 20,
	}
}

// GroupConsumer is an eager consumer-group member. It joins, receives an
// assignment from the elected leader, heartbeats, fetches and commits.
type GroupConsumer struct {
	c   *Client
	cfg GroupConsumerConfig

	mu            sync.Mutex
	memberID      string
	generation    int32
	assignment    map[string][]int32
	prev          map[string][]int32
	offsets       map[string]map[int32]int64
	needRebalance bool
	resetMember   bool
	closed        bool

	joinMu sync.Mutex

	hbStop      chan struct{}
	hbWG        sync.WaitGroup
	rebalanceCh chan struct{}
}

// NewGroupConsumer creates a member but does not join yet.
func NewGroupConsumer(c *Client, cfg GroupConsumerConfig) *GroupConsumer {
	if cfg.GroupID == "" {
		cfg.GroupID = "flux-group"
	}
	if cfg.ClientID == "" {
		cfg.ClientID = "flux-consumer"
	}
	if cfg.SessionTimeout <= 0 {
		cfg.SessionTimeout = 10 * time.Second
	}
	if cfg.RebalanceTimeout <= 0 {
		cfg.RebalanceTimeout = 30 * time.Second
	}
	if cfg.HeartbeatInterval <= 0 {
		cfg.HeartbeatInterval = cfg.SessionTimeout / 3
	}
	if cfg.Assignor == "" {
		cfg.Assignor = "range"
	}
	if cfg.MaxWait <= 0 {
		cfg.MaxWait = 500 * time.Millisecond
	}
	if cfg.MaxBytes <= 0 {
		cfg.MaxBytes = 8 << 20
	}
	return &GroupConsumer{
		c:           c,
		cfg:         cfg,
		assignment:  make(map[string][]int32),
		prev:        make(map[string][]int32),
		offsets:     make(map[string]map[int32]int64),
		rebalanceCh: make(chan struct{}, 1),
	}
}

// MemberID returns the assigned member id.
func (g *GroupConsumer) MemberID() string {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.memberID
}

// Generation returns the current generation id.
func (g *GroupConsumer) Generation() int32 {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.generation
}

// Assignment returns a copy of the current assignment.
func (g *GroupConsumer) Assignment() map[string][]int32 {
	g.mu.Lock()
	defer g.mu.Unlock()
	out := make(map[string][]int32, len(g.assignment))
	for t, ps := range g.assignment {
		out[t] = append([]int32(nil), ps...)
	}
	return out
}

// Start joins the group and begins heartbeating.
func (g *GroupConsumer) Start(ctx context.Context) error {
	if err := g.rebalance(ctx); err != nil {
		return err
	}
	g.hbStop = make(chan struct{})
	g.hbWG.Add(2)
	go g.heartbeatLoop()
	go g.rebalanceLoop()
	return nil
}

// Poll fetches messages, transparently rejoining when the coordinator requests
// a rebalance.
func (g *GroupConsumer) Poll(ctx context.Context, maxMessages int) ([]Message, error) {
	if maxMessages <= 0 {
		maxMessages = 500
	}
	deadline := time.Now().Add(g.cfg.MaxWait)
	for {
		g.mu.Lock()
		rebalance := g.needRebalance
		closed := g.closed
		assignment := cloneAssignment(g.assignment)
		offsets := g.snapshotOffsetsLocked()
		g.mu.Unlock()
		if closed {
			return nil, errors.New("group consumer: closed")
		}
		if rebalance {
			// The background rebalance worker normally resolves this. Give it
			// a moment before joining from the polling goroutine.
			select {
			case <-time.After(100 * time.Millisecond):
			case <-ctx.Done():
				return nil, ctx.Err()
			}
			g.mu.Lock()
			still := g.needRebalance
			g.mu.Unlock()
			if still {
				if err := g.rebalance(ctx); err != nil {
					return nil, err
				}
			}
			continue
		}
		if len(assignment) == 0 || len(offsets) == 0 {
			if time.Now().After(deadline) {
				return nil, nil
			}
			select {
			case <-time.After(50 * time.Millisecond):
				continue
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		}

		var out []Message
		progressed := false
		for topic, parts := range assignment {
			if len(out) >= maxMessages {
				break
			}
			topicOffsets := make(map[int32]int64, len(parts))
			for _, p := range parts {
				topicOffsets[p] = offsets[topic][p]
			}
			res, err := g.c.Fetch(ctx, topic, topicOffsets, g.cfg.MaxWait, g.cfg.MaxBytes)
			if err != nil {
				return out, err
			}
			if len(res.Messages) > 0 {
				progressed = true
			}
			g.mu.Lock()
			for part, code := range res.Errors {
				if code == protocol.ErrOffsetOutOfRange {
					// Retention removed the offset or it was never valid;
					// reset to the configured start.
					if g.offsets[topic] == nil {
						g.offsets[topic] = make(map[int32]int64)
					}
					g.offsets[topic][part] = g.cfg.StartFrom
					g.needRebalance = true
				}
			}
			g.mu.Unlock()
			out = append(out, res.Messages...)
		}
		// Only advance offsets for records actually handed to the caller.
		// Anything fetched but not returned is fetched again next time.
		if len(out) > maxMessages {
			out = out[:maxMessages]
		}
		if len(out) > 0 {
			g.mu.Lock()
			for _, m := range out {
				if g.offsets[m.Topic] == nil {
					g.offsets[m.Topic] = make(map[int32]int64)
				}
				if m.Offset+1 > g.offsets[m.Topic][m.Partition] {
					g.offsets[m.Topic][m.Partition] = m.Offset + 1
				}
			}
			g.mu.Unlock()
			return out, nil
		}
		if progressed {
			return out, nil
		}
		if time.Now().After(deadline) {
			return nil, nil
		}
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		default:
		}
	}
}

// Commit stores the current fetch positions for the group.
func (g *GroupConsumer) Commit(ctx context.Context) error {
	g.mu.Lock()
	offsets := g.snapshotOffsetsLocked()
	gen := g.generation
	member := g.memberID
	closed := g.closed
	g.mu.Unlock()
	if closed {
		return nil
	}
	if len(offsets) == 0 {
		return nil
	}
	ver := g.c.version(protocol.APIOffsetCommit)
	if ver > 2 {
		ver = 2
	}
	topics := make([]protocol.OffsetCommitTopic, 0, len(offsets))
	for topic, parts := range offsets {
		t := protocol.OffsetCommitTopic{Name: topic}
		for part, off := range parts {
			if off < 0 {
				continue
			}
			t.Partitions = append(t.Partitions, protocol.OffsetCommitPartition{Partition: part, Offset: off})
		}
		topics = append(topics, t)
	}
	req := protocol.OffsetCommitRequest{GroupID: g.cfg.GroupID, Generation: gen, MemberID: member, RetentionTimeMs: -1, Topics: topics}
	var resp protocol.OffsetCommitResponse
	err := g.c.doCtx(ctx, protocol.APIOffsetCommit, ver, func(e *protocol.Encoder) {
		req.Encode(e, ver)
	}, func(d *protocol.Decoder) error {
		return resp.Decode(d, ver)
	})
	if err != nil {
		return err
	}
	for _, t := range resp.Topics {
		for _, p := range t.Partitions {
			switch p.ErrorCode {
			case protocol.ErrNone, protocol.ErrUnknownMemberID, protocol.ErrIllegalGeneration, protocol.ErrRebalanceInProgress:
				if p.ErrorCode != protocol.ErrNone {
					g.flagRebalance(p.ErrorCode == protocol.ErrUnknownMemberID)
				}
			default:
				return fmt.Errorf("commit %s/%d: %w", t.Name, p.Partition, p.ErrorCode)
			}
		}
	}
	return nil
}

// Close leaves the group and stops heartbeating.
func (g *GroupConsumer) Close(ctx context.Context) error {
	g.mu.Lock()
	if g.closed {
		g.mu.Unlock()
		return nil
	}
	g.closed = true
	member := g.memberID
	g.mu.Unlock()

	if g.hbStop != nil {
		close(g.hbStop)
		g.hbWG.Wait()
	}
	if member == "" {
		return nil
	}
	ver := g.c.version(protocol.APILeaveGroup)
	if ver > 1 {
		ver = 1
	}
	req := protocol.LeaveGroupRequest{GroupID: g.cfg.GroupID, MemberID: member}
	var resp protocol.LeaveGroupResponse
	err := g.c.doCtx(ctx, protocol.APILeaveGroup, ver, func(e *protocol.Encoder) {
		req.Encode(e, ver)
	}, func(d *protocol.Decoder) error {
		return resp.Decode(d, ver)
	})
	if err != nil {
		return err
	}
	if resp.ErrorCode != protocol.ErrNone && resp.ErrorCode != protocol.ErrUnknownMemberID {
		return resp.ErrorCode
	}
	return nil
}

func (g *GroupConsumer) flagRebalance(reset bool) {
	g.mu.Lock()
	g.needRebalance = true
	if reset {
		g.memberID = ""
		g.generation = 0
	}
	g.mu.Unlock()
	select {
	case g.rebalanceCh <- struct{}{}:
	default:
	}
}

func (g *GroupConsumer) rebalanceLoop() {
	defer g.hbWG.Done()
	for {
		select {
		case <-g.rebalanceCh:
			_ = g.rebalance(context.Background())
		case <-g.hbStop:
			return
		}
	}
}

func (g *GroupConsumer) heartbeatLoop() {
	defer g.hbWG.Done()
	t := time.NewTicker(g.cfg.HeartbeatInterval)
	defer t.Stop()
	for {
		select {
		case <-t.C:
			g.mu.Lock()
			member := g.memberID
			gen := g.generation
			closed := g.closed
			g.mu.Unlock()
			if closed || member == "" {
				continue
			}
			ver := g.c.version(protocol.APIHeartbeat)
			if ver > 1 {
				ver = 1
			}
			req := protocol.HeartbeatRequest{GroupID: g.cfg.GroupID, Generation: gen, MemberID: member}
			var resp protocol.HeartbeatResponse
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			err := g.c.doCtx(ctx, protocol.APIHeartbeat, ver, func(e *protocol.Encoder) {
				req.Encode(e, ver)
			}, func(d *protocol.Decoder) error {
				return resp.Decode(d, ver)
			})
			cancel()
			if err != nil {
				continue
			}
			g.mu.Lock()
			stale := g.generation != gen || g.memberID != member
			g.mu.Unlock()
			if stale {
				continue
			}
			switch resp.ErrorCode {
			case protocol.ErrNone:
			case protocol.ErrRebalanceInProgress:
				g.flagRebalance(false)
			case protocol.ErrUnknownMemberID:
				g.flagRebalance(true)
			case protocol.ErrIllegalGeneration:
				g.flagRebalance(true)
			}
		case <-g.hbStop:
			return
		}
	}
}

// rebalance performs one join/sync cycle and resolves offsets.
func (g *GroupConsumer) rebalance(ctx context.Context) error {
	g.joinMu.Lock()
	defer g.joinMu.Unlock()

	// Another goroutine may have completed the rebalance while we waited for
	// the join lock.
	g.mu.Lock()
	needs := g.needRebalance || g.memberID == ""
	g.mu.Unlock()
	if !needs {
		return nil
	}

	for attempt := 0; attempt < 10; attempt++ {
		g.mu.Lock()
		member := g.memberID
		prev := cloneAssignment(g.prev)
		g.mu.Unlock()

		sub := encodeSubscription(g.cfg.Topics, prev)
		protocolName := g.cfg.Assignor
		if protocolName == "" {
			protocolName = "range"
		}
		req := protocol.JoinGroupRequest{
			GroupID:            g.cfg.GroupID,
			SessionTimeoutMs:   int32(g.cfg.SessionTimeout / time.Millisecond),
			RebalanceTimeoutMs: int32(g.cfg.RebalanceTimeout / time.Millisecond),
			MemberID:           member,
			ProtocolType:       "consumer",
			Protocols:          []protocol.GroupProtocol{{Name: protocolName, Metadata: sub}},
		}
		if err := g.findCoordinator(ctx); err != nil {
			return err
		}
		ver := g.c.version(protocol.APIJoinGroup)
		if ver > 2 {
			ver = 2
		}
		var jr protocol.JoinGroupResponse
		err := g.c.doCtx(ctx, protocol.APIJoinGroup, ver, func(e *protocol.Encoder) {
			req.Encode(e, ver)
		}, func(d *protocol.Decoder) error {
			return jr.Decode(d, ver)
		})
		if err != nil {
			return err
		}
		switch jr.ErrorCode {
		case protocol.ErrNone:
		case protocol.ErrUnknownMemberID:
			g.mu.Lock()
			g.memberID = ""
			g.mu.Unlock()
			continue
		case protocol.ErrMemberIDRequired:
			g.mu.Lock()
			g.memberID = jr.MemberID
			g.mu.Unlock()
			continue
		case protocol.ErrRebalanceInProgress:
			time.Sleep(100 * time.Millisecond)
			continue
		default:
			return fmt.Errorf("join group: %w", jr.ErrorCode)
		}
		g.mu.Lock()
		g.memberID = jr.MemberID
		g.generation = jr.GenerationID
		g.mu.Unlock()

		// The leader computes assignments for every member.
		syncReq := protocol.SyncGroupRequest{GroupID: g.cfg.GroupID, Generation: jr.GenerationID, MemberID: jr.MemberID}
		if jr.Leader == jr.MemberID {
			assignments, err := g.assignPartitions(ctx, jr.Members)
			if err != nil {
				return err
			}
			for id, a := range assignments {
				syncReq.Assignments = append(syncReq.Assignments, protocol.SyncAssignment{MemberID: id, Assignment: a})
			}
		}
		sver := g.c.version(protocol.APISyncGroup)
		if sver > 1 {
			sver = 1
		}
		var sr protocol.SyncGroupResponse
		err = g.c.doCtx(ctx, protocol.APISyncGroup, sver, func(e *protocol.Encoder) {
			syncReq.Encode(e, sver)
		}, func(d *protocol.Decoder) error {
			return sr.Decode(d, sver)
		})
		if err != nil {
			return err
		}
		switch sr.ErrorCode {
		case protocol.ErrNone:
		case protocol.ErrRebalanceInProgress:
			time.Sleep(100 * time.Millisecond)
			continue
		case protocol.ErrUnknownMemberID:
			g.mu.Lock()
			g.memberID = ""
			g.mu.Unlock()
			continue
		case protocol.ErrIllegalGeneration:
			g.mu.Lock()
			g.generation = 0
			g.mu.Unlock()
			continue
		default:
			return fmt.Errorf("sync group: %w", sr.ErrorCode)
		}
		assignment := decodeAssignment(sr.Assignment)
		if assignment == nil {
			assignment = make(map[string][]int32)
		}
		if err := g.applyAssignment(ctx, assignment); err != nil {
			return err
		}
		return nil
	}
	return errors.New("group consumer: rebalance did not converge")
}

// assignPartitions decodes member subscriptions and runs the configured
// assignor. It only runs on the elected leader.
func (g *GroupConsumer) assignPartitions(ctx context.Context, members []protocol.JoinGroupMember) (map[string][]byte, error) {
	infos := make([]memberInfo, 0, len(members))
	for _, m := range members {
		topics, prev, err := decodeSubscription(m.Metadata)
		if err != nil {
			topics = nil
		}
		infos = append(infos, memberInfo{id: m.MemberID, topics: topics, prev: prev})
	}
	// Partition counts for every subscribed topic.
	counts := make(map[string]int32)
	for _, m := range infos {
		for _, t := range m.topics {
			if _, ok := counts[t]; ok {
				continue
			}
			parts, err := g.c.TopicPartitions(ctx, t)
			if err != nil {
				return nil, err
			}
			if len(parts) == 0 {
				counts[t] = 0
				continue
			}
			counts[t] = parts[len(parts)-1] + 1
		}
	}
	var result map[string]map[string][]int32
	if g.cfg.Assignor == "sticky" {
		result = stickyAssign(infos, counts)
	} else {
		result = rangeAssign(infos, counts)
	}
	out := make(map[string][]byte, len(infos))
	for _, m := range infos {
		out[m.id] = encodeAssignment(result[m.id])
	}
	return out, nil
}

func (g *GroupConsumer) applyAssignment(ctx context.Context, assignment map[string][]int32) error {
	g.mu.Lock()
	old := cloneAssignment(g.assignment)
	g.assignment = assignment
	g.prev = assignment
	if g.offsets == nil {
		g.offsets = make(map[string]map[int32]int64)
	}
	for topic, parts := range assignment {
		if g.offsets[topic] == nil {
			g.offsets[topic] = make(map[int32]int64)
		}
		for _, p := range parts {
			if _, ok := g.offsets[topic][p]; ok {
				continue
			}
			g.offsets[topic][p] = g.cfg.StartFrom
		}
	}
	// Drop offsets for partitions we no longer own.
	for topic, parts := range old {
		for _, p := range parts {
			if !contains(assignment[topic], p) {
				delete(g.offsets[topic], p)
			}
		}
	}
	g.needRebalance = false
	snapshot := cloneAssignment(assignment)
	g.mu.Unlock()

	// Resolve committed offsets for every assigned partition.
	for topic, parts := range snapshot {
		committed, err := g.c.CommittedOffset(ctx, g.cfg.GroupID, topic, parts)
		if err != nil {
			return err
		}
		var unresolved []int32
		for _, p := range parts {
			if off, ok := committed[p]; ok && off >= 0 {
				g.mu.Lock()
				g.offsets[topic][p] = off
				g.mu.Unlock()
			} else {
				unresolved = append(unresolved, p)
			}
		}
		if len(unresolved) == 0 {
			continue
		}
		start := g.cfg.StartFrom
		if start >= 0 {
			// Timestamp-based start.
			offs, err := g.c.ListOffsets(ctx, topic, unresolved, start)
			if err != nil {
				return err
			}
			g.mu.Lock()
			for p, off := range offs {
				if off >= 0 {
					g.offsets[topic][p] = off
				}
			}
			g.mu.Unlock()
			continue
		}
		offs, err := g.c.ListOffsets(ctx, topic, unresolved, start)
		if err != nil {
			return err
		}
		g.mu.Lock()
		for p, off := range offs {
			g.offsets[topic][p] = off
		}
		g.mu.Unlock()
	}
	return nil
}

func (g *GroupConsumer) snapshotOffsetsLocked() map[string]map[int32]int64 {
	out := make(map[string]map[int32]int64, len(g.offsets))
	for t, parts := range g.offsets {
		m := make(map[int32]int64, len(parts))
		for p, o := range parts {
			m[p] = o
		}
		out[t] = m
	}
	return out
}

func (g *GroupConsumer) findCoordinator(ctx context.Context) error {
	ver := g.c.version(protocol.APIFindCoordinator)
	if ver > 1 {
		ver = 1
	}
	req := protocol.FindCoordinatorRequest{Key: g.cfg.GroupID}
	var resp protocol.FindCoordinatorResponse
	err := g.c.doCtx(ctx, protocol.APIFindCoordinator, ver, func(e *protocol.Encoder) {
		req.Encode(e, ver)
	}, func(d *protocol.Decoder) error {
		return resp.Decode(d, ver)
	})
	if err != nil {
		return err
	}
	if resp.ErrorCode != protocol.ErrNone {
		return fmt.Errorf("find coordinator: %w", resp.ErrorCode)
	}
	return nil
}

func cloneAssignment(in map[string][]int32) map[string][]int32 {
	out := make(map[string][]int32, len(in))
	for t, ps := range in {
		out[t] = append([]int32(nil), ps...)
	}
	return out
}

func contains(ps []int32, p int32) bool {
	for _, x := range ps {
		if x == p {
			return true
		}
	}
	return false
}

// ---------------------------------------------------------------------------
// ConsumerProtocol subscription / assignment encoding
// ---------------------------------------------------------------------------

// encodeSubscription builds a standard ConsumerProtocolSubscription. The
// user_data extension carries the member's previous assignment so the custom
// "sticky" assignor can preserve ownership; other clients ignore it.
func encodeSubscription(topics []string, prev map[string][]int32) []byte {
	e := protocol.NewEncoder()
	e.Int16(0)
	e.ArrayLen(len(topics))
	for _, t := range topics {
		e.String(t)
	}
	ud := protocol.NewEncoder()
	ud.Int16(0)
	ud.ArrayLen(len(prev))
	tnames := make([]string, 0, len(prev))
	for t := range prev {
		tnames = append(tnames, t)
	}
	sort.Strings(tnames)
	for _, t := range tnames {
		ud.String(t)
		ud.ArrayLen(len(prev[t]))
		for _, p := range prev[t] {
			ud.Int32(p)
		}
	}
	e.Bytes(ud.Data())
	return e.Data()
}

func decodeSubscription(b []byte) ([]string, map[string][]int32, error) {
	d := protocol.NewDecoder(b)
	_ = d.Int16()
	n := d.ArrayLen()
	if n < 0 {
		return nil, nil, errors.New("client: null topics array in subscription metadata")
	}
	topics := make([]string, 0, n)
	for i := 0; i < n; i++ {
		topics = append(topics, d.String())
	}
	ud := d.Bytes()
	if err := d.Err(); err != nil {
		return nil, nil, err
	}
	prev := make(map[string][]int32)
	if len(ud) > 0 {
		du := protocol.NewDecoder(ud)
		_ = du.Int16()
		nt := du.ArrayLen()
		for i := 0; i < nt; i++ {
			t := du.String()
			np := du.ArrayLen()
			var parts []int32
			for j := 0; j < np; j++ {
				parts = append(parts, du.Int32())
			}
			prev[t] = parts
		}
		if du.Err() != nil {
			prev = make(map[string][]int32)
		}
	}
	return topics, prev, nil
}

func encodeAssignment(assignment map[string][]int32) []byte {
	e := protocol.NewEncoder()
	e.Int16(0)
	names := make([]string, 0, len(assignment))
	for t := range assignment {
		if len(assignment[t]) > 0 {
			names = append(names, t)
		}
	}
	sort.Strings(names)
	e.ArrayLen(len(names))
	for _, t := range names {
		e.String(t)
		ps := append([]int32(nil), assignment[t]...)
		sort.Slice(ps, func(i, j int) bool { return ps[i] < ps[j] })
		e.ArrayLen(len(ps))
		for _, p := range ps {
			e.Int32(p)
		}
	}
	e.Bytes([]byte{})
	return e.Data()
}

func decodeAssignment(b []byte) map[string][]int32 {
	if len(b) == 0 {
		return nil
	}
	d := protocol.NewDecoder(b)
	_ = d.Int16()
	n := d.ArrayLen()
	if n <= 0 {
		return nil
	}
	out := make(map[string][]int32)
	for i := 0; i < n; i++ {
		t := d.String()
		np := d.ArrayLen()
		var parts []int32
		for j := 0; j < np; j++ {
			parts = append(parts, d.Int32())
		}
		out[t] = parts
	}
	if d.Err() != nil {
		return nil
	}
	return out
}

// ---------------------------------------------------------------------------
// Assignors
// ---------------------------------------------------------------------------

type memberInfo struct {
	id     string
	topics []string
	prev   map[string][]int32
}

// rangeAssign implements Kafka's range assignor: for each topic, eligible
// members are sorted and partitions are split into contiguous ranges.
func rangeAssign(members []memberInfo, counts map[string]int32) map[string]map[string][]int32 {
	out := make(map[string]map[string][]int32, len(members))
	for _, m := range members {
		out[m.id] = make(map[string][]int32)
	}
	topics := make([]string, 0, len(counts))
	for t := range counts {
		topics = append(topics, t)
	}
	sort.Strings(topics)
	for _, t := range topics {
		n := int(counts[t])
		if n == 0 {
			continue
		}
		var eligible []string
		for _, m := range members {
			for _, mt := range m.topics {
				if mt == t {
					eligible = append(eligible, m.id)
					break
				}
			}
		}
		sort.Strings(eligible)
		if len(eligible) == 0 {
			continue
		}
		base := n / len(eligible)
		extra := n % len(eligible)
		next := 0
		for i, id := range eligible {
			cnt := base
			if i < extra {
				cnt++
			}
			for j := 0; j < cnt; j++ {
				out[id][t] = append(out[id][t], int32(next))
				next++
			}
		}
	}
	return out
}

// stickyAssign is a deterministic sticky-ish assignor. It first keeps previous
// ownership for members that are still subscribed, then fills unassigned
// partitions onto the least-loaded eligible member. It is not Kafka's
// StickyAssignor algorithm and does not claim to minimise movement optimally.
func stickyAssign(members []memberInfo, counts map[string]int32) map[string]map[string][]int32 {
	out := make(map[string]map[string][]int32, len(members))
	byID := make(map[string]memberInfo, len(members))
	for _, m := range members {
		out[m.id] = make(map[string][]int32)
		byID[m.id] = m
	}
	assigned := make(map[string]map[int32]bool)
	for t := range counts {
		assigned[t] = make(map[int32]bool)
	}
	// Preserve previous ownership when exactly one subscribed member claims it.
	for _, m := range members {
		for t, ps := range m.prev {
			if _, ok := counts[t]; !ok {
				continue
			}
			for _, p := range ps {
				if p < 0 || p >= counts[t] || assigned[t][p] {
					continue
				}
				assigned[t][p] = true
				out[m.id][t] = append(out[m.id][t], p)
			}
		}
	}
	topics := make([]string, 0, len(counts))
	for t := range counts {
		topics = append(topics, t)
	}
	sort.Strings(topics)
	for _, t := range topics {
		n := int(counts[t])
		var eligible []string
		for _, m := range members {
			for _, mt := range m.topics {
				if mt == t {
					eligible = append(eligible, m.id)
					break
				}
			}
		}
		sort.Strings(eligible)
		if len(eligible) == 0 {
			continue
		}
		for p := 0; p < n; p++ {
			if assigned[t][int32(p)] {
				continue
			}
			best := eligible[0]
			bestCount := 1 << 30
			for _, id := range eligible {
				c := 0
				for _, ps := range out[id] {
					c += len(ps)
				}
				if c < bestCount {
					bestCount = c
					best = id
				}
			}
			out[best][t] = append(out[best][t], int32(p))
			assigned[t][int32(p)] = true
		}
	}
	for _, ps := range out {
		for t := range ps {
			sort.Slice(ps[t], func(i, j int) bool { return ps[t][i] < ps[t][j] })
		}
	}
	return out
}
