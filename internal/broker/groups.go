package broker

import (
	"fmt"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Sifr-Dev/Flux/internal/protocol"
)

// Coordinator implements the server side of Kafka's classic consumer-group
// protocol: join, sync, heartbeat, leave, generation fencing and committed
// offsets. Assignments are computed by the elected client leader; the broker
// validates generations and relays assignment bytes.
type Coordinator struct {
	cfg     GroupConfig
	offsets *OffsetStore
	logf    func(string, ...any)

	mu     sync.Mutex
	groups map[string]*group

	stop chan struct{}
	wg   sync.WaitGroup
	seq  atomic.Uint64
}

type groupState string

const (
	stateEmpty      groupState = "Empty"
	statePreparing  groupState = "PreparingRebalance"
	stateCompleting groupState = "CompletingRebalance"
	stateStable     groupState = "Stable"
	stateDead       groupState = "Dead"
)

type member struct {
	id            string
	clientID      string
	clientHost    string
	session       time.Duration
	rebalance     time.Duration
	protocols     []protocol.GroupProtocol
	assignment    []byte
	lastSeen      time.Time
	joinRebalance int64
}

type group struct {
	mu   sync.Mutex
	cond *sync.Cond

	id           string
	state        groupState
	generation   int32
	protocolType string
	protocol     string
	leader       string
	members      map[string]*member
	rebalanceID  int64
	deadline     time.Time
	syncDeadline time.Time
	assignments  map[string][]byte
	initial      bool
	initialUntil time.Time
}

// NewCoordinator creates a coordinator backed by the offset store. Zero
// values in cfg fall back to DefaultGroupConfig field by field, so a caller
// can override just one timeout.
func NewCoordinator(cfg GroupConfig, offsets *OffsetStore, logf func(string, ...any)) *Coordinator {
	if logf == nil {
		logf = func(string, ...any) {}
	}
	d := DefaultGroupConfig()
	if cfg.MinSessionTimeout <= 0 {
		cfg.MinSessionTimeout = d.MinSessionTimeout
	}
	if cfg.MaxSessionTimeout < cfg.MinSessionTimeout {
		cfg.MaxSessionTimeout = d.MaxSessionTimeout
		if cfg.MaxSessionTimeout < cfg.MinSessionTimeout {
			cfg.MaxSessionTimeout = cfg.MinSessionTimeout
		}
	}
	if cfg.DefaultRebalanceTimeout <= 0 {
		cfg.DefaultRebalanceTimeout = d.DefaultRebalanceTimeout
	}
	if cfg.ReapInterval <= 0 {
		cfg.ReapInterval = d.ReapInterval
	}
	if cfg.InitialRebalanceDelay <= 0 {
		cfg.InitialRebalanceDelay = d.InitialRebalanceDelay
	}
	return &Coordinator{cfg: cfg, offsets: offsets, logf: logf, groups: make(map[string]*group), stop: make(chan struct{})}
}

// Start runs the expiry reaper.
func (c *Coordinator) Start() {
	c.wg.Add(1)
	go c.reapLoop()
}

// Close stops the reaper.
func (c *Coordinator) Close() {
	select {
	case <-c.stop:
		return
	default:
	}
	close(c.stop)
	c.wg.Wait()
}

func (c *Coordinator) reapLoop() {
	defer c.wg.Done()
	t := time.NewTicker(c.cfg.ReapInterval)
	defer t.Stop()
	for {
		select {
		case <-t.C:
			c.reap()
		case <-c.stop:
			return
		}
	}
}

func (c *Coordinator) get(id string) *group {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.groups[id]
}

func (c *Coordinator) getOrCreate(id, protocolType string) *group {
	c.mu.Lock()
	defer c.mu.Unlock()
	if g, ok := c.groups[id]; ok {
		return g
	}
	g := &group{
		id:           id,
		state:        stateEmpty,
		protocolType: protocolType,
		members:      make(map[string]*member),
		assignments:  make(map[string][]byte),
	}
	g.cond = sync.NewCond(&g.mu)
	c.groups[id] = g
	return g
}

func (c *Coordinator) newMemberID(clientID string) string {
	if clientID == "" {
		clientID = "member"
	}
	return fmt.Sprintf("%s-%d-%d", clientID, time.Now().UnixNano(), c.seq.Add(1))
}

func validateGroupID(id string) protocol.ErrorCode {
	if id == "" || len(id) > 255 {
		return protocol.ErrInvalidGroupID
	}
	return protocol.ErrNone
}

// JoinGroupResult is the coordinator's reply.
type JoinGroupResult struct {
	Response protocol.JoinGroupResponse
	Error    protocol.ErrorCode
}

// Join handles a JoinGroup request, blocking until the rebalance completes or
// the rebalance timeout expires.
func (c *Coordinator) Join(req protocol.JoinGroupRequest, clientID, host string) JoinGroupResult {
	if code := validateGroupID(req.GroupID); code != protocol.ErrNone {
		return JoinGroupResult{Error: code}
	}
	session := time.Duration(req.SessionTimeoutMs) * time.Millisecond
	if session < c.cfg.MinSessionTimeout || session > c.cfg.MaxSessionTimeout {
		return JoinGroupResult{Error: protocol.ErrInvalidSessionTimeout}
	}
	rebalance := time.Duration(req.RebalanceTimeoutMs) * time.Millisecond
	if rebalance <= 0 {
		rebalance = c.cfg.DefaultRebalanceTimeout
	}
	if rebalance < session {
		rebalance = session
	}
	if req.ProtocolType == "" {
		return JoinGroupResult{Error: protocol.ErrInconsistentGroupProtocol}
	}
	if len(req.Protocols) == 0 {
		return JoinGroupResult{Error: protocol.ErrInconsistentGroupProtocol}
	}

	g := c.getOrCreate(req.GroupID, req.ProtocolType)
	g.mu.Lock()
	defer g.mu.Unlock()

	if g.protocolType == "" {
		g.protocolType = req.ProtocolType
	} else if g.protocolType != req.ProtocolType {
		return JoinGroupResult{Error: protocol.ErrInconsistentGroupProtocol}
	}

	memberID := req.MemberID
	if memberID == "" {
		memberID = c.newMemberID(clientID)
	} else if _, ok := g.members[memberID]; !ok {
		return JoinGroupResult{Error: protocol.ErrUnknownMemberID}
	}

	proto, code := chooseProtocol(g.members, req.Protocols)
	if code != protocol.ErrNone {
		return JoinGroupResult{Error: code}
	}

	m, exists := g.members[memberID]
	if !exists {
		m = &member{id: memberID}
		g.members[memberID] = m
	}
	m.clientID = clientID
	m.clientHost = host
	m.session = session
	m.rebalance = rebalance
	m.protocols = req.Protocols
	m.lastSeen = time.Now()

	// A join always (re)starts a rebalance unless this member is already part
	// of the in-flight one.
	if g.state == statePreparing {
		m.joinRebalance = g.rebalanceID
	} else {
		c.startRebalanceLocked(g, memberID, proto)
	}
	c.maybeCompleteLocked(g)

	rid := g.rebalanceID
	for g.rebalanceID == rid && g.state == statePreparing {
		if _, ok := g.members[memberID]; !ok {
			return JoinGroupResult{Error: protocol.ErrUnknownMemberID}
		}
		if !g.deadline.IsZero() && time.Now().After(g.deadline) {
			c.completeRebalanceLocked(g)
			break
		}
		g.cond.Wait()
	}
	if _, ok := g.members[memberID]; !ok {
		return JoinGroupResult{Error: protocol.ErrUnknownMemberID}
	}
	if g.state == stateDead {
		return JoinGroupResult{Error: protocol.ErrUnknownMemberID}
	}

	resp := protocol.JoinGroupResponse{
		GenerationID: g.generation,
		ProtocolName: g.protocol,
		Leader:       g.leader,
		MemberID:     memberID,
	}
	if g.leader == memberID {
		ids := make([]string, 0, len(g.members))
		for id := range g.members {
			ids = append(ids, id)
		}
		sort.Strings(ids)
		for _, id := range ids {
			mm := g.members[id]
			resp.Members = append(resp.Members, protocol.JoinGroupMember{
				MemberID: id,
				Metadata: metadataFor(mm, g.protocol),
			})
		}
	}
	return JoinGroupResult{Response: resp}
}

func chooseProtocol(members map[string]*member, joining []protocol.GroupProtocol) (string, protocol.ErrorCode) {
	all := make([]*member, 0, len(members)+1)
	for _, m := range members {
		all = append(all, m)
	}
	// Preference follows the joining member's order; for existing members we
	// require the protocol to be supported by everyone.
	for _, p := range joining {
		ok := true
		for _, m := range all {
			if !memberSupports(m, p.Name) {
				ok = false
				break
			}
		}
		if ok {
			return p.Name, protocol.ErrNone
		}
	}
	return "", protocol.ErrInconsistentGroupProtocol
}

func memberSupports(m *member, name string) bool {
	for _, p := range m.protocols {
		if p.Name == name {
			return true
		}
	}
	return false
}

func metadataFor(m *member, protocol string) []byte {
	for _, p := range m.protocols {
		if p.Name == protocol {
			return p.Metadata
		}
	}
	return nil
}

func (c *Coordinator) startRebalanceLocked(g *group, initiator, proto string) {
	wasEmpty := g.state == stateEmpty
	g.rebalanceID++
	g.state = statePreparing
	if proto != "" {
		g.protocol = proto
	}
	g.assignments = make(map[string][]byte)
	for _, m := range g.members {
		m.joinRebalance = 0
		m.assignment = nil
	}
	if m, ok := g.members[initiator]; ok {
		m.joinRebalance = g.rebalanceID
	}
	if _, ok := g.members[g.leader]; !ok {
		g.leader = firstMember(g.members)
	}
	if g.leader == "" {
		g.leader = firstMember(g.members)
	}
	g.deadline = time.Now().Add(maxRebalance(g.members, c.cfg.DefaultRebalanceTimeout))
	g.initial = wasEmpty && len(g.members) == 1
	g.initialUntil = time.Now().Add(c.cfg.InitialRebalanceDelay)
	rid := g.rebalanceID
	g.cond.Broadcast()
	if g.initial {
		time.AfterFunc(time.Until(g.initialUntil)+time.Millisecond, func() {
			g.mu.Lock()
			defer g.mu.Unlock()
			if g.rebalanceID == rid && g.state == statePreparing {
				g.initial = false
				c.maybeCompleteLocked(g)
				g.cond.Broadcast()
			}
		})
	}
	time.AfterFunc(time.Until(g.deadline)+time.Millisecond, func() {
		g.mu.Lock()
		defer g.mu.Unlock()
		if g.rebalanceID == rid && g.state == statePreparing {
			g.initial = false
			c.completeRebalanceLocked(g)
		}
	})
}

func maxRebalance(members map[string]*member, def time.Duration) time.Duration {
	d := def
	for _, m := range members {
		if m.rebalance > d {
			d = m.rebalance
		}
	}
	if d < time.Second {
		d = time.Second
	}
	return d
}

func firstMember(members map[string]*member) string {
	ids := make([]string, 0, len(members))
	for id := range members {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	if len(ids) == 0 {
		return ""
	}
	return ids[0]
}

func (c *Coordinator) maybeCompleteLocked(g *group) {
	if g.state != statePreparing {
		return
	}
	for id, m := range g.members {
		if m.joinRebalance != g.rebalanceID || id == "" {
			return
		}
	}
	if g.initial && len(g.members) < 2 && time.Now().Before(g.initialUntil) {
		return
	}
	g.initial = false
	c.completeRebalanceLocked(g)
}

func (c *Coordinator) completeRebalanceLocked(g *group) {
	if g.state != statePreparing {
		return
	}
	// Members that did not rejoin before the rebalance deadline are evicted.
	for id, m := range g.members {
		if m.joinRebalance != g.rebalanceID {
			delete(g.members, id)
			delete(g.assignments, id)
		}
	}
	if len(g.members) == 0 {
		g.state = stateEmpty
		g.generation++
		g.leader = ""
		g.protocol = ""
		g.deadline = time.Time{}
		g.syncDeadline = time.Time{}
		g.cond.Broadcast()
		return
	}
	if _, ok := g.members[g.leader]; !ok {
		g.leader = firstMember(g.members)
	}
	g.generation++
	g.initial = false
	g.state = stateCompleting
	g.assignments = make(map[string][]byte)
	g.syncDeadline = time.Now().Add(maxRebalance(g.members, c.cfg.DefaultRebalanceTimeout))
	rid := g.rebalanceID
	g.cond.Broadcast()
	time.AfterFunc(time.Until(g.syncDeadline)+time.Millisecond, func() {
		g.mu.Lock()
		defer g.mu.Unlock()
		if g.rebalanceID == rid && g.state == stateCompleting {
			// The leader never sent assignments. Fence this generation and
			// start over so members are not stuck forever.
			c.startRebalanceLocked(g, firstMember(g.members), g.protocol)
			c.maybeCompleteLocked(g)
		}
	})
}

// SyncGroupResult is the coordinator's reply to SyncGroup.
type SyncGroupResult struct {
	Response protocol.SyncGroupResponse
	Error    protocol.ErrorCode
}

// Sync distributes assignments and blocks followers until the leader syncs.
func (c *Coordinator) Sync(req protocol.SyncGroupRequest) SyncGroupResult {
	g := c.get(req.GroupID)
	if g == nil {
		return SyncGroupResult{Error: protocol.ErrUnknownMemberID}
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	m, ok := g.members[req.MemberID]
	if !ok {
		return SyncGroupResult{Error: protocol.ErrUnknownMemberID}
	}
	if req.Generation != g.generation {
		return SyncGroupResult{Error: protocol.ErrIllegalGeneration}
	}
	if g.state == statePreparing {
		return SyncGroupResult{Error: protocol.ErrRebalanceInProgress}
	}
	if g.state == stateCompleting {
		if req.MemberID == g.leader {
			for _, a := range req.Assignments {
				if _, ok := g.members[a.MemberID]; !ok {
					continue
				}
				g.assignments[a.MemberID] = a.Assignment
			}
			for id, mm := range g.members {
				mm.assignment = g.assignments[id]
			}
			g.state = stateStable
			g.cond.Broadcast()
		} else {
			rid := g.rebalanceID
			for g.state == stateCompleting && g.rebalanceID == rid {
				if _, ok := g.members[req.MemberID]; !ok {
					return SyncGroupResult{Error: protocol.ErrUnknownMemberID}
				}
				if !g.syncDeadline.IsZero() && time.Now().After(g.syncDeadline) {
					return SyncGroupResult{Error: protocol.ErrRebalanceInProgress}
				}
				g.cond.Wait()
			}
			if g.state == statePreparing {
				return SyncGroupResult{Error: protocol.ErrRebalanceInProgress}
			}
			m = g.members[req.MemberID]
			if m == nil {
				return SyncGroupResult{Error: protocol.ErrUnknownMemberID}
			}
		}
	}
	if req.Generation != g.generation {
		return SyncGroupResult{Error: protocol.ErrIllegalGeneration}
	}
	return SyncGroupResult{Response: protocol.SyncGroupResponse{Assignment: m.assignment}}
}

// Heartbeat refreshes a member's session and fences stale generations.
func (c *Coordinator) Heartbeat(req protocol.HeartbeatRequest) protocol.ErrorCode {
	g := c.get(req.GroupID)
	if g == nil {
		return protocol.ErrUnknownMemberID
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	m, ok := g.members[req.MemberID]
	if !ok {
		return protocol.ErrUnknownMemberID
	}
	if req.Generation != g.generation {
		return protocol.ErrIllegalGeneration
	}
	if g.state == statePreparing {
		return protocol.ErrRebalanceInProgress
	}
	m.lastSeen = time.Now()
	if g.state == stateCompleting || g.state == stateStable {
		return protocol.ErrNone
	}
	return protocol.ErrUnknownMemberID
}

// Leave removes a member and starts a rebalance when others remain.
func (c *Coordinator) Leave(req protocol.LeaveGroupRequest) protocol.ErrorCode {
	g := c.get(req.GroupID)
	if g == nil {
		return protocol.ErrUnknownMemberID
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	if _, ok := g.members[req.MemberID]; !ok {
		return protocol.ErrUnknownMemberID
	}
	delete(g.members, req.MemberID)
	delete(g.assignments, req.MemberID)
	if g.leader == req.MemberID {
		g.leader = firstMember(g.members)
	}
	if len(g.members) == 0 {
		g.state = stateEmpty
		g.generation++
		g.protocol = ""
		g.leader = ""
		g.deadline = time.Time{}
		g.syncDeadline = time.Time{}
		g.assignments = make(map[string][]byte)
		g.cond.Broadcast()
		return protocol.ErrNone
	}
	c.startRebalanceLocked(g, g.leader, g.protocol)
	g.cond.Broadcast()
	return protocol.ErrNone
}

// Commit validates member generation (when present) and stores offsets.
func (c *Coordinator) Commit(req protocol.OffsetCommitRequest) map[string]map[int32]protocol.ErrorCode {
	out := make(map[string]map[int32]protocol.ErrorCode)
	for _, t := range req.Topics {
		if out[t.Name] == nil {
			out[t.Name] = make(map[int32]protocol.ErrorCode)
		}
		for _, p := range t.Partitions {
			out[t.Name][p.Partition] = protocol.ErrNone
		}
	}
	fenced := protocol.ErrNone
	if req.Generation >= 0 && req.MemberID != "" {
		g := c.get(req.GroupID)
		if g == nil {
			fenced = protocol.ErrUnknownMemberID
		} else {
			g.mu.Lock()
			m, ok := g.members[req.MemberID]
			if !ok {
				fenced = protocol.ErrUnknownMemberID
			} else if req.Generation != g.generation {
				fenced = protocol.ErrIllegalGeneration
			} else if g.state == statePreparing {
				fenced = protocol.ErrRebalanceInProgress
			} else {
				m.lastSeen = time.Now()
			}
			g.mu.Unlock()
		}
	}
	if fenced != protocol.ErrNone {
		for t := range out {
			for p := range out[t] {
				out[t][p] = fenced
			}
		}
		return out
	}
	for _, t := range req.Topics {
		for _, p := range t.Partitions {
			md := ""
			if p.Metadata != nil {
				md = *p.Metadata
			}
			if err := c.offsets.Commit(req.GroupID, t.Name, p.Partition, p.Offset, md); err != nil {
				out[t.Name][p.Partition] = protocol.ErrKafkaStorageError
			}
		}
	}
	return out
}

// GroupSummary is a ListGroups entry.
type GroupSummary struct {
	GroupID      string
	ProtocolType string
	State        string
	Members      int
}

// List returns all known groups.
func (c *Coordinator) List() []GroupSummary {
	c.mu.Lock()
	groups := make([]*group, 0, len(c.groups))
	for _, g := range c.groups {
		groups = append(groups, g)
	}
	c.mu.Unlock()
	out := make([]GroupSummary, 0, len(groups))
	for _, g := range groups {
		g.mu.Lock()
		out = append(out, GroupSummary{GroupID: g.id, ProtocolType: g.protocolType, State: string(g.state), Members: len(g.members)})
		g.mu.Unlock()
	}
	return out
}

// Describe returns the DescribeGroups payload for one group.
func (c *Coordinator) Describe(id string) (protocol.DescribedGroup, bool) {
	g := c.get(id)
	if g == nil {
		return protocol.DescribedGroup{}, false
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	d := protocol.DescribedGroup{
		GroupID:      g.id,
		State:        string(g.state),
		ProtocolType: g.protocolType,
		ProtocolData: g.protocol,
	}
	ids := make([]string, 0, len(g.members))
	for mid := range g.members {
		ids = append(ids, mid)
	}
	sort.Strings(ids)
	for _, mid := range ids {
		m := g.members[mid]
		d.Members = append(d.Members, protocol.DescribedMember{
			MemberID:   m.id,
			ClientID:   m.clientID,
			ClientHost: m.clientHost,
			Metadata:   metadataFor(m, g.protocol),
			Assignment: m.assignment,
		})
	}
	return d, true
}

func (c *Coordinator) reap() {
	now := time.Now()
	c.mu.Lock()
	groups := make([]*group, 0, len(c.groups))
	for _, g := range c.groups {
		groups = append(groups, g)
	}
	c.mu.Unlock()

	for _, g := range groups {
		g.mu.Lock()
		changed := false
		for id, m := range g.members {
			if now.Sub(m.lastSeen) > m.session {
				delete(g.members, id)
				delete(g.assignments, id)
				changed = true
				c.logf("group %s: member %s session expired", g.id, id)
			}
		}
		if len(g.members) == 0 {
			if g.state != stateEmpty {
				g.state = stateEmpty
				g.generation++
				g.protocol = ""
				g.leader = ""
				g.deadline = time.Time{}
				g.syncDeadline = time.Time{}
				g.cond.Broadcast()
			}
			g.mu.Unlock()
			continue
		}
		if changed {
			if g.leader == "" {
				g.leader = firstMember(g.members)
			}
			if g.state == statePreparing {
				c.maybeCompleteLocked(g)
			} else if g.state == stateStable || g.state == stateCompleting {
				c.startRebalanceLocked(g, g.leader, g.protocol)
				c.maybeCompleteLocked(g)
			}
			g.cond.Broadcast()
		} else if g.state == statePreparing && !g.deadline.IsZero() && now.After(g.deadline) {
			c.completeRebalanceLocked(g)
		} else if g.state == stateCompleting && !g.syncDeadline.IsZero() && now.After(g.syncDeadline) {
			c.startRebalanceLocked(g, g.leader, g.protocol)
			c.maybeCompleteLocked(g)
		}
		g.mu.Unlock()
	}
}
