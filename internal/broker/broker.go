package broker

import (
	"bufio"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"runtime/debug"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Sifr-Dev/Flux/internal/protocol"
	"github.com/Sifr-Dev/Flux/internal/storage"
)

// Broker is a single-node Kafka-protocol log broker.
type Broker struct {
	cfg Config

	mu     sync.RWMutex
	topics map[string]*topic

	offsets *OffsetStore
	groups  *Coordinator

	ln   net.Listener
	host string
	port int32

	conns  sync.Map
	wg     sync.WaitGroup
	closed atomic.Bool

	nextProducerID atomic.Int64
}

// topic is a named set of partitions.
type topic struct {
	name  string
	dir   string
	parts []*partition
}

// partition is one log plus idempotent-producer state.
type partition struct {
	idx int32
	log *storage.Log

	producerMu sync.Mutex
	producers  map[int64]*producerSeq
}

type producerSeq struct {
	epoch       int16
	lastSeq     int32
	lastOffset  int64
	lastBase    int64
	lastBaseSeq int32
	set         bool
}

type manifest struct {
	Topics []manifestTopic `json:"topics"`
}

type manifestTopic struct {
	Name       string `json:"name"`
	Partitions int32  `json:"partitions"`
}

// Start opens the data directory and begins serving.
func Start(cfg Config) (*Broker, error) {
	if err := cfg.validate(); err != nil {
		return nil, err
	}
	if cfg.Logf == nil {
		cfg.Logf = func(string, ...any) {}
	}
	if err := os.MkdirAll(cfg.DataDir, 0o755); err != nil {
		return nil, err
	}
	internalDir := filepath.Join(cfg.DataDir, internalDirName)
	if err := os.MkdirAll(internalDir, 0o755); err != nil {
		return nil, err
	}
	b := &Broker{cfg: cfg, topics: make(map[string]*topic)}

	off, err := OpenOffsetStore(filepath.Join(internalDir, "offsets.log"), cfg.Storage.Fsync == storage.FsyncAlways)
	if err != nil {
		return nil, err
	}
	b.offsets = off
	b.groups = NewCoordinator(cfg.Groups, off, cfg.Logf)
	b.groups.Start()

	if err := b.loadManifest(); err != nil {
		off.Close()
		b.groups.Close()
		return nil, err
	}

	ln, err := net.Listen("tcp", cfg.Listen)
	if err != nil {
		b.closeAll()
		return nil, err
	}
	b.ln = ln
	host, port, err := net.SplitHostPort(ln.Addr().String())
	if err != nil {
		ln.Close()
		b.closeAll()
		return nil, err
	}
	p, err := parsePort(port)
	if err != nil {
		ln.Close()
		b.closeAll()
		return nil, err
	}
	if cfg.AdvertiseHost != "" {
		host = cfg.AdvertiseHost
	} else if host == "" || host == "::" || host == "0.0.0.0" {
		host = "127.0.0.1"
	}
	b.host = host
	b.port = p

	b.wg.Add(1)
	go b.acceptLoop()
	return b, nil
}

func parsePort(s string) (int32, error) {
	var p int
	if _, err := fmt.Sscanf(s, "%d", &p); err != nil {
		return 0, err
	}
	return int32(p), nil
}

// Addr returns the advertised host:port.
func (b *Broker) Addr() string { return net.JoinHostPort(b.host, fmt.Sprintf("%d", b.port)) }

// ListenAddr returns the bound listener address.
func (b *Broker) ListenAddr() string {
	if b.ln == nil {
		return ""
	}
	return b.ln.Addr().String()
}

// DataDir returns the broker data directory.
func (b *Broker) DataDir() string { return b.cfg.DataDir }

// Close stops the listener, closes client connections and all logs.
func (b *Broker) Close() error {
	if !b.closed.CompareAndSwap(false, true) {
		return nil
	}
	if b.ln != nil {
		_ = b.ln.Close()
	}
	b.conns.Range(func(k, _ any) bool {
		if c, ok := k.(net.Conn); ok {
			_ = c.Close()
		}
		return true
	})
	b.wg.Wait()
	b.groups.Close()
	err := b.closeAll()
	if b.offsets != nil {
		if e := b.offsets.Close(); err == nil && e != nil {
			err = e
		}
	}
	return err
}

func (b *Broker) closeAll() error {
	b.mu.Lock()
	defer b.mu.Unlock()
	var firstErr error
	for _, t := range b.topics {
		for _, p := range t.parts {
			if err := p.log.Close(); err != nil && firstErr == nil {
				firstErr = err
			}
		}
	}
	b.topics = make(map[string]*topic)
	return firstErr
}

func (b *Broker) logf(format string, args ...any) { b.cfg.Logf(format, args...) }

// ---------------------------------------------------------------------------
// Topic management
// ---------------------------------------------------------------------------

const internalDirName = "__flux"

// CreateTopic creates a topic with the given partition count. It returns
// protocol.ErrTopicAlreadyExists when the topic exists.
func (b *Broker) CreateTopic(name string, partitions int32) error {
	if err := ValidateTopicName(name); err != nil {
		return err
	}
	if partitions <= 0 {
		return fmt.Errorf("invalid partition count %d", partitions)
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if _, ok := b.topics[name]; ok {
		return protocol.ErrTopicAlreadyExists
	}
	t, err := b.openTopicLocked(name, partitions)
	if err != nil {
		return err
	}
	b.topics[name] = t
	if err := b.saveManifestLocked(); err != nil {
		return err
	}
	b.logf("created topic %s with %d partition(s)", name, partitions)
	return nil
}

// EnsureTopic returns a topic, creating it with default partitions when auto
// creation is enabled.
func (b *Broker) EnsureTopic(name string, autoCreate bool) (*topic, error) {
	b.mu.RLock()
	t, ok := b.topics[name]
	b.mu.RUnlock()
	if ok {
		return t, nil
	}
	if !autoCreate || !b.cfg.AutoCreate {
		return nil, protocol.ErrUnknownTopicOrPartition
	}
	if err := ValidateTopicName(name); err != nil {
		return nil, protocol.ErrInvalidTopic
	}
	if err := b.CreateTopic(name, b.cfg.DefaultPartitions); err != nil {
		if errors.Is(err, protocol.ErrTopicAlreadyExists) {
			b.mu.RLock()
			t = b.topics[name]
			b.mu.RUnlock()
			return t, nil
		}
		return nil, err
	}
	b.mu.RLock()
	t = b.topics[name]
	b.mu.RUnlock()
	return t, nil
}

func (b *Broker) getTopic(name string) (*topic, bool) {
	b.mu.RLock()
	t, ok := b.topics[name]
	b.mu.RUnlock()
	return t, ok
}

func (t *topic) partition(idx int32) (*partition, bool) {
	if idx < 0 || int(idx) >= len(t.parts) {
		return nil, false
	}
	return t.parts[idx], true
}

func (b *Broker) openTopicLocked(name string, partitions int32) (*topic, error) {
	dir := filepath.Join(b.cfg.DataDir, name)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	t := &topic{name: name, dir: dir}
	for i := int32(0); i < partitions; i++ {
		pdir := filepath.Join(dir, fmt.Sprintf("%d", i))
		l, err := storage.Open(pdir, b.cfg.Storage)
		if err != nil {
			for _, p := range t.parts {
				_ = p.log.Close()
			}
			return nil, err
		}
		t.parts = append(t.parts, &partition{idx: i, log: l, producers: make(map[int64]*producerSeq)})
	}
	return t, nil
}

func (b *Broker) loadManifest() error {
	path := filepath.Join(b.cfg.DataDir, "topics.json")
	data, err := os.ReadFile(path)
	if err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		return err
	}
	var m manifest
	if err := json.Unmarshal(data, &m); err != nil {
		return fmt.Errorf("broker: reading %s: %w", path, err)
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	for _, mt := range m.Topics {
		if mt.Partitions <= 0 {
			continue
		}
		t, err := b.openTopicLocked(mt.Name, mt.Partitions)
		if err != nil {
			return err
		}
		b.topics[mt.Name] = t
	}
	return nil
}

func (b *Broker) saveManifestLocked() error {
	m := manifest{}
	names := make([]string, 0, len(b.topics))
	for name := range b.topics {
		names = append(names, name)
	}
	// Deterministic output keeps the manifest stable in git-less deployments.
	sortStrings(names)
	for _, name := range names {
		t := b.topics[name]
		m.Topics = append(m.Topics, manifestTopic{Name: t.name, Partitions: int32(len(t.parts))})
	}
	data, err := json.MarshalIndent(m, "", "  ")
	if err != nil {
		return err
	}
	path := filepath.Join(b.cfg.DataDir, "topics.json")
	tmp := path + ".tmp"
	if err := os.WriteFile(tmp, data, 0o644); err != nil {
		return err
	}
	if err := os.Rename(tmp, path); err != nil {
		return err
	}
	if d, err := os.Open(b.cfg.DataDir); err == nil {
		_ = d.Sync()
		_ = d.Close()
	}
	return nil
}

func sortStrings(s []string) {
	for i := 1; i < len(s); i++ {
		for j := i; j > 0 && s[j] < s[j-1]; j-- {
			s[j], s[j-1] = s[j-1], s[j]
		}
	}
}

// TopicInfo is an admin description of a topic.
type TopicInfo struct {
	Name       string
	Partitions []PartitionInfo
}

// PartitionInfo describes one partition's log.
type PartitionInfo struct {
	Index        int32
	LogStart     int64
	NextOffset   int64
	SizeBytes    int64
	Segments     int
	Batches      int
	IndexEntries int
	DataDir      string
}

// DescribeTopic returns partition details for one topic.
func (b *Broker) DescribeTopic(name string) (TopicInfo, bool) {
	t, ok := b.getTopic(name)
	if !ok {
		return TopicInfo{}, false
	}
	info := TopicInfo{Name: t.name}
	for _, p := range t.parts {
		info.Partitions = append(info.Partitions, PartitionInfo{
			Index:        p.idx,
			LogStart:     p.log.LogStartOffset(),
			NextOffset:   p.log.NextOffset(),
			SizeBytes:    p.log.Size(),
			Segments:     p.log.SegmentCount(),
			Batches:      p.log.BatchCount(),
			IndexEntries: p.log.IndexEntryCount(),
			DataDir:      p.log.Dir(),
		})
	}
	return info, true
}

// ListTopics returns all topic names sorted.
func (b *Broker) ListTopics() []string {
	b.mu.RLock()
	names := make([]string, 0, len(b.topics))
	for name := range b.topics {
		names = append(names, name)
	}
	b.mu.RUnlock()
	sortStrings(names)
	return names
}

// ---------------------------------------------------------------------------
// Network
// ---------------------------------------------------------------------------

func (b *Broker) acceptLoop() {
	defer b.wg.Done()
	for {
		c, err := b.ln.Accept()
		if err != nil {
			if b.closed.Load() {
				return
			}
			if errors.Is(err, net.ErrClosed) {
				return
			}
			b.logf("accept: %v", err)
			time.Sleep(10 * time.Millisecond)
			continue
		}
		b.conns.Store(c, struct{}{})
		b.wg.Add(1)
		go func() {
			defer b.wg.Done()
			defer b.conns.Delete(c)
			b.serveConn(c)
		}()
	}
}

func (b *Broker) serveConn(c net.Conn) {
	defer c.Close()
	defer func() {
		if r := recover(); r != nil {
			b.logf("connection panic from %s: %v\n%s", c.RemoteAddr(), r, debug.Stack())
		}
	}()
	host, _, _ := net.SplitHostPort(c.RemoteAddr().String())
	br := bufio.NewReaderSize(c, 64<<10)
	bw := bufio.NewWriterSize(c, 64<<10)

	for {
		if b.closed.Load() {
			return
		}
		var sz [4]byte
		if _, err := io.ReadFull(br, sz[:]); err != nil {
			return
		}
		n := int(binary.BigEndian.Uint32(sz[:]))
		if n < 8 || n > protocol.MaxMessageSize {
			b.logf("closing %s: invalid request size %d", c.RemoteAddr(), n)
			return
		}
		frame := make([]byte, n)
		if _, err := io.ReadFull(br, frame); err != nil {
			return
		}
		d := protocol.NewDecoder(frame)
		apiKey := d.Int16()
		version := d.Int16()
		h, err := protocol.ParseRequestHeader(d, apiKey, version)
		if err != nil {
			b.logf("bad request header from %s: %v", c.RemoteAddr(), err)
			return
		}
		body, respond, err := b.dispatch(&h, d.RemainingBytes(), host)
		if err != nil {
			b.logf("request api=%d v=%d: %v", apiKey, version, err)
			return
		}
		if !respond {
			continue
		}
		e := protocol.NewEncoder()
		protocol.ResponseHeader(e, h.CorrelationID)
		e.Raw(body)
		payload := e.Data()
		var lenBuf [4]byte
		binary.BigEndian.PutUint32(lenBuf[:], uint32(len(payload)))
		_ = c.SetWriteDeadline(time.Now().Add(60 * time.Second))
		if _, err := bw.Write(lenBuf[:]); err != nil {
			return
		}
		if _, err := bw.Write(payload); err != nil {
			return
		}
		if err := bw.Flush(); err != nil {
			return
		}
	}
}

func (b *Broker) dispatch(h *protocol.RequestHeader, body []byte, host string) ([]byte, bool, error) {
	r, ok := protocol.LookupAPI(h.APIKey)
	if !ok || h.APIVersion < r.Min || h.APIVersion > r.Max {
		if h.APIKey == protocol.APIApiVersions {
			return b.encodeUnsupportedVersions(h), true, nil
		}
		return nil, false, fmt.Errorf("unsupported api key %d version %d", h.APIKey, h.APIVersion)
	}
	switch h.APIKey {
	case protocol.APIApiVersions:
		return b.handleAPIVersions(h, body)
	case protocol.APIMetadata:
		return b.handleMetadata(h, body)
	case protocol.APIProduce:
		return b.handleProduce(h, body)
	case protocol.APIFetch:
		return b.handleFetch(h, body)
	case protocol.APIListOffsets:
		return b.handleListOffsets(h, body)
	case protocol.APIFindCoordinator:
		return b.handleFindCoordinator(h, body)
	case protocol.APIJoinGroup:
		return b.handleJoinGroup(h, body, host)
	case protocol.APISyncGroup:
		return b.handleSyncGroup(h, body)
	case protocol.APIHeartbeat:
		return b.handleHeartbeat(h, body)
	case protocol.APILeaveGroup:
		return b.handleLeaveGroup(h, body)
	case protocol.APIOffsetCommit:
		return b.handleOffsetCommit(h, body)
	case protocol.APIOffsetFetch:
		return b.handleOffsetFetch(h, body)
	case protocol.APIListGroups:
		return b.handleListGroups(h, body)
	case protocol.APIDescribeGroups:
		return b.handleDescribeGroups(h, body)
	case protocol.APICreateTopics:
		return b.handleCreateTopics(h, body)
	case protocol.APIInitProducerID:
		return b.handleInitProducerID(h, body)
	}
	return nil, false, fmt.Errorf("unhandled api key %d", h.APIKey)
}
