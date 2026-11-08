// Package client is a Go client for Flux's Kafka wire-protocol subset. It is
// used by the CLI, the integration tests and the benchmark harness.
package client

import (
	"bufio"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Sifr-Dev/Flux/internal/protocol"
)

// Config configures a client.
type Config struct {
	Brokers        []string
	ClientID       string
	DialTimeout    time.Duration
	RequestTimeout time.Duration
	// PoolSize is the maximum number of idle connections kept per client.
	PoolSize int
}

// DefaultConfig returns local-development client defaults.
func DefaultConfig(brokers ...string) Config {
	if len(brokers) == 0 {
		brokers = []string{"127.0.0.1:9092"}
	}
	return Config{
		Brokers:        brokers,
		ClientID:       "flux-client",
		DialTimeout:    5 * time.Second,
		RequestTimeout: 35 * time.Second,
		PoolSize:       8,
	}
}

// Client is a synchronous, pooled Kafka-protocol client.
type Client struct {
	cfg Config
	mu  sync.Mutex
	// apiMax holds the maximum version the broker advertised per API.
	apiMax map[int16]int16
	// apiMin holds the minimum version the broker advertised per API.
	apiMin map[int16]int16
	pool   *connPool
}

type conn struct {
	addr string
	nc   net.Conn
	br   *bufio.Reader
	bw   *bufio.Writer
	corr int32
}

// New connects to the first broker, negotiates API versions and returns a
// client.
func New(cfg Config) (*Client, error) {
	if len(cfg.Brokers) == 0 {
		return nil, errors.New("client: no brokers configured")
	}
	if cfg.ClientID == "" {
		cfg.ClientID = "flux-client"
	}
	if cfg.DialTimeout <= 0 {
		cfg.DialTimeout = 5 * time.Second
	}
	if cfg.RequestTimeout <= 0 {
		cfg.RequestTimeout = 35 * time.Second
	}
	if cfg.PoolSize <= 0 {
		cfg.PoolSize = 8
	}
	c := &Client{cfg: cfg, apiMax: make(map[int16]int16), apiMin: make(map[int16]int16)}
	c.pool = &connPool{addr: cfg.Brokers[0], cfg: cfg}
	if err := c.negotiate(); err != nil {
		c.pool.closeAll()
		return nil, err
	}
	return c, nil
}

// Close closes all pooled connections.
func (c *Client) Close() error {
	if c.pool == nil {
		return nil
	}
	c.pool.closeAll()
	return nil
}

func (c *Client) negotiate() error {
	ver := int16(3)
	resp, err := c.apiVersions(ver)
	if err != nil || resp.ErrorCode == protocol.ErrUnsupportedVersion {
		ver = 0
		resp, err = c.apiVersions(ver)
	}
	if err != nil {
		return err
	}
	if resp.ErrorCode != protocol.ErrNone {
		return fmt.Errorf("client: ApiVersions failed: %v", resp.ErrorCode)
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, a := range resp.APIs {
		c.apiMax[a.APIKey] = a.MaxVersion
		c.apiMin[a.APIKey] = a.MinVersion
	}
	return nil
}

func (c *Client) apiVersions(ver int16) (protocol.ApiVersionsResponse, error) {
	var out protocol.ApiVersionsResponse
	req := protocol.ApiVersionsRequest{ClientSoftwareName: "flux", ClientSoftwareVersion: "1.0"}
	err := c.do(protocol.APIApiVersions, ver, func(e *protocol.Encoder) {
		req.Encode(e, ver)
	}, func(d *protocol.Decoder) error {
		return out.Decode(d, ver)
	})
	return out, err
}

// version returns the negotiated version for an API, or -1 when the broker
// did not advertise it.
func (c *Client) version(api int16) int16 {
	r, ok := protocol.LookupAPI(api)
	if !ok {
		return -1
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	bm, advertised := c.apiMax[api]
	if !advertised {
		return -1
	}
	max := r.Max
	if bm < max {
		max = bm
	}
	if min, ok := c.apiMin[api]; ok && max < min {
		return -1
	}
	return max
}

// BrokerAPIs returns the negotiated version map (for diagnostics).
func (c *Client) BrokerAPIs() map[int16]int16 {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := make(map[int16]int16, len(c.apiMax))
	for k, v := range c.apiMax {
		out[k] = v
	}
	return out
}

func (c *Client) do(apiKey, version int16, encode func(*protocol.Encoder), decode func(*protocol.Decoder) error) error {
	return c.doCtx(context.Background(), apiKey, version, encode, decode)
}

func (c *Client) doCtx(ctx context.Context, apiKey, version int16, encode func(*protocol.Encoder), decode func(*protocol.Decoder) error) error {
	if version < 0 {
		return fmt.Errorf("client: api %d not supported by broker", apiKey)
	}
	cn, err := c.pool.get()
	if err != nil {
		return err
	}
	ok := false
	defer func() {
		if ok {
			c.pool.put(cn)
		} else {
			cn.nc.Close()
		}
	}()

	cn.corr++
	corr := cn.corr
	h := protocol.RequestHeader{APIKey: apiKey, APIVersion: version, CorrelationID: corr, ClientID: &c.cfg.ClientID}
	e := protocol.NewEncoder()
	h.Encode(e)
	encode(e)
	payload := e.Data()

	deadline := time.Now().Add(c.cfg.RequestTimeout)
	if d, has := ctx.Deadline(); has && d.Before(deadline) {
		deadline = d
	}
	_ = cn.nc.SetDeadline(deadline)

	var lenBuf [4]byte
	binary.BigEndian.PutUint32(lenBuf[:], uint32(len(payload)))
	if _, err := cn.bw.Write(lenBuf[:]); err != nil {
		return err
	}
	if _, err := cn.bw.Write(payload); err != nil {
		return err
	}
	if err := cn.bw.Flush(); err != nil {
		return err
	}

	var rsz [4]byte
	if _, err := io.ReadFull(cn.br, rsz[:]); err != nil {
		return err
	}
	n := int(binary.BigEndian.Uint32(rsz[:]))
	if n < 4 || n > protocol.MaxMessageSize {
		return fmt.Errorf("client: invalid response size %d", n)
	}
	frame := make([]byte, n)
	if _, err := io.ReadFull(cn.br, frame); err != nil {
		return err
	}
	d := protocol.NewDecoder(frame)
	got := d.Int32()
	if got != corr {
		return fmt.Errorf("client: correlation mismatch: sent %d got %d", corr, got)
	}
	if err := decode(d); err != nil {
		return err
	}
	ok = true
	return nil
}

// sendNoResponse sends a request and does not wait for a reply (acks=0).
func (c *Client) sendNoResponse(ctx context.Context, apiKey, version int16, encode func(*protocol.Encoder)) error {
	cn, err := c.pool.get()
	if err != nil {
		return err
	}
	ok := false
	defer func() {
		if ok {
			c.pool.put(cn)
		} else {
			cn.nc.Close()
		}
	}()
	cn.corr++
	h := protocol.RequestHeader{APIKey: apiKey, APIVersion: version, CorrelationID: cn.corr, ClientID: &c.cfg.ClientID}
	e := protocol.NewEncoder()
	h.Encode(e)
	encode(e)
	payload := e.Data()
	deadline := time.Now().Add(c.cfg.RequestTimeout)
	if d, has := ctx.Deadline(); has && d.Before(deadline) {
		deadline = d
	}
	_ = cn.nc.SetDeadline(deadline)
	var lenBuf [4]byte
	binary.BigEndian.PutUint32(lenBuf[:], uint32(len(payload)))
	if _, err := cn.bw.Write(lenBuf[:]); err != nil {
		return err
	}
	if _, err := cn.bw.Write(payload); err != nil {
		return err
	}
	if err := cn.bw.Flush(); err != nil {
		return err
	}
	ok = true
	return nil
}

// connPool hands out connections and keeps up to PoolSize idle.
type connPool struct {
	addr string
	cfg  Config

	mu   sync.Mutex
	idle []*conn
	all  map[*conn]struct{}
}

func (p *connPool) get() (*conn, error) {
	p.mu.Lock()
	if n := len(p.idle); n > 0 {
		c := p.idle[n-1]
		p.idle = p.idle[:n-1]
		p.mu.Unlock()
		return c, nil
	}
	p.mu.Unlock()
	nc, err := net.DialTimeout("tcp", p.addr, p.cfg.DialTimeout)
	if err != nil {
		return nil, err
	}
	c := &conn{
		addr: p.addr,
		nc:   nc,
		br:   bufio.NewReaderSize(nc, 64<<10),
		bw:   bufio.NewWriterSize(nc, 64<<10),
	}
	p.mu.Lock()
	if p.all == nil {
		p.all = make(map[*conn]struct{})
	}
	p.all[c] = struct{}{}
	p.mu.Unlock()
	return c, nil
}

func (p *connPool) put(c *conn) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if len(p.idle) >= p.cfg.PoolSize {
		delete(p.all, c)
		c.nc.Close()
		return
	}
	p.idle = append(p.idle, c)
}

func (p *connPool) closeAll() {
	p.mu.Lock()
	defer p.mu.Unlock()
	for c := range p.all {
		c.nc.Close()
	}
	p.all = nil
	p.idle = nil
}

var _ = atomic.Int32{}
