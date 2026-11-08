package broker

import (
	"fmt"
	"regexp"
	"strings"
	"time"

	"github.com/Sifr-Dev/Flux/internal/storage"
)

// Config configures a Flux broker.
type Config struct {
	// Listen is the TCP address, e.g. "127.0.0.1:9092" or ":9092".
	Listen string
	// AdvertiseHost is the host clients should connect to. When empty the
	// listen host is used, or 127.0.0.1 for wildcard binds.
	AdvertiseHost string
	// NodeID is the single broker's id.
	NodeID int32
	// DataDir stores topics, segments and committed offsets.
	DataDir string
	// ClusterID is returned in Metadata responses.
	ClusterID string
	// AutoCreate creates missing topics on Metadata requests when the client
	// asks for it (Kafka's auto.create.topics.enable).
	AutoCreate bool
	// DefaultPartitions is used for auto-created topics.
	DefaultPartitions int32
	// Storage is the per-partition log configuration.
	Storage storage.Config
	// Groups configures the consumer-group coordinator.
	Groups GroupConfig
	// Logf receives operational log lines. Nil discards them.
	Logf func(format string, args ...any)
}

// DefaultConfig returns broker defaults for a local single-node deployment.
func DefaultConfig(dataDir string) Config {
	return Config{
		Listen:            "127.0.0.1:9092",
		NodeID:            1,
		DataDir:           dataDir,
		ClusterID:         "flux-cluster",
		AutoCreate:        true,
		DefaultPartitions: 1,
		Storage:           storage.DefaultConfig(),
		Groups:            DefaultGroupConfig(),
	}
}

func (c *Config) validate() error {
	if c.Listen == "" {
		return fmt.Errorf("broker: listen address required")
	}
	if c.DataDir == "" {
		return fmt.Errorf("broker: data dir required")
	}
	if c.DefaultPartitions <= 0 {
		c.DefaultPartitions = 1
	}
	if c.NodeID == 0 {
		c.NodeID = 1
	}
	if c.ClusterID == "" {
		c.ClusterID = "flux-cluster"
	}
	return nil
}

// GroupConfig configures consumer-group timeouts.
type GroupConfig struct {
	MinSessionTimeout time.Duration
	MaxSessionTimeout time.Duration
	// DefaultRebalanceTimeout applies to JoinGroup v0, which has no rebalance
	// timeout field.
	DefaultRebalanceTimeout time.Duration
	// ReapInterval controls how often expired members are removed.
	ReapInterval time.Duration
	// InitialRebalanceDelay gives a new group a short window to collect
	// members before its first assignment, avoiding a rebalance per joiner.
	// Kafka uses group.initial.rebalance.delay.ms for the same purpose.
	InitialRebalanceDelay time.Duration
}

// DefaultGroupConfig matches Kafka's common defaults.
func DefaultGroupConfig() GroupConfig {
	return GroupConfig{
		MinSessionTimeout:       6 * time.Second,
		MaxSessionTimeout:       5 * time.Minute,
		DefaultRebalanceTimeout: 5 * time.Minute,
		ReapInterval:            500 * time.Millisecond,
		InitialRebalanceDelay:   1 * time.Second,
	}
}

var topicNameRE = regexp.MustCompile(`^[a-zA-Z0-9._-]+$`)

// ValidateTopicName applies Kafka's topic naming rules.
func ValidateTopicName(name string) error {
	if name == "" || len(name) > 249 {
		return fmt.Errorf("invalid topic name length")
	}
	if name == "." || name == ".." {
		return fmt.Errorf("invalid topic name")
	}
	if !topicNameRE.MatchString(name) {
		return fmt.Errorf("invalid topic name %q: allowed characters are a-z, A-Z, 0-9, '.', '_' and '-'", name)
	}
	if strings.Contains(name, "..") {
		return fmt.Errorf("invalid topic name %q", name)
	}
	return nil
}
