// Package storage implements Flux's partitioned, segmented append-only log.
//
// Each partition is a directory of segment files named by base offset. A
// segment stores Kafka v2 record batches back to back. Appends validate the
// batch CRC before anything is written. On startup every segment is scanned
// from the beginning and a partial or corrupt tail is truncated, so a crash
// mid-write never leaves an unreadable log.
package storage

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"time"
)

// FsyncPolicy controls when appended data is flushed to stable storage.
type FsyncPolicy string

// Supported fsync policies.
const (
	// FsyncNever leaves durability to the OS page cache. Fastest, and a crash
	// can lose recent appends (but recovery still keeps the log consistent).
	FsyncNever FsyncPolicy = "never"
	// FsyncAlways fsyncs the segment and index before an append returns.
	FsyncAlways FsyncPolicy = "always"
	// FsyncInterval fsyncs on a timer; the maximum data at risk is one interval.
	FsyncInterval FsyncPolicy = "interval"
)

// ErrOffsetOutOfRange is returned when a fetch offset is outside the retained
// range. The error carries the current log start offset.
type ErrOffsetOutOfRange struct {
	Requested int64
	LogStart  int64
	Next      int64
}

func (e *ErrOffsetOutOfRange) Error() string {
	return fmt.Sprintf("storage: offset %d out of range [%d,%d)", e.Requested, e.LogStart, e.Next)
}

// ErrTooLarge is returned for a batch above the configured maximum.
var ErrTooLarge = errors.New("storage: batch too large")

// Config is per-partition log configuration.
type Config struct {
	// SegmentBytes is the roll threshold for a segment. Must be <= 2 GiB
	// because the sparse index stores 32-bit positions.
	SegmentBytes int64
	// IndexIntervalBytes controls how often a sparse index entry is written.
	IndexIntervalBytes int64
	// Fsync selects the durability policy.
	Fsync FsyncPolicy
	// FsyncInterval is used when Fsync is FsyncInterval.
	FsyncInterval time.Duration
	// RetentionBytes deletes the oldest sealed segments while the log is
	// larger than this. Zero disables size retention.
	RetentionBytes int64
	// RetentionTime deletes sealed segments whose newest record is older than
	// this. Zero disables time retention.
	RetentionTime time.Duration
	// MaxBatchBytes rejects oversized produce batches.
	MaxBatchBytes int
	// VerifyOnRead re-checks CRC32C when reading. Off by default because every
	// append is already validated and recovery revalidates on startup.
	VerifyOnRead bool
	// RetentionCheckInterval is how often retention runs. Defaults to 30s.
	RetentionCheckInterval time.Duration
}

// DefaultConfig returns production-ish defaults for one partition.
func DefaultConfig() Config {
	return Config{
		SegmentBytes:           64 << 20,
		IndexIntervalBytes:     4096,
		Fsync:                  FsyncNever,
		FsyncInterval:          100 * time.Millisecond,
		MaxBatchBytes:          16 << 20,
		RetentionCheckInterval: 30 * time.Second,
	}
}

func (c *Config) validate() error {
	if c.SegmentBytes <= 0 {
		c.SegmentBytes = 64 << 20
	}
	if c.SegmentBytes > 2<<30-1 {
		return fmt.Errorf("storage: segment size %d exceeds 2GiB", c.SegmentBytes)
	}
	if c.IndexIntervalBytes <= 0 {
		c.IndexIntervalBytes = 4096
	}
	switch c.Fsync {
	case FsyncAlways, FsyncNever, FsyncInterval:
	case "":
		c.Fsync = FsyncNever
	default:
		return fmt.Errorf("storage: unknown fsync policy %q", c.Fsync)
	}
	if c.Fsync == FsyncInterval && c.FsyncInterval <= 0 {
		c.FsyncInterval = 100 * time.Millisecond
	}
	if c.MaxBatchBytes <= 0 {
		c.MaxBatchBytes = 16 << 20
	}
	if c.RetentionCheckInterval <= 0 {
		c.RetentionCheckInterval = 30 * time.Second
	}
	return nil
}

// openFile opens a file for read/write, creating it when create is true.
func openFile(path string, create bool) (*os.File, error) {
	flag := os.O_RDWR
	if create {
		flag |= os.O_CREATE
	}
	return os.OpenFile(path, flag, 0o644)
}

// syncDir fsyncs a directory so newly created or removed files are durable.
func syncDir(dir string) error {
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer d.Close()
	return d.Sync()
}

// ensureDir creates dir if necessary.
func ensureDir(dir string) error {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return err
	}
	return nil
}

// SegmentPath returns the canonical path for a segment base offset.
func SegmentPath(dir string, base int64) string {
	return filepath.Join(dir, fmt.Sprintf("%020d.log", base))
}

// IndexPath returns the canonical path for a segment's sparse index.
func IndexPath(dir string, base int64) string {
	return filepath.Join(dir, fmt.Sprintf("%020d.index", base))
}
