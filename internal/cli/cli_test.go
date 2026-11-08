package cli

import (
	"bytes"
	"encoding/json"
	"strings"
	"testing"

	"github.com/Sifr-Dev/Flux/internal/broker"
)

func TestCLIWorkflow(t *testing.T) {
	cfg := broker.DefaultConfig(t.TempDir())
	cfg.Listen = "127.0.0.1:0"
	b, err := broker.Start(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer b.Close()
	addr := b.Addr()

	run := func(args ...string) (string, string, int) {
		var out, errb bytes.Buffer
		code := Run(append([]string{"flux"}, args...), &out, &errb)
		return out.String(), errb.String(), code
	}

	if out, errs, code := run("topic", "create", "--broker", addr, "--topic", "cli", "--partitions", "1"); code != 0 {
		t.Fatalf("topic create: %d %s %s", code, out, errs)
	}
	if out, errs, code := run("topic", "list", "--broker", addr); code != 0 || !strings.Contains(out, "cli") {
		t.Fatalf("topic list: %d %s %s", code, out, errs)
	}
	out, errs, code := run("produce", "--broker", addr, "--topic", "cli", "--count", "10",
		"--size", "16", "--batch-size", "5", "--format", "json")
	if code != 0 {
		t.Fatalf("produce: %d %s %s", code, out, errs)
	}
	var stats struct {
		Records int `json:"records"`
	}
	if err := json.Unmarshal([]byte(out), &stats); err != nil {
		t.Fatalf("produce json: %v (%q)", err, out)
	}
	if stats.Records != 10 {
		t.Fatalf("produced %d records", stats.Records)
	}

	out, errs, code = run("topic", "describe", "--broker", addr, "--topic", "cli", "--format", "json")
	if code != 0 {
		t.Fatalf("describe: %d %s %s", code, out, errs)
	}
	var desc struct {
		Partitions []struct {
			Latest int64 `json:"Latest"`
		} `json:"Partitions"`
	}
	if err := json.Unmarshal([]byte(out), &desc); err != nil {
		t.Fatalf("describe json: %v (%q)", err, out)
	}
	if len(desc.Partitions) != 1 || desc.Partitions[0].Latest != 10 {
		t.Fatalf("describe: %+v", desc)
	}

	// Consume ten records from the beginning without a group.
	out, errs, code = run("consume", "--broker", addr, "--topic", "cli", "--partition", "0",
		"--from", "earliest", "--max", "10", "--timeout", "1s")
	if code != 0 {
		t.Fatalf("consume: %d %s %s", code, out, errs)
	}
	lines := strings.Count(strings.TrimSpace(out), "\n") + 1
	if lines != 10 {
		t.Fatalf("consumed %d lines:\n%s", lines, out)
	}

	if out, _, code := run("version"); code != 0 || !strings.Contains(out, Version) {
		t.Fatalf("version: %d %q", code, out)
	}
}
