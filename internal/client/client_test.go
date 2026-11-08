package client

import (
	"reflect"
	"testing"

	"github.com/Sifr-Dev/Flux/internal/protocol"
)

func TestRangeAssignor(t *testing.T) {
	members := []memberInfo{
		{id: "b", topics: []string{"t"}},
		{id: "a", topics: []string{"t"}},
	}
	got := rangeAssign(members, map[string]int32{"t": 5})
	if !reflect.DeepEqual(got["a"]["t"], []int32{0, 1, 2}) {
		t.Fatalf("member a: %v", got["a"]["t"])
	}
	if !reflect.DeepEqual(got["b"]["t"], []int32{3, 4}) {
		t.Fatalf("member b: %v", got["b"]["t"])
	}
	// Fewer partitions than members: the first members get one each.
	got = rangeAssign(members, map[string]int32{"t": 1})
	if len(got["a"]["t"]) != 1 || len(got["b"]["t"]) != 0 {
		t.Fatalf("small topic: %v", got)
	}
}

func TestRangeAssignorMultipleTopics(t *testing.T) {
	members := []memberInfo{
		{id: "a", topics: []string{"x", "y"}},
		{id: "b", topics: []string{"y"}},
	}
	got := rangeAssign(members, map[string]int32{"x": 2, "y": 4})
	if len(got["a"]["x"]) != 2 {
		t.Fatalf("a/x: %v", got["a"]["x"])
	}
	if len(got["a"]["y"]) != 2 || len(got["b"]["y"]) != 2 {
		t.Fatalf("y split: %v / %v", got["a"]["y"], got["b"]["y"])
	}
}

func TestStickyAssignorPreservesOwnership(t *testing.T) {
	members := []memberInfo{
		{id: "a", topics: []string{"t"}, prev: map[string][]int32{"t": {0, 1}}},
		{id: "b", topics: []string{"t"}, prev: map[string][]int32{"t": {2, 3}}},
	}
	got := stickyAssign(members, map[string]int32{"t": 4})
	if !reflect.DeepEqual(got["a"]["t"], []int32{0, 1}) || !reflect.DeepEqual(got["b"]["t"], []int32{2, 3}) {
		t.Fatalf("ownership not preserved: %v", got)
	}

	// New member joins: previously owned partitions stay, the rest move.
	members = append(members, memberInfo{id: "c", topics: []string{"t"}})
	got = stickyAssign(members, map[string]int32{"t": 5})
	if len(got["a"]["t"]) == 0 || len(got["b"]["t"]) == 0 {
		t.Fatalf("previous owners lost everything: %v", got)
	}
	total := len(got["a"]["t"]) + len(got["b"]["t"]) + len(got["c"]["t"])
	if total != 5 {
		t.Fatalf("assigned %d of 5: %v", total, got)
	}
	if !reflect.DeepEqual(got["a"]["t"], []int32{0, 1}) {
		t.Fatalf("a lost prior partitions: %v", got["a"]["t"])
	}

	// A member leaving must not leave partitions unassigned.
	got = stickyAssign(members[:2], map[string]int32{"t": 5})
	total = len(got["a"]["t"]) + len(got["b"]["t"])
	if total != 5 {
		t.Fatalf("after leave assigned %d of 5: %v", total, got)
	}
}

func TestSubscriptionRoundtrip(t *testing.T) {
	prev := map[string][]int32{"t": {1, 2}}
	b := encodeSubscription([]string{"t", "u"}, prev)
	topics, gotPrev, err := decodeSubscription(b)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(topics, []string{"t", "u"}) {
		t.Fatalf("topics: %v", topics)
	}
	if !reflect.DeepEqual(gotPrev, prev) {
		t.Fatalf("prev: %v", gotPrev)
	}
}

func TestAssignmentRoundtrip(t *testing.T) {
	in := map[string][]int32{"t": {3, 1, 2}, "u": {}}
	b := encodeAssignment(in)
	out := decodeAssignment(b)
	if !reflect.DeepEqual(out["t"], []int32{1, 2, 3}) {
		t.Fatalf("assignment: %v", out)
	}
	if len(out["u"]) != 0 {
		t.Fatalf("empty topic should be omitted: %v", out)
	}
	if decodeAssignment(nil) != nil {
		t.Fatal("nil assignment should decode to nil")
	}
}

func TestConsumerProtocolDecodesForeignUserData(t *testing.T) {
	// A Kafka client's subscription has a user_data blob we do not understand;
	// it must be ignored rather than failing the whole subscription.
	e := newEncoderForTest()
	e.int16(0)
	e.arrayLen(1)
	e.str("t")
	e.bytes([]byte{0xde, 0xad, 0xbe, 0xef})
	topics, prev, err := decodeSubscription(e.data())
	if err != nil {
		t.Fatal(err)
	}
	if len(topics) != 1 || topics[0] != "t" {
		t.Fatalf("topics: %v", topics)
	}
	if len(prev) != 0 {
		t.Fatalf("foreign user data should be ignored: %v", prev)
	}
}

func TestSubscriptionRejectsNullTopicsArray(t *testing.T) {
	// A null (-1) topics array used to reach make([]string, 0, -1) and panic.
	e := newEncoderForTest()
	e.int16(0)
	e.arrayLen(-1)
	if _, _, err := decodeSubscription(e.data()); err == nil {
		t.Fatal("null topics array accepted")
	}
}

func TestVersionRequiresBrokerAdvertisement(t *testing.T) {
	c := &Client{apiMax: map[int16]int16{}, apiMin: map[int16]int16{}}
	if got := c.version(protocol.APIProduce); got != -1 {
		t.Fatalf("unadvertised API version = %d, want -1", got)
	}
	c.apiMax[protocol.APIProduce] = 1
	c.apiMin[protocol.APIProduce] = 0
	if got := c.version(protocol.APIProduce); got != 1 {
		t.Fatalf("advertised API version = %d, want 1", got)
	}
}

// tiny test encoder to avoid depending on protocol internals in the test.
type testEnc struct{ b []byte }

func newEncoderForTest() *testEnc { return &testEnc{} }
func (e *testEnc) int16(v int16) *testEnc {
	e.b = append(e.b, byte(v>>8), byte(v))
	return e
}
func (e *testEnc) arrayLen(n int) *testEnc { return e.int32(int32(n)) }
func (e *testEnc) int32(v int32) *testEnc {
	e.b = append(e.b, byte(v>>24), byte(v>>16), byte(v>>8), byte(v))
	return e
}
func (e *testEnc) str(s string) *testEnc {
	e.int16(int16(len(s)))
	e.b = append(e.b, s...)
	return e
}
func (e *testEnc) bytes(b []byte) *testEnc {
	e.int32(int32(len(b)))
	e.b = append(e.b, b...)
	return e
}
func (e *testEnc) data() []byte { return e.b }
