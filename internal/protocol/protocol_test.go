package protocol

import (
	"bytes"
	"reflect"
	"testing"
)

func sp(s string) *string { return &s }

func TestRequestHeaderClassicAndFlexible(t *testing.T) {
	h := RequestHeader{APIKey: APIMetadata, APIVersion: 4, CorrelationID: 7, ClientID: sp("cli")}
	e := NewEncoder()
	h.Encode(e)
	d := NewDecoder(e.Data())
	gotKey := d.Int16()
	gotVer := d.Int16()
	got, err := ParseRequestHeader(d, gotKey, gotVer)
	if err != nil {
		t.Fatal(err)
	}
	if got.CorrelationID != 7 || got.ClientID == nil || *got.ClientID != "cli" || got.APIKey != APIMetadata {
		t.Fatalf("classic header roundtrip: %+v", got)
	}
	if d.Remaining() != 0 {
		t.Fatalf("%d trailing bytes", d.Remaining())
	}

	fh := RequestHeader{APIKey: APIApiVersions, APIVersion: 3, CorrelationID: 9, ClientID: sp("modern")}
	e = NewEncoder()
	fh.Encode(e)
	d = NewDecoder(e.Data())
	k := d.Int16()
	v := d.Int16()
	got, err = ParseRequestHeader(d, k, v)
	if err != nil {
		t.Fatal(err)
	}
	if got.CorrelationID != 9 || got.ClientID == nil || *got.ClientID != "modern" {
		t.Fatalf("flexible header roundtrip: %+v", got)
	}
	if d.Remaining() != 0 {
		t.Fatalf("%d trailing bytes after tagged fields", d.Remaining())
	}
}

func TestFrame(t *testing.T) {
	h := RequestHeader{APIKey: APIProduce, APIVersion: 3, CorrelationID: 1, ClientID: sp("x")}
	f := Frame(h, []byte{1, 2, 3})
	if len(f) < 12 {
		t.Fatal("frame too short")
	}
	n := int(uint32(f[0])<<24 | uint32(f[1])<<16 | uint32(f[2])<<8 | uint32(f[3]))
	if n != len(f)-4 {
		t.Fatalf("frame length %d, payload %d", n, len(f)-4)
	}
}

func TestGoldenApiVersionsV0(t *testing.T) {
	// api key 18 (0x0012), version 0, correlation 0, client id "flux".
	raw := []byte{0x00, 0x12, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x04, 'f', 'l', 'u', 'x'}
	d := NewDecoder(raw)
	k := d.Int16()
	v := d.Int16()
	h, err := ParseRequestHeader(d, k, v)
	if err != nil {
		t.Fatal(err)
	}
	if h.APIKey != APIApiVersions || h.APIVersion != 0 || h.CorrelationID != 0 || h.ClientID == nil || *h.ClientID != "flux" {
		t.Fatalf("golden header decoded as %+v", h)
	}
}

func TestCodecPrimitives(t *testing.T) {
	e := NewEncoder()
	e.Int8(-5).Int16(-300).Int32(70000).Int64(-1 << 40).Bool(true)
	e.String("hello").NullableString(nil).Bytes([]byte{9, 8}).ArrayLen(2).Int32(7).Int32(8)
	d := NewDecoder(e.Data())
	if got := d.Int8(); got != -5 {
		t.Fatal(got)
	}
	if got := d.Int16(); got != -300 {
		t.Fatal(got)
	}
	if got := d.Int32(); got != 70000 {
		t.Fatal(got)
	}
	if got := d.Int64(); got != -1<<40 {
		t.Fatal(got)
	}
	if got := d.Bool(); !got {
		t.Fatal("bool")
	}
	if got := d.String(); got != "hello" {
		t.Fatal(got)
	}
	if got := d.NullableString(); got != nil {
		t.Fatal("nullable string")
	}
	if got := d.Bytes(); !bytes.Equal(got, []byte{9, 8}) {
		t.Fatal("bytes")
	}
	if got := d.ArrayLen(); got != 2 {
		t.Fatal(got)
	}
	if d.Int32() != 7 || d.Int32() != 8 {
		t.Fatal("array elements")
	}
	if err := d.Err(); err != nil {
		t.Fatal(err)
	}

	// Truncation must latch an error rather than panic.
	short := NewDecoder([]byte{0, 1})
	_ = short.Int32()
	if short.Err() == nil {
		t.Fatal("expected short read error")
	}
}

func TestCompactCodec(t *testing.T) {
	e := NewEncoder()
	e.CompactString("abc").CompactNullableString(nil).CompactArrayLen(2).Int32(7).Int32(8).TaggedFields()
	d := NewDecoder(e.Data())
	if got := d.CompactString(); got != "abc" {
		t.Fatal(got)
	}
	if got := d.CompactNullableString(); got != nil {
		t.Fatal("compact nullable")
	}
	if got := d.CompactArrayLen(); got != 2 {
		t.Fatal(got)
	}
	if d.Int32() != 7 || d.Int32() != 8 {
		t.Fatal("compact array elements")
	}
	d.TaggedFields()
	if err := d.Err(); err != nil {
		t.Fatal(err)
	}
}

func TestMetadataRoundtrip(t *testing.T) {
	for _, v := range []int16{0, 1, 2, 3, 4} {
		req := MetadataRequest{Topics: []string{"a", "b"}, AllowAutoCreate: true}
		e := NewEncoder()
		req.Encode(e, v)
		var got MetadataRequest
		if err := got.Decode(NewDecoder(e.Data()), v); err != nil {
			t.Fatal(err)
		}
		if !reflect.DeepEqual(req.Topics, got.Topics) || got.TopicsNull {
			t.Fatalf("v%d metadata request: %+v != %+v", v, req, got)
		}
		if v >= 4 && !got.AllowAutoCreate {
			t.Fatalf("v%d lost allow_auto_topic_creation", v)
		}

		resp := MetadataResponse{
			ClusterID: sp("c"), ControllerID: 1,
			Brokers: []BrokerNode{{NodeID: 1, Host: "h", Port: 9092, Rack: sp("r")}},
			Topics: []MetadataTopic{{Name: "a", Partitions: []MetadataPartition{{
				Partition: 0, LeaderID: 1, Replicas: []int32{1}, ISR: []int32{1},
			}}}},
		}
		e = NewEncoder()
		resp.Encode(e, v)
		var rgot MetadataResponse
		if err := rgot.Decode(NewDecoder(e.Data()), v); err != nil {
			t.Fatal(err)
		}
		if rgot.Brokers[0].NodeID != 1 || rgot.Topics[0].Partitions[0].Partition != 0 {
			t.Fatalf("v%d metadata response: %+v", v, rgot)
		}
	}
}

func TestMetadataV3StartsWithThrottleTime(t *testing.T) {
	// Metadata v3 added throttle_time_ms as the first response field. Encoding
	// it only from v4 shifts every later field for a v3 client.
	resp := MetadataResponse{
		ThrottleTimeMs: 7,
		Brokers:        []BrokerNode{{NodeID: 1, Host: "h", Port: 9092}},
	}
	e := NewEncoder()
	resp.Encode(e, 3)
	d := NewDecoder(e.Data())
	if got := d.Int32(); got != 7 {
		t.Fatalf("first v3 field = %d, want throttle 7", got)
	}
	if got := d.ArrayLen(); got != 1 {
		t.Fatalf("broker array length = %d, want 1", got)
	}
}

func TestProduceRoundtrip(t *testing.T) {
	for _, v := range []int16{0, 1, 2, 3} {
		req := ProduceRequest{Acks: -1, TimeoutMs: 1000, Topics: []ProduceTopic{{
			Name: "t", Partitions: []ProducePartition{{Index: 2, Records: []byte{1, 2, 3}}},
		}}}
		if v >= 3 {
			req.TransactionalID = sp("tx")
		}
		e := NewEncoder()
		req.Encode(e, v)
		var got ProduceRequest
		if err := got.Decode(NewDecoder(e.Data()), v); err != nil {
			t.Fatal(err)
		}
		if !reflect.DeepEqual(req, got) {
			t.Fatalf("v%d produce request: %+v != %+v", v, req, got)
		}

		resp := ProduceResponse{Topics: []ProduceTopicResponse{{
			Name: "t", Partitions: []ProducePartitionResponse{{Index: 2, BaseOffset: 99, LogAppendTimeMs: -1}},
		}}}
		e = NewEncoder()
		resp.Encode(e, v)
		var rgot ProduceResponse
		if err := rgot.Decode(NewDecoder(e.Data()), v); err != nil {
			t.Fatal(err)
		}
		if rgot.Topics[0].Partitions[0].BaseOffset != 99 {
			t.Fatalf("v%d produce response: %+v", v, rgot)
		}
	}
}

func TestFetchRoundtrip(t *testing.T) {
	for _, v := range []int16{0, 1, 2, 3, 4} {
		req := FetchRequest{ReplicaID: -1, MaxWaitMs: 500, MinBytes: 1, MaxBytes: 1 << 20,
			Topics: []FetchTopic{{Topic: "t", Partitions: []FetchPartition{{Partition: 0, FetchOffset: 5, MaxBytes: 4096}}}}}
		e := NewEncoder()
		req.Encode(e, v)
		var got FetchRequest
		if err := got.Decode(NewDecoder(e.Data()), v); err != nil {
			t.Fatal(err)
		}
		if got.Topics[0].Partitions[0].FetchOffset != 5 {
			t.Fatalf("v%d fetch request: %+v", v, got)
		}

		resp := FetchResponse{Topics: []FetchTopicResponse{{Topic: "t", Partitions: []FetchPartitionResponse{{
			Partition: 0, HighWatermark: 10, LastStableOffset: 10, Records: []byte{7},
		}}}}}
		e = NewEncoder()
		resp.Encode(e, v)
		var rgot FetchResponse
		if err := rgot.Decode(NewDecoder(e.Data()), v); err != nil {
			t.Fatal(err)
		}
		p := rgot.Topics[0].Partitions[0]
		if p.HighWatermark != 10 || !bytes.Equal(p.Records, []byte{7}) {
			t.Fatalf("v%d fetch response: %+v", v, p)
		}
	}
}

func TestListOffsetsRoundtrip(t *testing.T) {
	for _, v := range []int16{0, 1, 2} {
		req := ListOffsetsRequest{ReplicaID: -1, Topics: []ListOffsetsTopic{{Name: "t",
			Partitions: []ListOffsetsPartition{{Partition: 0, Timestamp: -1, MaxNumOffsets: 1}}}}}
		e := NewEncoder()
		req.Encode(e, v)
		var got ListOffsetsRequest
		if err := got.Decode(NewDecoder(e.Data()), v); err != nil {
			t.Fatal(err)
		}
		if got.Topics[0].Partitions[0].Timestamp != -1 {
			t.Fatalf("v%d list offsets request", v)
		}
		resp := ListOffsetsResponse{Topics: []ListOffsetsTopicResponse{{Name: "t",
			Partitions: []ListOffsetsPartitionResponse{{Partition: 0, Offset: 12, OldOffsets: []int64{12}}}}}}
		e = NewEncoder()
		resp.Encode(e, v)
		var rgot ListOffsetsResponse
		if err := rgot.Decode(NewDecoder(e.Data()), v); err != nil {
			t.Fatal(err)
		}
		p := rgot.Topics[0].Partitions[0]
		if v == 0 {
			if len(p.OldOffsets) != 1 || p.OldOffsets[0] != 12 {
				t.Fatalf("v0 list offsets response: %+v", p)
			}
		} else if p.Offset != 12 {
			t.Fatalf("v%d list offsets response: %+v", v, p)
		}
	}
}

func TestGroupAPIRoundtrips(t *testing.T) {
	join := JoinGroupRequest{GroupID: "g", SessionTimeoutMs: 10000, RebalanceTimeoutMs: 30000,
		MemberID: "m", ProtocolType: "consumer",
		Protocols: []GroupProtocol{{Name: "range", Metadata: []byte{1, 2}}}}
	for _, v := range []int16{0, 1, 2} {
		e := NewEncoder()
		join.Encode(e, v)
		var got JoinGroupRequest
		if err := got.Decode(NewDecoder(e.Data()), v); err != nil {
			t.Fatal(err)
		}
		if got.GroupID != "g" || got.Protocols[0].Name != "range" {
			t.Fatalf("v%d join group", v)
		}
		jr := JoinGroupResponse{GenerationID: 3, ProtocolName: "range", Leader: "m", MemberID: "m",
			Members: []JoinGroupMember{{MemberID: "m", Metadata: []byte{1}}}}
		e = NewEncoder()
		jr.Encode(e, v)
		var jgot JoinGroupResponse
		if err := jgot.Decode(NewDecoder(e.Data()), v); err != nil {
			t.Fatal(err)
		}
		if jgot.GenerationID != 3 || len(jgot.Members) != 1 {
			t.Fatalf("v%d join group response", v)
		}
	}

	sync := SyncGroupRequest{GroupID: "g", Generation: 2, MemberID: "m",
		Assignments: []SyncAssignment{{MemberID: "m", Assignment: []byte{3}}}}
	for _, v := range []int16{0, 1} {
		e := NewEncoder()
		sync.Encode(e, v)
		var got SyncGroupRequest
		if err := got.Decode(NewDecoder(e.Data()), v); err != nil {
			t.Fatal(err)
		}
		if got.Generation != 2 || len(got.Assignments) != 1 {
			t.Fatalf("v%d sync group", v)
		}
		sr := SyncGroupResponse{Assignment: []byte{3}}
		e = NewEncoder()
		sr.Encode(e, v)
		var sgot SyncGroupResponse
		if err := sgot.Decode(NewDecoder(e.Data()), v); err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(sgot.Assignment, []byte{3}) {
			t.Fatalf("v%d sync response", v)
		}
	}

	for _, v := range []int16{0, 1} {
		hb := HeartbeatRequest{GroupID: "g", Generation: 1, MemberID: "m"}
		e := NewEncoder()
		hb.Encode(e, v)
		var hgot HeartbeatRequest
		if err := hgot.Decode(NewDecoder(e.Data()), v); err != nil {
			t.Fatal(err)
		}
		if hgot.MemberID != "m" {
			t.Fatalf("v%d heartbeat", v)
		}
		hr := HeartbeatResponse{ErrorCode: ErrRebalanceInProgress}
		e = NewEncoder()
		hr.Encode(e, v)
		var hresp HeartbeatResponse
		if err := hresp.Decode(NewDecoder(e.Data()), v); err != nil {
			t.Fatal(err)
		}
		if hresp.ErrorCode != ErrRebalanceInProgress {
			t.Fatalf("v%d heartbeat response", v)
		}

		lv := LeaveGroupRequest{GroupID: "g", MemberID: "m"}
		e = NewEncoder()
		lv.Encode(e, v)
		var lgot LeaveGroupRequest
		if err := lgot.Decode(NewDecoder(e.Data()), v); err != nil {
			t.Fatal(err)
		}
		if lgot.GroupID != "g" {
			t.Fatalf("v%d leave", v)
		}
	}
}

func TestOffsetAPIRoundtrips(t *testing.T) {
	for _, v := range []int16{0, 1, 2} {
		commit := OffsetCommitRequest{GroupID: "g", Generation: 1, MemberID: "m", RetentionTimeMs: -1,
			Topics: []OffsetCommitTopic{{Name: "t", Partitions: []OffsetCommitPartition{{Partition: 0, Offset: 42, Metadata: sp("md")}}}}}
		e := NewEncoder()
		commit.Encode(e, v)
		var got OffsetCommitRequest
		if err := got.Decode(NewDecoder(e.Data()), v); err != nil {
			t.Fatal(err)
		}
		if got.Topics[0].Partitions[0].Offset != 42 {
			t.Fatalf("v%d commit", v)
		}
		cr := OffsetCommitResponse{Topics: []OffsetCommitTopicResponse{{Name: "t",
			Partitions: []OffsetCommitPartitionResponse{{Partition: 0, ErrorCode: ErrIllegalGeneration}}}}}
		e = NewEncoder()
		cr.Encode(e, v)
		var cgot OffsetCommitResponse
		if err := cgot.Decode(NewDecoder(e.Data()), v); err != nil {
			t.Fatal(err)
		}
		if cgot.Topics[0].Partitions[0].ErrorCode != ErrIllegalGeneration {
			t.Fatalf("v%d commit response", v)
		}
	}

	for _, v := range []int16{0, 1} {
		fetch := OffsetFetchRequest{GroupID: "g", Topics: []OffsetFetchTopic{{Name: "t", Partitions: []int32{0, 1}}}}
		e := NewEncoder()
		fetch.Encode(e, v)
		var got OffsetFetchRequest
		if err := got.Decode(NewDecoder(e.Data()), v); err != nil {
			t.Fatal(err)
		}
		if len(got.Topics[0].Partitions) != 2 {
			t.Fatalf("v%d offset fetch", v)
		}
		fr := OffsetFetchResponse{Topics: []OffsetFetchTopicResponse{{Name: "t",
			Partitions: []OffsetFetchPartitionResponse{{Partition: 0, Offset: 5, Metadata: sp("m"), ErrorCode: ErrNone}}}}}
		e = NewEncoder()
		fr.Encode(e, v)
		var fgot OffsetFetchResponse
		if err := fgot.Decode(NewDecoder(e.Data()), v); err != nil {
			t.Fatal(err)
		}
		if fgot.Topics[0].Partitions[0].Offset != 5 {
			t.Fatalf("v%d offset fetch response", v)
		}
	}
}

func TestAdminAPIRoundtrips(t *testing.T) {
	for _, v := range []int16{0, 1, 2} {
		req := CreateTopicsRequest{Topics: []CreatableTopic{{Name: "t", NumPartitions: 3, ReplicationFactor: 1}},
			TimeoutMs: 1000, ValidateOnly: v >= 1}
		e := NewEncoder()
		req.Encode(e, v)
		var got CreateTopicsRequest
		if err := got.Decode(NewDecoder(e.Data()), v); err != nil {
			t.Fatal(err)
		}
		if got.Topics[0].NumPartitions != 3 {
			t.Fatalf("v%d create topics", v)
		}
		resp := CreateTopicsResponse{Topics: []CreatableTopicResult{{Name: "t", ErrorCode: ErrNone}}}
		e = NewEncoder()
		resp.Encode(e, v)
		var rgot CreateTopicsResponse
		if err := rgot.Decode(NewDecoder(e.Data()), v); err != nil {
			t.Fatal(err)
		}
		if rgot.Topics[0].Name != "t" {
			t.Fatalf("v%d create topics response", v)
		}
	}

	fc := FindCoordinatorRequest{Key: "g", KeyType: 0}
	for _, v := range []int16{0, 1} {
		e := NewEncoder()
		fc.Encode(e, v)
		var got FindCoordinatorRequest
		if err := got.Decode(NewDecoder(e.Data()), v); err != nil {
			t.Fatal(err)
		}
		if got.Key != "g" {
			t.Fatalf("v%d find coordinator", v)
		}
		fr := FindCoordinatorResponse{NodeID: 1, Host: "h", Port: 9092}
		e = NewEncoder()
		fr.Encode(e, v)
		var rgot FindCoordinatorResponse
		if err := rgot.Decode(NewDecoder(e.Data()), v); err != nil {
			t.Fatal(err)
		}
		if rgot.Port != 9092 {
			t.Fatalf("v%d find coordinator response", v)
		}
	}

	lg := ListGroupsRequest{}
	for _, v := range []int16{0, 1} {
		e := NewEncoder()
		lg.Encode(e, v)
		var got ListGroupsRequest
		if err := got.Decode(NewDecoder(e.Data()), v); err != nil {
			t.Fatal(err)
		}
		lr := ListGroupsResponse{Groups: []ListedGroup{{GroupID: "g", ProtocolType: "consumer"}}}
		e = NewEncoder()
		lr.Encode(e, v)
		var rgot ListGroupsResponse
		if err := rgot.Decode(NewDecoder(e.Data()), v); err != nil {
			t.Fatal(err)
		}
		if rgot.Groups[0].GroupID != "g" {
			t.Fatalf("v%d list groups", v)
		}

		dg := DescribeGroupsRequest{Groups: []string{"g"}}
		e = NewEncoder()
		dg.Encode(e, v)
		var dgot DescribeGroupsRequest
		if err := dgot.Decode(NewDecoder(e.Data()), v); err != nil {
			t.Fatal(err)
		}
		dr := DescribeGroupsResponse{Groups: []DescribedGroup{{GroupID: "g", State: "Stable",
			Members: []DescribedMember{{MemberID: "m", Assignment: []byte{1}}}}}}
		e = NewEncoder()
		dr.Encode(e, v)
		var rgot2 DescribeGroupsResponse
		if err := rgot2.Decode(NewDecoder(e.Data()), v); err != nil {
			t.Fatal(err)
		}
		if rgot2.Groups[0].State != "Stable" {
			t.Fatalf("v%d describe groups", v)
		}
	}

	ip := InitProducerIDRequest{TransactionTimeoutMs: 1000}
	e := NewEncoder()
	ip.Encode(e, 0)
	var igot InitProducerIDRequest
	if err := igot.Decode(NewDecoder(e.Data()), 0); err != nil {
		t.Fatal(err)
	}
	if igot.TransactionTimeoutMs != 1000 {
		t.Fatal("init producer id")
	}
	ir := InitProducerIDResponse{ProducerID: 5, ProducerEpoch: 1}
	e = NewEncoder()
	ir.Encode(e, 0)
	var irgot InitProducerIDResponse
	if err := irgot.Decode(NewDecoder(e.Data()), 0); err != nil {
		t.Fatal(err)
	}
	if irgot.ProducerID != 5 {
		t.Fatal("init producer id response")
	}
}

func TestApiVersionsFlexibleRoundtrip(t *testing.T) {
	req := ApiVersionsRequest{ClientSoftwareName: "flux", ClientSoftwareVersion: "1.0"}
	e := NewEncoder()
	req.Encode(e, 3)
	var got ApiVersionsRequest
	if err := got.Decode(NewDecoder(e.Data()), 3); err != nil {
		t.Fatal(err)
	}
	if got.ClientSoftwareName != "flux" {
		t.Fatalf("v3 api versions request: %+v", got)
	}
	resp := ApiVersionsResponse{ErrorCode: ErrNone, APIs: []APIVersion{{APIKey: 0, MaxVersion: 3}}}
	e = NewEncoder()
	resp.Encode(e, 3)
	var rgot ApiVersionsResponse
	if err := rgot.Decode(NewDecoder(e.Data()), 3); err != nil {
		t.Fatal(err)
	}
	if len(rgot.APIs) != 1 || rgot.APIs[0].MaxVersion != 3 {
		t.Fatalf("v3 api versions response: %+v", rgot)
	}
}

func TestSupportedVersionTable(t *testing.T) {
	seen := make(map[int16]bool)
	for _, v := range SupportedVersions {
		if seen[v.API] {
			t.Fatalf("duplicate api %d", v.API)
		}
		seen[v.API] = true
		if v.Min > v.Max {
			t.Fatalf("api %d has min>max", v.API)
		}
	}
	for _, k := range []int16{APIProduce, APIFetch, APIListOffsets, APIMetadata, APIOffsetCommit,
		APIOffsetFetch, APIFindCoordinator, APIJoinGroup, APIHeartbeat, APILeaveGroup,
		APISyncGroup, APICreateTopics, APIApiVersions, APIInitProducerID} {
		if !seen[k] {
			t.Fatalf("api %d not advertised", k)
		}
	}
}
