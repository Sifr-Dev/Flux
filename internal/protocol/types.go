package protocol

// This file contains the versioned request and response structs for the Kafka
// API subset Flux implements. Field order and version gates follow the Apache
// Kafka message schemas (clients/src/main/resources/common/message).

// ---------------------------------------------------------------------------
// ApiVersions (18): v0-v2 classic, v3 flexible request/response.
// ---------------------------------------------------------------------------

// APIVersion is one entry in the ApiVersions response.
type APIVersion struct {
	APIKey     int16
	MinVersion int16
	MaxVersion int16
}

// ApiVersionsRequest has no fields before v3.
type ApiVersionsRequest struct {
	ClientSoftwareName    string
	ClientSoftwareVersion string
}

// Decode parses an ApiVersions request body.
func (r *ApiVersionsRequest) Decode(d *Decoder, v int16) error {
	if v >= 3 {
		r.ClientSoftwareName = d.CompactString()
		r.ClientSoftwareVersion = d.CompactString()
		d.TaggedFields()
	}
	return d.Err()
}

// Encode serializes an ApiVersions request body.
func (r *ApiVersionsRequest) Encode(e *Encoder, v int16) {
	if v >= 3 {
		e.CompactString(r.ClientSoftwareName)
		e.CompactString(r.ClientSoftwareVersion)
		e.TaggedFields()
	}
}

// ApiVersionsResponse lists supported API versions.
type ApiVersionsResponse struct {
	ErrorCode      ErrorCode
	APIs           []APIVersion
	ThrottleTimeMs int32
}

// Encode serializes an ApiVersions response body.
func (r *ApiVersionsResponse) Encode(e *Encoder, v int16) {
	if v < 0 || v > 3 {
		v = 0
	}
	e.Int16(int16(r.ErrorCode))
	if v >= 3 {
		e.CompactArrayLen(len(r.APIs))
		for _, a := range r.APIs {
			e.Int16(a.APIKey).Int16(a.MinVersion).Int16(a.MaxVersion)
			e.TaggedFields()
		}
		e.Int32(r.ThrottleTimeMs)
		e.TaggedFields()
		return
	}
	e.ArrayLen(len(r.APIs))
	for _, a := range r.APIs {
		e.Int16(a.APIKey).Int16(a.MinVersion).Int16(a.MaxVersion)
	}
	if v >= 1 {
		e.Int32(r.ThrottleTimeMs)
	}
}

// Decode parses an ApiVersions response body.
func (r *ApiVersionsResponse) Decode(d *Decoder, v int16) error {
	r.ErrorCode = ErrorCode(d.Int16())
	if v >= 3 {
		n := d.CompactArrayLen()
		for i := 0; i < n; i++ {
			var a APIVersion
			a.APIKey = d.Int16()
			a.MinVersion = d.Int16()
			a.MaxVersion = d.Int16()
			d.TaggedFields()
			r.APIs = append(r.APIs, a)
		}
		r.ThrottleTimeMs = d.Int32()
		d.TaggedFields()
		return d.Err()
	}
	n := d.ArrayLen()
	for i := 0; i < n; i++ {
		var a APIVersion
		a.APIKey = d.Int16()
		a.MinVersion = d.Int16()
		a.MaxVersion = d.Int16()
		r.APIs = append(r.APIs, a)
	}
	if v >= 1 {
		r.ThrottleTimeMs = d.Int32()
	}
	return d.Err()
}

// ---------------------------------------------------------------------------
// Metadata (3): v0-v4.
// ---------------------------------------------------------------------------

// MetadataRequest asks for cluster and topic metadata.
type MetadataRequest struct {
	Topics          []string
	TopicsNull      bool
	AllowAutoCreate bool
}

// Decode parses a Metadata request body.
func (r *MetadataRequest) Decode(d *Decoder, v int16) error {
	n := d.ArrayLen()
	r.TopicsNull = n < 0
	for i := 0; i < n; i++ {
		r.Topics = append(r.Topics, d.String())
	}
	if v >= 4 {
		r.AllowAutoCreate = d.Bool()
	}
	return d.Err()
}

// Encode serializes a Metadata request body.
func (r *MetadataRequest) Encode(e *Encoder, v int16) {
	if r.TopicsNull {
		e.ArrayLen(-1)
	} else {
		e.ArrayLen(len(r.Topics))
		for _, t := range r.Topics {
			e.String(t)
		}
	}
	if v >= 4 {
		e.Bool(r.AllowAutoCreate)
	}
}

// BrokerNode is a broker entry in a metadata response.
type BrokerNode struct {
	NodeID int32
	Host   string
	Port   int32
	Rack   *string
}

// MetadataPartition is one partition's metadata.
type MetadataPartition struct {
	ErrorCode ErrorCode
	Partition int32
	LeaderID  int32
	Replicas  []int32
	ISR       []int32
	Offline   []int32
}

// MetadataTopic is one topic's metadata.
type MetadataTopic struct {
	ErrorCode  ErrorCode
	Name       string
	IsInternal bool
	Partitions []MetadataPartition
}

// MetadataResponse returns cluster and topic metadata.
type MetadataResponse struct {
	ThrottleTimeMs int32
	Brokers        []BrokerNode
	ClusterID      *string
	ControllerID   int32
	Topics         []MetadataTopic
}

// Encode serializes a Metadata response body.
func (r *MetadataResponse) Encode(e *Encoder, v int16) {
	if v >= 3 {
		e.Int32(r.ThrottleTimeMs)
	}
	e.ArrayLen(len(r.Brokers))
	for _, b := range r.Brokers {
		e.Int32(b.NodeID).String(b.Host).Int32(b.Port)
		if v >= 1 {
			e.NullableString(b.Rack)
		}
	}
	if v >= 2 {
		e.NullableString(r.ClusterID)
	}
	if v >= 1 {
		e.Int32(r.ControllerID)
	}
	e.ArrayLen(len(r.Topics))
	for _, t := range r.Topics {
		e.Int16(int16(t.ErrorCode)).String(t.Name)
		if v >= 1 {
			e.Bool(t.IsInternal)
		}
		e.ArrayLen(len(t.Partitions))
		for _, p := range t.Partitions {
			e.Int16(int16(p.ErrorCode)).Int32(p.Partition).Int32(p.LeaderID)
			e.ArrayLen(len(p.Replicas))
			for _, id := range p.Replicas {
				e.Int32(id)
			}
			e.ArrayLen(len(p.ISR))
			for _, id := range p.ISR {
				e.Int32(id)
			}
		}
	}
}

// Decode parses a Metadata response body.
func (r *MetadataResponse) Decode(d *Decoder, v int16) error {
	if v >= 3 {
		r.ThrottleTimeMs = d.Int32()
	}
	nb := d.ArrayLen()
	for i := 0; i < nb; i++ {
		var b BrokerNode
		b.NodeID = d.Int32()
		b.Host = d.String()
		b.Port = d.Int32()
		if v >= 1 {
			b.Rack = d.NullableString()
		}
		r.Brokers = append(r.Brokers, b)
	}
	if v >= 2 {
		r.ClusterID = d.NullableString()
	}
	if v >= 1 {
		r.ControllerID = d.Int32()
	}
	nt := d.ArrayLen()
	for i := 0; i < nt; i++ {
		var t MetadataTopic
		t.ErrorCode = ErrorCode(d.Int16())
		t.Name = d.String()
		if v >= 1 {
			t.IsInternal = d.Bool()
		}
		np := d.ArrayLen()
		for j := 0; j < np; j++ {
			var p MetadataPartition
			p.ErrorCode = ErrorCode(d.Int16())
			p.Partition = d.Int32()
			p.LeaderID = d.Int32()
			nr := d.ArrayLen()
			for k := 0; k < nr; k++ {
				p.Replicas = append(p.Replicas, d.Int32())
			}
			ni := d.ArrayLen()
			for k := 0; k < ni; k++ {
				p.ISR = append(p.ISR, d.Int32())
			}
			t.Partitions = append(t.Partitions, p)
		}
		r.Topics = append(r.Topics, t)
	}
	return d.Err()
}

// ---------------------------------------------------------------------------
// Produce (0): v0-v3.
// ---------------------------------------------------------------------------

// ProducePartition is one partition in a produce request.
type ProducePartition struct {
	Index   int32
	Records []byte
}

// ProduceTopic is one topic in a produce request.
type ProduceTopic struct {
	Name       string
	Partitions []ProducePartition
}

// ProduceRequest appends record batches.
type ProduceRequest struct {
	TransactionalID *string
	Acks            int16
	TimeoutMs       int32
	Topics          []ProduceTopic
}

// Decode parses a Produce request body.
func (r *ProduceRequest) Decode(d *Decoder, v int16) error {
	if v >= 3 {
		r.TransactionalID = d.NullableString()
	}
	r.Acks = d.Int16()
	r.TimeoutMs = d.Int32()
	nt := d.ArrayLen()
	for i := 0; i < nt; i++ {
		var t ProduceTopic
		t.Name = d.String()
		np := d.ArrayLen()
		for j := 0; j < np; j++ {
			var p ProducePartition
			p.Index = d.Int32()
			p.Records = d.Bytes()
			t.Partitions = append(t.Partitions, p)
		}
		r.Topics = append(r.Topics, t)
	}
	return d.Err()
}

// Encode serializes a Produce request body.
func (r *ProduceRequest) Encode(e *Encoder, v int16) {
	if v >= 3 {
		e.NullableString(r.TransactionalID)
	}
	e.Int16(r.Acks).Int32(r.TimeoutMs)
	e.ArrayLen(len(r.Topics))
	for _, t := range r.Topics {
		e.String(t.Name)
		e.ArrayLen(len(t.Partitions))
		for _, p := range t.Partitions {
			e.Int32(p.Index).Bytes(p.Records)
		}
	}
}

// ProducePartitionResponse is one partition's produce result.
type ProducePartitionResponse struct {
	Index           int32
	ErrorCode       ErrorCode
	BaseOffset      int64
	LogAppendTimeMs int64
}

// ProduceTopicResponse is one topic's produce result.
type ProduceTopicResponse struct {
	Name       string
	Partitions []ProducePartitionResponse
}

// ProduceResponse acknowledges produce requests.
type ProduceResponse struct {
	Topics         []ProduceTopicResponse
	ThrottleTimeMs int32
}

// Encode serializes a Produce response body.
func (r *ProduceResponse) Encode(e *Encoder, v int16) {
	e.ArrayLen(len(r.Topics))
	for _, t := range r.Topics {
		e.String(t.Name)
		e.ArrayLen(len(t.Partitions))
		for _, p := range t.Partitions {
			e.Int32(p.Index).Int16(int16(p.ErrorCode)).Int64(p.BaseOffset)
			if v >= 2 {
				e.Int64(p.LogAppendTimeMs)
			}
		}
	}
	if v >= 1 {
		e.Int32(r.ThrottleTimeMs)
	}
}

// Decode parses a Produce response body.
func (r *ProduceResponse) Decode(d *Decoder, v int16) error {
	nt := d.ArrayLen()
	for i := 0; i < nt; i++ {
		var t ProduceTopicResponse
		t.Name = d.String()
		np := d.ArrayLen()
		for j := 0; j < np; j++ {
			var p ProducePartitionResponse
			p.Index = d.Int32()
			p.ErrorCode = ErrorCode(d.Int16())
			p.BaseOffset = d.Int64()
			if v >= 2 {
				p.LogAppendTimeMs = d.Int64()
			}
			t.Partitions = append(t.Partitions, p)
		}
		r.Topics = append(r.Topics, t)
	}
	if v >= 1 {
		r.ThrottleTimeMs = d.Int32()
	}
	return d.Err()
}

// ---------------------------------------------------------------------------
// Fetch (1): v0-v4.
// ---------------------------------------------------------------------------

// FetchPartition is one partition in a fetch request.
type FetchPartition struct {
	Partition   int32
	FetchOffset int64
	MaxBytes    int32
}

// FetchTopic is one topic in a fetch request.
type FetchTopic struct {
	Topic      string
	Partitions []FetchPartition
}

// FetchRequest reads records.
type FetchRequest struct {
	ReplicaID      int32
	MaxWaitMs      int32
	MinBytes       int32
	MaxBytes       int32
	IsolationLevel int8
	Topics         []FetchTopic
}

// Decode parses a Fetch request body.
func (r *FetchRequest) Decode(d *Decoder, v int16) error {
	r.ReplicaID = d.Int32()
	r.MaxWaitMs = d.Int32()
	r.MinBytes = d.Int32()
	if v >= 3 {
		r.MaxBytes = d.Int32()
	}
	if v >= 4 {
		r.IsolationLevel = d.Int8()
	}
	nt := d.ArrayLen()
	for i := 0; i < nt; i++ {
		var t FetchTopic
		t.Topic = d.String()
		np := d.ArrayLen()
		for j := 0; j < np; j++ {
			var p FetchPartition
			p.Partition = d.Int32()
			p.FetchOffset = d.Int64()
			p.MaxBytes = d.Int32()
			t.Partitions = append(t.Partitions, p)
		}
		r.Topics = append(r.Topics, t)
	}
	return d.Err()
}

// Encode serializes a Fetch request body.
func (r *FetchRequest) Encode(e *Encoder, v int16) {
	e.Int32(r.ReplicaID).Int32(r.MaxWaitMs).Int32(r.MinBytes)
	if v >= 3 {
		e.Int32(r.MaxBytes)
	}
	if v >= 4 {
		e.Int8(r.IsolationLevel)
	}
	e.ArrayLen(len(r.Topics))
	for _, t := range r.Topics {
		e.String(t.Topic)
		e.ArrayLen(len(t.Partitions))
		for _, p := range t.Partitions {
			e.Int32(p.Partition).Int64(p.FetchOffset).Int32(p.MaxBytes)
		}
	}
}

// FetchPartitionResponse is one partition's fetch result.
type FetchPartitionResponse struct {
	Partition        int32
	ErrorCode        ErrorCode
	HighWatermark    int64
	LastStableOffset int64
	Records          []byte
}

// FetchTopicResponse is one topic's fetch result.
type FetchTopicResponse struct {
	Topic      string
	Partitions []FetchPartitionResponse
}

// FetchResponse carries record batches.
type FetchResponse struct {
	ThrottleTimeMs int32
	Topics         []FetchTopicResponse
}

// Encode serializes a Fetch response body.
func (r *FetchResponse) Encode(e *Encoder, v int16) {
	if v >= 1 {
		e.Int32(r.ThrottleTimeMs)
	}
	e.ArrayLen(len(r.Topics))
	for _, t := range r.Topics {
		e.String(t.Topic)
		e.ArrayLen(len(t.Partitions))
		for _, p := range t.Partitions {
			e.Int32(p.Partition).Int16(int16(p.ErrorCode)).Int64(p.HighWatermark)
			if v >= 4 {
				e.Int64(p.LastStableOffset)
				e.ArrayLen(-1) // aborted transactions: null
			}
			if p.Records == nil {
				e.Bytes(nil)
			} else {
				e.Bytes(p.Records)
			}
		}
	}
}

// Decode parses a Fetch response body.
func (r *FetchResponse) Decode(d *Decoder, v int16) error {
	if v >= 1 {
		r.ThrottleTimeMs = d.Int32()
	}
	nt := d.ArrayLen()
	for i := 0; i < nt; i++ {
		var t FetchTopicResponse
		t.Topic = d.String()
		np := d.ArrayLen()
		for j := 0; j < np; j++ {
			var p FetchPartitionResponse
			p.Partition = d.Int32()
			p.ErrorCode = ErrorCode(d.Int16())
			p.HighWatermark = d.Int64()
			if v >= 4 {
				p.LastStableOffset = d.Int64()
				na := d.ArrayLen()
				for k := 0; k < na; k++ {
					_ = d.Int64()
					_ = d.Int64()
				}
			}
			p.Records = d.Bytes()
			t.Partitions = append(t.Partitions, p)
		}
		r.Topics = append(r.Topics, t)
	}
	return d.Err()
}

// ---------------------------------------------------------------------------
// ListOffsets (2): v0-v2.
// ---------------------------------------------------------------------------

// ListOffsetsPartition requests an offset for one partition.
type ListOffsetsPartition struct {
	Partition     int32
	Timestamp     int64
	MaxNumOffsets int32
}

// ListOffsetsTopic is one topic in a ListOffsets request.
type ListOffsetsTopic struct {
	Name       string
	Partitions []ListOffsetsPartition
}

// ListOffsetsRequest resolves offsets by timestamp.
type ListOffsetsRequest struct {
	ReplicaID      int32
	IsolationLevel int8
	Topics         []ListOffsetsTopic
}

// Decode parses a ListOffsets request body.
func (r *ListOffsetsRequest) Decode(d *Decoder, v int16) error {
	r.ReplicaID = d.Int32()
	if v >= 2 {
		r.IsolationLevel = d.Int8()
	}
	nt := d.ArrayLen()
	for i := 0; i < nt; i++ {
		var t ListOffsetsTopic
		t.Name = d.String()
		np := d.ArrayLen()
		for j := 0; j < np; j++ {
			var p ListOffsetsPartition
			p.Partition = d.Int32()
			p.Timestamp = d.Int64()
			if v == 0 {
				p.MaxNumOffsets = d.Int32()
			}
			t.Partitions = append(t.Partitions, p)
		}
		r.Topics = append(r.Topics, t)
	}
	return d.Err()
}

// Encode serializes a ListOffsets request body.
func (r *ListOffsetsRequest) Encode(e *Encoder, v int16) {
	e.Int32(r.ReplicaID)
	if v >= 2 {
		e.Int8(r.IsolationLevel)
	}
	e.ArrayLen(len(r.Topics))
	for _, t := range r.Topics {
		e.String(t.Name)
		e.ArrayLen(len(t.Partitions))
		for _, p := range t.Partitions {
			e.Int32(p.Partition).Int64(p.Timestamp)
			if v == 0 {
				e.Int32(p.MaxNumOffsets)
			}
		}
	}
}

// ListOffsetsPartitionResponse resolves one partition.
type ListOffsetsPartitionResponse struct {
	Partition  int32
	ErrorCode  ErrorCode
	Timestamp  int64
	Offset     int64
	OldOffsets []int64
}

// ListOffsetsTopicResponse resolves one topic.
type ListOffsetsTopicResponse struct {
	Name       string
	Partitions []ListOffsetsPartitionResponse
}

// ListOffsetsResponse carries resolved offsets.
type ListOffsetsResponse struct {
	ThrottleTimeMs int32
	Topics         []ListOffsetsTopicResponse
}

// Encode serializes a ListOffsets response body.
func (r *ListOffsetsResponse) Encode(e *Encoder, v int16) {
	if v >= 2 {
		e.Int32(r.ThrottleTimeMs)
	}
	e.ArrayLen(len(r.Topics))
	for _, t := range r.Topics {
		e.String(t.Name)
		e.ArrayLen(len(t.Partitions))
		for _, p := range t.Partitions {
			e.Int32(p.Partition).Int16(int16(p.ErrorCode))
			if v == 0 {
				e.ArrayLen(len(p.OldOffsets))
				for _, o := range p.OldOffsets {
					e.Int64(o)
				}
			} else {
				e.Int64(p.Timestamp).Int64(p.Offset)
			}
		}
	}
}

// Decode parses a ListOffsets response body.
func (r *ListOffsetsResponse) Decode(d *Decoder, v int16) error {
	if v >= 2 {
		r.ThrottleTimeMs = d.Int32()
	}
	nt := d.ArrayLen()
	for i := 0; i < nt; i++ {
		var t ListOffsetsTopicResponse
		t.Name = d.String()
		np := d.ArrayLen()
		for j := 0; j < np; j++ {
			var p ListOffsetsPartitionResponse
			p.Partition = d.Int32()
			p.ErrorCode = ErrorCode(d.Int16())
			if v == 0 {
				n := d.ArrayLen()
				for k := 0; k < n; k++ {
					p.OldOffsets = append(p.OldOffsets, d.Int64())
				}
			} else {
				p.Timestamp = d.Int64()
				p.Offset = d.Int64()
			}
			t.Partitions = append(t.Partitions, p)
		}
		r.Topics = append(r.Topics, t)
	}
	return d.Err()
}

// ---------------------------------------------------------------------------
// FindCoordinator (10): v0-v1.
// ---------------------------------------------------------------------------

// FindCoordinatorRequest locates the group coordinator.
type FindCoordinatorRequest struct {
	Key     string
	KeyType int8
}

// Decode parses a FindCoordinator request body.
func (r *FindCoordinatorRequest) Decode(d *Decoder, v int16) error {
	r.Key = d.String()
	if v >= 1 {
		r.KeyType = d.Int8()
	}
	return d.Err()
}

// Encode serializes a FindCoordinator request body.
func (r *FindCoordinatorRequest) Encode(e *Encoder, v int16) {
	e.String(r.Key)
	if v >= 1 {
		e.Int8(r.KeyType)
	}
}

// FindCoordinatorResponse returns the coordinator location.
type FindCoordinatorResponse struct {
	ThrottleTimeMs int32
	ErrorCode      ErrorCode
	ErrorMessage   *string
	NodeID         int32
	Host           string
	Port           int32
}

// Encode serializes a FindCoordinator response body.
func (r *FindCoordinatorResponse) Encode(e *Encoder, v int16) {
	if v >= 1 {
		e.Int32(r.ThrottleTimeMs)
	}
	e.Int16(int16(r.ErrorCode))
	if v >= 1 {
		e.NullableString(r.ErrorMessage)
	}
	e.Int32(r.NodeID).String(r.Host).Int32(r.Port)
}

// Decode parses a FindCoordinator response body.
func (r *FindCoordinatorResponse) Decode(d *Decoder, v int16) error {
	if v >= 1 {
		r.ThrottleTimeMs = d.Int32()
	}
	r.ErrorCode = ErrorCode(d.Int16())
	if v >= 1 {
		r.ErrorMessage = d.NullableString()
	}
	r.NodeID = d.Int32()
	r.Host = d.String()
	r.Port = d.Int32()
	return d.Err()
}

// ---------------------------------------------------------------------------
// JoinGroup (11): v0-v2.
// ---------------------------------------------------------------------------

// GroupProtocol is a member's subscription metadata for one protocol.
type GroupProtocol struct {
	Name     string
	Metadata []byte
}

// JoinGroupRequest joins a consumer group.
type JoinGroupRequest struct {
	GroupID            string
	SessionTimeoutMs   int32
	RebalanceTimeoutMs int32
	MemberID           string
	ProtocolType       string
	Protocols          []GroupProtocol
}

// Decode parses a JoinGroup request body.
func (r *JoinGroupRequest) Decode(d *Decoder, v int16) error {
	r.GroupID = d.String()
	r.SessionTimeoutMs = d.Int32()
	if v >= 1 {
		r.RebalanceTimeoutMs = d.Int32()
	} else {
		r.RebalanceTimeoutMs = r.SessionTimeoutMs
	}
	r.MemberID = d.String()
	r.ProtocolType = d.String()
	n := d.ArrayLen()
	for i := 0; i < n; i++ {
		var p GroupProtocol
		p.Name = d.String()
		p.Metadata = d.Bytes()
		r.Protocols = append(r.Protocols, p)
	}
	return d.Err()
}

// Encode serializes a JoinGroup request body.
func (r *JoinGroupRequest) Encode(e *Encoder, v int16) {
	e.String(r.GroupID).Int32(r.SessionTimeoutMs)
	if v >= 1 {
		e.Int32(r.RebalanceTimeoutMs)
	}
	e.String(r.MemberID).String(r.ProtocolType)
	e.ArrayLen(len(r.Protocols))
	for _, p := range r.Protocols {
		e.String(p.Name).Bytes(p.Metadata)
	}
}

// JoinGroupMember is a member in a JoinGroup response.
type JoinGroupMember struct {
	MemberID string
	Metadata []byte
}

// JoinGroupResponse returns group membership.
type JoinGroupResponse struct {
	ThrottleTimeMs int32
	ErrorCode      ErrorCode
	GenerationID   int32
	ProtocolName   string
	Leader         string
	MemberID       string
	Members        []JoinGroupMember
}

// Encode serializes a JoinGroup response body.
func (r *JoinGroupResponse) Encode(e *Encoder, v int16) {
	if v >= 2 {
		e.Int32(r.ThrottleTimeMs)
	}
	e.Int16(int16(r.ErrorCode)).Int32(r.GenerationID).String(r.ProtocolName)
	e.String(r.Leader).String(r.MemberID)
	e.ArrayLen(len(r.Members))
	for _, m := range r.Members {
		e.String(m.MemberID).Bytes(m.Metadata)
	}
}

// Decode parses a JoinGroup response body.
func (r *JoinGroupResponse) Decode(d *Decoder, v int16) error {
	if v >= 2 {
		r.ThrottleTimeMs = d.Int32()
	}
	r.ErrorCode = ErrorCode(d.Int16())
	r.GenerationID = d.Int32()
	r.ProtocolName = d.String()
	r.Leader = d.String()
	r.MemberID = d.String()
	n := d.ArrayLen()
	for i := 0; i < n; i++ {
		var m JoinGroupMember
		m.MemberID = d.String()
		m.Metadata = d.Bytes()
		r.Members = append(r.Members, m)
	}
	return d.Err()
}

// ---------------------------------------------------------------------------
// SyncGroup (14): v0-v1.
// ---------------------------------------------------------------------------

// SyncAssignment is one member's assignment in a SyncGroup request.
type SyncAssignment struct {
	MemberID   string
	Assignment []byte
}

// SyncGroupRequest distributes assignments.
type SyncGroupRequest struct {
	GroupID     string
	Generation  int32
	MemberID    string
	Assignments []SyncAssignment
}

// Decode parses a SyncGroup request body.
func (r *SyncGroupRequest) Decode(d *Decoder, v int16) error {
	r.GroupID = d.String()
	r.Generation = d.Int32()
	r.MemberID = d.String()
	n := d.ArrayLen()
	for i := 0; i < n; i++ {
		var a SyncAssignment
		a.MemberID = d.String()
		a.Assignment = d.Bytes()
		r.Assignments = append(r.Assignments, a)
	}
	return d.Err()
}

// Encode serializes a SyncGroup request body.
func (r *SyncGroupRequest) Encode(e *Encoder, v int16) {
	e.String(r.GroupID).Int32(r.Generation).String(r.MemberID)
	e.ArrayLen(len(r.Assignments))
	for _, a := range r.Assignments {
		e.String(a.MemberID).Bytes(a.Assignment)
	}
}

// SyncGroupResponse returns this member's assignment.
type SyncGroupResponse struct {
	ThrottleTimeMs int32
	ErrorCode      ErrorCode
	Assignment     []byte
}

// Encode serializes a SyncGroup response body.
func (r *SyncGroupResponse) Encode(e *Encoder, v int16) {
	if v >= 1 {
		e.Int32(r.ThrottleTimeMs)
	}
	e.Int16(int16(r.ErrorCode)).Bytes(r.Assignment)
}

// Decode parses a SyncGroup response body.
func (r *SyncGroupResponse) Decode(d *Decoder, v int16) error {
	if v >= 1 {
		r.ThrottleTimeMs = d.Int32()
	}
	r.ErrorCode = ErrorCode(d.Int16())
	r.Assignment = d.Bytes()
	return d.Err()
}

// ---------------------------------------------------------------------------
// Heartbeat (12): v0-v1.
// ---------------------------------------------------------------------------

// HeartbeatRequest keeps a member alive.
type HeartbeatRequest struct {
	GroupID    string
	Generation int32
	MemberID   string
}

// Decode parses a Heartbeat request body.
func (r *HeartbeatRequest) Decode(d *Decoder, v int16) error {
	r.GroupID = d.String()
	r.Generation = d.Int32()
	r.MemberID = d.String()
	return d.Err()
}

// Encode serializes a Heartbeat request body.
func (r *HeartbeatRequest) Encode(e *Encoder, v int16) {
	e.String(r.GroupID).Int32(r.Generation).String(r.MemberID)
}

// HeartbeatResponse acknowledges a heartbeat.
type HeartbeatResponse struct {
	ThrottleTimeMs int32
	ErrorCode      ErrorCode
}

// Encode serializes a Heartbeat response body.
func (r *HeartbeatResponse) Encode(e *Encoder, v int16) {
	if v >= 1 {
		e.Int32(r.ThrottleTimeMs)
	}
	e.Int16(int16(r.ErrorCode))
}

// Decode parses a Heartbeat response body.
func (r *HeartbeatResponse) Decode(d *Decoder, v int16) error {
	if v >= 1 {
		r.ThrottleTimeMs = d.Int32()
	}
	r.ErrorCode = ErrorCode(d.Int16())
	return d.Err()
}

// ---------------------------------------------------------------------------
// LeaveGroup (13): v0-v1.
// ---------------------------------------------------------------------------

// LeaveGroupRequest removes a member.
type LeaveGroupRequest struct {
	GroupID  string
	MemberID string
}

// Decode parses a LeaveGroup request body.
func (r *LeaveGroupRequest) Decode(d *Decoder, v int16) error {
	r.GroupID = d.String()
	r.MemberID = d.String()
	return d.Err()
}

// Encode serializes a LeaveGroup request body.
func (r *LeaveGroupRequest) Encode(e *Encoder, v int16) {
	e.String(r.GroupID).String(r.MemberID)
}

// LeaveGroupResponse acknowledges a leave.
type LeaveGroupResponse struct {
	ThrottleTimeMs int32
	ErrorCode      ErrorCode
}

// Encode serializes a LeaveGroup response body.
func (r *LeaveGroupResponse) Encode(e *Encoder, v int16) {
	if v >= 1 {
		e.Int32(r.ThrottleTimeMs)
	}
	e.Int16(int16(r.ErrorCode))
}

// Decode parses a LeaveGroup response body.
func (r *LeaveGroupResponse) Decode(d *Decoder, v int16) error {
	if v >= 1 {
		r.ThrottleTimeMs = d.Int32()
	}
	r.ErrorCode = ErrorCode(d.Int16())
	return d.Err()
}

// ---------------------------------------------------------------------------
// OffsetCommit (8): v0-v2.
// ---------------------------------------------------------------------------

// OffsetCommitPartition is one partition's committed offset.
type OffsetCommitPartition struct {
	Partition int32
	Offset    int64
	Metadata  *string
}

// OffsetCommitTopic is one topic in an OffsetCommit request.
type OffsetCommitTopic struct {
	Name       string
	Partitions []OffsetCommitPartition
}

// OffsetCommitRequest stores consumer offsets.
type OffsetCommitRequest struct {
	GroupID         string
	Generation      int32
	MemberID        string
	RetentionTimeMs int64
	Topics          []OffsetCommitTopic
}

// Decode parses an OffsetCommit request body.
func (r *OffsetCommitRequest) Decode(d *Decoder, v int16) error {
	r.GroupID = d.String()
	if v >= 1 {
		r.Generation = d.Int32()
		r.MemberID = d.String()
	}
	if v >= 2 {
		r.RetentionTimeMs = d.Int64()
	}
	n := d.ArrayLen()
	for i := 0; i < n; i++ {
		var t OffsetCommitTopic
		t.Name = d.String()
		np := d.ArrayLen()
		for j := 0; j < np; j++ {
			var p OffsetCommitPartition
			p.Partition = d.Int32()
			p.Offset = d.Int64()
			if v == 1 {
				_ = d.Int64() // commit_timestamp (v1 only)
			}
			p.Metadata = d.NullableString()
			t.Partitions = append(t.Partitions, p)
		}
		r.Topics = append(r.Topics, t)
	}
	return d.Err()
}

// Encode serializes an OffsetCommit request body.
func (r *OffsetCommitRequest) Encode(e *Encoder, v int16) {
	e.String(r.GroupID)
	if v >= 1 {
		e.Int32(r.Generation).String(r.MemberID)
	}
	if v >= 2 {
		e.Int64(r.RetentionTimeMs)
	}
	e.ArrayLen(len(r.Topics))
	for _, t := range r.Topics {
		e.String(t.Name)
		e.ArrayLen(len(t.Partitions))
		for _, p := range t.Partitions {
			e.Int32(p.Partition).Int64(p.Offset)
			if v == 1 {
				e.Int64(-1)
			}
			e.NullableString(p.Metadata)
		}
	}
}

// OffsetCommitPartitionResponse is one partition's commit result.
type OffsetCommitPartitionResponse struct {
	Partition int32
	ErrorCode ErrorCode
}

// OffsetCommitTopicResponse is one topic's commit result.
type OffsetCommitTopicResponse struct {
	Name       string
	Partitions []OffsetCommitPartitionResponse
}

// OffsetCommitResponse acknowledges offset commits.
type OffsetCommitResponse struct {
	ThrottleTimeMs int32
	Topics         []OffsetCommitTopicResponse
}

// Encode serializes an OffsetCommit response body.
func (r *OffsetCommitResponse) Encode(e *Encoder, v int16) {
	e.ArrayLen(len(r.Topics))
	for _, t := range r.Topics {
		e.String(t.Name)
		e.ArrayLen(len(t.Partitions))
		for _, p := range t.Partitions {
			e.Int32(p.Partition).Int16(int16(p.ErrorCode))
		}
	}
	if v >= 3 {
		e.Int32(r.ThrottleTimeMs)
	}
}

// Decode parses an OffsetCommit response body.
func (r *OffsetCommitResponse) Decode(d *Decoder, v int16) error {
	nt := d.ArrayLen()
	for i := 0; i < nt; i++ {
		var t OffsetCommitTopicResponse
		t.Name = d.String()
		np := d.ArrayLen()
		for j := 0; j < np; j++ {
			var p OffsetCommitPartitionResponse
			p.Partition = d.Int32()
			p.ErrorCode = ErrorCode(d.Int16())
			t.Partitions = append(t.Partitions, p)
		}
		r.Topics = append(r.Topics, t)
	}
	if v >= 3 {
		r.ThrottleTimeMs = d.Int32()
	}
	return d.Err()
}

// ---------------------------------------------------------------------------
// OffsetFetch (9): v0-v1.
// ---------------------------------------------------------------------------

// OffsetFetchTopic requests offsets for one topic.
type OffsetFetchTopic struct {
	Name       string
	Partitions []int32
}

// OffsetFetchRequest reads committed offsets.
type OffsetFetchRequest struct {
	GroupID string
	Topics  []OffsetFetchTopic
}

// Decode parses an OffsetFetch request body.
func (r *OffsetFetchRequest) Decode(d *Decoder, v int16) error {
	r.GroupID = d.String()
	n := d.ArrayLen()
	for i := 0; i < n; i++ {
		var t OffsetFetchTopic
		t.Name = d.String()
		np := d.ArrayLen()
		for j := 0; j < np; j++ {
			t.Partitions = append(t.Partitions, d.Int32())
		}
		r.Topics = append(r.Topics, t)
	}
	return d.Err()
}

// Encode serializes an OffsetFetch request body.
func (r *OffsetFetchRequest) Encode(e *Encoder, v int16) {
	e.String(r.GroupID)
	e.ArrayLen(len(r.Topics))
	for _, t := range r.Topics {
		e.String(t.Name)
		e.ArrayLen(len(t.Partitions))
		for _, p := range t.Partitions {
			e.Int32(p)
		}
	}
}

// OffsetFetchPartitionResponse is one partition's committed offset.
type OffsetFetchPartitionResponse struct {
	Partition int32
	Offset    int64
	Metadata  *string
	ErrorCode ErrorCode
}

// OffsetFetchTopicResponse is one topic's committed offsets.
type OffsetFetchTopicResponse struct {
	Name       string
	Partitions []OffsetFetchPartitionResponse
}

// OffsetFetchResponse returns committed offsets.
type OffsetFetchResponse struct {
	ThrottleTimeMs int32
	Topics         []OffsetFetchTopicResponse
}

// Encode serializes an OffsetFetch response body.
func (r *OffsetFetchResponse) Encode(e *Encoder, v int16) {
	e.ArrayLen(len(r.Topics))
	for _, t := range r.Topics {
		e.String(t.Name)
		e.ArrayLen(len(t.Partitions))
		for _, p := range t.Partitions {
			e.Int32(p.Partition).Int64(p.Offset).NullableString(p.Metadata).Int16(int16(p.ErrorCode))
		}
	}
	if v >= 3 {
		e.Int32(r.ThrottleTimeMs)
	}
}

// Decode parses an OffsetFetch response body.
func (r *OffsetFetchResponse) Decode(d *Decoder, v int16) error {
	nt := d.ArrayLen()
	for i := 0; i < nt; i++ {
		var t OffsetFetchTopicResponse
		t.Name = d.String()
		np := d.ArrayLen()
		for j := 0; j < np; j++ {
			var p OffsetFetchPartitionResponse
			p.Partition = d.Int32()
			p.Offset = d.Int64()
			p.Metadata = d.NullableString()
			p.ErrorCode = ErrorCode(d.Int16())
			t.Partitions = append(t.Partitions, p)
		}
		r.Topics = append(r.Topics, t)
	}
	if v >= 3 {
		r.ThrottleTimeMs = d.Int32()
	}
	return d.Err()
}

// ---------------------------------------------------------------------------
// ListGroups (16): v0-v1.
// ---------------------------------------------------------------------------

// ListGroupsRequest has no fields.
type ListGroupsRequest struct{}

// Decode parses an empty ListGroups request body.
func (r *ListGroupsRequest) Decode(d *Decoder, v int16) error { return d.Err() }

// Encode serializes an empty ListGroups request body.
func (r *ListGroupsRequest) Encode(e *Encoder, v int16) {}

// ListedGroup is one group in a ListGroups response.
type ListedGroup struct {
	GroupID      string
	ProtocolType string
}

// ListGroupsResponse lists active groups.
type ListGroupsResponse struct {
	ThrottleTimeMs int32
	ErrorCode      ErrorCode
	Groups         []ListedGroup
}

// Encode serializes a ListGroups response body.
func (r *ListGroupsResponse) Encode(e *Encoder, v int16) {
	if v >= 1 {
		e.Int32(r.ThrottleTimeMs)
	}
	e.Int16(int16(r.ErrorCode))
	e.ArrayLen(len(r.Groups))
	for _, g := range r.Groups {
		e.String(g.GroupID).String(g.ProtocolType)
	}
}

// Decode parses a ListGroups response body.
func (r *ListGroupsResponse) Decode(d *Decoder, v int16) error {
	if v >= 1 {
		r.ThrottleTimeMs = d.Int32()
	}
	r.ErrorCode = ErrorCode(d.Int16())
	n := d.ArrayLen()
	for i := 0; i < n; i++ {
		var g ListedGroup
		g.GroupID = d.String()
		g.ProtocolType = d.String()
		r.Groups = append(r.Groups, g)
	}
	return d.Err()
}

// ---------------------------------------------------------------------------
// DescribeGroups (15): v0-v1.
// ---------------------------------------------------------------------------

// DescribeGroupsRequest describes groups.
type DescribeGroupsRequest struct {
	Groups []string
}

// Decode parses a DescribeGroups request body.
func (r *DescribeGroupsRequest) Decode(d *Decoder, v int16) error {
	n := d.ArrayLen()
	for i := 0; i < n; i++ {
		r.Groups = append(r.Groups, d.String())
	}
	return d.Err()
}

// Encode serializes a DescribeGroups request body.
func (r *DescribeGroupsRequest) Encode(e *Encoder, v int16) {
	e.ArrayLen(len(r.Groups))
	for _, g := range r.Groups {
		e.String(g)
	}
}

// DescribedMember is a member in a DescribeGroups response.
type DescribedMember struct {
	MemberID   string
	ClientID   string
	ClientHost string
	Metadata   []byte
	Assignment []byte
}

// DescribedGroup is one described group.
type DescribedGroup struct {
	ErrorCode    ErrorCode
	GroupID      string
	State        string
	ProtocolType string
	ProtocolData string
	Members      []DescribedMember
}

// DescribeGroupsResponse describes groups.
type DescribeGroupsResponse struct {
	ThrottleTimeMs int32
	Groups         []DescribedGroup
}

// Encode serializes a DescribeGroups response body.
func (r *DescribeGroupsResponse) Encode(e *Encoder, v int16) {
	if v >= 1 {
		e.Int32(r.ThrottleTimeMs)
	}
	e.ArrayLen(len(r.Groups))
	for _, g := range r.Groups {
		e.Int16(int16(g.ErrorCode)).String(g.GroupID).String(g.State)
		e.String(g.ProtocolType).String(g.ProtocolData)
		e.ArrayLen(len(g.Members))
		for _, m := range g.Members {
			e.String(m.MemberID).String(m.ClientID).String(m.ClientHost)
			e.Bytes(m.Metadata).Bytes(m.Assignment)
		}
	}
}

// Decode parses a DescribeGroups response body.
func (r *DescribeGroupsResponse) Decode(d *Decoder, v int16) error {
	if v >= 1 {
		r.ThrottleTimeMs = d.Int32()
	}
	n := d.ArrayLen()
	for i := 0; i < n; i++ {
		var g DescribedGroup
		g.ErrorCode = ErrorCode(d.Int16())
		g.GroupID = d.String()
		g.State = d.String()
		g.ProtocolType = d.String()
		g.ProtocolData = d.String()
		nm := d.ArrayLen()
		for j := 0; j < nm; j++ {
			var m DescribedMember
			m.MemberID = d.String()
			m.ClientID = d.String()
			m.ClientHost = d.String()
			m.Metadata = d.Bytes()
			m.Assignment = d.Bytes()
			g.Members = append(g.Members, m)
		}
		r.Groups = append(r.Groups, g)
	}
	return d.Err()
}

// ---------------------------------------------------------------------------
// CreateTopics (19): v0-v2.
// ---------------------------------------------------------------------------

// CreateTopicAssignment is a manual replica assignment.
type CreateTopicAssignment struct {
	PartitionIndex int32
	BrokerIDs      []int32
}

// CreateTopicConfig is a topic config entry.
type CreateTopicConfig struct {
	Name  string
	Value *string
}

// CreatableTopic describes a topic to create.
type CreatableTopic struct {
	Name              string
	NumPartitions     int32
	ReplicationFactor int16
	Assignments       []CreateTopicAssignment
	Configs           []CreateTopicConfig
}

// CreateTopicsRequest creates topics.
type CreateTopicsRequest struct {
	Topics       []CreatableTopic
	TimeoutMs    int32
	ValidateOnly bool
}

// Decode parses a CreateTopics request body.
func (r *CreateTopicsRequest) Decode(d *Decoder, v int16) error {
	n := d.ArrayLen()
	for i := 0; i < n; i++ {
		var t CreatableTopic
		t.Name = d.String()
		t.NumPartitions = d.Int32()
		t.ReplicationFactor = d.Int16()
		na := d.ArrayLen()
		for j := 0; j < na; j++ {
			var a CreateTopicAssignment
			a.PartitionIndex = d.Int32()
			nb := d.ArrayLen()
			for k := 0; k < nb; k++ {
				a.BrokerIDs = append(a.BrokerIDs, d.Int32())
			}
			t.Assignments = append(t.Assignments, a)
		}
		nc := d.ArrayLen()
		for j := 0; j < nc; j++ {
			var c CreateTopicConfig
			c.Name = d.String()
			c.Value = d.NullableString()
			t.Configs = append(t.Configs, c)
		}
		r.Topics = append(r.Topics, t)
	}
	r.TimeoutMs = d.Int32()
	if v >= 1 {
		r.ValidateOnly = d.Bool()
	}
	return d.Err()
}

// Encode serializes a CreateTopics request body.
func (r *CreateTopicsRequest) Encode(e *Encoder, v int16) {
	e.ArrayLen(len(r.Topics))
	for _, t := range r.Topics {
		e.String(t.Name).Int32(t.NumPartitions).Int16(t.ReplicationFactor)
		e.ArrayLen(len(t.Assignments))
		for _, a := range t.Assignments {
			e.Int32(a.PartitionIndex)
			e.ArrayLen(len(a.BrokerIDs))
			for _, id := range a.BrokerIDs {
				e.Int32(id)
			}
		}
		e.ArrayLen(len(t.Configs))
		for _, c := range t.Configs {
			e.String(c.Name).NullableString(c.Value)
		}
	}
	e.Int32(r.TimeoutMs)
	if v >= 1 {
		e.Bool(r.ValidateOnly)
	}
}

// CreatableTopicResult is one topic's creation result.
type CreatableTopicResult struct {
	Name         string
	ErrorCode    ErrorCode
	ErrorMessage *string
}

// CreateTopicsResponse reports topic creation.
type CreateTopicsResponse struct {
	ThrottleTimeMs int32
	Topics         []CreatableTopicResult
}

// Encode serializes a CreateTopics response body.
func (r *CreateTopicsResponse) Encode(e *Encoder, v int16) {
	if v >= 2 {
		e.Int32(r.ThrottleTimeMs)
	}
	e.ArrayLen(len(r.Topics))
	for _, t := range r.Topics {
		e.String(t.Name).Int16(int16(t.ErrorCode))
		if v >= 1 {
			e.NullableString(t.ErrorMessage)
		}
	}
}

// Decode parses a CreateTopics response body.
func (r *CreateTopicsResponse) Decode(d *Decoder, v int16) error {
	if v >= 2 {
		r.ThrottleTimeMs = d.Int32()
	}
	n := d.ArrayLen()
	for i := 0; i < n; i++ {
		var t CreatableTopicResult
		t.Name = d.String()
		t.ErrorCode = ErrorCode(d.Int16())
		if v >= 1 {
			t.ErrorMessage = d.NullableString()
		}
		r.Topics = append(r.Topics, t)
	}
	return d.Err()
}

// ---------------------------------------------------------------------------
// InitProducerId (22): v0.
// ---------------------------------------------------------------------------

// InitProducerIDRequest allocates a producer identity.
type InitProducerIDRequest struct {
	TransactionalID      *string
	TransactionTimeoutMs int32
}

// Decode parses an InitProducerId request body.
func (r *InitProducerIDRequest) Decode(d *Decoder, v int16) error {
	r.TransactionalID = d.NullableString()
	r.TransactionTimeoutMs = d.Int32()
	return d.Err()
}

// Encode serializes an InitProducerId request body.
func (r *InitProducerIDRequest) Encode(e *Encoder, v int16) {
	e.NullableString(r.TransactionalID).Int32(r.TransactionTimeoutMs)
}

// InitProducerIDResponse returns a producer identity.
type InitProducerIDResponse struct {
	ThrottleTimeMs int32
	ErrorCode      ErrorCode
	ProducerID     int64
	ProducerEpoch  int16
}

// Encode serializes an InitProducerId response body.
func (r *InitProducerIDResponse) Encode(e *Encoder, v int16) {
	e.Int32(r.ThrottleTimeMs).Int16(int16(r.ErrorCode)).Int64(r.ProducerID).Int16(r.ProducerEpoch)
}

// Decode parses an InitProducerId response body.
func (r *InitProducerIDResponse) Decode(d *Decoder, v int16) error {
	r.ThrottleTimeMs = d.Int32()
	r.ErrorCode = ErrorCode(d.Int16())
	r.ProducerID = d.Int64()
	r.ProducerEpoch = d.Int16()
	return d.Err()
}
