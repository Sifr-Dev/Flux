package protocol

import (
	"encoding/binary"
	"fmt"
)

// Kafka API keys implemented by Flux.
const (
	APIProduce         int16 = 0
	APIFetch           int16 = 1
	APIListOffsets     int16 = 2
	APIMetadata        int16 = 3
	APIOffsetCommit    int16 = 8
	APIOffsetFetch     int16 = 9
	APIFindCoordinator int16 = 10
	APIJoinGroup       int16 = 11
	APIHeartbeat       int16 = 12
	APILeaveGroup      int16 = 13
	APISyncGroup       int16 = 14
	APIDescribeGroups  int16 = 15
	APIListGroups      int16 = 16
	APIApiVersions     int16 = 18
	APICreateTopics    int16 = 19
	APIInitProducerID  int16 = 22
)

// VersionRange advertises the versions Flux implements for one API.
type VersionRange struct {
	API  int16
	Min  int16
	Max  int16
	Name string
}

// SupportedVersions is the exact API subset Flux implements. Anything outside
// these ranges is rejected; Flux does not claim general Kafka compatibility.
var SupportedVersions = []VersionRange{
	{APIProduce, 0, 3, "Produce"},
	{APIFetch, 0, 4, "Fetch"},
	{APIListOffsets, 0, 2, "ListOffsets"},
	{APIMetadata, 0, 4, "Metadata"},
	{APIOffsetCommit, 0, 2, "OffsetCommit"},
	{APIOffsetFetch, 0, 1, "OffsetFetch"},
	{APIFindCoordinator, 0, 1, "FindCoordinator"},
	{APIJoinGroup, 0, 2, "JoinGroup"},
	{APIHeartbeat, 0, 1, "Heartbeat"},
	{APILeaveGroup, 0, 1, "LeaveGroup"},
	{APISyncGroup, 0, 1, "SyncGroup"},
	{APIDescribeGroups, 0, 1, "DescribeGroups"},
	{APIListGroups, 0, 1, "ListGroups"},
	{APIApiVersions, 0, 3, "ApiVersions"},
	{APICreateTopics, 0, 2, "CreateTopics"},
	{APIInitProducerID, 0, 0, "InitProducerId"},
}

// LookupAPI returns the advertised range for an API key.
func LookupAPI(key int16) (VersionRange, bool) {
	for _, v := range SupportedVersions {
		if v.API == key {
			return v, true
		}
	}
	return VersionRange{}, false
}

// RequestHeader is the versioned request header. ClientID is nullable.
type RequestHeader struct {
	APIKey        int16
	APIVersion    int16
	CorrelationID int32
	ClientID      *string
}

// IsFlexibleRequest reports whether a request uses flexible encoding (compact
// types plus tagged fields). Flux implements flexible encoding only for
// ApiVersions v3, which is the handshake every modern client sends first.
func IsFlexibleRequest(apiKey, version int16) bool {
	return apiKey == APIApiVersions && version >= 3
}

// ParseRequestHeader decodes a request header. The decoder is positioned at
// the start of the header (the 4-byte size prefix must already be consumed).
func ParseRequestHeader(d *Decoder, apiKey, version int16) (RequestHeader, error) {
	h := RequestHeader{APIKey: apiKey, APIVersion: version}
	h.CorrelationID = d.Int32()
	h.ClientID = d.NullableString()
	if IsFlexibleRequest(apiKey, version) {
		d.TaggedFields()
	}
	if err := d.Err(); err != nil {
		return h, err
	}
	return h, nil
}

// Encode serializes a request header. The caller writes the size prefix.
func (h RequestHeader) Encode(e *Encoder) {
	e.Int16(h.APIKey)
	e.Int16(h.APIVersion)
	e.Int32(h.CorrelationID)
	e.NullableString(h.ClientID)
	if IsFlexibleRequest(h.APIKey, h.APIVersion) {
		e.TaggedFields()
	}
}

// ResponseHeader writes a v0 response header (correlation id). Flux does not
// use flexible response headers because its ApiVersions response is v0-framed
// even for flexible ApiVersions requests, matching Kafka.
func ResponseHeader(e *Encoder, correlationID int32) {
	e.Int32(correlationID)
}

// Frame wraps a request header and body in the 4-byte length prefix.
func Frame(h RequestHeader, body []byte) []byte {
	e := NewEncoder()
	h.Encode(e)
	e.Raw(body)
	payload := e.Data()
	out := make([]byte, 4+len(payload))
	binary.BigEndian.PutUint32(out[:4], uint32(len(payload)))
	copy(out[4:], payload)
	return out
}

// APIError is returned by the server for an unsupported API/version.
type APIError struct {
	API     int16
	Version int16
}

func (e *APIError) Error() string {
	name := "unknown"
	if r, ok := LookupAPI(e.API); ok {
		name = r.Name
	}
	return fmt.Sprintf("protocol: unsupported %s version %d", name, e.Version)
}
