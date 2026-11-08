package broker

import (
	"github.com/Sifr-Dev/Flux/internal/protocol"
)

func (b *Broker) handleJoinGroup(h *protocol.RequestHeader, body []byte, host string) ([]byte, bool, error) {
	var req protocol.JoinGroupRequest
	if err := req.Decode(protocol.NewDecoder(body), h.APIVersion); err != nil {
		return nil, false, err
	}
	clientID := ""
	if h.ClientID != nil {
		clientID = *h.ClientID
	}
	res := b.groups.Join(req, clientID, host)
	resp := res.Response
	resp.ErrorCode = res.Error
	e := protocol.NewEncoder()
	resp.Encode(e, h.APIVersion)
	return e.Data(), true, nil
}

func (b *Broker) handleSyncGroup(h *protocol.RequestHeader, body []byte) ([]byte, bool, error) {
	var req protocol.SyncGroupRequest
	if err := req.Decode(protocol.NewDecoder(body), h.APIVersion); err != nil {
		return nil, false, err
	}
	res := b.groups.Sync(req)
	resp := res.Response
	resp.ErrorCode = res.Error
	e := protocol.NewEncoder()
	resp.Encode(e, h.APIVersion)
	return e.Data(), true, nil
}

func (b *Broker) handleHeartbeat(h *protocol.RequestHeader, body []byte) ([]byte, bool, error) {
	var req protocol.HeartbeatRequest
	if err := req.Decode(protocol.NewDecoder(body), h.APIVersion); err != nil {
		return nil, false, err
	}
	resp := protocol.HeartbeatResponse{ErrorCode: b.groups.Heartbeat(req)}
	e := protocol.NewEncoder()
	resp.Encode(e, h.APIVersion)
	return e.Data(), true, nil
}

func (b *Broker) handleLeaveGroup(h *protocol.RequestHeader, body []byte) ([]byte, bool, error) {
	var req protocol.LeaveGroupRequest
	if err := req.Decode(protocol.NewDecoder(body), h.APIVersion); err != nil {
		return nil, false, err
	}
	resp := protocol.LeaveGroupResponse{ErrorCode: b.groups.Leave(req)}
	e := protocol.NewEncoder()
	resp.Encode(e, h.APIVersion)
	return e.Data(), true, nil
}

func (b *Broker) handleOffsetCommit(h *protocol.RequestHeader, body []byte) ([]byte, bool, error) {
	var req protocol.OffsetCommitRequest
	if err := req.Decode(protocol.NewDecoder(body), h.APIVersion); err != nil {
		return nil, false, err
	}
	codes := b.groups.Commit(req)
	resp := protocol.OffsetCommitResponse{}
	for _, t := range req.Topics {
		tr := protocol.OffsetCommitTopicResponse{Name: t.Name}
		for _, p := range t.Partitions {
			code := codes[t.Name][p.Partition]
			tr.Partitions = append(tr.Partitions, protocol.OffsetCommitPartitionResponse{
				Partition: p.Partition,
				ErrorCode: code,
			})
		}
		resp.Topics = append(resp.Topics, tr)
	}
	e := protocol.NewEncoder()
	resp.Encode(e, h.APIVersion)
	return e.Data(), true, nil
}

func (b *Broker) handleOffsetFetch(h *protocol.RequestHeader, body []byte) ([]byte, bool, error) {
	var req protocol.OffsetFetchRequest
	if err := req.Decode(protocol.NewDecoder(body), h.APIVersion); err != nil {
		return nil, false, err
	}
	resp := protocol.OffsetFetchResponse{}
	for _, t := range req.Topics {
		tr := protocol.OffsetFetchTopicResponse{Name: t.Name}
		for _, pid := range t.Partitions {
			off, md, ok := b.offsets.Fetch(req.GroupID, t.Name, pid)
			pr := protocol.OffsetFetchPartitionResponse{Partition: pid, ErrorCode: protocol.ErrNone}
			if ok {
				pr.Offset = off
				pr.Metadata = strPtr(md)
			} else {
				pr.Offset = -1
			}
			tr.Partitions = append(tr.Partitions, pr)
		}
		resp.Topics = append(resp.Topics, tr)
	}
	e := protocol.NewEncoder()
	resp.Encode(e, h.APIVersion)
	return e.Data(), true, nil
}
