package broker

import (
	"context"
	"errors"
	"sort"
	"sync"
	"time"

	"github.com/Sifr-Dev/Flux/internal/protocol"
	"github.com/Sifr-Dev/Flux/internal/record"
	"github.com/Sifr-Dev/Flux/internal/storage"
)

// ---------------------------------------------------------------------------
// ApiVersions
// ---------------------------------------------------------------------------

func (b *Broker) handleAPIVersions(h *protocol.RequestHeader, body []byte) ([]byte, bool, error) {
	var req protocol.ApiVersionsRequest
	if err := req.Decode(protocol.NewDecoder(body), h.APIVersion); err != nil {
		return nil, false, err
	}
	resp := protocol.ApiVersionsResponse{}
	for _, v := range protocol.SupportedVersions {
		resp.APIs = append(resp.APIs, protocol.APIVersion{APIKey: v.API, MinVersion: v.Min, MaxVersion: v.Max})
	}
	e := protocol.NewEncoder()
	resp.Encode(e, h.APIVersion)
	return e.Data(), true, nil
}

func (b *Broker) encodeUnsupportedVersions(h *protocol.RequestHeader) []byte {
	resp := protocol.ApiVersionsResponse{ErrorCode: protocol.ErrUnsupportedVersion}
	for _, v := range protocol.SupportedVersions {
		resp.APIs = append(resp.APIs, protocol.APIVersion{APIKey: v.API, MinVersion: v.Min, MaxVersion: v.Max})
	}
	e := protocol.NewEncoder()
	// Per the Kafka protocol, an unsupported ApiVersions request is answered
	// with a v0 body regardless of what the client asked for.
	resp.Encode(e, 0)
	return e.Data()
}

// ---------------------------------------------------------------------------
// Metadata
// ---------------------------------------------------------------------------

func (b *Broker) handleMetadata(h *protocol.RequestHeader, body []byte) ([]byte, bool, error) {
	var req protocol.MetadataRequest
	if err := req.Decode(protocol.NewDecoder(body), h.APIVersion); err != nil {
		return nil, false, err
	}
	autoCreate := b.cfg.AutoCreate
	if h.APIVersion >= 4 {
		autoCreate = autoCreate && req.AllowAutoCreate
	}
	var names []string
	if req.TopicsNull || len(req.Topics) == 0 {
		names = b.ListTopics()
	} else {
		names = req.Topics
		for _, name := range names {
			_, _ = b.EnsureTopic(name, autoCreate)
		}
	}
	resp := protocol.MetadataResponse{
		ClusterID:    strPtr(b.cfg.ClusterID),
		ControllerID: b.cfg.NodeID,
		Brokers: []protocol.BrokerNode{{
			NodeID: b.cfg.NodeID,
			Host:   b.host,
			Port:   b.port,
		}},
	}
	for _, name := range names {
		mt := protocol.MetadataTopic{Name: name}
		t, ok := b.getTopic(name)
		if !ok {
			mt.ErrorCode = protocol.ErrUnknownTopicOrPartition
			resp.Topics = append(resp.Topics, mt)
			continue
		}
		for _, p := range t.parts {
			mt.Partitions = append(mt.Partitions, protocol.MetadataPartition{
				Partition: p.idx,
				LeaderID:  b.cfg.NodeID,
				Replicas:  []int32{b.cfg.NodeID},
				ISR:       []int32{b.cfg.NodeID},
			})
		}
		resp.Topics = append(resp.Topics, mt)
	}
	e := protocol.NewEncoder()
	resp.Encode(e, h.APIVersion)
	return e.Data(), true, nil
}

func strPtr(s string) *string { return &s }

// ---------------------------------------------------------------------------
// Produce
// ---------------------------------------------------------------------------

var (
	errInvalidProducerEpoch = protocol.ErrInvalidProducerEpoch
	errOutOfOrderSequence   = protocol.ErrOutOfOrderSequence
	errUnknownProducerID    = protocol.ErrUnknownProducerID
)

func (b *Broker) handleProduce(h *protocol.RequestHeader, body []byte) ([]byte, bool, error) {
	var req protocol.ProduceRequest
	if err := req.Decode(protocol.NewDecoder(body), h.APIVersion); err != nil {
		return nil, false, err
	}
	if req.Acks != 0 && req.Acks != 1 && req.Acks != -1 {
		// No top-level error field exists in a Produce response, so report it
		// on every requested partition.
		resp := protocol.ProduceResponse{}
		for _, t := range req.Topics {
			tr := protocol.ProduceTopicResponse{Name: t.Name}
			for _, p := range t.Partitions {
				tr.Partitions = append(tr.Partitions, protocol.ProducePartitionResponse{
					Index: p.Index, ErrorCode: protocol.ErrInvalidRequiredAcks,
				})
			}
			resp.Topics = append(resp.Topics, tr)
		}
		e := protocol.NewEncoder()
		resp.Encode(e, h.APIVersion)
		return e.Data(), true, nil
	}

	resp := protocol.ProduceResponse{}
	for _, t := range req.Topics {
		tr := protocol.ProduceTopicResponse{Name: t.Name}
		topic, terr := b.EnsureTopic(t.Name, b.cfg.AutoCreate)
		for _, pr := range t.Partitions {
			pres := protocol.ProducePartitionResponse{Index: pr.Index, LogAppendTimeMs: -1}
			if terr != nil {
				pres.ErrorCode = errorCode(terr, protocol.ErrUnknownTopicOrPartition)
				tr.Partitions = append(tr.Partitions, pres)
				continue
			}
			p, ok := topic.partition(pr.Index)
			if !ok {
				pres.ErrorCode = protocol.ErrUnknownTopicOrPartition
				tr.Partitions = append(tr.Partitions, pres)
				continue
			}
			base, code := b.appendProduce(p, pr.Records, req.TransactionalID != nil)
			pres.BaseOffset = base
			pres.ErrorCode = code
			tr.Partitions = append(tr.Partitions, pres)
		}
		resp.Topics = append(resp.Topics, tr)
	}
	if req.Acks == 0 {
		return nil, false, nil
	}
	e := protocol.NewEncoder()
	resp.Encode(e, h.APIVersion)
	return e.Data(), true, nil
}

func (b *Broker) appendProduce(p *partition, records []byte, transactional bool) (int64, protocol.ErrorCode) {
	hdr, err := record.Validate(records)
	if err != nil {
		return -1, mapRecordError(err)
	}
	if transactional || hdr.Transactional() {
		// Flux does not implement transactions. Rejecting is safer than
		// silently making transactional writes visible.
		return -1, protocol.ErrUnsupportedForMessageFormat
	}
	if hdr.ProducerID < 0 {
		res, err := p.log.Append(records)
		if err != nil {
			return -1, mapRecordError(err)
		}
		return res.BaseOffset, protocol.ErrNone
	}

	p.producerMu.Lock()
	defer p.producerMu.Unlock()
	st := p.producers[hdr.ProducerID]
	if st == nil {
		st = &producerSeq{}
		p.producers[hdr.ProducerID] = st
	}
	if st.set && hdr.ProducerEpoch < st.epoch {
		return -1, errInvalidProducerEpoch
	}
	if !st.set || hdr.ProducerEpoch > st.epoch {
		st.epoch = hdr.ProducerEpoch
		st.lastSeq = -1
		st.lastOffset = -1
		st.set = true
	}
	if st.lastSeq >= 0 && hdr.BaseSequence <= st.lastSeq {
		endSeq := hdr.BaseSequence + hdr.RecordCount - 1
		if endSeq <= st.lastSeq {
			// Duplicate retry: map the sequence back to the offset range that
			// was assigned the first time this producer sent it.
			if hdr.BaseSequence < st.lastBaseSeq {
				return st.lastBase, protocol.ErrNone
			}
			return st.lastBase + int64(hdr.BaseSequence-st.lastBaseSeq), protocol.ErrNone
		}
		return -1, errOutOfOrderSequence
	}
	if st.lastSeq < 0 {
		if hdr.BaseSequence != 0 {
			return -1, errUnknownProducerID
		}
	} else if hdr.BaseSequence != st.lastSeq+1 {
		return -1, errOutOfOrderSequence
	}
	res, err := p.log.Append(records)
	if err != nil {
		return -1, mapRecordError(err)
	}
	st.lastSeq = hdr.BaseSequence + hdr.RecordCount - 1
	st.lastOffset = res.BaseOffset + int64(hdr.LastOffsetDelta)
	st.lastBase = res.BaseOffset
	st.lastBaseSeq = hdr.BaseSequence
	return res.BaseOffset, protocol.ErrNone
}

func mapRecordError(err error) protocol.ErrorCode {
	switch {
	case errors.Is(err, record.ErrBadCRC):
		return protocol.ErrCorruptMessage
	case errors.Is(err, record.ErrCompressed):
		return protocol.ErrUnsupportedCompression
	case errors.Is(err, record.ErrShortBatch), errors.Is(err, record.ErrBadLength),
		errors.Is(err, record.ErrBadMagic), errors.Is(err, record.ErrBadRecord),
		errors.Is(err, record.ErrBadOffsetDelta), errors.Is(err, storage.ErrEmptyBatch):
		return protocol.ErrInvalidRecord
	case errors.Is(err, storage.ErrTooLarge):
		return protocol.ErrMessageTooLarge
	}
	var oor *storage.ErrOffsetOutOfRange
	if errors.As(err, &oor) {
		return protocol.ErrOffsetOutOfRange
	}
	return protocol.ErrKafkaStorageError
}

func errorCode(err error, fallback protocol.ErrorCode) protocol.ErrorCode {
	var ec protocol.ErrorCode
	if errors.As(err, &ec) {
		return ec
	}
	return fallback
}

// ---------------------------------------------------------------------------
// Fetch
// ---------------------------------------------------------------------------

type fetchTarget struct {
	log    *storage.Log
	offset int64
}

func (b *Broker) handleFetch(h *protocol.RequestHeader, body []byte) ([]byte, bool, error) {
	var req protocol.FetchRequest
	if err := req.Decode(protocol.NewDecoder(body), h.APIVersion); err != nil {
		return nil, false, err
	}
	maxWait := time.Duration(req.MaxWaitMs) * time.Millisecond
	if maxWait < 0 {
		maxWait = 0
	}
	if maxWait > 30*time.Second {
		maxWait = 30 * time.Second
	}
	maxBytes := int(req.MaxBytes)
	if maxBytes <= 0 {
		maxBytes = 50 << 20
	}
	ctx := context.Background()

	deadline := time.Now().Add(maxWait)
	for {
		body, size, targets := b.buildFetch(&req, maxBytes, h.APIVersion)
		if size >= int(req.MinBytes) || time.Now().After(deadline) || req.MinBytes <= 0 || len(targets) == 0 {
			if !time.Now().Before(deadline) {
				// Ensure the returned body reflects the final state after the
				// wait, not a snapshot taken just before the deadline.
				body, _, _ = b.buildFetch(&req, maxBytes, h.APIVersion)
			}
			return body, true, nil
		}
		remaining := time.Until(deadline)
		b.waitForFetch(ctx, targets, remaining)
		if time.Now().After(deadline) {
			body, _, _ := b.buildFetch(&req, maxBytes, h.APIVersion)
			return body, true, nil
		}
	}
}

func (b *Broker) buildFetch(req *protocol.FetchRequest, maxBytes int, version int16) ([]byte, int, []fetchTarget) {
	resp := protocol.FetchResponse{}
	var targets []fetchTarget
	total := 0
	remaining := maxBytes
	for _, t := range req.Topics {
		tr := protocol.FetchTopicResponse{Topic: t.Topic}
		topic, ok := b.getTopic(t.Topic)
		for _, fp := range t.Partitions {
			// Kafka brokers send an empty (not null) record set when a
			// partition has nothing to return; some clients require that.
			pr := protocol.FetchPartitionResponse{Partition: fp.Partition, Records: []byte{}}
			if !ok {
				pr.ErrorCode = protocol.ErrUnknownTopicOrPartition
				tr.Partitions = append(tr.Partitions, pr)
				continue
			}
			p, ok := topic.partition(fp.Partition)
			if !ok {
				pr.ErrorCode = protocol.ErrUnknownTopicOrPartition
				tr.Partitions = append(tr.Partitions, pr)
				continue
			}
			hw := p.log.NextOffset()
			pr.HighWatermark = hw
			pr.LastStableOffset = hw
			limit := int(fp.MaxBytes)
			if limit <= 0 || limit > remaining {
				limit = remaining
			}
			if limit < 0 {
				limit = 0
			}
			fr, err := p.log.Fetch(fp.FetchOffset, limit)
			if err != nil {
				var oor *storage.ErrOffsetOutOfRange
				if errors.As(err, &oor) {
					pr.ErrorCode = protocol.ErrOffsetOutOfRange
					pr.HighWatermark = oor.Next
				} else {
					pr.ErrorCode = protocol.ErrKafkaStorageError
				}
				tr.Partitions = append(tr.Partitions, pr)
				continue
			}
			pr.Records = fr.Records
			tr.Partitions = append(tr.Partitions, pr)
			if len(fr.Records) > 0 {
				total += len(fr.Records)
				remaining -= len(fr.Records)
				if remaining < 0 {
					remaining = 0
				}
				targets = append(targets, fetchTarget{log: p.log, offset: fp.FetchOffset})
			} else if fp.FetchOffset >= hw {
				targets = append(targets, fetchTarget{log: p.log, offset: hw})
			}
		}
		resp.Topics = append(resp.Topics, tr)
	}
	e := protocol.NewEncoder()
	resp.Encode(e, version)
	return e.Data(), total, targets
}

func (b *Broker) waitForFetch(ctx context.Context, targets []fetchTarget, timeout time.Duration) {
	if timeout <= 0 || len(targets) == 0 {
		return
	}
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	ch := make(chan struct{}, len(targets))
	var wg sync.WaitGroup
	for _, t := range targets {
		wg.Add(1)
		go func(t fetchTarget) {
			defer wg.Done()
			if t.log.WaitForData(ctx, t.offset, timeout) {
				select {
				case ch <- struct{}{}:
				default:
				}
			}
		}(t)
	}
	select {
	case <-ch:
	case <-ctx.Done():
	}
	cancel()
	wg.Wait()
}

// ---------------------------------------------------------------------------
// ListOffsets
// ---------------------------------------------------------------------------

func (b *Broker) handleListOffsets(h *protocol.RequestHeader, body []byte) ([]byte, bool, error) {
	var req protocol.ListOffsetsRequest
	if err := req.Decode(protocol.NewDecoder(body), h.APIVersion); err != nil {
		return nil, false, err
	}
	resp := protocol.ListOffsetsResponse{}
	for _, t := range req.Topics {
		tr := protocol.ListOffsetsTopicResponse{Name: t.Name}
		topic, ok := b.getTopic(t.Name)
		for _, lp := range t.Partitions {
			pr := protocol.ListOffsetsPartitionResponse{Partition: lp.Partition, Timestamp: -1}
			if !ok {
				pr.ErrorCode = protocol.ErrUnknownTopicOrPartition
				tr.Partitions = append(tr.Partitions, pr)
				continue
			}
			p, ok := topic.partition(lp.Partition)
			if !ok {
				pr.ErrorCode = protocol.ErrUnknownTopicOrPartition
				tr.Partitions = append(tr.Partitions, pr)
				continue
			}
			off, err := p.log.OffsetForTimestamp(lp.Timestamp)
			if err != nil {
				pr.ErrorCode = protocol.ErrKafkaStorageError
			} else if off < 0 {
				pr.ErrorCode = protocol.ErrOffsetOutOfRange
				pr.Offset = -1
			} else {
				pr.Offset = off
			}
			if h.APIVersion == 0 {
				pr.OldOffsets = []int64{pr.Offset}
			}
			tr.Partitions = append(tr.Partitions, pr)
		}
		resp.Topics = append(resp.Topics, tr)
	}
	e := protocol.NewEncoder()
	resp.Encode(e, h.APIVersion)
	return e.Data(), true, nil
}

// ---------------------------------------------------------------------------
// Admin
// ---------------------------------------------------------------------------

func (b *Broker) handleCreateTopics(h *protocol.RequestHeader, body []byte) ([]byte, bool, error) {
	var req protocol.CreateTopicsRequest
	if err := req.Decode(protocol.NewDecoder(body), h.APIVersion); err != nil {
		return nil, false, err
	}
	resp := protocol.CreateTopicsResponse{}
	for _, t := range req.Topics {
		res := protocol.CreatableTopicResult{Name: t.Name}
		switch {
		case ValidateTopicName(t.Name) != nil:
			res.ErrorCode = protocol.ErrInvalidTopic
			res.ErrorMessage = strPtr("invalid topic name")
		case t.ReplicationFactor != 1 && t.ReplicationFactor != -1:
			res.ErrorCode = protocol.ErrInvalidReplicationFactor
			res.ErrorMessage = strPtr("Flux is single-node; replication factor must be 1")
		case len(t.Assignments) > 0:
			res.ErrorCode = protocol.ErrInvalidReplicaAssignment
			res.ErrorMessage = strPtr("manual replica assignments are not supported")
		case t.NumPartitions <= 0:
			res.ErrorCode = protocol.ErrInvalidPartitions
			res.ErrorMessage = strPtr("partition count must be positive")
		default:
			if req.ValidateOnly {
				if _, ok := b.getTopic(t.Name); ok {
					res.ErrorCode = protocol.ErrTopicAlreadyExists
				}
			} else if err := b.CreateTopic(t.Name, t.NumPartitions); err != nil {
				code := errorCode(err, protocol.ErrKafkaStorageError)
				res.ErrorCode = code
				if code == protocol.ErrTopicAlreadyExists {
					res.ErrorMessage = strPtr("topic already exists")
				} else {
					res.ErrorMessage = strPtr(err.Error())
				}
			}
		}
		resp.Topics = append(resp.Topics, res)
	}
	e := protocol.NewEncoder()
	resp.Encode(e, h.APIVersion)
	return e.Data(), true, nil
}

func (b *Broker) handleInitProducerID(h *protocol.RequestHeader, body []byte) ([]byte, bool, error) {
	var req protocol.InitProducerIDRequest
	if err := req.Decode(protocol.NewDecoder(body), h.APIVersion); err != nil {
		return nil, false, err
	}
	resp := protocol.InitProducerIDResponse{}
	if req.TransactionalID != nil {
		resp.ErrorCode = protocol.ErrUnsupportedForMessageFormat
	} else {
		resp.ProducerID = b.nextProducerID.Add(1)
		resp.ProducerEpoch = 0
	}
	e := protocol.NewEncoder()
	resp.Encode(e, h.APIVersion)
	return e.Data(), true, nil
}

func (b *Broker) handleFindCoordinator(h *protocol.RequestHeader, body []byte) ([]byte, bool, error) {
	var req protocol.FindCoordinatorRequest
	if err := req.Decode(protocol.NewDecoder(body), h.APIVersion); err != nil {
		return nil, false, err
	}
	resp := protocol.FindCoordinatorResponse{NodeID: b.cfg.NodeID, Host: b.host, Port: b.port}
	if req.KeyType == 1 { // transaction coordinator
		resp.ErrorCode = protocol.ErrCoordinatorNotAvailable
		resp.ErrorMessage = strPtr("Flux does not implement transaction coordinators")
	}
	e := protocol.NewEncoder()
	resp.Encode(e, h.APIVersion)
	return e.Data(), true, nil
}

func (b *Broker) handleListGroups(h *protocol.RequestHeader, body []byte) ([]byte, bool, error) {
	var req protocol.ListGroupsRequest
	if err := req.Decode(protocol.NewDecoder(body), h.APIVersion); err != nil {
		return nil, false, err
	}
	resp := protocol.ListGroupsResponse{}
	for _, g := range b.groups.List() {
		resp.Groups = append(resp.Groups, protocol.ListedGroup{GroupID: g.GroupID, ProtocolType: g.ProtocolType})
	}
	sort.Slice(resp.Groups, func(i, j int) bool { return resp.Groups[i].GroupID < resp.Groups[j].GroupID })
	e := protocol.NewEncoder()
	resp.Encode(e, h.APIVersion)
	return e.Data(), true, nil
}

func (b *Broker) handleDescribeGroups(h *protocol.RequestHeader, body []byte) ([]byte, bool, error) {
	var req protocol.DescribeGroupsRequest
	if err := req.Decode(protocol.NewDecoder(body), h.APIVersion); err != nil {
		return nil, false, err
	}
	resp := protocol.DescribeGroupsResponse{}
	for _, id := range req.Groups {
		d, ok := b.groups.Describe(id)
		if !ok {
			resp.Groups = append(resp.Groups, protocol.DescribedGroup{
				ErrorCode: protocol.ErrUnknownTopicOrPartition, GroupID: id, State: "Dead",
			})
			continue
		}
		resp.Groups = append(resp.Groups, d)
	}
	e := protocol.NewEncoder()
	resp.Encode(e, h.APIVersion)
	return e.Data(), true, nil
}
