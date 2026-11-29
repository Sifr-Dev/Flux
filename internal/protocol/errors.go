package protocol

// ErrorCode is a Kafka protocol error code.
type ErrorCode int16

// Kafka protocol error codes used or produced by Flux.
const (
	ErrNone                        ErrorCode = 0
	ErrOffsetOutOfRange            ErrorCode = 1
	ErrCorruptMessage              ErrorCode = 2
	ErrUnknownTopicOrPartition     ErrorCode = 3
	ErrInvalidFetchSize            ErrorCode = 4
	ErrLeaderNotAvailable          ErrorCode = 5
	ErrNotLeaderOrFollower         ErrorCode = 6
	ErrRequestTimedOut             ErrorCode = 7
	ErrBrokerNotAvailable          ErrorCode = 8
	ErrMessageTooLarge             ErrorCode = 10
	ErrOffsetMetadataTooLarge      ErrorCode = 12
	ErrNetworkException            ErrorCode = 13
	ErrCoordinatorLoadInProgress   ErrorCode = 14
	ErrCoordinatorNotAvailable     ErrorCode = 15
	ErrNotCoordinator              ErrorCode = 16
	ErrInvalidTopic                ErrorCode = 17
	ErrRecordListTooLarge          ErrorCode = 18
	ErrNotEnoughReplicas           ErrorCode = 19
	ErrNotEnoughReplicasAfter      ErrorCode = 20
	ErrInvalidRequiredAcks         ErrorCode = 21
	ErrIllegalGeneration           ErrorCode = 22
	ErrInconsistentGroupProtocol   ErrorCode = 23
	ErrInvalidGroupID              ErrorCode = 24
	ErrUnknownMemberID             ErrorCode = 25
	ErrInvalidSessionTimeout       ErrorCode = 26
	ErrRebalanceInProgress         ErrorCode = 27
	ErrInvalidCommitOffsetSize     ErrorCode = 28
	ErrTopicAuthorizationFailed    ErrorCode = 29
	ErrGroupAuthorizationFailed    ErrorCode = 30
	ErrClusterAuthorizationFailed  ErrorCode = 31
	ErrInvalidTimestamp            ErrorCode = 32
	ErrUnsupportedVersion          ErrorCode = 35
	ErrTopicAlreadyExists          ErrorCode = 36
	ErrInvalidPartitions           ErrorCode = 37
	ErrInvalidReplicationFactor    ErrorCode = 38
	ErrInvalidReplicaAssignment    ErrorCode = 39
	ErrInvalidConfig               ErrorCode = 40
	ErrNotController               ErrorCode = 41
	ErrInvalidRequest              ErrorCode = 42
	ErrUnsupportedForMessageFormat ErrorCode = 43
	ErrPolicyViolation             ErrorCode = 44
	ErrOutOfOrderSequence          ErrorCode = 45
	ErrDuplicateSequence           ErrorCode = 46
	ErrInvalidProducerEpoch        ErrorCode = 47
	ErrInvalidTxnState             ErrorCode = 48
	ErrInvalidProducerIDMapping    ErrorCode = 49
	ErrInvalidTransactionTimeout   ErrorCode = 50
	ErrConcurrentTransactions      ErrorCode = 51
	ErrKafkaStorageError           ErrorCode = 56
	ErrUnknownProducerID           ErrorCode = 59
	ErrUnsupportedCompression      ErrorCode = 76
	ErrMemberIDRequired            ErrorCode = 79
	ErrInvalidRecord               ErrorCode = 87
	ErrUnstableOffsetCommit        ErrorCode = 88
	ErrProducerFenced              ErrorCode = 90
	ErrResourceNotFound            ErrorCode = 91
	ErrDuplicateResource           ErrorCode = 92
	ErrUnknownTopicID              ErrorCode = 100
)

// Error implements the error interface so codes can be returned directly.
func (e ErrorCode) Error() string {
	if s, ok := errorNames[e]; ok {
		return s
	}
	return "kafka error code " + itoa(int(e))
}

// Retriable reports whether a client should retry the operation.
func (e ErrorCode) Retriable() bool {
	switch e {
	case ErrLeaderNotAvailable, ErrNotLeaderOrFollower, ErrRequestTimedOut,
		ErrNetworkException, ErrCoordinatorLoadInProgress, ErrCoordinatorNotAvailable,
		ErrNotCoordinator, ErrNotEnoughReplicas, ErrNotEnoughReplicasAfter,
		ErrRebalanceInProgress, ErrNotController, ErrKafkaStorageError,
		ErrUnstableOffsetCommit:
		return true
	}
	return false
}

var errorNames = map[ErrorCode]string{
	ErrNone:                        "NONE",
	ErrOffsetOutOfRange:            "OFFSET_OUT_OF_RANGE",
	ErrCorruptMessage:              "CORRUPT_MESSAGE",
	ErrUnknownTopicOrPartition:     "UNKNOWN_TOPIC_OR_PARTITION",
	ErrInvalidFetchSize:            "INVALID_FETCH_SIZE",
	ErrLeaderNotAvailable:          "LEADER_NOT_AVAILABLE",
	ErrNotLeaderOrFollower:         "NOT_LEADER_OR_FOLLOWER",
	ErrRequestTimedOut:             "REQUEST_TIMED_OUT",
	ErrBrokerNotAvailable:          "BROKER_NOT_AVAILABLE",
	ErrMessageTooLarge:             "MESSAGE_TOO_LARGE",
	ErrOffsetMetadataTooLarge:      "OFFSET_METADATA_TOO_LARGE",
	ErrNetworkException:            "NETWORK_EXCEPTION",
	ErrCoordinatorLoadInProgress:   "COORDINATOR_LOAD_IN_PROGRESS",
	ErrCoordinatorNotAvailable:     "COORDINATOR_NOT_AVAILABLE",
	ErrNotCoordinator:              "NOT_COORDINATOR",
	ErrInvalidTopic:                "INVALID_TOPIC_EXCEPTION",
	ErrRecordListTooLarge:          "RECORD_LIST_TOO_LARGE",
	ErrNotEnoughReplicas:           "NOT_ENOUGH_REPLICAS",
	ErrNotEnoughReplicasAfter:      "NOT_ENOUGH_REPLICAS_AFTER_APPEND",
	ErrInvalidRequiredAcks:         "INVALID_REQUIRED_ACKS",
	ErrIllegalGeneration:           "ILLEGAL_GENERATION",
	ErrInconsistentGroupProtocol:   "INCONSISTENT_GROUP_PROTOCOL",
	ErrInvalidGroupID:              "INVALID_GROUP_ID",
	ErrUnknownMemberID:             "UNKNOWN_MEMBER_ID",
	ErrInvalidSessionTimeout:       "INVALID_SESSION_TIMEOUT",
	ErrRebalanceInProgress:         "REBALANCE_IN_PROGRESS",
	ErrInvalidCommitOffsetSize:     "INVALID_COMMIT_OFFSET_SIZE",
	ErrTopicAuthorizationFailed:    "TOPIC_AUTHORIZATION_FAILED",
	ErrGroupAuthorizationFailed:    "GROUP_AUTHORIZATION_FAILED",
	ErrClusterAuthorizationFailed:  "CLUSTER_AUTHORIZATION_FAILED",
	ErrInvalidTimestamp:            "INVALID_TIMESTAMP",
	ErrUnsupportedVersion:          "UNSUPPORTED_VERSION",
	ErrTopicAlreadyExists:          "TOPIC_ALREADY_EXISTS",
	ErrInvalidPartitions:           "INVALID_PARTITIONS",
	ErrInvalidReplicationFactor:    "INVALID_REPLICATION_FACTOR",
	ErrInvalidReplicaAssignment:    "INVALID_REPLICA_ASSIGNMENT",
	ErrInvalidConfig:               "INVALID_CONFIG",
	ErrNotController:               "NOT_CONTROLLER",
	ErrInvalidRequest:              "INVALID_REQUEST",
	ErrUnsupportedForMessageFormat: "UNSUPPORTED_FOR_MESSAGE_FORMAT",
	ErrPolicyViolation:             "POLICY_VIOLATION",
	ErrOutOfOrderSequence:          "OUT_OF_ORDER_SEQUENCE_NUMBER",
	ErrDuplicateSequence:           "DUPLICATE_SEQUENCE_NUMBER",
	ErrInvalidProducerEpoch:        "INVALID_PRODUCER_EPOCH",
	ErrInvalidTxnState:             "INVALID_TXN_STATE",
	ErrInvalidProducerIDMapping:    "INVALID_PRODUCER_ID_MAPPING",
	ErrInvalidTransactionTimeout:   "INVALID_TRANSACTION_TIMEOUT",
	ErrConcurrentTransactions:      "CONCURRENT_TRANSACTIONS",
	ErrKafkaStorageError:           "KAFKA_STORAGE_ERROR",
	ErrUnknownProducerID:           "UNKNOWN_PRODUCER_ID",
	ErrUnsupportedCompression:      "UNSUPPORTED_COMPRESSION_TYPE",
	ErrMemberIDRequired:            "MEMBER_ID_REQUIRED",
	ErrInvalidRecord:               "INVALID_RECORD",
	ErrUnstableOffsetCommit:        "UNSTABLE_OFFSET_COMMIT",
	ErrProducerFenced:              "PRODUCER_FENCED",
	ErrResourceNotFound:            "RESOURCE_NOT_FOUND",
	ErrDuplicateResource:           "DUPLICATE_RESOURCE",
	ErrUnknownTopicID:              "UNKNOWN_TOPIC_ID",
}

func itoa(v int) string {
	if v == 0 {
		return "0"
	}
	neg := v < 0
	if neg {
		v = -v
	}
	var b [8]byte
	i := len(b)
	for v > 0 {
		i--
		b[i] = byte('0' + v%10)
		v /= 10
	}
	if neg {
		i--
		b[i] = '-'
	}
	return string(b[i:])
}
