// Copyright © 2026 Meroxa, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package destination

import "errors"

// Stable error codes for mirror mode. Each is a sentinel error that operators
// and agents can match with errors.Is; the code is the sentinel's message. The
// names follow the kafka mirror passthrough design in ConduitIO/conduit.
var (
	// Config validation.
	ErrCodeMirrorAcks                   = errors.New("KAFKA_MIRROR_ACKS")
	ErrCodeDeliveryTimeoutWithTS        = errors.New("KAFKA_DELIVERY_TIMEOUT_WITH_TIMESTAMP")
	ErrCodeMirrorFormatSet              = errors.New("KAFKA_MIRROR_FORMAT_SET")
	ErrCodeProduceTimeoutOutOfRange     = errors.New("KAFKA_PRODUCE_TIMEOUT_OUT_OF_RANGE")
	ErrCodeAllowUncheckedNeedsMirror    = errors.New("KAFKA_ALLOW_UNCHECKED_TOPIC_CONFIG_NEEDS_MIRROR")
	ErrCodeAllowUnverifiableNeedsMirror = errors.New("KAFKA_ALLOW_UNVERIFIABLE_RECREATION_NEEDS_MIRROR")
	ErrCodeRefreshIntervalOutOfRange    = errors.New("KAFKA_TOPIC_CONFIG_REFRESH_INTERVAL_OUT_OF_RANGE")

	// Open refusals in mirror mode.
	ErrCodeMirrorRecoveryUnbounded = errors.New("KAFKA_MIRROR_RECOVERY_UNBOUNDED")
	// ErrCodeMirrorRecreationUnverifiable is returned at Open (and for a
	// templated topic at its first record) when the broker reports no topic ID
	// for the destination topic (a templated topic: at its first record).
	ErrCodeMirrorRecreationUnverifiable = errors.New("KAFKA_MIRROR_RECREATION_UNVERIFIABLE")

	// Record failures in mirror mode.
	ErrCodePartitionInvalid          = errors.New("KAFKA_PARTITION_INVALID")
	ErrCodePartitionOutOfRange       = errors.New("KAFKA_PARTITION_OUT_OF_RANGE")
	ErrCodePartitionCountMismatch    = errors.New("KAFKA_PARTITION_COUNT_MISMATCH")
	ErrCodeDestinationTopicMissing   = errors.New("KAFKA_DESTINATION_TOPIC_MISSING")
	ErrCodeDestinationTopicRecreated = errors.New("KAFKA_DESTINATION_TOPIC_RECREATED")
	ErrCodeHeadersInvalid            = errors.New("KAFKA_HEADERS_INVALID")
	ErrCodeHeadersMissing            = errors.New("KAFKA_HEADERS_MISSING")
	// ErrCodeHeadersConflict is returned outside mirror mode when the headers
	// of a record cannot be decided: a processor changed both kafka.headers and
	// the kafka.header.<key> entries, or removed kafka.headers while the marker
	// says the source emitted it.
	ErrCodeHeadersConflict = errors.New("KAFKA_HEADERS_CONFLICT")
	// ErrCodeHeadersMarkerInvalid is returned outside mirror mode when
	// kafka.headers.marker is malformed.
	ErrCodeHeadersMarkerInvalid      = errors.New("KAFKA_HEADERS_MARKER_INVALID")
	ErrCodeTimestampInvalid          = errors.New("KAFKA_TIMESTAMP_INVALID")
	ErrCodeMirrorPayloadNotRaw       = errors.New("KAFKA_MIRROR_PAYLOAD_NOT_RAW")
	ErrCodeMirrorValueConflict       = errors.New("KAFKA_MIRROR_VALUE_CONFLICT")
	ErrCodeMirrorValueNullnessUnknwn = errors.New("KAFKA_MIRROR_VALUE_NULLNESS_UNKNOWN")
	ErrCodeMirrorKeyConflict         = errors.New("KAFKA_MIRROR_KEY_CONFLICT")
	ErrCodeMirrorKeyNullnessUnknown  = errors.New("KAFKA_MIRROR_KEY_NULLNESS_UNKNOWN")
	ErrCodeProduceTimeout            = errors.New("KAFKA_PRODUCE_TIMEOUT")

	// Record failures for message plans (Debezium-compatible output).
	ErrCodePlanInvalid             = errors.New("KAFKA_PLAN_INVALID")
	ErrCodeAcksRequired            = errors.New("KAFKA_ACKS_REQUIRED")
	ErrCodeMessageTooLarge         = errors.New("KAFKA_MESSAGE_TOO_LARGE")
	ErrCodeDebeziumRecordUnencoded = errors.New("KAFKA_DEBEZIUM_RECORD_UNENCODED")
	ErrCodePlanWithMirror          = errors.New("KAFKA_PLAN_WITH_MIRROR")

	// Topic configuration checks (see topicconfig.go).
	ErrCodeTopicConfigUnreadable       = errors.New("KAFKA_TOPIC_CONFIG_UNREADABLE")
	ErrCodeTimestampTypeLogAppend      = errors.New("KAFKA_TIMESTAMP_TYPE_LOG_APPEND")
	ErrCodeTimestampOutOfRange         = errors.New("KAFKA_TIMESTAMP_OUT_OF_RANGE")
	ErrCodeTimestampOlderThanRetention = errors.New("KAFKA_TIMESTAMP_OLDER_THAN_RETENTION")

	// Record size checks (see topicconfig.go).
	ErrCodeRecordTooLarge            = errors.New("KAFKA_RECORD_TOO_LARGE")
	ErrCodeBatchBytesExceedsTopicMax = errors.New("KAFKA_BATCH_BYTES_EXCEEDS_TOPIC_MAX")

	// Metric names. The SDK has no connector metrics API yet, so they are
	// reported as structured log fields with these names.
	MetricPostEnqueueErrors    = "kafka_destination_post_enqueue_errors_total"
	MetricUncheckedTopicConfig = "kafka_destination_unchecked_topic_config"
	MetricRefreshFailures      = "kafka_destination_topic_config_refresh_failures_total"
)
