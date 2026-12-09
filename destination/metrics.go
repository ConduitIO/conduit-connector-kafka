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

import (
	"context"
	"errors"
	"strconv"

	"github.com/conduitio/conduit-connector-kafka/common"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

// Prometheus metrics of the mirror destination (see the kafka mirror design,
// "Observability"). The SDK has no connector metrics API, so they are
// registered on prometheus.DefaultRegisterer. For the built-in connector that
// is the registry `conduit run` serves on /metrics. A standalone connector runs
// in its own process, where nothing scrapes it, and an embedded Conduit has its
// own registry: there the same names are structured log fields (the log lines
// stay as they were) until the SDK has a metrics API.
//
// None of them carries a pipeline label: the connector does not know its
// pipeline's ID.
var (
	metricMirrorRecords = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "kafka_destination_mirror_records_total",
		Help: "Records produced in mirror mode with preserved partition, timestamp and headers, confirmed by the broker.",
	}, []string{labelTopic})
	metricLossyHeaderFallback = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "kafka_destination_lossy_header_fallback_total",
		Help: "Records written with headers rebuilt from kafka.header.<k> under allowLossyHeaders.",
	}, []string{labelTopic})
	metricRefreshFailures = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "kafka_destination_topic_config_refresh_failures_total",
		Help: "Failed reads of a destination topic's configuration, by class (transient or fatal).",
	}, []string{labelTopic, "class"})
	metricUncheckedTopicConfig = promauto.NewGaugeVec(prometheus.GaugeOpts{
		Name: "kafka_destination_unchecked_topic_config",
		Help: "1 while allowUncheckedTopicConfig skips the topic configuration checks for the topic.",
	}, []string{labelTopic})
	metricProduceTimeouts = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "kafka_destination_produce_timeouts_total",
		Help: "Writes that hit produceTimeout (KAFKA_PRODUCE_TIMEOUT).",
	}, []string{labelTopic})
	metricPostEnqueueErrors = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: MetricPostEnqueueErrors,
		Help: "Produce errors reported after enqueue. Each one voids the per-partition ordering guarantee for that destination partition: alert on any increase.",
	}, []string{labelTopic, "partition"})
	metricRecordFailures = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "kafka_destination_record_failures_total",
		Help: "Records that failed before being produced, by stable error code.",
	}, []string{"code"})
)

// labelTopic is the topic label of the metrics above.
const labelTopic = "topic"

// Topic names can come from record data (a templated topic), and the default
// registry never forgets a series, so the distinct topic and (topic, partition)
// values reported are bounded per process: past the budget they are reported as
// "_other". A var, so a test can use a small or fresh budget.
var (
	topicLabels     = common.NewLabelBudget("topic", common.DefaultMetricLabelBudget)
	partitionLabels = common.NewLabelBudget("topic_partition", 4*common.DefaultMetricLabelBudget)
)

func topicLabel(ctx context.Context, topic string) string { return topicLabels.Value(ctx, topic) }

// partitionSeries returns the topic and partition labels of a post-enqueue error
// series: the topic label as above, and the partition collapsed to "_other" once
// the number of distinct (topic, partition) pairs passes its budget.
func partitionSeries(ctx context.Context, topic string, partition int32) (string, string) {
	t := topicLabel(ctx, topic)
	if partitionLabels.Value(ctx, t+"/"+partitionLabel(partition)) == common.OtherLabel {
		return t, common.OtherLabel
	}
	return t, partitionLabel(partition)
}

// allErrCodes lists every stable code, for metricCode.
var allErrCodes = []error{
	ErrCodeMirrorAcks, ErrCodeDeliveryTimeoutWithTS, ErrCodeMirrorFormatSet, ErrCodeProduceTimeoutOutOfRange,
	ErrCodeAllowUncheckedNeedsMirror, ErrCodeRefreshIntervalOutOfRange, ErrCodeMirrorRecoveryUnbounded, ErrCodeMirrorRecreationUnverifiable, ErrCodeAllowUnverifiableNeedsMirror,
	ErrCodePartitionInvalid, ErrCodePartitionOutOfRange, ErrCodePartitionCountMismatch, ErrCodeDestinationTopicMissing, ErrCodeDestinationTopicRecreated,
	ErrCodeHeadersInvalid, ErrCodeHeadersMissing, ErrCodeHeadersConflict, ErrCodeHeadersMarkerInvalid, ErrCodeTimestampInvalid, ErrCodeMirrorPayloadNotRaw,
	ErrCodeMirrorValueConflict, ErrCodeMirrorValueNullnessUnknwn, ErrCodeMirrorKeyConflict,
	ErrCodeMirrorKeyNullnessUnknown, ErrCodeProduceTimeout, ErrCodeTopicConfigUnreadable,
	ErrCodeTimestampTypeLogAppend, ErrCodeTimestampOutOfRange, ErrCodeTimestampOlderThanRetention,
	ErrCodeRecordTooLarge, ErrCodeBatchBytesExceedsTopicMax,
}

// metricCode returns the stable code err carries, or "other". The set of
// values is closed, so the label cannot grow without bound.
func metricCode(err error) string {
	for _, c := range allErrCodes {
		if errors.Is(err, c) {
			return c.Error()
		}
	}
	return "other"
}

func partitionLabel(p int32) string { return strconv.Itoa(int(p)) }
