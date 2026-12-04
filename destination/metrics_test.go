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
	"fmt"
	"testing"
	"time"

	"github.com/conduitio/conduit-commons/opencdc"
	"github.com/conduitio/conduit-connector-kafka/common"
	"github.com/conduitio/conduit-connector-kafka/mirror"
	"github.com/matryer/is"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
)

func TestMetricCode(t *testing.T) {
	is := is.New(t)
	for _, c := range allErrCodes {
		is.Equal(metricCode(errors.Join(errors.New("x"), c)), c.Error())
	}
	is.Equal(metricCode(errors.New("something else")), "other")
}

func TestMetrics_PostEnqueueErrorsAreLabelledByPartition(t *testing.T) {
	is := is.New(t)
	p := topicConfigProducer(described(nil))
	c := metricPostEnqueueErrors.WithLabelValues("metric-topic", "7")
	before := testutil.ToFloat64(c)

	p.recordPostEnqueueError(context.Background(), &kgo.Record{Topic: "metric-topic", Partition: 7}, errors.New("boom"))
	is.Equal(testutil.ToFloat64(c)-before, 1.0)
	// A different partition is a different series.
	is.Equal(testutil.ToFloat64(metricPostEnqueueErrors.WithLabelValues("metric-topic", "8")), 0.0)
}

func TestMetrics_RefreshFailuresAreClassified(t *testing.T) {
	is := is.New(t)
	ctx := context.Background()
	now := fixedNow
	r := described(nil)
	p := topicConfigProducer(r)
	p.now = func() time.Time { return now }
	is.NoErr(p.checkMirrorTopicConfig(ctx, "dst", tsRec(fixedNow)))

	transient := metricRefreshFailures.WithLabelValues("dst", "transient")
	fatal := metricRefreshFailures.WithLabelValues("dst", "fatal")
	t0, f0 := testutil.ToFloat64(transient), testutil.ToFloat64(fatal)

	now = now.Add(6 * time.Minute)
	r.reply = func([]string) (kadm.ResourceConfigs, error) {
		return nil, &kadm.ShardErrors{Name: "DescribeConfigs", Errs: []kadm.ShardError{{Err: errors.New("reset")}}}
	}
	is.True(p.checkMirrorTopicConfig(ctx, "dst", tsRec(fixedNow)) != nil)
	is.Equal(testutil.ToFloat64(transient)-t0, 1.0)

	r.reply = func([]string) (kadm.ResourceConfigs, error) {
		return nil, &kadm.AuthError{Err: kerr.TopicAuthorizationFailed}
	}
	is.True(p.checkMirrorTopicConfig(ctx, "dst", tsRec(fixedNow)) != nil)
	is.Equal(testutil.ToFloat64(fatal)-f0, 1.0)
}

func TestMetrics_UncheckedGaugeAndLossyFallback(t *testing.T) {
	is := is.New(t)
	ctx := context.Background()
	p := topicConfigProducer(described(nil))
	p.allowUncheckedTopicConfig = true
	p.allowLossyHeaders = true
	p.partitions = map[string]int32{"gauge-topic": 8}
	p.defaultTopic = "gauge-topic"

	md := validMirrorMetadata()
	delete(md, mirror.Headers) // not emitted: the lossy fallback applies
	md[mirror.Timestamp] = "1760000000000"
	rec := opencdc.Record{Key: opencdc.RawData("k"), Payload: opencdc.Change{After: opencdc.RawData("v")}, Metadata: md}

	lossy := metricLossyHeaderFallback.WithLabelValues("gauge-topic")
	l0 := testutil.ToFloat64(lossy)
	_, err := p.prepareMirrorRecord(ctx, rec)
	is.NoErr(err)
	is.Equal(testutil.ToFloat64(lossy)-l0, 1.0)
	is.Equal(testutil.ToFloat64(metricUncheckedTopicConfig.WithLabelValues("gauge-topic")), 1.0)
}

// Through Produce on kfake: confirmed records are counted by topic, and a
// record that fails before enqueue is counted by its stable code.
func TestMetrics_ProduceCountsConfirmedAndFailedRecords(t *testing.T) {
	is := is.New(t)
	p, _ := newLingerProducer(t, true, 1<<20)

	confirmed := metricMirrorRecords.WithLabelValues(lingerTestTopic)
	c0 := testutil.ToFloat64(confirmed)
	n, err := p.Produce(context.Background(), lingerRecords(3, true))
	is.NoErr(err)
	is.Equal(n, 3)
	is.Equal(testutil.ToFloat64(confirmed)-c0, 3.0)

	failed := metricRecordFailures.WithLabelValues(ErrCodePartitionInvalid.Error())
	f0 := testutil.ToFloat64(failed)
	recs := lingerRecords(2, true)
	delete(recs[1].Metadata, mirror.Partition)
	n, err = p.Produce(context.Background(), recs)
	is.True(errors.Is(err, ErrCodePartitionInvalid))
	is.Equal(n, 0)
	is.Equal(testutil.ToFloat64(failed)-f0, 1.0)
	is.Equal(testutil.ToFloat64(confirmed)-c0, 3.0) // nothing from the failed batch was counted
}

// Topic names can come from record data. Feeding 10k distinct topics through
// the real code paths that label a metric must leave the series count bounded
// by the label budget, with the overflow reported as "_other".
func TestMetrics_TopicCardinalityIsBounded(t *testing.T) {
	is := is.New(t)
	ctx := context.Background()
	oldT, oldP := topicLabels, partitionLabels
	topicLabels = common.NewLabelBudget("topic", 256)
	partitionLabels = common.NewLabelBudget("topic_partition", 1024)
	t.Cleanup(func() { topicLabels, partitionLabels = oldT, oldP })

	vecs := map[string]interface {
		prometheus.Collector
	}{
		"mirror records":   metricMirrorRecords,
		"lossy headers":    metricLossyHeaderFallback,
		"refresh failures": metricRefreshFailures,
		"unchecked":        metricUncheckedTopicConfig,
		"produce timeouts": metricProduceTimeouts,
		"post-enqueue":     metricPostEnqueueErrors,
	}
	before := map[string]int{}
	for name, v := range vecs {
		before[name] = testutil.CollectAndCount(v)
	}

	p := topicConfigProducer(described(nil))
	p.allowLossyHeaders = true
	for i := 0; i < 10000; i++ {
		topic := fmt.Sprintf("tenant-%d", i)
		rec := &kgo.Record{Topic: topic, Partition: int32(i % 3)}

		p.countConfirmed(ctx, []*kgo.Record{rec}, []error{nil})                          // mirror records
		p.recordPostEnqueueError(ctx, rec, errors.New("boom"))                           // post-enqueue, with partition
		p.noteUncheckedTopicConfig(ctx, topic)                                           // unchecked gauge
		metricLossyHeaderFallback.WithLabelValues(topicLabel(ctx, topic)).Inc()          // lossy headers (call-site form)
		metricProduceTimeouts.WithLabelValues(topicLabel(ctx, topic)).Inc()              // produce timeouts
		metricRefreshFailures.WithLabelValues(topicLabel(ctx, topic), "transient").Inc() // refresh failures
	}

	for name, v := range vecs {
		added := testutil.CollectAndCount(v) - before[name]
		limit := 256 + 1 // distinct topics plus "_other"
		if name == "post-enqueue" {
			limit = 1024 + 3 // distinct (topic, partition) pairs plus "_other" per partition label
		}
		if added > limit {
			t.Errorf("%s: %d new series for 10000 distinct topics, want at most %d", name, added, limit)
		}
	}
	// The overflow landed in "_other", not nowhere.
	is.True(testutil.ToFloat64(metricMirrorRecords.WithLabelValues(common.OtherLabel)) >= 10000-256)
	is.Equal(topicLabels.Len(), 256)
}
