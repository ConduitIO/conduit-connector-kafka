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

package kafka

import (
	"context"
	"errors"
	"strconv"
	"testing"
	"time"

	"github.com/conduitio/conduit-commons/opencdc"
	"github.com/conduitio/conduit-connector-kafka/destination"
	"github.com/conduitio/conduit-connector-kafka/mirror"
	"github.com/conduitio/conduit-connector-kafka/test"
	sdk "github.com/conduitio/conduit-connector-sdk"
	"github.com/google/uuid"
	"github.com/matryer/is"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
)

// External-state cases of the kafka mirror design: what can happen to the
// destination topic while Conduit is not looking. Each runs against the real
// broker of the CI job (Apache Kafka and Redpanda), because what a broker
// returns for topic configuration and topic IDs is exactly what the connector
// depends on. See docs/operations/kafka-mirror.md.

// createTopicWithConfig creates a topic with explicit configs and deletes it at
// the end of the test.
func createTopicWithConfig(t *testing.T, topic string, partitions int32, cfg map[string]string) {
	t.Helper()
	is := is.New(t)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	configs := map[string]*string{}
	for k, v := range cfg {
		configs[k] = &v
	}
	withAdmin(t, func(adm *kadm.Client) {
		resp, err := adm.CreateTopic(ctx, partitions, 1, configs, topic)
		is.NoErr(err)
		is.NoErr(resp.Err)
	})
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		withAdmin(t, func(adm *kadm.Client) { _, _ = adm.DeleteTopics(ctx, topic) })
	})
}

// openMirrorDestination opens a mirror destination on topic with the settings
// Conduit passes (a bounded recovery loop) and an interval short enough to test.
func openMirrorDestination(t *testing.T, topic string, extra map[string]string) sdk.Destination {
	t.Helper()
	is := is.New(t)
	ctx := context.Background()
	cfg := map[string]string{
		"servers":                               test.Servers(),
		"topic":                                 topic,
		"mirror":                                "true",
		"acks":                                  "all",
		"topicConfigRefreshInterval":            "10s",
		"conduit.pipeline.maxSameRecordRetries": "10",
	}
	for k, v := range extra {
		cfg[k] = v
	}
	dst := NewDestination()
	is.NoErr(sdk.Util.ParseConfig(ctx, cfg, dst.Config(), Connector.NewSpecification().DestinationParams))
	is.NoErr(dst.Open(ctx))
	t.Cleanup(func() { _ = dst.Teardown(ctx) })
	return dst
}

// mirrorRecord is a record as the source emits it with emitMirrorMetadata.
func mirrorRecord(topic string, partition int, ts time.Time, n int) opencdc.Record {
	return opencdc.Record{
		Position: opencdc.Position("p" + strconv.Itoa(n)),
		Key:      opencdc.RawData("key-" + strconv.Itoa(n)),
		Payload:  opencdc.Change{After: opencdc.RawData("value-" + strconv.Itoa(n))},
		Metadata: opencdc.Metadata{
			mirror.Partition:  strconv.Itoa(partition),
			mirror.Partitions: "1",
			mirror.Offset:     strconv.Itoa(n),
			mirror.Timestamp:  strconv.FormatInt(ts.UnixMilli(), 10),
			mirror.Headers:    "[]",
			mirror.KeyNull:    "false",
			mirror.ValueNull:  "false",
		},
	}
}

// countRecords reads a topic from the start for a few seconds and counts what is there.
func countRecords(t *testing.T, topic string) int {
	t.Helper()
	is := is.New(t)
	cl, err := kgo.NewClient(
		kgo.SeedBrokers(test.ServerList()...),
		kgo.ConsumeTopics(topic),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
	)
	is.NoErr(err)
	defer cl.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Second)
	defer cancel()
	n := 0
	for ctx.Err() == nil {
		n += len(cl.PollFetches(ctx).Records())
	}
	return n
}

// LogAppendTime on the destination: the broker would overwrite the preserved
// timestamp, so the record is refused and nothing is written.
func TestMirror_Integration_LogAppendTimeTopicIsRefused(t *testing.T) {
	is := is.New(t)
	ctx := context.Background()
	topic := "mirror-lat-" + uuid.NewString()
	createTopicWithConfig(t, topic, 1, map[string]string{"message.timestamp.type": "LogAppendTime"})
	dst := openMirrorDestination(t, topic, nil)

	n, err := dst.Write(ctx, []opencdc.Record{mirrorRecord(topic, 0, time.Now(), 1)})
	is.True(errors.Is(err, destination.ErrCodeTimestampTypeLogAppend))
	is.Equal(n, 0)
	is.Equal(countRecords(t, topic), 0)
}

// Retention shorter than the record's age: the broker would acknowledge the
// write and delete the record (the loss the design's spike 7 reproduced), so
// the record is refused and nothing is written. With retention that holds, the
// same old record is written.
func TestMirror_Integration_RetentionShorterThanRecordAgeIsRefused(t *testing.T) {
	is := is.New(t)
	ctx := context.Background()
	old := time.Now().Add(-10 * 24 * time.Hour)

	short := "mirror-ret-short-" + uuid.NewString()
	createTopicWithConfig(t, short, 1, map[string]string{"retention.ms": "90000"})
	dst := openMirrorDestination(t, short, nil)
	n, err := dst.Write(ctx, []opencdc.Record{mirrorRecord(short, 0, old, 1)})
	is.True(errors.Is(err, destination.ErrCodeTimestampOlderThanRetention))
	is.Equal(n, 0)
	is.Equal(countRecords(t, short), 0)

	long := "mirror-ret-long-" + uuid.NewString()
	createTopicWithConfig(t, long, 1, map[string]string{"retention.ms": "-1"})
	dst = openMirrorDestination(t, long, nil)
	n, err = dst.Write(ctx, []opencdc.Record{mirrorRecord(long, 0, old, 1)})
	is.NoErr(err)
	is.Equal(n, 1)
	is.Equal(countRecords(t, long), 1)
}

// The destination topic is dropped and created again while the pipeline runs.
// The mirror would continue from the source's committed offset into an empty
// topic, so the next count read (after one refresh interval) fails closed with
// KAFKA_DESTINATION_TOPIC_RECREATED, by topic ID where the broker reports one
// (Apache Kafka) and by end offsets where it does not (Redpanda v25.1.5).
func TestMirror_Integration_RecreatedDestinationTopicIsRefused(t *testing.T) {
	is := is.New(t)
	ctx := context.Background()
	topic := "mirror-recreated-" + uuid.NewString()
	createTopicWithConfig(t, topic, 1, map[string]string{"retention.ms": "-1"})
	dst := openMirrorDestination(t, topic, nil)

	n, err := dst.Write(ctx, []opencdc.Record{mirrorRecord(topic, 0, time.Now(), 1)})
	is.NoErr(err)
	is.Equal(n, 1)

	// Which detector fires depends on the broker: Apache Kafka reports topic IDs,
	// Redpanda v25.1.5 does not (and is caught by its end offsets).
	var zero kadm.TopicID
	withAdmin(t, func(adm *kadm.Client) {
		md, err := adm.Metadata(ctx, topic)
		is.NoErr(err)
		t.Logf("topic IDs reported by this broker: %v", md.Topics[topic].ID != zero)
	})

	withAdmin(t, func(adm *kadm.Client) {
		_, err := adm.DeleteTopics(ctx, topic)
		is.NoErr(err)
	})
	// The broker takes a moment to finish a delete before the name can be reused.
	deadline := time.Now().Add(30 * time.Second)
	for {
		var created bool
		withAdmin(t, func(adm *kadm.Client) {
			resp, err := adm.CreateTopic(ctx, 1, 1, map[string]*string{"retention.ms": ptr("-1")}, topic)
			created = err == nil && resp.Err == nil
		})
		if created {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("could not create the topic again")
		}
		time.Sleep(500 * time.Millisecond)
	}

	// Past the 10s refresh interval the count is read again. Until then the
	// cached count is used, which is the exposure window the design states.
	time.Sleep(11 * time.Second)
	n, err = dst.Write(ctx, []opencdc.Record{mirrorRecord(topic, 0, time.Now(), 2)})
	is.True(errors.Is(err, destination.ErrCodeDestinationTopicRecreated))
	is.Equal(n, 0)
	is.Equal(countRecords(t, topic), 0) // nothing was written to the new topic
}

// recreateTopic drops topic and creates it again with the same settings,
// waiting out the broker finishing the delete.
func recreateTopic(t *testing.T, topic string, partitions int32) {
	t.Helper()
	is := is.New(t)
	ctx := context.Background()
	withAdmin(t, func(adm *kadm.Client) {
		_, err := adm.DeleteTopics(ctx, topic)
		is.NoErr(err)
	})
	deadline := time.Now().Add(30 * time.Second)
	for {
		var created bool
		withAdmin(t, func(adm *kadm.Client) {
			resp, err := adm.CreateTopic(ctx, partitions, 1, map[string]*string{"retention.ms": ptr("-1")}, topic)
			created = err == nil && resp.Err == nil
		})
		if created {
			return
		}
		if time.Now().After(deadline) {
			t.Fatal("could not create the topic again")
		}
		time.Sleep(500 * time.Millisecond)
	}
}

// The destination topic is dropped and created again while the pipeline keeps
// writing to it, as a live pipeline does. The pipeline's own writes refill the
// new topic, so an end-offset comparison (the only detector on Redpanda, which
// reports no topic IDs) is blind to it: at v25.1.5 the reviewer wrote 123
// records into the new topic and the 3 earlier ones were gone, with no error.
//
// What no append-only log can do is hand out an offset at or below one this
// producer already saw confirmed. The first write after the recreate does, so
// it is detected on that write, long before the 10s refresh interval, on both
// brokers. Invariant 3.
func TestMirror_Integration_RecreatedTopicRefilledByPipelineIsRefused(t *testing.T) {
	is := is.New(t)
	ctx := context.Background()
	topic := "mirror-refilled-" + uuid.NewString()
	createTopicWithConfig(t, topic, 1, map[string]string{"retention.ms": "-1"})
	dst := openMirrorDestination(t, topic, nil)

	for i := 1; i <= 3; i++ {
		n, err := dst.Write(ctx, []opencdc.Record{mirrorRecord(topic, 0, time.Now(), i)})
		is.NoErr(err)
		is.Equal(n, 1)
	}

	recreateTopic(t, topic, 1)

	// One record every 200ms, well inside the 10s refresh interval.
	start := time.Now()
	var acked int
	var werr error
	for i := 4; time.Since(start) < 25*time.Second; i++ {
		n, err := dst.Write(ctx, []opencdc.Record{mirrorRecord(topic, 0, time.Now(), i)})
		acked += n
		if err != nil {
			werr = err
			break
		}
		time.Sleep(200 * time.Millisecond)
	}
	t.Logf("refused after %s, %d record(s) acked into the new topic", time.Since(start), acked)
	is.True(werr != nil) // never detected: the records were silently diverted
	is.True(errors.Is(werr, destination.ErrCodeDestinationTopicRecreated))
	is.True(time.Since(start) < 8*time.Second) // before any refresh interval could have caught it
	is.True(acked <= 1)                        // only the record that revealed the recreate
	is.True(countRecords(t, topic) <= 1)

	// And it keeps failing: the pipeline has to be restarted to accept the topic.
	_, err := dst.Write(ctx, []opencdc.Record{mirrorRecord(topic, 0, time.Now(), 100)})
	is.True(errors.Is(err, destination.ErrCodeDestinationTopicRecreated))
}

func ptr(s string) *string { return &s }

// DescribeConfigs denied by an ACL cannot be run here: the test brokers have no
// authorizer. The refusal is covered at the unit level
// (TestMirrorRefusesWhenDescribeConfigsDenied); this stays visible as skipped
// until the test compose has an authorizer.
func TestMirror_Integration_DescribeConfigsDeniedIsRefused(t *testing.T) {
	t.Skip("the test brokers (compose-kafka.yaml, compose-redpanda.yaml) run without an authorizer, so DescribeConfigs cannot be denied; covered by TestMirrorRefusesWhenDescribeConfigsDenied against constructed errors")
}
