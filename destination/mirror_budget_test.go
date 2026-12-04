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
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/conduitio/conduit-commons/opencdc"
	"github.com/conduitio/conduit-connector-kafka/common"
	"github.com/matryer/is"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kfake"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
)

func TestMirrorRefusesRecordOverTopicLimit(t *testing.T) {
	ctx := context.Background()
	rec := &kgo.Record{
		Key:   []byte("k"),
		Value: make([]byte, 500),
		Headers: []kgo.RecordHeader{
			{Key: "h", Value: make([]byte, 600)}, // headers count toward the limit
		},
		Timestamp: fixedNow,
	}

	t.Run("over the topic limit", func(t *testing.T) {
		is := is.New(t)
		p := topicConfigProducer(described(map[string]string{cfgMaxMessageBytes: "1000"}))
		p.batchBytes = 1000
		err := p.checkMirrorTopicConfig(ctx, "dst", rec)
		is.True(errors.Is(err, ErrCodeRecordTooLarge))
		is.True(strings.Contains(err.Error(), "maxMessageBytesOverride"))
	})
	t.Run("the batchBytes cap applies when lower", func(t *testing.T) {
		is := is.New(t)
		p := topicConfigProducer(described(map[string]string{cfgMaxMessageBytes: "1048588"}))
		p.batchBytes = 1000
		is.True(errors.Is(p.checkMirrorTopicConfig(ctx, "dst", rec), ErrCodeRecordTooLarge))
	})
	t.Run("the override replaces the topic limit", func(t *testing.T) {
		is := is.New(t)
		p := topicConfigProducer(described(map[string]string{cfgMaxMessageBytes: "1000"}))
		p.batchBytes = 5000
		p.maxMessageBytesOverride = 5000
		is.NoErr(p.checkMirrorTopicConfig(ctx, "dst", rec))
	})
	t.Run("fits", func(t *testing.T) {
		is := is.New(t)
		p := topicConfigProducer(described(nil))
		p.batchBytes = 1 << 20
		is.NoErr(p.checkMirrorTopicConfig(ctx, "dst", tsRec(fixedNow)))
	})
	t.Run("a missing max.message.bytes is unreadable, not unlimited", func(t *testing.T) {
		is := is.New(t)
		rc := resourceConfig("dst", nil)
		var kept []kadm.Config
		for _, c := range rc.Configs {
			if c.Key != cfgMaxMessageBytes {
				kept = append(kept, c)
			}
		}
		rc.Configs = kept
		p := topicConfigProducer(&fakeReader{reply: func([]string) (kadm.ResourceConfigs, error) {
			return kadm.ResourceConfigs{rc}, nil
		}})
		is.True(errors.Is(p.checkMirrorTopicConfig(ctx, "dst", tsRec(fixedNow)), ErrCodeTopicConfigUnreadable))
	})
}

func TestMirrorRefusesBatchBytesOverTopicMax(t *testing.T) {
	is := is.New(t)
	ctx := context.Background()
	p := topicConfigProducer(described(map[string]string{cfgMaxMessageBytes: "1000"}))
	p.batchBytes = 2000

	err := p.checkMirrorTopicConfig(ctx, "dst", tsRec(fixedNow))
	is.True(errors.Is(err, ErrCodeBatchBytesExceedsTopicMax))
	is.True(strings.Contains(err.Error(), "batchBytes"))

	p.maxMessageBytesOverride = 4000 // the override replaces the topic limit here too
	is.NoErr(p.checkMirrorTopicConfig(ctx, "dst", tsRec(fixedNow)))
}

// TestTopicConfig_NoStaleConfigServed: retention is lowered while the broker
// is unreachable for DescribeConfigs. The cached configuration is served only
// while younger than one refresh interval; after that the read is due, it
// fails, and nothing is produced under the old (now unsafe) settings.
func TestTopicConfig_NoStaleConfigServed(t *testing.T) {
	is := is.New(t)
	ctx := context.Background()
	now := fixedNow
	r := described(map[string]string{cfgRetentionMs: "-1"}) // infinite retention
	p := topicConfigProducer(r)
	p.now = func() time.Time { return now }
	old := tsRec(fixedNow.Add(-10 * 24 * time.Hour)) // a 10 day old record

	// Under infinite retention the old record is fine; the config is cached.
	is.NoErr(p.checkMirrorTopicConfig(ctx, "dst", old))
	is.Equal(r.calls, 1)

	// An operator lowers retention to 90s, and DescribeConfigs stops working.
	r.reply = func([]string) (kadm.ResourceConfigs, error) {
		return nil, &kadm.ShardErrors{Name: "DescribeConfigs", Errs: []kadm.ShardError{{Err: errors.New("connection reset")}}}
	}

	// Inside the interval the cache is the verified state: still served.
	now = now.Add(4 * time.Minute)
	is.NoErr(p.checkMirrorTopicConfig(ctx, "dst", old))
	is.Equal(r.calls, 1)

	// Past one interval the cache is not used. The read fails and so does the
	// record, on every attempt, however long the outage lasts.
	for _, step := range []time.Duration{2 * time.Minute, 11 * time.Second, time.Hour, 24 * time.Hour} {
		now = now.Add(step)
		err := p.checkMirrorTopicConfig(ctx, "dst", old)
		is.True(errors.Is(err, ErrCodeTopicConfigUnreadable))
	}

	// The broker is back, with the lowered retention: the record is refused by
	// the real configuration, not passed by the stale one.
	r.reply = described(map[string]string{cfgRetentionMs: "90000"}).reply
	is.True(errors.Is(p.checkMirrorTopicConfig(ctx, "dst", old), ErrCodeTimestampOlderThanRetention))

	// An authorization failure at a refresh fails too, as before.
	r.reply = func([]string) (kadm.ResourceConfigs, error) {
		return nil, &kadm.AuthError{Err: kerr.TopicAuthorizationFailed}
	}
	now = now.Add(6 * time.Minute)
	is.True(errors.Is(p.checkMirrorTopicConfig(ctx, "dst", old), ErrCodeTopicConfigUnreadable))
}

// TestFranzProducer_Mirror_NothingProducedUnderStaleConfig: through Produce,
// the stale-config refusal produces nothing and acks nothing.
func TestFranzProducer_Mirror_NothingProducedUnderStaleConfig(t *testing.T) {
	is := is.New(t)
	p, addr := newLingerProducer(t, true, 1<<20)
	_ = addr
	now := time.Now()
	r := described(map[string]string{cfgRetentionMs: "-1"})
	p.allowUncheckedTopicConfig = false
	p.describer = r
	p.now = func() time.Time { return now }
	p.refreshInterval = time.Minute
	p.batchBytes = 1 << 20

	n, err := p.Produce(context.Background(), lingerRecords(2, true))
	is.NoErr(err)
	is.Equal(n, 2)

	r.reply = func([]string) (kadm.ResourceConfigs, error) { return nil, errors.New("down") }
	now = now.Add(2 * time.Minute)
	n, err = p.Produce(context.Background(), lingerRecords(2, true))
	is.True(errors.Is(err, ErrCodeTopicConfigUnreadable))
	is.Equal(n, 0)
}

// TestFranzProducer_Mirror_PrepareFailureAcksNothing_WithClient (Invariant 1,
// the same property as main's test in franz_mirror_prepare_test.go, here with a
// real client and the topic-config path in place): records are
// prepared before any is enqueued, so a failure at record i means none of them
// was written. Returning i would make the SDK ack records[:i] that never
// reached Kafka.
func TestFranzProducer_Mirror_PrepareFailureAcksNothing_WithClient(t *testing.T) {
	is := is.New(t)
	p, _ := newLingerProducer(t, true, 1<<20)
	recs := lingerRecords(3, true)
	delete(recs[2].Metadata, "kafka.partition") // record 2 fails to prepare

	n, err := p.Produce(context.Background(), recs)
	is.True(errors.Is(err, ErrCodePartitionInvalid))
	is.Equal(n, 0)
}

// TestFranzProducer_Mirror_PrepareIsBoundedByProduceTimeout: the deadline is
// computed once at the start of Produce and covers the prepare loop. Every
// record waits on a metadata request the broker never answers; the batch does
// not take N times anything, it ends at produceTimeout.
func TestFranzProducer_Mirror_PrepareIsBoundedByProduceTimeout(t *testing.T) {
	is := is.New(t)
	c, err := kfake.NewCluster(kfake.NumBrokers(1), kfake.SeedTopics(6, lingerTestTopic))
	is.NoErr(err)
	t.Cleanup(c.Close)
	cl, err := kgo.NewClient(
		kgo.SeedBrokers(c.ListenAddrs()...),
		kgo.DefaultProduceTopic(lingerTestTopic),
		kgo.RecordPartitioner(kgo.ManualPartitioner()),
	)
	is.NoErr(err)
	const timeout = time.Second
	p := &FranzProducer{
		client: cl, keyEncoder: bytesEncoder{}, defaultTopic: lingerTestTopic, mirror: true,
		produceTimeout: timeout, closed: make(chan struct{}),
		allowUncheckedTopicConfig: true, now: time.Now, refreshInterval: time.Minute,
		topicCfgs: map[string]cachedTopicConfig{}, uncheckedWarned: map[string]time.Time{},
		partitions:    map[string]int32{lingerTestTopic: 3}, // stale: the broker has 6
		partitionWait: 10 * time.Second,
	}
	release := holdMetadata(t, c)
	defer release()
	defer func() { _ = p.Close(context.Background()) }()

	recs := lingerRecords(8, true)
	for _, r := range recs {
		r.Metadata["kafka.partition"] = "5"
	}
	start := time.Now()
	n, err := p.Produce(context.Background(), recs)
	elapsed := time.Since(start)

	is.True(errors.Is(err, ErrCodeProduceTimeout))
	is.Equal(n, 0)
	is.True(elapsed < 3*timeout) // far below 8 records x 10s
}

func holdMetadata(t *testing.T, c *kfake.Cluster) func() {
	t.Helper()
	release := make(chan struct{})
	var once sync.Once
	rel := func() { once.Do(func() { close(release) }) }
	c.ControlKey(int16(kmsg.Metadata), func(kmsg.Request) (kmsg.Response, error, bool) {
		c.KeepControl()
		c.SleepControl(func() { <-release })
		return nil, nil, false
	})
	t.Cleanup(rel)
	return rel
}

// TestFranzProducer_Mirror_EnqueueBoundedByProduceTimeout: with a buffer of
// one record and a broker that never answers, Client.Produce blocks in the
// enqueue loop. The timer covers that loop, so the call returns within
// produceTimeout with KAFKA_PRODUCE_TIMEOUT and the producer is poisoned.
func TestFranzProducer_Mirror_EnqueueBoundedByProduceTimeout(t *testing.T) {
	is := is.New(t)
	c, err := kfake.NewCluster(kfake.NumBrokers(1), kfake.SeedTopics(3, lingerTestTopic))
	is.NoErr(err)
	t.Cleanup(c.Close)
	cl, err := kgo.NewClient(
		kgo.SeedBrokers(c.ListenAddrs()...),
		kgo.DefaultProduceTopic(lingerTestTopic),
		kgo.RecordPartitioner(kgo.ManualPartitioner()),
		kgo.MaxBufferedRecords(1),
		kgo.ProducerLinger(testLinger),
	)
	is.NoErr(err)
	p := &FranzProducer{
		client: cl, keyEncoder: bytesEncoder{}, defaultTopic: lingerTestTopic, mirror: true,
		produceTimeout: 500 * time.Millisecond, partitions: map[string]int32{}, closed: make(chan struct{}),
		allowUncheckedTopicConfig: true, now: time.Now, refreshInterval: time.Minute,
		topicCfgs: map[string]cachedTopicConfig{}, uncheckedWarned: map[string]time.Time{},
	}
	release := holdProduces(t, c)
	defer release()
	defer func() { _ = p.Close(context.Background()) }()

	timeouts := metricProduceTimeouts.WithLabelValues(lingerTestTopic)
	t0 := testutil.ToFloat64(timeouts)
	start := time.Now()
	n, err := p.Produce(context.Background(), lingerRecords(5, true))
	elapsed := time.Since(start)
	is.Equal(testutil.ToFloat64(timeouts)-t0, 1.0) // counted once

	is.True(errors.Is(err, ErrCodeProduceTimeout))
	is.Equal(n, 0)                   // nothing was confirmed, nothing is acked
	is.True(elapsed < 5*time.Second) // bounded by produceTimeout, not by the broker
	is.True(p.poisoned.Load())
}

// TestFranzProducer_Mirror_GrownTopic: a record for a partition that was added
// after the client loaded its metadata is produced once the client learns of
// it, instead of failing with franz-go's uncoded error.
func TestFranzProducer_Mirror_GrownTopic(t *testing.T) {
	is := is.New(t)
	ctx := context.Background()
	p, err := kfakeMirrorProducer(t, nil, func(c *Config) { c.Topic = "dst" })
	is.NoErr(err)
	p.partitionWait = 20 * time.Second

	// Produce once so the client has loaded the topic (3 partitions).
	n, err := p.Produce(ctx, []opencdc.Record{mirrorRecordAt(time.Now())})
	is.NoErr(err)
	is.Equal(n, 1)

	adm := kadm.NewClient(p.client)
	_, err = adm.UpdatePartitions(ctx, 6, "dst")
	is.NoErr(err)
	_ = strconv.Itoa

	rec := mirrorRecordAt(time.Now())
	rec.Metadata["kafka.partition"] = "5"
	n, err = p.Produce(ctx, []opencdc.Record{rec})
	is.NoErr(err)
	is.Equal(n, 1)
}

var _ = common.Config{}

var _ = common.Config{}

// TestRecordSizeEstimate_NeverUndercountsTheWireEncoding encodes records with
// franz-go's own kmsg encoder, at the widest varints Kafka allows (length,
// offset delta, a 10 byte timestamp delta), and requires the estimate to be at
// least the 61 byte batch header plus that encoding.
func TestRecordSizeEstimate_NeverUndercountsTheWireEncoding(t *testing.T) {
	is := is.New(t)
	sizes := []int{0, 1, 127, 128, 16383, 16384, 70000}
	for _, kn := range sizes {
		for _, vn := range sizes {
			for _, hn := range []int{0, 1, 3} {
				key, value := make([]byte, kn), make([]byte, vn)
				var headers []kgo.RecordHeader
				var wire []kmsg.Header
				for i := 0; i < hn; i++ {
					h := kgo.RecordHeader{Key: strings.Repeat("k", 200*i), Value: make([]byte, 130*i)}
					headers = append(headers, h)
					wire = append(wire, kmsg.Header{Key: h.Key, Value: h.Value})
				}
				rec := kmsg.Record{
					Length:           1<<31 - 1, // widest varint
					TimestampDelta64: 1<<62 + 12345,
					OffsetDelta:      1<<31 - 1,
					Key:              key,
					Value:            value,
					Headers:          wire,
				}
				encoded := int64(len(rec.AppendTo(nil))) + batchHeaderBytes
				est := recordSizeEstimate(key, value, headers)
				if est < encoded {
					t.Fatalf("key=%d value=%d headers=%d: estimate %d < encoded batch %d", kn, vn, hn, est, encoded)
				}
			}
		}
	}
	is.True(true)
}

// TestMirror_MessageTooLargeInvalidatesTheTopicConfig: a broker
// MESSAGE_TOO_LARGE means the size we trusted was wrong or the topic limit
// changed. The cached configuration is dropped, the next record reads it again,
// and if that read fails the record fails; if it succeeds with the smaller
// limit the record is refused by it.
func TestMirror_MessageTooLargeInvalidatesTheTopicConfig(t *testing.T) {
	is := is.New(t)
	ctx := context.Background()
	r := described(map[string]string{cfgMaxMessageBytes: "1048588"})
	p := topicConfigProducer(r)
	p.batchBytes = 1000
	rec := &kgo.Record{Key: []byte("k"), Value: make([]byte, 500), Timestamp: fixedNow}

	is.NoErr(p.checkMirrorTopicConfig(ctx, "dst", rec))
	is.Equal(r.calls, 1)

	p.recordPostEnqueueError(ctx, &kgo.Record{Topic: "dst"}, kerr.MessageTooLarge)

	// The refresh fails: the record fails, nothing is produced under the old config.
	r.reply = func([]string) (kadm.ResourceConfigs, error) { return nil, errors.New("down") }
	is.True(errors.Is(p.checkMirrorTopicConfig(ctx, "dst", rec), ErrCodeTopicConfigUnreadable))

	// The refresh succeeds with the lowered limit: the record is refused by it.
	r.reply = described(map[string]string{cfgMaxMessageBytes: "500"}).reply
	p.batchBytes = 500
	is.True(errors.Is(p.checkMirrorTopicConfig(ctx, "dst", rec), ErrCodeRecordTooLarge))
}

// TestWaitForClientPartition covers the grown-topic wait on its own: it forces
// a refresh on every poll, returns as soon as the client knows the partition,
// ends at the bound with KAFKA_PARTITION_OUT_OF_RANGE when it never does, and
// stops at once when the context ends.
func TestWaitForClientPartition(t *testing.T) {
	newP := func(known func(string, int32) bool) (*FranzProducer, *int) {
		refreshes := 0
		return &FranzProducer{
			partitionWait:        300 * time.Millisecond,
			clientKnowsPartition: known,
			forceRefresh:         func() { refreshes++ },
		}, &refreshes
	}

	t.Run("learned after a few polls", func(t *testing.T) {
		is := is.New(t)
		polls := 0
		p, refreshes := newP(func(string, int32) bool { polls++; return polls >= 3 })
		is.NoErr(p.waitForClientPartition(context.Background(), "dst", 5))
		is.Equal(*refreshes, 3) // a refresh is forced on every poll
	})
	t.Run("never learned: coded error at the bound", func(t *testing.T) {
		is := is.New(t)
		p, _ := newP(func(string, int32) bool { return false })
		start := time.Now()
		err := p.waitForClientPartition(context.Background(), "dst", 5)
		is.True(errors.Is(err, ErrCodePartitionOutOfRange))
		is.True(time.Since(start) < 2*time.Second)
		is.True(strings.Contains(err.Error(), "not lost"))
	})
	t.Run("context ends the wait", func(t *testing.T) {
		is := is.New(t)
		p, _ := newP(func(string, int32) bool { return false })
		p.partitionWait = time.Minute
		ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
		defer cancel()
		start := time.Now()
		err := p.waitForClientPartition(ctx, "dst", 5)
		is.True(errors.Is(err, context.DeadlineExceeded))
		is.True(time.Since(start) < 2*time.Second)
	})
}

// A destination topic dropped and created again while the pipeline runs is
// empty, but the mirror continues from the source's committed offset. The topic
// ID tells the two apart: the next count read fails closed with
// KAFKA_DESTINATION_TOPIC_RECREATED, and keeps failing (the new ID is never
// adopted) until the pipeline is restarted. The metadata read is faked because
// kfake derives a topic's ID from its name; the real-broker case is in
// mirror_external_state_integration_test.go.
func TestMirror_DestinationTopicRecreatedIsRefused(t *testing.T) {
	is := is.New(t)
	ctx := context.Background()
	id := kadm.TopicID{1}
	meta := func(_ context.Context, topic string) (kadm.Metadata, error) {
		return kadm.Metadata{Topics: kadm.TopicDetails{topic: {
			Topic: topic, ID: id, Partitions: kadm.PartitionDetails{0: {}, 1: {}, 2: {}},
		}}}, nil
	}
	now := time.Now()
	p := &FranzProducer{now: func() time.Time { return now }, refreshInterval: time.Minute,
		partitions: map[string]int32{}, readMetadata: meta}

	got, err := p.destinationPartitionCount(ctx, "dst")
	is.NoErr(err)
	is.Equal(got, int32(3))

	// Dropped and created again: a new ID. Inside the interval the cached count
	// is still used; after it the change is noticed.
	id = kadm.TopicID{2}
	got, err = p.destinationPartitionCount(ctx, "dst")
	is.NoErr(err)
	is.Equal(got, int32(3))

	now = now.Add(2 * time.Minute)
	for i := 0; i < 3; i++ { // and it keeps failing: the new ID is not adopted
		_, err = p.destinationPartitionCount(ctx, "dst")
		is.True(errors.Is(err, ErrCodeDestinationTopicRecreated))
	}

	// A broker that reports no topic IDs (all zeros) is not covered, and does not fail.
	id = kadm.TopicID{}
	p2 := &FranzProducer{now: time.Now, refreshInterval: time.Minute, partitions: map[string]int32{}, readMetadata: meta,
		allowUnverifiableRecreation: true}
	_, err = p2.destinationPartitionCount(ctx, "dst")
	is.NoErr(err)
	id = kadm.TopicID{9}
	p2.partitionsMu.Lock()
	delete(p2.partitions, "dst")
	p2.partitionsMu.Unlock()
	_, err = p2.destinationPartitionCount(ctx, "dst")
	is.NoErr(err) // zero first ID: nothing to compare with
}

// The cached destination partition count expires after one refresh interval, so
// a topic shrunk by being recreated (or grown) is seen without a restart.
func TestMirror_PartitionCountCacheExpires(t *testing.T) {
	is := is.New(t)
	ctx := context.Background()
	c, err := kfake.NewCluster(kfake.NumBrokers(1), kfake.SeedTopics(4, lingerTestTopic))
	is.NoErr(err)
	t.Cleanup(c.Close)
	cl, err := kgo.NewClient(kgo.SeedBrokers(c.ListenAddrs()...))
	is.NoErr(err)
	t.Cleanup(cl.Close)
	now := time.Now()
	p := &FranzProducer{client: cl, now: func() time.Time { return now }, refreshInterval: time.Minute,
		partitions: map[string]int32{}}

	got, err := p.destinationPartitionCount(ctx, lingerTestTopic)
	is.NoErr(err)
	is.Equal(got, int32(4))

	_, err = kadm.NewClient(cl).UpdatePartitions(ctx, 6, lingerTestTopic)
	is.NoErr(err)

	now = now.Add(30 * time.Second)
	got, _ = p.destinationPartitionCount(ctx, lingerTestTopic)
	is.Equal(got, int32(4)) // still the cached count inside the interval

	now = now.Add(31 * time.Second)
	got, err = p.destinationPartitionCount(ctx, lingerTestTopic)
	is.NoErr(err)
	is.Equal(got, int32(6)) // expired, read again

	// A post-enqueue UnknownTopicOrPartition drops the cached count at once.
	p.recordPostEnqueueError(ctx, &kgo.Record{Topic: lingerTestTopic}, kerr.UnknownTopicOrPartition)
	p.partitionsMu.Lock()
	_, cached := p.partitions[lingerTestTopic]
	p.partitionsMu.Unlock()
	is.True(!cached)
}

// On a broker that reports no topic IDs (Redpanda v25.1.5) a recreated topic is
// noticed by its end offsets: it ends below what this producer already wrote,
// which an append-only topic cannot. Fails closed and keeps failing.
func TestMirror_DestinationTopicResetIsRefusedWithoutTopicIDs(t *testing.T) {
	is := is.New(t)
	ctx := context.Background()
	meta := func(_ context.Context, topic string) (kadm.Metadata, error) {
		return kadm.Metadata{Topics: kadm.TopicDetails{topic: { // no ID: all zeros
			Topic: topic, Partitions: kadm.PartitionDetails{0: {}, 1: {}},
		}}}, nil
	}
	ends := map[int32]int64{0: 10, 1: 4}
	listEnds := func(_ context.Context, topic string) (kadm.ListedOffsets, error) {
		lo := kadm.ListedOffsets{topic: map[int32]kadm.ListedOffset{}}
		for part, off := range ends {
			lo[topic][part] = kadm.ListedOffset{Topic: topic, Partition: part, Offset: off}
		}
		return lo, nil
	}
	now := time.Now()
	p := &FranzProducer{now: func() time.Time { return now }, refreshInterval: time.Minute,
		partitions: map[string]int32{}, readMetadata: meta, listEndOffsets: listEnds,
		allowUnverifiableRecreation: true} // no topic ID: only the opt-in lets it run

	// Nothing written yet: nothing to compare.
	_, err := p.destinationPartitionCount(ctx, "dst")
	is.NoErr(err)

	// Confirmed writes: partition 0 up to offset 9, partition 1 up to offset 3.
	p.noteWritten(&kgo.Record{Topic: "dst", Partition: 0, Offset: 9})
	p.noteWritten(&kgo.Record{Topic: "dst", Partition: 1, Offset: 3})
	p.noteWritten(&kgo.Record{Topic: "dst", Partition: 1, Offset: -1}) // an unset offset is ignored

	// Appended to normally: the ends moved up. No error.
	ends = map[int32]int64{0: 12, 1: 7}
	now = now.Add(2 * time.Minute)
	_, err = p.destinationPartitionCount(ctx, "dst")
	is.NoErr(err)

	// The topic was dropped and created again and has two records on partition 0.
	ends = map[int32]int64{0: 2, 1: 0}
	now = now.Add(2 * time.Minute)
	for i := 0; i < 3; i++ {
		_, err = p.destinationPartitionCount(ctx, "dst")
		is.True(errors.Is(err, ErrCodeDestinationTopicRecreated))
		is.True(strings.Contains(err.Error(), "partition 0"))
	}

	// An unreadable end offset also fails closed.
	listEnds = func(context.Context, string) (kadm.ListedOffsets, error) { return nil, errors.New("down") }
	p.listEndOffsets = listEnds
	_, err = p.destinationPartitionCount(ctx, "dst")
	is.True(err != nil)
}

// Invariant 3: a confirmed offset at or below one this producer already saw
// confirmed on the same partition cannot happen in an append-only log. It means
// the topic was dropped and created again (and refilled, possibly by this very
// pipeline, so the end offsets look fine). The record that showed it is durable
// and stays acked; every write after it is refused, on every broker.
func TestMirror_ConfirmedOffsetRegressionIsRefused(t *testing.T) {
	is := is.New(t)
	p := &FranzProducer{mirror: true}

	// Monotonic offsets, per partition, are normal; partitions are independent.
	for _, r := range []*kgo.Record{
		{Topic: "dst", Partition: 0, Offset: 0},
		{Topic: "dst", Partition: 0, Offset: 1},
		{Topic: "dst", Partition: 0, Offset: 2},
		{Topic: "dst", Partition: 1, Offset: 0},
		{Topic: "other", Partition: 0, Offset: 0},
		{Topic: "dst", Partition: 1, Offset: -1}, // unset: ignored
	} {
		p.noteWritten(r)
	}
	is.NoErr(p.regressedError())

	// The topic restarted at offset 0 on partition 0.
	p.noteWritten(&kgo.Record{Topic: "dst", Partition: 0, Offset: 0})
	err := p.regressedError()
	is.True(errors.Is(err, ErrCodeDestinationTopicRecreated))
	is.True(strings.Contains(err.Error(), "partition 0"))

	// Sticky, and the first report is kept.
	p.noteWritten(&kgo.Record{Topic: "dst", Partition: 0, Offset: 3})
	is.Equal(p.regressedError(), err)

	// The next write is refused before anything is prepared or produced: no
	// client is needed, and nothing is acked.
	n, werr := p.Produce(context.Background(), []opencdc.Record{{}})
	is.True(errors.Is(werr, ErrCodeDestinationTopicRecreated))
	is.Equal(n, 0)
}

// Invariant 3, decided on capability and never on broker identity: a broker
// that reports no topic ID for the destination topic cannot show that the topic
// is the one the pipeline started on, so mirror mode refuses at Open with
// KAFKA_MIRROR_RECREATION_UNVERIFIABLE unless allowUnverifiableRecreation names
// the accepted limit. A broker that reports an ID is unaffected by the option.
func TestMirror_NoTopicIDRefusedUnlessAccepted(t *testing.T) {
	ctx := context.Background()
	noID, withID := topicMetadata(kadm.TopicID{}), topicMetadata(kadm.TopicID{7})

	t.Run("no topic ID, no opt-in: refused at Open", func(t *testing.T) {
		is := is.New(t)
		p := topicConfigProducer(described(nil))
		p.readMetadata = noID
		err := p.openMirrorChecks(ctx)
		is.True(errors.Is(err, ErrCodeMirrorRecreationUnverifiable))
		is.True(strings.Contains(err.Error(), `"dst"`))                       // names the topic
		is.True(strings.Contains(err.Error(), "allowUnverifiableRecreation")) // names the way out
		is.True(strings.Contains(err.Error(), "refilled"))                    // and the reason
	})
	t.Run("no topic ID, no opt-in: refused for a templated topic at its first read", func(t *testing.T) {
		is := is.New(t)
		p := topicConfigProducer(described(nil))
		p.getTopic = func(opencdc.Record) (string, error) { return "x", nil }
		p.readMetadata = noID
		p.partitions = map[string]int32{}
		is.NoErr(p.openMirrorChecks(ctx)) // nothing to read yet
		_, err := p.destinationPartitionCount(ctx, "x")
		is.True(errors.Is(err, ErrCodeMirrorRecreationUnverifiable))
	})
	t.Run("no topic ID, opt-in: runs", func(t *testing.T) {
		is := is.New(t)
		p := topicConfigProducer(described(nil))
		p.readMetadata = noID
		p.allowUnverifiableRecreation = true
		p.partitions = map[string]int32{}
		is.NoErr(p.openMirrorChecks(ctx))
		n, err := p.destinationPartitionCount(ctx, "dst")
		is.NoErr(err)
		is.Equal(n, int32(1))
	})
	t.Run("topic ID: unaffected, with or without the opt-in", func(t *testing.T) {
		is := is.New(t)
		for _, optIn := range []bool{false, true} {
			p := topicConfigProducer(described(nil))
			p.readMetadata = withID
			p.allowUnverifiableRecreation = optIn
			p.partitions = map[string]int32{}
			is.NoErr(p.openMirrorChecks(ctx))
			_, err := p.destinationPartitionCount(ctx, "dst")
			is.NoErr(err)
		}
	})
	t.Run("the option needs mirror", func(t *testing.T) {
		is := is.New(t)
		cfg := Config{AllowUnverifiableRecreation: true}
		is.True(errors.Is(errors.Join(cfg.validateMirror()...), ErrCodeAllowUnverifiableNeedsMirror))
	})
}
