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
	"testing"
	"time"

	"github.com/conduitio/conduit-commons/opencdc"
	"github.com/conduitio/conduit-connector-kafka/common"
	"github.com/matryer/is"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kfake"
	"github.com/twmb/franz-go/pkg/kgo"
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

func TestTopicConfig_RefreshFailureBudget(t *testing.T) {
	is := is.New(t)
	ctx := context.Background()
	now := fixedNow
	r := described(nil)
	p := topicConfigProducer(r)
	p.now = func() time.Time { return now }
	rec := tsRec(fixedNow)

	// First read fails: no earlier configuration, so the record fails at once.
	good := r.reply
	r.reply = func([]string) (kadm.ResourceConfigs, error) {
		return nil, &kadm.ShardErrors{Name: "DescribeConfigs", Errs: []kadm.ShardError{{Err: errors.New("reset")}}}
	}
	is.True(errors.Is(p.checkMirrorTopicConfig(ctx, "dst", rec), ErrCodeTopicConfigUnreadable))
	delete(p.topicCfgs, "dst")

	// A good read, then the broker goes away at the refresh.
	r.reply = good
	is.NoErr(p.checkMirrorTopicConfig(ctx, "dst", rec))
	r.reply = func([]string) (kadm.ResourceConfigs, error) {
		return nil, &kadm.ShardErrors{Name: "DescribeConfigs", Errs: []kadm.ShardError{{Err: errors.New("reset")}}}
	}
	now = now.Add(6 * time.Minute)
	is.NoErr(p.checkMirrorTopicConfig(ctx, "dst", rec)) // failure 1: last good kept
	callsAfter1 := r.calls
	is.NoErr(p.checkMirrorTopicConfig(ctx, "dst", rec)) // within 10s: not read again
	is.Equal(r.calls, callsAfter1)

	now = now.Add(11 * time.Second)
	is.NoErr(p.checkMirrorTopicConfig(ctx, "dst", rec)) // failure 2: still tolerated
	now = now.Add(11 * time.Second)
	err := p.checkMirrorTopicConfig(ctx, "dst", rec) // failure 3: the budget is spent
	is.True(errors.Is(err, ErrCodeTopicConfigUnreadable))
	is.True(strings.Contains(err.Error(), "3 consecutive"))

	// A good read resets the count.
	r.reply = good
	now = now.Add(11 * time.Second)
	is.NoErr(p.checkMirrorTopicConfig(ctx, "dst", rec))
	is.Equal(p.topicCfgs["dst"].failures, 0)

	// Not transient: fails at once at a refresh, with the last good config kept out of it.
	r.reply = func([]string) (kadm.ResourceConfigs, error) {
		return nil, &kadm.AuthError{Err: kerr.TopicAuthorizationFailed}
	}
	now = now.Add(6 * time.Minute)
	is.True(errors.Is(p.checkMirrorTopicConfig(ctx, "dst", rec), ErrCodeTopicConfigUnreadable))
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

	start := time.Now()
	n, err := p.Produce(context.Background(), lingerRecords(5, true))
	elapsed := time.Since(start)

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

// TestFranzProducer_Mirror_ExpiredDeadlineIsATimeout: when the deadline has
// passed by the time the enqueue loop ends, every Produce has already resolved
// its record with the context error. The call must still report
// KAFKA_PRODUCE_TIMEOUT and poison the producer, every time, not only when the
// select happens to pick the timer.
func TestFranzProducer_Mirror_ExpiredDeadlineIsATimeout(t *testing.T) {
	for i := 0; i < 20; i++ {
		is := is.New(t)
		p, _ := newLingerProducer(t, true, 1<<20)
		p.produceTimeout = time.Nanosecond

		n, err := p.Produce(context.Background(), lingerRecords(3, true))
		is.True(errors.Is(err, ErrCodeProduceTimeout))
		is.Equal(n, 0)
		is.True(p.poisoned.Load())
	}
}
