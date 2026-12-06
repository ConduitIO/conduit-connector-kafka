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
	"testing"
	"time"

	"github.com/conduitio/conduit-commons/opencdc"
	"github.com/conduitio/conduit-connector-kafka/common"
	"github.com/conduitio/conduit-connector-kafka/mirror"
	"github.com/matryer/is"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kfake"
	"github.com/twmb/franz-go/pkg/kgo"
)

// These tests run the real DescribeConfigs path (kadm, the wire protocol)
// against kfake, an in-process fake broker. kfake is not Apache Kafka and not
// Redpanda: what Kafka and Redpanda return for these settings is covered by
// the integration tests that run against the real brokers in CI.

func kfakeMirrorProducer(t *testing.T, topicCfg map[string]*string, mutate func(*Config)) (*FranzProducer, error) {
	t.Helper()
	is := is.New(t)

	c, err := kfake.NewCluster(kfake.NumBrokers(1))
	is.NoErr(err)
	t.Cleanup(c.Close)

	admin, err := kgo.NewClient(kgo.SeedBrokers(c.ListenAddrs()...))
	is.NoErr(err)
	t.Cleanup(admin.Close)
	resp, err := kadm.NewClient(admin).CreateTopic(context.Background(), 3, 1, topicCfg, "dst")
	is.NoErr(err)
	is.NoErr(resp.Err)

	cfg := Config{
		Config:                     common.Config{Servers: c.ListenAddrs()},
		Topic:                      "dst",
		Acks:                       "all",
		BatchBytes:                 1_000_000,
		Mirror:                     true,
		ProduceTimeout:             time.Minute,
		TopicConfigRefreshInterval: time.Minute,
	}
	if mutate != nil {
		mutate(&cfg)
	}
	p, err := NewFranzProducer(context.Background(), cfg)
	if p != nil {
		t.Cleanup(func() { _ = p.Close(context.Background()) })
	}
	return p, err
}

func mirrorRecordAt(ts time.Time) opencdc.Record {
	md := validMirrorMetadata()
	md[mirror.Timestamp] = strconv.FormatInt(ts.UnixMilli(), 10)
	md[mirror.Partition] = "1"
	return opencdc.Record{
		Key:      opencdc.RawData("k"),
		Payload:  opencdc.Change{After: opencdc.RawData("v")},
		Metadata: md,
	}
}

func strp(s string) *string { return &s }

func TestMirrorTopicConfig_KFake(t *testing.T) {
	ctx := context.Background()
	old := time.Now().Add(-10 * 24 * time.Hour)

	t.Run("short retention refuses an old record and produces nothing", func(t *testing.T) {
		is := is.New(t)
		p, err := kfakeMirrorProducer(t, map[string]*string{"retention.ms": strp("90000")}, nil)
		is.NoErr(err)

		n, err := p.Produce(ctx, []opencdc.Record{mirrorRecordAt(old)})
		is.True(errors.Is(err, ErrCodeTimestampOlderThanRetention))
		is.Equal(n, 0)
	})

	t.Run("a record inside the retention is produced", func(t *testing.T) {
		is := is.New(t)
		p, err := kfakeMirrorProducer(t, map[string]*string{"retention.ms": strp("90000")}, nil)
		is.NoErr(err)

		n, err := p.Produce(ctx, []opencdc.Record{mirrorRecordAt(time.Now().Add(-time.Second))})
		is.NoErr(err)
		is.Equal(n, 1)
	})

	t.Run("LogAppendTime topic refuses", func(t *testing.T) {
		is := is.New(t)
		p, err := kfakeMirrorProducer(t, map[string]*string{
			"message.timestamp.type": strp("LogAppendTime"),
			"retention.ms":           strp("-1"),
		}, nil)
		is.NoErr(err)

		_, err = p.Produce(ctx, []opencdc.Record{mirrorRecordAt(time.Now())})
		is.True(errors.Is(err, ErrCodeTimestampTypeLogAppend))
	})

	t.Run("missing destination topic refuses Open", func(t *testing.T) {
		is := is.New(t)
		_, err := kfakeMirrorProducer(t, nil, func(c *Config) { c.Topic = "no-such-topic" })
		is.True(errors.Is(err, ErrCodeDestinationTopicMissing))
	})

	t.Run("allowUncheckedTopicConfig produces the old record", func(t *testing.T) {
		is := is.New(t)
		p, err := kfakeMirrorProducer(t, map[string]*string{"retention.ms": strp("90000")},
			func(c *Config) { c.AllowUncheckedTopicConfig = true })
		is.NoErr(err)

		n, err := p.Produce(ctx, []opencdc.Record{mirrorRecordAt(old)})
		is.NoErr(err)
		is.Equal(n, 1)
	})
}
