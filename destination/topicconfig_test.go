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
	"github.com/conduitio/conduit-connector-kafka/mirror"
	"github.com/matryer/is"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
)

// fixedNow is the clock of the topic configuration tests.
var fixedNow = time.UnixMilli(1_760_000_000_000)

// fakeReader is a topicConfigReader whose answer the test sets.
type fakeReader struct {
	calls int
	reply func(topics []string) (kadm.ResourceConfigs, error)
}

func (f *fakeReader) DescribeTopicConfigs(_ context.Context, topics ...string) (kadm.ResourceConfigs, error) {
	f.calls++
	return f.reply(topics)
}

// described returns a reader that describes every topic with the given
// settings, on top of a permissive baseline (CreateTime, delete, infinite
// retention).
func described(overrides map[string]string) *fakeReader {
	return &fakeReader{reply: func(topics []string) (kadm.ResourceConfigs, error) {
		return kadm.ResourceConfigs{resourceConfig(topics[0], overrides)}, nil
	}}
}

func resourceConfig(topic string, overrides map[string]string) kadm.ResourceConfig {
	kv := map[string]string{
		cfgCleanupPolicy:   "delete",
		cfgTimestampType:   "CreateTime",
		cfgRetentionMs:     "-1",
		cfgMaxMessageBytes: "1048588",
	}
	for k, v := range overrides {
		kv[k] = v
	}
	rc := kadm.ResourceConfig{Name: topic}
	for k, v := range kv {
		rc.Configs = append(rc.Configs, kadm.Config{Key: k, Value: &v})
	}
	return rc
}

// topicConfigProducer builds a mirror FranzProducer that reads topic
// configuration through r, with a fixed clock.
func topicConfigProducer(r topicConfigReader) *FranzProducer {
	return &FranzProducer{
		mirror:          true,
		defaultTopic:    "dst",
		describer:       r,
		now:             func() time.Time { return fixedNow },
		refreshInterval: 5 * time.Minute,
		batchBytes:      1000012,
		topicCfgs:       map[string]cachedTopicConfig{},
		uncheckedWarned: map[string]time.Time{},
		// A broker that reports a topic ID, so the recreation check passes.
		readMetadata: topicMetadata(kadm.TopicID{1}),
	}
}

// topicMetadata answers a metadata read with one partition and the given ID.
func topicMetadata(id kadm.TopicID) func(context.Context, string) (kadm.Metadata, error) {
	return func(_ context.Context, topic string) (kadm.Metadata, error) {
		return kadm.Metadata{Topics: kadm.TopicDetails{topic: {
			Topic: topic, ID: id, Partitions: kadm.PartitionDetails{0: {}},
		}}}, nil
	}
}

// tsRec is a minimal record with the given timestamp.
func tsRec(ts time.Time) *kgo.Record {
	return &kgo.Record{Timestamp: ts, Key: []byte("k"), Value: []byte("v")}
}

func TestMirrorOpenRefusesWithoutTopicConfig(t *testing.T) {
	cases := []struct {
		name  string
		reply func([]string) (kadm.ResourceConfigs, error)
	}{
		{"no resource returned", func([]string) (kadm.ResourceConfigs, error) { return nil, nil }},
		{"empty configuration", func(topics []string) (kadm.ResourceConfigs, error) {
			return kadm.ResourceConfigs{{Name: topics[0]}}, nil
		}},
		{"unclassified error", func([]string) (kadm.ResourceConfigs, error) {
			return nil, errors.New("boom")
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			is := is.New(t)
			p := topicConfigProducer(&fakeReader{reply: tc.reply})

			err := p.openMirrorChecks(context.Background())
			is.True(errors.Is(err, ErrCodeTopicConfigUnreadable)) // refused at Open, before any record
			if tc.name != "unclassified error" {
				is.True(strings.Contains(err.Error(), "allowUncheckedTopicConfig")) // the way out is named
			}
		})
	}

	t.Run("allowUncheckedTopicConfig opens without reading", func(t *testing.T) {
		is := is.New(t)
		r := &fakeReader{reply: func([]string) (kadm.ResourceConfigs, error) { return nil, errors.New("must not be called") }}
		p := topicConfigProducer(r)
		p.allowUncheckedTopicConfig = true

		is.NoErr(p.openMirrorChecks(context.Background()))
		is.Equal(r.calls, 0)
	})

	t.Run("templated topic is read on the first record, not at Open", func(t *testing.T) {
		is := is.New(t)
		r := described(nil)
		p := topicConfigProducer(r)
		p.getTopic = func(opencdc.Record) (string, error) { return "x", nil }

		is.NoErr(p.openMirrorChecks(context.Background()))
		is.Equal(r.calls, 0)
	})

	t.Run("readable topic opens and is cached", func(t *testing.T) {
		is := is.New(t)
		r := described(nil)
		p := topicConfigProducer(r)

		is.NoErr(p.openMirrorChecks(context.Background()))
		is.NoErr(p.checkMirrorTopicConfig(context.Background(), "dst", tsRec(fixedNow)))
		is.Equal(r.calls, 1) // Open read it, the first record used the cache
	})
}

func TestMirrorRefusesWhenDescribeConfigsDenied(t *testing.T) {
	denied := &kadm.AuthError{Err: kerr.TopicAuthorizationFailed}
	cases := map[string]error{
		"top-level":     denied,
		"in shard errs": &kadm.ShardErrors{Name: "DescribeConfigs", Errs: []kadm.ShardError{{Err: denied}}},
	}
	for name, readErr := range cases {
		t.Run(name, func(t *testing.T) {
			is := is.New(t)
			p := topicConfigProducer(&fakeReader{reply: func([]string) (kadm.ResourceConfigs, error) {
				return nil, readErr
			}})

			err := p.checkMirrorTopicConfig(context.Background(), "dst", tsRec(fixedNow))
			is.True(errors.Is(err, ErrCodeTopicConfigUnreadable))
			// The fix names the missing ACL, not a generic read failure.
			is.True(strings.Contains(err.Error(), "DESCRIBE_CONFIGS"))
			is.True(strings.Contains(err.Error(), `"dst"`))
		})
	}

	t.Run("allowUncheckedTopicConfig lets the record through", func(t *testing.T) {
		is := is.New(t)
		p := topicConfigProducer(&fakeReader{reply: func([]string) (kadm.ResourceConfigs, error) {
			return nil, denied
		}})
		p.allowUncheckedTopicConfig = true
		is.NoErr(p.checkMirrorTopicConfig(context.Background(), "dst", tsRec(fixedNow.Add(-1000*24*time.Hour))))
	})
}

func TestMirrorRefusesLogAppendTimeTopic(t *testing.T) {
	is := is.New(t)
	// Everything else is permissive, so only the timestamp type can refuse.
	p := topicConfigProducer(described(map[string]string{cfgTimestampType: "LogAppendTime"}))

	err := p.checkMirrorTopicConfig(context.Background(), "dst", tsRec(fixedNow))
	is.True(errors.Is(err, ErrCodeTimestampTypeLogAppend))
	is.True(strings.Contains(err.Error(), `"dst"`))
	is.True(strings.Contains(err.Error(), cfgTimestampType))

	// CreateTime passes.
	p = topicConfigProducer(described(nil))
	is.NoErr(p.checkMirrorTopicConfig(context.Background(), "dst", tsRec(fixedNow)))
}

func TestMirrorRefusesRetentionShorterThanRecordAge(t *testing.T) {
	const tenDays = 10 * 24 * time.Hour
	oldTS := fixedNow.Add(-tenDays)

	t.Run("delete with short retention refuses", func(t *testing.T) {
		is := is.New(t)
		p := topicConfigProducer(described(map[string]string{cfgRetentionMs: "90000"}))

		err := p.checkMirrorTopicConfig(context.Background(), "dst", tsRec(oldTS))
		is.True(errors.Is(err, ErrCodeTimestampOlderThanRetention))
		// Topic, key, the value and the fix are named.
		for _, want := range []string{`"dst"`, cfgRetentionMs, "90000", "raise retention.ms"} {
			is.True(strings.Contains(err.Error(), want)) // %q in the error
		}
	})

	t.Run("a record younger than the retention passes", func(t *testing.T) {
		is := is.New(t)
		p := topicConfigProducer(described(map[string]string{cfgRetentionMs: "90000"}))
		is.NoErr(p.checkMirrorTopicConfig(context.Background(), "dst", tsRec(fixedNow.Add(-time.Minute))))
	})

	t.Run("delete,compact applies the retention rule", func(t *testing.T) {
		is := is.New(t)
		p := topicConfigProducer(described(map[string]string{cfgCleanupPolicy: "delete,compact", cfgRetentionMs: "90000"}))
		is.True(errors.Is(p.checkMirrorTopicConfig(context.Background(), "dst", tsRec(oldTS)), ErrCodeTimestampOlderThanRetention))
	})

	t.Run("compact only skips it", func(t *testing.T) {
		is := is.New(t)
		// retention.ms is not even required for a compacted topic.
		rc := resourceConfig("dst", map[string]string{cfgCleanupPolicy: "compact"})
		var kept []kadm.Config
		for _, c := range rc.Configs {
			if c.Key != cfgRetentionMs {
				kept = append(kept, c)
			}
		}
		rc.Configs = kept
		p := topicConfigProducer(&fakeReader{reply: func([]string) (kadm.ResourceConfigs, error) {
			return kadm.ResourceConfigs{rc}, nil
		}})
		is.NoErr(p.checkMirrorTopicConfig(context.Background(), "dst", tsRec(oldTS)))
	})

	t.Run("infinite retention passes", func(t *testing.T) {
		is := is.New(t)
		p := topicConfigProducer(described(map[string]string{cfgRetentionMs: "-1"}))
		is.NoErr(p.checkMirrorTopicConfig(context.Background(), "dst", tsRec(oldTS)))
	})

	t.Run("a delete topic without retention.ms is unreadable", func(t *testing.T) {
		is := is.New(t)
		rc := resourceConfig("dst", nil)
		var kept []kadm.Config
		for _, c := range rc.Configs {
			if c.Key != cfgRetentionMs {
				kept = append(kept, c)
			}
		}
		rc.Configs = kept
		p := topicConfigProducer(&fakeReader{reply: func([]string) (kadm.ResourceConfigs, error) {
			return kadm.ResourceConfigs{rc}, nil
		}})
		is.True(errors.Is(p.checkMirrorTopicConfig(context.Background(), "dst", tsRec(oldTS)), ErrCodeTopicConfigUnreadable))
	})
}

func TestMirrorRefusesTimestampOutsideTopicBounds(t *testing.T) {
	cases := []struct {
		name string
		cfg  map[string]string
		ts   time.Time
		want bool
	}{
		{"older than before.max.ms", map[string]string{cfgBeforeMaxMs: "1000"}, fixedNow.Add(-2 * time.Second), true},
		{"within before.max.ms", map[string]string{cfgBeforeMaxMs: "1000"}, fixedNow.Add(-500 * time.Millisecond), false},
		{"ahead of after.max.ms", map[string]string{cfgAfterMaxMs: "1000"}, fixedNow.Add(2 * time.Second), true},
		{"within after.max.ms", map[string]string{cfgAfterMaxMs: "1000"}, fixedNow.Add(500 * time.Millisecond), false},
		{"past difference.max.ms", map[string]string{cfgDifferenceMaxMs: "1000"}, fixedNow.Add(-2 * time.Second), true},
		{"future past difference.max.ms", map[string]string{cfgDifferenceMaxMs: "1000"}, fixedNow.Add(2 * time.Second), true},
		{"unlimited before.max.ms (Long.MAX)", map[string]string{cfgBeforeMaxMs: strconv.FormatInt(1<<63-1, 10)}, fixedNow.Add(-1000 * 24 * time.Hour), false},
		{"unlimited difference.max.ms (Long.MAX)", map[string]string{cfgDifferenceMaxMs: strconv.FormatInt(1<<63-1, 10)}, fixedNow.Add(-1000 * 24 * time.Hour), false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			is := is.New(t)
			p := topicConfigProducer(described(tc.cfg))
			err := p.checkMirrorTopicConfig(context.Background(), "dst", tsRec(tc.ts))
			if !tc.want {
				is.NoErr(err)
				return
			}
			is.True(errors.Is(err, ErrCodeTimestampOutOfRange))
			is.True(strings.Contains(err.Error(), `"dst"`))
		})
	}
}

// TestReadTopicConfig_Classification covers every DescribeConfigs outcome:
// which code it maps to and whether waiting could help.
func TestReadTopicConfig_Classification(t *testing.T) {
	deniedAuth := &kadm.AuthError{Err: kerr.ClusterAuthorizationFailed}
	shard := func(errs ...error) error {
		se := &kadm.ShardErrors{Name: "DescribeConfigs"}
		for _, e := range errs {
			se.Errs = append(se.Errs, kadm.ShardError{Err: e})
		}
		return se
	}
	withErr := func(e error) func([]string) (kadm.ResourceConfigs, error) {
		return func(topics []string) (kadm.ResourceConfigs, error) {
			return kadm.ResourceConfigs{{Name: topics[0], Err: e}}, nil
		}
	}
	top := func(e error) func([]string) (kadm.ResourceConfigs, error) {
		return func([]string) (kadm.ResourceConfigs, error) { return nil, e }
	}

	cases := []struct {
		name          string
		reply         func([]string) (kadm.ResourceConfigs, error)
		wantCode      error
		wantTransient bool
	}{
		{"auth error", top(deniedAuth), ErrCodeTopicConfigUnreadable, false},
		{"shard errors, transport", top(shard(errors.New("connection reset"))), ErrCodeTopicConfigUnreadable, true},
		{"shard errors, sasl failure", top(shard(kerr.SaslAuthenticationFailed)), ErrCodeTopicConfigUnreadable, false},
		{"shard errors, unsupported mechanism", top(shard(kerr.UnsupportedSaslMechanism)), ErrCodeTopicConfigUnreadable, false},
		{"shard errors, client closed", top(shard(kgo.ErrClientClosed)), ErrCodeTopicConfigUnreadable, false},
		{"shard errors wrapping auth", top(shard(errors.New("x"), deniedAuth)), ErrCodeTopicConfigUnreadable, false},
		{"other error type", top(errors.New("boom")), ErrCodeTopicConfigUnreadable, false},
		{"unknown topic is a missing topic even though kerr says retriable", withErr(kerr.UnknownTopicOrPartition), ErrCodeDestinationTopicMissing, false},
		{"retriable code", withErr(kerr.LeaderNotAvailable), ErrCodeTopicConfigUnreadable, true},
		{"non-retriable code", withErr(kerr.InvalidRequest), ErrCodeTopicConfigUnreadable, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			is := is.New(t)
			_, err := readTopicConfig(context.Background(), &fakeReader{reply: tc.reply}, "dst")
			is.True(err != nil)
			is.True(errors.Is(err, tc.wantCode))

			var re *readError
			is.True(errors.As(err, &re))
			is.Equal(re.transient, tc.wantTransient)
		})
	}

	t.Run("shutdown is not a failed read", func(t *testing.T) {
		is := is.New(t)
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		_, err := readTopicConfig(ctx, &fakeReader{reply: top(context.Canceled)}, "dst")
		is.True(errors.Is(err, context.Canceled))
		is.True(!errors.Is(err, ErrCodeTopicConfigUnreadable))
	})
}

func TestTopicConfig_RefreshAndInvalidate(t *testing.T) {
	is := is.New(t)
	ctx := context.Background()
	now := fixedNow
	r := described(map[string]string{cfgRetentionMs: "-1"})
	p := topicConfigProducer(r)
	p.now = func() time.Time { return now }
	oldTS := fixedNow.Add(-10 * 24 * time.Hour)

	is.NoErr(p.checkMirrorTopicConfig(ctx, "dst", tsRec(oldTS)))
	is.Equal(r.calls, 1)

	// The operator lowers retention.ms. Within the interval the change is not
	// seen (the exposure window the design states).
	r.reply = described(map[string]string{cfgRetentionMs: "90000"}).reply
	now = now.Add(4 * time.Minute)
	is.NoErr(p.checkMirrorTopicConfig(ctx, "dst", tsRec(oldTS)))
	is.Equal(r.calls, 1)

	// After the interval it is re-read and the record is refused.
	now = now.Add(2 * time.Minute)
	is.True(errors.Is(p.checkMirrorTopicConfig(ctx, "dst", tsRec(oldTS)), ErrCodeTimestampOlderThanRetention))
	is.Equal(r.calls, 2)

	// A broker INVALID_TIMESTAMP marks the cache stale, so the next record
	// re-reads before the interval is up.
	r.reply = described(map[string]string{cfgRetentionMs: "-1"}).reply
	p.invalidateTopicConfig("dst")
	is.NoErr(p.checkMirrorTopicConfig(ctx, "dst", tsRec(oldTS)))
	is.Equal(r.calls, 3)
}

func TestMirrorRecordPostEnqueueInvalidTimestampInvalidates(t *testing.T) {
	is := is.New(t)
	r := described(nil)
	p := topicConfigProducer(r)
	is.NoErr(p.checkMirrorTopicConfig(context.Background(), "dst", tsRec(fixedNow)))
	is.Equal(r.calls, 1)

	p.recordPostEnqueueError(context.Background(), &kgo.Record{Topic: "dst"}, kerr.InvalidTimestamp)
	is.NoErr(p.checkMirrorTopicConfig(context.Background(), "dst", tsRec(fixedNow)))
	is.Equal(r.calls, 2)
}

// TestPrepareMirrorRecord_ChecksTopicConfig drives the check through
// prepareMirrorRecord, the place every record passes.
func TestPrepareMirrorRecord_ChecksTopicConfig(t *testing.T) {
	is := is.New(t)
	p := topicConfigProducer(described(map[string]string{cfgRetentionMs: "90000"}))
	// Skip the partition count check, which needs a broker.
	p.partitions = map[string]int32{"dst": 8}

	md := validMirrorMetadata()
	md[mirror.Timestamp] = strconv.FormatInt(fixedNow.Add(-10*24*time.Hour).UnixMilli(), 10)
	rec := opencdc.Record{
		Key:      opencdc.RawData("k"),
		Payload:  opencdc.Change{After: opencdc.RawData("v")},
		Metadata: md,
	}
	_, err := p.prepareMirrorRecord(context.Background(), rec)
	is.True(errors.Is(err, ErrCodeTimestampOlderThanRetention))
}

// TestParseTopicConfig_MissingOrBadKeysAreUnreadable: a broker that answers
// successfully but without a setting the checks need, or with one that is not a
// number, is never read as "no constraint". Each is KAFKA_TOPIC_CONFIG_UNREADABLE
// and names allowUncheckedTopicConfig as the way out.
func TestParseTopicConfig_MissingOrBadKeysAreUnreadable(t *testing.T) {
	base := func() map[string]string {
		return map[string]string{
			cfgCleanupPolicy:   "delete",
			cfgTimestampType:   "CreateTime",
			cfgRetentionMs:     "-1",
			cfgMaxMessageBytes: "1048588",
		}
	}
	toConfigs := func(kv map[string]string) []kadm.Config {
		var out []kadm.Config
		for k, v := range kv {
			out = append(out, kadm.Config{Key: k, Value: &v})
		}
		return out
	}
	cases := []struct {
		name   string
		mutate func(map[string]string)
	}{
		{"missing cleanup.policy", func(m map[string]string) { delete(m, cfgCleanupPolicy) }},
		{"missing message.timestamp.type", func(m map[string]string) { delete(m, cfgTimestampType) }},
		{"missing retention.ms on a delete topic", func(m map[string]string) { delete(m, cfgRetentionMs) }},
		{"missing retention.ms on delete,compact", func(m map[string]string) {
			m[cfgCleanupPolicy] = "delete,compact"
			delete(m, cfgRetentionMs)
		}},
		{"non-numeric retention.ms", func(m map[string]string) { m[cfgRetentionMs] = "a week" }},
		{"non-numeric before.max.ms", func(m map[string]string) { m[cfgBeforeMaxMs] = "soon" }},
		{"non-numeric after.max.ms", func(m map[string]string) { m[cfgAfterMaxMs] = "soon" }},
		{"non-numeric difference.max.ms", func(m map[string]string) { m[cfgDifferenceMaxMs] = "soon" }},
		{"non-numeric max.message.bytes", func(m map[string]string) { m[cfgMaxMessageBytes] = "big" }},
		{"zero max.message.bytes", func(m map[string]string) { m[cfgMaxMessageBytes] = "0" }},
		{"a key present with a nil value", func(m map[string]string) { delete(m, cfgTimestampType) }},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			is := is.New(t)
			kv := base()
			tc.mutate(kv)
			cfgs := toConfigs(kv)
			if tc.name == "a key present with a nil value" {
				cfgs = append(cfgs, kadm.Config{Key: cfgTimestampType, Value: nil})
			}
			_, err := parseTopicConfig("dst", cfgs)
			is.True(errors.Is(err, ErrCodeTopicConfigUnreadable))
			is.True(strings.Contains(err.Error(), "allowUncheckedTopicConfig"))
			is.True(strings.Contains(err.Error(), `"dst"`))
		})
	}

	t.Run("a compact-only topic needs no retention.ms", func(t *testing.T) {
		is := is.New(t)
		kv := base()
		kv[cfgCleanupPolicy] = "compact"
		delete(kv, cfgRetentionMs)
		_, err := parseTopicConfig("dst", toConfigs(kv))
		is.NoErr(err)
	})
	t.Run("absent timestamp bounds are not an error (Redpanda omits them)", func(t *testing.T) {
		is := is.New(t)
		_, err := parseTopicConfig("dst", toConfigs(base()))
		is.NoErr(err)
	})
}
