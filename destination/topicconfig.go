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
	"math"
	"strconv"
	"strings"
	"time"

	sdk "github.com/conduitio/conduit-connector-sdk"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
)

// Destination topic configuration checks for mirror mode (see the kafka mirror
// passthrough design in ConduitIO/conduit, "Topic configuration checks" and
// "Timestamp preconditions").
//
// Mirror mode writes the source record's timestamp. Three destination topic
// settings change what the broker does with it, and one of them loses data
// without any error:
//
//   - message.timestamp.type=LogAppendTime: the broker overwrites the
//     timestamp, so preservation cannot be honoured.
//   - message.timestamp.before/after.max.ms (difference.max.ms before Kafka
//     4.0): the broker rejects the whole produce batch when one record is
//     outside the window.
//   - retention.ms with cleanup.policy=delete: the broker acknowledges a
//     record whose timestamp is older than now-retention and then deletes it.
//     Invariant 3 (at-least-once is the floor): this is a silent drop after a
//     successful ack, so the connector refuses such a record before producing
//     it, and refuses to run at all when it cannot read the configuration.

// Topic configuration keys read with DescribeConfigs.
const (
	cfgCleanupPolicy   = "cleanup.policy"
	cfgTimestampType   = "message.timestamp.type"
	cfgRetentionMs     = "retention.ms"
	cfgBeforeMaxMs     = "message.timestamp.before.max.ms"
	cfgAfterMaxMs      = "message.timestamp.after.max.ms"
	cfgDifferenceMaxMs = "message.timestamp.difference.max.ms"
	cfgMaxMessageBytes = "max.message.bytes"

	timestampTypeLogAppend = "LogAppendTime"
)

// topicConfigReader is the part of kadm.Client that reads topic configuration.
type topicConfigReader interface {
	DescribeTopicConfigs(ctx context.Context, topics ...string) (kadm.ResourceConfigs, error)
}

// topicConfig is the subset of a topic's configuration that mirror mode
// checks. A negative duration field means "no limit".
type topicConfig struct {
	cleanupPolicy string
	timestampType string

	retentionMs      int64
	beforeMaxMs      int64
	afterMaxMs       int64
	differenceMaxMs  int64
	hasRetentionRule bool // cleanup.policy contains delete

	maxMessageBytes int64
}

// finite reports whether a Kafka limit is a real bound. Kafka expresses "no
// limit" as -1 (retention.ms) or Long.MAX_VALUE (the timestamp bounds); a
// broker that does not describe a bound leaves it at the zero value, which
// parseTopicConfig replaces with "no limit".
func finite(v int64) bool { return v >= 0 && v < math.MaxInt64 }

// readError is a failed topic configuration read. code is the stable code the
// record fails with; transient says whether waiting could help (it never
// applies to the first read, which has no earlier configuration to fall back
// on).
type readError struct {
	code      error
	transient bool
	cause     error
	msg       string
}

func (e *readError) Error() string {
	if e.cause != nil {
		return fmt.Sprintf("%v: %s: %v", e.code, e.msg, e.cause)
	}
	return fmt.Sprintf("%v: %s", e.code, e.msg)
}
func (e *readError) Unwrap() []error { return []error{e.code, e.cause} }

// readTopicConfig reads and parses the configuration of one topic. Every
// outcome that does not yield a complete configuration is an error: nothing
// here ever returns a configuration it could not verify.
func readTopicConfig(ctx context.Context, r topicConfigReader, topic string) (topicConfig, error) {
	rcs, err := r.DescribeTopicConfigs(ctx, topic)
	if err != nil {
		return topicConfig{}, classifyDescribeError(ctx, topic, err)
	}

	var rc *kadm.ResourceConfig
	for i := range rcs {
		if rcs[i].Name == topic {
			rc = &rcs[i]
			break
		}
	}
	if rc == nil {
		return topicConfig{}, &readError{
			code: ErrCodeTopicConfigUnreadable,
			msg: fmt.Sprintf("the broker returned no configuration for topic %q (config path: mirror); "+
				"if the broker does not support DescribeConfigs, set allowUncheckedTopicConfig and accept that "+
				"retention, timestamp type and timestamp bounds are then not checked", topic),
		}
	}
	if rc.Err != nil {
		// UNKNOWN_TOPIC_OR_PARTITION is checked first: kerr marks it
		// retriable, and retrying a deleted topic would only delay the failure.
		if errors.Is(rc.Err, kerr.UnknownTopicOrPartition) {
			return topicConfig{}, &readError{
				code:  ErrCodeDestinationTopicMissing,
				cause: rc.Err,
				msg: fmt.Sprintf("topic %q does not exist (config path: mirror); mirror mode does not create topics: "+
					"create it with at least as many partitions as the source topic", topic),
			}
		}
		return topicConfig{}, &readError{
			code:      ErrCodeTopicConfigUnreadable,
			transient: kerr.IsRetriable(rc.Err),
			cause:     rc.Err,
			msg:       fmt.Sprintf("reading the configuration of topic %q failed (config path: mirror)", topic),
		}
	}
	return parseTopicConfig(topic, rc.Configs)
}

// classifyDescribeError classifies a top-level DescribeTopicConfigs error. The
// order matters and follows the design: authorization first, then request
// failures that cannot heal by waiting, then everything else fails fast.
func classifyDescribeError(ctx context.Context, topic string, err error) error {
	if ctx.Err() != nil && errors.Is(err, ctx.Err()) {
		// Shutdown, not a broker problem: do not count it as a failed read.
		return err
	}

	var authErr *kadm.AuthError
	// guard: mirror-describeconfigs-denied tests=^TestMirrorRefusesWhenDescribeConfigsDenied$
	if errors.As(err, &authErr) {
		return &readError{
			code:  ErrCodeTopicConfigUnreadable,
			cause: err,
			msg: fmt.Sprintf("not authorized to read the configuration of topic %q (config path: mirror); "+
				"grant the connector's principal DESCRIBE_CONFIGS on the topic, or set allowUncheckedTopicConfig "+
				"to accept that retention, timestamp type and timestamp bounds are then not checked", topic),
		}
	}

	var shardErrs *kadm.ShardErrors
	if errors.As(err, &shardErrs) {
		if fatalShardErrors(shardErrs) {
			return &readError{
				code:  ErrCodeTopicConfigUnreadable,
				cause: err,
				msg: fmt.Sprintf("reading the configuration of topic %q failed with an error that waiting "+
					"will not fix (config path: mirror)", topic),
			}
		}
		return &readError{
			code:      ErrCodeTopicConfigUnreadable,
			transient: true,
			cause:     err,
			msg:       fmt.Sprintf("reading the configuration of topic %q failed (config path: mirror)", topic),
		}
	}

	// Not classified, so not assumed transient.
	return &readError{
		code:  ErrCodeTopicConfigUnreadable,
		cause: err,
		msg:   fmt.Sprintf("reading the configuration of topic %q failed (config path: mirror)", topic),
	}
}

// fatalShardErrors reports whether any shard error is one that retrying does
// not fix: bad credentials, an unsupported SASL mechanism, authorization, or a
// closed client.
func fatalShardErrors(se *kadm.ShardErrors) bool {
	for _, s := range se.Errs {
		var authErr *kadm.AuthError
		switch {
		case errors.As(s.Err, &authErr),
			errors.Is(s.Err, kerr.SaslAuthenticationFailed),
			errors.Is(s.Err, kerr.UnsupportedSaslMechanism),
			errors.Is(s.Err, kerr.IllegalSaslState),
			errors.Is(s.Err, kgo.ErrClientClosed):
			return true
		}
	}
	return false
}

// parseTopicConfig extracts the checked settings. A broker that answers
// successfully but without the settings the checks need is treated as
// unreadable, never as "no constraints".
func parseTopicConfig(topic string, configs []kadm.Config) (topicConfig, error) {
	values := make(map[string]string, len(configs))
	for _, c := range configs {
		if c.Value != nil {
			values[c.Key] = *c.Value
		}
	}

	unreadable := func(format string, a ...any) error {
		return &readError{
			code: ErrCodeTopicConfigUnreadable,
			msg: fmt.Sprintf("topic %q: ", topic) + fmt.Sprintf(format, a...) +
				" (config path: mirror); set allowUncheckedTopicConfig to accept that retention, timestamp type " +
				"and timestamp bounds are then not checked",
		}
	}

	var c topicConfig
	var ok bool

	if c.cleanupPolicy, ok = values[cfgCleanupPolicy]; !ok {
		return topicConfig{}, unreadable("the broker did not return %s", cfgCleanupPolicy)
	}
	if c.timestampType, ok = values[cfgTimestampType]; !ok {
		return topicConfig{}, unreadable("the broker did not return %s", cfgTimestampType)
	}
	c.hasRetentionRule = hasPolicy(c.cleanupPolicy, "delete")

	c.retentionMs = -1
	if c.hasRetentionRule {
		v, ok := values[cfgRetentionMs]
		if !ok {
			return topicConfig{}, unreadable("the broker did not return %s for a topic with cleanup.policy=%s",
				cfgRetentionMs, c.cleanupPolicy)
		}
		n, err := strconv.ParseInt(v, 10, 64)
		if err != nil {
			return topicConfig{}, unreadable("%s=%q is not a number", cfgRetentionMs, v)
		}
		c.retentionMs = n
	}

	v, ok := values[cfgMaxMessageBytes]
	if !ok {
		return topicConfig{}, unreadable("the broker did not return %s", cfgMaxMessageBytes)
	}
	n, err := strconv.ParseInt(v, 10, 64)
	if err != nil || n <= 0 {
		return topicConfig{}, unreadable("%s=%q is not a positive number", cfgMaxMessageBytes, v)
	}
	c.maxMessageBytes = n

	// The timestamp bounds are optional: Redpanda does not describe them.
	// Absent means no bound the connector can know about.
	for _, b := range []struct {
		key string
		dst *int64
	}{
		{cfgBeforeMaxMs, &c.beforeMaxMs},
		{cfgAfterMaxMs, &c.afterMaxMs},
		{cfgDifferenceMaxMs, &c.differenceMaxMs},
	} {
		*b.dst = -1
		v, ok := values[b.key]
		if !ok {
			continue
		}
		n, err := strconv.ParseInt(v, 10, 64)
		if err != nil {
			return topicConfig{}, unreadable("%s=%q is not a number", b.key, v)
		}
		*b.dst = n
	}
	return c, nil
}

func hasPolicy(cleanupPolicy, policy string) bool {
	for _, p := range strings.Split(cleanupPolicy, ",") {
		if strings.TrimSpace(p) == policy {
			return true
		}
	}
	return false
}

// checkTimestamp fails when the destination topic's configuration means the
// broker would not keep ts as written. It never coerces: the record fails and
// the operator changes the topic or turns mirror off.
func (c topicConfig) checkTimestamp(topic string, ts, now time.Time) error {
	// Invariant 6 (no silent mangling): the broker would replace the preserved
	// timestamp with its own append time.
	// guard: mirror-timestamp-type-check tests=^TestMirrorRefusesLogAppendTimeTopic$
	if c.timestampType == timestampTypeLogAppend {
		return fmt.Errorf("%w: topic %q has %s=%s, so the broker would overwrite the preserved timestamp "+
			"(config path: mirror); use a CreateTime topic or turn mirror off",
			ErrCodeTimestampTypeLogAppend, topic, cfgTimestampType, c.timestampType)
	}

	tsMs, nowMs := ts.UnixMilli(), now.UnixMilli()
	age := nowMs - tsMs // negative: the record is from the future

	// The broker rejects the whole produce batch when one record is outside the
	// window, which would fail its valid neighbours too, so the record is
	// refused here, before it is enqueued.
	// guard: mirror-timestamp-bounds-check tests=^TestMirrorRefusesTimestampOutsideTopicBounds$
	if msg := c.outsideWindow(age); msg != "" {
		return fmt.Errorf("%w: topic %q: %s (config path: mirror); widen the topic's timestamp bounds "+
			"or turn mirror off", ErrCodeTimestampOutOfRange, topic, msg)
	}

	// Invariant 3 (at-least-once floor): Kafka's time retention is evaluated on
	// record timestamps. A record older than the retention is acknowledged and
	// then deleted, which would be a silent loss after a successful ack.
	// guard: mirror-retention-check tests=^TestMirrorRefusesRetentionShorterThanRecordAge$
	if c.hasRetentionRule && finite(c.retentionMs) && age > c.retentionMs {
		return fmt.Errorf("%w: topic %q has %s=%d but the record is %s old (timestamp %d) and the broker would "+
			"delete it right after acknowledging the write (config path: mirror); raise %s on the topic "+
			"(-1 keeps records forever) or turn mirror off",
			ErrCodeTimestampOlderThanRetention, topic, cfgRetentionMs, c.retentionMs,
			time.Duration(age)*time.Millisecond, tsMs, cfgRetentionMs)
	}
	return nil
}

// outsideWindow returns a description when a record of the given age (now minus
// its timestamp, in ms) is outside the topic's timestamp bounds, else "".
func (c topicConfig) outsideWindow(age int64) string {
	if finite(c.beforeMaxMs) && age > c.beforeMaxMs {
		return fmt.Sprintf("the record is %dms older than the broker clock, more than %s=%d",
			age, cfgBeforeMaxMs, c.beforeMaxMs)
	}
	if finite(c.afterMaxMs) && -age > c.afterMaxMs {
		return fmt.Sprintf("the record is %dms ahead of the broker clock, more than %s=%d",
			-age, cfgAfterMaxMs, c.afterMaxMs)
	}
	if finite(c.differenceMaxMs) && abs64(age) > c.differenceMaxMs {
		return fmt.Sprintf("the record differs from the broker clock by %dms, more than %s=%d",
			abs64(age), cfgDifferenceMaxMs, c.differenceMaxMs)
	}
	return ""
}

func abs64(v int64) int64 {
	if v < 0 {
		return -v
	}
	return v
}

// cachedTopicConfig is the last configuration read for a topic.
type cachedTopicConfig struct {
	cfg    topicConfig
	readAt time.Time
	// stale forces a re-read on the next record, set after the broker rejected
	// a record with INVALID_TIMESTAMP (the configuration changed under us).
	stale bool
}

// openMirrorChecks runs at Open in mirror mode. For a static topic it reads the
// destination topic configuration before any record is produced, so a topic
// the connector cannot verify refuses the pipeline at start. A templated topic
// has no name yet; it is read on its first record.
func (p *FranzProducer) openMirrorChecks(ctx context.Context) error {
	if !p.mirror {
		return nil
	}
	if p.getTopic == nil && !p.allowUnverifiableRecreation {
		// Whether a recreated topic could be noticed is a property of the broker
		// and is known now: refuse before any record is mirrored. A templated
		// topic is checked when its first record arrives (refreshPartitionCount).
		td, err := p.readTopicDetail(ctx, p.defaultTopic)
		if err != nil {
			return err
		}
		if err := p.checkRecreationVerifiable(p.defaultTopic, td.ID); err != nil {
			return err
		}
	}
	if p.allowUnverifiableRecreation {
		sdk.Logger(ctx).Warn().
			Str("topic", p.defaultTopic).
			Msg("allowUnverifiableRecreation is set: if the broker reports no topic ID, a destination topic dropped " +
				"and created again while the pipeline runs and then refilled by another producer is NOT detected, " +
				"and the records mirrored before are lost with no error. A recreate that only this pipeline " +
				"refills is still detected, best effort")
	}
	if p.allowUncheckedTopicConfig {
		p.noteUncheckedTopicConfig(ctx, p.defaultTopic)
		return nil
	}
	if p.getTopic != nil {
		return nil
	}

	cfg, err := readTopicConfig(ctx, p.describer, p.defaultTopic)
	// Invariant 3: a topic whose retention cannot be read may delete mirrored
	// records right after acknowledging them, so the pipeline does not start.
	// guard: mirror-topic-config-unreadable tests=^TestMirrorOpenRefusesWithoutTopicConfig$
	if err != nil {
		return err
	}
	p.storeTopicConfig(p.defaultTopic, cfg)
	return nil
}

// checkMirrorTopicConfig applies the destination topic checks to a record about
// to be produced to topic with timestamp ts.
func (p *FranzProducer) checkMirrorTopicConfig(ctx context.Context, topic string, rec *kgo.Record) error {
	ts := rec.Timestamp
	if p.allowUncheckedTopicConfig {
		p.noteUncheckedTopicConfig(ctx, topic)
		return nil
	}
	cfg, err := p.topicConfigFor(ctx, topic)
	if err != nil {
		return err
	}
	if err := cfg.checkBatchBytes(topic, p.batchBytes, p.maxMessageBytesOverride); err != nil {
		return err
	}
	if err := cfg.checkSize(topic, rec, p.batchBytes, p.maxMessageBytesOverride); err != nil {
		return err
	}
	return cfg.checkTimestamp(topic, ts, p.now())
}

// topicConfigFor returns the configuration of topic to check a record against.
//
// Invariant 3 (fail closed): a cached configuration is served only while it is
// younger than one refresh interval, and not marked stale. Past that the
// configuration is read again, and if the read fails, for any reason, the
// record fails with a coded error: the connector never produces under settings
// it could not verify within the last interval. A tolerated failure that kept
// serving the old configuration would let a lowered retention.ms or a changed
// timestamp setting go unchecked for as long as the outage lasts. There is no
// opt-in. The failed record is nacked, and the engine's recovery retries it
// (bounded, see KAFKA_MIRROR_RECOVERY_UNBOUNDED), which reads the configuration
// again.
func (p *FranzProducer) topicConfigFor(ctx context.Context, topic string) (topicConfig, error) {
	now := p.now()
	p.topicCfgMu.Lock()
	e, ok := p.topicCfgs[topic]
	fresh := ok && !e.stale && now.Sub(e.readAt) < p.refreshInterval
	cfg := e.cfg
	p.topicCfgMu.Unlock()
	if fresh {
		return cfg, nil
	}

	cfg, err := readTopicConfig(ctx, p.describer, topic)
	// guard: mirror-stale-config-refused tests=^TestTopicConfig_NoStaleConfigServed$
	if err != nil {
		if ok {
			class := "fatal"
			if re := new(readError); errors.As(err, &re) && re.transient {
				class = "transient"
			}
			metricRefreshFailures.WithLabelValues(topicLabel(ctx, topic), class).Inc()
			sdk.Logger(ctx).Warn().Err(err).Str("topic", topic).
				Int(MetricRefreshFailures, 1).
				Msg("refreshing the destination topic configuration failed; the cached configuration is older than " +
					"topicConfigRefreshInterval and is not used, so no record is produced to this topic until it can be read")
		}
		return topicConfig{}, err
	}
	p.storeTopicConfig(topic, cfg)
	return cfg, nil
}

func (p *FranzProducer) storeTopicConfig(topic string, cfg topicConfig) {
	p.topicCfgMu.Lock()
	p.topicCfgs[topic] = cachedTopicConfig{cfg: cfg, readAt: p.now()}
	p.topicCfgMu.Unlock()
}

// invalidateTopicConfig marks the cached configuration of topic stale.
func (p *FranzProducer) invalidateTopicConfig(topic string) {
	p.topicCfgMu.Lock()
	if e, ok := p.topicCfgs[topic]; ok {
		e.stale = true
		p.topicCfgs[topic] = e
	}
	p.topicCfgMu.Unlock()
}

// noteUncheckedTopicConfig logs the allowUncheckedTopicConfig assertion at
// WARN: at start, and again once per refresh interval per topic. It is the
// record that the operator, not the connector, vouches for the topic.
func (p *FranzProducer) noteUncheckedTopicConfig(ctx context.Context, topic string) {
	p.topicCfgMu.Lock()
	last, seen := p.uncheckedWarned[topic]
	now := p.now()
	warn := !seen || now.Sub(last) >= p.refreshInterval
	if warn {
		p.uncheckedWarned[topic] = now
	}
	p.topicCfgMu.Unlock()
	if !warn {
		return
	}
	metricUncheckedTopicConfig.WithLabelValues(topicLabel(ctx, topic)).Set(1)
	sdk.Logger(ctx).Warn().
		Str("topic", topic).
		Int(MetricUncheckedTopicConfig, 1).
		Msg("allowUncheckedTopicConfig is set: retention.ms, message.timestamp.type and the timestamp bounds " +
			"are NOT checked; the broker may delete mirrored records older than retention.ms right after " +
			"acknowledging them")
}

// Upper bounds on Kafka's record batch v2 framing, so the estimate never
// undercounts what the broker measures against max.message.bytes.
//
// A batch is a 61 byte header plus records. A record is: its length (varint,
// at most 5 bytes), attributes (1), timestamp delta (varlong, at most 10),
// offset delta (varint, at most 5), key length (varint, at most 5) and key,
// value length (at most 5) and value, header count (at most 5), then per header
// a key length (at most 5) and key and a value length (at most 5) and value.
// The mirror writes every record in a batch of its own at worst, so the
// estimate charges the whole batch header to each record.
const (
	batchHeaderBytes  = 61
	recordFramingMax  = 5 + 1 + 10 + 5 + 5 + 5 + 5
	headerFramingMax  = 5 + 5
	recordOverheadMax = batchHeaderBytes + recordFramingMax
)

// recordSizeEstimate is an upper bound of the encoded size of a record in a
// batch of its own, before compression. See the framing constants.
func recordSizeEstimate(key, value []byte, headers []kgo.RecordHeader) int64 {
	n := int64(recordOverheadMax) + int64(len(key)) + int64(len(value))
	for _, h := range headers {
		n += headerFramingMax + int64(len(h.Key)) + int64(len(h.Value))
	}
	return n
}

// checkSize refuses a record whose estimated size exceeds the lower of the
// topic limit (or the override) and the client batchBytes. Headers count
// toward the limit and mirror mode adds headers a default pipeline does not
// write, so a record that fit before can fail now; the broker's own
// MESSAGE_TOO_LARGE remains the backstop.
func (c topicConfig) checkSize(topic string, rec *kgo.Record, batchBytes int32, override int32) error {
	topicMax := c.maxMessageBytes
	if override > 0 {
		topicMax = int64(override)
	}
	limit := topicMax
	if b := int64(batchBytes); b > 0 && b < limit {
		limit = b
	}
	est := recordSizeEstimate(rec.Key, rec.Value, rec.Headers)
	// guard: mirror-record-size-check tests=^TestMirrorRefusesRecordOverTopicLimit$
	if est > limit {
		return fmt.Errorf("%w: topic %q: the record is about %d bytes with headers, over the limit of %d "+
			"(%s=%d, batchBytes=%d) (config path: mirror); the estimate is of the uncompressed size, so if the "+
			"data compresses well set maxMessageBytesOverride and let the broker judge, or raise %s on the topic",
			ErrCodeRecordTooLarge, topic, est, limit, cfgMaxMessageBytes, topicMax, batchBytes, cfgMaxMessageBytes)
	}
	return nil
}

// checkBatchBytes refuses the topic when the client could assemble a batch
// larger than the topic accepts: the broker would then reject the whole batch
// after enqueue, which reorders (see the design, Ordering).
func (c topicConfig) checkBatchBytes(topic string, batchBytes int32, override int32) error {
	topicMax := c.maxMessageBytes
	if override > 0 {
		topicMax = int64(override)
	}
	// guard: mirror-batchbytes-check tests=^TestMirrorRefusesBatchBytesOverTopicMax$
	if int64(batchBytes) > topicMax {
		return fmt.Errorf("%w: batchBytes=%d is larger than %s=%d of topic %q (config path: batchBytes); "+
			"set batchBytes at or below the topic limit", ErrCodeBatchBytesExceedsTopicMax,
			batchBytes, cfgMaxMessageBytes, topicMax, topic)
	}
	return nil
}
