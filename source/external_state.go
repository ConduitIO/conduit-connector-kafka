// Copyright © 2023 Meroxa, Inc.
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

package source

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"time"

	"github.com/conduitio/conduit-connector-kafka/common"
	sdk "github.com/conduitio/conduit-connector-sdk"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
)

// Stable error codes returned by [Preflight]. They are part of the connector's
// public contract: pipelines, runbooks and agents match on them.
const (
	// CodeTopicRecreated: the topic under the stored position is not the topic
	// the position was read from.
	CodeTopicRecreated = "KAFKA_SOURCE_TOPIC_RECREATED"
	// CodeTopicMissing: the topic under the stored position no longer exists.
	CodeTopicMissing = "KAFKA_SOURCE_TOPIC_MISSING"
	// CodePositionBelowLogStart: the records between the stored position and the
	// partition's first offset were deleted (retention or DeleteRecords) before
	// they were read.
	CodePositionBelowLogStart = "KAFKA_SOURCE_POSITION_BELOW_LOG_START"
	// CodeGroupOffsetsMissing: the consumer group has no committed offset for
	// the stored position's partition (group deleted, offsets expired or reset
	// away).
	CodeGroupOffsetsMissing = "KAFKA_SOURCE_GROUP_OFFSETS_MISSING"
	// CodeGroupOffsetAhead: the group's committed offset is beyond the stored
	// position, so resuming from it would skip records Conduit never saw acked.
	CodeGroupOffsetAhead = "KAFKA_SOURCE_GROUP_OFFSET_AHEAD"
	// CodeStateUnverifiable: the broker could not answer a question the
	// resume checks need (unreachable, not authorised, no leader).
	CodeStateUnverifiable = "KAFKA_SOURCE_STATE_UNVERIFIABLE"
	// CodeOffsetOutOfRange: while the pipeline was running, the broker no longer
	// had the offset the source asked for next (retention or DeleteRecords
	// removed records before they were read, or the log was truncated).
	CodeOffsetOutOfRange = "KAFKA_SOURCE_OFFSET_OUT_OF_RANGE"
	// CodeTopicIdentityUnproven: nothing in the stored position can prove the
	// topic is the one it was read from (no topic ID the broker confirms, no
	// verified record that is still there).
	CodeTopicIdentityUnproven = "KAFKA_SOURCE_TOPIC_IDENTITY_UNPROVEN"
	// CodePartitionStateUnproven: the stored position was written before
	// positions carried every partition's last delivered offset, so the
	// group's committed offsets for the other partitions cannot be checked.
	CodePartitionStateUnproven = "KAFKA_SOURCE_PARTITION_STATE_UNPROVEN"
	// CodePositionVersionUnsupported: the stored position was written by a
	// newer connector.
	CodePositionVersionUnsupported = "KAFKA_SOURCE_POSITION_VERSION_UNSUPPORTED"
)

// Sentinel errors, one per code, for errors.Is.
var (
	ErrTopicRecreated             = errors.New("source topic was recreated")
	ErrTopicMissing               = errors.New("source topic is missing")
	ErrPositionBelowLogStart      = errors.New("stored position is below the log start offset")
	ErrGroupOffsetsMissing        = errors.New("consumer group offsets are missing")
	ErrGroupOffsetAhead           = errors.New("consumer group offset is ahead of the stored position")
	ErrStateUnverifiable          = errors.New("source state could not be verified")
	ErrOffsetOutOfRange           = errors.New("the offset the source asked for is no longer in the log")
	ErrPartitionStateUnproven     = errors.New("the stored position cannot prove every partition")
	ErrTopicIdentityUnproven      = errors.New("the stored position cannot prove the topic is the one it was read from")
	ErrPositionVersionUnsupported = errors.New("position format version is not supported")
)

const allowSourceResetPath = "allowSourceReset"

func newCodedError(code, configPath, msg, fix string, sentinel error) *common.CodedError {
	return common.NewCodedError(code, configPath, msg, fix, sentinel)
}

// preflightTimeout bounds the admin calls of one preflight, so a half-open
// broker connection fails Open (which Conduit retries) instead of hanging it.
const preflightTimeout = 30 * time.Second

// Baseline is what Preflight learned, to stamp into the positions the source
// emits.
type Baseline struct {
	// TopicIDs maps topic name to the broker's topic ID (base64). A topic is
	// absent when it does not exist yet or the broker reports no IDs.
	TopicIDs map[string]string
	// Resumed is the stored position when Preflight verified one, so the
	// running source's first check can start from it.
	Resumed *Position
	// Delivered is, per topic, the last offset delivered from each partition
	// (index = partition): the state every emitted position carries from now
	// on. -1 is "nothing delivered, reading starts at offset 0" and
	// [OffsetUntracked] a partition whose starting point is not known yet.
	Delivered map[string][]int64
}

// OffsetUntracked marks, in [Position.Offsets], a partition the source has no
// delivered offset for (it was not pinned yet), so no check applies to it.
const OffsetUntracked int64 = -2

// stateAdmin is the part of kadm.Client the checks use.
type stateAdmin interface {
	Metadata(ctx context.Context, topics ...string) (kadm.Metadata, error)
	ListStartOffsets(ctx context.Context, topics ...string) (kadm.ListedOffsets, error)
	ListEndOffsets(ctx context.Context, topics ...string) (kadm.ListedOffsets, error)
	FetchOffsetsForTopics(ctx context.Context, group string, topics ...string) (kadm.OffsetResponses, error)
	CommitOffsets(ctx context.Context, group string, os kadm.Offsets) (kadm.OffsetResponses, error)
}

// recordFetcher reads one record by offset.
type recordFetcher func(ctx context.Context, topic string, partition int32, offset int64) (*kgo.Record, error)

// Preflight is the source's check of the state outside Conduit, run in Open
// before the consumer joins the group.
//
// With a stored position it makes the position authoritative: the topic and
// the consumer group must still be what the position was read from, or Open
// fails with a coded error (see the Code constants). Unless
// Config.AllowSourceReset is set, in which case each refusal is logged at
// warn level and the current broker state is accepted as the new baseline.
//
// Without a position (first run) it records the broker's starting offsets in
// the group, so a restart after a crash always finds a committed offset and
// "missing" can mean only that someone removed it.
func Preflight(ctx context.Context, cfg Config, pos *Position) (Baseline, error) {
	ctx, cancel := context.WithTimeout(ctx, preflightTimeout)
	defer cancel()

	opts := cfg.FranzClientOpts(ctx, sdk.Logger(ctx))
	cl, err := kgo.NewClient(opts...)
	if err != nil {
		return Baseline{}, fmt.Errorf("failed to create kafka client: %w", err)
	}
	defer cl.Close()

	v := verifier{
		adm: kadm.NewClient(cl),
		recordAt: func(ctx context.Context, topic string, partition int32, offset int64) (*kgo.Record, error) {
			return fetchRecordAt(ctx, opts, topic, partition, offset)
		},
	}
	return v.run(ctx, cfg, pos)
}

type verifier struct {
	adm      stateAdmin
	recordAt recordFetcher
}

func (v verifier) run(ctx context.Context, cfg Config, pos *Position) (Baseline, error) {
	meta, base := v.baseline(ctx, cfg)

	if cfg.AllowSourceReset {
		// A standing option waives a check on every restart until it is
		// removed, so say so every time.
		sdk.Logger(ctx).Warn().Str("option", allowSourceResetPath).
			Msg("allowSourceReset is set: refusals about a recreated, missing or trimmed topic, a deleted or moved consumer group and positions that cannot prove their state are waived on every start until it is removed")
	}

	// A broker that cannot answer is not a reset: allowSourceReset does not
	// waive it, so the source stops (and Conduit retries Open).
	group, err := v.groupState(ctx, cfg, pos, meta)
	if err != nil {
		return Baseline{}, err
	}

	if pos == nil {
		base.Delivered, err = v.deliveredFromGroup(ctx, cfg, group, cfg.ReadFromBeginning, func(string, int32) bool { return true })
		if err != nil {
			return Baseline{}, err
		}
		return base, nil
	}

	var tracked map[string][]int64 // what the verified position proves
	if inTopics(cfg.Topics, pos.Topic) {
		var err error
		tracked, err = v.verifyResume(ctx, cfg, *pos, group)
		switch {
		case err == nil:
			base.Resumed = pos
		// guard: source-waiver-scope tests=^TestPreflight_Unverifiable$
		case cfg.AllowSourceReset && waivable(err):
			sdk.Logger(ctx).Warn().Err(err).Str("option", allowSourceResetPath).
				Msg("allowSourceReset waives this refusal: continuing from the broker's current state, records may be skipped or delivered again")
			// guard: source-waived-no-resume tests=^TestPreflight_WaivedRefusalDoesNotResume$
			tracked = nil // adopt the group's state for every partition
			// The old position proves nothing about the new state, so the
			// running source's first claim is the first record it reads.
		default:
			return Baseline{}, err
		}
	}
	// Partitions the position does not cover (added since, or every one of
	// them after a waived refusal) start from the group's offset, or the
	// configured starting point, which is pinned in the group.
	// A partition created since the position was written has had no record
	// skipped by anyone: it starts at its beginning. After a waived refusal the
	// configured policy decides, as documented for allowSourceReset.
	// guard: source-new-partition-begin tests=^TestPreflight_NewPartitionStartsAtBeginningOnResume$
	base.Delivered, err = v.deliveredFromGroup(ctx, cfg, group, tracked != nil || cfg.ReadFromBeginning, func(topic string, part int32) bool {
		d := tracked[topic]
		return int(part) >= len(d) || d[part] == OffsetUntracked
	})
	if err != nil {
		return Baseline{}, err
	}
	for topic, d := range tracked {
		merged := base.Delivered[topic]
		for i := range merged {
			if i < len(d) && d[i] != OffsetUntracked {
				merged[i] = d[i]
			}
		}
		base.Delivered[topic] = merged
	}
	return base, nil
}

// waivable reports whether err is a refusal allowSourceReset is named for:
// something an operator can have done on purpose to the topic or the group. A
// broker that cannot answer is not one of them.
func waivable(err error) bool {
	for _, target := range []error{
		ErrTopicRecreated, ErrTopicMissing, ErrPositionBelowLogStart,
		ErrGroupOffsetsMissing, ErrGroupOffsetAhead,
		ErrPartitionStateUnproven, ErrTopicIdentityUnproven,
	} {
		if errors.Is(err, target) {
			return true
		}
	}
	return false
}

func inTopics(topics []string, t string) bool {
	for _, x := range topics {
		if x == t {
			return true
		}
	}
	return false
}

// baseline reads the IDs of the configured topics. Failure is not an error:
// positions are then stamped without IDs and the offset checks still apply.
func (v verifier) baseline(ctx context.Context, cfg Config) (kadm.Metadata, Baseline) {
	base := Baseline{TopicIDs: map[string]string{}}
	meta, err := v.adm.Metadata(ctx, cfg.Topics...)
	if err != nil {
		sdk.Logger(ctx).Warn().Err(err).Msg("could not read topic IDs, positions are written without them")
		return kadm.Metadata{}, base
	}
	for name, td := range meta.Topics {
		if td.Err == nil && td.ID != (kadm.TopicID{}) {
			base.TopicIDs[name] = td.ID.String()
		}
	}
	return meta, base
}

func unverifiable(topic, what string, err error) error {
	return newCodedError(CodeStateUnverifiable, "servers",
		fmt.Sprintf("cannot verify the source state of topic %q: %s failed: %v", topic, what, err),
		"check the brokers are reachable and the connector's principal may describe the topic and read the consumer group, then restart the pipeline",
		fmt.Errorf("%w: %w", ErrStateUnverifiable, err))
}

// verifyResume checks, for the partition the stored position names, that the
// topic and the consumer group are what the position was read from.
//
// Why only that partition: a position names the last record only, so it
// carries no information about other partitions. Topic-level checks (ID,
// existence) cover all partitions; the offset checks cover this one.
//
// Why committed > position+1 is anomalous and committed < position+1 is not:
// Conduit persists a position before it releases the plugin ack that makes
// this source commit (pkg/connector/source.go, Source.Ack), so after any crash
// the group lags the position and never leads it. A leading group was moved.
func (v verifier) verifyResume(ctx context.Context, cfg Config, pos Position, group groupState) (map[string][]int64, error) {
	c := claim{
		topic: pos.Topic, partition: pos.Partition, offset: pos.Offset,
		timestamp: pos.Timestamp, topicID: pos.TopicID,
	}
	if pos.Anchor != nil {
		c.anchor = *pos.Anchor
	}
	_, proven, err := v.identity(ctx, c)
	if err != nil {
		return nil, err
	}
	// What the position proves: every partition's last delivered offset, as
	// of the record the position belongs to. A position without them (written
	// before they were carried) proves only its own partition.
	tracked := map[string][]int64{}
	for t, d := range pos.Offsets {
		tracked[t] = append([]int64(nil), d...)
	}
	own := tracked[pos.Topic]
	for int(pos.Partition) >= len(own) {
		own = append(own, OffsetUntracked)
	}
	own[pos.Partition] = pos.Offset // the record itself is authoritative
	tracked[pos.Topic] = own

	topics := make([]string, 0, len(tracked))
	for t := range tracked {
		topics = append(topics, t)
	}
	sort.Strings(topics)
	for _, t := range topics {
		if !inTopics(cfg.Topics, t) {
			continue
		}
		for q, d := range tracked[t] {
			if d == OffsetUntracked {
				continue
			}
			if err := v.checkPartition(group, pos, t, int32(q), d); err != nil {
				return nil, err
			}
		}
	}

	// What the log and the group say comes first: records deleted since, or a
	// group moved, are the specific finding, and an anchor that retention
	// removed cannot prove anything anyway.
	// guard: source-identity-proof tests=^(TestPreflight_V0PositionIsUnproven|TestPreflight_Version0Position|TestStateMonitor_RecreatedWhileRunningThenRestart)
	if !proven {
		return nil, newCodedError(CodeTopicIdentityUnproven, "topics",
			fmt.Sprintf("the stored position (format version %d) carries no topic ID the broker confirms and no verified record that is still in the topic, so nothing proves topic %q is the one the position was read from rather than one deleted and created again", pos.Version, pos.Topic),
			fmt.Sprintf("this happens once, when upgrading from a position written before positions carried this proof, and on brokers without topic IDs when no check had passed yet. If the topic has not been recreated since the pipeline last ran, set %s=true for one restart: every position written afterwards carries the proof", allowSourceResetPath),
			ErrTopicIdentityUnproven)
	}

	// guard: source-partition-unproven tests=^(TestPreflight_PositionWithoutOffsetsMultiPartitionIsUnproven|TestSource_Open_UpgradeFromV0MultiPartition|TestSource_Integration_ExternalState_Partitions/upgrade_from_v0_multi_partition)
	if unproven := v.unproven(cfg, pos, group); len(unproven) > 0 && pos.Offsets == nil {
		return nil, newCodedError(CodePartitionStateUnproven, "topics",
			fmt.Sprintf("the stored position (format version %d) records the last delivered offset of one partition only, but topic %q has %d partitions: the consumer group's committed offsets for %s cannot be checked against anything Conduit stored", pos.Version, pos.Topic, group.partitions(pos.Topic), unproven[0]),
			fmt.Sprintf("this happens once, when upgrading a pipeline whose position predates per-partition offsets. If the group has not been reset or deleted since the pipeline last stopped, set %s=true for one restart: the group's committed offsets become the baseline and every position written afterwards carries all partitions", allowSourceResetPath),
			ErrPartitionStateUnproven)
	}
	return tracked, nil
}

// unproven lists the partitions of the configured topics that the stored
// position says nothing about.
func (v verifier) unproven(cfg Config, pos Position, group groupState) []string {
	var out []string
	for _, t := range cfg.Topics {
		for q := int32(0); q < group.partitions(t); q++ {
			if t == pos.Topic && q == pos.Partition {
				continue
			}
			out = append(out, fmt.Sprintf("%s/%d", t, q))
		}
	}
	return out
}

// checkPartition applies the log and group checks to one partition whose last
// delivered offset is delivered (-1: nothing yet). It runs for the position's
// own partition and, with a version 2 position, for every other partition.
func (v verifier) checkPartition(group groupState, pos Position, topic string, part int32, delivered int64) error {
	next := delivered + 1
	where := fmt.Sprintf("topic %q partition %d", topic, part)
	start, end, ok := group.bounds(topic, part)
	if !ok {
		return nil // the partition is gone or was never listed: identity covers the topic
	}
	_ = end
	// guard: source-log-start tests=^(TestPreflight_PositionBelowLogStart|TestPreflight_OtherPartitionRetention|TestSource_Integration_ExternalState/retention_past_position)
	if start > next {
		return newCodedError(CodePositionBelowLogStart, "topics",
			fmt.Sprintf("%s: records %d to %d were deleted before they were read (the log now starts at %d)", where, next, start-1, start),
			fmt.Sprintf("those records are gone; if losing them is acceptable, set %s=true once, otherwise restore them from a backup of the topic", allowSourceResetPath),
			ErrPositionBelowLogStart)
	}

	at, has := group.committed(topic, part)
	// guard: source-group-missing tests=^(TestPreflight_GroupDeleted|TestPreflight_OtherPartitionGroupOffsetDeleted|TestSource_Integration_ExternalState/group_deleted)
	if !has {
		return newCodedError(CodeGroupOffsetsMissing, "groupID",
			fmt.Sprintf("consumer group %q has no committed offset for %s, but Conduit's stored position says offset %d was delivered. The group was deleted or its offsets were removed", pos.GroupID, where, delivered),
			fmt.Sprintf("Conduit's position is authoritative: to resume from it, commit offset %d for the group (kafka-consumer-groups --reset-offsets --to-offset %d --topic %s:%d --execute); to start over from the broker's current state, set %s=true once", next, next, topic, part, allowSourceResetPath),
			ErrGroupOffsetsMissing)
	}
	// guard: source-group-ahead tests=^(TestPreflight_GroupResetForward|TestPreflight_OtherPartitionGroupResetForward|TestSource_Integration_ExternalState/group_reset_forward)
	if at > next {
		return newCodedError(CodeGroupOffsetAhead, "groupID",
			fmt.Sprintf("consumer group %q has committed offset %d for %s, ahead of Conduit's stored position (offset %d delivered, next %d). Resuming would skip records %d to %d, which Conduit never saw acknowledged", pos.GroupID, at, where, delivered, next, next, at-1),
			fmt.Sprintf("Conduit's position is authoritative: commit offset %d for the group (kafka-consumer-groups --reset-offsets --to-offset %d --topic %s:%d --execute), or, if the move was intended, set %s=true once", next, next, topic, part, allowSourceResetPath),
			ErrGroupOffsetAhead)
	}
	// A committed offset below the log start is out of range: the consumer
	// would apply its reset policy, which skips to the end by default.
	// guard: source-group-below-log-start tests=^(TestPreflight_GroupOffsetBelowLogStart|TestSource_Integration_ExternalState/retention_past_position)
	if at < start {
		return newCodedError(CodePositionBelowLogStart, "groupID",
			fmt.Sprintf("consumer group %q has committed offset %d for %s, below the log start offset %d: the records in between were deleted before they were read", pos.GroupID, at, where, start),
			fmt.Sprintf("those records are gone; if losing them is acceptable, set %s=true once", allowSourceResetPath),
			ErrPositionBelowLogStart)
	}
	return nil
}

// claim is what the source knows about one record it handed out, and so what
// the topic must still look like: the record at offset in partition of topic
// was created at timestamp (ms, 0 = unknown), and the topic had ID topicID
// (base64, "" = unknown).
type claim struct {
	topic     string
	partition int32
	offset    int64
	timestamp int64
	topicID   string
	// anchor is a record that was verified to be of the topic as it was
	// before, on a broker that has no topic IDs: the last record a check
	// compared with the broker. Its timestamp 0 means there is none.
	anchor Anchor
}

// identity checks that topic is still the topic the claim was made against,
// and returns the partition's first offset, and whether the claim proves it:
// the broker's topic ID matches the claim's, or the anchor record is still
// there with the timestamp it had. Without proof the claim cannot rule out a
// topic recreated and refilled, however consistent the rest looks.
//
// It is shared by Open (the claim is the stored position) and by the running
// source (the claim is a record it verified before), because a topic
// recreated while the pipeline runs and one recreated while it is stopped must
// be caught by the same rules.
func (v verifier) identity(ctx context.Context, c claim) (start int64, proven bool, err error) {
	topic, part := c.topic, c.partition
	next := c.offset + 1

	meta, err := v.adm.Metadata(ctx, topic)
	if err != nil {
		return 0, false, unverifiable(topic, "reading topic metadata", err)
	}
	td, ok := meta.Topics[topic]
	// guard: source-topic-missing tests=^(TestPreflight_TopicDropped|TestSource_Integration_ExternalState/topic_dropped)
	if !ok || errors.Is(td.Err, kerr.UnknownTopicOrPartition) {
		return 0, false, newCodedError(CodeTopicMissing, "topics",
			fmt.Sprintf("topic %q does not exist, but a record at partition %d, offset %d was read from it", topic, part, c.offset),
			fmt.Sprintf("restore the topic and its records and restart, or, if the topic was dropped on purpose, set %s=true once to start again from the broker's current state", allowSourceResetPath),
			ErrTopicMissing)
	}
	if td.Err != nil {
		return 0, false, unverifiable(topic, "reading topic metadata", td.Err)
	}

	haveID := c.topicID != "" && td.ID != (kadm.TopicID{})
	// guard: source-topic-id tests=^(TestPreflight_TopicRecreated$|TestSource_Integration_ExternalState/topic_recreated)
	if haveID && td.ID.String() != c.topicID {
		return 0, false, recreated(topic, c, fmt.Sprintf("its topic ID is now %s, the record was read from topic %s", td.ID, c.topicID))
	}
	proven = haveID
	if _, ok := td.Partitions[c.partition]; !ok {
		return 0, false, recreated(topic, c, fmt.Sprintf("partition %d no longer exists", part))
	}

	start, end, err := v.bounds(ctx, topic, part)
	if err != nil {
		return 0, false, err
	}
	// guard: source-end-offset tests=^(TestPreflight_TopicRecreatedBelowPosition|TestSource_Integration_ExternalState/topic_recreated)
	if end < next {
		return 0, false, recreated(topic, c, fmt.Sprintf("partition ends at offset %d, below the record's offset %d (offsets restarted)", end, c.offset))
	}

	matched, err := v.compareRecords(ctx, c, haveID, start, end)
	if err != nil {
		return 0, false, err
	}
	proven = proven || matched
	return start, proven, nil
}

func recreated(topic string, c claim, why string) error {
	return newCodedError(CodeTopicRecreated, "topics",
		fmt.Sprintf("topic %q was deleted and created again under the same name: %s. The record at partition %d, offset %d does not belong to this topic", topic, why, c.partition, c.offset),
		fmt.Sprintf("if the new topic is the intended source, set %s=true once: it is then read from the consumer group's committed offset or, with none, from readFromBeginning; records may be skipped or delivered again", allowSourceResetPath),
		ErrTopicRecreated)
}

// bounds returns the first offset and the end offset of one partition.
func (v verifier) bounds(ctx context.Context, topic string, part int32) (start, end int64, err error) {
	starts, err := v.adm.ListStartOffsets(ctx, topic)
	if err != nil {
		return 0, 0, unverifiable(topic, "listing start offsets", err)
	}
	ends, err := v.adm.ListEndOffsets(ctx, topic)
	if err != nil {
		return 0, 0, unverifiable(topic, "listing end offsets", err)
	}
	s, ok1 := starts[topic][part]
	e, ok2 := ends[topic][part]
	if !ok1 || !ok2 {
		return 0, 0, unverifiable(topic, "listing offsets", fmt.Errorf("no answer for partition %d", part))
	}
	if s.Err != nil {
		return 0, 0, unverifiable(topic, "listing start offsets", s.Err)
	}
	if e.Err != nil {
		return 0, 0, unverifiable(topic, "listing end offsets", e.Err)
	}
	return s.Offset, e.Offset, nil
}

// groupOffsets reads the group's committed offsets. A group the broker does not
// know has none, which some brokers say with an empty answer (Kafka, Redpanda)
// and some with GROUP_ID_NOT_FOUND (kfake).
func (v verifier) groupOffsets(ctx context.Context, group string, topics ...string) (kadm.OffsetResponses, error) {
	resp, err := v.adm.FetchOffsetsForTopics(ctx, group, topics...)
	if errors.Is(err, kerr.GroupIDNotFound) {
		return kadm.OffsetResponses{}, nil
	}
	return resp, err
}

// groupState is what the brokers say about the configured topics and the
// group, read once per Preflight.
type groupState struct {
	meta      kadm.Metadata
	starts    kadm.ListedOffsets
	ends      kadm.ListedOffsets
	offsets   kadm.OffsetResponses
	groupName string
}

func (g groupState) partitions(topic string) int32 {
	td, ok := g.meta.Topics[topic]
	if !ok || td.Err != nil {
		return 0
	}
	return int32(len(td.Partitions)) //nolint:gosec // partition count fits int32 by protocol
}

func (g groupState) bounds(topic string, part int32) (start, end int64, ok bool) {
	s, ok1 := g.starts.Lookup(topic, part)
	e, ok2 := g.ends.Lookup(topic, part)
	if !ok1 || !ok2 || s.Err != nil || e.Err != nil {
		return 0, 0, false
	}
	return s.Offset, e.Offset, true
}

func (g groupState) committed(topic string, part int32) (int64, bool) {
	or, ok := g.offsets[topic][part]
	if !ok || or.Err != nil || or.At < 0 {
		return 0, false
	}
	return or.At, true
}

// groupState reads the log bounds and the group's committed offsets of every
// configured topic that exists. Any answer it cannot get is
// CodeStateUnverifiable: the checks that follow cannot be run on a guess.
func (v verifier) groupState(ctx context.Context, cfg Config, pos *Position, meta kadm.Metadata) (groupState, error) {
	g := groupState{meta: meta, groupName: cfg.GroupID}
	var topics []string
	for _, t := range cfg.Topics {
		if td, ok := meta.Topics[t]; ok && td.Err == nil {
			topics = append(topics, t)
		}
	}
	if pos != nil && !inTopics(topics, pos.Topic) {
		// The position's own topic is missing: identity reports it.
		return g, nil
	}
	if len(topics) == 0 {
		return g, nil
	}
	var err error
	if g.starts, err = v.adm.ListStartOffsets(ctx, topics...); err != nil {
		return g, unverifiable(topics[0], "listing start offsets", err)
	}
	if g.ends, err = v.adm.ListEndOffsets(ctx, topics...); err != nil {
		return g, unverifiable(topics[0], "listing end offsets", err)
	}
	if g.offsets, err = v.groupOffsets(ctx, cfg.GroupID, topics...); err != nil {
		return g, unverifiable(topics[0], "fetching the consumer group's offsets", err)
	}
	// An answer with an error for a partition we need is no answer.
	for _, t := range topics {
		for q := range g.meta.Topics[t].Partitions {
			if or, ok := g.offsets[t][q]; ok && or.Err != nil {
				return g, unverifiable(t, "fetching the consumer group's offsets", or.Err)
			}
		}
	}
	return g, nil
}

// deliveredFromGroup returns, for every partition of the configured topics
// that want selects, the delivered offset to start from: the group's
// committed offset - 1, or the configured starting point - 1, which it
// commits so a restart never has to rely on the consumer's reset policy to
// find where reading began. Partitions it cannot pin stay [OffsetUntracked].
// Failing to commit is an error (CodeStateUnverifiable), not a warning: the
// consumer starts a partition the group has no offset for at the beginning of
// the log, which is not what readFromBeginning=false asked for.
func (v verifier) deliveredFromGroup(ctx context.Context, cfg Config, g groupState, fromBeginning bool, want func(topic string, part int32) bool) (map[string][]int64, error) {
	out := map[string][]int64{}
	pin := kadm.Offsets{}
	for _, t := range cfg.Topics {
		n := g.partitions(t)
		if n == 0 {
			continue
		}
		d := make([]int64, n)
		for q := int32(0); q < n; q++ {
			d[q] = OffsetUntracked
			if !want(t, q) {
				continue
			}
			if at, ok := g.committed(t, q); ok {
				d[q] = at - 1
				continue
			}
			start, end, ok := g.bounds(t, q)
			if !ok {
				continue
			}
			at := end
			if fromBeginning {
				at = start
			}
			pin.Add(kadm.Offset{Topic: t, Partition: q, At: at, LeaderEpoch: -1})
			d[q] = at - 1
		}
		out[t] = d
	}
	if len(pin) == 0 {
		return out, nil
	}
	res, err := v.adm.CommitOffsets(ctx, cfg.GroupID, pin)
	if err == nil {
		err = res.Error()
	}
	if err != nil {
		// The consumer starts unpinned partitions at the beginning of the
		// log, so an unpinned start must not be assumed: stop, Conduit retries
		// Open (a crashed member can hold the group for a session timeout).
		// guard: source-pin-failure tests=^TestPreflight_PinFailureStopsOpen$
		return nil, unverifiable(cfg.Topics[0], "committing the starting offsets", err)
	}
	return out, nil
}

// fetchRecordAt reads the record at offset with a short-lived client.
func fetchRecordAt(ctx context.Context, base []kgo.Opt, topic string, partition int32, offset int64) (*kgo.Record, error) {
	opts := append(append([]kgo.Opt{}, base...), kgo.ConsumePartitions(map[string]map[int32]kgo.Offset{
		topic: {partition: kgo.NewOffset().At(offset)},
	}))
	cl, err := kgo.NewClient(opts...)
	if err != nil {
		return nil, err
	}
	defer cl.Close()

	fetches := cl.PollRecords(ctx, 1)
	if err := fetches.Err(); err != nil {
		return nil, err
	}
	recs := fetches.Records()
	if len(recs) == 0 {
		return nil, errors.New("the broker returned no record")
	}
	return recs[0], nil
}

// compareRecords compares the claim's records with the broker's: a topic
// recreated and refilled past the claim still has records at its offsets, but
// not these ones. It reports whether the anchor, which proves the topic, is
// still there with the timestamp it had. Each distinct offset is fetched once.
func (v verifier) compareRecords(ctx context.Context, c claim, haveID bool, start, end int64) (anchored bool, err error) {
	topic, part := c.topic, c.partition
	fetched := map[int64]*kgo.Record{}
	compare := func(offset, ts int64, what string) (matched bool, err error) {
		if ts == 0 || offset < start {
			return false, nil
		}
		rec, ok := fetched[offset]
		if !ok {
			if rec, err = v.recordAt(ctx, topic, part, offset); err != nil {
				return false, unverifiable(topic, "reading the "+what, err)
			}
			fetched[offset] = rec
		}
		// A compacted-away record answers with the next one; only a record at
		// the exact offset can be compared.
		if rec.Offset != offset {
			return false, nil
		}
		// guard: source-record-timestamp tests=^(TestPreflight_TopicRecreatedRefilledNoTopicID|TestSource_Integration_ExternalState/topic_recreated_refilled|TestSource_Integration_ExternalState_Anchor)
		if rec.Timestamp.UnixMilli() != ts {
			return false, recreated(topic, c, fmt.Sprintf("the record at offset %d has timestamp %d, the record that was read had timestamp %d", offset, rec.Timestamp.UnixMilli(), ts))
		}
		return true, nil
	}
	if !haveID {
		if _, err := compare(c.offset, c.timestamp, "record at the stored position"); err != nil {
			return false, err
		}
	}
	if c.anchor.Timestamp == 0 {
		return false, nil
	}
	// guard: source-anchor tests=^(TestPreflight_AnchorOfRecreatedTopic|TestSource_Integration_ExternalState_Anchor|TestStateMonitor_RecreatedWhileRunningThenRestart)
	if c.anchor.Offset >= end {
		return false, recreated(topic, c, fmt.Sprintf("partition ends at offset %d, below the verified record's offset %d", end, c.anchor.Offset))
	}
	return compare(c.anchor.Offset, c.anchor.Timestamp, "verified record")
}
