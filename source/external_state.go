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
	ErrPositionVersionUnsupported = errors.New("position format version is not supported")
)

const allowSourceResetPath = "allowSourceReset"

func newCodedError(code, configPath, msg, fix string, sentinel error) *common.CodedError {
	return common.NewCodedError(code, configPath, msg, fix, sentinel)
}

// preflightTimeout bounds the admin calls of one preflight, so a half-open
// broker connection fails Open (which Conduit retries) instead of hanging it.
const preflightTimeout = 30 * time.Second

// Baseline is what Preflight learned about the topics, to stamp into the
// positions the source emits.
type Baseline struct {
	// TopicIDs maps topic name to the broker's topic ID (base64). A topic is
	// absent when it does not exist yet or the broker reports no IDs.
	TopicIDs map[string]string
	// Resumed is the stored position when Preflight verified one, so the
	// running source's first check can start from it.
	Resumed *Position
}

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
	if pos == nil {
		meta, base := v.baseline(ctx, cfg)
		v.pinStart(ctx, cfg, meta)
		return base, nil
	}

	if inTopics(cfg.Topics, pos.Topic) {
		if err := v.verifyResume(ctx, *pos); err != nil {
			if !cfg.AllowSourceReset {
				return Baseline{}, err
			}
			sdk.Logger(ctx).Warn().Err(err).Str("option", allowSourceResetPath).
				Msg("allowSourceReset is set: continuing from the broker's current state, records may be skipped or delivered again")
		}
	}
	_, base := v.baseline(ctx, cfg)
	if inTopics(cfg.Topics, pos.Topic) {
		base.Resumed = pos
	}
	return base, nil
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
func (v verifier) verifyResume(ctx context.Context, pos Position) error {
	start, err := v.identity(ctx, claim{
		topic: pos.Topic, partition: pos.Partition, offset: pos.Offset,
		timestamp: pos.Timestamp, topicID: pos.TopicID,
	})
	if err != nil {
		return err
	}
	// guard: source-log-start tests=^(TestPreflight_PositionBelowLogStart|TestSource_Integration_ExternalState/retention_past_position)
	if next := pos.Offset + 1; start > next {
		return newCodedError(CodePositionBelowLogStart, "topics",
			fmt.Sprintf("topic %q partition %d: records %d to %d were deleted before they were read (the log now starts at %d)", pos.Topic, pos.Partition, next, start-1, start),
			fmt.Sprintf("those records are gone; if losing them is acceptable, set %s=true once, otherwise restore them from a backup of the topic", allowSourceResetPath),
			ErrPositionBelowLogStart)
	}
	return v.checkGroup(ctx, pos, start)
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
}

// identity checks that topic is still the topic the claim was made against,
// and returns the partition's first offset. It is shared by Open (the claim is
// the stored position) and by the running source (the claim is the last record
// delivered), because a topic recreated while the pipeline runs and one
// recreated while it is stopped must be caught by the same rules.
func (v verifier) identity(ctx context.Context, c claim) (start int64, err error) {
	topic, part := c.topic, c.partition
	next := c.offset + 1

	meta, err := v.adm.Metadata(ctx, topic)
	if err != nil {
		return 0, unverifiable(topic, "reading topic metadata", err)
	}
	td, ok := meta.Topics[topic]
	// guard: source-topic-missing tests=^(TestPreflight_TopicDropped|TestSource_Integration_ExternalState/topic_dropped)
	if !ok || errors.Is(td.Err, kerr.UnknownTopicOrPartition) {
		return 0, newCodedError(CodeTopicMissing, "topics",
			fmt.Sprintf("topic %q does not exist, but a record at partition %d, offset %d was read from it", topic, part, c.offset),
			fmt.Sprintf("restore the topic and its records and restart, or, if the topic was dropped on purpose, set %s=true once to start again from the broker's current state", allowSourceResetPath),
			ErrTopicMissing)
	}
	if td.Err != nil {
		return 0, unverifiable(topic, "reading topic metadata", td.Err)
	}

	haveID := c.topicID != "" && td.ID != (kadm.TopicID{})
	// guard: source-topic-id tests=^(TestPreflight_TopicRecreated$|TestSource_Integration_ExternalState/topic_recreated)
	if haveID && td.ID.String() != c.topicID {
		return 0, recreated(topic, c, fmt.Sprintf("its topic ID is now %s, the record was read from topic %s", td.ID, c.topicID))
	}
	if _, ok := td.Partitions[c.partition]; !ok {
		return 0, recreated(topic, c, fmt.Sprintf("partition %d no longer exists", part))
	}

	start, end, err := v.bounds(ctx, topic, part)
	if err != nil {
		return 0, err
	}
	// guard: source-end-offset tests=^(TestPreflight_TopicRecreatedBelowPosition|TestSource_Integration_ExternalState/topic_recreated)
	if end < next {
		return 0, recreated(topic, c, fmt.Sprintf("partition ends at offset %d, below the record's offset %d (offsets restarted)", end, c.offset))
	}

	// No topic ID to compare (Redpanda, or a position written before IDs): a
	// topic recreated and refilled past the record still has records at its
	// offset, so compare the record there with the one that was read.
	if !haveID && c.timestamp != 0 && c.offset >= start {
		rec, err := v.recordAt(ctx, topic, part, c.offset)
		if err != nil {
			return 0, unverifiable(topic, "reading the record at the stored position", err)
		}
		// A compacted-away record answers with the next one; only a record at
		// the exact offset can be compared.
		// guard: source-record-timestamp tests=^(TestPreflight_TopicRecreatedRefilledNoTopicID|TestSource_Integration_ExternalState/topic_recreated_refilled)
		if rec.Offset == c.offset && rec.Timestamp.UnixMilli() != c.timestamp {
			return 0, recreated(topic, c, fmt.Sprintf("the record at offset %d has timestamp %d, the record that was read had timestamp %d", c.offset, rec.Timestamp.UnixMilli(), c.timestamp))
		}
	}
	return start, nil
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

func (v verifier) checkGroup(ctx context.Context, pos Position, start int64) error {
	topic, part := pos.Topic, pos.Partition
	next := pos.Offset + 1

	resp, err := v.groupOffsets(ctx, pos.GroupID, topic)
	if err != nil {
		return unverifiable(topic, "fetching the consumer group's offsets", err)
	}
	or, ok := resp[topic][part]
	if ok && or.Err != nil {
		return unverifiable(topic, "fetching the consumer group's offsets", or.Err)
	}
	// guard: source-group-missing tests=^(TestPreflight_GroupDeleted|TestSource_Integration_ExternalState/group_deleted)
	if !ok || or.At < 0 {
		return newCodedError(CodeGroupOffsetsMissing, "groupID",
			fmt.Sprintf("consumer group %q has no committed offset for topic %q partition %d, but Conduit's stored position is at offset %d. The group was deleted or its offsets were removed", pos.GroupID, topic, part, pos.Offset),
			fmt.Sprintf("Conduit's position is authoritative: to resume from it, commit offset %d for the group (kafka-consumer-groups --reset-offsets --to-offset %d --topic %s:%d --execute); to start over from the broker's current state, set %s=true once", next, next, topic, part, allowSourceResetPath),
			ErrGroupOffsetsMissing)
	}
	// guard: source-group-ahead tests=^(TestPreflight_GroupResetForward|TestSource_Integration_ExternalState/group_reset_forward)
	if or.At > next {
		return newCodedError(CodeGroupOffsetAhead, "groupID",
			fmt.Sprintf("consumer group %q has committed offset %d for topic %q partition %d, ahead of Conduit's stored position (offset %d, next %d). Resuming would skip records %d to %d, which Conduit never saw acknowledged", pos.GroupID, or.At, topic, part, pos.Offset, next, next, or.At-1),
			fmt.Sprintf("Conduit's position is authoritative: commit offset %d for the group (kafka-consumer-groups --reset-offsets --to-offset %d --topic %s:%d --execute), or, if the move was intended, set %s=true once", next, next, topic, part, allowSourceResetPath),
			ErrGroupOffsetAhead)
	}
	// A committed offset below the log start is out of range: the consumer
	// would apply its reset policy, which skips to the end by default.
	// guard: source-group-below-log-start tests=^(TestPreflight_GroupOffsetBelowLogStart|TestSource_Integration_ExternalState/retention_past_position)
	if or.At < start {
		return newCodedError(CodePositionBelowLogStart, "groupID",
			fmt.Sprintf("consumer group %q has committed offset %d for topic %q partition %d, below the log start offset %d: the records in between were deleted before they were read", pos.GroupID, or.At, topic, part, start),
			fmt.Sprintf("those records are gone; if losing them is acceptable, set %s=true once", allowSourceResetPath),
			ErrPositionBelowLogStart)
	}
	return nil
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

// pinStart commits the starting offset for every partition of the configured
// topics that has no committed offset in the group, so a restart never has to
// rely on the consumer's reset policy to find where it began. It is not a
// guard: if it fails, the next restart refuses with
// CodeGroupOffsetsMissing, which is the safe side.
func (v verifier) pinStart(ctx context.Context, cfg Config, meta kadm.Metadata) {
	var topics []string
	for _, t := range cfg.Topics {
		if td, ok := meta.Topics[t]; ok && td.Err == nil {
			topics = append(topics, t)
		}
	}
	if len(topics) == 0 {
		return
	}
	log := sdk.Logger(ctx)

	committed, err := v.groupOffsets(ctx, cfg.GroupID, topics...)
	if err != nil {
		log.Warn().Err(err).Msg("could not read the consumer group's offsets, starting offsets are not pinned")
		return
	}
	var listed kadm.ListedOffsets
	if cfg.ReadFromBeginning {
		listed, err = v.adm.ListStartOffsets(ctx, topics...)
	} else {
		listed, err = v.adm.ListEndOffsets(ctx, topics...)
	}
	if err != nil {
		log.Warn().Err(err).Msg("could not list offsets, starting offsets are not pinned")
		return
	}

	pin := kadm.Offsets{}
	listed.Each(func(lo kadm.ListedOffset) {
		if lo.Err != nil {
			return
		}
		if or, ok := committed[lo.Topic][lo.Partition]; ok && (or.Err != nil || or.At >= 0) {
			return
		}
		pin.Add(kadm.Offset{Topic: lo.Topic, Partition: lo.Partition, At: lo.Offset, LeaderEpoch: -1})
	})
	if len(pin) == 0 {
		return
	}
	res, err := v.adm.CommitOffsets(ctx, cfg.GroupID, pin)
	if err == nil {
		err = res.Error()
	}
	if err != nil {
		log.Warn().Err(err).Msg("could not commit the starting offsets, they are not pinned")
	}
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
