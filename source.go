// Copyright © 2022 Meroxa, Inc.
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
	"fmt"
	"time"
	"unicode/utf8"

	"github.com/conduitio/conduit-commons/lang"
	"github.com/conduitio/conduit-commons/opencdc"
	"github.com/conduitio/conduit-connector-kafka/mirror"
	"github.com/conduitio/conduit-connector-kafka/source"
	sdk "github.com/conduitio/conduit-connector-sdk"
	"github.com/google/uuid"
)

const (
	MetadataKafkaHeaderPrefix = "kafka.header."
)

const (
	// defaultBatchSize raises the batch this source hands the engine from the
	// 100 it would inherit from the SDK (sdk.batch.size, adaptive since SDK
	// v0.18.1) to 1000, for a pipeline that does not set one.
	//
	// The reason is Kafka's fetch shape rather than batching in general: one
	// franz-go fetch carries up to 1MiB per partition, which is far more than
	// 100 records at ordinary record sizes -- the kfake test in source/ gets
	// 500 records from a single poll. A cap of 100 does not make the fetch
	// smaller, it spreads one fetch over ten engine passes and leaves the
	// remainder sitting in the iterator. Conduit's BenchmarkEnginePass
	// (pkg/lifecycle-poc/funnel) measured 181ns/record at a batch of 100
	// against 154ns at 1000, so the per-pass cost still left at 100 is worth
	// about 15%. 1000 also matches commitOffsetsSize's default, so a full
	// batch is one offset commit, and Kafka Connect's comparable consumer
	// default is max.poll.records=500.
	defaultBatchSize = 1000
	// defaultBatchDelay keeps the 0 the SDK already defaults to, which is its
	// adaptive batching: block for the first record, take what is already
	// queued up to defaultBatchSize, return without waiting on a timer. It is
	// pinned rather than left to the SDK so the pair is decided in one place
	// and the generated spec states both. A fixed window would add up to its
	// delay to every read on a sparse topic for no gain, since ConsumeN
	// already returns only what the broker has delivered. A pipeline that
	// wants fixed windows sets sdk.batch.delay above 0.
	defaultBatchDelay = time.Duration(0)
)

type Source struct {
	sdk.UnimplementedSource

	consumer source.Consumer
	config   source.Config

	nonUTF8Headers nonUTF8HeaderTracker
	// mirrorHeaderTracker counts kafka.header.<k> entries omitted when
	// emitMirrorMetadata is on (see emitLegacyHeaders).
	mirrorHeaderTracker mirrorHeaderOmittedTracker
	// partitionCounts caches the partition count per topic for
	// kafka.partitions. Reads are serialized (one read goroutine calls either
	// Read or ReadN), so it needs no lock.
	partitionCounts map[string]int32
}

func NewSource() sdk.Source {
	return sdk.SourceWithMiddleware(newSource())
}

// newSource returns the source without middleware, so tests can reach it.
func newSource() *Source {
	// The SDK decodes the configured sdk.batch.* values through these
	// pointers, so every Source needs its own copies. Pointing them at shared
	// package variables would let one source's configuration overwrite
	// another's.
	batchSize := defaultBatchSize
	batchDelay := defaultBatchDelay

	return &Source{
		config: source.Config{
			DefaultSourceMiddleware: sdk.DefaultSourceMiddleware{
				SourceWithSchemaExtraction: sdk.SourceWithSchemaExtraction{
					PayloadEnabled: lang.Ptr(false),
					KeyEnabled:     lang.Ptr(false),
				},
				SourceWithBatch: sdk.SourceWithBatch{
					BatchSize:  &batchSize,
					BatchDelay: &batchDelay,
				},
			},
		},
	}
}

// Config returns the currently active configuration of the source.
func (s *Source) Config() sdk.SourceConfig {
	return &s.config
}

func (s *Source) Open(ctx context.Context, sdkPos opencdc.Position) error {
	err := s.config.TryDial(ctx)
	if err != nil {
		return fmt.Errorf("failed to dial broker: %w", err)
	}

	if sdkPos != nil {
		// update group ID in the config
		p, err := source.ParseSDKPosition(sdkPos)
		if err != nil {
			return err
		}
		if s.config.GroupID != "" && s.config.GroupID != p.GroupID {
			return fmt.Errorf("the old position contains a different consumer group ID than the connector configuration (%q vs %q), please check if the configured group ID changed since the last run", p.GroupID, s.config.GroupID)
		}
		s.config.GroupID = p.GroupID
	}
	if s.config.GroupID == "" {
		// this must be the first run of the connector, create a new group ID
		s.config.GroupID = uuid.NewString()
		sdk.Logger(ctx).Info().Str("groupId", s.config.GroupID).Msg("assigning source to new consumer group")
	}

	s.consumer, err = source.NewFranzConsumer(ctx, s.config)
	if err != nil {
		return fmt.Errorf("failed to create Kafka consumer: %w", err)
	}

	return nil
}

func (s *Source) Read(ctx context.Context) (opencdc.Record, error) {
	rec, err := s.consumer.Consume(ctx)
	if err != nil {
		return opencdc.Record{}, fmt.Errorf("failed getting a record: %w", err)
	}
	return s.buildRecord(ctx, rec), nil
}

// ReadN returns up to n records in one call. It blocks for the first record
// and then takes what the consumer has already fetched, so a sparse topic
// still returns promptly with a short batch.
//
// Without it the SDK falls back to calling Read once per record and
// reassembling batches over a channel, while the consumer already fetches from
// the broker in batches and hands them out one at a time -- the batch existed
// and was taken apart again.
//
// Ordering (invariant 4): records keep the consumer's iterator order, which is
// per-partition broker order, and that is the order the consumer's acker
// expects acks in. Ownership: every record gets its own metadata map and its
// own marshalled position, so nothing the SDK holds from an earlier batch is
// reused (see [sdk.Source.ReadN]).
func (s *Source) ReadN(ctx context.Context, n int) ([]opencdc.Record, error) {
	recs, err := s.consumer.ConsumeN(ctx, n)
	if err != nil {
		return nil, fmt.Errorf("failed getting records: %w", err)
	}

	out := make([]opencdc.Record, len(recs))
	for i, rec := range recs {
		out[i] = s.buildRecord(ctx, rec)
	}
	return out, nil
}

// buildRecord converts a fetched Kafka record into an OpenCDC record. It is
// called from the one goroutine that reads (Read or ReadN, never both at
// once), which is what lets it touch s.partitionCounts without a lock.
func (s *Source) buildRecord(ctx context.Context, rec *source.Record) opencdc.Record {
	metadata := opencdc.Metadata{}
	var encodedKeys []string // header keys whose kafka.header.<key> entry is base64
	metadata.SetCollection(rec.Topic)
	metadata.SetCreatedAt(rec.Timestamp)

	if s.config.EmitMirrorMetadata {
		// Omit the legacy kafka.header.<k> entry for every header whose key or
		// value is not valid UTF-8 (the raw bytes stay in kafka.headers), then
		// emit the lossless mirror metadata. See the kafka mirror passthrough
		// design in ConduitIO/conduit.
		encodedKeys = s.emitLegacyHeaders(ctx, metadata, rec)
		source.BuildMirrorMetadata(rec, s.partitionsFor(ctx, rec.Topic, rec.Partition), metadata)
	} else {
		for _, h := range rec.Headers {
			metadata[MetadataKafkaHeaderPrefix+h.Key] = string(h.Value)
		}
		// Invariant 6: kafka.headers is the source of truth for the headers: the
		// full ordered list, repeated keys, binary and null against empty
		// values. The kafka.header.<name> entries above are a last-value-wins
		// view kept for existing processors; alone they collapse a repeated key.
		// guard: source-emits-full-headers tests=^TestSource_BuildRecord_EmitsFullHeaders$
		if len(rec.Headers) > 0 {
			metadata[mirror.Headers] = mirror.EncodeHeaders(rec.Headers)
		}
		// Invariant 6: the entries above are emitted unchanged, never escaped
		// or replaced, including ones that are not valid UTF-8. Those are
		// reported here (issue #319); see nonUTF8HeaderTracker.
		s.nonUTF8Headers.observe(ctx, rec, metadata)
	}

	// Invariant 6: the marker records what was emitted, so a destination can tell
	// which view a processor changed instead of guessing. In every mode.
	// guard: source-emits-headers-marker tests=^TestSource_BuildRecord_EmitsFullHeaders$
	if len(rec.Headers) > 0 {
		metadata[mirror.HeadersMarker] = mirror.EncodeHeadersMarker(metadata, rec.Headers, encodedKeys)
	}

	return sdk.Util.Source.NewRecordCreate(
		source.Position{
			GroupID:   s.config.GroupID,
			Topic:     rec.Topic,
			Partition: rec.Partition,
			Offset:    rec.Offset,
		}.ToSDKPosition(),
		metadata,
		opencdc.RawData(rec.Key),
		opencdc.RawData(rec.Value),
	)
}

func (s *Source) Ack(ctx context.Context, _ opencdc.Position) error {
	return s.consumer.Ack(ctx)
}

// emitLegacyHeaders writes the kafka.header.<k> entries when emitMirrorMetadata
// is on. A header whose key is not valid UTF-8 cannot be a metadata key (so the
// record could cross a protobuf hop) and is omitted; its raw bytes stay in
// kafka.headers. A header whose value is not valid UTF-8 is emitted with the
// base64 of the value, and its key is returned: without an entry a processor
// could not delete it (a header the user removed would still be written). It
// returns those keys, which the marker lists.
func (s *Source) emitLegacyHeaders(ctx context.Context, metadata opencdc.Metadata, rec *source.Record) []string {
	last := make(map[string][]byte, len(rec.Headers))
	for _, h := range rec.Headers {
		// Last value wins, matching the default view: a repeated key is judged
		// on the value that would have won.
		last[h.Key] = h.Value
	}
	var encoded []string
	for key, value := range last {
		switch {
		case !utf8.ValidString(key):
			s.mirrorHeaderTracker.record(ctx, rec, key, false)
		case !utf8.Valid(value):
			metadata[MetadataKafkaHeaderPrefix+key] = mirror.EncodeEntryValue(value)
			encoded = append(encoded, key)
		default:
			metadata[MetadataKafkaHeaderPrefix+key] = string(value)
		}
	}
	return encoded
}

// partitionsFor returns the cached partition count for topic, refreshing it
// from the broker when it is unknown or when partition no longer fits the
// cached count. On failure it returns 0, which omits kafka.partitions (the
// destination checks the partition count itself).
func (s *Source) partitionsFor(ctx context.Context, topic string, partition int32) int32 {
	if s.partitionCounts == nil {
		s.partitionCounts = make(map[string]int32)
	}
	if cached, ok := s.partitionCounts[topic]; ok && partition < cached {
		return cached
	}
	n, err := s.consumer.PartitionCount(ctx, topic)
	if err != nil {
		sdk.Logger(ctx).Warn().Err(err).Str("topic", topic).
			Msg("failed to read partition count for kafka.partitions")
		return 0
	}
	s.partitionCounts[topic] = n
	return n
}

func (s *Source) Teardown(ctx context.Context) error {
	s.nonUTF8Headers.logTotal(ctx)
	if s.consumer != nil {
		err := s.consumer.Close(ctx)
		if err != nil {
			return fmt.Errorf("failed closing Kafka consumer: %w", err)
		}
	}
	return nil
}
