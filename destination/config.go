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

package destination

import (
	"context"
	"errors"
	"fmt"
	"regexp"
	"strconv"
	"strings"
	"text/template"
	"text/template/parse"
	"time"

	"github.com/Masterminds/sprig/v3"
	"github.com/conduitio/conduit-commons/opencdc"
	"github.com/conduitio/conduit-connector-kafka/common"
	sdk "github.com/conduitio/conduit-connector-sdk"
	"github.com/twmb/franz-go/pkg/kgo"
)

var (
	topicRegex     = regexp.MustCompile(`^[a-zA-Z0-9._\-]+$`)
	maxTopicLength = 249
)

// defaultRecordFormat is the SDK's default sdk.record.format. Mirror mode
// bypasses the format, so a value other than this is rejected (see the mirror
// design, "Key and value rules").
const defaultRecordFormat = "opencdc/json"

type Config struct {
	sdk.DefaultDestinationMiddleware
	common.Config

	// Topic is the Kafka topic. It can contain a [Go template](https://pkg.go.dev/text/template)
	// that will be executed for each record to determine the topic. By default,
	// the topic is the value of the `opencdc.collection` metadata field.
	Topic string `json:"topic" default:"{{ index .Metadata \"opencdc.collection\" }}"`
	// Acks defines the number of acknowledges from partition replicas required
	// before receiving a response to a produce request.
	// None = fire and forget, one = wait for the leader to acknowledge the
	// writes, all = wait for the full ISR to acknowledge the writes.
	Acks string `json:"acks" default:"all" validate:"inclusion=none|one|all"`
	// DeliveryTimeout for write operation performed by the Writer.
	DeliveryTimeout time.Duration `json:"deliveryTimeout"`
	// Compression set the compression codec to be used to compress messages.
	Compression string `json:"compression" default:"snappy" validate:"inclusion=none|gzip|snappy|lz4|zstd"`
	// BatchBytes limits the maximum size of a request in bytes before being
	// sent to a partition. This mirrors Kafka's max.message.bytes.
	BatchBytes int32 `json:"batchBytes" default:"1000012"`

	// Mirror enables Kafka-to-Kafka mirror mode: it writes the record's key,
	// value, headers, timestamp and partition to Kafka verbatim from the mirror
	// metadata the source emits when its emitMirrorMetadata option is on. It
	// requires acks=all, rejects deliveryTimeout > 0 and a user-set
	// sdk.record.format, and disables topic auto-creation. See the kafka mirror
	// passthrough design in ConduitIO/conduit.
	Mirror bool `json:"mirror"`
	// AllowLossyHeaders, valid only with mirror, writes headers rebuilt from
	// kafka.header.<k> entries when kafka.headers is absent (repeated keys
	// collapsed, order undefined). Without it, mirror mode fails a record whose
	// kafka.headers is missing.
	AllowLossyHeaders bool `json:"allowLossyHeaders"`
	// ProduceTimeout is a connector-side bound on a Write in mirror mode,
	// because deliveryTimeout must stay unset there. Minimum 30s, maximum 1h.
	ProduceTimeout time.Duration `json:"produceTimeout" default:"2m"`
	// AllowUncheckedTopicConfig, valid only with mirror, skips every
	// destination topic configuration check (timestamp type, timestamp bounds,
	// retention) when the connector is not allowed to read the topic
	// configuration. Without it, mirror mode refuses to run on a topic whose
	// configuration it cannot read, because a retention shorter than the age of
	// a mirrored record makes the broker delete the record right after
	// acknowledging it. Setting it asserts that retention.ms,
	// message.timestamp.type and the timestamp bounds of every destination
	// topic are compatible with the age of the records being mirrored.
	AllowUncheckedTopicConfig bool `json:"allowUncheckedTopicConfig"`
	// AllowUnverifiableRecreation, valid only with mirror, lets mirror mode run
	// on a destination topic for which the broker reports no topic ID (a
	// broker without Metadata v10, for example Redpanda v25.1.5). Without it,
	// Open refuses with KAFKA_MIRROR_RECREATION_UNVERIFIABLE, because a topic
	// dropped and created again while the pipeline runs, then refilled by
	// another producer, cannot be told apart from the original, and the
	// records mirrored before are lost with no error. With it, a recreate that
	// only this pipeline refills is still detected (best effort, from the
	// offsets it saw confirmed), and a warning is logged at start. Setting it
	// asserts that nothing else drops, recreates and writes to the destination
	// topic while the pipeline runs.
	AllowUnverifiableRecreation bool `json:"allowUnverifiableRecreation"`
	// TopicConfigRefreshInterval is how often the cached destination topic
	// configuration is read again in mirror mode. Minimum 10s. A configuration
	// change (an operator lowers retention.ms) is picked up within this
	// interval; records produced in between are not re-checked.
	TopicConfigRefreshInterval time.Duration `json:"topicConfigRefreshInterval" default:"5m"`
	// MaxMessageBytesOverride, when non-zero, replaces the destination topic's
	// max.message.bytes in the record size checks. The default check estimates
	// the uncompressed size, which is conservative because the broker applies
	// the limit after compression; raise this when your data compresses well
	// and let the broker be the judge.
	MaxMessageBytesOverride int32 `json:"maxMessageBytesOverride" validate:"gt=-1"`

	// RecoveryBound is set by Conduit, never by the user: the value of the
	// engine setting pipelines.error-recovery.max-same-record-retries for the
	// pipeline this connector runs in. Mirror mode refuses to open unless it is
	// at least 1, because with the engine default (-1, unbounded) a produce
	// error makes the pipeline re-read and re-produce the same batch without
	// end, appending duplicates after the rejected record on every pass. A
	// Conduit that predates the setting does not provide it, which counts as
	// unbounded.
	RecoveryBound string `json:"conduit.pipeline.maxSameRecordRetries"`

	// MessagesCapability declares that this destination reads message plans
	// (records marked kafka.messages.version, written by debezium.encode). It
	// is a capability marker, not a setting: the engine reads its declared
	// default to decide whether a pipeline-level debezium.encode may feed this
	// destination, so it can only be set to that default.
	MessagesCapability string `json:"conduit.capability.messages.version" default:"1" validate:"inclusion=1"`

	// useKafkaConnectKeyFormat defines if the produced key in a kafka message
	// should be in the kafka connect format (i.e. JSON with schema).
	useKafkaConnectKeyFormat bool
}

type TopicFn func(opencdc.Record) (string, error)

func (c *Config) WithKafkaConnectKeyFormat() {
	c.useKafkaConnectKeyFormat = true
}

// Values of the acks setting.
const (
	acksNone = "none"
	acksOne  = "one"
	acksAll  = "all"
)

// Produce timeout bounds for mirror mode (see the mirror design, Decision 3).
const (
	minProduceTimeout = 30 * time.Second
	maxProduceTimeout = time.Hour
)

// minTopicConfigRefreshInterval is the lower bound of topicConfigRefreshInterval.
const minTopicConfigRefreshInterval = 10 * time.Second

func (c *Config) RequiredAcks() kgo.Acks {
	switch c.Acks {
	case acksNone:
		return kgo.NoAck()
	case acksOne:
		return kgo.LeaderAck()
	case acksAll:
		return kgo.AllISRAcks()
	default:
		// it shouldn't be possible to get here because of the config validation
		return kgo.AllISRAcks()
	}
}

func (c *Config) CompressionCodecs() []kgo.CompressionCodec {
	switch c.Compression {
	case "none":
		return []kgo.CompressionCodec{kgo.NoCompression()}
	case "gzip":
		return []kgo.CompressionCodec{kgo.GzipCompression(), kgo.NoCompression()}
	case "snappy":
		return []kgo.CompressionCodec{kgo.SnappyCompression(), kgo.NoCompression()}
	case "lz4":
		return []kgo.CompressionCodec{kgo.Lz4Compression(), kgo.NoCompression()}
	case "zstd":
		return []kgo.CompressionCodec{kgo.ZstdCompression(), kgo.NoCompression()}
	default:
		// it shouldn't be possible to get here because of the config validation
		return []kgo.CompressionCodec{kgo.SnappyCompression(), kgo.NoCompression()}
	}
}

// Validate executes manual validations beyond what is defined in struct tags.
func (c *Config) Validate(ctx context.Context) error {
	var multierr []error

	err := c.Config.Validate(ctx)
	if err != nil {
		multierr = append(multierr, err)
	}

	_, _, err = c.ParseTopic()
	if err != nil {
		multierr = append(multierr, err)
	}

	if c.RecordFormat != nil && *c.RecordFormat != "" {
		recordFormatType, _, _ := strings.Cut(*c.RecordFormat, "/")
		if recordFormatType == (sdk.DebeziumConverter{}.Name()) {
			c.WithKafkaConnectKeyFormat()
		}
	}

	multierr = append(multierr, c.validateMirror()...)

	return errors.Join(multierr...)
}

// validateMirror checks the rules the mirror mode couples to the options it
// replaces (see the mirror design). All errors name the option to change.
func (c *Config) validateMirror() []error {
	if !c.Mirror {
		var errs []error
		if c.AllowLossyHeaders {
			errs = append(errs, fmt.Errorf("allowLossyHeaders requires mirror=true"))
		}
		if c.AllowUncheckedTopicConfig {
			errs = append(errs, fmt.Errorf("%w: allowUncheckedTopicConfig requires mirror=true",
				ErrCodeAllowUncheckedNeedsMirror))
		}
		if c.AllowUnverifiableRecreation {
			errs = append(errs, fmt.Errorf("%w: allowUnverifiableRecreation requires mirror=true",
				ErrCodeAllowUnverifiableNeedsMirror))
		}
		return errs
	}

	var errs []error
	if c.Acks != acksAll {
		errs = append(errs, fmt.Errorf(
			"%w: mirror requires acks=all (idempotent writes); got %q",
			ErrCodeMirrorAcks, c.Acks,
		))
	}
	if c.DeliveryTimeout > 0 {
		errs = append(errs, fmt.Errorf(
			"%w: mirror rejects deliveryTimeout > 0 because franz-go measures it from the record timestamp; use produceTimeout",
			ErrCodeDeliveryTimeoutWithTS,
		))
	}
	if c.RecordFormat != nil && *c.RecordFormat != defaultRecordFormat {
		errs = append(errs, fmt.Errorf(
			"%w: mirror bypasses sdk.record.format; unset it or set it to %q",
			ErrCodeMirrorFormatSet, defaultRecordFormat,
		))
	}
	if c.RecordFormatOptions != "" {
		errs = append(errs, fmt.Errorf(
			"%w: mirror bypasses sdk.record.format.options; unset it",
			ErrCodeMirrorFormatSet,
		))
	}
	if c.ProduceTimeout < minProduceTimeout || c.ProduceTimeout > maxProduceTimeout {
		errs = append(errs, fmt.Errorf(
			"%w: produceTimeout must be between %s and %s; got %s",
			ErrCodeProduceTimeoutOutOfRange, minProduceTimeout, maxProduceTimeout, c.ProduceTimeout,
		))
	}
	if c.TopicConfigRefreshInterval < minTopicConfigRefreshInterval {
		errs = append(errs, fmt.Errorf(
			"%w: topicConfigRefreshInterval must be at least %s; got %s",
			ErrCodeRefreshIntervalOutOfRange, minTopicConfigRefreshInterval, c.TopicConfigRefreshInterval,
		))
	}
	return errs
}

// ParseTopic returns either a static topic or a function that determines the
// topic for each record individually. If the topic is neither static nor a
// template, an error is returned.
func (c *Config) ParseTopic() (topic string, f TopicFn, err error) {
	if topicRegex.MatchString(c.Topic) {
		// The topic is static, check length.
		if len(c.Topic) > maxTopicLength {
			return "", nil, fmt.Errorf("topic is too long, maximum length is %d", maxTopicLength)
		}
		return c.Topic, nil, nil
	}

	// The topic must be a template, check if it contains at least one action {{ }},
	// to prevent allowing invalid static topic names.
	if !strings.Contains(c.Topic, "{{") || !strings.Contains(c.Topic, "}}") {
		return "", nil, fmt.Errorf("topic is neither a valid static Kafka topic nor a valid Go template")
	}

	// Try to parse the topic
	t, err := template.New("topic").Funcs(sprig.FuncMap()).Parse(c.Topic)
	if err != nil {
		// The topic is not a valid Go template.
		return "", nil, fmt.Errorf("topic is neither a valid static Kafka topic nor a valid Go template: %w", err)
	}

	// Fast path: the default topic (and any {{ index .Metadata "key" }} route)
	// is a single map read. Executing a text/template per record for that costs
	// roughly as much as the whole record→message conversion (see
	// BenchmarkPrepareRecordTemplate), so resolve it directly and keep the
	// general template execution for templates that actually need it.
	if key, ok := simpleMetadataIndex(c.Topic); ok {
		return "", metadataTopicFn(key), nil
	}

	// The topic is a valid template, return TopicFn.
	var sb strings.Builder
	return "", func(r opencdc.Record) (string, error) {
		sb.Reset()
		if err := t.Execute(&sb, r); err != nil {
			return "", fmt.Errorf("failed to execute topic template: %w", err)
		}
		topic := sb.String()
		if topic == "" {
			var key []byte
			if r.Key != nil {
				key = r.Key.Bytes()
			}
			return "", fmt.Errorf(
				"topic not found on record (key hash %s) using template %s",
				keyHash(key), c.Topic,
			)
		}

		return topic, nil
	}, nil
}

// metadataTopicFn returns a TopicFn that reads the topic straight from the
// record metadata, mirroring what {{ index .Metadata "key" }} renders to (a
// missing or empty key yields an empty topic and therefore an error).
func metadataTopicFn(key string) TopicFn {
	return func(r opencdc.Record) (string, error) {
		topic := r.Metadata[key]
		if topic == "" {
			return "", fmt.Errorf("topic not found on record: metadata key %q is not set or empty", key)
		}
		return topic, nil
	}
}

// simpleMetadataIndex reports whether src is exactly one template action of the
// form {{ index .Metadata "key" }} or {{ index $.Metadata "key" }}, and returns
// the constant key. Such a template is just a map read, so the fast path above
// avoids per-record text/template execution. Any other shape returns ok=false
// and is handled by the general template execution path.
func simpleMetadataIndex(src string) (string, bool) {
	// Only the index builtin is needed to parse the simple shape; parse.Parse
	// reports an error for any other function, which falls through to the
	// general path.
	trees, err := parse.Parse("topic", src, "{{", "}}", map[string]any{"index": builtinIndex})
	if err != nil {
		return "", false
	}
	tree := trees["topic"]
	if tree == nil || len(tree.Root.Nodes) != 1 {
		return "", false
	}

	action, ok := tree.Root.Nodes[0].(*parse.ActionNode)
	if !ok || len(action.Pipe.Decl) != 0 || len(action.Pipe.Cmds) != 1 {
		return "", false
	}

	cmd := action.Pipe.Cmds[0]
	if len(cmd.Args) != 3 {
		return "", false
	}
	id, ok := cmd.Args[0].(*parse.IdentifierNode)
	if !ok || id.Ident != "index" {
		return "", false
	}

	// The indexed value must be .Metadata (or the equivalent $.Metadata), so
	// the template is a metadata lookup rather than some other expression.
	switch obj := cmd.Args[1].(type) {
	case *parse.FieldNode:
		if len(obj.Ident) != 1 || obj.Ident[0] != "Metadata" {
			return "", false
		}
	case *parse.VariableNode:
		if len(obj.Ident) != 2 || obj.Ident[0] != "$" || obj.Ident[1] != "Metadata" {
			return "", false
		}
	default:
		return "", false
	}

	key, ok := cmd.Args[2].(*parse.StringNode)
	if !ok {
		return "", false
	}
	return key.Text, true
}

// builtinIndex is a placeholder for the index builtin, needed only so
// parse.Parse recognizes the "index" identifier in the simple shape check.
func builtinIndex() {}

// recoveryBoundKey is the engine setting the reserved connector setting
// mirrors (see Config.RecoveryBound).
const recoveryBoundKey = "pipelines.error-recovery.max-same-record-retries"

// CheckRecoveryBound refuses a mirror pipeline whose recovery loop is not
// bounded. The engine tells the connector its effective
// pipelines.error-recovery.max-same-record-retries; anything below 1, absent,
// or not a number counts as unbounded, so an engine that predates the setting
// fails closed.
func (c *Config) CheckRecoveryBound() error {
	v := strings.TrimSpace(c.RecoveryBound)
	if v != "" {
		if n, err := strconv.Atoi(v); err == nil && n >= 1 {
			return nil
		}
	}
	seen := "not provided by Conduit (an engine that predates the setting)"
	if v != "" {
		seen = fmt.Sprintf("%q", v)
	}
	return fmt.Errorf(
		"%w: mirror needs a bounded recovery loop, but %s is %s (config path: %s). "+
			"Without a bound a produce error makes the pipeline re-read and re-produce the same batch without end, "+
			"adding duplicates after the rejected record on every pass. Set %s to a value of 1 or more "+
			"(10 is a reasonable start) in Conduit's configuration, and use a Conduit version that passes it to connectors",
		ErrCodeMirrorRecoveryUnbounded, recoveryBoundKey, seen, "conduit.pipeline.maxSameRecordRetries", recoveryBoundKey,
	)
}
