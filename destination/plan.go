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
	"encoding/base64"
	"errors"
	"fmt"
	"strings"

	"github.com/conduitio/conduit-commons/opencdc"
	"github.com/goccy/go-json"
	"github.com/twmb/franz-go/pkg/kgo"
)

// Message plans (Debezium-compatible output, ConduitIO/conduit design
// docs/design-documents/20261012-debezium-compatible-output.md).
//
// A record whose metadata carries kafka.messages.version is not one Kafka
// message but a plan: Payload.After holds a framed list of the messages to
// produce for it (topic, key, value, headers), written by the debezium.encode
// processor. The destination produces every message of the plan and acks the
// record only when all of them were confirmed (invariant 1); a crash replays
// the whole plan (invariant 3, at-least-once).

const (
	// MetaMessagesVersion marks a record whose Payload.After is a plan frame,
	// and holds the frame version.
	MetaMessagesVersion = "kafka.messages.version"
	// SupportedPlanVersion is the only frame version this destination reads.
	SupportedPlanVersion = 1
	// CapabilityMessagesVersionParam is the connector parameter whose declared
	// default tells the engine this destination reads plans of at least that
	// frame version (the v0.23 carrier of the capability; a protocol field
	// replaces it later). The parameter can only be set to its default, so it
	// cannot be used to claim a capability the connector lacks.
	CapabilityMessagesVersionParam = "conduit.capability.messages.version"
)

// Metadata keys the Postgres source's Debezium mode always sets.
const (
	metaDebeziumTopic      = "debezium.topic"
	metaDebeziumOp         = "debezium.op"
	metaDebeziumDescriptor = "debezium.descriptor"
)

// maxPlanMessages bounds the messages one plan may hold. Debezium emits at most
// three for a WAL change; a larger frame is malformed or hostile, and each
// message is held in memory until the plan is confirmed.
const maxPlanMessages = 64

type planFrame struct {
	Version  int                `json:"version"`
	Messages []planFrameMessage `json:"messages"`
}

type planFrameMessage struct {
	Topic   string            `json:"topic"`
	Key     *string           `json:"key"`
	Value   *string           `json:"value"`
	Headers []planFrameHeader `json:"headers"`
}

type planFrameHeader struct {
	Key   string  `json:"key"`
	Value *string `json:"value"`
}

// isPlan reports whether r carries a plan marker.
func isPlan(r opencdc.Record) bool {
	_, ok := r.Metadata[MetaMessagesVersion]
	return ok
}

// isUnencodedDebezium reports whether r came from the Postgres source's
// Debezium mode but never went through debezium.encode. The three keys are the
// ones the source always sets, so a direct lookup replaces a scan of every
// metadata entry on the hot path.
func isUnencodedDebezium(r opencdc.Record) bool {
	if isPlan(r) {
		return false
	}
	for _, k := range [...]string{metaDebeziumTopic, metaDebeziumOp, metaDebeziumDescriptor} {
		if _, ok := r.Metadata[k]; ok {
			return true
		}
	}
	return false
}

// parsePlan decodes and validates the plan of a record. It never repairs: an
// unknown version, a malformed frame, an invalid topic or bad base64 fails with
// ErrCodePlanInvalid, and the record is not produced.
func parsePlan(r opencdc.Record) ([]*kgo.Record, error) {
	if v := r.Metadata[MetaMessagesVersion]; v != fmt.Sprint(SupportedPlanVersion) {
		return nil, fmt.Errorf("%w: %s is %q, this destination reads version %d",
			ErrCodePlanInvalid, MetaMessagesVersion, v, SupportedPlanVersion)
	}
	if r.Payload.After == nil {
		return nil, fmt.Errorf("%w: the record has no plan in its payload", ErrCodePlanInvalid)
	}
	var f planFrame
	dec := json.NewDecoder(strings.NewReader(string(r.Payload.After.Bytes())))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&f); err != nil {
		return nil, fmt.Errorf("%w: the frame is not valid JSON of the plan shape (%s)", ErrCodePlanInvalid, jsonErrorKind(err))
	}
	if f.Version != SupportedPlanVersion {
		return nil, fmt.Errorf("%w: frame version %d, this destination reads version %d",
			ErrCodePlanInvalid, f.Version, SupportedPlanVersion)
	}
	if len(f.Messages) == 0 || len(f.Messages) > maxPlanMessages {
		return nil, fmt.Errorf("%w: a plan holds 1 to %d messages, got %d", ErrCodePlanInvalid, maxPlanMessages, len(f.Messages))
	}

	out := make([]*kgo.Record, len(f.Messages))
	for i, m := range f.Messages {
		rec, err := m.toRecord()
		if err != nil {
			return nil, fmt.Errorf("%w: message %d: %w", ErrCodePlanInvalid, i, err)
		}
		out[i] = rec
	}
	return out, nil
}

// jsonErrorKind reports what kind of decoding error err is without echoing its
// text, which can quote record bytes.
func jsonErrorKind(err error) string {
	var syn *json.SyntaxError
	var typ *json.UnmarshalTypeError
	switch {
	case errors.As(err, &syn):
		return "syntax error"
	case errors.As(err, &typ):
		return "wrong field type"
	default:
		return "unknown field or malformed input"
	}
}

func (m planFrameMessage) toRecord() (*kgo.Record, error) {
	if !topicRegex.MatchString(m.Topic) || len(m.Topic) > maxTopicLength || m.Topic == "." || m.Topic == ".." {
		return nil, fmt.Errorf("topic is not a valid Kafka topic name (%d bytes)", len(m.Topic))
	}
	key, err := decodeNullable(m.Key)
	if err != nil {
		return nil, fmt.Errorf("key: %w", err)
	}
	value, err := decodeNullable(m.Value)
	if err != nil {
		return nil, fmt.Errorf("value: %w", err)
	}
	rec := &kgo.Record{Topic: m.Topic, Key: key, Value: value}
	for j, h := range m.Headers {
		if h.Key == "" {
			return nil, fmt.Errorf("header %d has an empty key", j)
		}
		hv, err := decodeNullable(h.Value)
		if err != nil {
			return nil, fmt.Errorf("header %d value: %w", j, err)
		}
		rec.Headers = append(rec.Headers, kgo.RecordHeader{Key: h.Key, Value: hv})
	}
	return rec, nil
}

var errNotBase64 = errors.New("not valid base64")

// decodeNullable decodes a base64 string, keeping JSON null distinct from the
// empty string: nil is a null Kafka key or value (a tombstone), a non-nil empty
// slice is empty bytes. The two differ for partitioning and compaction.
func decodeNullable(s *string) ([]byte, error) {
	if s == nil {
		return nil, nil
	}
	b, err := base64.StdEncoding.DecodeString(*s)
	if err != nil {
		return nil, errNotBase64
	}
	if b == nil {
		b = []byte{}
	}
	return b, nil
}

// maxMessageWireBound is an upper bound of the bytes franz-go counts for one
// record alone in a record batch: the batch overhead, the record's length
// prefix and fixed fields with every varint at its widest, the key, value and
// headers. franz-go refuses a record whose real count exceeds
// ProducerBatchMaxBytes (kerr.MessageTooLarge) and counts more for message set
// v1, so a message under this bound is never refused for size. The bound runs
// a few dozen bytes above the real count: a message in that window is refused
// up front with the code, never produced.
func maxMessageWireBound(r *kgo.Record) int64 {
	const (
		batchOverhead = 4 + 8 + 4 + 4 + 1 + 4 + 2 + 4 + 8 + 8 + 8 + 2 + 4 + 4 // recordBatchOverhead in franz-go v1.22.2
		lengthPrefix  = 5                                                     // varint of the record length, at most
		recordFixed   = 1 + 10 + 5 + 5 + 5 + 5                                // attributes, timestamp delta, offset delta, key len, value len, header count
		messageSetV1  = 8                                                     // extra timestamp in the v1 message set
	)
	n := int64(batchOverhead + lengthPrefix + recordFixed + messageSetV1)
	n += int64(len(r.Key)) + int64(len(r.Value))
	for _, h := range r.Headers {
		n += 5 + int64(len(h.Key)) + 5 + int64(len(h.Value))
	}
	return n
}
