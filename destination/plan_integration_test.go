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
	"os"
	"strings"
	"testing"

	"github.com/conduitio/conduit-commons/opencdc"
	"github.com/conduitio/conduit-connector-kafka/test"
	"github.com/google/uuid"
	"github.com/matryer/is"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
	"gopkg.in/yaml.v3"
)

// The tests in this file run against a real Kafka broker (make test-kafka, or
// KAFKA_TEST_SERVERS=host:port go test ./destination).

type planMsg struct {
	topic   string
	key     *string
	value   *string
	headers [][2]*string // key, value (value nil: a header with no value)
}

func planFrameJSON(msgs ...planMsg) string {
	var parts []string
	for _, m := range msgs {
		q := func(s *string) string {
			if s == nil {
				return "null"
			}
			return fmt.Sprintf("%q", *s)
		}
		var hs []string
		for _, h := range m.headers {
			hs = append(hs, fmt.Sprintf(`{"key":%q,"value":%s}`, *h[0], q(h[1])))
		}
		parts = append(parts, fmt.Sprintf(`{"topic":%q,"key":%s,"value":%s,"headers":[%s]}`, m.topic, q(m.key), q(m.value), strings.Join(hs, ",")))
	}
	return `{"version":1,"messages":[` + strings.Join(parts, ",") + `]}`
}

func newPlanProducer(t *testing.T, extra map[string]string) *FranzProducer {
	t.Helper()
	is := is.New(t)
	m := map[string]string{"servers": test.Servers(), "topic": "unused-default", "batchBytes": "1000012", "acks": "all"}
	for k, v := range extra {
		m[k] = v
	}
	cfg := test.ParseConfigMap[Config](t, m)
	cfg.Config = test.ConfigWithIntegrationTestOptions(cfg.Config)
	p, err := NewFranzProducer(t.Context(), cfg)
	is.NoErr(err)
	t.Cleanup(func() { _ = p.Close(context.Background()) })
	return p
}

func createPlanTopics(t *testing.T, topics map[string]map[string]*string) {
	t.Helper()
	is := is.New(t)
	cl, err := kgo.NewClient(kgo.SeedBrokers(test.ServerList()...))
	is.NoErr(err)
	adm := kadm.NewClient(cl)
	for topic, cfg := range topics {
		resp, err := adm.CreateTopic(t.Context(), 1, 1, cfg, topic)
		is.NoErr(err)
		is.NoErr(resp.Err)
	}
	t.Cleanup(func() {
		names := make([]string, 0, len(topics))
		for n := range topics {
			names = append(names, n)
		}
		_, _ = adm.DeleteTopics(context.Background(), names...)
		cl.Close()
	})
}

// endOffset returns the number of records in a single-partition topic.
func endOffset(t *testing.T, topic string) int64 {
	t.Helper()
	is := is.New(t)
	cl, err := kgo.NewClient(kgo.SeedBrokers(test.ServerList()...))
	is.NoErr(err)
	defer cl.Close()
	offs, err := kadm.NewClient(cl).ListEndOffsets(t.Context(), topic)
	is.NoErr(err)
	var n int64
	offs.Each(func(o kadm.ListedOffset) { n += o.Offset })
	return n
}

func sp(s string) *string { return &s }

// TestProducePlans_ProducesEveryMessageWithBytesIntact: a primary-key change is
// a delete and a tombstone for the old key and a create for the new key, with
// headers, a null key somewhere and a tombstone value. Each message must land
// on its topic with exactly the bytes and nullness the plan says, and the
// record is acked only after all three.
func TestProducePlans_ProducesEveryMessageWithBytesIntact(t *testing.T) {
	is := is.New(t)
	id := uuid.NewString()
	topicA, topicB := "plan-a-"+id, "plan-b-"+id
	createPlanTopics(t, map[string]map[string]*string{topicA: nil, topicB: nil})
	p := newPlanProducer(t, nil)

	b := func(s string) *string { v := base64Of(s); return &v }
	hdr := func(k string, v *string) [2]*string { return [2]*string{sp(k), v} }
	frame := planFrameJSON(
		planMsg{topic: topicA, key: b("old-key"), value: b("delete-event"), headers: [][2]*string{hdr("__debezium.newkey", b(`{"id":2}`))}},
		planMsg{topic: topicA, key: b("old-key"), value: nil, headers: [][2]*string{hdr("__debezium.newkey", b(`{"id":2}`))}},
		planMsg{topic: topicB, key: nil, value: b("create-event"), headers: [][2]*string{hdr("__debezium.oldkey", b(`{"id":1}`)), hdr("empty", nil)}},
	)
	n, err := p.Produce(t.Context(), []opencdc.Record{planRecord(frame)})
	is.NoErr(err)
	is.Equal(n, 1)

	gotA := test.Consume(t, test.ServerList(), topicA, 2)
	is.Equal(string(gotA[0].Key), "old-key")
	is.Equal(string(gotA[0].Value), "delete-event")
	is.Equal(len(gotA[0].Headers), 1)
	is.Equal(gotA[0].Headers[0].Key, "__debezium.newkey")
	is.Equal(string(gotA[0].Headers[0].Value), `{"id":2}`)
	// the tombstone follows the delete in the same partition, with a null value
	is.Equal(string(gotA[1].Key), "old-key")
	is.True(gotA[1].Value == nil)
	is.Equal(gotA[1].Offset, gotA[0].Offset+1)

	gotB := test.Consume(t, test.ServerList(), topicB, 1)
	is.True(gotB[0].Key == nil) // a null key stays null
	is.Equal(string(gotB[0].Value), "create-event")
	is.Equal(len(gotB[0].Headers), 2)
	is.Equal(gotB[0].Headers[0].Key, "__debezium.oldkey")
	is.Equal(gotB[0].Headers[1].Key, "empty")
	is.True(len(gotB[0].Headers[1].Value) == 0)
}

func base64Of(s string) string { return *b64(s) }

// TestProducePlans_BatchOrderAndMixedRecords: a batch of plans and an ordinary
// record is produced in record order per partition, and all are acked.
func TestProducePlans_BatchOrderAndMixedRecords(t *testing.T) {
	is := is.New(t)
	id := uuid.NewString()
	topic, plain := "plan-batch-"+id, "plan-plain-"+id
	createPlanTopics(t, map[string]map[string]*string{topic: nil, plain: nil})
	p := newPlanProducer(t, map[string]string{"topic": plain})

	var recs []opencdc.Record
	for i := 0; i < 5; i++ {
		recs = append(recs, planRecord(planFrameJSON(
			planMsg{topic: topic, key: b64p("k"), value: b64p(fmt.Sprintf("v%d-first", i))},
			planMsg{topic: topic, key: b64p("k"), value: b64p(fmt.Sprintf("v%d-second", i))},
		)))
	}
	recs = append(recs, opencdc.Record{
		Operation: opencdc.OperationCreate,
		Key:       opencdc.RawData("pk"),
		Payload:   opencdc.Change{After: opencdc.RawData("ordinary")},
	})
	n, err := p.Produce(t.Context(), recs)
	is.NoErr(err)
	is.Equal(n, len(recs))

	got := test.Consume(t, test.ServerList(), topic, 10)
	for i := 0; i < 5; i++ {
		is.Equal(string(got[2*i].Value), fmt.Sprintf("v%d-first", i))
		is.Equal(string(got[2*i+1].Value), fmt.Sprintf("v%d-second", i))
	}
	is.Equal(endOffset(t, plain), int64(1))
}

func b64p(s string) *string { return b64(s) }

// TestProducePlans_FailedMessageFailsItsRecordNotItsNeighbours (invariant 1,
// #308 for plans): record 2 of 5 is a plan whose second message goes to a topic
// whose broker-side max.message.bytes it exceeds, after its first message was
// produced. Produce must return n == 2: records 0 and 1 are acked, record 2 (one
// of its messages is unconfirmed) and everything after it are not, whatever order
// the broker completes the promises in.
func TestProducePlans_FailedMessageFailsItsRecordNotItsNeighbours(t *testing.T) {
	is := is.New(t)
	id := uuid.NewString()
	good, small := "plan-good-"+id, "plan-small-"+id
	smallLimit := "1024"
	createPlanTopics(t, map[string]map[string]*string{good: nil, small: {"max.message.bytes": &smallLimit}})
	p := newPlanProducer(t, nil)

	big := strings.Repeat("x", 100*1024) // under batchBytes, over the topic's broker limit
	mk := func(i int, failing bool) opencdc.Record {
		second := planMsg{topic: good, key: b64p("k"), value: b64p(fmt.Sprintf("r%d-second", i))}
		if failing {
			second = planMsg{topic: small, key: b64p("k"), value: b64p(big)}
		}
		return planRecord(planFrameJSON(planMsg{topic: good, key: b64p("k"), value: b64p(fmt.Sprintf("r%d-first", i))}, second))
	}
	const bad = 2
	for attempt := 0; attempt < 10; attempt++ {
		recs := []opencdc.Record{mk(0, false), mk(1, false), mk(bad, true), mk(3, false), mk(4, false)}
		n, err := p.Produce(t.Context(), recs)
		is.True(err != nil)
		is.Equal(n, bad)
		is.True(strings.Contains(err.Error(), fmt.Sprintf("failed to produce record %d:", bad)))
	}
}

func TestProducePlans_RequiresAcksAll(t *testing.T) {
	is := is.New(t)
	topic := "plan-acks-" + uuid.NewString()
	createPlanTopics(t, map[string]map[string]*string{topic: nil})
	p := newPlanProducer(t, map[string]string{"acks": "one"})

	rec := planRecord(planFrameJSON(planMsg{topic: topic, key: b64p("k"), value: b64p("v")}))
	n, err := p.Produce(t.Context(), []opencdc.Record{rec})
	is.True(err != nil)
	is.Equal(n, 0)
	is.True(errors.Is(err, ErrCodeAcksRequired))
	is.Equal(endOffset(t, topic), int64(0)) // nothing was produced out of order
}

// TestProducePlans_UnencodedDebeziumRecordIsRefused: a record that still carries
// debezium.* metadata (a typed record that bypassed debezium.encode) must not
// reach a topic as an ordinary message. Records before it in the batch are
// produced and acked, it and those after it are not.
func TestProducePlans_UnencodedDebeziumRecordIsRefused(t *testing.T) {
	is := is.New(t)
	id := uuid.NewString()
	topic := "plan-unenc-" + id
	createPlanTopics(t, map[string]map[string]*string{topic: nil})
	p := newPlanProducer(t, map[string]string{"topic": topic})

	ok := opencdc.Record{Key: opencdc.RawData("k"), Payload: opencdc.Change{After: opencdc.RawData("fine")}}
	typed := opencdc.Record{
		Key:      opencdc.StructuredData{"id": 1},
		Payload:  opencdc.Change{After: opencdc.StructuredData{"id": 1}},
		Metadata: opencdc.Metadata{metaDebeziumTopic: "dbz.public.t", metaDebeziumOp: "c"},
	}
	n, err := p.Produce(t.Context(), []opencdc.Record{ok, typed, ok})
	is.True(err != nil)
	is.Equal(n, 1)
	is.True(errors.Is(err, ErrCodeDebeziumRecordUnencoded))
	is.Equal(endOffset(t, topic), int64(1))

	// a single unencoded record too (the single-record fast path is not taken)
	n, err = p.Produce(t.Context(), []opencdc.Record{typed})
	is.True(err != nil)
	is.Equal(n, 0)
	is.Equal(endOffset(t, topic), int64(1))
}

// TestProducePlans_OversizedMessageProducesNothing: the up-front size check
// refuses a plan whose later message cannot fit, before the earlier message is
// produced. Without it the delete would be in the topic and its tombstone
// never would, for as long as the plan keeps failing.
func TestProducePlans_OversizedMessageProducesNothing(t *testing.T) {
	is := is.New(t)
	topic := "plan-big-" + uuid.NewString()
	createPlanTopics(t, map[string]map[string]*string{topic: nil})
	p := newPlanProducer(t, map[string]string{"batchBytes": "100000"})

	huge := strings.Repeat("y", 100_001)
	rec := planRecord(planFrameJSON(
		planMsg{topic: topic, key: b64p("k"), value: b64p("delete")},
		planMsg{topic: topic, key: b64p("k"), value: b64p(huge)},
	))
	n, err := p.Produce(t.Context(), []opencdc.Record{rec})
	is.True(err != nil)
	is.Equal(n, 0)
	is.True(errors.Is(err, ErrCodeMessageTooLarge))
	is.Equal(endOffset(t, topic), int64(0))
}

// TestProducePlans_SizeBoundIsSound pins the relation to franz-go on a real
// broker: every message the up-front bound lets through is accepted by
// franz-go, at sizes sweeping across the batchBytes boundary. The bound may
// refuse a message in a few dozen bytes of slack, never the other way round.
func TestProducePlans_SizeBoundIsSound(t *testing.T) {
	is := is.New(t)
	topic := "plan-edge-" + uuid.NewString()
	createPlanTopics(t, map[string]map[string]*string{topic: nil})
	const limit = 100000
	p := newPlanProducer(t, map[string]string{"batchBytes": fmt.Sprint(limit)})

	accepted, refused := 0, 0
	for size := limit - 300; size <= limit; size += 7 {
		rec := planRecord(planFrameJSON(planMsg{topic: topic, key: b64p("k"), value: b64p(strings.Repeat("z", size))}))
		n, err := p.Produce(t.Context(), []opencdc.Record{rec})
		switch {
		case err == nil:
			is.Equal(n, 1)
			accepted++
		case errors.Is(err, ErrCodeMessageTooLarge):
			is.Equal(n, 0)
			refused++
		default:
			t.Fatalf("size %d passed the bound but franz-go or the broker refused it: %v", size, err)
		}
	}
	is.True(accepted > 0 && refused > 0) // the sweep crossed the boundary
	is.Equal(endOffset(t, topic), int64(accepted))
}

// TestProducePlans_CapabilityParameterInSpec pins the capability marker the
// engine reads: connector.yaml (generated from Config) declares
// conduit.capability.messages.version with default 1 and an inclusion
// validation that allows only 1, so a user cannot set it to claim a different
// capability. Run `make generate` after changing Config.
func TestProducePlans_CapabilityParameterInSpec(t *testing.T) {
	is := is.New(t)
	b, err := os.ReadFile("../connector.yaml")
	is.NoErr(err)
	var spec struct {
		Specification struct {
			Destination struct {
				Params []struct {
					Name        string `yaml:"name"`
					Default     string `yaml:"default"`
					Validations []struct {
						Type  string `yaml:"type"`
						Value string `yaml:"value"`
					} `yaml:"validations"`
				} `yaml:"parameters"`
			} `yaml:"destination"`
		} `yaml:"specification"`
	}
	is.NoErr(yaml.Unmarshal(b, &spec))
	is.True(len(spec.Specification.Destination.Params) > 0)
	found := false
	for _, p := range spec.Specification.Destination.Params {
		if p.Name != CapabilityMessagesVersionParam {
			continue
		}
		found = true
		is.Equal(p.Default, "1")
		is.Equal(len(p.Validations), 1)
		is.Equal(p.Validations[0].Type, "inclusion")
		is.Equal(p.Validations[0].Value, "1")
	}
	is.True(found)
}
