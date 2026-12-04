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

package kafka

import (
	"context"
	"errors"
	"maps"
	"strings"
	"testing"
	"time"

	"github.com/conduitio/conduit-commons/opencdc"
	"github.com/conduitio/conduit-connector-kafka/common"
	"github.com/conduitio/conduit-connector-kafka/source"
	"github.com/conduitio/conduit-connector-kafka/test"
	sdk "github.com/conduitio/conduit-connector-sdk"
	"github.com/matryer/is"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
)

// TestSource_Integration_ExternalState is the external-state catalogue of the
// source (docs/design-documents/20261203-source-external-state.md) run against
// a real broker: Apache Kafka (topic IDs) and Redpanda (none), by the Makefile
// targets and CI. Every case stops the pipeline, changes what is behind it,
// and restarts with the position Conduit stored.
func TestSource_Integration_ExternalState(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name    string
		perturb func(*extState)
		code    string
	}{
		{"topic_dropped", func(e *extState) { e.deleteTopic() }, source.CodeTopicMissing},
		{"topic_recreated", func(e *extState) {
			e.recreateTopic()
			e.produce(100, 101) // fewer records than the position's offset
		}, source.CodeTopicRecreated},
		{"topic_recreated_refilled", func(e *extState) {
			e.recreateTopic()
			e.produce(100, 109) // past the position's offset: only the ID or the record at it can tell
		}, source.CodeTopicRecreated},
		{"retention_past_position", func(e *extState) {
			e.produce(5, 14)
			e.deleteRecordsBefore(10)
		}, source.CodePositionBelowLogStart},
		{"group_reset_forward", func(e *extState) {
			e.produce(5, 14)
			e.commitGroup(15)
		}, source.CodeGroupOffsetAhead},
		{"group_deleted", func(e *extState) {
			e.produce(5, 7)
			e.deleteGroup()
		}, source.CodeGroupOffsetsMissing},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			is := is.New(t)
			e := newExtState(t)
			pos := e.firstRun()
			// The shared test cleanup deletes the topic, so it must exist then.
			t.Cleanup(e.ensureTopic)

			c.perturb(e)

			_, err := e.open(pos, nil)
			var ce *common.CodedError
			is.True(errors.As(err, &ce)) // the source must refuse, not resume
			is.Equal(ce.Code, c.code)
			t.Logf("refused with: %v", err)

			// The opt-in is the way through, and it is loud about it.
			s, err := e.open(pos, map[string]string{"allowSourceReset": "true"})
			is.NoErr(err)
			is.NoErr(s.Teardown(context.Background()))
		})
	}

	// The topic is recreated and refilled while the source runs. Apache Kafka
	// ends the fetch with UNKNOWN_TOPIC_ID; Redpanda raises nothing and, before
	// this check, the consumer skipped to the middle of the new topic. Either
	// way the source must stop, and the restart that follows must refuse.
	t.Run("topic_recreated_while_running", func(t *testing.T) {
		t.Parallel()
		is := is.New(t)
		e := newExtState(t)
		e.produce(0, 4)
		s, err := e.open(nil, nil)
		is.NoErr(err)
		pos := readAck(t, s, 5)

		e.recreateTopic()
		e.produce(100, 109)

		deadline := time.Now().Add(60 * time.Second)
		var readErr error
		for readErr == nil && time.Now().Before(deadline) {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			recs, err := s.ReadN(ctx, 100)
			cancel()
			switch {
			case err == nil:
				for _, r := range recs {
					_ = s.Ack(context.Background(), r.Position)
				}
				// A record from the new topic may be in flight before the
				// monitor's next check; what counts is that the source stops.
			case errors.Is(err, context.DeadlineExceeded) || strings.Contains(err.Error(), "deadline"):
			default:
				readErr = err
			}
		}
		is.True(readErr != nil) // the source never stopped reading a recreated topic
		t.Logf("read stopped with: %v", readErr)
		_ = s.Teardown(context.Background())

		_, err = e.open(pos, nil)
		var ce *common.CodedError
		is.True(errors.As(err, &ce))
		is.Equal(ce.Code, source.CodeTopicRecreated)
	})
}

// extState is a topic with five records read and acknowledged by a source, and
// the helpers to change the broker behind it.
type extState struct {
	t      *testing.T
	topic  string
	cfgMap map[string]string
	pos    opencdc.Position
}

func newExtState(t *testing.T) *extState {
	t.Helper()
	cfgMap := test.SourceConfigMap(t, false, false)
	cfgMap["commitOffsetsDelay"] = "1s"
	cfg := test.ParseConfigMap[source.Config](t, cfgMap)
	test.CreateTopics(t, cfg.Servers, cfg.Topics)
	return &extState{t: t, topic: cfg.Topics[0], cfgMap: cfgMap}
}

func (e *extState) admin() (*kadm.Client, func()) {
	cl, err := kgo.NewClient(kgo.SeedBrokers(test.ServerList()...), kgo.MetadataMinAge(100*time.Millisecond))
	is.New(e.t).NoErr(err)
	return kadm.NewClient(cl), cl.Close
}

func (e *extState) produce(from, to int) {
	e.t.Helper()
	test.Produce(e.t, test.ServerList(), e.topic, test.GenerateFranzRecords(from, to))
}

func (e *extState) firstRun() opencdc.Position {
	e.t.Helper()
	e.produce(0, 4)
	s, err := e.open(nil, nil)
	is.New(e.t).NoErr(err)
	pos := readAck(e.t, s, 5)
	is.New(e.t).NoErr(s.Teardown(context.Background()))
	e.pos = pos
	return pos
}

func (e *extState) open(pos opencdc.Position, extra map[string]string) (sdk.Source, error) {
	e.t.Helper()
	ctx := context.Background()
	cfg := maps.Clone(e.cfgMap)
	maps.Copy(cfg, extra)
	s := NewSource()
	is.New(e.t).NoErr(sdk.Util.ParseConfig(ctx, cfg, s.Config(), Connector.NewSpecification().SourceParams))
	return s, s.Open(ctx, pos)
}

func (e *extState) deleteTopic() {
	e.t.Helper()
	adm, closeAdm := e.admin()
	defer closeAdm()
	_, err := adm.DeleteTopics(context.Background(), e.topic)
	is.New(e.t).NoErr(err)
	time.Sleep(2 * time.Second) // let the brokers finish the deletion
}

// ensureTopic creates the topic if a case dropped it.
func (e *extState) ensureTopic() {
	adm, closeAdm := e.admin()
	defer closeAdm()
	_, _ = adm.CreateTopics(context.Background(), 1, 1, nil, e.topic)
}

func (e *extState) recreateTopic() {
	e.t.Helper()
	e.deleteTopic()
	adm, closeAdm := e.admin()
	defer closeAdm()
	resp, err := adm.CreateTopics(context.Background(), 1, 1, nil, e.topic)
	is.New(e.t).NoErr(err)
	is.New(e.t).NoErr(resp.Error())
}

func (e *extState) deleteRecordsBefore(offset int64) {
	e.t.Helper()
	adm, closeAdm := e.admin()
	defer closeAdm()
	resp, err := adm.DeleteRecords(context.Background(), kadm.Offsets{e.topic: {0: {Topic: e.topic, Partition: 0, At: offset}}})
	is.New(e.t).NoErr(err)
	is.New(e.t).NoErr(resp.Error())
}

// group is the consumer group the first run created, named by its position.
func (e *extState) group() string {
	p, err := source.ParseSDKPosition(e.pos)
	is.New(e.t).NoErr(err)
	return p.GroupID
}

func (e *extState) commitGroup(at int64) {
	e.t.Helper()
	adm, closeAdm := e.admin()
	defer closeAdm()
	offs := kadm.Offsets{}
	offs.Add(kadm.Offset{Topic: e.topic, Partition: 0, At: at, LeaderEpoch: -1})
	resp, err := adm.CommitOffsets(context.Background(), e.group(), offs)
	is.New(e.t).NoErr(err)
	is.New(e.t).NoErr(resp.Error())
}

func (e *extState) deleteGroup() {
	e.t.Helper()
	adm, closeAdm := e.admin()
	defer closeAdm()
	resp, err := adm.DeleteGroups(context.Background(), e.group())
	is.New(e.t).NoErr(err)
	for _, r := range resp {
		is.New(e.t).NoErr(r.Err)
	}
}
