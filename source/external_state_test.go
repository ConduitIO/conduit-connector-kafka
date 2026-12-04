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
	"testing"
	"time"

	"github.com/conduitio/conduit-connector-kafka/common"
	sdk "github.com/conduitio/conduit-connector-sdk"
	"github.com/matryer/is"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kfake"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
)

const (
	esTopic = "src"
	esGroup = "es-group"
)

// esEnv is an in-process broker, so the external-state checks run in the
// normal test job. The real-broker versions of the same cases are in
// source_external_state_integration_test.go (root package), against Apache
// Kafka and Redpanda.
type esEnv struct {
	t       *testing.T
	cluster *kfake.Cluster
	cl      *kgo.Client
	adm     *kadm.Client
	cfg     Config
	ts      int64 // timestamp base of the next produced batch, ms
}

func newESEnv(t *testing.T) *esEnv {
	t.Helper()
	is := is.New(t)
	cluster, err := kfake.NewCluster(kfake.NumBrokers(1))
	is.NoErr(err)
	t.Cleanup(cluster.Close)
	cl, err := kgo.NewClient(kgo.SeedBrokers(cluster.ListenAddrs()...))
	is.NoErr(err)
	t.Cleanup(cl.Close)
	e := &esEnv{
		t: t, cluster: cluster, cl: cl, adm: kadm.NewClient(cl), ts: 1_000_000,
		cfg: Config{
			Config:            common.Config{Servers: cluster.ListenAddrs()},
			Topics:            []string{esTopic},
			GroupID:           esGroup,
			ReadFromBeginning: true,
		},
	}
	e.createTopic()
	return e
}

func (e *esEnv) ctx() context.Context {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	e.t.Cleanup(cancel)
	return ctx
}

func (e *esEnv) createTopic() {
	e.t.Helper()
	resp, err := e.adm.CreateTopics(e.ctx(), 1, 1, nil, esTopic)
	is.New(e.t).NoErr(err)
	is.New(e.t).NoErr(resp.Error())
}

// recreate drops the topic and creates it again, empty.
func (e *esEnv) recreate() {
	e.t.Helper()
	_, err := e.adm.DeleteTopics(e.ctx(), esTopic)
	is.New(e.t).NoErr(err)
	e.createTopic()
}

// produce writes n records with distinct timestamps and returns the next
// offset's worth of bookkeeping through the broker, not the client.
func (e *esEnv) produce(n int) {
	e.t.Helper()
	recs := make([]*kgo.Record, n)
	for i := range recs {
		e.ts += 1000
		recs[i] = &kgo.Record{
			Topic: esTopic, Key: []byte(fmt.Sprintf("k%d", i)), Value: []byte("v"),
			Timestamp: time.UnixMilli(e.ts),
		}
	}
	// A fresh client each time: it caches topic IDs, and the topic may have
	// been recreated since the last batch.
	cl, err := kgo.NewClient(kgo.SeedBrokers(e.cluster.ListenAddrs()...))
	is.New(e.t).NoErr(err)
	defer cl.Close()
	is.New(e.t).NoErr(cl.ProduceSync(e.ctx(), recs...).FirstErr())
}

func (e *esEnv) commit(at int64) {
	e.t.Helper()
	offs := kadm.Offsets{}
	offs.Add(kadm.Offset{Topic: esTopic, Partition: 0, At: at, LeaderEpoch: -1})
	// A fresh client: kadm caches topic IDs, and the topic may have been
	// recreated since.
	cl, err := kgo.NewClient(kgo.SeedBrokers(e.cluster.ListenAddrs()...))
	is.New(e.t).NoErr(err)
	defer cl.Close()
	resp, err := kadm.NewClient(cl).CommitOffsets(e.ctx(), esGroup, offs)
	is.New(e.t).NoErr(err)
	is.New(e.t).NoErr(resp.Error())
}

func (e *esEnv) committed() int64 {
	e.t.Helper()
	resp, err := e.adm.FetchOffsetsForTopics(e.ctx(), esGroup, esTopic)
	if errors.Is(err, kerr.GroupIDNotFound) {
		return -1
	}
	is.New(e.t).NoErr(err)
	or, ok := resp[esTopic][0]
	if !ok {
		return -1
	}
	return or.At
}

func (e *esEnv) topicID() string {
	e.t.Helper()
	cl, err := kgo.NewClient(kgo.SeedBrokers(e.cluster.ListenAddrs()...))
	is.New(e.t).NoErr(err)
	defer cl.Close()
	meta, err := kadm.NewClient(cl).Metadata(e.ctx(), esTopic)
	is.New(e.t).NoErr(err)
	return meta.Topics[esTopic].ID.String()
}

// pos is the position of the record at offset, as the source writes it:
// timestamps are those produce assigned (1000 ms apart from the base).
// withID false builds what a broker without topic IDs (Redpanda) produces.
func (e *esEnv) pos(offset int64, withID bool) Position {
	p := Position{
		GroupID: esGroup, Topic: esTopic, Partition: 0, Offset: offset,
		Version: PositionVersion, Timestamp: 1_000_000 + 1000*(offset+1),
	}
	if withID {
		p.TopicID = e.topicID()
	}
	return p
}

func (e *esEnv) preflight(p *Position) (Baseline, error) {
	return Preflight(e.ctx(), e.cfg, p)
}

func wantCode(t *testing.T, err error, code string, sentinel error) {
	t.Helper()
	is := is.New(t)
	var ce *common.CodedError
	is.True(errors.As(err, &ce)) // want a coded error
	is.Equal(ce.Code, code)
	is.True(errors.Is(err, sentinel))
	is.True(ce.Fix != "")
	is.True(ce.ConfigPath != "")
}

func TestPreflight_ConsistentResume(t *testing.T) {
	for name, committed := range map[string]int64{
		"clean shutdown":               5,
		"crash, group behind position": 3,
	} {
		t.Run(name, func(t *testing.T) {
			is := is.New(t)
			e := newESEnv(t)
			e.produce(5)
			e.commit(committed)
			p := e.pos(4, true)
			base, err := e.preflight(&p)
			is.NoErr(err)
			is.Equal(base.TopicIDs[esTopic], e.topicID())
			is.Equal(e.committed(), committed) // checks never move the group
		})
	}
}

func TestPreflight_TopicDropped(t *testing.T) {
	e := newESEnv(t)
	e.produce(5)
	e.commit(5)
	p := e.pos(4, true)
	_, err := e.adm.DeleteTopics(e.ctx(), esTopic)
	is.New(t).NoErr(err)

	_, err = e.preflight(&p)
	wantCode(t, err, CodeTopicMissing, ErrTopicMissing)
}

func TestPreflight_TopicRecreated(t *testing.T) {
	is := is.New(t)
	e := newESEnv(t)
	e.produce(5)
	e.commit(5)
	p := e.pos(4, true)
	oldID := e.topicID()

	e.recreate()
	e.produce(10) // refilled past the position: offsets alone cannot tell
	e.commit(5)

	_, err := e.preflight(&p)
	wantCode(t, err, CodeTopicRecreated, ErrTopicRecreated)

	// The intended reset: continue, and adopt the new topic's ID.
	e.cfg.AllowSourceReset = true
	base, err := e.preflight(&p)
	is.NoErr(err)
	is.True(base.TopicIDs[esTopic] != oldID)
	is.Equal(base.TopicIDs[esTopic], e.topicID())
}

// A broker with no topic IDs: the offsets alone catch a topic recreated and
// not yet refilled to the position.
func TestPreflight_TopicRecreatedBelowPosition(t *testing.T) {
	e := newESEnv(t)
	e.produce(5)
	e.commit(5)
	p := e.pos(4, false)

	e.recreate()
	e.produce(2)
	e.commit(5)

	_, err := e.preflight(&p)
	wantCode(t, err, CodeTopicRecreated, ErrTopicRecreated)
}

// A broker with no topic IDs and a topic refilled past the position: the
// record at the position is a different one.
func TestPreflight_TopicRecreatedRefilledNoTopicID(t *testing.T) {
	e := newESEnv(t)
	e.produce(5)
	e.commit(5)
	p := e.pos(4, false)

	e.recreate()
	e.ts += 500_000 // the new topic's records are written later
	e.produce(10)
	e.commit(5)

	_, err := e.preflight(&p)
	wantCode(t, err, CodeTopicRecreated, ErrTopicRecreated)
}

// The same topic with no ID to compare passes: this is what keeps the
// timestamp check from refusing a healthy Redpanda topic.
func TestPreflight_NoTopicIDSameTopicPasses(t *testing.T) {
	e := newESEnv(t)
	e.produce(5)
	e.commit(5)
	p := e.pos(4, false)
	_, err := e.preflight(&p)
	is.New(t).NoErr(err)
}

func TestPreflight_PositionBelowLogStart(t *testing.T) {
	e := newESEnv(t)
	e.produce(10)
	e.commit(8) // the group is at the log start, so only the position is behind it
	p := e.pos(4, true)
	_, err := e.adm.DeleteRecords(e.ctx(), kadm.Offsets{esTopic: {0: {Topic: esTopic, Partition: 0, At: 8}}})
	is.New(t).NoErr(err)

	_, err = e.preflight(&p)
	wantCode(t, err, CodePositionBelowLogStart, ErrPositionBelowLogStart)
}

func TestPreflight_GroupOffsetBelowLogStart(t *testing.T) {
	e := newESEnv(t)
	e.produce(10)
	e.commit(5)
	p := e.pos(9, true) // everything was delivered, but the group only got to 5
	_, err := e.adm.DeleteRecords(e.ctx(), kadm.Offsets{esTopic: {0: {Topic: esTopic, Partition: 0, At: 8}}})
	is.New(t).NoErr(err)

	_, err = e.preflight(&p)
	wantCode(t, err, CodePositionBelowLogStart, ErrPositionBelowLogStart)
}

func TestPreflight_GroupDeleted(t *testing.T) {
	is := is.New(t)
	e := newESEnv(t)
	e.produce(5)
	e.commit(5)
	p := e.pos(4, true)
	resp, err := e.adm.DeleteGroups(e.ctx(), esGroup)
	is.NoErr(err)
	for _, r := range resp {
		is.NoErr(r.Err)
	}

	_, err = e.preflight(&p)
	wantCode(t, err, CodeGroupOffsetsMissing, ErrGroupOffsetsMissing)

	e.cfg.AllowSourceReset = true
	_, err = e.preflight(&p)
	is.NoErr(err)
}

func TestPreflight_GroupResetForward(t *testing.T) {
	is := is.New(t)
	e := newESEnv(t)
	e.produce(15)
	e.commit(15) // --reset-offsets --to-latest while the pipeline was stopped
	p := e.pos(4, true)

	_, err := e.preflight(&p)
	wantCode(t, err, CodeGroupOffsetAhead, ErrGroupOffsetAhead)

	e.cfg.AllowSourceReset = true
	_, err = e.preflight(&p)
	is.NoErr(err)
}

// A group moved backwards (a replay) re-delivers, it cannot skip, so Conduit's
// position stays in charge and the source starts.
func TestPreflight_GroupResetBackwardIsDuplicatesOnly(t *testing.T) {
	e := newESEnv(t)
	e.produce(15)
	e.commit(0)
	p := e.pos(9, true)
	_, err := e.preflight(&p)
	is.New(t).NoErr(err)
}

// A broker that cannot answer is not a reason to guess: the source refuses
// (and Conduit retries Open), whatever the cause.
func TestPreflight_Unverifiable(t *testing.T) {
	deny := func(key int16, fill func(kmsg.Request) kmsg.Response) func(*esEnv) {
		return func(e *esEnv) {
			e.cluster.ControlKey(key, func(kreq kmsg.Request) (kmsg.Response, error, bool) {
				e.cluster.KeepControl()
				return fill(kreq), nil, true
			})
		}
	}
	for name, setup := range map[string]func(*esEnv){
		"group ACL revoked": deny(int16(kmsg.OffsetFetch), func(kreq kmsg.Request) kmsg.Response {
			req := kreq.(*kmsg.OffsetFetchRequest)
			resp := req.ResponseKind().(*kmsg.OffsetFetchResponse)
			resp.ErrorCode = kerr.GroupAuthorizationFailed.Code
			for _, g := range req.Groups {
				resp.Groups = append(resp.Groups, kmsg.OffsetFetchResponseGroup{Group: g.Group, ErrorCode: kerr.GroupAuthorizationFailed.Code})
			}
			return resp
		}),
		"topic ACL revoked": deny(int16(kmsg.Metadata), func(kreq kmsg.Request) kmsg.Response {
			req := kreq.(*kmsg.MetadataRequest)
			resp := req.ResponseKind().(*kmsg.MetadataResponse)
			for _, rt := range req.Topics {
				resp.Topics = append(resp.Topics, kmsg.MetadataResponseTopic{Topic: rt.Topic, TopicID: rt.TopicID, ErrorCode: kerr.TopicAuthorizationFailed.Code})
			}
			return resp
		}),
		"no leader for the partition": deny(int16(kmsg.ListOffsets), func(kreq kmsg.Request) kmsg.Response {
			req := kreq.(*kmsg.ListOffsetsRequest)
			resp := req.ResponseKind().(*kmsg.ListOffsetsResponse)
			for _, rt := range req.Topics {
				st := kmsg.ListOffsetsResponseTopic{Topic: rt.Topic}
				for _, rp := range rt.Partitions {
					st.Partitions = append(st.Partitions, kmsg.ListOffsetsResponseTopicPartition{Partition: rp.Partition, ErrorCode: kerr.LeaderNotAvailable.Code})
				}
				resp.Topics = append(resp.Topics, st)
			}
			return resp
		}),
	} {
		t.Run(name, func(t *testing.T) {
			e := newESEnv(t)
			e.produce(5)
			e.commit(5)
			p := e.pos(4, true)
			setup(e)
			e.cfg.AllowSourceReset = false

			_, err := e.preflight(&p)
			wantCode(t, err, CodeStateUnverifiable, ErrStateUnverifiable)
		})
	}

	t.Run("brokers down", func(t *testing.T) {
		e := newESEnv(t)
		e.produce(5)
		e.commit(5)
		p := e.pos(4, true)
		e.cluster.Close()
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_, err := Preflight(ctx, e.cfg, &p)
		wantCode(t, err, CodeStateUnverifiable, ErrStateUnverifiable)
	})
}

func TestPreflight_FirstRunPinsStartingOffsets(t *testing.T) {
	for _, fromBeginning := range []bool{false, true} {
		t.Run(fmt.Sprintf("readFromBeginning=%v", fromBeginning), func(t *testing.T) {
			is := is.New(t)
			e := newESEnv(t)
			e.cfg.ReadFromBeginning = fromBeginning
			e.produce(5)
			base, err := e.preflight(nil)
			is.NoErr(err)
			is.Equal(base.TopicIDs[esTopic], e.topicID())
			if fromBeginning {
				is.Equal(e.committed(), int64(0))
			} else {
				is.Equal(e.committed(), int64(5))
			}
			// A second first run (same group) does not move what is there.
			e.produce(3)
			_, err = e.preflight(nil)
			is.NoErr(err)
			if fromBeginning {
				is.Equal(e.committed(), int64(0))
			} else {
				is.Equal(e.committed(), int64(5))
			}
		})
	}
}

// A position from a release that wrote no topic ID or timestamp is still
// checked by the offsets and the group.
func TestPreflight_Version0Position(t *testing.T) {
	is := is.New(t)
	e := newESEnv(t)
	e.produce(5)
	e.commit(5)
	p := Position{GroupID: esGroup, Topic: esTopic, Partition: 0, Offset: 4}
	_, err := e.preflight(&p)
	is.NoErr(err)

	e.commit(9)
	e.produce(10)
	_, err = e.preflight(&p)
	wantCode(t, err, CodeGroupOffsetAhead, ErrGroupOffsetAhead)
}

func TestPreflight_TopicNotConfiguredIsNotChecked(t *testing.T) {
	e := newESEnv(t)
	e.produce(5)
	p := e.pos(4, true)
	p.Topic = "an-earlier-configuration"
	_, err := e.preflight(&p)
	is.New(t).NoErr(err)
}

// stateMonitor and consumer.

func newESConsumer(t *testing.T, e *esEnv) *FranzConsumer {
	t.Helper()
	is := is.New(t)
	base, err := e.preflight(nil)
	is.NoErr(err)
	e.cfg.CommitOffsetsSize = 1000
	e.cfg.CommitOffsetsDelay = time.Hour
	c, err := NewFranzConsumer(context.Background(), e.cfg, WithBaseline(base), withCheckInterval(50*time.Millisecond))
	is.NoErr(err)
	t.Cleanup(func() { _ = c.Close(context.Background()) })
	return c
}

func consumeN(t *testing.T, c *FranzConsumer, n int) {
	t.Helper()
	for i := 0; i < n; i++ {
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		_, err := c.Consume(ctx)
		cancel()
		is.New(t).NoErr(err)
	}
}

// waitMonitor runs the monitor's check until it holds a finding.
func waitMonitor(t *testing.T, c *FranzConsumer) {
	t.Helper()
	deadline := time.Now().Add(30 * time.Second)
	for c.monitor.Err() == nil {
		is.New(t).True(time.Now().Before(deadline)) // the monitor never noticed
		c.monitor.check(context.Background())
		time.Sleep(50 * time.Millisecond)
	}
}

func TestStateMonitor_RecreatedTopicStopsConsumer(t *testing.T) {
	is := is.New(t)
	e := newESEnv(t)
	e.produce(5)
	c := newESConsumer(t, e)
	consumeN(t, c, 5)

	e.recreate()
	e.ts += 500_000
	e.produce(10)
	waitMonitor(t, c)

	// A consumer that polls an empty topic would block for ever; it must
	// return the finding instead.
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	for {
		_, err := c.Consume(ctx)
		is.True(err != nil)
		if errors.Is(err, ErrTopicRecreated) {
			return
		}
		is.NoErr(ctx.Err()) // a fetch error may come first, the finding must follow
	}
}

func TestFranzConsumer_RecreatedTopicIsNotCommitted(t *testing.T) {
	is := is.New(t)
	e := newESEnv(t)
	e.produce(5)
	c := newESConsumer(t, e)
	consumeN(t, c, 5)
	for i := 0; i < 5; i++ {
		is.NoErr(c.Ack(context.Background()))
	}

	e.recreate()
	e.ts += 500_000
	e.produce(10)
	waitMonitor(t, c)

	before := e.committed()
	err := c.acker.Flush(context.Background())
	is.True(errors.Is(err, ErrTopicRecreated))
	is.Equal(e.committed(), before)
}

func TestStateMonitor_UnansweredCheckIsNotAFinding(t *testing.T) {
	is := is.New(t)
	e := newESEnv(t)
	e.produce(5)
	c := newESConsumer(t, e)
	consumeN(t, c, 5)
	e.cluster.Close()
	c.monitor.check(context.Background())
	is.NoErr(c.monitor.Err())
}

func fetchesOf(topic string, recs ...*kgo.Record) kgo.Fetches {
	return kgo.Fetches{{Topics: []kgo.FetchTopic{{Topic: topic, Partitions: []kgo.FetchPartition{{Partition: 0, Records: recs}}}}}}
}

// Without topic IDs (Redpanda) the recreated topic serves records, and the
// consumer fetches them before the next check runs. The check must still be
// made against a record from before, or it compares the new topic with itself.
func TestStateMonitor_ClaimIsNotReplacedByRecordsOfARecreatedTopic(t *testing.T) {
	is := is.New(t)
	e := newESEnv(t)
	e.produce(5)

	v := verifier{adm: e.adm, recordAt: func(ctx context.Context, topic string, partition int32, offset int64) (*kgo.Record, error) {
		return fetchRecordAt(ctx, e.cfg.FranzClientOpts(ctx, sdk.Logger(ctx)), topic, partition, offset)
	}}
	m := newStateMonitor(v, nil, time.Hour, nil)

	old := e.pos(4, false)
	m.observe(fetchesOf(esTopic, &kgo.Record{Offset: old.Offset, Timestamp: time.UnixMilli(old.Timestamp)}))
	m.check(context.Background()) // passes, and the claim moves to offset 4
	is.NoErr(m.Err())

	e.recreate()
	e.ts += 500_000
	e.produce(10)
	// The fetch that follows the recreation serves the new topic's offsets 5 to 9.
	m.observe(fetchesOf(esTopic, &kgo.Record{Offset: 9, Timestamp: time.UnixMilli(e.ts)}))

	m.check(context.Background())
	is.True(errors.Is(m.Err(), ErrTopicRecreated))
}
