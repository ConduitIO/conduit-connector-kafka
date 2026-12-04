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
	"strings"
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
	parts   int32
}

func newESEnv(t *testing.T) *esEnv { return newESEnvParts(t, 1) }

func newESEnvParts(t *testing.T, parts int32) *esEnv {
	t.Helper()
	is := is.New(t)
	cluster, err := kfake.NewCluster(kfake.NumBrokers(1))
	is.NoErr(err)
	t.Cleanup(cluster.Close)
	cl, err := kgo.NewClient(kgo.SeedBrokers(cluster.ListenAddrs()...))
	is.NoErr(err)
	t.Cleanup(cl.Close)
	e := &esEnv{
		t: t, cluster: cluster, cl: cl, adm: kadm.NewClient(cl), ts: 1_000_000, parts: parts,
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
	resp, err := e.adm.CreateTopics(e.ctx(), e.parts, 1, nil, esTopic)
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

func (e *esEnv) commit(at int64) { e.commitPart(0, at) }

// produceTo writes n records to one partition.
func (e *esEnv) produceTo(part int32, n int) {
	e.t.Helper()
	recs := make([]*kgo.Record, n)
	for i := range recs {
		e.ts += 1000
		recs[i] = &kgo.Record{Topic: esTopic, Partition: part, Key: []byte("k"), Value: []byte("v"), Timestamp: time.UnixMilli(e.ts)}
	}
	cl, err := kgo.NewClient(kgo.SeedBrokers(e.cluster.ListenAddrs()...), kgo.RecordPartitioner(kgo.ManualPartitioner()))
	is.New(e.t).NoErr(err)
	defer cl.Close()
	is.New(e.t).NoErr(cl.ProduceSync(e.ctx(), recs...).FirstErr())
}

// posMulti is the position of a record at ownOffset of partition own, carrying
// the delivered offsets of every partition (version 2 with Offsets).
func (e *esEnv) posMulti(own int32, ownOffset int64, delivered ...int64) Position {
	return Position{
		GroupID: esGroup, Topic: esTopic, Partition: own, Offset: ownOffset,
		Version: PositionVersion, TopicID: e.topicID(),
		Offsets: map[string][]int64{esTopic: delivered},
	}
}

func (e *esEnv) commitPart(part int32, at int64) {
	e.t.Helper()
	offs := kadm.Offsets{}
	offs.Add(kadm.Offset{Topic: esTopic, Partition: part, At: at, LeaderEpoch: -1})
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
	} else {
		// What a broker without topic IDs writes once a check has passed: the
		// record itself is the verified one.
		p.Anchor = &Anchor{Offset: offset, Timestamp: p.Timestamp}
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
	p.Anchor, p.Timestamp = nil, 0 // only the offsets can tell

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
			for _, allow := range []bool{false, true} {
				e := newESEnv(t)
				e.produce(5)
				e.commit(5)
				p := e.pos(4, true)
				setup(e)
				// allowSourceReset waives what an operator can have done on
				// purpose, not a broker that cannot answer.
				e.cfg.AllowSourceReset = allow

				_, err := e.preflight(&p)
				wantCode(t, err, CodeStateUnverifiable, ErrStateUnverifiable)
			}
		})
	}

	t.Run("brokers down", func(t *testing.T) {
		e := newESEnv(t)
		e.produce(5)
		e.commit(5)
		p := e.pos(4, true)
		e.cluster.Close()
		e.cfg.AllowSourceReset = true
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

// A position from a release that wrote no topic ID, timestamp or anchor proves
// nothing about the topic: it could be one deleted and created again. The
// source refuses once; the waiver adopts what is there and the next position
// carries the proof.
func TestPreflight_Version0Position(t *testing.T) {
	is := is.New(t)
	e := newESEnv(t)
	e.produce(5)
	e.commit(5)
	p := Position{GroupID: esGroup, Topic: esTopic, Partition: 0, Offset: 4}
	_, err := e.preflight(&p)
	wantCode(t, err, CodeTopicIdentityUnproven, ErrTopicIdentityUnproven)

	e.cfg.AllowSourceReset = true
	base, err := e.preflight(&p)
	is.NoErr(err)
	is.Equal(base.Delivered[esTopic], []int64{4})
	is.True(base.Resumed == nil) // a waived position is not a claim about the new state

	// What it still checks without the waiver once it is proven: see
	// TestPreflight_GroupResetForward.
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

// Other partitions. The position names one partition; what was delivered from
// the others is in Position.Offsets.

func newMultiPartitionEnv(t *testing.T) *esEnv {
	e := newESEnvParts(t, 3)
	for p := int32(0); p < 3; p++ {
		e.produceTo(p, 5)
		e.commitPart(p, 5)
	}
	return e
}

func TestPreflight_MultiPartitionConsistentResume(t *testing.T) {
	is := is.New(t)
	e := newMultiPartitionEnv(t)
	e.commitPart(1, 3) // the group lags on one partition: a crash, it re-delivers
	p := e.posMulti(0, 4, 4, 4, 4)
	base, err := e.preflight(&p)
	is.NoErr(err)
	is.Equal(base.Delivered[esTopic], []int64{4, 4, 4})
}

func TestPreflight_OtherPartitionGroupResetForward(t *testing.T) {
	is := is.New(t)
	e := newMultiPartitionEnv(t)
	e.produceTo(2, 10)
	e.commitPart(2, 15) // --reset-offsets --to-latest on one partition while stopped
	p := e.posMulti(0, 4, 4, 4, 4)

	_, err := e.preflight(&p)
	wantCode(t, err, CodeGroupOffsetAhead, ErrGroupOffsetAhead)
	is.True(strings.Contains(err.Error(), "partition 2"))

	e.cfg.AllowSourceReset = true
	base, err := e.preflight(&p)
	is.NoErr(err)
	is.Equal(base.Delivered[esTopic], []int64{4, 4, 14}) // the group's state is the new baseline
}

func TestPreflight_OtherPartitionGroupOffsetDeleted(t *testing.T) {
	is := is.New(t)
	e := newMultiPartitionEnv(t)
	resp, err := e.adm.DeleteOffsets(e.ctx(), esGroup, kadm.TopicsSet{esTopic: {1: {}}})
	is.NoErr(err)
	is.NoErr(resp.Error())
	p := e.posMulti(0, 4, 4, 4, 4)

	_, err = e.preflight(&p)
	wantCode(t, err, CodeGroupOffsetsMissing, ErrGroupOffsetsMissing)
	is.True(strings.Contains(err.Error(), "partition 1"))
}

func TestPreflight_OtherPartitionRetention(t *testing.T) {
	e := newMultiPartitionEnv(t)
	e.produceTo(2, 10)
	e.commitPart(2, 8) // the group is at the log start, only the delivered offset is behind it
	_, err := e.adm.DeleteRecords(e.ctx(), kadm.Offsets{esTopic: {2: {Topic: esTopic, Partition: 2, At: 8}}})
	is.New(t).NoErr(err)
	p := e.posMulti(0, 4, 4, 4, 4)

	_, err = e.preflight(&p)
	wantCode(t, err, CodePositionBelowLogStart, ErrPositionBelowLogStart)
}

// A v0 position proves neither the topic nor the other partitions.
func TestPreflight_V0PositionMultiPartitionIsUnproven(t *testing.T) {
	e := newMultiPartitionEnv(t)
	v0 := Position{GroupID: esGroup, Topic: esTopic, Partition: 0, Offset: 4}
	_, err := e.preflight(&v0)
	wantCode(t, err, CodeTopicIdentityUnproven, ErrTopicIdentityUnproven)
}

// A position that proves its topic (an ID the broker confirms) but was written
// before positions carried every partition's offset proves one partition. On a
// topic with more, the others cannot be checked, so the source refuses (once)
// instead of trusting the group.
func TestPreflight_PositionWithoutOffsetsMultiPartitionIsUnproven(t *testing.T) {
	is := is.New(t)
	e := newMultiPartitionEnv(t)
	p := e.posMulti(0, 4, 4, 4, 4)
	p.Offsets = nil

	_, err := e.preflight(&p)
	wantCode(t, err, CodePartitionStateUnproven, ErrPartitionStateUnproven)

	// Right after the group of another partition was moved forward it is
	// exactly what cannot be told apart.
	e.produceTo(2, 10)
	e.commitPart(2, 15)
	_, err = e.preflight(&p)
	wantCode(t, err, CodePartitionStateUnproven, ErrPartitionStateUnproven)

	e.cfg.AllowSourceReset = true
	base, err := e.preflight(&p)
	is.NoErr(err)
	is.Equal(base.Delivered[esTopic], []int64{4, 4, 14}) // own partition from the position, the rest from the group
}

// A position that already carries Offsets is complete and passes.
func TestPreflight_PositionWithOffsetsIsNotUnproven(t *testing.T) {
	e := newMultiPartitionEnv(t)
	p := e.posMulti(1, 4, 4, 4, 4)
	_, err := e.preflight(&p)
	is.New(t).NoErr(err)
}

// A partition added after the position was written has no delivered offset to
// check; it starts from the group's offset or the configured start, pinned.
func TestPreflight_NewPartitionIsAdopted(t *testing.T) {
	is := is.New(t)
	e := newESEnvParts(t, 2)
	for p := int32(0); p < 2; p++ {
		e.produceTo(p, 5)
		e.commitPart(p, 5)
	}
	resp, err := e.adm.UpdatePartitions(e.ctx(), 3, esTopic)
	is.NoErr(err)
	is.NoErr(resp.Error())
	e.produceTo(2, 3)
	pos := e.posMulti(0, 4, 4, 4) // written when the topic had two partitions

	base, err := e.preflight(&pos)
	is.NoErr(err)
	is.Equal(base.Delivered[esTopic], []int64{4, 4, -1}) // readFromBeginning: starts at 0
	cl, err := kgo.NewClient(kgo.SeedBrokers(e.cluster.ListenAddrs()...))
	is.NoErr(err)
	defer cl.Close()
	got, err := kadm.NewClient(cl).FetchOffsetsForTopics(e.ctx(), esGroup, esTopic)
	is.NoErr(err)
	is.Equal(got[esTopic][2].At, int64(0)) // pinned
}

func TestPosition_SizeWithManyPartitions(t *testing.T) {
	is := is.New(t)
	offs := make([]int64, 1000)
	for i := range offs {
		offs[i] = 1_234_567 + int64(i)
	}
	p := Position{
		GroupID: "0b2a7a54-6f5f-4d0b-9c1c-0123456789ab", Topic: "orders", Partition: 7, Offset: 1_234_574,
		Version: PositionVersion, TopicID: "2Gapx5oqV7a13h/LOv/UPg==", Timestamp: 1700000000000,
		Offsets: map[string][]int64{"orders": offs},
	}
	b := p.ToSDKPosition()
	t.Logf("position with 1000 partitions: %d bytes", len(b))
	is.True(len(b) < 10_000)
	out, err := ParseSDKPosition(b)
	is.NoErr(err)
	is.Equal(out.Offsets["orders"], offs)
}

func BenchmarkPosition_ToSDKPosition(b *testing.B) {
	for _, n := range []int{1, 12, 100, 1000} {
		offs := make([]int64, n)
		for i := range offs {
			offs[i] = 1_234_567 + int64(i)
		}
		p := Position{
			GroupID: "0b2a7a54-6f5f-4d0b-9c1c-0123456789ab", Topic: "orders", Version: PositionVersion,
			TopicID: "2Gapx5oqV7a13h/LOv/UPg==", Timestamp: 1700000000000, Offsets: map[string][]int64{"orders": offs},
		}
		b.Run(fmt.Sprintf("partitions=%d", n), func(b *testing.B) {
			b.ReportAllocs()
			for i := 0; i < b.N; i++ {
				_ = p.ToSDKPosition()
			}
		})
	}
}

// Retention (or DeleteRecords) overtaking a consumer that is running.
func TestFranzConsumer_RetentionOvertakingIsAnError(t *testing.T) {
	for _, allow := range []bool{false, true} {
		t.Run(fmt.Sprintf("allowSourceReset=%v", allow), func(t *testing.T) {
			is := is.New(t)
			e := newESEnv(t)
			e.produce(5)
			e.cfg.AllowSourceReset = allow
			c := newESConsumer(t, e)
			consumeN(t, c, 5)
			e.produce(5) // offsets 5 to 9: fetched (or about to be) before the stall

			// A slow destination: the consumer is not fetching while the log
			// moves on, as when a pipeline stalls for longer than retention.
			time.Sleep(200 * time.Millisecond)
			kc := c.client.(*kgoClient)
			kc.PauseFetchTopics(esTopic)
			e.produce(15) // offsets 10 to 24
			_, err := e.adm.DeleteRecords(e.ctx(), kadm.Offsets{esTopic: {0: {Topic: esTopic, Partition: 0, At: 20}}})
			is.NoErr(err)
			kc.ResumeFetchTopics(esTopic)

			ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
			defer cancel()
			next := int64(5)
			var gap bool
			for {
				rec, err := c.Consume(ctx)
				if err != nil {
					if allow {
						is.NoErr(err) // the unsafe mode reports nothing
					}
					wantCode(t, err, CodeOffsetOutOfRange, ErrOffsetOutOfRange)
					is.True(!gap)
					return
				}
				if rec.Offset != next {
					gap = true
				}
				if allow {
					if gap {
						return // the old behaviour: records skipped, no error
					}
				} else {
					// Without the fix this is the failure: a record after the gap.
					is.Equal(rec.Offset, next) // offsets skipped without an error
				}
				next = rec.Offset + 1
			}
		})
	}
}

// A refusal waived by allowSourceReset says nothing about the new state, so the
// running source's first claim must not be the old position's record.
func TestPreflight_WaivedRefusalDoesNotResume(t *testing.T) {
	is := is.New(t)
	e := newESEnv(t)
	e.produce(5)
	e.commit(5)
	p := e.pos(4, false)
	e.recreate()
	e.ts += 500_000
	e.produce(10)
	e.commit(5)
	e.cfg.AllowSourceReset = true
	base, err := e.preflight(&p)
	is.NoErr(err)
	is.True(base.Resumed == nil)
}

// A broker with no topic IDs, a topic recreated while the source ran: the
// source delivered records of the new topic, so the position it stored is made
// of them and is consistent with the new topic. The anchor, the last record a
// check verified before the recreation, is what still names the old one.
func TestPreflight_AnchorOfRecreatedTopic(t *testing.T) {
	is := is.New(t)
	e := newESEnv(t)
	e.produce(5)                    // offsets 0 to 4
	oldTS := e.pos(2, false).Anchor // the verified record, offset 2 of the old topic
	e.commit(5)
	e.recreate()
	e.ts += 500_000
	e.produce(20) // offsets 0 to 19 of the new topic
	e.commit(20)

	// The last record the source acknowledged is the new topic's offset 19.
	rec, err := fetchRecordAt(e.ctx(), e.cfg.FranzClientOpts(e.ctx(), sdk.Logger(e.ctx())), esTopic, 0, 19)
	is.NoErr(err)
	p := Position{
		GroupID: esGroup, Topic: esTopic, Partition: 0, Offset: 19, Version: PositionVersion,
		Timestamp: rec.Timestamp.UnixMilli(), Offsets: map[string][]int64{esTopic: {19}},
		Anchor: oldTS,
	}
	_, err = e.preflight(&p)
	wantCode(t, err, CodeTopicRecreated, ErrTopicRecreated)

	// Without the anchor nothing distinguishes the position from a healthy one,
	// which is why such a position is refused as unproven instead of resumed.
	p.Anchor = nil
	_, err = e.preflight(&p)
	wantCode(t, err, CodeTopicIdentityUnproven, ErrTopicIdentityUnproven)
}

// What the consumer writes into positions: after its first records the anchor
// is a record a check verified.
func TestStateMonitor_RecreatedWhileRunningThenRestart(t *testing.T) {
	is := is.New(t)
	e := newESEnv(t)
	e.produce(5)
	base, err := e.preflight(nil)
	is.NoErr(err)
	base.TopicIDs = nil // a broker with no topic IDs
	e.cfg.CommitOffsetsSize = 1000
	e.cfg.CommitOffsetsDelay = time.Hour
	c, err := NewFranzConsumer(context.Background(), e.cfg, WithBaseline(base), withCheckInterval(time.Hour))
	is.NoErr(err)
	t.Cleanup(func() { _ = c.Close(context.Background()) })

	_, ok := c.Anchor(esTopic, 0)
	is.True(!ok) // nothing delivered, nothing verified
	consumeN(t, c, 5)
	a, ok := c.Anchor(esTopic, 0)
	is.True(ok) // the first fetch's claim was checked before any record was handed out
	is.Equal(a.Offset, int64(4))
	is.Equal(a.Timestamp, e.pos(4, false).Timestamp)

	// A restart from a position carrying that anchor, after a recreation the
	// source did not see (the monitor had not run yet), is refused.
	p := e.pos(4, false)
	p.Anchor = &a
	e.recreate()
	e.ts += 500_000
	e.produce(10)
	_, err = e.preflight(&p)
	wantCode(t, err, CodeTopicRecreated, ErrTopicRecreated)
}

func TestPreflight_NewPartitionStartsAtBeginningOnResume(t *testing.T) {
	for _, fromBeginning := range []bool{false, true} {
		t.Run(fmt.Sprintf("readFromBeginning=%v", fromBeginning), func(t *testing.T) {
			is := is.New(t)
			e := newESEnvParts(t, 2)
			e.cfg.ReadFromBeginning = fromBeginning
			for p := int32(0); p < 2; p++ {
				e.produceTo(p, 5)
				e.commitPart(p, 5)
			}
			resp, err := e.adm.UpdatePartitions(e.ctx(), 3, esTopic)
			is.NoErr(err)
			is.NoErr(resp.Error())
			e.produceTo(2, 3) // records of a partition that did not exist when the position was written
			pos := e.posMulti(0, 4, 4, 4)

			base, err := e.preflight(&pos)
			is.NoErr(err)
			is.Equal(base.Delivered[esTopic], []int64{4, 4, -1}) // not skipped, whatever readFromBeginning says
		})
	}
}

// Preflight pins every partition that exists; one that has no committed offset
// anyway is a partition created later, and its records must not be skipped.
func TestFranzConsumer_PartitionWithoutCommittedOffsetStartsAtBeginning(t *testing.T) {
	is := is.New(t)
	e := newESEnvParts(t, 2)
	e.cfg.ReadFromBeginning = false
	e.produceTo(1, 3)
	base, err := e.preflight(nil) // pins both partitions at their end
	is.NoErr(err)
	// A partition created since: forget its pinned offset.
	resp, err := e.adm.DeleteOffsets(e.ctx(), esGroup, kadm.TopicsSet{esTopic: {1: {}}})
	is.NoErr(err)
	is.NoErr(resp.Error())

	c, err := NewFranzConsumer(context.Background(), e.cfg, WithBaseline(base), withCheckInterval(time.Hour))
	is.NoErr(err)
	t.Cleanup(func() { _ = c.Close(context.Background()) })
	consumeN(t, c, 3) // times out without the fix: the consumer would start at the end
}

// If the starting offsets cannot be pinned (a crashed member still holds the
// group, or commits are denied) the source must stop: the consumer would start
// the unpinned partitions at the beginning of the log.
func TestPreflight_PinFailureStopsOpen(t *testing.T) {
	is := is.New(t)
	e := newESEnv(t)
	e.cfg.ReadFromBeginning = false
	e.produce(5)
	e.cluster.ControlKey(int16(kmsg.OffsetCommit), func(kreq kmsg.Request) (kmsg.Response, error, bool) {
		e.cluster.KeepControl()
		req := kreq.(*kmsg.OffsetCommitRequest)
		resp := req.ResponseKind().(*kmsg.OffsetCommitResponse)
		for _, rt := range req.Topics {
			st := kmsg.OffsetCommitResponseTopic{Topic: rt.Topic, TopicID: rt.TopicID}
			for _, rp := range rt.Partitions {
				st.Partitions = append(st.Partitions, kmsg.OffsetCommitResponseTopicPartition{Partition: rp.Partition, ErrorCode: kerr.GroupAuthorizationFailed.Code})
			}
			resp.Topics = append(resp.Topics, st)
		}
		return resp, nil, true
	})
	_, err := e.preflight(nil)
	wantCode(t, err, CodeStateUnverifiable, ErrStateUnverifiable)
	_ = is
}
