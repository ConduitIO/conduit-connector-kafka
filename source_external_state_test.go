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
	"fmt"
	"maps"
	"strings"
	"testing"
	"time"

	"github.com/conduitio/conduit-commons/opencdc"
	"github.com/conduitio/conduit-connector-kafka/common"
	"github.com/conduitio/conduit-connector-kafka/source"
	sdk "github.com/conduitio/conduit-connector-sdk"
	"github.com/goccy/go-json"
	"github.com/matryer/is"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kfake"
	"github.com/twmb/franz-go/pkg/kgo"
)

// srcEnv is an in-process broker with one topic, and a source on it. The
// real-broker version of these cases is in
// source_external_state_integration_test.go.
type srcEnv struct {
	t       *testing.T
	cluster *kfake.Cluster
	cfgMap  map[string]string
}

const srcEnvTopic = "ext"

func newSrcEnv(t *testing.T) *srcEnv { return newSrcEnvParts(t, 1) }

func newSrcEnvParts(t *testing.T, parts int32) *srcEnv {
	t.Helper()
	cluster, err := kfake.NewCluster(kfake.NumBrokers(1), kfake.SeedTopics(parts, srcEnvTopic))
	is.New(t).NoErr(err)
	t.Cleanup(cluster.Close)
	return &srcEnv{t: t, cluster: cluster, cfgMap: map[string]string{
		"servers":              cluster.ListenAddrs()[0],
		"topics":               srcEnvTopic,
		"readFromBeginning":    "true",
		"retryGroupJoinErrors": "false",
	}}
}

func (e *srcEnv) admin() (*kadm.Client, func()) {
	cl, err := kgo.NewClient(kgo.SeedBrokers(e.cluster.ListenAddrs()...))
	is.New(e.t).NoErr(err)
	return kadm.NewClient(cl), cl.Close
}

// producePartitions writes n records to every partition of the topic.
func (e *srcEnv) producePartitions(parts int32, n int) {
	e.t.Helper()
	cl, err := kgo.NewClient(kgo.SeedBrokers(e.cluster.ListenAddrs()...), kgo.RecordPartitioner(kgo.ManualPartitioner()))
	is.New(e.t).NoErr(err)
	defer cl.Close()
	var recs []*kgo.Record
	for p := int32(0); p < parts; p++ {
		for i := 0; i < n; i++ {
			recs = append(recs, &kgo.Record{
				Topic: srcEnvTopic, Partition: p, Key: []byte(fmt.Sprintf("p%d-%d", p, i)), Value: []byte("v"),
				Timestamp: time.UnixMilli(2_000_000 + int64(i)*1000),
			})
		}
	}
	is.New(e.t).NoErr(cl.ProduceSync(context.Background(), recs...).FirstErr())
}

func (e *srcEnv) produce(from, to int) {
	e.t.Helper()
	cl, err := kgo.NewClient(kgo.SeedBrokers(e.cluster.ListenAddrs()...))
	is.New(e.t).NoErr(err)
	defer cl.Close()
	var recs []*kgo.Record
	for i := from; i <= to; i++ {
		recs = append(recs, &kgo.Record{
			Topic: srcEnvTopic, Key: []byte(fmt.Sprintf("key-%d", i)), Value: []byte("v"),
			Timestamp: time.UnixMilli(2_000_000 + int64(i)*1000),
		})
	}
	is.New(e.t).NoErr(cl.ProduceSync(context.Background(), recs...).FirstErr())
}

func (e *srcEnv) open(pos opencdc.Position, extra map[string]string) (sdk.Source, error) {
	e.t.Helper()
	ctx := context.Background()
	cfg := maps.Clone(e.cfgMap)
	maps.Copy(cfg, extra)
	s := NewSource()
	is.New(e.t).NoErr(sdk.Util.ParseConfig(ctx, cfg, s.Config(), Connector.NewSpecification().SourceParams))
	return s, s.Open(ctx, pos)
}

// readAck reads n records, acks them and returns the last position.
func readAck(t *testing.T, s sdk.Source, n int) opencdc.Position {
	t.Helper()
	var last opencdc.Position
	for got := 0; got < n; {
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		recs, err := s.ReadN(ctx, n-got)
		cancel()
		is.New(t).NoErr(err)
		for _, r := range recs {
			is.New(t).NoErr(s.Ack(context.Background(), r.Position))
			last = r.Position
		}
		got += len(recs)
	}
	return last
}

// firstRun reads and acks the first five records, tears down (which commits),
// and returns the position Conduit would have stored.
func (e *srcEnv) firstRun() opencdc.Position {
	e.t.Helper()
	e.produce(0, 4)
	s, err := e.open(nil, nil)
	is.New(e.t).NoErr(err)
	pos := readAck(e.t, s, 5)
	is.New(e.t).NoErr(s.Teardown(context.Background()))
	return pos
}

func TestSource_Open_RefusesChangedState(t *testing.T) {
	cases := map[string]struct {
		perturb func(*srcEnv, opencdc.Position)
		code    string
		allowed bool
	}{
		"group deleted": {
			perturb: func(e *srcEnv, pos opencdc.Position) {
				p, _ := source.ParseSDKPosition(pos)
				adm, closeAdm := e.admin()
				defer closeAdm()
				_, err := adm.DeleteGroups(context.Background(), p.GroupID)
				is.New(e.t).NoErr(err)
				e.produce(5, 7)
			},
			code: source.CodeGroupOffsetsMissing,
		},
		"group reset forward": {
			perturb: func(e *srcEnv, pos opencdc.Position) {
				p, _ := source.ParseSDKPosition(pos)
				e.produce(5, 14)
				adm, closeAdm := e.admin()
				defer closeAdm()
				offs := kadm.Offsets{}
				offs.Add(kadm.Offset{Topic: srcEnvTopic, At: 15, LeaderEpoch: -1})
				_, err := adm.CommitOffsets(context.Background(), p.GroupID, offs)
				is.New(e.t).NoErr(err)
			},
			code: source.CodeGroupOffsetAhead,
		},
		"topic recreated": {
			perturb: func(e *srcEnv, _ opencdc.Position) {
				adm, closeAdm := e.admin()
				defer closeAdm()
				_, err := adm.DeleteTopics(context.Background(), srcEnvTopic)
				is.New(e.t).NoErr(err)
				_, err = adm.CreateTopics(context.Background(), 1, 1, nil, srcEnvTopic)
				is.New(e.t).NoErr(err)
				e.produce(100, 109)
			},
			code: source.CodeTopicRecreated,
		},
	}
	for name, c := range cases {
		t.Run(name, func(t *testing.T) {
			is := is.New(t)
			e := newSrcEnv(t)
			pos := e.firstRun()
			c.perturb(e, pos)

			_, err := e.open(pos, nil)
			var ce *common.CodedError
			is.True(errors.As(err, &ce))
			is.Equal(ce.Code, c.code)

			// The loudly named opt-in is the only way past it.
			s, err := e.open(pos, map[string]string{"allowSourceReset": "true"})
			is.NoErr(err)
			is.NoErr(s.Teardown(context.Background()))
		})
	}
}

// Upgrade: a position written before positions carried a version, topic ID,
// timestamp, anchor and every partition's offsets proves nothing about the
// topic, so the source refuses once. The waiver adopts the broker's state and
// the first record after it is a complete position that needs no waiver.
func TestSource_Open_UpgradeFromVersion0Position(t *testing.T) {
	is := is.New(t)
	e := newSrcEnv(t)
	newPos := e.firstRun()

	p, err := source.ParseSDKPosition(newPos)
	is.NoErr(err)
	is.Equal(p.Version, source.PositionVersion)
	is.True(p.TopicID != "")
	is.True(p.Timestamp != 0)

	// Exactly the bytes of a position from the release before this one.
	v0, err := json.Marshal(struct {
		GroupID   string
		Topic     string
		Partition int32
		Offset    int64
	}{p.GroupID, p.Topic, p.Partition, p.Offset})
	is.NoErr(err)
	is.Equal(string(v0), fmt.Sprintf(`{"GroupID":%q,"Topic":%q,"Partition":0,"Offset":4}`, p.GroupID, p.Topic))

	e.produce(5, 6)
	_, err = e.open(v0, nil)
	var ce *common.CodedError
	is.True(errors.As(err, &ce))
	is.Equal(ce.Code, source.CodeTopicIdentityUnproven)
	t.Logf("refused with: %v", err)

	s, err := e.open(v0, map[string]string{"allowSourceReset": "true"})
	is.NoErr(err)
	last := readAck(t, s, 2)
	is.NoErr(s.Teardown(context.Background()))

	got, err := source.ParseSDKPosition(last)
	is.NoErr(err)
	is.Equal(got.Offset, int64(6))
	is.Equal(got.Version, source.PositionVersion)
	is.Equal(got.TopicID, p.TopicID)

	// The new position is complete: no waiver needed.
	s, err = e.open(last, nil)
	is.NoErr(err)
	is.NoErr(s.Teardown(context.Background()))
}

// Downgrade: the newest position, read by the struct the previous release
// used, gives the same place to resume from.
func TestSource_PositionIsReadableByThePreviousRelease(t *testing.T) {
	is := is.New(t)
	e := newSrcEnv(t)
	pos := e.firstRun()
	var old struct {
		GroupID   string
		Topic     string
		Partition int32
		Offset    int64
	}
	is.NoErr(json.Unmarshal(pos, &old))
	is.Equal(old.Topic, srcEnvTopic)
	is.Equal(old.Offset, int64(4))
}

// Three partitions, five records each, all read and acknowledged, then a group
// offset of a partition other than the last record's is moved while stopped.
func TestSource_Open_OtherPartitionGroupResetIsRefused(t *testing.T) {
	is := is.New(t)
	e := newSrcEnvParts(t, 3)
	e.producePartitions(3, 5)
	s, err := e.open(nil, nil)
	is.NoErr(err)
	pos := readAck(t, s, 15)
	is.NoErr(s.Teardown(context.Background()))

	p, err := source.ParseSDKPosition(pos)
	is.NoErr(err)
	is.Equal(len(p.Offsets[srcEnvTopic]), 3)
	for _, d := range p.Offsets[srcEnvTopic] {
		is.Equal(d, int64(4))
	}
	// Move the group forward on a partition the last record is not from.
	other := (p.Partition + 1) % 3
	e.producePartitions(3, 10)
	adm, closeAdm := e.admin()
	defer closeAdm()
	offs := kadm.Offsets{}
	offs.Add(kadm.Offset{Topic: srcEnvTopic, Partition: other, At: 15, LeaderEpoch: -1})
	_, err = adm.CommitOffsets(context.Background(), p.GroupID, offs)
	is.NoErr(err)

	_, err = e.open(pos, nil)
	var ce *common.CodedError
	is.True(errors.As(err, &ce))
	is.Equal(ce.Code, source.CodeGroupOffsetAhead)
	is.True(strings.Contains(err.Error(), fmt.Sprintf("partition %d", other)))

	s, err = e.open(pos, map[string]string{"allowSourceReset": "true"})
	is.NoErr(err)
	is.NoErr(s.Teardown(context.Background()))
}

// Upgrade: a position from before positions carried every partition. On a
// single partition topic it proves everything and resumes; on three partitions
// it cannot, so it refuses once, and the waiver makes every later position
// complete.
func TestSource_Open_UpgradeFromV0MultiPartition(t *testing.T) {
	is := is.New(t)
	e := newSrcEnvParts(t, 3)
	e.producePartitions(3, 5)
	s, err := e.open(nil, nil)
	is.NoErr(err)
	pos := readAck(t, s, 15)
	is.NoErr(s.Teardown(context.Background()))
	p, err := source.ParseSDKPosition(pos)
	is.NoErr(err)

	// Exactly the bytes of a position from before this change.
	v0, err := json.Marshal(struct {
		GroupID   string
		Topic     string
		Partition int32
		Offset    int64
	}{p.GroupID, p.Topic, p.Partition, p.Offset})
	is.NoErr(err)

	_, err = e.open(v0, nil)
	var ce *common.CodedError
	is.True(errors.As(err, &ce))
	is.Equal(ce.Code, source.CodeTopicIdentityUnproven)
	t.Logf("refused with: %v", err)

	e.producePartitions(3, 10) // offsets 5 to 14 on every partition... plus the first five again
	s, err = e.open(v0, map[string]string{"allowSourceReset": "true"})
	is.NoErr(err)
	last := readAck(t, s, 3)
	is.NoErr(s.Teardown(context.Background()))
	got, err := source.ParseSDKPosition(last)
	is.NoErr(err)
	is.Equal(got.Version, source.PositionVersion)
	is.Equal(len(got.Offsets[srcEnvTopic]), 3)

	// And the next restart, on the new position, passes without the waiver.
	s, err = e.open(last, nil)
	is.NoErr(err)
	is.NoErr(s.Teardown(context.Background()))
}
