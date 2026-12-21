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

package kafka

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"testing"
	"time"

	"github.com/conduitio/conduit-commons/opencdc"
	"github.com/conduitio/conduit-connector-kafka/test"
	sdk "github.com/conduitio/conduit-connector-sdk"
	"github.com/matryer/is"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kfake"
	"github.com/twmb/franz-go/pkg/kgo"
)

const teardownTopic = "teardown"

// openKfakeSource opens the connector behind the SDK's real source middleware
// (the stack the plugin adapter calls) against an in-process broker. The Open
// ctx is never cancelled by the test: since SDK v0.18.4 the SDK cancels it at
// Teardown, and Teardown must work either way.
func openKfakeSource(t *testing.T, produce int) (sdk.Source, *kfake.Cluster, string) {
	t.Helper()
	is := is.New(t)

	cluster, err := kfake.NewCluster(kfake.NumBrokers(1), kfake.SeedTopics(1, teardownTopic))
	is.NoErr(err)
	t.Cleanup(cluster.Close)

	if produce > 0 {
		producer, err := kgo.NewClient(kgo.SeedBrokers(cluster.ListenAddrs()...))
		is.NoErr(err)
		defer producer.Close()
		recs := make([]*kgo.Record, produce)
		for i := range recs {
			recs[i] = &kgo.Record{Topic: teardownTopic, Value: []byte(fmt.Sprintf("v%d", i))}
		}
		is.NoErr(producer.ProduceSync(context.Background(), recs...).FirstErr())
	}

	cfg := test.SourceConfigMap(t, false, false)
	cfg["servers"] = cluster.ListenAddrs()[0]
	cfg["topics"] = teardownTopic
	cfg["groupID"] = "teardown-group"
	cfg["commitOffsetsDelay"] = "1h" // only Teardown (or the size) may commit

	underTest := NewSource()
	ctx := context.Background()
	is.NoErr(sdk.Util.ParseConfig(ctx, maps.Clone(cfg), underTest.Config(), Connector.NewSpecification().SourceParams))
	is.NoErr(underTest.Open(ctx, nil))
	return underTest, cluster, cfg["groupID"]
}

// A Read blocked on an empty topic must not keep Teardown waiting: the SDK
// cancels the read ctx and waits for Read to return, then calls our Teardown,
// which must close the client. The SDK's bound is 30s; the test requires far
// less.
func TestSource_Teardown_WhileReadBlocked(t *testing.T) {
	is := is.New(t)
	underTest, _, _ := openKfakeSource(t, 0)

	readDone := make(chan error, 1)
	go func() {
		_, err := underTest.Read(context.Background())
		readDone <- err
	}()
	time.Sleep(500 * time.Millisecond) // let the read reach the broker poll

	start := time.Now()
	err := underTest.Teardown(context.Background())
	is.NoErr(err)
	is.True(time.Since(start) < 10*time.Second)

	select {
	case err := <-readDone:
		is.True(err != nil) // the blocked Read ended with an error, not a record
	case <-time.After(10 * time.Second):
		t.Fatal("Read still blocked after Teardown")
	}

	// Open after Teardown must fail (SDK v0.18.4 contract).
	is.True(underTest.Open(context.Background(), nil) != nil)
}

// Invariant 1 at Teardown: records the destination acked are committed by
// Teardown (the timed flush is off), and nothing else is. Records read but not
// acked replay on the next run.
func TestSource_Teardown_CommitsAckedOnly(t *testing.T) {
	is := is.New(t)
	underTest, cluster, group := openKfakeSource(t, 3)

	ctx := context.Background()
	var recs []opencdc.Record
	for range 3 {
		rec, err := underTest.Read(ctx)
		is.NoErr(err)
		recs = append(recs, rec)
	}
	is.NoErr(underTest.Ack(ctx, recs[0].Position)) // ack 1 of 3
	is.NoErr(underTest.Teardown(ctx))

	admin, err := kgo.NewClient(kgo.SeedBrokers(cluster.ListenAddrs()...))
	is.NoErr(err)
	defer admin.Close()
	offs, err := kadm.NewClient(admin).FetchOffsets(ctx, group)
	is.NoErr(err)
	got, ok := offs.Lookup(teardownTopic, 0)
	is.True(ok)
	is.Equal(got.At, int64(1)) // committed offset = last acked + 1, not the 3 read
}

var _ = errors.New
