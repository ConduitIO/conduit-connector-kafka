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

package source

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/conduitio/conduit-connector-kafka/common"
	"github.com/matryer/is"
	"github.com/twmb/franz-go/pkg/kfake"
	"github.com/twmb/franz-go/pkg/kgo"
)

const kfakeTopic = "readn"

// newKfakeConsumer starts an in-process broker with one partition of
// kfakeTopic and returns a consumer reading from the beginning, plus a
// function that writes n more records to it. It needs no Docker, so it runs in
// the normal test job.
func newKfakeConsumer(t *testing.T) (*FranzConsumer, func(n int)) {
	t.Helper()
	is := is.New(t)

	cluster, err := kfake.NewCluster(kfake.NumBrokers(1), kfake.SeedTopics(1, kfakeTopic))
	is.NoErr(err)
	t.Cleanup(cluster.Close)

	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	t.Cleanup(cancel)

	producer, err := kgo.NewClient(kgo.SeedBrokers(cluster.ListenAddrs()...))
	is.NoErr(err)
	t.Cleanup(producer.Close)

	written := 0
	produce := func(n int) {
		t.Helper()
		recs := make([]*kgo.Record, n)
		for i := range recs {
			recs[i] = &kgo.Record{
				Topic: kfakeTopic,
				Key:   []byte(fmt.Sprintf("key-%d", written+i)),
				Value: []byte(fmt.Sprintf("value-%d", written+i)),
			}
		}
		written += n
		is.NoErr(producer.ProduceSync(ctx, recs...).FirstErr())
	}

	cons, err := NewFranzConsumer(ctx, Config{
		Config:             common.Config{Servers: cluster.ListenAddrs()},
		Topics:             []string{kfakeTopic},
		GroupID:            "readn-group",
		ReadFromBeginning:  true,
		CommitOffsetsSize:  1000,
		CommitOffsetsDelay: time.Hour, // never flush on a timer in this test
	})
	is.NoErr(err)
	t.Cleanup(func() { _ = cons.Close(context.Background()) })
	return cons, produce
}

// Against a real broker protocol, ConsumeN must hand over the records of a
// fetch in one call, in offset order, exactly once.
func TestFranzConsumer_ConsumeN_KfakeBatches(t *testing.T) {
	is := is.New(t)
	const total = 500

	cons, produce := newKfakeConsumer(t)
	produce(total)

	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	var (
		got      []int64
		maxBatch int
		calls    int
	)
	for len(got) < total {
		recs, err := cons.ConsumeN(ctx, 1000)
		is.NoErr(err)
		is.True(len(recs) > 0) // never an empty batch with a nil error
		maxBatch = max(maxBatch, len(recs))
		calls++
		got = append(got, offsets(recs)...)
	}

	// Every record once, in order, no gaps.
	is.Equal(len(got), total)
	for i, off := range got {
		is.Equal(off, int64(i))
	}
	// The point of ReadN: 500 records in 500 calls would mean the fetched
	// batch was taken apart again.
	is.True(maxBatch > 1)
	is.True(calls < total)
	t.Logf("read %d records in %d calls, largest batch %d", total, calls, maxBatch)
}

// A sparse topic must not wait for the batch to fill. With the group session
// already joined, a single available record comes back as a batch of one
// straight away, which is what keeps latency unchanged with a batch default of
// 1000.
func TestFranzConsumer_ConsumeN_KfakeShortBatchReturnsPromptly(t *testing.T) {
	is := is.New(t)

	cons, produce := newKfakeConsumer(t)
	produce(1)

	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	// Joining the group is what takes time here, not the batch; do it first.
	first, err := cons.ConsumeN(ctx, 1000)
	is.NoErr(err)
	is.Equal(len(first), 1)

	produce(1)
	start := time.Now()
	recs, err := cons.ConsumeN(ctx, 1000)
	elapsed := time.Since(start)
	is.NoErr(err)
	is.Equal(len(recs), 1) // one record available, one record returned
	is.True(elapsed < 5*time.Second)
	t.Logf("single available record returned in %s", elapsed)
}
