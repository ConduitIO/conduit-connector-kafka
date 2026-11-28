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
	"errors"
	"testing"
	"time"

	sdk "github.com/conduitio/conduit-connector-sdk"
	"github.com/matryer/is"
	"github.com/twmb/franz-go/pkg/kgo"
	"go.uber.org/mock/gomock"
)

// testFetch builds a fetch of one topic partition holding n records starting
// at startOffset.
func testFetch(topic string, partition int32, startOffset int64, n int) kgo.Fetch {
	recs := make([]*kgo.Record, n)
	for i := range recs {
		recs[i] = &kgo.Record{
			Topic:     topic,
			Partition: partition,
			Offset:    startOffset + int64(i),
			Key:       []byte("k"),
			Value:     []byte("v"),
			Timestamp: time.Unix(1700000000, 0),
		}
	}
	return kgo.Fetch{Topics: []kgo.FetchTopic{{
		Topic:      topic,
		Partitions: []kgo.FetchPartition{{Partition: partition, Records: recs}},
	}}}
}

// errFetch is the shape franz-go injects for an error with no records.
func errFetch(err error) kgo.Fetch {
	return kgo.Fetch{Topics: []kgo.FetchTopic{{
		Topic:      "",
		Partitions: []kgo.FetchPartition{{Partition: -1, Err: err}},
	}}}
}

// offsets of the records, for comparing order.
func offsets(recs []*Record) []int64 {
	out := make([]int64, len(recs))
	for i, r := range recs {
		out[i] = r.Offset
	}
	return out
}

func newTestConsumer(ctx context.Context, cl Client, commitSize int) *FranzConsumer {
	return &FranzConsumer{
		client:               cl,
		acker:                newBatchAcker(ctx, cl, commitSize, time.Hour), // no timed flush in tests
		iter:                 &kgo.FetchesRecordIter{},
		retryGroupJoinErrors: true,
	}
}

// ConsumeN must hand out the whole fetch that one blocking poll returned, not
// one record of it: that is the regression this connector carried while it
// implemented only Read.
func TestFranzConsumer_ConsumeN_DrainsWholeFetch(t *testing.T) {
	is := is.New(t)
	ctx := context.Background()

	cl := NewMockClient(gomock.NewController(t))
	cl.EXPECT().PollFetches(gomock.Any()).Return(kgo.Fetches{testFetch("t", 0, 0, 5)}).Times(1)
	cl.EXPECT().PollFetchesNonBlocking().Return(nil).Times(1)

	recs, err := newTestConsumer(ctx, cl, 1000).ConsumeN(ctx, 10)
	is.NoErr(err)
	is.Equal(offsets(recs), []int64{0, 1, 2, 3, 4})
}

// The order records are handed out in is the order the acker received them,
// which is what makes the FIFO ack contract hold (invariants 2 and 4).
func TestFranzConsumer_ConsumeN_IteratorOrderMatchesAckerOrder(t *testing.T) {
	is := is.New(t)
	ctx := context.Background()

	fetches := kgo.Fetches{
		{Topics: []kgo.FetchTopic{
			{Topic: "a", Partitions: []kgo.FetchPartition{
				{Partition: 0, Records: testFetch("a", 0, 10, 3).Topics[0].Partitions[0].Records},
				{Partition: 1, Records: testFetch("a", 1, 20, 2).Topics[0].Partitions[0].Records},
			}},
			{Topic: "b", Partitions: []kgo.FetchPartition{
				{Partition: 0, Records: testFetch("b", 0, 30, 4).Topics[0].Partitions[0].Records},
			}},
		}},
		testFetch("c", 7, 40, 2),
	}
	want := fetches.Records() // the order the acker is given

	cl := NewMockClient(gomock.NewController(t))
	cl.EXPECT().PollFetches(gomock.Any()).Return(fetches).Times(1)
	cl.EXPECT().PollFetchesNonBlocking().Return(nil).Times(1)

	recs, err := newTestConsumer(ctx, cl, 1000).ConsumeN(ctx, 100)
	is.NoErr(err)
	is.Equal(len(recs), len(want))
	for i := range recs {
		// pointer identity: same record, same position in the sequence
		is.True((*kgo.Record)(recs[i]) == want[i])
	}
}

// A batch that hits n leaves the rest of the fetch in the iterator, and the
// next call continues exactly where it stopped: no record is skipped or
// repeated (invariant 3).
func TestFranzConsumer_ConsumeN_RemainderOnNextCall(t *testing.T) {
	is := is.New(t)
	ctx := context.Background()

	cl := NewMockClient(gomock.NewController(t))
	cl.EXPECT().PollFetches(gomock.Any()).Return(kgo.Fetches{testFetch("t", 0, 0, 5)}).Times(1)
	cl.EXPECT().PollFetchesNonBlocking().Return(nil).Times(1)
	c := newTestConsumer(ctx, cl, 1000)

	first, err := c.ConsumeN(ctx, 3)
	is.NoErr(err)
	is.Equal(offsets(first), []int64{0, 1, 2}) // no non-blocking poll needed

	second, err := c.ConsumeN(ctx, 3)
	is.NoErr(err)
	is.Equal(offsets(second), []int64{3, 4})
}

// The top-up takes what the client buffered since the blocking poll, without
// waiting for the broker, and stops as soon as nothing is queued.
func TestFranzConsumer_ConsumeN_TopsUpFromBufferedFetches(t *testing.T) {
	is := is.New(t)
	ctx := context.Background()

	cl := NewMockClient(gomock.NewController(t))
	cl.EXPECT().PollFetches(gomock.Any()).Return(kgo.Fetches{testFetch("t", 0, 0, 2)}).Times(1)
	cl.EXPECT().PollFetchesNonBlocking().Return(kgo.Fetches{testFetch("t", 0, 2, 2)}).Times(1)
	cl.EXPECT().PollFetchesNonBlocking().Return(nil).Times(1)

	recs, err := newTestConsumer(ctx, cl, 1000).ConsumeN(ctx, 10)
	is.NoErr(err)
	is.Equal(offsets(recs), []int64{0, 1, 2, 3})
}

// A fetch error on the top-up poll must not be swallowed and must not jump the
// queue: the records already in hand are returned first, the error lands on
// the next call.
func TestFranzConsumer_ConsumeN_TopUpErrorSurfacesAfterBatch(t *testing.T) {
	is := is.New(t)
	ctx := context.Background()
	boom := errors.New("fetch boom")

	cl := NewMockClient(gomock.NewController(t))
	cl.EXPECT().PollFetches(gomock.Any()).Return(kgo.Fetches{testFetch("t", 0, 0, 2)}).Times(1)
	cl.EXPECT().PollFetchesNonBlocking().Return(kgo.Fetches{errFetch(boom)}).Times(1)
	c := newTestConsumer(ctx, cl, 1000)

	recs, err := c.ConsumeN(ctx, 10)
	is.NoErr(err)
	is.Equal(offsets(recs), []int64{0, 1}) // delivered, not dropped

	// The stashed error is surfaced without another broker poll (the mock
	// allows no further PollFetches call).
	_, err = c.ConsumeN(ctx, 10)
	is.True(errors.Is(err, boom))

	// And it is surfaced once.
	is.True(c.pendingErr == nil)
}

// A group-session error on the top-up poll keeps the backoff-retry behaviour
// the blocking path has.
func TestFranzConsumer_ConsumeN_TopUpGroupErrorRetries(t *testing.T) {
	is := is.New(t)
	ctx := context.Background()

	cl := NewMockClient(gomock.NewController(t))
	cl.EXPECT().PollFetches(gomock.Any()).Return(kgo.Fetches{testFetch("t", 0, 0, 1)}).Times(1)
	cl.EXPECT().PollFetchesNonBlocking().
		Return(kgo.Fetches{errFetch(errors.New("unable to join group session: boom"))}).Times(1)
	c := newTestConsumer(ctx, cl, 1000)

	recs, err := c.ConsumeN(ctx, 10)
	is.NoErr(err)
	is.Equal(len(recs), 1)

	_, err = c.ConsumeN(ctx, 10)
	is.True(errors.Is(err, sdk.ErrBackoffRetry))
}

// An error on the blocking poll is returned as Consume returns it, with no
// batch.
func TestFranzConsumer_ConsumeN_BlockingErrorReturned(t *testing.T) {
	is := is.New(t)
	ctx := context.Background()

	cl := NewMockClient(gomock.NewController(t))
	cl.EXPECT().PollFetches(gomock.Any()).
		Return(kgo.Fetches{errFetch(errors.New("unable to join group session: boom"))}).Times(1)

	recs, err := newTestConsumer(ctx, cl, 1000).ConsumeN(ctx, 10)
	is.True(errors.Is(err, sdk.ErrBackoffRetry))
	is.Equal(len(recs), 0)
}

func TestFranzConsumer_ConsumeN_RejectsNonPositiveN(t *testing.T) {
	is := is.New(t)
	ctx := context.Background()
	cl := NewMockClient(gomock.NewController(t)) // no calls expected

	for _, n := range []int{0, -1} {
		recs, err := newTestConsumer(ctx, cl, 1000).ConsumeN(ctx, n)
		is.True(err != nil)
		is.Equal(len(recs), 0)
	}
}

// Invariant 1 and 2: acking k records of a batch commits exactly the first k
// records handed out, in order. A batched read must not let the acker commit
// past what the pipeline acked.
func TestFranzConsumer_ConsumeN_AcksCommitHandedOutPrefix(t *testing.T) {
	is := is.New(t)
	ctx := context.Background()

	var committed []*kgo.Record
	cl := NewMockClient(gomock.NewController(t))
	cl.EXPECT().PollFetches(gomock.Any()).Return(kgo.Fetches{testFetch("t", 0, 0, 5)}).Times(1)
	cl.EXPECT().CommitRecords(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).
		DoAndReturn(func(_ context.Context, rs ...*kgo.Record) error {
			committed = rs
			return nil
		}).Times(1)

	// commitOffsetsSize 3: the third ack flushes.
	c := newTestConsumer(ctx, cl, 3)
	recs, err := c.ConsumeN(ctx, 3)
	is.NoErr(err)
	is.Equal(len(recs), 3)

	for range recs {
		is.NoErr(c.Ack(ctx))
	}

	is.Equal(len(committed), 3)
	for i, r := range committed {
		is.True(r == (*kgo.Record)(recs[i])) // the records that were acked
	}
}
