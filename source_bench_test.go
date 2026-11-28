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
	"fmt"
	"testing"
	"time"

	"github.com/conduitio/conduit-connector-kafka/source"
	"github.com/twmb/franz-go/pkg/kgo"
)

// fakeConsumer is a source.Consumer that serves pre-built records so the Read
// and ReadN conversion paths can be benchmarked in isolation (no network).
type fakeConsumer struct {
	rec *source.Record
	// batch is what ConsumeN hands out, truncated to n. It stands for a fetch
	// that is already in memory, which is what ConsumeN drains.
	batch []*source.Record
}

func (f *fakeConsumer) Consume(context.Context) (*source.Record, error) { return f.rec, nil }

func (f *fakeConsumer) ConsumeN(_ context.Context, n int) ([]*source.Record, error) {
	if n > len(f.batch) {
		n = len(f.batch)
	}
	return f.batch[:n], nil
}

func (f *fakeConsumer) Ack(context.Context) error   { return nil }
func (f *fakeConsumer) Close(context.Context) error { return nil }
func (f *fakeConsumer) PartitionCount(context.Context, string) (int32, error) {
	return 1, nil
}

func buildSourceRecord(i int) *source.Record {
	r := &kgo.Record{
		Topic:     "bench-topic",
		Partition: 0,
		Offset:    int64(i),
		Key:       []byte(fmt.Sprintf("key-%d", i)),
		Value:     []byte(fmt.Sprintf("value-%d", i)),
		Timestamp: time.Unix(1700000000, 0),
		Headers: []kgo.RecordHeader{
			{Key: "h1", Value: []byte("v1")},
			{Key: "h2", Value: []byte("v2")},
		},
	}
	return (*source.Record)(r)
}

func newBenchSource() *Source {
	s := newSource()
	batch := make([]*source.Record, 1000)
	for i := range batch {
		batch[i] = buildSourceRecord(i)
	}
	s.consumer = &fakeConsumer{rec: buildSourceRecord(0), batch: batch}
	return s
}

// BenchmarkSourceRead measures the per-record cost of the kgo.Record→
// opencdc.Record conversion in Source.Read.
func BenchmarkSourceRead(b *testing.B) {
	s := newBenchSource()
	ctx := context.Background()

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := s.Read(ctx); err != nil {
			b.Fatal(err)
		}
	}
}

// BenchmarkSourceReadN measures the per-record cost of a batched read through
// the same conversion path. It is the connector's own cost only: the engine's
// fixed per-pass cost, which is what the batch actually amortizes, is not in
// this process.
func BenchmarkSourceReadN(b *testing.B) {
	for _, n := range []int{1, 10, 100, 1000} {
		b.Run(fmt.Sprintf("n=%d", n), func(b *testing.B) {
			s := newBenchSource()
			ctx := context.Background()

			b.ReportAllocs()
			b.ResetTimer()
			read := 0
			for read < b.N {
				recs, err := s.ReadN(ctx, n)
				if err != nil {
					b.Fatal(err)
				}
				read += len(recs)
			}
			b.StopTimer()
			// Report per record, not per call, so the sizes compare.
			b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(read), "ns/record")
		})
	}
}
