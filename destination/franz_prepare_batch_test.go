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
	"testing"

	"github.com/conduitio/conduit-commons/opencdc"
	"github.com/matryer/is"
)

func batchOf(n int) []opencdc.Record {
	recs := make([]opencdc.Record, n)
	for i := range recs {
		recs[i] = buildBenchRecord(i)
	}
	return recs
}

// TestPrepareBatch_MatchesSequential: for every size around the parallel
// threshold the batch is prepared in record order and byte-identical to what
// prepareRecord returns one record at a time.
func TestPrepareBatch_MatchesSequential(t *testing.T) {
	ctx := context.Background()
	p := newBenchProducer("bench-topic")
	for _, n := range []int{2, 63, parallelPrepareMin, 65, 255, 1000, 1001} {
		t.Run(fmt.Sprint(n), func(t *testing.T) {
			is := is.New(t)
			recs := batchOf(n)
			got, idx, err := p.prepareBatch(ctx, recs)
			is.NoErr(err)
			is.Equal(idx, -1)
			is.Equal(len(got), n)
			for i, r := range recs {
				want, err := p.prepareRecord(ctx, r)
				is.NoErr(err)
				is.Equal(got[i].Key, want.Key)
				is.Equal(got[i].Value, want.Value)
				is.Equal(got[i].Topic, want.Topic)
			}
		})
	}
}

// TestPrepareBatch_FirstFailureWins: with failures in several chunks the
// returned prefix ends at the LOWEST failing index, so the caller produces
// exactly the records the sequential loop would have (Invariant 1: the count
// of durable records is a prefix).
func TestPrepareBatch_FirstFailureWins(t *testing.T) {
	ctx := context.Background()
	for _, n := range []int{10, 500, 1000} {
		for _, fail := range [][]int{{0}, {n / 2}, {n - 1}, {n / 3, 2 * n / 3, n - 1}} {
			t.Run(fmt.Sprintf("n%d-%v", n, fail), func(t *testing.T) {
				is := is.New(t)
				bad := map[string]bool{}
				for _, f := range fail {
					bad[fmt.Sprintf("pos-%d", f)] = true
				}
				errBad := errors.New("bad record")
				p := newBenchProducer("bench-topic")
				p.getTopic = func(r opencdc.Record) (string, error) {
					if bad[string(r.Position)] {
						return "", errBad
					}
					return "bench-topic", nil
				}
				recs := batchOf(n)
				for i := range recs {
					recs[i].Position = opencdc.Position(fmt.Sprintf("pos-%d", i))
				}
				got, idx, err := p.prepareBatch(ctx, recs)
				is.True(errors.Is(err, errBad))
				is.Equal(idx, fail[0])
				is.Equal(len(got), fail[0])
				for i, g := range got {
					is.True(g != nil) // no hole in the prefix
					is.Equal(g.Topic, "bench-topic")
					_ = i
				}
			})
		}
	}
}

// BenchmarkPrepareBatch compares the old serial loop with prepareBatch on a
// 1000-record batch, the shipped destination batch size.
func BenchmarkPrepareBatch(b *testing.B) {
	ctx := context.Background()
	p := newBenchProducer("bench-topic")
	recs := batchOf(1000)

	b.Run("serial", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			for _, r := range recs {
				if _, err := p.prepareRecord(ctx, r); err != nil {
					b.Fatal(err)
				}
			}
		}
	})
	b.Run("prepareBatch", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			if _, _, err := p.prepareBatch(ctx, recs); err != nil {
				b.Fatal(err)
			}
		}
	})
}
