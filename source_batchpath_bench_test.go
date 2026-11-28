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

	"github.com/conduitio/conduit-commons/opencdc"
	sdk "github.com/conduitio/conduit-connector-sdk"
)

// The benchmarks here compare the two ways the SDK's batch middleware can get
// records out of this connector, at the same batch size:
//
//   - ReadN: the middleware calls Source.ReadN once per batch.
//   - Read (the fallback): Source.ReadN reports ErrUnimplemented, so the
//     middleware runs a reader goroutine that calls Source.Read once per
//     record and hands each one to the collector over a channel. That is what
//     this connector did before ReadN existed.
//
// Both run against a fake consumer, so what is measured is the middleware and
// connector path only: no broker, and none of the engine's per-pass cost.

// openSkippingSource lets the middleware drive a Source that already has its
// consumer set, by not dialling a broker in Open.
type openSkippingSource struct {
	*Source
}

func (openSkippingSource) Open(context.Context, opencdc.Position) error { return nil }

// readOnlySource is what this connector looked like to the SDK before ReadN:
// ReadN reports ErrUnimplemented and the middleware falls back to Read.
type readOnlySource struct {
	openSkippingSource
}

func (readOnlySource) ReadN(context.Context, int) ([]opencdc.Record, error) {
	return nil, fmt.Errorf("action %q: %w", "ReadN", sdk.ErrUnimplemented)
}

// benchBatchPath reads b.N records through the batch middleware in batches of
// size, and reports the cost per record.
func benchBatchPath(b *testing.B, impl sdk.Source, size int) {
	b.Helper()

	batchSize := size
	batchDelay := time.Duration(0)
	mw := (&sdk.SourceWithBatch{BatchSize: &batchSize, BatchDelay: &batchDelay}).Wrap(impl)

	ctx := context.Background()
	if err := mw.Open(ctx, nil); err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() { _ = mw.Teardown(ctx) })

	// Warm up: the fallback path only switches to its reader goroutine after
	// the first ReadN reports ErrUnimplemented.
	if _, err := mw.ReadN(ctx, size); err != nil {
		b.Fatal(err)
	}

	b.ReportAllocs()
	b.ResetTimer()
	read := 0
	for read < b.N {
		recs, err := mw.ReadN(ctx, size)
		if err != nil {
			b.Fatal(err)
		}
		if len(recs) == 0 {
			b.Fatal("empty batch")
		}
		read += len(recs)
	}
	b.StopTimer()
	b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(read), "ns/record")
}

// BenchmarkBatchPath_ReadN is the connector with ReadN implemented.
func BenchmarkBatchPath_ReadN(b *testing.B) {
	for _, size := range []int{100, 1000} {
		b.Run(fmt.Sprintf("size=%d", size), func(b *testing.B) {
			benchBatchPath(b, openSkippingSource{newBenchSource()}, size)
		})
	}
}

// BenchmarkBatchPath_ReadFallback is the same connector as the SDK saw it
// before ReadN: one Read per record, over a channel.
func BenchmarkBatchPath_ReadFallback(b *testing.B) {
	for _, size := range []int{100, 1000} {
		b.Run(fmt.Sprintf("size=%d", size), func(b *testing.B) {
			benchBatchPath(b, readOnlySource{openSkippingSource{newBenchSource()}}, size)
		})
	}
}
