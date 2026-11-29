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
	"testing"
	"time"

	"github.com/conduitio/conduit-commons/config"
	"github.com/matryer/is"
)

// TestDestinationSpec_BatchingDefault guards the defaults set in
// NewDestination(). They are not cosmetic: the runtime applies defaults from
// the embedded spec, not from the struct, and Conduit's own
// resolveDestinationBatching reads the pipeline's value first and THIS SPEC
// DEFAULT second. With no default here the SDK's own 0 applies, batching is
// off, and the engine hands the destination one record per Write — which takes
// FranzProducer.Produce's `len(records) == 1` branch, a blocking ProduceSync,
// one broker round trip per record with acks=all.
func TestDestinationSpec_BatchingDefault(t *testing.T) {
	is := is.New(t)

	spec := Connector.NewSpecification()

	size := spec.DestinationParams["sdk.batch.size"]
	delay := spec.DestinationParams["sdk.batch.delay"]

	is.Equal(size.Default, "1000") // sdk.batch.size must default to 1000

	d, err := time.ParseDuration(delay.Default)
	is.NoErr(err)
	is.Equal(d, 100*time.Millisecond) // sdk.batch.delay must default to 100ms

	// What the SDK actually applies to a config that sets neither parameter.
	// This, not the struct literal, is what a running pipeline gets.
	applied := config.Config{}.ApplyDefaults(spec.DestinationParams)
	is.Equal(applied["sdk.batch.size"], "1000")
	d, err = time.ParseDuration(applied["sdk.batch.delay"])
	is.NoErr(err)
	is.Equal(d, 100*time.Millisecond)
}

// TestDestinationSpec_BatchingNotLargerThanSourceRead is the invariant behind
// the number. A destination default above the paired source's read size puts
// arch-v2 in the regime where no single read reaches the flush threshold, so
// the batch leaves only when the delay expires and throughput collapses to
// readSize/delay. Raising the destination default past the source's means
// accepting that, and this test is where to argue it.
func TestDestinationSpec_BatchingNotLargerThanSourceRead(t *testing.T) {
	is := is.New(t)

	// Both constants live in this package, so this compares the real values
	// rather than a copy.
	is.True(defaultDestinationBatchSize <= defaultBatchSize) // destination batch must not exceed the source read
	is.True(defaultDestinationBatchDelay > 0)                // a size-only default strands a partial batch
}

// TestDestinationSpec_SourceBatchingUnchanged pins the source side, so a future
// edit to the destination defaults cannot quietly move the source's. The source
// deliberately keeps delay 0 (the SDK's adaptive batching); a fixed window
// would add its delay to every read on a sparse topic.
func TestDestinationSpec_SourceBatchingUnchanged(t *testing.T) {
	is := is.New(t)

	spec := Connector.NewSpecification()
	is.Equal(spec.SourceParams["sdk.batch.size"].Default, "1000")

	d, err := time.ParseDuration(spec.SourceParams["sdk.batch.delay"].Default)
	is.NoErr(err)
	is.Equal(d, time.Duration(0)) // the source's adaptive batching must stay
}
