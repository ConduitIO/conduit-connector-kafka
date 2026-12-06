// Copyright © 2022 Meroxa, Inc.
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
	"time"

	"github.com/conduitio/conduit-commons/opencdc"
	"github.com/conduitio/conduit-connector-kafka/destination"
	sdk "github.com/conduitio/conduit-connector-sdk"
)

type Destination struct {
	sdk.UnimplementedDestination

	producer destination.Producer
	config   destination.Config
}

// Destination batching defaults. FranzProducer.Produce already has a batch
// path: two or more records are produced asynchronously, every promise is
// collected, lingering is cut short so the batch is sent immediately, and the
// returned count is the index of the first failure in record order (Invariant
// 1). A single record instead takes the `len(records) == 1` fast path, which is
// a blocking ProduceSync — one broker round trip per record, with acks=all by
// default.
//
// The SDK's own default for sdk.batch.size is 0, i.e. batching OFF, and this
// connector never overrode it, so the engine handed the destination one record
// per Write and every record paid that synchronous round trip. The batch path
// and its linger handling existed and were unreachable at shipped defaults.
//
// defaultDestinationBatchSize is 1000, matching the source's own default (source.go), so
// a Kafka-to-Kafka pipeline reads and writes the same batch size. It must not
// exceed the paired source's read size: arch-v2's funnel flushes on the first
// trigger it reaches, so a threshold above one read is never reached by a
// single read and the batch waits out sdk.batch.delay instead, making
// throughput readSize/delay. See
// docs/design-documents/20261129-funnel-flush-on-idle-and-the-ack-floor.md in
// ConduitIO/conduit.
//
// defaultDestinationBatchDelay bounds how long a trailing partial batch waits. It is not
// ProducerLinger: unlinger already cuts that short per Write, so this delay
// only governs when the engine hands a partial batch over at all.
const (
	defaultDestinationBatchSize  = 1000
	defaultDestinationBatchDelay = 100 * time.Millisecond
)

func NewDestination() sdk.Destination {
	return sdk.DestinationWithMiddleware(&Destination{
		config: destination.Config{
			DefaultDestinationMiddleware: sdk.DefaultDestinationMiddleware{
				// Read by conn-sdk-cli specgen, which writes them into
				// connector.yaml as the parameters' defaults, and by the
				// engine's resolveDestinationBatching, which takes the
				// pipeline's value first and this default second.
				DestinationWithBatch: sdk.DestinationWithBatch{
					BatchSize:  defaultDestinationBatchSize,
					BatchDelay: defaultDestinationBatchDelay,
				},
			},
		},
	})
}

func (d *Destination) Config() sdk.DestinationConfig {
	return &d.config
}

func (d *Destination) Open(ctx context.Context) error {
	if d.config.Mirror {
		// Invariant 3: with unbounded recovery, a produce error makes the
		// pipeline re-read and re-produce the same batch forever, appending the
		// records after the rejected one to the partition on every pass. The
		// refusal happens before anything is dialed or produced.
		// guard: mirror-recovery-unbounded tests=^TestMirrorOpenRefusesWithoutRecoveryBound$
		if err := d.config.CheckRecoveryBound(); err != nil {
			return err
		}
	}

	err := d.config.TryDial(ctx)
	if err != nil {
		return fmt.Errorf("failed to dial broker: %w", err)
	}

	// Assign only on success. NewFranzProducer returns a nil *FranzProducer
	// with its error, and storing that in the Producer interface gives a
	// non-nil interface holding a nil pointer: Teardown's nil check passes and
	// Close dereferences it. The engine tears a connector down after a failed
	// Open, so a refusal at Open (a coded error the operator needs to read) would
	// become a panic that hides it.
	producer, err := destination.NewFranzProducer(ctx, d.config)
	if err != nil {
		return fmt.Errorf("failed to create Kafka producer: %w", err)
	}
	d.producer = producer

	return nil
}

func (d *Destination) Write(ctx context.Context, records []opencdc.Record) (int, error) {
	return d.producer.Produce(ctx, records)
}

// Teardown shuts down the Kafka client. It is safe after an Open that failed
// at any point: whatever Open did not create is not closed.
func (d *Destination) Teardown(ctx context.Context) error {
	if d.producer != nil {
		err := d.producer.Close(ctx)
		if err != nil {
			return fmt.Errorf("failed closing Kafka producer: %w", err)
		}
	}
	return nil
}
