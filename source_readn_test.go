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
	"testing"
	"time"

	"github.com/conduitio/conduit-commons/opencdc"
	"github.com/conduitio/conduit-connector-kafka/source"
	"github.com/conduitio/conduit-connector-kafka/test"
	sdk "github.com/conduitio/conduit-connector-sdk"
	"github.com/matryer/is"
	"github.com/twmb/franz-go/pkg/kgo"
	"go.uber.org/mock/gomock"
)

// sourceRecords builds n consumed records with distinct offsets.
func sourceRecords(topic string, n int) []*source.Record {
	recs := make([]*source.Record, n)
	for i := range recs {
		recs[i] = (*source.Record)(&kgo.Record{
			Topic:     topic,
			Partition: 0,
			Offset:    int64(i),
			Key:       []byte(fmt.Sprintf("key-%d", i)),
			Value:     []byte(fmt.Sprintf("value-%d", i)),
			Timestamp: time.Unix(1700000000, 0),
			Headers:   []kgo.RecordHeader{{Key: "h", Value: []byte(fmt.Sprintf("%d", i))}},
		})
	}
	return recs
}

func testSource(t *testing.T, consumer source.Consumer) *Source {
	t.Helper()
	return &Source{
		consumer: consumer,
		config:   test.ParseConfigMap[source.Config](t, test.SourceConfigMap(t, false, false)),
	}
}

// The source must implement ReadN: without it the SDK logs "source does not
// support batch reads" and falls back to one Read per record.
func TestSource_ImplementsReadN(t *testing.T) {
	is := is.New(t)
	ctrl := gomock.NewController(t)

	consumerMock := source.NewMockConsumer(ctrl)
	consumerMock.EXPECT().ConsumeN(gomock.Any(), 1).Return(sourceRecords("foo", 1), nil)

	recs, err := testSource(t, consumerMock).ReadN(context.Background(), 1)
	is.NoErr(err)
	is.True(!errors.Is(err, sdk.ErrUnimplemented))
	is.Equal(len(recs), 1)
}

// A batch keeps the consumer's order, and every record owns its own position
// and metadata map: the SDK may still hold an earlier batch while the next
// read runs, so sharing either would corrupt records in flight (invariant 3).
func TestSource_ReadN_OrderAndOwnership(t *testing.T) {
	is := is.New(t)
	ctrl := gomock.NewController(t)

	want := sourceRecords("foo", 5)
	consumerMock := source.NewMockConsumer(ctrl)
	consumerMock.EXPECT().ConsumeN(gomock.Any(), 10).Return(want, nil)

	recs, err := testSource(t, consumerMock).ReadN(context.Background(), 10)
	is.NoErr(err)
	is.Equal(len(recs), len(want))

	for i, got := range recs {
		is.Equal(got.Operation, opencdc.OperationCreate)
		is.Equal(got.Key, opencdc.RawData(want[i].Key))

		// Order preserved, record by record.
		pos, err := source.ParseSDKPosition(got.Position)
		is.NoErr(err)
		is.Equal(pos.Offset, want[i].Offset)
		is.Equal(pos.Topic, want[i].Topic)

		if i == 0 {
			continue
		}
		// Distinct metadata maps and distinct position buffers.
		is.True(!sameMetadata(recs[i-1].Metadata, got.Metadata))
		is.True(&recs[i-1].Position[0] != &got.Position[0])
	}
}

// sameMetadata reports whether a and b are the same map.
func sameMetadata(a, b opencdc.Metadata) bool {
	const probe = "__probe__"
	a[probe] = "1"
	_, ok := b[probe]
	delete(a, probe)
	return ok
}

func TestSource_ReadN_ErrorWrapped(t *testing.T) {
	is := is.New(t)
	ctrl := gomock.NewController(t)

	consumerMock := source.NewMockConsumer(ctrl)
	consumerMock.EXPECT().ConsumeN(gomock.Any(), 5).Return(nil, sdk.ErrBackoffRetry)

	recs, err := testSource(t, consumerMock).ReadN(context.Background(), 5)
	is.Equal(len(recs), 0)
	// The SDK's read loop matches on this, so the wrapping must keep it.
	is.True(errors.Is(err, sdk.ErrBackoffRetry))
}

// The source pins its own batch defaults, so a pipeline that configures
// nothing still reads in batches.
func TestSource_BatchDefaults(t *testing.T) {
	is := is.New(t)

	cfg := newSource().Config().(*source.Config)
	is.True(cfg.BatchSize != nil)
	is.Equal(*cfg.BatchSize, defaultBatchSize)
	is.True(cfg.BatchDelay != nil)
	is.Equal(*cfg.BatchDelay, defaultBatchDelay)

	// Every source needs its own copies: shared pointers would let one
	// pipeline's configuration overwrite another's.
	otherCfg := newSource().Config().(*source.Config)
	is.True(cfg.BatchSize != otherCfg.BatchSize)
	is.True(cfg.BatchDelay != otherCfg.BatchDelay)
}
