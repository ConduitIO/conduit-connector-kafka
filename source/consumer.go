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

//go:generate mockgen -destination consumer_mock.go -package source -mock_names=Consumer=MockConsumer . Consumer

package source

import (
	"context"

	"github.com/twmb/franz-go/pkg/kgo"
)

// Consumer is a kafka consumer.
type Consumer interface {
	// Consume returns the next message from the configured topic. Waits until a
	// message is available or until the context is canceled.
	Consume(context.Context) (*Record, error)
	// ConsumeN returns between 1 and n messages, in the same order Consume
	// would return them one at a time. It waits for the first message, then
	// takes what is already fetched without waiting for more, so it returns a
	// short batch rather than holding records back. n must be greater than 0.
	ConsumeN(ctx context.Context, n int) ([]*Record, error)
	// Ack commits the offset to Kafka.
	Ack(context.Context) error
	// Close this consumer and the associated resources.
	Close(context.Context) error
	// PartitionCount returns the number of partitions in the topic, used for
	// the kafka.partitions mirror metadata.
	PartitionCount(context.Context, string) (int32, error)
}

type Record kgo.Record
