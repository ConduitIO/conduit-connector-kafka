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

package source

import (
	"context"
	"errors"
	"time"

	"github.com/conduitio/conduit-connector-kafka/common"
	sdk "github.com/conduitio/conduit-connector-sdk"
)

type Config struct {
	sdk.DefaultSourceMiddleware
	common.Config

	// Topics is a comma separated list of Kafka topics to read from.
	Topics []string `json:"topics" validate:"required"`
	// ReadFromBeginning determines from whence the consumer group should begin
	// consuming when it finds a partition without a committed offset. If this
	// options is set to true it will start with the first message in that
	// partition.
	ReadFromBeginning bool `json:"readFromBeginning"`
	// GroupID defines the consumer group id.
	GroupID string `json:"groupID"`
	// RetryGroupJoinErrors determines whether the connector will continually retry on group join errors.
	RetryGroupJoinErrors bool `json:"retryGroupJoinErrors" default:"true"`
	// CommitOffsetsSize defines the maximum number of consumed offsets to be committed at a time.
	CommitOffsetsSize int `json:"commitOffsetsSize" default:"1000" validate:"gt=-1"`
	// CommitOffsetsDelay defines how often consumed offsets should be committed.
	CommitOffsetsDelay time.Duration `json:"commitOffsetsDelay" default:"5s"`
	// EmitMirrorMetadata, when true, additionally emits lossless mirror
	// metadata on every record: kafka.partition, kafka.partitions, kafka.offset,
	// kafka.timestamp, kafka.timestamp.type, kafka.headers, kafka.key.null and
	// kafka.value.null. It is off by default because metadata is carried to
	// every destination, and destinations that serialize it write different
	// bytes for pipelines that never asked for mirroring. Enable it together
	// with the destination's mirror option to preserve header, partition and
	// timestamp across a Kafka-to-Kafka copy.
	EmitMirrorMetadata bool `json:"emitMirrorMetadata"`
	// AllowSourceReset is UNSAFE. On restart the source refuses to continue
	// when the topic or the consumer group is no longer what Conduit's stored
	// position was read from, or the position cannot prove it: the topic was
	// deleted and created again or is gone, the records after the position
	// were deleted by retention, the group was deleted or its committed
	// offset moved ahead of the position, or the position was written before
	// it carried the proof (error codes KAFKA_SOURCE_TOPIC_RECREATED,
	// KAFKA_SOURCE_TOPIC_MISSING, KAFKA_SOURCE_POSITION_BELOW_LOG_START,
	// KAFKA_SOURCE_GROUP_OFFSETS_MISSING, KAFKA_SOURCE_GROUP_OFFSET_AHEAD,
	// KAFKA_SOURCE_TOPIC_IDENTITY_UNPROVEN and
	// KAFKA_SOURCE_PARTITION_STATE_UNPROVEN). It also lets a running source
	// continue when the broker no longer has the offset it needs next
	// (KAFKA_SOURCE_OFFSET_OUT_OF_RANGE). It does not waive
	// KAFKA_SOURCE_STATE_UNVERIFIABLE: a broker that cannot answer is retried,
	// not overridden. Setting this to true accepts the broker's current state
	// instead: the source continues from the group's committed offset or, with
	// none, from readFromBeginning. Records can be skipped or delivered a second
	// time. It stays in force for as long as it is set and logs a warning on
	// every start: use it once, for an intended reset, then remove it.
	AllowSourceReset bool `json:"allowSourceReset"`
}

func (c *Config) Validate(ctx context.Context) error {
	var multierr []error

	err := c.Config.Validate(ctx)
	if err != nil {
		multierr = append(multierr, err)
	}

	err = c.DefaultSourceMiddleware.Validate(ctx)
	if err != nil {
		multierr = append(multierr, err)
	}

	return errors.Join(multierr...)
}
