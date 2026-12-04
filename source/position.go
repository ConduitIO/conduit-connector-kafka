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
	"fmt"
	"time"

	"github.com/conduitio/conduit-commons/opencdc"
	"github.com/goccy/go-json"
)

// PositionVersion is the version of the position format this build writes.
//
//   - 0 (no "v" key): GroupID, Topic, Partition, Offset. Written by every
//     release before the source verified its state on restart.
//   - 2: adds TopicID and Timestamp, which Preflight uses to detect a topic
//     that was deleted and created again under the same name, and Offsets,
//     the last delivered offset of every partition, which it uses to check
//     the group's committed offsets of the partitions the position's own
//     record is not from. Version 1 was never written, and no release wrote a
//     version 2 position without Offsets, so a position without them is read
//     as version 0 whatever its number says.
//
// Size: Offsets costs one number per partition, about 8 bytes at seven-digit
// offsets: roughly 100 bytes at 12 partitions and 8 KB at 1,000 (measured by
// TestPosition_SizeWithManyPartitions).
//
// Compatibility (CLAUDE.md, serialized formats): this build reads every
// version up to PositionVersion and rejects a newer one with a coded error,
// because guessing at a format that may carry a safety field is how a record
// gets skipped. An older build reads a version 2 position, since it ignores
// keys it does not know, and resumes exactly as it always did, without the
// new checks. Downgrading therefore loses the protection, never the position.
const PositionVersion = 2

// Position is the source position of one record: where in which topic and
// partition the record was, plus what is needed to recognise the topic again.
type Position struct {
	GroupID   string
	Topic     string
	Partition int32
	Offset    int64

	// Version is the position format version, 0 for positions written before
	// versioning. See [PositionVersion].
	Version int `json:"v,omitempty"`
	// TopicID is the broker's ID of Topic when the record was read (base64),
	// empty on brokers that report none (Redpanda) and in version 0 positions.
	TopicID string `json:"topicId,omitempty"`
	// Timestamp is the record's timestamp in milliseconds. On a broker with no
	// topic IDs it is compared with the record now at Offset: a topic that was
	// recreated and refilled past Offset holds a different record there.
	Timestamp int64 `json:"ts,omitempty"`
	// Offsets is, per topic, the last offset delivered from every partition
	// (index = partition) as of this record, [OffsetUntracked] for a
	// partition not tracked yet. Conduit stores the position of the last
	// record it acknowledged, and acknowledgements arrive in delivery order, so
	// the stored Offsets are exactly what was delivered and acknowledged. Open
	// checks the group's committed offset and the log of every partition
	// against them, which the single Partition/Offset above cannot do for the
	// partitions the last record was not from. Absent in positions written
	// before it existed.
	Offsets map[string][]int64 `json:"offs,omitempty"`
	// Anchor is the last record of this record's partition that a check
	// verified against the broker (the topic it was read from is still the
	// topic), as opposed to this record itself, which may have been read from a
	// topic recreated since. On a broker without topic IDs it is what lets Open
	// notice a recreation that happened while the source ran, after which the
	// stored position is made of the new topic's records. Absent until the
	// first check passed.
	Anchor *Anchor `json:"anchor,omitempty"`
}

// Anchor is a record of a partition, named by offset and timestamp.
type Anchor struct {
	Offset    int64 `json:"o"`
	Timestamp int64 `json:"t"`
}

// ParseSDKPosition decodes a position written by this or an earlier release.
func ParseSDKPosition(sdkPos opencdc.Position) (Position, error) {
	var p Position
	err := json.Unmarshal(sdkPos, &p)
	if err != nil {
		return p, fmt.Errorf("invalid position: %w", err)
	}
	if p.Version > PositionVersion {
		return p, newCodedError(CodePositionVersionUnsupported, "position",
			fmt.Sprintf("the stored position has format version %d, this connector reads up to %d", p.Version, PositionVersion),
			"upgrade the connector to the version that wrote the position, or restore the connector version that did", ErrPositionVersionUnsupported)
	}
	return p, nil
}

func (p Position) ToSDKPosition() opencdc.Position {
	b, err := json.Marshal(p)
	if err != nil {
		// this error should not be possible
		panic(fmt.Errorf("error marshaling position to JSON: %w", err))
	}
	return b
}

// PositionTimestamp is t in milliseconds for a position, or 0 (unknown) for a
// record without a timestamp, whose zero time.Time would otherwise be written
// as a large negative number.
func PositionTimestamp(t time.Time) int64 {
	if t.IsZero() {
		return 0
	}
	return t.UnixMilli()
}
