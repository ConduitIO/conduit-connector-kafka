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
	"testing"

	"github.com/goccy/go-json"
	"github.com/matryer/is"
)

// legacyPosition is the struct earlier releases decoded positions into.
type legacyPosition struct {
	GroupID   string
	Topic     string
	Partition int32
	Offset    int64
}

func TestPosition_ReadsVersion0(t *testing.T) {
	is := is.New(t)
	// Exactly what a release before position versioning wrote.
	raw := []byte(`{"GroupID":"g","Topic":"t","Partition":3,"Offset":41}`)
	p, err := ParseSDKPosition(raw)
	is.NoErr(err)
	is.Equal(p, Position{GroupID: "g", Topic: "t", Partition: 3, Offset: 41})
	is.Equal(p.Version, 0)
	is.Equal(p.TopicID, "")
}

func TestPosition_RoundTrip(t *testing.T) {
	is := is.New(t)
	in := Position{GroupID: "g", Topic: "t", Partition: 3, Offset: 41, Version: PositionVersion, TopicID: "AAAA", Timestamp: 1700000000000}
	out, err := ParseSDKPosition(in.ToSDKPosition())
	is.NoErr(err)
	is.Equal(out, in)
}

// Downgrade: an older connector reads a new position and resumes exactly as it
// always did.
func TestPosition_OlderReaderIgnoresNewFields(t *testing.T) {
	is := is.New(t)
	in := Position{GroupID: "g", Topic: "t", Partition: 3, Offset: 41, Version: PositionVersion, TopicID: "AAAA", Timestamp: 1700000000000}
	var old legacyPosition
	is.NoErr(json.Unmarshal(in.ToSDKPosition(), &old))
	is.Equal(old, legacyPosition{GroupID: "g", Topic: "t", Partition: 3, Offset: 41})
}

func TestPosition_RejectsNewerVersion(t *testing.T) {
	_, err := ParseSDKPosition([]byte(`{"GroupID":"g","Topic":"t","Partition":0,"Offset":1,"v":3}`))
	wantCode(t, err, CodePositionVersionUnsupported, ErrPositionVersionUnsupported)
}
