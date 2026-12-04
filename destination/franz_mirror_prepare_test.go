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
	"testing"
	"time"

	"github.com/conduitio/conduit-commons/opencdc"
	"github.com/conduitio/conduit-connector-kafka/mirror"
	"github.com/matryer/is"
)

// TestFranzProducer_Mirror_PrepareFailureAcksNothing is the regression test
// for the sev-0 bug where produceMirror returned the index of the record that
// failed to prepare. The SDK acks records[:n] for a returned n, but in mirror
// mode every record is prepared before any is produced, so records[:i] were
// acked without ever being written (Invariant 1). No broker is needed: the
// failure happens before the client is used, so the client is nil.
func TestFranzProducer_Mirror_PrepareFailureAcksNothing(t *testing.T) {
	const topic = "mirror-topic"

	valid := func() opencdc.Record {
		return opencdc.Record{
			Key:      opencdc.RawData("k"),
			Payload:  opencdc.Change{After: opencdc.RawData("v")},
			Metadata: validMirrorMetadata(),
		}
	}
	bad := valid()
	delete(bad.Metadata, mirror.Headers) // buildMirrorRecord fails: headers missing

	for _, badAt := range []int{0, 1, 2} {
		records := []opencdc.Record{valid(), valid(), valid()}
		records[badAt] = bad

		p := &FranzProducer{
			mirror:         true,
			defaultTopic:   topic,
			produceTimeout: time.Minute,
			// Seeded so the partition check does not need a broker.
			partitions: map[string]int32{topic: 3},
			closed:     make(chan struct{}),
			// The topic configuration check is opted out of (it needs a
			// broker); the failure under test happens before it anyway.
			allowUncheckedTopicConfig: true,
			now:                       time.Now,
			refreshInterval:           time.Minute,
			uncheckedWarned:           map[string]time.Time{},
		}

		n, err := p.Produce(context.Background(), records)
		is := is.New(t)
		is.True(err != nil)
		is.True(errors.Is(err, ErrCodeHeadersMissing))
		// Nothing was produced, so nothing may be reported as written.
		is.Equal(n, 0)
	}
}
