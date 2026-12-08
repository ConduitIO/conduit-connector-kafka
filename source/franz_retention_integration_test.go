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
	"testing"
	"time"

	"github.com/conduitio/conduit-connector-kafka/test"
	"github.com/matryer/is"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
)

// TestFranzConsumer_Integration_RetentionOvertaking runs on a real broker (Apache
// Kafka and Redpanda in CI) what a topic's retention does to a pipeline that
// stalls: the consumer has read to offset 4 and a few records beyond it are
// buffered when the destination stalls; the log then loses offsets 5 to 19.
// DeleteRecords moves the log start exactly as retention does, without
// waiting for the broker's cleaner. The same case with real retention (a
// retention.ms of 1 s) was run by hand, see the pull request.
func TestFranzConsumer_Integration_RetentionOvertaking(t *testing.T) {
	t.Parallel()
	is := is.New(t)
	ctx := context.Background()

	cfg := test.ParseConfigMap[Config](t, test.SourceConfigMap(t, false, false))
	cfg.ReadFromBeginning = true
	topic := cfg.Topics[0]
	test.CreateTopics(t, cfg.Servers, cfg.Topics)
	test.Produce(t, cfg.Servers, topic, test.GenerateFranzRecords(0, 4))

	c, err := NewFranzConsumer(ctx, cfg)
	is.NoErr(err)
	t.Cleanup(func() { _ = c.Close(ctx) })
	for i := 0; i < 5; i++ {
		cc, cancel := context.WithTimeout(ctx, 20*time.Second)
		_, err := c.Consume(cc)
		cancel()
		is.NoErr(err)
	}
	test.Produce(t, cfg.Servers, topic, test.GenerateFranzRecords(5, 9))
	time.Sleep(500 * time.Millisecond)

	kc := c.client.(*kgoClient)
	kc.PauseFetchTopics(topic)
	test.Produce(t, cfg.Servers, topic, test.GenerateFranzRecords(10, 24))
	cl, err := kgo.NewClient(kgo.SeedBrokers(cfg.Servers...), kgo.MetadataMinAge(100*time.Millisecond))
	is.NoErr(err)
	defer cl.Close()
	resp, err := kadm.NewClient(cl).DeleteRecords(ctx, kadm.Offsets{topic: {0: {Topic: topic, Partition: 0, At: 20}}})
	is.NoErr(err)
	is.NoErr(resp.Error())
	kc.ResumeFetchTopics(topic)

	next := int64(5)
	for {
		cc, cancel := context.WithTimeout(ctx, 20*time.Second)
		rec, err := c.Consume(cc)
		cancel()
		if err != nil {
			wantCode(t, err, CodeOffsetOutOfRange, ErrOffsetOutOfRange)
			t.Logf("stopped with: %v", err)
			return
		}
		// Without the fix this fails: offset 20 follows 9 and 10 to 19 are gone.
		is.Equal(rec.Offset, next) // offsets skipped without an error
		next = rec.Offset + 1
		is.True(next < 25) // never reached the end: the gap is an error
	}
}
