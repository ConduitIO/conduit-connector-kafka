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
	"sort"
	"sync"
	"time"

	sdk "github.com/conduitio/conduit-connector-sdk"
	"github.com/twmb/franz-go/pkg/kgo"
)

// stateCheckInterval is how often the running source re-verifies that its
// topics are the ones it started reading. It bounds how long records from a
// topic recreated under the same name can flow before the source stops.
const stateCheckInterval = 10 * time.Second

type partitionKey struct {
	topic     string
	partition int32
}

// stateMonitor watches for a source topic deleted and created again while the
// pipeline runs. Preflight cannot see that: the consumer carries on at its
// in-memory offset on the new topic, and on a broker with no topic IDs
// (Redpanda) nothing even raises an error. Measured against Redpanda
// v25.1.5 with the topic refilled past the consumer's offset: records before
// the offset were skipped without any error.
//
// Every interval it checks one partition (round robin) with the same rules
// Open applies to the stored position. The record it checks against is the one
// that passed the previous check, not the latest fetched: once a recreated
// topic has served a record, "the latest record" is that topic's own and
// matches it perfectly, so a check made against it would never fail. A claim
// is promoted to the newest observed record only after the check of the older
// claim has passed, and the newest record is read before that check starts, so
// a record the new topic served after the recreation can never become a claim
// without the old one having been checked against it first.
//
// A definitive finding is sticky: the consumer stops handing out records, and
// the acker stops committing, until the source is reopened, where Preflight
// decides (invariants 1 to 3). A check that cannot be answered, for example
// a broker that is unreachable, is logged and retried, because stopping a
// pipeline for a network blip would be its own outage.
type stateMonitor struct {
	v        verifier
	topicIDs map[string]string
	interval time.Duration

	mu sync.Mutex
	// verified is, per partition, the record the next check compares with the
	// broker; observed is the newest record fetched.
	verified map[partitionKey]recordClaim
	observed map[partitionKey]recordClaim
	next     int
	err      error

	failedCtx context.Context //nolint:containedctx // canceled on failure, used with context.AfterFunc
	fail      context.CancelFunc
}

type recordClaim struct {
	offset    int64
	timestamp int64
}

func newStateMonitor(v verifier, topicIDs map[string]string, interval time.Duration, resumed *Position) *stateMonitor {
	failedCtx, fail := context.WithCancel(context.Background())
	m := &stateMonitor{
		v:         v,
		topicIDs:  topicIDs,
		interval:  interval,
		verified:  make(map[partitionKey]recordClaim),
		observed:  make(map[partitionKey]recordClaim),
		failedCtx: failedCtx,
		fail:      fail,
	}
	if resumed != nil {
		// The stored position passed Preflight, so it is the first claim.
		k := partitionKey{resumed.Topic, resumed.Partition}
		c := recordClaim{offset: resumed.Offset, timestamp: resumed.Timestamp}
		m.verified[k], m.observed[k] = c, c
	}
	return m
}

// observe remembers the newest record of each partition in fetches.
func (m *stateMonitor) observe(fetches kgo.Fetches) {
	if m == nil {
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	fetches.EachPartition(func(p kgo.FetchTopicPartition) {
		if n := len(p.Records); n > 0 {
			k := partitionKey{p.Topic, p.Partition}
			r := p.Records[n-1]
			c := recordClaim{offset: r.Offset, timestamp: PositionTimestamp(r.Timestamp)}
			m.observed[k] = c
			if _, ok := m.verified[k]; !ok {
				// The first record seen on a partition with no stored
				// position: Preflight just looked at the topic.
				m.verified[k] = c
			}
		}
	})
}

// Err returns the sticky finding, or nil.
func (m *stateMonitor) Err() error {
	if m == nil {
		return nil
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.err
}

// run checks until ctx is done.
func (m *stateMonitor) run(ctx context.Context) {
	t := time.NewTicker(m.interval)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			m.check(ctx)
		}
	}
}

// check verifies one partition. It is exported to the tests through the
// package, so they need not wait for the ticker.
func (m *stateMonitor) check(ctx context.Context) {
	m.mu.Lock()
	if m.err != nil || len(m.verified) == 0 {
		m.mu.Unlock()
		return
	}
	keys := make([]partitionKey, 0, len(m.verified))
	for k := range m.verified {
		keys = append(keys, k)
	}
	sort.Slice(keys, func(i, j int) bool {
		if keys[i].topic != keys[j].topic {
			return keys[i].topic < keys[j].topic
		}
		return keys[i].partition < keys[j].partition
	})
	k := keys[m.next%len(keys)]
	m.next++
	claim0 := m.verified[k]
	newest := m.observed[k] // read before the check, see the type's comment
	m.mu.Unlock()

	ctx, cancel := context.WithTimeout(ctx, preflightTimeout)
	defer cancel()
	_, err := m.v.identity(ctx, claim{
		topic: k.topic, partition: k.partition, offset: claim0.offset,
		timestamp: claim0.timestamp, topicID: m.topicIDs[k.topic],
	})
	switch {
	case err == nil:
		// guard: source-monitor-claim tests=^TestStateMonitor_ClaimIsNotReplacedByRecordsOfARecreatedTopic$
		m.mu.Lock()
		if newest.offset >= m.verified[k].offset {
			m.verified[k] = newest
		}
		m.mu.Unlock()
	case errors.Is(err, context.Canceled):
	case errors.Is(err, ErrTopicRecreated):
		// guard: source-monitor-sticky tests=^(TestStateMonitor_RecreatedTopicStopsConsumer|TestSource_Integration_ExternalState/topic_recreated_while_running)
		sdk.Logger(ctx).Error().Err(err).Msg("the source topic changed while the pipeline was running, the source stops")
		m.mu.Lock()
		m.err = err
		m.mu.Unlock()
		m.fail()
	default:
		// Not definitive (topic gone for now, broker unreachable, not
		// authorised): the consumer reports its own fetch errors, so just say so.
		sdk.Logger(ctx).Warn().Err(err).Msg("could not verify the source topic, will retry")
	}
}
