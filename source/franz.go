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

//go:generate mockgen -typed -destination franz_mock.go -package source -mock_names=Client=MockClient . Client

package source

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	sdk "github.com/conduitio/conduit-connector-sdk"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
)

type FranzConsumer struct {
	client Client
	acker  *batchAcker

	iter *kgo.FetchesRecordIter

	// pendingErr holds a fetch error that arrived on a non-blocking top-up
	// poll in ConsumeN, while records were already in hand. It is surfaced by
	// the next Consume, once the iterator is drained, so those records are
	// handed out (and can be acked) before the error ends the read loop.
	pendingErr error

	retryGroupJoinErrors bool
}

// maxConsumeNPrealloc bounds the slice ConsumeN preallocates. The batch size
// comes from configuration (sdk.batch.size), so it is a hint, not a trusted
// allocation size: a pipeline that asks for ten million records must not make
// every read allocate for ten million.
const maxConsumeNPrealloc = 4096

// Client is a franz-go kafka client.
type Client interface {
	Close()
	CommitRecords(ctx context.Context, rs ...*kgo.Record) error
	OptValue(opt any) any
	PollFetches(ctx context.Context) kgo.Fetches
	// PollFetchesNonBlocking returns the fetches the client has already
	// buffered and never waits for the broker. An empty result means nothing
	// was queued, not that the topic is exhausted.
	PollFetchesNonBlocking() kgo.Fetches
	// PartitionCount returns the number of partitions in the topic, or an error
	// if the metadata request fails or the topic is unknown.
	PartitionCount(ctx context.Context, topic string) (int32, error)
}

// kgoClient adapts *kgo.Client to the Client interface by adding the
// PartitionCount helper, which the franz-go client does not expose directly.
type kgoClient struct {
	*kgo.Client
}

// PollFetchesNonBlocking returns whatever franz-go has already buffered,
// without a broker round trip. A nil context is franz-go's documented
// non-blocking poll: "If the context is nil, this function will return
// immediately with any currently buffered records" (kgo.Client.PollRecords).
// An already-cancelled context is not equivalent -- it returns an injected
// error fetch and leaves the buffered records where they are.
//
// This is non-blocking because the connector does not set
// kgo.BlockRebalanceOnPoll; with that option a poll waits for the rebalance
// bookkeeping even with a nil context.
func (c *kgoClient) PollFetchesNonBlocking() kgo.Fetches {
	return c.Client.PollFetches(nil) //nolint:staticcheck // SA1012: a nil context is the documented non-blocking poll, see above
}

// PartitionCount reads topic metadata and returns the partition count.
func (c *kgoClient) PartitionCount(ctx context.Context, topic string) (int32, error) {
	meta, err := kadm.NewClient(c.Client).Metadata(ctx, topic)
	if err != nil {
		return 0, fmt.Errorf("failed to read metadata for topic %q: %w", topic, err)
	}
	td, ok := meta.Topics[topic]
	if !ok || td.Err != nil {
		if td.Err == nil {
			td.Err = kerr.UnknownTopicOrPartition
		}
		return 0, fmt.Errorf("failed to read metadata for topic %q: %w", topic, td.Err)
	}
	// Kafka partition IDs are int32, so a topic cannot have more partitions
	// than fit in an int32.
	return int32(len(td.Partitions)), nil //nolint:gosec // partition count fits int32 by protocol
}

var _ Consumer = (*FranzConsumer)(nil)

func NewFranzConsumer(ctx context.Context, cfg Config) (*FranzConsumer, error) {
	// Host dialer (if any) is read from ctx and installed on the client.
	opts := cfg.FranzClientOpts(ctx, sdk.Logger(ctx))
	opts = append(opts, []kgo.Opt{
		kgo.ConsumerGroup(cfg.GroupID),
		kgo.ConsumeTopics(cfg.Topics...),
	}...)

	if !cfg.ReadFromBeginning {
		opts = append(opts, kgo.ConsumeResetOffset(kgo.NewOffset().AtEnd()))
	}
	if cfg.GroupID != "" {
		opts = append(opts, kgo.DisableAutoCommit()) // TODO research if we need to add OnPartitionsRevoked (see DisableAutoCommit doc)
	}

	cl, err := kgo.NewClient(opts...)
	if err != nil {
		return nil, fmt.Errorf("failed to create kafka client: %w", err)
	}
	client := &kgoClient{Client: cl}

	return &FranzConsumer{
		client:               client,
		acker:                newBatchAcker(ctx, client, cfg.CommitOffsetsSize, cfg.CommitOffsetsDelay),
		iter:                 &kgo.FetchesRecordIter{}, // empty iterator is done
		retryGroupJoinErrors: cfg.RetryGroupJoinErrors,
	}, nil
}

// PartitionCount returns the number of partitions in the topic.
func (c *FranzConsumer) PartitionCount(ctx context.Context, topic string) (int32, error) {
	return c.client.PartitionCount(ctx, topic)
}

func (c *FranzConsumer) Consume(ctx context.Context) (*Record, error) {
	if c.iter.Done() {
		// Nothing is in hand, so an error stashed by a non-blocking top-up
		// poll can be surfaced now without skipping a record.
		if err := c.takePendingErr(); err != nil {
			return nil, err
		}
	}
	for c.iter.Done() {
		fetches := c.client.PollFetches(ctx)
		if err := c.fetchErr(ctx, fetches); err != nil {
			return nil, err
		}
		if fetches.Empty() {
			continue // no records, keep polling
		}
		c.take(fetches)
		break
	}
	return (*Record)(c.iter.Next()), nil
}

// ConsumeN returns between 1 and n records, blocking until the first one is
// available or ctx is done. It blocks only for the first record: the rest come
// from the fetch already in hand and from what franz-go has buffered since, so
// a sparse topic yields a small batch immediately instead of waiting for n.
//
// Invariant 4 and the batchAcker's FIFO contract: every record comes from the
// one iterator, in iterator order, which is the order batchAcker received the
// same records (kgo.Fetches.Records and RecordIter walk the same fetch, topic
// and partition traversal). Acks therefore keep matching records, and the
// committed offsets stay a prefix of what was handed out (invariant 2).
//
// Invariant 1 is unaffected: nothing here acks or commits. A larger batch
// widens the at-least-once replay window after a crash -- more records may be
// delivered a second time on restart, which is the guarantee this connector
// already ships (see "Delivery semantics" in the README), not a new risk.
func (c *FranzConsumer) ConsumeN(ctx context.Context, n int) ([]*Record, error) {
	// guard: consume_n_positive tests=TestFranzConsumer_ConsumeN_RejectsNonPositiveN
	// n <= 0 would return an empty batch with a nil error, which the SDK's
	// read loop treats as "nothing yet" and retries, spinning.
	if n <= 0 {
		return nil, fmt.Errorf("invalid number of records to consume: %d, must be greater than 0", n)
	}

	// Block for the first record. An empty batch with a nil error would make
	// the SDK's read loop spin.
	first, err := c.Consume(ctx)
	if err != nil {
		return nil, err
	}

	recs := make([]*Record, 0, min(n, maxConsumeNPrealloc))
	recs = append(recs, first)

	for len(recs) < n {
		if c.iter.Done() && !c.takeBuffered(ctx) {
			break
		}
		recs = append(recs, (*Record)(c.iter.Next()))
	}
	return recs, nil
}

// takeBuffered takes the fetches franz-go has already buffered, without
// waiting for the broker, and reports whether the iterator now holds a record.
//
// A fetch error here is stashed, not returned: the caller is holding records
// that must be handed out first, and dropping the error would hide a fetch
// failure for good -- including the fake fetch franz-go injects for data loss
// or an authorization failure. Records that ride along with an error are left
// unacked and replay from the last committed offset, which is what the
// blocking path does with them too.
func (c *FranzConsumer) takeBuffered(ctx context.Context) bool {
	fetches := c.client.PollFetchesNonBlocking()
	// guard: top_up_error_stashed tests=TestFranzConsumer_ConsumeN_TopUpErrorSurfacesAfterBatch
	if err := c.fetchErr(ctx, fetches); err != nil {
		c.pendingErr = err
		return false
	}
	if fetches.Empty() {
		return false // nothing queued
	}
	c.take(fetches)
	return !c.iter.Done()
}

// takePendingErr returns and clears the error stashed by takeBuffered.
func (c *FranzConsumer) takePendingErr() error {
	err := c.pendingErr
	c.pendingErr = nil
	return err
}

// take makes fetches the current batch: its records become the iterator and
// are handed to the acker in the same order (see ConsumeN).
func (c *FranzConsumer) take(fetches kgo.Fetches) {
	c.iter = fetches.RecordIter()
	c.acker.Records(fetches.Records()...)
}

// fetchErr returns the error to surface for fetches, or nil when the fetch
// carries none. It logs every error on the way: fetches.Err() reports only the
// first one, so a non-group error that rides along with a group-session error
// would otherwise be swallowed by the retry path. The errors franz-go injects
// when the poll context ends or the client is closed are how every shutdown
// ends a poll, so they are not logged.
func (c *FranzConsumer) fetchErr(ctx context.Context, fetches kgo.Fetches) error {
	err := fetches.Err()
	if err == nil {
		return nil
	}
	for _, fe := range fetches.Errors() {
		if errors.Is(fe.Err, context.Canceled) ||
			errors.Is(fe.Err, context.DeadlineExceeded) ||
			errors.Is(fe.Err, kgo.ErrClientClosed) {
			continue
		}
		sdk.Logger(ctx).Warn().Err(fe.Err).
			Str("topic", fe.Topic).
			Int32("partition", fe.Partition).
			Msg("fetch error")
	}
	var errGroupSession *kgo.ErrGroupSession
	if c.retryGroupJoinErrors &&
		(errors.As(err, &errGroupSession) || strings.Contains(err.Error(), "unable to join group session")) {
		sdk.Logger(ctx).Warn().Err(err).Msgf("group session error, retrying")
		return sdk.ErrBackoffRetry
	}
	return err
}

func (c *FranzConsumer) Ack(ctx context.Context) error {
	return c.acker.Ack(ctx)
}

func (c *FranzConsumer) Close(ctx context.Context) error {
	var multierr []error

	// guard: acker-stopped-before-close tests=^TestFranzConsumer_Close_StopsAckerGoroutine$
	// The flush goroutine must be gone before the client is closed and must not
	// depend on the Open ctx being cancelled: it would otherwise keep
	// committing (or failing to commit) against a closed client.
	c.acker.Stop()
	// guard: close-flushes-acks tests=^TestSource_Teardown_CommitsAckedOnly$
	// Invariant 1: acks the destination confirmed are committed here, once,
	// after the read side stopped; whatever is not committed replays.
	if err := c.acker.Flush(ctx); err != nil {
		multierr = append(multierr, err)
	}
	c.client.Close()

	return errors.Join(multierr...)
}

// batchAcker commits acks in batches.
type batchAcker struct {
	client Client

	batchSize  int
	batchDelay time.Duration

	curBatchIndex int
	records       []*kgo.Record
	// m is used to synchronize access to records and curBatchIndex
	m sync.Mutex

	// cancel ends scheduleFlushing's context (and any commit it has in
	// flight); done is closed when the goroutine has returned.
	cancel   context.CancelFunc
	done     chan struct{}
	stopOnce sync.Once
}

func newBatchAcker(ctx context.Context, client Client, batchSize int, batchDelay time.Duration) *batchAcker {
	acker := &batchAcker{
		client:        client,
		batchSize:     batchSize,
		batchDelay:    batchDelay,
		curBatchIndex: 0,
		records:       make([]*kgo.Record, 0, 10000), // prepare generous capacity
	}

	// The goroutine's lifetime is owned by Stop, with ctx (the Open ctx, which
	// the SDK cancels at Teardown) as a second way out.
	ctx, cancel := context.WithCancel(ctx) //nolint:gosec // G118: cancel is stored in acker.cancel and called by Stop
	acker.cancel = cancel
	acker.done = make(chan struct{})
	go acker.scheduleFlushing(ctx)

	return acker
}

// Stop ends the flush goroutine and waits for it. It is idempotent. It does
// not flush: Close does that, once, after Stop.
func (a *batchAcker) Stop() {
	a.stopOnce.Do(a.cancel)
	<-a.done
}

func (a *batchAcker) scheduleFlushing(ctx context.Context) {
	defer close(a.done)

	// A non-positive delay disables timed flushing (a nil channel never
	// fires), as time.Tick(0) did; NewTicker would panic.
	var tick <-chan time.Time
	if a.batchDelay > 0 {
		ticker := time.NewTicker(a.batchDelay)
		defer ticker.Stop()
		tick = ticker.C
	}

	for {
		select {
		case <-ctx.Done():
			sdk.Logger(ctx).Debug().Err(ctx.Err()).
				Msg("batchAcker context done, exiting scheduleFlushing goroutine")
			return
		case <-tick:
			err := a.Flush(ctx)
			if err != nil {
				sdk.Logger(ctx).Warn().Err(err).Msg("failed to flush acks")
			}
		}
	}
}

func (a *batchAcker) Records(recs ...*kgo.Record) {
	a.m.Lock()
	a.records = append(a.records, recs...)
	a.m.Unlock()
}

func (a *batchAcker) Ack(ctx context.Context) error {
	a.m.Lock()
	a.curBatchIndex++
	curBatchIndex := a.curBatchIndex
	a.m.Unlock()

	if curBatchIndex < a.batchSize {
		return nil
	}
	return a.Flush(ctx)
}

func (a *batchAcker) Flush(ctx context.Context) error {
	a.m.Lock()
	defer a.m.Unlock()

	if a.curBatchIndex == 0 {
		return nil // nothing to flush
	}

	err := a.client.CommitRecords(ctx, a.records[:a.curBatchIndex]...)
	if err != nil {
		return fmt.Errorf("failed to commit records: %w", err)
	}

	a.records = a.records[a.curBatchIndex:]
	a.curBatchIndex = 0
	return nil
}
