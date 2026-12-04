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

	// monitor stops the consumer when a source topic is recreated while it
	// runs. See stateMonitor.
	monitor *stateMonitor
	// stopMonitor ends the monitor's goroutine.
	stopMonitor context.CancelFunc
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

// ConsumerOption customises NewFranzConsumer.
type ConsumerOption func(*consumerOptions)

type consumerOptions struct {
	pinned        bool
	baseline      Baseline
	checkInterval time.Duration
}

// WithBaseline sets the topic IDs the running consumer compares against, as
// returned by Preflight.
func WithBaseline(b Baseline) ConsumerOption {
	return func(o *consumerOptions) { o.baseline, o.pinned = b, b.Delivered != nil }
}

// withCheckInterval sets how often the state monitor checks, for tests.
func withCheckInterval(d time.Duration) ConsumerOption {
	return func(o *consumerOptions) { o.checkInterval = d }
}

func NewFranzConsumer(ctx context.Context, cfg Config, copts ...ConsumerOption) (*FranzConsumer, error) {
	co := consumerOptions{checkInterval: stateCheckInterval}
	for _, o := range copts {
		o(&co)
	}
	// Host dialer (if any) is read from ctx and installed on the client.
	base := cfg.FranzClientOpts(ctx, sdk.Logger(ctx))
	opts := append([]kgo.Opt{}, base...)
	opts = append(opts, []kgo.Opt{
		kgo.ConsumerGroup(cfg.GroupID),
		kgo.ConsumeTopics(cfg.Topics...),
	}...)

	start := kgo.NewOffset().AtStart()
	if !cfg.ReadFromBeginning {
		start = kgo.NewOffset().AtEnd()
	}
	if cfg.AllowSourceReset {
		// The unsafe, previous behaviour: an offset the broker no longer has is
		// replaced by the end (or, by default, a rewind) without an error.
		if !cfg.ReadFromBeginning {
			opts = append(opts, kgo.ConsumeResetOffset(start))
		}
	} else {
		// Invariants 1 to 3: retention (or DeleteRecords, or a truncated log)
		// can overtake a running consumer; franz-go's default is then to
		// resume at the log start or end and carry on, which skips records
		// with no error. NoResetOffset makes it a fetch error instead
		// (see fetchErr). The start offset is only for partitions the group has
		// no committed offset for. Preflight pinned the starting offset of every
		// partition that existed, so those are only partitions created later,
		// and a record of one must not be skipped: they start at the beginning
		// of their log, whatever readFromBeginning says about the first run.
		// guard: source-new-partition-start tests=^TestFranzConsumer_PartitionWithoutCommittedOffsetStartsAtBeginning$
		if co.pinned {
			start = kgo.NewOffset().AtStart()
		}
		// guard: source-no-reset tests=^(TestFranzConsumer_RetentionOvertakingIsAnError|TestFranzConsumer_Integration_RetentionOvertaking)
		opts = append(opts, kgo.ConsumeStartOffset(start), kgo.ConsumeResetOffset(kgo.NoResetOffset()))
	}
	if cfg.GroupID != "" {
		opts = append(opts, kgo.DisableAutoCommit()) // TODO research if we need to add OnPartitionsRevoked (see DisableAutoCommit doc)
	}

	cl, err := kgo.NewClient(opts...)
	if err != nil {
		return nil, fmt.Errorf("failed to create kafka client: %w", err)
	}
	client := &kgoClient{Client: cl}

	monitor := newStateMonitor(verifier{
		adm: kadm.NewClient(cl),
		recordAt: func(ctx context.Context, topic string, partition int32, offset int64) (*kgo.Record, error) {
			return fetchRecordAt(ctx, base, topic, partition, offset)
		},
	}, co.baseline.TopicIDs, co.checkInterval, co.baseline.Resumed)
	monitorCtx, stopMonitor := context.WithCancel(ctx)
	go monitor.run(monitorCtx)

	acker := newBatchAcker(ctx, client, cfg.CommitOffsetsSize, cfg.CommitOffsetsDelay)
	// Invariant 2: never commit offsets for a topic that is no longer the one
	// the records were read from; the commit would overwrite the group's state
	// with offsets of a different log.
	// guard: source-commit-gate tests=^TestFranzConsumer_RecreatedTopicIsNotCommitted$
	acker.gate = monitor.Err

	return &FranzConsumer{
		client:               client,
		acker:                acker,
		iter:                 &kgo.FetchesRecordIter{}, // empty iterator is done
		retryGroupJoinErrors: cfg.RetryGroupJoinErrors,
		monitor:              monitor,
		stopMonitor:          stopMonitor,
	}, nil
}

// Anchor returns the last record of a partition that a check verified against
// the broker, which the source writes into the positions of that partition's
// records (Position.Anchor).
func (c *FranzConsumer) Anchor(topic string, partition int32) (Anchor, bool) {
	return c.monitor.anchor(topic, partition)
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
		fetches := c.poll(ctx)
		// Invariants 1 to 3: a topic recreated under the same name ends the
		// read, whatever the poll returned.
		// guard: source-monitor-stops-read tests=^TestStateMonitor_RecreatedTopicStopsConsumer$
		if err := c.monitor.Err(); err != nil {
			return nil, err
		}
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

// poll polls fetches, and returns early when the state monitor finds that the
// topic was recreated, so a consumer blocked on a topic that now yields
// nothing still stops.
func (c *FranzConsumer) poll(ctx context.Context) kgo.Fetches {
	if c.monitor == nil {
		return c.client.PollFetches(ctx)
	}
	pollCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	stop := context.AfterFunc(c.monitor.failedCtx, cancel)
	defer stop()
	return c.client.PollFetches(pollCtx)
}

// take makes fetches the current batch: its records become the iterator and
// are handed to the acker in the same order (see ConsumeN).
func (c *FranzConsumer) take(fetches kgo.Fetches) {
	c.iter = fetches.RecordIter()
	c.acker.Records(fetches.Records()...)
	c.monitor.observe(fetches)
	// Before any record of a partition is handed out, check its claim, so its
	// positions carry an anchor from the first record on.
	// guard: source-verify-first-claim tests=^TestStateMonitor_RecreatedWhileRunningThenRestart$
	c.monitor.verifyNew(context.Background())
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
		// guard: source-out-of-range-coded tests=^(TestFranzConsumer_RetentionOvertakingIsAnError|TestFranzConsumer_Integration_RetentionOvertaking)
		if errors.Is(fe.Err, kerr.OffsetOutOfRange) {
			return newCodedError(CodeOffsetOutOfRange, "topics",
				fmt.Sprintf("topic %q partition %d: the broker no longer has the offset the source asked for next: records were deleted (retention or DeleteRecords) before they were read, or the log was truncated", fe.Topic, fe.Partition),
				fmt.Sprintf("the missing records are gone; to continue from the broker's current log anyway, set %s=true once, otherwise restore them from a backup of the topic, or give the topic a retention longer than the pipeline's worst stall", allowSourceResetPath),
				fmt.Errorf("%w: %w", ErrOffsetOutOfRange, fe.Err))
		}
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

	if c.stopMonitor != nil {
		c.stopMonitor()
	}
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

	// gate, when set, is asked before every commit; a non-nil error is
	// returned instead of committing.
	gate func() error

	curBatchIndex int
	records       []*kgo.Record
	// m is used to synchronize access to records and curBatchIndex
	m sync.Mutex
}

func newBatchAcker(ctx context.Context, client Client, batchSize int, batchDelay time.Duration) *batchAcker {
	acker := &batchAcker{
		client:        client,
		batchSize:     batchSize,
		batchDelay:    batchDelay,
		curBatchIndex: 0,
		records:       make([]*kgo.Record, 0, 10000), // prepare generous capacity
	}

	go acker.scheduleFlushing(ctx)

	return acker
}

func (a *batchAcker) scheduleFlushing(ctx context.Context) {
	ticker := time.Tick(a.batchDelay)

	for {
		select {
		case <-ctx.Done():
			sdk.Logger(ctx).Debug().Err(ctx.Err()).
				Msg("batchAcker context done, exiting scheduleFlushing goroutine")
			return
		case <-ticker:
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
	if a.gate != nil {
		if err := a.gate(); err != nil {
			return fmt.Errorf("refusing to commit offsets: %w", err)
		}
	}

	err := a.client.CommitRecords(ctx, a.records[:a.curBatchIndex]...)
	if err != nil {
		return fmt.Errorf("failed to commit records: %w", err)
	}

	a.records = a.records[a.curBatchIndex:]
	a.curBatchIndex = 0
	return nil
}
