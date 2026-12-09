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

package destination

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/conduitio/conduit-commons/csync"
	"github.com/conduitio/conduit-commons/opencdc"
	"github.com/conduitio/conduit-connector-kafka/mirror"
	sdk "github.com/conduitio/conduit-connector-sdk"
	"github.com/conduitio/conduit-connector-sdk/kafkaconnect"
	"github.com/goccy/go-json"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
)

type FranzProducer struct {
	client     *kgo.Client
	keyEncoder dataEncoder

	// getTopic is a function that returns the topic for a record. If nil, the
	// producer will use the default topic. This function is not safe for
	// concurrent use.
	getTopic func(opencdc.Record) (string, error)
	// defaultTopic is the static topic from the config, used when getTopic is
	// nil (a non-templated topic). Mirror mode needs it explicitly to check
	// the partition count and set Record.Topic, because it cannot rely on the
	// client's DefaultProduceTopic alone.
	defaultTopic string

	// acksAll is true when acks is "all". Message plans need it: the delete,
	// tombstone and create of one WAL change keep their order in a partition
	// only with acks=all and idempotent writes.
	acksAll bool

	// Mirror mode options (see the kafka mirror passthrough design in
	// ConduitIO/conduit).
	mirror            bool
	allowLossyHeaders bool
	produceTimeout    time.Duration

	// Destination topic configuration checks in mirror mode (see
	// topicconfig.go). describer reads the configuration, now is the clock the
	// record timestamps are compared against, and topicCfgs caches the last
	// read per topic. Guarded by topicCfgMu.
	describer                 topicConfigReader
	now                       func() time.Time
	allowUncheckedTopicConfig bool
	// allowUnverifiableRecreation lets mirror mode run on a topic the broker
	// reports no topic ID for (see checkRecreationVerifiable).
	allowUnverifiableRecreation bool
	refreshInterval             time.Duration
	// batchBytes is the producer's maximum batch size, the bound a single
	// message of a plan must fit (and, in mirror mode, a record).
	batchBytes    int32
	partitionWait time.Duration
	// listEndOffsets reads the end offsets of a topic; nil means the real client.
	listEndOffsets func(ctx context.Context, topic string) (kadm.ListedOffsets, error)
	// readMetadata reads a topic's metadata; nil means the real client. A test
	// seam: kfake derives a topic's ID from its name, so a recreated topic keeps it.
	readMetadata func(ctx context.Context, topic string) (kadm.Metadata, error)
	// clientKnowsPartition and forceRefresh are the client probes behind
	// waitForClientPartition; nil means the real client.
	clientKnowsPartition    func(topic string, partition int32) bool
	forceRefresh            func()
	maxMessageBytesOverride int32
	topicCfgMu              sync.Mutex
	topicCfgs               map[string]cachedTopicConfig
	uncheckedWarned         map[string]time.Time

	// partitions caches the destination partition count per topic in mirror
	// mode (see checkMirrorPartition). Guarded by partitionsMu.
	partitionsMu sync.Mutex
	partitions   map[string]int32
	// partitionsReadAt is when partitions[topic] was read (absent: not tracked,
	// the entry does not expire) and topicIDs is the topic ID the destination had
	// when it was first read, to notice a topic dropped and created again.
	partitionsReadAt map[string]time.Time
	topicIDs         map[string]kadm.TopicID
	// written is the highest destination offset this producer saw confirmed per
	// topic and partition, to notice a topic dropped and created again on a
	// broker that reports no topic IDs (see refreshPartitionCount).
	written map[string]map[int32]int64
	// regressed is set once a confirmed offset was not above one this producer
	// already saw confirmed on the same topic and partition (see noteWritten).
	// It is sticky: the producer refuses every later write until the pipeline
	// is restarted. Guarded by partitionsMu.
	regressed error

	// closeOnce, poisoned and closed implement the bounded produce wait and
	// make Close idempotent and safe against a concurrent Produce (see
	// produceMirror). closeOnce runs Close exactly once; poisoned stops new
	// produces; closed is closed inside the same Once so a waiter can stop
	// waiting the moment the client is closed.
	closeOnce sync.Once
	poisoned  atomic.Bool
	closed    chan struct{}

	// postEnqueueErrors counts produce errors reported after enqueue (see the
	// mirror design, Ordering). It is a structured log field, not a Prometheus
	// metric: the SDK has no connector metrics API yet.
	postEnqueueErrors atomic.Uint64
}

var _ Producer = (*FranzProducer)(nil)

// settleTimeout bounds how long produceMirror waits for callbacks after it has
// closed the client. The close resolves every enqueued promise at once; only a
// Produce that lost the race with Close never calls back, so the wait is short.
const settleTimeout = 5 * time.Second

// errNotResolved marks a produce slot whose callback has not run. It must not
// be nil, so a slot that was never confirmed is nacked, never acked.
var errNotResolved = errors.New("produce result not resolved")

var (
	errProduceTimeout   = errors.New("produceTimeout exceeded")
	errClientClosed     = errors.New("producer closed")
	errProducerPoisoned = errors.New("producer poisoned")
)

func NewFranzProducer(ctx context.Context, cfg Config) (*FranzProducer, error) {
	topic, topicFn, err := cfg.ParseTopic()
	if err != nil {
		// Unlikely to happen, as the topic is validated in the config.
		return nil, fmt.Errorf("failed to parse topic: %w", err)
	}

	// Host dialer (if any) is read from ctx and installed on the client.
	opts := cfg.FranzClientOpts(ctx, sdk.Logger(ctx))
	opts = append(opts, []kgo.Opt{
		kgo.RecordDeliveryTimeout(cfg.DeliveryTimeout),
		kgo.RequiredAcks(cfg.RequiredAcks()),
		kgo.ProducerBatchCompression(cfg.CompressionCodecs()...),
		kgo.ProducerBatchMaxBytes(cfg.BatchBytes),
		kgo.DefaultProduceTopic(topic),
	}...)

	if cfg.Mirror {
		// Mirror mode writes to the partition named by kafka.partition, so it
		// uses the manual partitioner, and never auto-creates a topic: a
		// broker-default topic usually has the wrong partition count.
		opts = append(opts, kgo.RecordPartitioner(kgo.ManualPartitioner()))
	} else {
		opts = append(opts, kgo.AllowAutoTopicCreation())
	}

	if cfg.RequiredAcks() != kgo.AllISRAcks() {
		sdk.Logger(ctx).Warn().Msgf("disabling idempotent writes because \"acks\" is set to %v", cfg.Acks)
		opts = append(opts, kgo.DisableIdempotentWrite())
	}

	cl, err := kgo.NewClient(opts...)
	if err != nil {
		return nil, fmt.Errorf("failed to create kafka client: %w", err)
	}

	var keyEncoder dataEncoder = bytesEncoder{}
	if cfg.useKafkaConnectKeyFormat {
		keyEncoder = kafkaConnectEncoder{}
	}

	p := &FranzProducer{
		client:                      cl,
		keyEncoder:                  keyEncoder,
		getTopic:                    topicFn,
		defaultTopic:                topic,
		acksAll:                     cfg.RequiredAcks() == kgo.AllISRAcks(),
		mirror:                      cfg.Mirror,
		allowLossyHeaders:           cfg.AllowLossyHeaders,
		produceTimeout:              cfg.ProduceTimeout,
		describer:                   kadm.NewClient(cl),
		now:                         time.Now,
		allowUncheckedTopicConfig:   cfg.AllowUncheckedTopicConfig,
		allowUnverifiableRecreation: cfg.AllowUnverifiableRecreation,
		refreshInterval:             cfg.TopicConfigRefreshInterval,
		batchBytes:                  cfg.BatchBytes,
		maxMessageBytesOverride:     cfg.MaxMessageBytesOverride,
		topicCfgs:                   make(map[string]cachedTopicConfig),
		uncheckedWarned:             make(map[string]time.Time),
		partitions:                  make(map[string]int32),
		closed:                      make(chan struct{}),
	}
	if err := p.openMirrorChecks(ctx); err != nil {
		cl.Close()
		return nil, err
	}
	return p, nil
}

func (p *FranzProducer) Produce(ctx context.Context, records []opencdc.Record) (int, error) {
	if needsPlanPath(records) {
		// Invariant 1: mirror mode and the plan path never share a batch. The
		// plan path has no produce timeout, no confirmed-offset tracking
		// (noteWritten) and no poisoning, so an ordinary record written next to
		// a plan in a mirror producer would skip all three. Refuse the whole
		// batch before anything is prepared or produced; n=0 acks nothing.
		// guard: plan-batch-refused-in-mirror tests=^TestProduce_MirrorRefusesPlanBatches$
		if p.mirror {
			code := ErrCodePlanWithMirror
			if !anyPlan(records) {
				code = ErrCodeDebeziumRecordUnencoded
			}
			return 0, fmt.Errorf("%w: mirror mode copies records verbatim and cannot write a batch that holds a message plan or a Debezium-mode record", code)
		}
		return p.producePlans(ctx, records)
	}

	if p.mirror {
		return p.produceMirror(ctx, records)
	}

	if len(records) == 1 {
		// Fast path for a single record.
		rec, err := p.prepareRecord(ctx, records[0])
		if err != nil {
			return 0, fmt.Errorf("failed to prepare record: %w", err)
		}
		_, err = p.client.ProduceSync(ctx, rec).First()
		if err != nil {
			return 0, fmt.Errorf("failed to produce record: %w", err)
		}
		return 1, nil
	}

	var (
		wg csync.WaitGroup
		// results[i] is the delivery outcome of records[i]. Each promise
		// writes only its own slot, so there is no shared append, and the
		// slice stays in record order regardless of the order in which the
		// broker completes the promises.
		results         = make([]error, len(records))
		produced        int // number of records handed to the client
		rec             *kgo.Record
		prepareErr      error
		prepareErrIndex = -1
	)

	for i, r := range records {
		rec, prepareErr = p.prepareRecord(ctx, r)
		if prepareErr != nil {
			prepareErrIndex = i
			prepareErr = fmt.Errorf("failed to prepare record: %w", prepareErr)
			break
		}

		wg.Add(1)
		produced++
		p.client.Produce(
			ctx,
			rec,
			func(_ *kgo.Record, err error) {
				results[i] = err
				wg.Done()
			},
		)
	}

	// Everything is enqueued: stop lingering so the batch is sent now instead
	// of after ProducerLinger (see unlinger).
	p.unlinger(ctx)

	err := wg.Wait(ctx)
	if err != nil {
		return 0, fmt.Errorf("failed to wait for all records to be produced: %w", err)
	}

	// Invariant 1: the returned count n means "records[:n] are durably
	// written" and the SDK acks exactly that prefix. n must therefore be the
	// index of the first failed record in record order, never a position in
	// completion order.
	for i, err := range results[:produced] {
		if err != nil {
			return i, fmt.Errorf("failed to produce record %v: %w", i, err)
		}
	}

	if prepareErr != nil {
		// We failed to prepare a record, return the error and the index of the
		// record that failed.
		return prepareErrIndex, prepareErr
	}

	return produced, nil
}

// produceMirror writes records in mirror mode: it preserves each record's
// partition, headers, timestamp, key and value, and bounds the produce wait by
// produceTimeout (deliveryTimeout must stay unset in mirror mode, so there is
// no other bound). A timeout, a context cancellation or a concurrent Close all
// end the wait; the producer is then poisoned and closed, and every record
// whose promise did not resolve with nil is nacked, so a record is never acked
// unless the broker confirmed it (Invariant 1).
func (p *FranzProducer) produceMirror(ctx context.Context, records []opencdc.Record) (int, error) {
	if p.poisoned.Load() {
		return 0, fmt.Errorf("%w: the producer is closed after a produce timeout", errProducerPoisoned)
	}
	// Invariant 3: a destination topic found to have been recreated is never
	// written to again by this producer, and the refusal does not depend on a
	// refresh interval or on the broker reporting topic IDs.
	// guard: mirror-offset-regressed-refuse tests=^TestMirror_ConfirmedOffsetRegressionIsRefused$
	if err := p.regressedError(); err != nil {
		metricRecordFailures.WithLabelValues(metricCode(err)).Inc()
		return 0, err
	}

	// Invariant 7: one deadline, computed once here, covers everything this call
	// does: preparing every record (topic config and metadata reads, the
	// partition wait of a grown topic), the enqueue loop, and the wait for
	// confirmation. Each of those waits derives from it, so a batch of N records
	// never takes N times a per-record wait. It never reads Record.Timestamp.
	deadline := time.Now().Add(p.produceTimeout)
	callCtx, cancelCall := context.WithDeadline(ctx, deadline)
	defer cancelCall()

	prepared := make([]*kgo.Record, len(records))
	for i, r := range records {
		rec, err := p.prepareRecord(callCtx, r)
		if err != nil {
			// Invariant 1: nothing has been enqueued yet (every record is
			// prepared before the first Produce), so none of the records is
			// written. Returning i would make the SDK ack records[:i], which
			// never reached Kafka.
			if callCtx.Err() != nil && ctx.Err() == nil {
				err = fmt.Errorf("%w: preparing record %d did not finish within produceTimeout (%s): %v",
					ErrCodeProduceTimeout, i, p.produceTimeout, err)
			}
			metricRecordFailures.WithLabelValues(metricCode(err)).Inc()
			if errors.Is(err, ErrCodeProduceTimeout) {
				metricProduceTimeouts.WithLabelValues(topicLabel(ctx, p.defaultTopic)).Inc()
			}
			// guard: mirror-prepare-failure-acks-nothing tests=TestFranzProducer_Mirror_PrepareFailureAcksNothing
			return 0, fmt.Errorf("failed to prepare record %d: %w", i, err)
		}
		prepared[i] = rec
	}

	results := make([]error, len(records))
	for i := range results {
		results[i] = errNotResolved
	}

	enqueueCtx := callCtx

	var wg csync.WaitGroup
	for i, rec := range prepared {
		wg.Add(1)
		p.client.Produce(enqueueCtx, rec, func(r *kgo.Record, err error) {
			results[i] = err
			if err != nil {
				p.recordPostEnqueueError(ctx, r, err)
			} else {
				p.noteWritten(r)
			}
			wg.Done()
		})
	}

	// Stop lingering so the batch is sent now instead of after ProducerLinger.
	// Flush returns once every buffered record is resolved or flushCtx ends;
	// the wait below stays the sole judge of success, timeout and close, so
	// the produceTimeout and poison semantics are unchanged.
	flushCtx, stopFlush := context.WithCancel(ctx)
	defer stopFlush()
	go p.unlinger(flushCtx)

	waitErr := p.wait(ctx, &wg, deadline)
	if waitErr != nil {
		// The wait ended without every promise resolving. Poison and close so
		// the remaining promises resolve at once, then nack from the first
		// record that did not confirm. A record whose Produce lost the race
		// with Close never calls back, so the settle wait is bounded.
		p.poisoned.Store(true)
		p.closeOnce.Do(func() {
			close(p.closed)
			p.client.Close()
		})
		// The close fails every enqueued promise with "client closed" and
		// fires its callback, so wg reaches zero as soon as all enqueued
		// callbacks have run. Waiting establishes a happens-before edge that
		// makes reading results race-free. Orphans (a Produce that lost the
		// race with Close) never call back, so the wait is bounded and, if it
		// times out, nothing is read and every record is nacked.
		if err := wg.WaitTimeout(context.Background(), settleTimeout); err == nil {
			n := firstNotConfirmed(results)
			p.countConfirmed(ctx, prepared, results)
			return n, p.produceWaitError(ctx, waitErr)
		}
		return 0, p.produceWaitError(ctx, waitErr)
	}

	n := firstNotConfirmed(results)
	p.countConfirmed(ctx, prepared, results)
	if n < len(results) {
		return n, fmt.Errorf("failed to produce record %d: %w", n, results[n])
	}
	return len(results), nil
}

// unlinger makes the client send everything enqueued so far without waiting
// out ProducerLinger (franz-go defaults it to 10ms since v1.20). Without it a
// batched Write costs a full linger however small the batch, which caps
// throughput at batch/linger. Flush, unlike ProduceSync, also covers a topic
// whose metadata is not loaded yet (the first Write) and does not stop
// ctx-aware waiting in the caller. It only changes when records are sent, not
// which records, in what order, or how they are acked: the per-record
// promises remain the only source of delivery outcome (Invariant 1), so its
// error is deliberately ignored; ctx ending is reported by the caller's wait.
func (p *FranzProducer) unlinger(ctx context.Context) {
	_ = p.client.Flush(ctx)
}

// wait blocks until every callback has run, produceTimeout expires, the caller
// context is done, or the producer is closed.
func (p *FranzProducer) wait(ctx context.Context, wg *csync.WaitGroup, deadline time.Time) error {
	done := make(chan struct{})
	go func() {
		(*sync.WaitGroup)(wg).Wait()
		close(done)
	}()

	timer := time.NewTimer(time.Until(deadline))
	defer timer.Stop()

	select {
	case <-done:
		return nil
	case <-timer.C:
		return errProduceTimeout
	case <-ctx.Done():
		return ctx.Err()
	case <-p.closed:
		return errClientClosed
	}
}

// countConfirmed counts the records whose promise resolved with nil.
func (p *FranzProducer) countConfirmed(ctx context.Context, prepared []*kgo.Record, results []error) {
	for i, err := range results {
		if err == nil {
			metricMirrorRecords.WithLabelValues(topicLabel(ctx, prepared[i].Topic)).Inc()
		}
	}
}

func (p *FranzProducer) produceWaitError(ctx context.Context, waitErr error) error {
	if errors.Is(waitErr, context.Canceled) || errors.Is(waitErr, context.DeadlineExceeded) {
		return fmt.Errorf("produce wait canceled: %w", waitErr)
	}
	metricProduceTimeouts.WithLabelValues(topicLabel(ctx, p.defaultTopic)).Inc()
	return fmt.Errorf("%w: %v", ErrCodeProduceTimeout, waitErr)
}

// firstNotConfirmed returns the index of the first record whose result is not
// nil. A nil result is the broker's confirmation; anything else (a produce
// error, "client closed", or the errNotResolved marker for a record whose
// promise never ran) is not confirmed and must be nacked.
func firstNotConfirmed(results []error) int {
	for i, err := range results {
		if err != nil {
			return i
		}
	}
	return len(results)
}

// recordPostEnqueueError reports a produce error that the broker or client
// returned after the record was enqueued. Per the mirror design, this voids the
// per-partition ordering guarantee for that destination partition (later
// records of the batch may already be stored), so it is a WARN with the loud
// metric name, not a debug log.
func (p *FranzProducer) recordPostEnqueueError(ctx context.Context, r *kgo.Record, err error) {
	total := p.postEnqueueErrors.Add(1)
	topic, partition := "", int32(0)
	if r != nil {
		topic, partition = r.Topic, r.Partition
		t, part := partitionSeries(ctx, topic, partition)
		metricPostEnqueueErrors.WithLabelValues(t, part).Inc()
		if errors.Is(err, kerr.UnknownTopicOrPartition) {
			// The topic or a partition is gone: read the count (and the topic
			// ID) again before the next record.
			p.invalidatePartitionCount(topic)
			p.invalidateTopicConfig(topic)
		}
		if errors.Is(err, kerr.InvalidTimestamp) || errors.Is(err, kerr.MessageTooLarge) {
			// The topic's timestamp or size configuration changed under us (or
			// our estimate was wrong): the cached configuration is no longer
			// trusted. The next record reads it again and fails closed if it
			// cannot, instead of waiting for the interval.
			p.invalidateTopicConfig(topic)
		}
	}
	sdk.Logger(ctx).Warn().
		Err(err).
		Str("topic", topic).
		Int32("partition", partition).
		Uint64(MetricPostEnqueueErrors, total).
		Msg("a produce error was reported after enqueue; per-partition order is no longer guaranteed " +
			"for this destination partition, re-seed it")
}

func (p *FranzProducer) prepareRecord(ctx context.Context, r opencdc.Record) (*kgo.Record, error) {
	if p.mirror {
		return p.prepareMirrorRecord(ctx, r)
	}

	encodedKey, err := p.keyEncoder.Encode(r.Key)
	if err != nil {
		return nil, fmt.Errorf("could not encode key: %w", err)
	}

	var topic string
	if p.getTopic != nil {
		topic, err = p.getTopic(r)
		if err != nil {
			return nil, fmt.Errorf("could not get topic: %w", err)
		}
	}
	// Invariant 6: the record's headers are written or the record fails; they
	// are never dropped on the way to Kafka.
	// guard: headers-written-outside-mirror tests=^TestRecordHeaders_|^TestPrepareRecord_WritesHeaders$
	headers, err := recordHeaders(r)
	if err != nil {
		return nil, err
	}
	return &kgo.Record{
		Key:     encodedKey,
		Value:   r.Bytes(),
		Topic:   topic,
		Headers: headers,
	}, nil
}

// prepareMirrorRecord builds the Kafka record from the mirror metadata and
// checks the destination partition count.
func (p *FranzProducer) prepareMirrorRecord(ctx context.Context, r opencdc.Record) (*kgo.Record, error) {
	rec, err := buildMirrorRecord(r, p.allowLossyHeaders)
	if err != nil {
		return nil, err
	}

	if p.getTopic != nil {
		rec.Topic, err = p.getTopic(r)
		if err != nil {
			return nil, fmt.Errorf("could not get topic: %w", err)
		}
	} else {
		rec.Topic = p.defaultTopic
	}

	if _, ok := r.Metadata[mirror.Headers]; !ok && p.allowLossyHeaders {
		metricLossyHeaderFallback.WithLabelValues(topicLabel(ctx, rec.Topic)).Inc()
	}
	if err := p.checkMirrorPartition(ctx, r, rec.Topic, rec.Partition); err != nil {
		return nil, err
	}
	if err := p.checkMirrorTopicConfig(ctx, rec.Topic, rec); err != nil {
		return nil, err
	}
	return rec, nil
}

// checkMirrorPartition enforces the partition-count rules from the mirror
// design: the destination must have at least as many partitions as the source
// (fail-fast on the first record, KAFKA_PARTITION_COUNT_MISMATCH), and the
// record's partition must exist (KAFKA_PARTITION_OUT_OF_RANGE, after one
// metadata refresh in case the topic was grown).
func (p *FranzProducer) checkMirrorPartition(ctx context.Context, r opencdc.Record, topic string, partition int32) error {
	count, err := p.destinationPartitionCount(ctx, topic)
	if err != nil {
		return err
	}

	if s, ok := r.Metadata[mirror.Partitions]; ok {
		if src, err := mirror.ParsePartition(s); err == nil && src > count {
			return fmt.Errorf("%w: source topic has %d partitions but destination %q has %d",
				ErrCodePartitionCountMismatch, src, topic, count)
		}
	}

	if partition >= count {
		// The topic may have been grown while the pipeline runs: ask the broker.
		if fresh, err := p.refreshPartitionCount(ctx, topic); err == nil {
			count = fresh
		}
		if partition >= count {
			return fmt.Errorf("%w: partition %d is out of range for topic %q with %d partitions "+
				"(config path: mirror); create the topic with at least as many partitions as the source, or turn mirror off",
				ErrCodePartitionOutOfRange, partition, topic, count)
		}
		// The broker has the partition, but the client's own metadata learns of
		// it asynchronously (franz-go's MetadataMinAge is 5s) and a manual
		// partitioner fails a record for a partition the client does not know.
		// Force a refresh and wait, bounded, until the client knows it.
		if err := p.waitForClientPartition(ctx, topic, partition); err != nil {
			return err
		}
	}
	return nil
}

// knowsPartition reports whether the client has loaded the partition.
// PartitionLeader reports a partition the client has not loaded as leader -1
// with a nil error.
func (p *FranzProducer) knowsPartition(topic string, partition int32) bool {
	if p.clientKnowsPartition != nil {
		return p.clientKnowsPartition(topic, partition)
	}
	leader, _, err := p.client.PartitionLeader(topic, partition)
	return err == nil && leader >= 0
}

// partitionWait bounds waitForClientPartition.
const partitionWait = 10 * time.Second

// waitForClientPartition forces a client metadata refresh and waits up to
// partitionWait for the client to know the partition. Past that the record
// fails with KAFKA_PARTITION_OUT_OF_RANGE.
func (p *FranzProducer) waitForClientPartition(ctx context.Context, topic string, partition int32) error {
	wait := p.partitionWait
	if wait <= 0 {
		wait = partitionWait
	}
	deadline := time.Now().Add(wait)
	for {
		if p.forceRefresh != nil {
			p.forceRefresh()
		} else {
			p.client.ForceMetadataRefresh()
		}
		if p.knowsPartition(topic, partition) {
			return nil
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("%w: partition %d of topic %q exists on the broker but this client did not learn of it "+
				"within %s (config path: mirror); retry, the record is not lost", ErrCodePartitionOutOfRange, partition, topic, wait)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(100 * time.Millisecond):
		}
	}
}

// destinationPartitionCount returns the destination's partition count, from the
// cache while the entry is younger than one topicConfigRefreshInterval (an
// entry with no read time does not expire), and from the broker otherwise. A
// cached count that never expired would keep checking records against a topic
// that has since been dropped and created again.
func (p *FranzProducer) destinationPartitionCount(ctx context.Context, topic string) (int32, error) {
	p.partitionsMu.Lock()
	c, ok := p.partitions[topic]
	at, tracked := p.partitionsReadAt[topic]
	fresh := ok && c > 0 && (!tracked || p.refreshInterval <= 0 || p.now().Sub(at) < p.refreshInterval)
	p.partitionsMu.Unlock()
	if fresh {
		return c, nil
	}
	return p.refreshPartitionCount(ctx, topic)
}

// invalidatePartitionCount drops the cached count of topic, so the next record
// reads the broker. The remembered topic ID stays, to compare against.
func (p *FranzProducer) invalidatePartitionCount(topic string) {
	p.partitionsMu.Lock()
	delete(p.partitions, topic)
	p.partitionsMu.Unlock()
}

// readTopicDetail reads the metadata of topic and fails, with a coded error
// for a missing topic, when it cannot be described.
func (p *FranzProducer) readTopicDetail(ctx context.Context, topic string) (kadm.TopicDetail, error) {
	var meta kadm.Metadata
	var err error
	if p.readMetadata != nil {
		meta, err = p.readMetadata(ctx, topic)
	} else {
		meta, err = kadm.NewClient(p.client).Metadata(ctx, topic)
	}
	if err != nil {
		return kadm.TopicDetail{}, fmt.Errorf("failed to read metadata for topic %q: %w", topic, err)
	}
	td, ok := meta.Topics[topic]
	if !ok || td.Err != nil {
		if td.Err == nil {
			td.Err = kerr.UnknownTopicOrPartition
		}
		if errors.Is(td.Err, kerr.UnknownTopicOrPartition) {
			return kadm.TopicDetail{}, fmt.Errorf("%w: topic %q does not exist", ErrCodeDestinationTopicMissing, topic)
		}
		return kadm.TopicDetail{}, fmt.Errorf("failed to read metadata for topic %q: %w", topic, td.Err)
	}
	return td, nil
}

// checkRecreationVerifiable decides on capability, never on broker identity:
// whether this broker can tell a topic that was dropped and created again from
// the one this pipeline started on is whether it reports a topic ID for it
// (Metadata v10 or later; a broker that does not answers a zero ID).
//
// Invariant 3: without a topic ID no signal separates a recreated topic that
// something else already refilled from a healthy one (the confirmed-offset and
// end-offset checks see only what this producer wrote), so the records mirrored
// before the recreate would be lost silently. Mirror mode therefore refuses to
// run on such a topic unless the operator accepts that limit by name.
func (p *FranzProducer) checkRecreationVerifiable(topic string, id kadm.TopicID) error {
	var zero kadm.TopicID
	// guard: mirror-recreation-unverifiable tests=^TestMirror_NoTopicIDRefusedUnlessAccepted$
	if id != zero || p.allowUnverifiableRecreation {
		return nil
	}
	return fmt.Errorf("%w: the broker reports no topic ID for %q (Metadata v10 or later is needed), so a topic "+
		"dropped and created again while the pipeline runs cannot be told apart from the original once something "+
		"else has refilled it, and the records mirrored before would be lost with no error (config path: "+
		"allowUnverifiableRecreation). Use a broker that reports topic IDs, or set allowUnverifiableRecreation=true "+
		"to run anyway: it accepts that a recreated topic refilled by another producer is not detected "+
		"(a recreate that only this pipeline refills is still detected, best effort)",
		ErrCodeMirrorRecreationUnverifiable, topic)
}

func (p *FranzProducer) refreshPartitionCount(ctx context.Context, topic string) (int32, error) {
	td, err := p.readTopicDetail(ctx, topic)
	if err != nil {
		return 0, err
	}
	if err := p.checkRecreationVerifiable(topic, td.ID); err != nil {
		return 0, err
	}

	// Invariant 3, for a broker that reports no topic IDs (Redpanda v25.1.5 does
	// not report them, checked): a topic dropped and created again has fewer records than this producer has
	// confirmed written, which no append-only topic can. Only a recreated topic
	// that has since grown past what was written is missed.
	// guard: mirror-topic-reset-offsets tests=^TestMirror_DestinationTopicResetIsRefusedWithoutTopicIDs$
	if err := p.checkNotReset(ctx, topic); err != nil {
		return 0, err
	}
	p.partitionsMu.Lock()
	defer p.partitionsMu.Unlock()

	// Invariant 3: a destination topic that was dropped and created again while
	// the pipeline runs is empty, but the mirror continues from the source's
	// committed offset, so the destination would silently lack everything
	// mirrored before. The topic ID tells the two apart (a broker that does not
	// support topic IDs reports all zeros and is not covered). The new ID is
	// not remembered: every later check fails too, until the operator restarts
	// the pipeline, which is the decision to accept the new topic or re-seed.
	var zero kadm.TopicID
	// guard: mirror-topic-recreated tests=^TestMirror_DestinationTopicRecreatedIsRefused$
	if prev, seen := p.topicIDs[topic]; seen && prev != zero && td.ID != zero && prev != td.ID {
		return 0, fmt.Errorf("%w: topic %q was dropped and created again while the pipeline was running "+
			"(topic ID %x, now %x); it no longer holds what was mirrored before (config path: mirror). "+
			"Re-seed it: reset the source consumer group to the earliest retained offset and restart the pipeline, "+
			"or restart it to accept the new, partial topic",
			ErrCodeDestinationTopicRecreated, topic, prev[:], td.ID[:])
	}
	if p.topicIDs == nil {
		p.topicIDs = make(map[string]kadm.TopicID)
		p.partitionsReadAt = make(map[string]time.Time)
	}
	if p.partitionsReadAt == nil {
		p.partitionsReadAt = make(map[string]time.Time)
	}
	if _, seen := p.topicIDs[topic]; !seen {
		p.topicIDs[topic] = td.ID
	}

	// Kafka partition IDs are int32, so a topic cannot have more partitions
	// than fit in an int32.
	count := int32(len(td.Partitions)) //nolint:gosec // partition count fits int32 by protocol
	p.partitions[topic] = count
	p.partitionsReadAt[topic] = p.now()
	return count, nil
}

// regressedError returns the sticky error set by noteWritten, or nil.
func (p *FranzProducer) regressedError() error {
	p.partitionsMu.Lock()
	defer p.partitionsMu.Unlock()
	return p.regressed
}

// noteWritten remembers the highest confirmed offset per destination partition,
// and notices a topic dropped and created again from the offsets alone.
//
// Invariant 3: an append-only log never confirms an offset at or below one it
// already confirmed to the same producer on the same partition. A topic that
// was dropped and created again restarts at offset 0, so the first record
// written into it after the recreate is such a regression, however fast the
// pipeline refills the new topic. That is the case the end-offset comparison in
// checkNotReset cannot see (the new topic grows past the old end offset within
// one refresh interval), and Redpanda reports no topic IDs to compare. The
// record that revealed it is durable in the new topic, so its ack is correct;
// what follows is not: regressed makes every later write fail.
func (p *FranzProducer) noteWritten(r *kgo.Record) {
	if r == nil || r.Offset < 0 {
		return
	}
	p.partitionsMu.Lock()
	defer p.partitionsMu.Unlock()
	if p.written == nil {
		p.written = make(map[string]map[int32]int64)
	}
	m := p.written[r.Topic]
	if m == nil {
		m = make(map[int32]int64)
		p.written[r.Topic] = m
	}
	cur, ok := m[r.Partition]
	// guard: mirror-offset-regressed-detect tests=^TestMirror_ConfirmedOffsetRegressionIsRefused$
	if ok && r.Offset <= cur && p.regressed == nil {
		p.regressed = fmt.Errorf("%w: topic %q partition %d confirmed a record at offset %d, but this pipeline "+
			"already wrote up to offset %d: the topic was dropped and created again (or truncated) while the "+
			"pipeline was running, and it no longer holds what was mirrored before (config path: mirror). "+
			"Re-seed it: reset the source consumer group to the earliest retained offset and restart the pipeline, "+
			"or restart it to accept the new, partial topic",
			ErrCodeDestinationTopicRecreated, r.Topic, r.Partition, r.Offset, cur)
		return
	}
	if !ok || r.Offset > cur {
		m[r.Partition] = r.Offset
	}
}

// checkNotReset compares the destination's end offsets with what this producer
// has confirmed written. The broker call is made without partitionsMu, which
// the produce callbacks take.
func (p *FranzProducer) checkNotReset(ctx context.Context, topic string) error {
	p.partitionsMu.Lock()
	written := make(map[int32]int64, len(p.written[topic]))
	for k, v := range p.written[topic] {
		written[k] = v
	}
	p.partitionsMu.Unlock()
	if len(written) == 0 {
		return nil
	}
	var ends kadm.ListedOffsets
	var err error
	if p.listEndOffsets != nil {
		ends, err = p.listEndOffsets(ctx, topic)
	} else {
		ends, err = kadm.NewClient(p.client).ListEndOffsets(ctx, topic)
	}
	if err != nil {
		return fmt.Errorf("failed to read the end offsets of topic %q: %w", topic, err)
	}
	// Sorted, so the partition named in the error is the lowest one that
	// fails and does not change from run to run (map order is random).
	partitions := make([]int32, 0, len(written))
	for partition := range written {
		partitions = append(partitions, partition)
	}
	slices.Sort(partitions)
	for _, partition := range partitions {
		highest := written[partition]
		end, ok := ends.Lookup(topic, partition)
		if !ok || end.Err != nil {
			return fmt.Errorf("failed to read the end offset of topic %q partition %d: %v", topic, partition, end.Err)
		}
		if end.Offset < highest+1 {
			return fmt.Errorf("%w: topic %q partition %d ends at offset %d, but this pipeline already wrote up to "+
				"offset %d: the topic was dropped and created again, or truncated (config path: mirror). "+
				"Re-seed it: reset the source consumer group to the earliest retained offset and restart the pipeline, "+
				"or restart it to accept the new, partial topic",
				ErrCodeDestinationTopicRecreated, topic, partition, end.Offset, highest)
		}
	}
	return nil
}

func (p *FranzProducer) Close(_ context.Context) error {
	if p == nil {
		return nil // never created: nothing to close
	}
	p.poisoned.Store(true)
	p.closeOnce.Do(func() {
		close(p.closed)
		if p.client != nil {
			p.client.Close()
		}
	})
	return nil
}

// dataEncoder is similar to a sdk.Encoder, which takes data and encodes it in
// a certain format. The producer uses this to encode the key of the kafka
// message.
type dataEncoder interface {
	Encode(opencdc.Data) ([]byte, error)
}

// bytesEncoder is a dataEncoder that simply calls data.Bytes().
type bytesEncoder struct{}

func (bytesEncoder) Encode(data opencdc.Data) ([]byte, error) {
	if data == nil {
		return nil, nil
	}
	return data.Bytes(), nil
}

// kafkaConnectEncoder encodes the data into a kafka connect JSON with schema
// (NB: this is not the same as JSONSchema).
type kafkaConnectEncoder struct{}

func (e kafkaConnectEncoder) Encode(data opencdc.Data) ([]byte, error) {
	sd := e.toStructuredData(data)
	schema := kafkaconnect.Reflect(sd)
	if schema == nil {
		// s is nil, let's write an empty struct in the schema
		schema = &kafkaconnect.Schema{
			Type:     kafkaconnect.TypeStruct,
			Optional: true,
		}
	}

	env := kafkaconnect.Envelope{
		Schema:  *schema,
		Payload: sd,
	}
	// TODO add support for other encodings than JSON
	return json.Marshal(env)
}

// toStructuredData tries its best to return StructuredData.
func (kafkaConnectEncoder) toStructuredData(d opencdc.Data) opencdc.Data {
	switch d := d.(type) {
	case nil:
		return nil
	case opencdc.StructuredData:
		return d
	case opencdc.RawData:
		// try parsing the raw data as json
		var sd opencdc.StructuredData
		err := json.Unmarshal(d, &sd)
		if err != nil {
			// it's not JSON, nothing more we can do
			return d
		}
		return sd
	default:
		// should not be possible
		panic(fmt.Errorf("unknown data type: %T", d))
	}
}

// needsPlanPath reports whether any record is a message plan or a Debezium-mode
// record that bypassed debezium.encode. Batches with neither take the original
// paths unchanged.
func needsPlanPath(records []opencdc.Record) bool {
	for _, r := range records {
		if isPlan(r) || isUnencodedDebezium(r) {
			return true
		}
	}
	return false
}

// anyPlan reports whether any record is a message plan.
func anyPlan(records []opencdc.Record) bool {
	for _, r := range records {
		if isPlan(r) {
			return true
		}
	}
	return false
}

// planSlot is one Kafka message of a batch and the record it belongs to.
type planSlot struct {
	record int
	rec    *kgo.Record
}

// producePlans writes a batch that holds message plans. Every message of every
// record is produced, each with its own promise, and the returned count is the
// index of the first record that has a message not confirmed, in record order:
// the SDK acks exactly records[:n].
//
// Invariant 1: a record is acked only when every message of its plan is
// confirmed by the broker. A plan is written all or nothing from the point of
// view of the ack, so a crash after some messages replays the whole plan
// (at-least-once, invariant 3).
func (p *FranzProducer) producePlans(ctx context.Context, records []opencdc.Record) (int, error) {
	var (
		slots      []planSlot
		prepareErr error
		// stop is the index of the record that failed preparation; records
		// before it are produced and acked, it and the rest are not.
		stop = len(records)
	)
	for i, r := range records {
		msgs, err := p.preparePlanRecord(ctx, r)
		if err != nil {
			stop, prepareErr = i, fmt.Errorf("failed to prepare record %d: %w", i, err)
			break
		}
		for _, m := range msgs {
			slots = append(slots, planSlot{record: i, rec: m})
		}
	}

	results := make([]error, len(slots))
	var wg csync.WaitGroup
	for j, sl := range slots {
		wg.Add(1)
		p.client.Produce(ctx, sl.rec, func(_ *kgo.Record, err error) {
			results[j] = err // each promise writes only its own slot
			wg.Done()
		})
	}
	// Everything is enqueued: send it now instead of after ProducerLinger.
	p.unlinger(ctx)

	if err := wg.Wait(ctx); err != nil {
		return 0, fmt.Errorf("failed to wait for all records to be produced: %w", err)
	}

	// n is the first record, in record order, with an unconfirmed message,
	// never a position in completion order (#308).
	for j, err := range results {
		if err != nil {
			return slots[j].record, fmt.Errorf("failed to produce record %d: %w", slots[j].record, err)
		}
	}
	if prepareErr != nil {
		return stop, prepareErr
	}
	return len(records), nil
}

// preparePlanRecord returns the Kafka messages of one record: the messages of
// its plan, or the one message of an ordinary record that shares the batch.
// A Debezium-mode record that never went through debezium.encode fails here
// (KAFKA_DEBEZIUM_RECORD_UNENCODED): typed values must not reach a topic as an
// ordinary message.
func (p *FranzProducer) preparePlanRecord(ctx context.Context, r opencdc.Record) ([]*kgo.Record, error) {
	if isUnencodedDebezium(r) {
		// guard: debezium-record-unencoded tests=TestProducePlans_UnencodedDebeziumRecordIsRefused
		return nil, fmt.Errorf("%w: the record carries debezium.* metadata but no %s; place debezium.encode last on the path to this destination",
			ErrCodeDebeziumRecordUnencoded, MetaMessagesVersion)
	}
	if !isPlan(r) {
		rec, err := p.prepareRecord(ctx, r)
		if err != nil {
			return nil, err
		}
		return []*kgo.Record{rec}, nil
	}
	if p.mirror {
		return nil, fmt.Errorf("%w: mirror mode copies records verbatim and cannot write a message plan", ErrCodePlanWithMirror)
	}
	if !p.acksAll {
		// guard: plan-requires-acks-all tests=TestProducePlans_RequiresAcksAll
		return nil, fmt.Errorf("%w: a message plan needs acks=all (and idempotent writes) so its messages keep their order in a partition; set acks to all",
			ErrCodeAcksRequired)
	}
	msgs, err := parsePlan(r)
	if err != nil {
		return nil, err
	}
	for i, m := range msgs {
		// guard: plan-message-size-checked-up-front tests=TestProducePlans_OversizedMessageProducesNothing
		// Refuse before anything of the plan is produced: a message franz-go
		// would refuse after its siblings were written leaves a delete without
		// its tombstone in the topic for as long as the plan keeps failing.
		if maxMessageWireBound(m) > int64(p.batchBytes) {
			return nil, fmt.Errorf("%w: message %d of the plan can be up to %d bytes on the wire, above batchBytes %d; raise batchBytes",
				ErrCodeMessageTooLarge, i, maxMessageWireBound(m), p.batchBytes)
		}
	}
	return msgs, nil
}
