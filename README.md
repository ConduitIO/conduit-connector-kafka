# Conduit Connector Kafka

The Kafka connector is one of [Conduit](https://github.com/ConduitIO/conduit) builtin plugins. It provides both, a
source and a destination connector for [Apache Kafka](https://kafka.apache.org).

## Compatible systems

A broker is listed as compatible only when a CI job runs this connector's
integration suite and the SDK acceptance suite v2 against it. The jobs are in
`.github/workflows/test.yml` and `compat.yml`, with images pinned by digest.
Nothing here is claimed from a vendor's documentation.

| System | Version tested | Result | Caveats |
| --- | --- | --- | --- |
| Apache Kafka (`apache/kafka-native`) | 4.0.0 | Pass (`test-kafka`, every PR) | The reference. |
| Redpanda | v25.1.5 | Pass (`test-redpanda`, every PR; the kill -9 test in `chaos.yml`) | See the Redpanda section for the timestamp bounds it does not enforce. |
| Redpanda | v26.2.2 (current) | Pass (`compat (redpanda v26.2.2)`: integration tests and acceptance suite v2) | Not run under the kill -9 chaos test. |
| WarpStream | agent v863, `warpstream local` | **Fails, not supported** ([#378](https://github.com/ConduitIO/conduit-connector-kafka/issues/378)) | The broker does not return `max.message.bytes`, so mirror mode refuses it with `KAFKA_TOPIC_CONFIG_UNREADABLE`; it fails a whole produce request for one oversize record; one acceptance case times out. Not in CI. |
| Amazon MSK, Azure Event Hubs | | Untested, needs account | Not claimed. They need a cloud account, which CI does not have. |

<!-- readmegen:description -->
## Source

A Kafka source connector is represented by a single consumer in a Kafka consumer
group. By virtue of that, a source's logical position is the respective
consumer's offset in Kafka. Internally, though, we're not saving the offset as
the position: instead, we're saving the consumer group ID, since that's all
which is needed for Kafka to find the offsets for our consumer.

A source is associated with a consumer group ID when it is first opened. Set
`groupID` to choose it; otherwise a random one is generated and kept in the
position.

### Headers

Each Kafka header is emitted as a metadata entry `kafka.header.<key>` holding
the header value. Metadata is a string map, so a key that repeats in one
record keeps its last value there, and a null value is an empty one.

`kafka.headers` is the source of truth for a record's headers. The source
always emits it when the record has headers: the full ordered list as JSON
(`[{"k":<base64 key>,"v":<base64 value or null>}, ...]`), with repeated keys as
separate elements, binary keys and values, and null kept apart from empty.
The `kafka.header.<key>` entries are a last-value-wins view kept for existing
processors. With every record that has headers the source also emits
`kafka.headers.marker`, a JSON value holding a digest of `kafka.headers` and
a digest of the per-key entries as emitted. The Kafka destination uses it to
tell which of the two a processor changed (see the destination's Headers
section). The
marker, the list and the entries together add roughly 2.4 to 2.7 times the
size of short headers to each record's metadata.

A header whose key or value is not valid UTF-8 is emitted unchanged, but a
record carrying it cannot be marshalled as an OpenCDC protobuf record: it
fails wherever records cross a protobuf boundary (a standalone connector or
processor, the API), and JSON encoders replace the invalid bytes with U+FFFD.
The source logs `KAFKA_LEGACY_HEADER_NOT_UTF8` at WARN once per header key,
with the key as base64 in `header_key_b64` (the value is never logged), and
reports the count as `kafka_source_legacy_header_not_utf8_total` in the logs
and at teardown. A future version will omit such entries by default, after
the deprecation period
([#319](https://github.com/ConduitIO/conduit-connector-kafka/issues/319)).

With `emitMirrorMetadata` on, the record stays safe to marshal and no header
is left out of the per-key view. A header whose value is not valid UTF-8 is
emitted as `kafka.headerb64.<key>` holding the standard padded base64 of the
value, and a header whose key is not valid UTF-8 as
`kafka.headerkey.<key>`, where `<key>` is the unpadded base64url of the key
and the value is the standard padded base64 of the header value. A
processor can edit or delete such an entry like any other; the Kafka
destination always decodes these two namespaces. `kafka.header.<key>` keeps
its raw value for every header in the default output, as before.

### Batching

The source reads in batches. It blocks for the first record, then hands over
the records the broker has already delivered, up to `sdk.batch.size`; it
never waits for a batch to fill. A sparse topic therefore still delivers
straight away, a record at a time, while a busy one delivers full batches,
which is what amortizes Conduit's fixed per-read cost.

`sdk.batch.size` defaults to 1000 here, above the connector SDK's own
default of 100, because one Kafka fetch carries up to 1MiB per partition --
far more than 100 records at ordinary record sizes. A lower cap does not
make the fetch smaller, it only spreads one fetch over more reads. Kafka
Connect's comparable consumer default is `max.poll.records=500`.

Set `sdk.batch.delay` above 0 to collect for a fixed window instead, or set
both `sdk.batch.size` and `sdk.batch.delay` to 0 to read one record per call.

The batch size does not change the guarantees below. The redelivery bound
after a crash is `commitOffsetsSize`, not the batch size, because only acked
records are ever committed; records read but not yet acked are not committed
at all and are re-delivered, which is the at-least-once guarantee the source
already provides.

## Destination

The destination connector writes records to Kafka.

### Output format

The output format can be adjusted using configuration options provided by the
connector SDK:

- `sdk.record.format`: used to choose the format
- `sdk.record.format.options`: used to configure the specifics of the chosen format

See [this article](https://conduitdata.io/docs/using/connectors/configuration-parameters/output-format) for more
info on configuring the output format.

### Headers

Outside mirror mode the destination writes the record's Kafka headers. It
reads only the per-key entries (`kafka.header.<name>`,
`kafka.headerb64.<name>` and `kafka.headerkey.<base64url key>`),
`kafka.headers` and `kafka.headers.marker`; `opencdc.*`, `conduit.*` and every other metadata key
are never written as a header.

- Without `kafka.headers` (a record from another producer) it writes one
  header per per-key entry, ordered by name. The value of a
  `kafka.header.<name>` entry is its bytes verbatim, binary included, and an
  empty entry is an empty value; a `kafka.headerb64.<name>` or
  `kafka.headerkey.<key>` entry is base64 decoded first, and invalid base64
  fails the record with `KAFKA_HEADERS_INVALID`. A key with entries in two
  namespaces fails it with `KAFKA_HEADERS_CONFLICT`. Repeated keys and null values cannot be restored from these
  entries.
- With `kafka.headers` (the Kafka source emits it) the list is the source of
  truth: order, repeated keys, binary keys and values, and null against
  empty values arrive unchanged. The source also emits
  `kafka.headers.marker`: a digest of the list and a digest of the per-key
  entries as emitted (version 2; a version 1 marker, which digests
  `kafka.header.<name>` only and lists the keys it left out, is still read).
  The destination compares the digests with what it received:
  - neither changed: the list is written;
  - only the entries changed (a processor edited, added or removed
    per-key entries): the changes are applied to the list. An
    entry equal to the last value of its key leaves the key as the list has
    it. A different entry replaces all values of that key with the one
    value, at the position of the key's first element. An entry for a key not
    in the list is appended. A key of the list with no entry in any namespace is
    removed (only for a version 1 marker, the keys it lists as left out are
    kept);
  - only `kafka.headers` changed: the list is written;
  - both changed, `kafka.headers` removed, or a marker that does not describe
    the record: the record fails with `KAFKA_HEADERS_CONFLICT`. Make the
    views agree again (undo the edit to one of them). Removing
    `kafka.headers.marker` does not skip the check, see the next item. If
    you removed `kafka.headers`, also remove the marker: the destination
    then writes one header per remaining per-key entry.
- A `kafka.headers` without a marker (a source that predates it, or a
  marker a processor removed) is written as the list only if the per-key
  entries agree with it: each entry equals the last value of its key in the
  list, and every key of the list has an entry, except that a key or value
  that is not valid UTF-8 may have none. Otherwise the record
  fails with `KAFKA_HEADERS_CONFLICT`. To write only the per-key entries,
  remove `kafka.headers` and the marker.

A malformed `kafka.headers` fails with `KAFKA_HEADERS_INVALID` and a
malformed marker with `KAFKA_HEADERS_MARKER_INVALID`. A header is written,
edited or removed by the user, never dropped silently. To send records
without headers, remove `kafka.headers`, `kafka.headers.marker` and the
per-key entries with a processor. Before
[#380](https://github.com/ConduitIO/conduit-connector-kafka/issues/380)
the destination dropped all headers outside mirror mode: consumers of the
destination topic now see them.

### Batching

Batching can also be configured using connector SDK provided options:

- `sdk.batch.size`: maximum number of records in batch before it gets written to
  the destination (defaults to 1000)
- `sdk.batch.delay`: maximum delay before an incomplete batch is written to the
  destination (defaults to 100ms)

The defaults batch the writes. With a size of 0 every record is a separate
produce round trip.

### Message plans

A record whose metadata has `kafka.messages.version` is a message plan, not one
Kafka message. Its `.Payload.After` holds a frame of the messages to produce for
it, written by the `debezium.encode` processor of Conduit's Debezium-compatible
output, which turns one change into the messages Debezium would write: a delete
and its tombstone, or the delete, tombstone and create of a primary-key change.
The frame is `{"version":1,"messages":[{"topic","key","value","headers"}, ...]}`
with base64 `key`, `value` and header values; `null` means a null key, a
tombstone value or a header with no value, which is not the same as empty.

The destination produces every message of the plan, each to its own topic with
its own key, value and headers, and acks the record only when the broker has
confirmed all of them. If any message fails the record is not acked and the
whole plan is written again on retry, so consumers can see the first messages
twice (at-least-once). The destination fails the record, before producing any of
its messages, when:

- `acks` is not `all` (`KAFKA_ACKS_REQUIRED`): the messages of one change keep
  their order in a partition only with `acks=all` and idempotent writes;
- the frame is malformed, has an unknown version, a bad base64 value or an
  invalid topic (`KAFKA_PLAN_INVALID`);
- a message could exceed `batchBytes` on the wire (`KAFKA_MESSAGE_TOO_LARGE`),
  so a later message of the plan can never fail after an earlier one was
  written; the check is an upper bound a few dozen bytes above the real size, so
  a message that close to the limit is refused too: raise `batchBytes`;
- `mirror` is on (`KAFKA_PLAN_WITH_MIRROR`).

A record that still carries `debezium.*` metadata but no plan marker, a typed
record that skipped `debezium.encode`, is refused with
`KAFKA_DEBEZIUM_RECORD_UNENCODED` instead of being written to a topic as an
ordinary message.

The parameter `conduit.capability.messages.version` is a capability marker the
engine reads to tell that this destination understands plans. It can only be set
to its default.

## Delivery semantics

These are the guarantees that the connector's CI checks with the SDK
acceptance suite v2 and a kill -9 test, and the conditions under which they
hold.

### Source guarantees

- **At-least-once.** The source commits a record's offset to its consumer group
  only after Conduit acknowledged the record. It never commits an offset it
  has not been acked for.
- **Commits are batched**, so a restart after a crash re-delivers records:
  offsets are committed after every `commitOffsetsSize` acks (default 1000),
  every `commitOffsetsDelay` (default 5s), and when the pipeline stops
  gracefully. After a crash (kill -9, power loss) the source re-delivers at
  most the records acked since the last commit, fewer than `commitOffsetsSize`
  when commits succeed. Setting `commitOffsetsSize` to 1 commits on every ack
  and lowers throughput.
- **Ordering:** records of one partition are delivered in offset order, so
  records with the same key (which Kafka keeps in one partition) arrive in the
  order they were written. Re-delivery after a restart repeats a suffix of each
  partition, in order. There is no order between partitions.
- **Resume uses the consumer group**, not the offset in the Conduit position.
  If the group's committed offsets are gone (the group was deleted, or the
  pipeline was stopped longer than the broker's `offsets.retention.minutes`,
  7 days by default), the source starts where `readFromBeginning` says: from
  the beginning of the topic (re-delivery), or from the end, which **skips the
  records written while the pipeline was stopped**. Use
  `readFromBeginning: true` where skipping is not acceptable.
- **Restart after a crash can pause.** The crashed instance stays a member of
  the consumer group until the broker's session timeout expires (45s by
  default), and the partitions it held are not consumed until then.

### Destination guarantees

- **At-least-once.** A record is acknowledged to Conduit only after the broker
  confirmed it. With `acks: all` (the default) that means the in-sync replicas
  have it. `acks: one` acknowledges after the leader alone has it, and a leader
  failure can lose acknowledged records; `acks: none` acknowledges without any
  confirmation. Only `acks: all` keeps the at-least-once guarantee.
- **`acks: none` is unsafe.** The producer does not wait for the broker, so
  Conduit acknowledges a record upstream before the broker has it, and a
  broker error, a leader change or a crash loses it with no error and no
  redelivery. This breaks Conduit's at-least-once guarantee. It is opt-in and
  is not a supported delivery mode for data you cannot lose. `mirror` refuses it.
- **Not idempotent.** A record that is replayed after a crash is written again.
  The idempotent producer (on with `acks: all`) removes duplicates from its own
  retries of a produce request, not from a record sent twice.
- **Ordering:** records with the same key go to the same partition (key hash)
  in the order Conduit wrote them, as long as the partition count of the topic
  does not change. One exception: if the broker rejects a record after it was
  enqueued (for example `MESSAGE_TOO_LARGE`), the later records of the same
  batch may already be written. Conduit is told the batch failed from that
  record on, and when the records are replayed the rejected record is stored
  after them, together with duplicates of them.
- **Writes can wait for an unreachable broker without a bound** when
  `deliveryTimeout` is 0 (the default). Cancelling the pipeline ends the wait
  and nacks the records; nothing unconfirmed is acknowledged.
- **Large records:** a record must fit in `batchBytes` (default 1000012 bytes)
  and in the topic's `max.message.bytes`, after the output format is applied.
  The default `opencdc/json` format base64-encodes raw payloads, which adds
  about a third, so with the defaults the largest raw payload is about
  730 KiB (roughly 750000 bytes, less the record's key and metadata). Larger
  records need a higher `batchBytes` and a higher `max.message.bytes` on the
  topic (and on the broker, if its `message.max.bytes` is lower). The
  acceptance suite's 1 MiB records run with both set to 4 MiB.

### Acceptance suite claims

The acceptance suite v2 run (revision 2.1.0) claims per-key ordering for the
source, a redelivery bound of 1000 records after a restart, and a
non-idempotent destination. The write-count check (DST-12) runs: the
suite's driver supplies a poison record, a value larger than `batchBytes`
that the producer always refuses, and the check places it first, in the
middle and last in a batch and verifies that every record the destination
acks is stored and the poison record is not acked.

- **Redelivery bound.** The suite's default bound is 10. The source's bound,
  read from the code, is `commitOffsetsSize`: offsets are committed
  synchronously once that many acks have accumulated, so at most
  `commitOffsetsSize`-1 acked records are uncommitted when the process dies.
  The suite's restart case and the kill -9 test did not exceed it, which
  shows it is not violated in those runs; it is not a measured maximum. The
  bound of 1000 holds only for `commitOffsetsSize` up to 1000 (the default).
  A larger value raises the bound with it, and such a configuration is
  outside what the certification covers.
- **Destination per-key ordering is not claimed**, and the suite's ordering
  case for the destination is skipped, because of the exception above: a
  record the broker rejects after it was enqueued is stored after later
  records of its batch when the batch is replayed.
- **Killing a source in-process.** The suite kills a source inside the test
  process, which leaves its consumer group membership alive. The test closes
  the killed source's client without committing, which releases its
  partitions. A real process death sends no LeaveGroup: the broker drops the
  member only when its session times out (see "Restart after a crash can
  pause" above). The kill -9 test covers a real process death.

## Mirroring (Kafka→Kafka)

To copy a topic faithfully, preserving key, value, headers, timestamp and
partition, set `emitMirrorMetadata: true` on the source and `mirror: true` on
the destination:

```yaml
version: 2.2
pipelines:
  - id: mirror
    status: running
    connectors:
      - id: source
        plugin: "kafka"
        type: source
        settings:
          servers: "localhost:9092"
          topics: "orders"
          readFromBeginning: "true"
          emitMirrorMetadata: "true"
      - id: destination
        plugin: "kafka"
        type: destination
        settings:
          servers: "localhost:9092"
          topic: "orders.mirror"
          mirror: "true"
```

`mirror` writes each record to the destination partition named by the source
partition, so a consumer of the copy sees the same per-partition order as the
source. Rules and caveats:

- The destination topic must already exist (mirror mode does not auto-create
  it) and have at least as many partitions as the source topic; otherwise the
  first record fails with `KAFKA_PARTITION_COUNT_MISMATCH`, and a record whose
  partition is missing fails with `KAFKA_PARTITION_OUT_OF_RANGE`. A
  destination with more partitions is allowed: the extra partitions stay
  empty, and key-hash locality is not preserved.
- `mirror` requires `acks: all` and rejects `deliveryTimeout` and a user-set
  `sdk.record.format`; it writes the record value bytes verbatim, bypassing
  the output format.
- Per-partition order is preserved until the first produce error after a
  record is enqueued (for example the broker rejects it); after that the
  partition may hold later records before an earlier one, and the connector
  logs a WARN with `kafka_destination_post_enqueue_errors_total`. The remedy
  is to re-seed the affected partition.
- In mirror mode a record whose `kafka.headers` metadata is missing fails
  with `KAFKA_HEADERS_MISSING`: set `emitMirrorMetadata` on the source, or
  set `allowLossyHeaders` to rebuild the headers from the per-key entries
  (repeated keys collapse and order is not kept). A malformed
  `kafka.headers` fails with `KAFKA_HEADERS_INVALID`; a processor rewrote
  it, so do not edit it.
- A mirror pipeline must keep the default error policy (a DLQ with
  `window-size: 0` or a nack threshold above 0 turns a configuration error
  into silent record loss).
- A mirror needs a bounded recovery loop. Under the default DLQ a produce
  error does not stop the pipeline: it recovers, re-reads the same batch and
  produces it again, and without a bound that repeats forever, adding
  duplicates after the rejected record on every pass. Conduit passes the
  pipeline's `pipelines.error-recovery.max-same-record-retries` to the
  connector, and `Open` fails with `KAFKA_MIRROR_RECOVERY_UNBOUNDED` unless
  it is 1 or more (the engine default, -1, is unbounded; 10 is a reasonable
  start). A Conduit that does not pass the setting counts as unbounded.
- The destination topic's configuration is checked before any record is
  produced, and again every `topicConfigRefreshInterval` (default 5m) and
  after a broker `INVALID_TIMESTAMP`. A record is refused, never written,
  when the topic has `message.timestamp.type=LogAppendTime`
  (`KAFKA_TIMESTAMP_TYPE_LOG_APPEND`), when the record's timestamp is
  outside `message.timestamp.before.max.ms`, `after.max.ms` or
  `difference.max.ms` (`KAFKA_TIMESTAMP_OUT_OF_RANGE`), or when
  `cleanup.policy` contains `delete` and the record is older than
  `retention.ms` (`KAFKA_TIMESTAMP_OLDER_THAN_RETENTION`): the broker
  acknowledges such a record and then deletes it. A configuration change
  between two refreshes is not seen, so keep `retention.ms` above the age of
  the records you mirror. If the connector cannot read the topic
  configuration (no `DESCRIBE_CONFIGS` ACL, an unsupported broker),
  `Open` fails with `KAFKA_TOPIC_CONFIG_UNREADABLE`. `allowUncheckedTopicConfig`
  turns every one of these checks off and logs a WARN at start and at each
  refresh: setting it asserts that retention, timestamp type and bounds are
  compatible with the records being mirrored.
- Mirror mode must be able to notice a destination topic that was dropped
  and created again while the pipeline runs (the records mirrored before
  would be gone, with no error). That needs a topic ID from the broker
  (Metadata v10 or later). If the broker reports none for the destination
  topic, `Open` fails with `KAFKA_MIRROR_RECREATION_UNVERIFIABLE`; this is
  decided from what the broker reports, not from which broker it is.
  `allowUnverifiableRecreation` runs mirror mode anyway: a recreate that
  only this pipeline refills is still detected
  (`KAFKA_DESTINATION_TOPIC_RECREATED`), but one refilled by another
  producer is not. It logs a WARN at start. See
  `docs/operations/kafka-mirror.md`.
- A cached topic configuration is used only while it is younger than
  `topicConfigRefreshInterval`. Past that it is read again, and if that
  fails, for any reason, records fail with `KAFKA_TOPIC_CONFIG_UNREADABLE`
  until it can be read: the connector never produces under settings it could
  not verify within the last interval. The failed batch is nacked and the
  engine's bounded recovery retries it.
- A record whose estimated size with headers (an upper bound of the encoded
  record batch v2 size: key, value, headers and the 61 byte batch header and
  record framing at their widest, uncompressed) exceeds the lower of the topic's
  `max.message.bytes` and `batchBytes` is refused with
  `KAFKA_RECORD_TOO_LARGE`; the estimate is conservative because the broker
  measures after compression, so set `maxMessageBytesOverride` to let the
  broker judge. A broker `MESSAGE_TOO_LARGE` (or `INVALID_TIMESTAMP`) drops the cached topic
  configuration, so the next record reads it again and fails if it cannot. A `batchBytes` above the topic limit fails the first record
  with `KAFKA_BATCH_BYTES_EXCEEDS_TOPIC_MAX`.
- `produceTimeout` is one deadline for a whole `Write`: preparing the
  records (topic config and metadata reads), enqueueing them and waiting for
  confirmation. A full client buffer or an unanswered metadata request ends
  in `KAFKA_PRODUCE_TIMEOUT`, not a stall, and a batch never takes N times a
  per-record wait. A record for a partition added after
  the pipeline started is written once the client learns of the partition
  (up to 10s), instead of failing.

## Mirror metrics and runbook

The built-in connector registers these on the Prometheus default registry
(the registry `conduit run` serves on `/metrics`): `kafka_destination_mirror_records_total{topic}`,
`kafka_destination_record_failures_total{code}`,
`kafka_destination_post_enqueue_errors_total{topic,partition}` (alert on any
increase: that partition may now be out of order),
`kafka_destination_topic_config_refresh_failures_total{topic,class}`,
`kafka_destination_unchecked_topic_config{topic}`,
`kafka_destination_lossy_header_fallback_total{topic}`,
`kafka_destination_produce_timeouts_total{topic}`. A standalone connector or
an embedded Conduit does not expose them; the same names are log fields
there. Every error code, its cause and its fix are in
`docs/operations/kafka-mirror.md` in the connector repository.

## Redpanda

The kafka connector is the Redpanda profile: the retired labs `redpanda`
connector is replaced by this connector pointed at a Redpanda cluster
(`servers` set to the Redpanda Kafka API address). CI runs the integration,
acceptance-v2 and kill -9 tests against both Apache Kafka and Redpanda. Mirror
mode works on both brokers; Redpanda does not return or enforce the
`message.timestamp.before/after.max.ms` bounds, so only the timestamp type and
retention rules can differ from Apache Kafka.

## SASL needs TLS

A source or destination with `saslMechanism` set and `tls.enabled` false
refuses to start with `KAFKA_SASL_REQUIRES_TLS` (config path `tls.enabled`):
the credentials, and with PLAIN the password itself, would cross the network
unencrypted. Set `tls.enabled` to `true`. For a trusted network, such as a
local development cluster, `saslAllowPlaintext: "true"` accepts the exposure;
the connector then starts and logs the same code at WARN.

## Host-supplied dialer

If the host that runs the connector puts a dialer on the context
(`dialer.WithDialContext` from `conduit-commons`), the connector opens every
broker connection through it: the seed brokers, brokers discovered from
metadata, reconnects, and the admin and metadata requests. When TLS is
enabled, the handshake runs over the connection the host dialer returns.
Without a host dialer the connector dials directly, as before.<!-- /readmegen:description -->

## Source Configuration Parameters

<!-- readmegen:source.parameters.yaml -->
```yaml
version: 2.2
pipelines:
  - id: example
    status: running
    connectors:
      - id: example
        plugin: "kafka"
        type: source
        settings:
          # Servers is a list of Kafka bootstrap servers, which will be used to
          # discover all the servers in a cluster.
          # Type: string
          # Required: yes
          servers: ""
          # Topics is a comma separated list of Kafka topics to read from.
          # Type: string
          # Required: yes
          topics: ""
          # CACert is the Kafka broker's certificate.
          # Type: string
          # Required: no
          caCert: ""
          # ClientCert is the Kafka client's certificate.
          # Type: string
          # Required: no
          clientCert: ""
          # ClientID is a unique identifier for client connections established
          # by this connector.
          # Type: string
          # Required: no
          clientID: "conduit-connector-kafka"
          # ClientKey is the Kafka client's private key.
          # Type: string
          # Required: no
          clientKey: ""
          # CommitOffsetsDelay defines how often consumed offsets should be
          # committed.
          # Type: duration
          # Required: no
          commitOffsetsDelay: "5s"
          # CommitOffsetsSize defines the maximum number of consumed offsets to
          # be committed at a time.
          # Type: int
          # Required: no
          commitOffsetsSize: "1000"
          # EmitMirrorMetadata, when true, additionally emits lossless mirror
          # metadata on every record: kafka.partition, kafka.partitions,
          # kafka.offset, kafka.timestamp, kafka.timestamp.type, kafka.headers,
          # kafka.key.null and kafka.value.null. It is off by default because
          # metadata is carried to every destination, and destinations that
          # serialize it write different bytes for pipelines that never asked
          # for mirroring. Enable it together with the destination's mirror
          # option to preserve header, partition and timestamp across a
          # Kafka-to-Kafka copy.
          # Type: bool
          # Required: no
          emitMirrorMetadata: "false"
          # GroupID defines the consumer group id.
          # Type: string
          # Required: no
          groupID: ""
          # InsecureSkipVerify defines whether to validate the broker's
          # certificate chain and host name. If 'true', accepts any certificate
          # presented by the server and any host name in that certificate.
          # Type: bool
          # Required: no
          insecureSkipVerify: "false"
          # ReadFromBeginning determines from whence the consumer group should
          # begin consuming when it finds a partition without a committed
          # offset. If this options is set to true it will start with the first
          # message in that partition.
          # Type: bool
          # Required: no
          readFromBeginning: "false"
          # RetryGroupJoinErrors determines whether the connector will
          # continually retry on group join errors.
          # Type: bool
          # Required: no
          retryGroupJoinErrors: "true"
          # AllowPlaintext lets SASL authenticate over a connection that is not
          # protected by TLS (tls.enabled is false). This exposes the SASL
          # credentials, and with PLAIN the password itself, to anyone who can
          # observe the network path to the brokers. By default the connector
          # refuses to start in that configuration. Only set this for a trusted
          # network, such as a local development cluster.
          # Type: bool
          # Required: no
          saslAllowPlaintext: "false"
          # Mechanism configures the connector to use SASL authentication. If
          # empty, no authentication will be performed.
          # Type: string
          # Required: no
          saslMechanism: ""
          # Password sets up the password used with SASL authentication.
          # Type: string
          # Required: no
          saslPassword: ""
          # Username sets up the username used with SASL authentication.
          # Type: string
          # Required: no
          saslUsername: ""
          # TLSEnabled defines whether TLS is needed to communicate with the
          # Kafka cluster.
          # Type: bool
          # Required: no
          tls.enabled: "false"
          # Maximum delay before an incomplete batch is read from the source. 0
          # returns what is already queued without waiting.
          # Type: duration
          # Required: no
          sdk.batch.delay: "0s"
          # Maximum size of batch before it gets read from the source.
          # Type: int
          # Required: no
          sdk.batch.size: "1000"
          # Specifies whether to use a schema context name. If set to false, no
          # schema context name will be used, and schemas will be saved with the
          # subject name specified in the connector (not safe because of name
          # conflicts).
          # Type: bool
          # Required: no
          sdk.schema.context.enabled: "true"
          # Schema context name to be used. Used as a prefix for all schema
          # subject names. If empty, defaults to the connector ID.
          # Type: string
          # Required: no
          sdk.schema.context.name: ""
          # Whether to extract and encode the record key with a schema.
          # Type: bool
          # Required: no
          sdk.schema.extract.key.enabled: "false"
          # The subject of the key schema. If the record metadata contains the
          # field "opencdc.collection" it is prepended to the subject name and
          # separated with a dot.
          # Type: string
          # Required: no
          sdk.schema.extract.key.subject: "key"
          # Whether to extract and encode the record payload with a schema.
          # Type: bool
          # Required: no
          sdk.schema.extract.payload.enabled: "false"
          # The subject of the payload schema. If the record metadata contains
          # the field "opencdc.collection" it is prepended to the subject name
          # and separated with a dot.
          # Type: string
          # Required: no
          sdk.schema.extract.payload.subject: "payload"
          # The type of the payload schema.
          # Type: string
          # Required: no
          sdk.schema.extract.type: "avro"
```
<!-- /readmegen:source.parameters.yaml -->

## Destination Configuration Parameters

<!-- readmegen:destination.parameters.yaml -->
```yaml
version: 2.2
pipelines:
  - id: example
    status: running
    connectors:
      - id: example
        plugin: "kafka"
        type: destination
        settings:
          # Servers is a list of Kafka bootstrap servers, which will be used to
          # discover all the servers in a cluster.
          # Type: string
          # Required: yes
          servers: ""
          # Acks defines the number of acknowledges from partition replicas
          # required before receiving a response to a produce request. None =
          # fire and forget, one = wait for the leader to acknowledge the
          # writes, all = wait for the full ISR to acknowledge the writes.
          # Type: string
          # Required: no
          acks: "all"
          # AllowLossyHeaders, valid only with mirror, writes headers rebuilt
          # from kafka.header.<k> entries when kafka.headers is absent (repeated
          # keys collapsed, order undefined). Without it, mirror mode fails a
          # record whose kafka.headers is missing.
          # Type: bool
          # Required: no
          allowLossyHeaders: "false"
          # AllowUncheckedTopicConfig, valid only with mirror, skips every
          # destination topic configuration check (timestamp type, timestamp
          # bounds, retention) when the connector is not allowed to read the
          # topic configuration. Without it, mirror mode refuses to run on a
          # topic whose configuration it cannot read, because a retention
          # shorter than the age of a mirrored record makes the broker delete
          # the record right after acknowledging it. Setting it asserts that
          # retention.ms, message.timestamp.type and the timestamp bounds of
          # every destination topic are compatible with the age of the records
          # being mirrored.
          # Type: bool
          # Required: no
          allowUncheckedTopicConfig: "false"
          # AllowUnverifiableRecreation, valid only with mirror, lets mirror
          # mode run on a destination topic for which the broker reports no
          # topic ID (a broker without Metadata v10, for example Redpanda
          # v25.1.5). Without it, Open refuses with
          # KAFKA_MIRROR_RECREATION_UNVERIFIABLE, because a topic dropped and
          # created again while the pipeline runs, then refilled by another
          # producer, cannot be told apart from the original, and the records
          # mirrored before are lost with no error. With it, a recreate that
          # only this pipeline refills is still detected (best effort, from the
          # offsets it saw confirmed), and a warning is logged at start. Setting
          # it asserts that nothing else drops, recreates and writes to the
          # destination topic while the pipeline runs.
          # Type: bool
          # Required: no
          allowUnverifiableRecreation: "false"
          # BatchBytes limits the maximum size of a request in bytes before
          # being sent to a partition. This mirrors Kafka's max.message.bytes.
          # Type: int
          # Required: no
          batchBytes: "1000012"
          # CACert is the Kafka broker's certificate.
          # Type: string
          # Required: no
          caCert: ""
          # ClientCert is the Kafka client's certificate.
          # Type: string
          # Required: no
          clientCert: ""
          # ClientID is a unique identifier for client connections established
          # by this connector.
          # Type: string
          # Required: no
          clientID: "conduit-connector-kafka"
          # ClientKey is the Kafka client's private key.
          # Type: string
          # Required: no
          clientKey: ""
          # Compression set the compression codec to be used to compress
          # messages.
          # Type: string
          # Required: no
          compression: "snappy"
          # MessagesCapability declares that this destination reads message
          # plans (records marked kafka.messages.version, written by
          # debezium.encode). It is a capability marker, not a setting: the
          # engine reads its declared default to decide whether a pipeline-level
          # debezium.encode may feed this destination, so it can only be set to
          # that default.
          # Type: string
          # Required: no
          conduit.capability.messages.version: "1"
          # RecoveryBound is set by Conduit, never by the user: the value of the
          # engine setting pipelines.error-recovery.max-same-record-retries for
          # the pipeline this connector runs in. Mirror mode refuses to open
          # unless it is at least 1, because with the engine default (-1,
          # unbounded) a produce error makes the pipeline re-read and re-produce
          # the same batch without end, appending duplicates after the rejected
          # record on every pass. A Conduit that predates the setting does not
          # provide it, which counts as unbounded.
          # Type: string
          # Required: no
          conduit.pipeline.maxSameRecordRetries: ""
          # DeliveryTimeout for write operation performed by the Writer.
          # Type: duration
          # Required: no
          deliveryTimeout: "0s"
          # InsecureSkipVerify defines whether to validate the broker's
          # certificate chain and host name. If 'true', accepts any certificate
          # presented by the server and any host name in that certificate.
          # Type: bool
          # Required: no
          insecureSkipVerify: "false"
          # MaxMessageBytesOverride, when non-zero, replaces the destination
          # topic's max.message.bytes in the record size checks. The default
          # check estimates the uncompressed size, which is conservative because
          # the broker applies the limit after compression; raise this when your
          # data compresses well and let the broker be the judge.
          # Type: int
          # Required: no
          maxMessageBytesOverride: "0"
          # Mirror enables Kafka-to-Kafka mirror mode: it writes the record's
          # key, value, headers, timestamp and partition to Kafka verbatim from
          # the mirror metadata the source emits when its emitMirrorMetadata
          # option is on. It requires acks=all, rejects deliveryTimeout > 0 and
          # a user-set sdk.record.format, and disables topic auto-creation. See
          # the kafka mirror passthrough design in ConduitIO/conduit.
          # Type: bool
          # Required: no
          mirror: "false"
          # ProduceTimeout is a connector-side bound on a Write in mirror mode,
          # because deliveryTimeout must stay unset there. Minimum 30s, maximum
          # 1h.
          # Type: duration
          # Required: no
          produceTimeout: "2m"
          # AllowPlaintext lets SASL authenticate over a connection that is not
          # protected by TLS (tls.enabled is false). This exposes the SASL
          # credentials, and with PLAIN the password itself, to anyone who can
          # observe the network path to the brokers. By default the connector
          # refuses to start in that configuration. Only set this for a trusted
          # network, such as a local development cluster.
          # Type: bool
          # Required: no
          saslAllowPlaintext: "false"
          # Mechanism configures the connector to use SASL authentication. If
          # empty, no authentication will be performed.
          # Type: string
          # Required: no
          saslMechanism: ""
          # Password sets up the password used with SASL authentication.
          # Type: string
          # Required: no
          saslPassword: ""
          # Username sets up the username used with SASL authentication.
          # Type: string
          # Required: no
          saslUsername: ""
          # TLSEnabled defines whether TLS is needed to communicate with the
          # Kafka cluster.
          # Type: bool
          # Required: no
          tls.enabled: "false"
          # Topic is the Kafka topic. It can contain a [Go
          # template](https://pkg.go.dev/text/template) that will be executed
          # for each record to determine the topic. By default, the topic is the
          # value of the `opencdc.collection` metadata field.
          # Type: string
          # Required: no
          topic: "{{ index .Metadata \"opencdc.collection\" }}"
          # TopicConfigRefreshInterval is how often the cached destination topic
          # configuration is read again in mirror mode. Minimum 10s. A
          # configuration change (an operator lowers retention.ms) is picked up
          # within this interval; records produced in between are not
          # re-checked.
          # Type: duration
          # Required: no
          topicConfigRefreshInterval: "5m"
          # Maximum delay before an incomplete batch is written to the
          # destination.
          # Type: duration
          # Required: no
          sdk.batch.delay: "100ms"
          # Maximum size of batch before it gets written to the destination.
          # Type: int
          # Required: no
          sdk.batch.size: "1000"
          # Allow bursts of at most X records (0 or less means that bursts are
          # not limited). Only takes effect if a rate limit per second is set.
          # Note that if `sdk.batch.size` is bigger than `sdk.rate.burst`, the
          # effective batch size will be equal to `sdk.rate.burst`.
          # Type: int
          # Required: no
          sdk.rate.burst: "0"
          # Maximum number of records written per second (0 means no rate
          # limit).
          # Type: float
          # Required: no
          sdk.rate.perSecond: "0"
          # The format of the output record. See the Conduit documentation for a
          # full list of supported formats
          # (https://conduitdata.io/docs/using/connectors/configuration-parameters/output-format).
          # Type: string
          # Required: no
          sdk.record.format: "opencdc/json"
          # Options to configure the chosen output record format. Options are
          # normally key=value pairs separated with comma (e.g.
          # opt1=val2,opt2=val2), except for the `template` record format, where
          # options are a Go template.
          # Type: string
          # Required: no
          sdk.record.format.options: ""
          # Whether to extract and decode the record key with a schema.
          # Type: bool
          # Required: no
          sdk.schema.extract.key.enabled: "true"
          # Whether to extract and decode the record payload with a schema.
          # Type: bool
          # Required: no
          sdk.schema.extract.payload.enabled: "true"
```
<!-- /readmegen:destination.parameters.yaml -->

## How to build?

Run `make build` to build the connector.

## Testing

Run `make test` to run all the unit and integration tests. Tests require Docker
to be installed and running. The command will handle starting and stopping
docker containers for you.

Tests will run twice, once against an Apache Kafka instance and a second time
against a [Redpanda](https://github.com/redpanda-data/redpanda) instance.

The broker is published on `127.0.0.1:9092` under the compose project
`conduit-connector-kafka-<broker>`. To run next to another broker, pick a
different port: `make test-kafka KAFKA_PORT=19092`. Tests find the broker
through `KAFKA_TEST_SERVERS`, which the Makefile sets.

`TestAcceptanceV2` runs the SDK's [acceptance suite
v2](https://github.com/ConduitIO/conduit-connector-sdk/blob/main/docs/acceptance-tests-v2.md).
To get its report, pass a directory, then check the report:

```sh
make test-kafka ACCEPTANCE_REPORT_DIR=$PWD
scripts/check-acceptance-report.sh acceptance-report-kafka.json
```

CI does this for both brokers and uploads the reports as artifacts. The
connector claims source ordering per key, at most 1000 re-delivered records
after a restart (above the suite's default of 10, so the report lists a
`max_redelivery` waiver; see "Acceptance suite claims" above), and a
non-idempotent destination. The write-count check (DST-12) runs against a
poison record the driver supplies (a value larger than `batchBytes`, which the
producer always refuses). It uses
the suite's process-death hook: the suite kills a source in-process, which
leaves its consumer group membership alive, and the hook closes the killed
source's client without committing, which releases its partitions (see
`acceptance_v2_test.go`).

`make test-chaos-kafka` and `make test-chaos-redpanda` run the kill -9 test in
`test/chaos` (build tag `chaos`). It copies 20000 records from one topic to
another through this connector's source and destination in a child process,
kills the child with SIGKILL four times while it copies, and checks after each
kill that every committed source offset is already in the destination
(no early ack) and that committed offsets never move back. After the last run
it checks that every record arrived, that duplicates stay within the
redelivery bound, that per-key order holds, and that a graceful stop commits
everything. Each restart waits for the killed instance's consumer group
session to expire, so the test takes about five minutes.

![scarf pixel](https://static.scarf.sh/a.png?x-pxid=713ea3ba-66e0-4130-bdd0-d7db4b8706a0)
