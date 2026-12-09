# Kafka mirror: error codes and what to do

One entry per code of `mirror` mode (`mirror: "true"` on the destination, `emitMirrorMetadata: "true"` on the
source). Every code except those under "Warnings" is a refusal: the record or the pipeline did not proceed, and nothing was acknowledged
upstream for it. The codes appear in the pipeline status, the connector log and the
`kafka_destination_record_failures_total{code}` metric.

Metrics are registered on the Prometheus default registry. For the built-in `kafka` connector that is the
registry `conduit run` serves on `/metrics`. A standalone connector or an embedded Conduit does not expose them;
the same names are log fields there.

## Refused at start

### `KAFKA_MIRROR_RECOVERY_UNBOUNDED`

- **Symptom.** The destination fails to open. The message names
  `pipelines.error-recovery.max-same-record-retries`.
- **Diagnosis.** Under the default error policy a produce error does not stop a pipeline: it recovers, re-reads
  the same batch and produces it again, and with the engine default (-1) that repeats without end, adding
  duplicates after the rejected record on every pass. Conduit tells the connector the effective value; a Conduit
  that does not (an older one) counts as unbounded.
- **Remediation.** Set `pipelines.error-recovery.max-same-record-retries` to 1 or more (10 is a reasonable start) in
  Conduit's own configuration and use a Conduit version that passes it to connectors. Do not put
  `conduit.pipeline.maxSameRecordRetries` in the pipeline: it is refused (`connector.reserved_setting`).

### `KAFKA_TOPIC_CONFIG_UNREADABLE`

- **Symptom.** The destination fails to open, or records fail, with this code. The message names the topic and what
  could not be read.
- **Diagnosis.** The connector reads the destination topic's configuration (DescribeConfigs) to protect the
  mirrored records: a retention shorter than a record's age makes the broker delete the record right after
  acknowledging it. It cannot verify that without the configuration. Causes: no `DESCRIBE_CONFIGS` ACL on the
  topic; a broker that does not return `cleanup.policy`, `message.timestamp.type`, `max.message.bytes` (or
  `retention.ms` on a `delete` topic); a broker that is unreachable for longer than `topicConfigRefreshInterval`
  (a cached configuration is never used past one interval). The metric
  `kafka_destination_topic_config_refresh_failures_total{class}` says whether it is transient or fatal.
- **Remediation.** Grant `DESCRIBE_CONFIGS` on the topic; restore the broker. If the broker cannot describe
  topic configuration, `allowUncheckedTopicConfig: "true"` turns every topic check off. It is an assertion that
  retention, timestamp type and bounds fit the records you mirror, and it is logged at WARN at start and at every
  refresh and shown by `kafka_destination_unchecked_topic_config`.

### `KAFKA_MIRROR_RECREATION_UNVERIFIABLE`

- **Symptom.** `Open` fails (a templated topic: the first record for it fails). The message names the topic.
- **Diagnosis.** Mirror mode must be able to notice that the destination topic was dropped and created again while
  the pipeline runs, because the mirror continues from the source's committed offset and the destination would
  silently lack everything mirrored before. The only signal that holds however the new topic is filled is the topic
  ID, which needs Metadata v10 or later. This broker answers a zero ID for the topic (Redpanda v25.1.5 does: it
  advertises Metadata up to v8 and the response carries `00000000-0000-0000-0000-000000000000`). The connector
  decides on that capability, never on the broker's name. Without an ID the offsets are the only evidence, and they
  cannot tell a recreated topic that another producer already filled apart from a normal one.
- **Remediation.** Prefer a broker that reports topic IDs. Otherwise set `allowUnverifiableRecreation: "true"`: it
  asserts that nothing else drops, recreates and writes to the destination topic while the pipeline runs. With it, a
  recreate that only this pipeline refills is still detected on the first write after it (best effort), and a WARN is
  logged at start. The known limit it accepts: a recreate followed by writes from another producer past what this
  pipeline wrote is not detected, and the earlier records are lost with no error
  (`TestMirror_Integration_PrefilledRecreatedTopicIsAKnownLimit` keeps it as an expected failure).

### `KAFKA_DESTINATION_TOPIC_RECREATED`

- **Symptom.** Every write fails with this code until the pipeline is restarted.
- **Diagnosis.** The destination topic was dropped and created again (or truncated) while the pipeline ran: its topic
  ID changed, a confirmed offset went backwards, or a partition ends below what the pipeline wrote. The records
  mirrored before are not in the new topic.
- **Remediation.** Re-seed: reset the source consumer group to the earliest retained offset and restart. Restarting
  without that accepts the new, partial topic as the baseline.

### `KAFKA_DESTINATION_TOPIC_MISSING`

- **Symptom.** `Open` (static topic) or the first record for a templated topic fails.
- **Diagnosis.** Mirror mode does not auto-create topics: a broker-default topic usually has the wrong partition
  count.
- **Remediation.** Create the topic with at least as many partitions as the source.

### Config validation: `KAFKA_MIRROR_ACKS`, `KAFKA_DELIVERY_TIMEOUT_WITH_TIMESTAMP`, `KAFKA_MIRROR_FORMAT_SET`, `KAFKA_PRODUCE_TIMEOUT_OUT_OF_RANGE`, `KAFKA_TOPIC_CONFIG_REFRESH_INTERVAL_OUT_OF_RANGE`, `KAFKA_ALLOW_UNCHECKED_TOPIC_CONFIG_NEEDS_MIRROR`, `KAFKA_ALLOW_UNVERIFIABLE_RECREATION_NEEDS_MIRROR`

- **Remediation.** The message names the option: `mirror` needs `acks: all`, no `deliveryTimeout`, no
  `sdk.record.format`; `produceTimeout` is between 30s and 1h; `topicConfigRefreshInterval` is at least 10s;
  `allowUncheckedTopicConfig` and `allowUnverifiableRecreation` need `mirror`.

### `KAFKA_SASL_REQUIRES_TLS`

Applies to the source and the destination, mirror mode or not.

- **Symptom.** The connector fails to open with config path `tls.enabled`.
- **Diagnosis.** `saslMechanism` is set and `tls.enabled` is false, so the SASL credentials would be sent unencrypted.
- **Remediation.** Set `tls.enabled` to `true`. Only on a trusted network, set `saslAllowPlaintext: "true"`: the
  connector then starts and logs this code at WARN on every open.

## Warnings

Not refusals: the record is delivered.

### `KAFKA_LEGACY_HEADER_OMITTED`

- **Symptom.** The source logs the WARN once per header key, with `header_key_b64`, `topic`, `partition`, `offset`
  and `invalid` (`key` or `value`); `kafka_source_legacy_header_omitted_total{topic}` counts the entries.
- **Diagnosis.** `emitMirrorMetadata` is on and a Kafka header's key is not valid UTF-8, so its
  `kafka.header.<key>` metadata entry is omitted (a value that is not valid UTF-8 is emitted as base64 and listed
  in `kafka.headers.marker`). The raw bytes stay in `kafka.headers`, which is what the mirror
  destination writes.
- **Remediation.** None needed for mirroring. Fix the producer that writes non-UTF-8 header keys or values if
  other consumers of the metadata need them. To drop such a header from a non-mirror destination, edit
  `kafka.headers`.

## Refused per record

All of these nack the whole batch (nothing before the failing record has been written either: records are prepared
before any is enqueued). The engine recovers and retries; a code that does not heal ends in
`pipeline.record_recovery_exhausted` after K+1 recoveries.

| Code | Cause | Remediation |
| --- | --- | --- |
| `KAFKA_PARTITION_INVALID` | `kafka.partition` missing or not a number | Set `emitMirrorMetadata` on the source |
| `KAFKA_PARTITION_COUNT_MISMATCH` | Destination has fewer partitions than the source | Create or grow the destination topic |
| `KAFKA_PARTITION_OUT_OF_RANGE` | The record's partition does not exist at the destination, or exists but the client did not learn of it within 10s | Grow the topic; retry (the record is not lost) |
| `KAFKA_HEADERS_INVALID`, `KAFKA_HEADERS_MISSING` | `kafka.headers` malformed or absent | Set `emitMirrorMetadata` on the source; do not edit `kafka.headers` in a processor except by rewriting it fully |
| `KAFKA_TIMESTAMP_INVALID` | `kafka.timestamp` missing or unparsable | Set `emitMirrorMetadata` on the source |
| `KAFKA_TIMESTAMP_TYPE_LOG_APPEND` | The destination topic has `message.timestamp.type=LogAppendTime`, so the broker would overwrite the timestamp | Use a `CreateTime` topic, or turn `mirror` off |
| `KAFKA_TIMESTAMP_OUT_OF_RANGE` | The record is outside the topic's `message.timestamp.before.max.ms`, `after.max.ms` or `difference.max.ms` | Widen the bounds, or turn `mirror` off |
| `KAFKA_TIMESTAMP_OLDER_THAN_RETENTION` | `cleanup.policy` contains `delete` and the record is older than `retention.ms`: the broker would acknowledge it and delete it | Raise `retention.ms` on the destination topic (-1 keeps records), or turn `mirror` off |
| `KAFKA_RECORD_TOO_LARGE` | Estimated record size with headers exceeds the lower of the topic's `max.message.bytes` and `batchBytes` | Raise the topic limit; if the data compresses well set `maxMessageBytesOverride` |
| `KAFKA_BATCH_BYTES_EXCEEDS_TOPIC_MAX` | `batchBytes` is above the topic limit | Set `batchBytes` at or below it |
| `KAFKA_MIRROR_PAYLOAD_NOT_RAW` | A processor or the schema middleware made the key or value structured | Do not parse the mirrored payload; set `sdk.schema.extract.*.enabled` to `false` on both ends |
| `KAFKA_MIRROR_VALUE_CONFLICT`, `KAFKA_MIRROR_KEY_CONFLICT`, `KAFKA_MIRROR_VALUE_NULLNESS_UNKNOWN`, `KAFKA_MIRROR_KEY_NULLNESS_UNKNOWN` | The null markers and the bytes disagree, or a marker is absent on an empty value or key | Set `emitMirrorMetadata` on the source; do not rewrite `kafka.value.null` or `kafka.key.null` |
| `KAFKA_PRODUCE_TIMEOUT` | The whole `Write` (prepare, enqueue, confirmation) did not finish within `produceTimeout` | Check the broker; the producer is closed and the batch is retried. Records reported as errors may still land: duplicates, no loss |

## `kafka_destination_post_enqueue_errors_total` increased

- **Symptom.** The counter increased for a topic and partition, and the log has "per-partition order is no longer
  guaranteed for this destination partition; re-seed it".
- **Diagnosis.** The broker or the network reported an error after the records were enqueued (for example
  `MESSAGE_TOO_LARGE`). Later records of the batch may already be in the partition and are redelivered, so the
  partition can hold a later record before an earlier one, and duplicates. Invariant 4 (per-partition order)
  holds only until this happens.
- **Remediation.** Alert on any increase. To restore the order, re-seed the partition: Kafka cannot truncate the
  tail of a partition, so stop the pipeline, delete and re-create the destination topic with the same partition
  count (or point the pipeline at a new topic), reset the source consumer group to the earliest offset the source
  still retains, and restart. If the source has already expired records the destination held, a full re-seed is
  not possible: choose between keeping the out-of-order partition (consumers must tolerate it) and re-seeding what
  is left.

## External-state catalogue

What can happen to the systems behind a mirror while Conduit is not looking, what the connector does, and the test
that pins it. "Runs" lists where the test runs (Apache Kafka and Redpanda in CI, `kfake` in-process, or unit).

| What happens | What the connector does | Test | Runs |
| --- | --- | --- | --- |
| Destination retention shorter than a record's age | Refuses the record (`KAFKA_TIMESTAMP_OLDER_THAN_RETENTION`), writes nothing | `TestMirror_Integration_RetentionShorterThanRecordAgeIsRefused` | Kafka, Redpanda |
| Destination topic is `LogAppendTime` | Refuses the record (`KAFKA_TIMESTAMP_TYPE_LOG_APPEND`) | `TestMirror_Integration_LogAppendTimeTopicIsRefused` | Kafka, Redpanda |
| Destination topic dropped and created again while running | Refused on the first write after the recreate (`KAFKA_DESTINATION_TOPIC_RECREATED`), on every broker, however fast the pipeline refills the new topic. The detector is the confirmed offset: an append-only log never confirms an offset at or below one this pipeline already saw confirmed on the same partition, and a recreated topic restarts at 0. The record that revealed it is durable and acked; every later write fails until the pipeline is restarted. That needs the broker to be able to verify a recreate (a topic ID, see `KAFKA_MIRROR_RECREATION_UNVERIFIABLE`); a broker that reports none refuses at Open unless `allowUnverifiableRecreation` is set. Two slower detectors back it up at each `topicConfigRefreshInterval` (default 5m): the topic ID (Apache Kafka; Redpanda v25.1.5 reports none) and the end offsets (a partition that ends below what was written, which catches a recreated partition this pipeline has not written to since). A restart accepts the new, partial topic as the baseline: re-seed instead if the destination must hold everything | `TestMirror_Integration_RecreatedTopicRefilledByPipelineIsRefused`, `TestMirror_ConfirmedOffsetRegressionIsRefused`, `TestMirror_Integration_RecreatedDestinationTopicIsRefused`, `TestMirror_DestinationTopicRecreatedIsRefused`, `TestMirror_DestinationTopicResetIsRefusedWithoutTopicIDs` | Kafka, Redpanda, unit |
| Broker reports no topic ID for the destination topic (decided on the capability, not the vendor) | Refuses at Open (`KAFKA_MIRROR_RECREATION_UNVERIFIABLE`). With `allowUnverifiableRecreation` it runs, with a WARN, and detects a recreate that only this pipeline refills. **Known limit, an expected failure:** a recreated topic refilled by another producer past what was written is not detected | `TestMirror_NoTopicIDRefusedUnlessAccepted`, `TestMirror_Integration_NoTopicIDsIsRefusedAtOpen`, `TestMirror_Integration_TopicIDsNeedNoOptIn`, `TestMirror_Integration_PrefilledRecreatedTopicIsAKnownLimit` | unit; integration on whichever broker applies (skipped where it does not) |
| Destination topic dropped, not yet created again | A produce error `UNKNOWN_TOPIC_OR_PARTITION` drops the cached partition count and topic config; the next record fails `KAFKA_DESTINATION_TOPIC_MISSING` | `TestMirror_PartitionCountCacheExpires` | kfake |
| Destination topic grown or shrunk | The cached count expires after one interval; a record for a partition that no longer exists is refused (`KAFKA_PARTITION_OUT_OF_RANGE`) | `TestMirror_PartitionCountCacheExpires`, `TestFranzProducer_Mirror_GrownTopic` | kfake |
| `retention.ms`, timestamp type or size limit changed | Seen within one interval, or at once after a broker `INVALID_TIMESTAMP` or `MESSAGE_TOO_LARGE`; an unreadable config refuses | `TestTopicConfig_NoStaleConfigServed`, `TestMirror_MessageTooLargeInvalidatesTheTopicConfig` | unit |
| `DESCRIBE_CONFIGS` denied by an ACL | Refuses (`KAFKA_TOPIC_CONFIG_UNREADABLE`) | `TestMirrorRefusesWhenDescribeConfigsDenied` (constructed errors) | unit. The real-broker test is skipped: the test brokers have no authorizer |
| Destination broker unreachable or paused mid-batch | `KAFKA_PRODUCE_TIMEOUT`, producer closed, unconfirmed records nacked, none acked; reported-error records may still land: duplicates, no loss | `TestFranzProducer_Mirror_EnqueueBoundedByProduceTimeout`, the bounded-wait tests | kfake |
| Destination leader failover mid-batch | Same as an error after enqueue: the batch is nacked and redelivered, per-partition order may be voided (`kafka_destination_post_enqueue_errors_total`). **Not tested against a real multi-broker cluster** | none | gap |
| Source topic dropped and created again under a committed group offset | **Not detected.** The source reads on from the committed offset or, if it is out of range, from the consumer's reset position, so records can be skipped without an error | none | **open gap**, see below |
| Source consumer-group offsets reset by an operator | **Not detected**: records are re-read (duplicates) or skipped, as the operator chose | none | **open gap**, see below |

Open gaps, for a decision. Two source-side cases are not detected and not tested: a source topic recreated under a
committed offset, and a consumer group reset by an operator. The source consumes with a consumer group and, when its
committed offset is missing or out of range, resets to the end of the partition (`readFromBeginning: false`, the
default) or to the start (`true`). With `true` I expect records to be re-read (duplicates, not loss) and with `false`
records produced before the source restarts to be skipped, which is what "start at the end" means, but I did not run
either case against a broker, so both are unverified. Failing closed on an out-of-range committed offset, instead of
resetting, is a change to the source's start and recovery behaviour, so it needs its own design document; it is not in
this change. It is not resolved here and the October rules do not let it be documented away: it is reported on the
PR as open.
