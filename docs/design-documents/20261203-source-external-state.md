# Source external state: topic recreation, group resets, retention

## Summary

Before this change the Kafka source did not use the position Conduit stores to
decide where to resume. It used the consumer group's committed offset, and when
there was none (or it was out of range) the consumer's reset policy: the end of
the topic by default. Anything that happened to the topic or the group while
Conduit was not looking therefore changed what the pipeline read, and nothing
was reported. This document records what was measured, what the source now
does about it, and which test covers each case.

Risk tier: Tier 1 (data path: resume position, offsets, position format).

## Context

### What the code did (main at `efe6ac9`)

`Source.Open` read the stored position only to take its group ID. The consumer
joined the group and started wherever the group said. The position's topic,
partition and offset were never compared with anything. Offsets were committed
by the batch acker from `CommitRecords` on the records it was handed, with no
check that the topic was still the one they came from.

### What happens on a real broker

Measured with a throwaway harness that drives the real `Source` (`Open`,
`ReadN`, `Ack`, `Teardown`): read and ack five records (offsets 0 to 4), stop,
change the broker, restart with the stored position. Brokers: `apache/kafka-native:4.0.0`
(`test/compose-kafka.yaml`) and Redpanda v25.1.5 (`test/compose-redpanda.yaml`),
both from compose projects of their own on free ports. Both brokers behaved
identically.

| Change while stopped | `readFromBeginning=false` (default) | `readFromBeginning=true` |
| --- | --- | --- |
| topic recreated, 2 new records | 0 of 2 delivered | 2 of 2 delivered, from offset 0 |
| topic recreated, 10 new records | 0 of 10 delivered | 10 of 10 delivered, from offset 0 |
| group offset reset to latest (15) with 10 records produced meanwhile | 0 of 10 delivered | 0 of 10 delivered |
| group deleted, 3 records produced meanwhile | 0 of 3 delivered | 8 delivered: 0 to 4 again, then 5 to 7 |

Both brokers delete a group's committed offsets for a topic when the topic is
deleted, so the case in the task description where a stale committed offset
resumes mid-stream does not occur offline. It occurs while the pipeline runs
(next table).

Topic recreated and refilled **while the source runs** (5 records read, topic
dropped and created again, 2 or 10 new records):

| Broker | 2 new records | 10 new records |
| --- | --- | --- |
| Apache Kafka 4.0.0 | `UNKNOWN_TOPIC_ID` error from the read | same |
| Redpanda v25.1.5 | `partition 0 lost records` error from the read | `readFromBeginning=true`: records 105 to 109 delivered, 100 to 104 skipped, no error. `false`: nothing delivered, all 10 skipped, no error |

The Redpanda 10-record row is the worst case: the consumer's in-memory offset
is valid on the new topic, so franz-go carries on in the middle of it.

### What Conduit guarantees about the position

`pkg/connector/source.go` (`Source.Ack`, conduit main) persists the position
before it releases the plugin ack. This source commits to the group only from
the plugin ack. So after any crash the group's committed offset is at or
behind the stored position (+1), never ahead. A group that is ahead was moved
by something other than this source. That is what makes "committed offset
greater than position + 1" a refusal rather than a judgement call.

## Constraints

- Invariants 1 to 3 and 5 to 7 of the project: nothing the source does may
  acknowledge, skip or drop a record it cannot account for.
- "Documented limitation" is not a resolution. Each gap is fixed or fails
  closed with a coded error and a loudly named opt-in.
- The stored position is the only state Conduit keeps for a source. It names
  the last record only (one topic, one partition).
- Redpanda reports no topic IDs.
- Positions must stay readable by N-1 (downgrade) and N+1 (upgrade).

## Decision

### 1. Position format version 2

`{"GroupID","Topic","Partition","Offset"}` gains `v` (2), `topicId` (base64,
omitted when the broker reports none) and `ts` (the record's timestamp in
milliseconds, omitted when unknown). Version 0 positions (no `v`) are read as
before. A position with `v` above 2 is refused with
`KAFKA_SOURCE_POSITION_VERSION_UNSUPPORTED`. An older connector reading a
version 2 position ignores the new keys and resumes as it always did
(`TestPosition_OlderReaderIgnoresNewFields`,
`TestSource_PositionIsReadableByThePreviousRelease`). Upgrade:
`TestSource_Open_UpgradeFromVersion0Position`.

### 2. `Preflight` in `Open`: the stored position is authoritative

With a stored position, before the consumer joins the group, for the
position's topic and partition (`source/external_state.go`):

1. The topic must exist (`KAFKA_SOURCE_TOPIC_MISSING`).
2. If the position and the broker both have a topic ID, they must match
   (`KAFKA_SOURCE_TOPIC_RECREATED`).
3. The partition's end offset must not be below position + 1: offsets
   restarted (`KAFKA_SOURCE_TOPIC_RECREATED`). This is the heuristic the mirror
   destination uses in PR #363, for brokers without IDs.
4. With no ID to compare, the record at the position's offset must have the
   timestamp the position recorded: a topic recreated and refilled past the
   position holds a different record there. A record that answers at another
   offset (compaction) is not compared. This closes the case end offsets alone
   cannot, on Redpanda.
5. The partition's first offset must not be above position + 1: the records in
   between were deleted before they were read
   (`KAFKA_SOURCE_POSITION_BELOW_LOG_START`).
6. The group's committed offset for the partition must exist
   (`KAFKA_SOURCE_GROUP_OFFSETS_MISSING`), must not be above position + 1
   (`KAFKA_SOURCE_GROUP_OFFSET_AHEAD`), and must not be below the log start
   (`KAFKA_SOURCE_POSITION_BELOW_LOG_START`, the consumer would reset it).
   Below position + 1 and above the log start is the normal crash case and is
   accepted: it can only re-deliver.

Any question the broker cannot answer (ACL, no leader, unreachable) fails with
`KAFKA_SOURCE_STATE_UNVERIFIABLE`. Conduit retries `Open`.

`allowSourceReset: true` is the opt-in. It is named for what it does and its
description says UNSAFE. Each refusal it overrides is logged at warn level
with the code, and the new topic IDs become the baseline. Use once, then
remove.

With no stored position (first run) the source commits the starting offsets
(log start for `readFromBeginning=true`, end otherwise) for every partition
that has no committed offset, so "no committed offset" on a later restart can
only mean that someone removed it. This also moves the "end" of a
`readFromBeginning=false` source from when the consumer finishes joining to
`Open`. It is not itself a guard: if the commit fails the next restart refuses
(safe side).

### 3. A monitor for the running source

`Preflight` cannot see a topic recreated while the pipeline runs. On Kafka the
fetch fails with `UNKNOWN_TOPIC_ID` and Conduit restarts the source, which runs
`Preflight`. On Redpanda nothing fails (table above). `stateMonitor`
(`source/monitor.go`) checks one partition every 10 seconds with the same rules
(`verifier.identity`), against a record that passed the previous check (not the
newest fetched, which after a recreation belongs to the new topic and matches
it). A definitive finding is sticky: `Consume` returns it (the blocked poll is
cancelled), and the batch acker refuses to commit, so offsets of a different
log are never written to the group. A check that cannot be answered is logged
and retried, because stopping a pipeline over a network blip is an outage.

## Alternatives

- **Rewrite the group's offsets from the position (heal silently).** Position
  is authoritative, so this never skips. Rejected: it changes external state the
  operator may have changed on purpose, and it hides a group reset instead of
  surfacing it. The refusal tells the operator the exact
  `kafka-consumer-groups --reset-offsets` command that does the same thing, by
  choice.
- **Per-partition positions (a map of acked offsets in every record's
  position).** The only way to verify every partition of a topic. Rejected for
  now: it adds bytes proportional to partition count to every record. See
  Residual risk.
- **Compare the group offset with the position for any difference (strict
  equality).** Rejected: after a crash the group lags by design; strict
  equality would refuse every kill -9 recovery.
- **Commit offsets with metadata the source wrote, and verify it on restart.**
  Detects any partition reset by an operator. Rejected: franz-go's group
  commit has no metadata field for a member's commit; it would need raw
  `OffsetCommit` requests with the member's generation.
- **Check the retention overrun of a running consumer.** No correct signal:
  records prefetched by franz-go sit past the delivered offset and are not
  lost when the log start moves past it. See Residual risk.

## Failure modes

| What | Result |
| --- | --- |
| Crash between a commit and the persisted position | Cannot occur: position is persisted first. The group is at or behind. |
| Crash before the first commit of a new pipeline | The start was pinned at `Open`, so the group has an offset: restart resumes, duplicates at most. |
| Group behind the position (normal crash) | Accepted, re-delivers. |
| Group moved backwards by an operator | Accepted, re-delivers (a replay). |
| Two sources on one group ID | Out of scope. |
| `Preflight` itself fails or the broker is down | `Open` fails with `KAFKA_SOURCE_STATE_UNVERIFIABLE`; nothing is read. |
| Monitor sees a recreation 0 to 10 s after it happens | Records the new topic served meanwhile are delivered, and acknowledged downstream, before the source stops. They are real records of the new topic. What was skipped on the new topic is not recoverable by the source: the refusal on restart says so. |
| Topic recreated twice between two checks with the same shape | The ID check (Kafka) is exact. Without IDs, a recreated topic whose record at the claim offset has the same timestamp is not caught (a deterministic replay into a new topic). |
| Position version above 2 | Refused (`KAFKA_SOURCE_POSITION_VERSION_UNSUPPORTED`). |

## Upgrade and rollback

Upgrade: version 0 positions resume. They have no ID or timestamp, so the topic
checks that need them (ID, record timestamp) do not apply to that first
restart; the end-offset, log-start and group checks do. The first record after
the restart is a version 2 position. Rollback: the previous release reads
version 2 positions and ignores the new keys; it loses the checks, not the
position. The first-run pin commits offsets the previous release would also
have committed on its first ack.

## Observability

Every refusal is a coded error (`KAFKA_SOURCE_*`) with the config key and a
fix. The monitor logs at error level when it stops the source, at warn level
when it cannot answer. `allowSourceReset` logs at warn level for each refusal
it overrides.

## External-state catalogue for the source

| What can happen behind the source | Detected by | Test |
| --- | --- | --- |
| Topic dropped while stopped | `KAFKA_SOURCE_TOPIC_MISSING` | `TestPreflight_TopicDropped`, `TestSource_Integration_ExternalState/topic_dropped` |
| Topic recreated, fewer records than the position | ID; end offset without IDs: `KAFKA_SOURCE_TOPIC_RECREATED` | `TestPreflight_TopicRecreated`, `TestPreflight_TopicRecreatedBelowPosition`, `.../topic_recreated` |
| Topic recreated, refilled past the position | ID; record timestamp without IDs | `TestPreflight_TopicRecreated`, `TestPreflight_TopicRecreatedRefilledNoTopicID`, `.../topic_recreated_refilled` |
| Topic recreated while the pipeline runs | broker error on Kafka then `Preflight`; `stateMonitor` on Redpanda | `TestStateMonitor_RecreatedTopicStopsConsumer`, `TestStateMonitor_ClaimIsNotReplacedByRecordsOfARecreatedTopic`, `TestFranzConsumer_RecreatedTopicIsNotCommitted`, `.../topic_recreated_while_running` |
| Retention or `DeleteRecords` past the position while stopped | `KAFKA_SOURCE_POSITION_BELOW_LOG_START` | `TestPreflight_PositionBelowLogStart`, `TestPreflight_GroupOffsetBelowLogStart`, `.../retention_past_position` |
| Group offsets reset forward | `KAFKA_SOURCE_GROUP_OFFSET_AHEAD` | `TestPreflight_GroupResetForward`, `TestSource_Open_RefusesChangedState/group_reset_forward`, `.../group_reset_forward` |
| Group deleted or offsets expired | `KAFKA_SOURCE_GROUP_OFFSETS_MISSING` | `TestPreflight_GroupDeleted`, `TestSource_Open_RefusesChangedState/group_deleted`, `.../group_deleted` |
| Group offsets reset backward | accepted, re-delivers | `TestPreflight_GroupResetBackwardIsDuplicatesOnly` |
| ACL revoked (group, topic) | `KAFKA_SOURCE_STATE_UNVERIFIABLE` | `TestPreflight_Unverifiable/group_ACL_revoked`, `.../topic_ACL_revoked` (in-process broker, error responses injected; the compose brokers have no authorizer) |
| Broker failover, no leader | `KAFKA_SOURCE_STATE_UNVERIFIABLE`, monitor retries | `TestPreflight_Unverifiable/no_leader_for_the_partition`, `TestPreflight_Unverifiable/brokers_down`, `TestStateMonitor_UnansweredCheckIsNotAFinding` (injected error responses and a closed broker; no real multi-broker failover was run) |
| Position written by a newer connector | `KAFKA_SOURCE_POSITION_VERSION_UNSUPPORTED` | `TestPosition_RejectsNewerVersion` |
| Position written by an older connector | resumes, checks that do not need the new fields | `TestSource_Open_UpgradeFromVersion0Position`, `TestPreflight_Version0Position` |

`TestSource_Integration_*` run against whichever broker `KAFKA_TEST_SERVERS`
names: Apache Kafka and Redpanda in CI (`make test-kafka`, `make test-redpanda`).

## Residual risk

These are open. Under the project's rules they are not accepted by this
document; they need DeVaris's decision.

1. **A group offset reset on a partition other than the stored position's.**
   The position names one partition. A multi-partition topic whose group was
   reset forward on another partition is not detected; only the topic-level
   checks cover it. Closing it needs per-partition state: a per-partition map
   in the position (cost on every record) or offset-commit metadata (raw
   `OffsetCommit`). A fail-closed interim would refuse every restart of every
   multi-partition pipeline, so none is offered here.
2. **Retention that overtakes a running consumer.** franz-go resets the
   consumer to its policy position with no error when the log start passes its
   offset. The monitor does not check for it, because records prefetched past
   the delivered offset make "log start above the last delivered offset" a false
   positive under back-pressure. Detection on the next `Open` is lost once the
   consumer has moved on and the new position has been stored.
3. **Detection delay of the monitor** (up to 10 s, plus one check per partition
   in rotation), described under Failure modes.
