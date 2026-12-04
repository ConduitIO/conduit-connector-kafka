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

Retention overtaking a **running** consumer (real retention: `retention.ms=1000`,
`segment.ms=1000`, a stalled destination simulated by pausing fetches; 5 records
read, 20 produced over 6 s, the log start moves to 20 or beyond):

| Broker | Result on `main` + the first version of this change |
| --- | --- |
| Apache Kafka 4.0.0 (`log.retention.check.interval.ms=1000`) | offsets 5 to 9 delivered from the buffer, then 20: offsets 10 to 19 skipped, no error |
| Redpanda v25.1.5 (`log_segment_ms_min=1000`) | log start 25: everything after offset 4 lost, nothing delivered, no error |

Group offset moved forward on a partition other than the stored position's
(3 partitions, 5 records each read and acknowledged, then 10 more per partition
and the group of one other partition reset to 15): the first version of this
change accepted the restart on both brokers and delivered 20 of the 30 records.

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
omitted when the broker reports none), `ts` (the record's timestamp in
milliseconds, omitted when unknown), `offs` (section 5) and `anchor`
(`{"o":offset,"t":timestamp}`, the last verified record of the partition). Version 0 positions (no `v`) are read as
before. A position with `v` above 2 is refused with
`KAFKA_SOURCE_POSITION_VERSION_UNSUPPORTED`. An older connector reading a
version 2 position ignores the new keys and resumes as it always did
(`TestPosition_OlderReaderIgnoresNewFields`,
`TestSource_PositionIsReadableByThePreviousRelease`). Upgrade:
`TestSource_Open_UpgradeFromVersion0Position`.

`allowSourceReset` waives exactly the refusals an operator can have caused on
purpose and can name (recreated, missing, trimmed, group deleted or moved,
position that cannot prove its state) and the out-of-range fetch error. It never
waives `KAFKA_SOURCE_STATE_UNVERIFIABLE`, and a waived refusal makes the broker's
current state the baseline (the old position is not carried forward).

### 2. `Preflight` in `Open`: the stored position is authoritative

With a stored position, before the consumer joins the group, for the
position's topic and partition (`source/external_state.go`):

1. The topic must exist (`KAFKA_SOURCE_TOPIC_MISSING`).
2. If the position and the broker both have a topic ID, they must match
   (`KAFKA_SOURCE_TOPIC_RECREATED`). A match proves the topic. Otherwise the
   anchor must be a record still in the log with the timestamp it had, which
   proves it too. Nothing proving it is `KAFKA_SOURCE_TOPIC_IDENTITY_UNPROVEN`,
   returned after the log and group checks below.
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
cancelled), and the batch acker refuses to commit from then on. Commits that
landed before the finding are possible (the interval is longer than
`commitOffsetsDelay`), which is why the restart does not rely on the gate. A check that cannot be answered is logged
and retried, because stopping a pipeline over a network blip is an outage.

### 4. An offset the broker no longer has is an error, not a reset

franz-go's default, when the log start passes the consumer's fetch offset, is
to resume at the log start or end without an error (measured above). The
consumer now runs with `ConsumeResetOffset(NoResetOffset())`, so the fetch
fails, and `fetchErr` turns it into `KAFKA_SOURCE_OFFSET_OUT_OF_RANGE`.
`ConsumeStartOffset` is the beginning of the log for partitions the group has
no committed offset for: `Preflight` pinned every partition that existed, so
those are partitions created later, and none of their records may be skipped
(before this, `readFromBeginning=false` started a newly discovered partition at
its end). Records
franz-go already fetched into memory before the log moved on are not lost and
are still delivered; the error is raised only when the offset the consumer
needs next is gone, so back-pressure cannot cause a false positive. A restart
after the error runs `Preflight`, which refuses with
`KAFKA_SOURCE_POSITION_BELOW_LOG_START`. `allowSourceReset: true` restores the
old behaviour (the only waiver).

### 5. Every partition's last delivered offset travels in the position

`Position.Offsets` (`offs`): per topic, an array indexed by partition of the last
offset delivered from that partition, as of the record the position belongs to.
`-1` means nothing delivered (reading starts at 0), `-2` a partition not tracked
yet. Why it is correct: Conduit stores the position of the last record it
acknowledged (`Source.Ack` stores `p[len(p)-1]`) and acknowledgements arrive in
delivery order, so the stored `offs` is exactly what was delivered and
acknowledged, for all partitions at once, and it is persisted atomically with
the position by Conduit. `Preflight` then applies, to every tracked partition,
the checks it applied to the position's own partition: log start not above
delivered+1; group offset present, not above delivered+1, not below log start.

- **First run**: the tracker starts from the group: committed offset - 1, or the
  configured starting point - 1 (pinned in the group at `Open`).
- **A partition (or topic) added since the position was written**: not in `offs`,
  so no delivered offset to check. It starts from the group's offset or the
  configured start, pinned and tracked from `Open`. Not a gap: it did not exist
  when the position was written, and a record from it is covered from then on.
- **Position size**: one number per partition, about 8 bytes at seven-digit
  offsets. Measured by `TestPosition_SizeWithManyPartitions`: 8,180 bytes at
  1,000 partitions (about 100 bytes at 12). It rides on every record, so the cost
  scales with partition count: `BenchmarkPosition_ToSDKPosition` is in the PR.
- **Upgrade from v0 (and any position without `offs`, `topicId` or `anchor`)**:
  such a position proves neither its topic nor more than one partition, so the
  source refuses once, with `KAFKA_SOURCE_TOPIC_IDENTITY_UNPROVEN` (v0 has no
  proof of the topic) and, for a position that proves its topic but has no
  `offs`, `KAFKA_SOURCE_PARTITION_STATE_UNPROVEN`. `allowSourceReset: true` for
  that one restart adopts the broker's state as the baseline; every position
  written afterwards carries the proof, and the next restart needs no waiver.
  This is a one-time manual step on **every** pipeline upgrading from a
  release before this change, single-partition ones included. It is the price
  of not guessing: before the upgrade a recreation cannot be ruled out, and
  with an unproven position it never could be. There is no
  version 1: version 2 positions written by an earlier head of this pull request
  (never released) are read the same way.
- **Downgrade**: an older connector ignores `offs` (and the other new keys).

## Alternatives

- **Rewrite the group's offsets from the position (heal silently).** Position
  is authoritative, so this never skips. Rejected: it changes external state the
  operator may have changed on purpose, and it hides a group reset instead of
  surfacing it. The refusal tells the operator the exact
  `kafka-consumer-groups --reset-offsets` command that does the same thing, by
  choice.
- **Commit metadata as a marker (the group's commits carry a token Conduit
  wrote; any commit without it was made by someone else).** No size cost, and
  it detects any partition. Rejected: franz-go writes the member ID into every
  commit's metadata (`consumer_group.go`), so the marker would need raw
  `OffsetCommit` requests with the member's generation, replacing
  `CommitRecords` on the data path; and it proves only that a commit is
  ours, not that its value is not ahead of what was acknowledged.
- **A digest of the committed vector in the position.** Constant size. Rejected:
  committed legitimately lags delivered after a crash, so a digest cannot be
  compared, only an inequality can.
- **Full map in the position (chosen, section 5).** Costs bytes per record
  proportional to partition count, and nothing else.
- **Snapshot once per batch instead of per record.** Rejected: the stored
  position is the last acknowledged record, which can fall inside a batch, and
  a coarser snapshot would weaken "ahead of delivered" to "ahead of the batch".
- **Compare the group offset with the position for any difference (strict
  equality).** Rejected: after a crash the group lags by design; strict
  equality would refuse every kill -9 recovery.
- **Commit offsets with metadata the source wrote, and verify it on restart.**
  Detects any partition reset by an operator. Rejected: franz-go's group
  commit has no metadata field for a member's commit; it would need raw
  `OffsetCommit` requests with the member's generation.
- **Detect retention by comparing the log start with the last delivered offset
  in the monitor.** Rejected: records prefetched by franz-go sit past the
  delivered offset and are not lost when the log start moves past it, so it
  would false-positive under back-pressure. The fetch error of section 4 is
  raised only when the needed offset is gone.

## Failure modes

| What | Result |
| --- | --- |
| Crash between a commit and the persisted position | Cannot occur: position is persisted first. The group is at or behind. |
| Crash before the first commit of a new pipeline | The start was pinned at `Open`, so the group has an offset: restart resumes, duplicates at most. |
| Group behind the position (normal crash) | Accepted, re-delivers. |
| Group moved backwards by an operator | Accepted, re-delivers (a replay). |
| Two sources on one group ID | Out of scope. |
| `Preflight` itself fails or the broker is down | `Open` fails with `KAFKA_SOURCE_STATE_UNVERIFIABLE`; nothing is read. |
| Monitor sees a recreation 0 to 10 s after it happens | Records the new topic served meanwhile are delivered, and acknowledged downstream, before the source stops. They are real records of the new topic. The stored position is then made of them; the restart refuses anyway, from the anchor (`TestPreflight_AnchorOfRecreatedTopic`, `TestSource_Integration_ExternalState_Anchor`). What the new topic held before the source reached it is not recoverable by the source. |
| `allowSourceReset` set while the broker cannot answer | Not waived: `KAFKA_SOURCE_STATE_UNVERIFIABLE` is never overridden (`TestPreflight_Unverifiable`). |
| A refusal waived by `allowSourceReset` | The old position is not the running source's first claim (`TestPreflight_WaivedRefusalDoesNotResume`); the option warns on every start while it is set. |
| Starting offsets cannot be pinned | `Open` fails (`KAFKA_SOURCE_STATE_UNVERIFIABLE`), Conduit retries (`TestPreflight_PinFailureStopsOpen`). |
| A partition created while the source runs or stopped | Starts at its beginning, whatever `readFromBeginning` says (`TestFranzConsumer_PartitionWithoutCommittedOffsetStartsAtBeginning`, `TestPreflight_NewPartitionStartsAtBeginningOnResume`). |
| Topic recreated twice between two checks with the same shape | The ID check (Kafka) is exact. Without IDs, a recreated topic whose record at the claim offset has the same timestamp is not caught (a deterministic replay into a new topic). |
| Position version above 2 | Refused (`KAFKA_SOURCE_POSITION_VERSION_UNSUPPORTED`). |
| Retention overtakes a running consumer | The fetch fails with `KAFKA_SOURCE_OFFSET_OUT_OF_RANGE`; records already fetched are delivered first. |
| Group reset (forward, deleted) on a partition the last record is not from | Refused at `Open` (`KAFKA_SOURCE_GROUP_OFFSET_AHEAD`, `_GROUP_OFFSETS_MISSING`) with the partition named. |
| Upgrading a multi-partition pipeline | Refused once (`KAFKA_SOURCE_PARTITION_STATE_UNPROVEN`), waived once. |
| Pinning a new partition fails (a crashed member still holds the group) | The partition stays untracked and is pinned at the next `Open`; reading it still starts from the configured start. |
| Position larger than expected | Bounded by partition count; see section 5. |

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
| Retention overtakes a running consumer | fetch error `KAFKA_SOURCE_OFFSET_OUT_OF_RANGE`; `Open` then refuses | `TestFranzConsumer_RetentionOvertakingIsAnError`, `TestFranzConsumer_Integration_RetentionOvertaking` (real retention was run by hand on both brokers, see the pull request) |
| Group offset reset forward on another partition | `KAFKA_SOURCE_GROUP_OFFSET_AHEAD` naming the partition | `TestPreflight_OtherPartitionGroupResetForward`, `TestSource_Open_OtherPartitionGroupResetIsRefused`, `TestSource_Integration_ExternalState_Partitions/group_reset_forward_other_partition` |
| Group offset deleted on another partition | `KAFKA_SOURCE_GROUP_OFFSETS_MISSING` | `TestPreflight_OtherPartitionGroupOffsetDeleted`, `.../other_partition_group_offset_deleted` |
| Retention past another partition's position | `KAFKA_SOURCE_POSITION_BELOW_LOG_START` | `TestPreflight_OtherPartitionRetention` |
| Partition added since the position | adopted from the group, pinned | `TestPreflight_NewPartitionIsAdopted` |
| v0 position, several partitions | `KAFKA_SOURCE_PARTITION_STATE_UNPROVEN` once, waiver, then complete | `TestPreflight_V0PositionMultiPartitionIsUnproven`, `TestSource_Open_UpgradeFromV0MultiPartition`, `.../upgrade_from_v0_multi_partition` |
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

1. **Detection delay of the monitor** (up to 10 s plus one check per partition
   in rotation). Records the new topic served in that window are real records of
   the new topic and are delivered; the restart refuses (anchor).
2. **A recreation that replays identical timestamps at identical offsets** (a
   mirror re-seeded from the same data) is indistinguishable from the original
   by a timestamp comparison. The records are the same records.
3. **Anchor trimmed by retention**: if the anchor's offset is below the log
   start when the source restarts and the position's own record is also past
   what can be compared, the position is unproven and `Open` refuses
   (waivable); this only happens at the retention edge.
4. **Position size at very high partition counts**: 8 KB per record at 1,000
   partitions.
5. **Rollback to a release before this change** reads the new positions and
   resumes without any of these checks (verified against v0.18.1 by the
   reviewer). It is `main`'s behaviour again.
