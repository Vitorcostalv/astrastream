# AstraStream Phase 3.1 — Raft hardening

Base: `43629228206c2953f2c142acc9dc546efeb4de17`. Fixed membership, three voters per partition, quorum of two. This phase adds evidence, not features; no binary format, public operation or consensus rule changed.

## Source review

| Files | Invariant and evidence |
| --- | --- |
| `PeerWire.java`, `PeerNetwork.java` | ANNOUNCE permits zero or more entries; APPEND requires entries and HEARTBEAT forbids them. CRC32C and challenge-bound HMAC are checked before dispatch. The peer TCP exchange uses one request/reply per socket with node, group and operation correlation, not a separate sequence number. Frame failures close that connection. |
| `RaftGroup.java` | Election safety: distinct votes, one durable vote per term and higher-term step-down. Candidate freshness compares last log term, then index. Late votes/appends cannot authorize old-term writes. |
| `RaftGroup.java`, `RaftDisk.java` | Leader append-only and log matching: leaders append; only followers reconcile a conflicting uncommitted suffix after checking the advertised prefix. A mismatched prefix does not apply data. Previously matched progress stays monotonic in the presence of late conflict replies; persisted commit never moves backward. |
| `RaftGroup.java`, `RaftDisk.java` | Leader completeness: freshness rule and intersecting majorities on this fixed membership; a leader advances by replica count only for an entry from its current term. Followers force entries before acknowledging them and bound commit by the verified prefix. |
| `Projection.java`, `RaftDisk.java` | State machine safety: apply follows committed Raft index order. Replay checks exact key/payload/timestamp when a projected offset exists. No-ops consume no visible offset. Opening rejects inconsistent or extra projected data rather than exposing it. |
| `RaftDisk.java`, `ClusterNode.java` | Covered complete bad CRC, plausible incomplete uncommitted tail, missing committed entry, vote/term/commit persistence and directory ownership. An I/O failure writing durable vote state halts the group rather than acknowledging and allows a clean reopen once restored. |

This is code review plus executable evidence, not formal verification. No ANNOUNCE bug was reproduced. A negative reply for a mismatched prefix is expected and distinct from a malformed frame. There was no algorithm fix to justify. The only cluster implementation edits are package-private checkpoint callbacks, no-ops for ordinary cluster startup.

## Regressions

| Suite | Evidence |
| --- | --- |
| `PeerWireTest` | Serialized round trips for empty and nonempty ANNOUNCE, empty HEARTBEAT, single and batched APPEND; group, peer identities, reply matching, entry count and coordinates; bad checksum/wrong credentials rejected; decoded ANNOUNCE applies neither a mismatched prefix nor an unmatched suffix, and a valid APPEND can then catch up. |
| `RaftRulesTest`, `ClusterIntegrationTest` | Backtrack after index conflict, no old-term commit solely by replica count, no duplicate vote across restart, stale messages dropped; initial and post-failover announcements accepted over loopback TCP; follower restart and TCP reconnect; seeded RPC loss/delay/duplicate **requests** (not physical packet impairment). Prior tests retained. |
| `ProcessRecoveryTest` | Forced termination of real JVMs, preserved directory, same-node reopen and eventual cluster convergence. Broker client traffic and uninjected peer exchanges use TCP. Separate child-JVM partition test uses a test-only RPC gate: isolate a follower, heal it, isolate leader, confirm on majority, reject minority write, reconcile on heal. |
| `RaftDiskTest` | Preserves prior CRC/truncation, replay and projection checks. Adds fail-closed I/O test for durable vote state and clean directory reopening. |
| `deploy/smoke-compose.sh` | On hosted Linux: unique volume per service, clean startup and quorum, replicated offset 0, forced leader container death, majority writes offset 1, failed node catches up, full stop/start preserves both offsets and next write is offset 2. The local environment has no Docker daemon. |

### Hard-crash matrix

Each row checks persisted commit against expected value before reopening, rebuilt applied index, offsets and values, successor behavior, and rejoining node convergence.

| Kill point | Observable result |
| --- | --- |
| A. Local entry forced, before quorum | No second visible event; new leader can reuse the offset for a different committed event. |
| B. Majority has entry, leader commit not persisted | Old leader replay does not expose it from local commit alone; successor commits it through new-term progress. The client did not receive success. |
| C. Leader commit persisted, before projection | Leader rebuilds the missing projected record; successor retains it. |
| D. Projection forced, before advancing in-memory applied index | Reopen checks and reuses the existing offset; no duplicate. Existing post-apply/pre-reply scenario remains tested separately. |
| E. Client received ACK | Immediately killing the leader still preserves the acknowledged event. |

## Measured load

Reproduce using `mvn -B -ntp clean verify`. The test prints one `load` line in the cluster Surefire report. The first local Linux run using Java 21 and the default 35 ms tick measured:

| Metric | Result |
| --- | ---: |
| Attempts / acknowledged / logically consumed | 10,000 / 10,000 / 10,000 |
| Replica records read at convergence | 30,000 (three replicas) |
| Mean / p95 / p99 successful produce latency | 35.369 / 38.712 / 44.308 ms |
| I/O errors / timeouts | 0 / 0 |
| From forced termination through first successful quorum read | 694.610 ms |
| Total test time including startup and final verification | 54,923.542 ms |

The original Windows push run hit `NOT_LEADER (leader=unknown)` during the first load wave; the original PR run exceeded its 180 s wait for that wave. The test-only load launcher now uses a 1.5–3 s election range, a 1 s peer deadline, and an 8 s client wait on all OSes; other test cases and production defaults are unchanged. The table above remains the original local default-profile run. The hosted job logs record measurements for the wider timing profile. The workload allows up to eight minutes per wave, with unchanged per-request timeouts and no skipped records. No automatic retry hides unacknowledged writes.

Local Linux rerun with the wider election profile: 10,000 ACKs and logical reads, 30,000 replica records checked, zero I/O errors/timeouts, mean 70.537 ms, p95 72.417 ms, p99 75.313 ms, failover-to-quorum-read 2,004.596 ms.

Eight concurrent clients, two partitions, three loopback JVMs. One leader is forcibly killed between the two 5,000-event waves; the replacement serves a quorum read before the second wave, then the former leader rejoins with that backlog. Separate crash tests kill a leader during an in-flight publish. Reads check each expected offset against the exact acknowledged value on every replica. The load numbers are one run, not a WAN benchmark or SLO.

## Open Windows CI finding

The extended workload budget alone did not resolve the Windows failure: the first wave received `NOT_LEADER (leader=unknown)` before the intentional leader kill. This is a liveness/availability observation under load, not evidence that a confirmed event was lost. The test records the first failing wave, last acknowledged offsets, node status by partition and peer transport errors. One instrumented run rejected a publish after 348 acknowledgments, with peer read timeouts observed. Parallel test cleanup interrupted that run’s role/term snapshot, so connection refusals captured during cleanup are inconclusive. The diagnostics now wait for the snapshot before stopping the children. Rejections still fail the test; no automatic retries or production timing changes hide the failure.

## Limits and Phase 4 gate

No real power loss, adversarial member, physical packet-loss emulator, dynamic membership or TLS was tested here. File force and atomic move assumptions are filesystem-dependent; directory metadata durability is not independently proven. Durability means no loss of acknowledged events in the tested failure model, not exactly-once client retries: an unanswered write may have succeeded. Offset ordering applies within each partition.

Do not merge this PR or start Phase 4 until the full Linux and Windows Actions jobs and the Linux Compose step pass for this commit. No deployment or Phase 4 work is part of this branch.
