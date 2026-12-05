# Research Protocol

**Status:** draft for review. Frozen with the tag `protocol-v1` before any data is
collected. After that, changes are made only in the Amendments section, with the date
and the reason.

## 1. Purpose

This protocol fixes, before any data exists, how we test the research questions in
`docs/PLAN.md` §2: the systems, hypotheses, metrics, experimental procedures, sample sizes,
and analysis. Where this document is more specific than the plan, this document governs.

## 2. Systems Under Test

| System | Specification |
|---|---|
| Raft | Figure 2 of the Raft paper [1], plus §8: a no-op entry on election and leader-confirmed reads |
| Multi-Paxos | `docs/PAXOS_SPEC.md` |
| Reference | Each algorithm running on a single server |

Both algorithms implement `consensus::Consensus` and run under the same driver code, with
the same storage, transport, state machine, and workload.

## 3. Fixed Settings

These apply to every experiment unless the experiment varies them.

| Setting | Value |
|---|---|
| Election timeout | 150–300 ms, drawn uniformly per timeout |
| Heartbeat interval | Half the minimum election timeout (75 ms by default), as in the paper's Figure 16 setup |
| Entries per message | At most 64 |
| Unacknowledged entries per follower | At most 1024 |
| Persistence | The driver calls `Storage::sync` after every input, before any output |
| Client command size | 128 bytes |
| Leadership confirmation | The leader sends heartbeats immediately and confirms after a majority replies |
| Disabled optimizations | PreVote, CheckQuorum, read leases, flexible quorums, Raft's faster log backtracking (§5.3) |
| Message encoding | One serde binary format, shared by both algorithms |

**Network model.** One-way message delay is uniform in `[0.5d, 1.5d]`. Messages are not
lost unless an experiment injects faults.

| Environment | `d` | Mean round trip | Purpose |
|---|---|---|---|
| Paper-like | 7.5 ms | 15 ms | Matches the broadcast time of about 15 ms in the paper's Figure 16 |
| LAN-like | 0.5 ms | 1 ms | A fast local network |

**Environments.**

- **Simulator:** deterministic, with the delay model above. Storage writes take no
  simulated time.
- **Real cluster:**
  - Localhost on one machine, one process per server.
  - The same delay distribution is injected in the transport, and storage uses real fsync.
  - Same release build for every run, with the machine prevented from sleeping.
  - Raft and Multi-Paxos trials are interleaved in random order.

## 4. Hypotheses

| ID | Research question | Hypothesis | Decision rule |
|---|---|---|---|
| H1 | RQ1 | With a stable leader, Multi-Paxos's median commit latency and throughput are within ±5% of Raft's | Equivalence (§8) in every E1 configuration with 3 or 5 servers |
| H2a | RQ2 | Multi-Paxos election traffic grows with the number of uncommitted entries; Raft's does not | Multi-Paxos: M4 bytes at k = 1000 exceed k = 0 (one-sided test). Raft: M4 bytes at k = 1000 equivalent to k = 0 |
| H2b | RQ2 | Time without a leader and unavailability differ between the algorithms (no direction predicted) | Two-sided tests on M1 and M2 in E3 |
| H3 | RQ3 | After a leader change, Raft re-sends fewer entries than Multi-Paxos | One-sided test on M10 in E4 |
| H4 | RQ4 | Raft reaches fewer states under the same model-checking bounds. Raft logs never have gaps and never send entries toward a leader; Multi-Paxos logs do both | M14 compared directly. M15 and M16 are zero for Raft and above zero for Multi-Paxos. M17 tested two-sided |
| H5 | RQ5 | Raft has fewer message types and lower code complexity | Descriptive (E7) |
| H6 | RQ6 | Shard recovery time is equivalent between the algorithms when only a data node fails, and differs when the control-plane leader fails at the same time | Equivalence for scenario S1, two-sided test for S2 (E8) |

**Validation.** Experiment E2 must reproduce the shape of the paper's Figure 16 before the
comparison experiments are run (§9).

## 5. Metrics

Each metric is measured in shared code (driver, transport, storage wrapper, or client)
unless noted. "Crash" means the instant the simulator or runner stops the process.

| ID | Metric | Definition | Unit |
|---|---|---|---|
| M1 | Time without a leader | From the crash until a server becomes leader in a term higher than the crashed leader's | ms |
| M2 | Unavailability | From the crash or fault until a client receives the commit reply for a command proposed after it | ms |
| M3 | Election rounds | Number of distinct terms in which a server became candidate, from the crash until the new leader is elected | count |
| M4 | Election traffic | Messages and bytes sent by all servers from the crash until the new leader is elected | count, bytes |
| M5 | Stale-log rejections | Votes refused because the candidate's log is behind. Raft only; counted by Raft-specific checker code | count |
| M6 | Unnecessary leader changes | Leader changes while the leader was running and connected to a majority | count |
| M7 | Commit latency | From a client sending a command until it receives the commit reply. Per trial: median and p99 | ms |
| M8 | Throughput | Commit replies per second during a trial's measurement window | commits/s |
| M9 | Cost per commit | Messages and bytes sent by all servers during the measurement window, divided by commits | count, bytes |
| M10 | Re-sent entries | Log entries carried (`Consensus::entry_count`) in messages from a new leader, from its election until its no-op is committed | entries |
| M11 | Catch-up time | From a follower's restart or reconnection until its commit index reaches the leader's commit index at that instant | ms |
| M12 | Safety violations | Violations found by the checkers (§9). Must be zero | count |
| M13 | Evidence | Seeds and simulated hours checked | count, hours |
| M14 | Reachable states | Unique states found by Stateright under the bounds in E6 | count |
| M15 | Log gaps | Indexes below a server's last index that hold no entry, checked after every input. Per trial: maximum | count |
| M16 | Entries sent toward a leader | Entries carried in messages delivered to a server whose role is candidate or leader | entries |
| M17 | Discarded entries | Entries a server overwrites with a different payload or truncates | entries |
| M18 | Protocol size | Message types (`Consensus::message_kind`) and persistent state fields | count |
| M19 | Code size and complexity | SLOC, LLOC, cyclomatic and cognitive complexity per module, from `rust-code-analysis-cli` | count |
| M20 | Bugs | Entries in `docs/BUGLOG.md`, by algorithm and subproblem | count |
| M21 | Shard recovery time | From killing a shard's primary until a client receives the first acknowledged write to that shard | ms |

**Module layout for M19.** Both `crates/raft` and `crates/paxos` are organized into the same
modules, so complexity can be compared per subproblem:

- `election.rs`
- `replication.rs`
- `commit.rs`
- `lib.rs`, which holds the shared state and the trait implementation

## 6. Experiments

Seeds `1..=1000` are used in the simulator for every configuration. Both algorithms run the
same seeds, so trials are paired. The real cluster uses seeds `1..=100`.

### E1: Steady state (H1)

- **Configurations:** algorithm × servers {1, 3, 5} × environment {LAN-like, paper-like}
  × clients {1, 4, 16, 64}. That is 48 configurations.
- **Procedure:**
  1. Start the cluster and wait until a leader's no-op is committed.
  2. Run 2 s of warm-up, which is discarded.
  3. Measure for 10 s.
  4. Each client is closed-loop: it sends one command, waits for the commit reply, then
     sends the next.
- **Trials:**
  - Simulator: 1000 per configuration.
  - Real cluster: 100 per configuration, for servers {3, 5} × both environments × clients
    {1, 16}.
- **Metrics:** M7, M8, M9.

### E2: Figure 16 reproduction (validation, Raft only)

- **Configurations:** 5 servers, paper-like environment, heartbeat at half the minimum
  timeout. Election timeout ranges (ms):
  - 150–150, 150–151, 150–155, 150–175, 150–200, 150–300
  - 12–24, 25–50, 50–100, 100–200
- **Procedure** (paper §9.3):
  1. With a stable leader, the leader appends one command and delivers it to a random
     subset of followers, so that log lengths differ.
  2. At a uniformly random time within one heartbeat interval, the leader sends heartbeats
     to all followers and crashes immediately afterward.
  3. Each trial is capped at 60 s of simulated time. Capped trials are reported as
     censored.
- **Trials:**
  - Simulator: 1000 per range.
  - Real cluster: 100 for 150–300 ms.
- **Metric:** M1.
- **Pass criteria:**
  - **R1:** the median for 150–150 ms is at least 10 times the median for 150–155 ms.
  - **R2:** for 12–24, 25–50, 50–100, 100–200, and 150–300 ms, the median increases with
    the minimum timeout.
- **Reported against the paper's values:**
  - 150–155 ms: median 287 ms
  - 150–200 ms: maximum 513 ms
  - 12–24 ms: mean 35 ms, maximum 152 ms

### E3: Failover (H2a, H2b; also M10 for H3)

- **Configurations:** algorithm × servers {3, 5} × uncommitted entries
  `k ∈ {0, 10, 100, 1000}`. Paper-like environment, 150–300 ms timeouts. That is 16
  configurations.
- **Procedure:**
  1. Run 4 clients in steady state.
  2. At a uniformly random time, a separate client proposes `k` commands.
  3. The leader's messages carrying them reach a random subset of followers, whose size is
     uniform in `0..=N−1`.
  4. The leader crashes before sending anything further, so no follower learns that the
     entries were committed.

  The same seed produces the same choices for both algorithms.
- **Trials:**
  - Simulator: 1000 per configuration.
  - Real cluster: 100 per configuration, for `k ∈ {0, 100}`.
- **Metrics:** M1–M5, M10, M15–M17.

### E4: Log recovery and catch-up (H3)

- **E4a, consecutive crashes:**
  1. Run E3's procedure with `k ∈ {10, 100}`.
  2. After the new leader is elected, it receives `k` more commands, delivered to a
     minority, and crashes the same way.
  3. M10 is measured for the third leader, which must handle entries from two earlier
     terms.
- **E4b, catch-up after a restart:** one follower is stopped, the leader commits
  `n ∈ {100, 1000}` commands, and the follower restarts.
- **E4c, catch-up after a partition:** as E4b, but the follower is partitioned instead of
  stopped, so it keeps its log.
- **Configurations:** servers {3, 5}, paper-like environment.
- **Trials:** 1000 per configuration in the simulator.
- **Metrics:** M10 (E4a), M11 (E4b and E4c).

### E5: Partitions (H2b)

Each scenario runs with 4 clients, 150–300 ms timeouts, and the paper-like environment.
Partitions last 2 s and then heal.

| Scenario | Fault | Servers |
|---|---|---|
| P1 | Leader isolated alone | 3, 5 |
| P2 | Leader isolated with one follower (a minority) | 5 |
| P3 | One follower isolated; the leader keeps its majority | 3, 5 |
| P4 | Messages from the leader to every follower dropped; messages to the leader delivered | 3, 5 |
| P5 | The link between the leader and one follower alternates down and up, each phase uniform in 100–500 ms, for 10 s | 3, 5 |

- **Trials:**
  - Simulator: 1000 per scenario and size.
  - Real cluster: 100 each for P1 and P3 with 5 servers.
- **Metrics:**
  - M2 for every scenario.
  - M6 for P3 and P5, where the leader keeps a majority, so every leader change is
    unnecessary.
  - M15–M17.

### E6: Coherency (H4)

- **Model checking:** Stateright breadth-first search over every reachable state.
  - **Bounds:**
    - 3 servers
    - at most 2 client commands
    - each server starts at most 2 elections
    - Stateright's unordered, non-duplicating network
    - timers fire in any order
    - no crashes
  - **State compared:** for each server, its role, term, vote (Raft), log entries, and
    commit index, plus the messages in flight.
  - **Excluded from the state:** random-number-generator state, timer durations, and
    measurement counters. Both adapters use the same state definition.
  - **Sensitivity check:** if each run finishes within 24 hours, repeat with at most 3
    elections per server.
- **Simulator counters:** M15–M17 from every E3–E5 trial.
- **Metrics:** M14–M17.

### E7: Implementation (H5)

- **Tool:** `rust-code-analysis-cli` runs on `crates/raft/src` and `crates/paxos/src` at
  the commit tagged for data collection. Metrics are reported per module (§5).
- **M18:** message types are counted from each algorithm's message type, and persistent
  fields from its use of `Storage`.
- **M20:** taken from `docs/BUGLOG.md`.

### E8: Vector store recovery (H6, real cluster only)

- **Setup:**
  - 3 or 5 control-plane servers, for each algorithm.
  - 4 data nodes.
  - One collection with 4 shards and 3 replicas each, loaded with 100,000 GloVe-25
    vectors.
  - 4 clients continuously upserting vectors.
- **Scenarios:**
  - **S1:** kill the primary of shard 0.
  - **S2:** kill the primary of shard 0 and the control-plane leader at the same instant.
- **Trials:** 100 per configuration and scenario.
- **Metric:** M21.

  `docs/DESIGN.md` §7 predicts M21 of at least `L + δ − h`, about 2.5 s.

## 7. Sample Sizes and Stopping

Sample sizes are fixed above:

- 1000 paired trials per configuration in the simulator
- 100 trials per configuration on the real cluster

Data collection never stops early, and trials are never added after looking at results.

## 8. Analysis

- **Unit of analysis:** one trial. For E1, a trial contributes its median and p99
  latency, its throughput, and its cost per commit.
- **Paired comparisons** (simulator; same seed for both algorithms): Wilcoxon signed-rank
  test.
- **Unpaired comparisons** (real cluster): Mann–Whitney U test.
- **Tests are two-sided** unless the hypothesis states a direction.
- **Equivalence (H1, H2a for Raft, H6 for S1):**
  - Compute the ratio of medians, Multi-Paxos over Raft (or k = 1000 over k = 0 for
    H2a).
  - Compute its 90% bootstrap percentile interval with 10,000 resamples. Paired designs
    resample seeds as pairs.
  - The two are equivalent if the interval lies within `[0.95, 1.05]`. This is the two
    one-sided tests procedure at α = 0.05.
- **Significance:** α = 0.05, with Holm–Bonferroni correction across the configurations of
  each experiment.
- **Effect sizes:**
  - Paired: the median of paired differences.
  - Unpaired: the difference of medians.

  Each with a 95% bootstrap interval.
- **Figures:** distribution plots for every failover metric, in the style of the paper's
  Figure 16.
- **Censored trials (E2):** counted at the cap value. A sensitivity analysis excludes them.
- **Software:** Python 3.13 with NumPy, SciPy, pandas, and matplotlib, pinned in
  `analysis/uv.lock`. The bootstrap uses a fixed seed (0).

## 9. Validation Before Data Collection

1. **Checkers:** both algorithms pass every shared checker on seeds `1..=10000` of a
   randomized fault schedule. Each run lasts 60 s of simulated time with message loss,
   delays, partitions, and crashes. The checkers are:
   - State machine safety: no two servers apply different entries at an index.
   - At most one leader per term.
   - No acknowledged command missing from the committed log.
   - Liveness after faults stop: a leader is elected and commands commit within 10 s of
     simulated time.

   Raft additionally passes the log matching and leader completeness checks.
2. **A/A test:** Raft is compared with itself, analyzed as unpaired, using:
   - **Simulator:** seeds `1..=1000` against `1001..=2000`, on E1 (3 servers, paper-like,
     16 clients) and E3 (3 servers, `k = 10`).
   - **Real cluster:** the same E1 configuration, 100 trials against 100 interleaved.

   The test passes if no Holm-corrected test is significant and the E1 ratios fall within
   `[0.95, 1.05]`. A failure means the harness is biased or noisy, and it must be fixed
   before going further.
3. **E2 pass criteria** (§6) are met.

## 10. Exclusions and Failures

- **Harness failures:** a trial may be excluded only if the harness failed (a process
  failed to start, the runner crashed, or the machine slept). The reason is recorded in
  the analysis code's exclusion list, and the trial is rerun with the same seed.
- **Safety violations:** a violation stops data collection.
  1. The bug is recorded in `docs/BUGLOG.md` and fixed.
  2. Every experiment is rerun for both algorithms.

## 11. Threats to Validity

- **Construct:**
  - Results describe our Multi-Paxos variant, not Paxos in general.
  - Code complexity (M18, M19) stands in for understandability; we do not repeat the
    paper's user study (§9.1).
- **Internal:**
  - The two implementations may differ in quality. Mitigations:
    - shared code, settings, and checkers
    - the same module layout
    - the A/A test
  - The same two people wrote both implementations.
- **External:**
  - The simulator and localhost are not real networks, and clusters have at most five
    servers.
  - The real cluster runs on a single machine.
- **Statistical:**
  - Multiple comparisons are corrected with Holm–Bonferroni.
  - Paired seeds remove variation caused by different fault schedules.

## Amendments

### A1. 2026-10-20: Implementation details fixed before data collection

These details were not specified above. They were fixed in code before any official data
was collected, and they apply to both algorithms.

1. **Clients.** Closed-loop clients send 128-byte commands over the simulated network with
   the delay model of §3. Partitions, loss, and duplication affect only links between
   servers.
   - A client waits 500 ms for a reply, then retries at a random server.
   - A server that knows the leader redirects the client to it, and the client resends
     immediately.
   - If the server does not know the leader, the client waits 50 ms and retries at a
     random server.
2. **Message counts.** M4, M9, and M10 count consensus messages between servers. Client
   traffic is the same for both algorithms and is not counted.
3. **Heartbeat rounds.** Messages that carry heartbeats, and their replies, include a round
   number in both algorithms (Raft: `AppendEntries`; Multi-Paxos: `Accept` and
   `Accepted`). The leader uses it to tell which replies answer heartbeats sent after a
   leadership confirmation request.
4. **Raft flow control.** The leader tracks each follower in one of two modes, as in etcd's
   Raft library:
   - **Probing:** one `AppendEntries` at a time. After a rejection it moves back one entry,
     as in Figure 2, or to the follower's last index + 1 if that is lower.
   - **Replicating:** entries are sent ahead of acknowledgments, up to the in-flight limit.

   Each reply echoes the `prev_log_index` it answers, so stale rejections are ignored. The
   term-based backtracking of §5.3 stays disabled. Without this, a single lost message
   caused a storm of resends (`docs/BUGLOG.md`).
5. **Delivering entries to a subset (E2, E3).** The procedure drops, from the leader to
   followers outside the subset, only messages that carry log entries
   (`Consensus::entry_count > 0`). Messages without entries, such as heartbeats, still
   reach every follower.
6. **E2 details.**
   - Each follower is in the subset independently with probability 1/2.
   - At the random instant, the leader appends the command, sends heartbeats to every
     follower, and crashes, all at the same simulated time.
   - Servers first start at times spread uniformly over 0–300 ms. With no randomness in
     the timeouts (150–150 ms), servers that start at the same instant split their votes
     forever and never elect a first leader. Only the election after the crash is
     measured.
   - The real-cluster run of E2 is done in Phase 3, when the real cluster exists.
7. **E3 details.**
   - The leader crashes at a time drawn uniformly from 1–2 s after its no-op is committed.
   - The new leader's no-op is identified as the last entry in its log at the moment it
     is elected; both algorithms append it there.
8. **Validation campaign (§9.1).** The run parameters:
   - **Cluster sizes:** odd seeds use 3 servers, even seeds 5.
   - **Fault window:** faults run from 1 s to 45 s. A new fault starts after a gap
     uniform in 0–2 s, and each fault lasts 100 ms to 5 s.
   - **Fault types:**
     - a crash between inputs
     - a crash during an input
     - a crash of the current leader
     - a two-sided partition
     - a one-way link failure
     - 5%, 20%, or 50% message loss
     - 10% duplication
     - delays three or ten times normal
   - **After the faults:**
     - Liveness requires a command sent after 45 s to commit by 55 s.
     - Clients stop at 57 s, and durability is checked at 60 s.
   - **Log matching:** checked every 5 s and at the end.
9. **A/A test (§9.2).** The simulator part is done in Phase 1. The real-cluster part is done
   in Phase 3, when the real cluster exists.

### A2. 2026-10-20: E2 outcome and decision

**Outcome.** R1 passed. R2 failed between the two shortest ranges.

| Timeout range | Median time without a leader |
|---|---|
| 12–24 ms | 73.3 ms |
| 25–50 ms | 69.2 ms |
| 50–100 ms | 91.2 ms |
| 100–200 ms | 149.9 ms |
| 150–300 ms | 210.8 ms |

Results: `experiments/results/E2/20261020T173556Z-61c89dd`. This rerun has the same
measurements as the first run (`20261020T173244Z-99054ab`). The only difference is that
trials with no leader at the crash instant are now marked not ready (`docs/BUGLOG.md`).

**Cause.** On the paper-like network, a round trip takes 7.5–22.5 ms (mean 15 ms). That is
longer than the shortest election timeouts in the 12–24 ms range. This breaks Raft's
timing requirement, broadcastTime ≪ electionTimeout (§5.6), as the paper notes for this
range (§9.3). Candidates time out before their vote requests are answered, so elections
split. Leadership is also unstable before the crash: in 67 of the 1000 trials at 12–24 ms,
an election was already in progress at the instant chosen for the crash, so those trials
have no measurement.

| Timeout range | Trials that elected a leader in the first round | Median rounds |
|---|---|---|
| 12–24 ms | 7.4% | 4 |
| 25–50 ms | 33.2% | 2 |
| 150–300 ms | 66.4% | 1 |

**Check of the simulator.** An exploratory run repeated E2 on the LAN-like network (mean
round trip 1 ms), where the timing requirement holds. It was decided after seeing the
result and is not part of the pre-registered protocol (config:
`experiments/configs/E2-lan.toml`; results:
`experiments/results/E2-lan/20261020T173608Z-066e4c1`). There the medians increase with
the minimum timeout: 36.1, 40.6, 67.7, 126.3, 186.5 ms. The 12–24 ms median is close to the paper's 35 ms
mean.

**Decision.**

- The simulator is treated as valid. It reproduces the paper's pattern wherever the timing
  requirement holds, and the failure follows from the pre-registered network model, not
  from a defect.
- R2 is reported as failed, not redefined.
- The comparison experiments (E1, E3–E5) use 150–300 ms timeouts, where the requirement
  holds, so they are unaffected.


### A3. 2026-10-24: Status, the data-collection tag, and checks during E8

1. **Status.** The status line at the top was written before the freeze and was not
   updated. This document has been frozen since the tag `protocol-v1`.
2. **The data-collection tag.** "The commit tagged for data collection" (E7) is the commit
   tagged `data-v1`. A bug fix after data collection begins is tagged `data-v2`, and so
   on. By §10, every experiment is then rerun for both algorithms, and E7 uses the latest
   such tag.
3. **Checks during E8.** Every E8 trial also runs two checks over logs that the data nodes
   and clients write: at most one data node serves each shard as primary at any moment
   (`docs/DESIGN.md` C1), and no acknowledged write is lost (C2). A violation of either
   is a safety violation under §10.


### A4. 2026-10-24: Real-cluster details fixed before real-cluster data

These details of the real cluster were not specified above. They were fixed in code before
any real-cluster data was collected, and they apply to both algorithms.

1. **Processes.** Each server is one `controlplane` process on `127.0.0.1` with a fresh
   temporary data folder, deleted after the trial. Trials run one at a time.
2. **Order.** All `(run, seed)` pairs of an experiment are shuffled once, with a seed
   derived from the experiment's ID, and run in that order, so the algorithms (or the A/A
   arms) are interleaved.
3. **Delay.** The receiving server holds each consensus message for a one-way delay drawn
   uniformly from `[0.5 d, 1.5 d]`, so a message sent just before its sender crashes still
   arrives, as on a real network. Clients delay each request and each reply by the same
   distribution. Waits use a timed sleep and spin for the last 300 µs.
4. **fsync.** Storage calls `File::sync_data`, which on macOS issues `F_FULLFSYNC` (about
   4 ms on the experiment machine). Every server's storage is on the machine's one SSD, so
   flushes from different servers queue on one device; this bounds throughput and applies
   equally to both algorithms.
5. **Clients.** Clients follow A1.1. Each command is a `Bench` request whose encoding is
   128 bytes.
6. **Ready.** A trial starts once a client command has committed, which implies that the
   leader's no-op has committed.
7. **Measurement.** Every process reads the same clock. Commit latency comes from the
   clients' timestamps; messages and bytes from the servers' logs of every consensus
   message sent; M1 from the servers' logs of role and term changes, from the crash time
   to the first record of a leader in a higher term.
8. **The crash procedure (E2, E3).** The leader receives a crash request. It drops
   messages that carry entries to the followers outside the chosen subset, appends the
   commands, sends a heartbeat round (E2 only), records the crash time, and exits 50 ms
   later without handling any further input. The 50 ms let messages already sent leave its
   sockets. The subset is drawn as in A1.6 (E2) and §6 (E3), from the trial's seed.
9. **The A/A test (§9.2).** Arm A uses seeds 1–100 and arm B seeds 101–200.
10. **Environment.** The machine is kept awake with `caffeinate -i`, and nothing else
    heavy runs during real-cluster experiments.

### A5. 2026-10-25: E4, E5, E6, and E8 details fixed before their data

These details were not specified above, or, for E6, could not be carried out as written.
They were fixed before any data of these experiments was collected, and they apply to
both algorithms.

1. **E4a.** E3's procedure crashes the first leader. As soon as the second leader is
   elected, the first leader restarts with its log; otherwise a 3-server cluster could not
   elect a third leader. The second leader then appends `k` commands whose messages reach
   a random subset of followers that, with the leader, is a minority (size uniform in
   `0..=⌊N/2⌋ − 1`), and crashes in the same instant. M10 is measured for the third leader,
   as in E3. E4a runs with 4 clients.
2. **E4b and E4c.** No clients run. Once a leader's no-op is committed, a random follower
   is stopped (E4b) or partitioned from every other server (E4c). The leader appends `n`
   commands and runs until they commit. The follower then restarts or the partition heals;
   M11 runs from that instant until the follower's commit index reaches the leader's
   commit index at that instant. Trials are capped at 60 s and recorded as censored.
3. **E5.** As in E3, the fault starts at a uniformly random time 1–2 s after a leader's
   no-op commits. P2's minority is the leader and one random follower. P3 isolates one
   random follower. P4 blocks every link from the leader to a follower. P5 starts with the
   link down and alternates. M6 counts the terms with a new leader from the fault until
   3 s after it heals. M2 is capped at 60 s after the fault. On the real cluster, P1 and P3
   isolate the server by dropping its messages in both directions in every server's
   transport.
4. **E6, the bounds.** The bounds of §6 cannot be searched exhaustively on the experiment
   machine. While the search was sized during development, the smallest variant (no client
   commands, one election per server, no heartbeat timer firing) already had about 37
   million reachable states per algorithm, and a variant that also let each server's
   heartbeat timer fire once ran for more than two hours with 4.6 GB of memory and did not
   finish. These development counts are not reported as results. Three changes are made:
   1. **A heartbeat bound.** Each server's heartbeat timer fires at most `H` times.
      Without a bound the state space is infinite, because every heartbeat round carries
      a new round number (amendment A1.3).
   2. **Depth-first search.** Stateright searches depth-first. Run to completion, it
      visits the same reachable states as breadth-first search, which keeps every
      frontier state in memory and does not fit.
   3. **A ladder of bounds.** The search runs, for both algorithms, at these bounds
      (commands, elections per server, heartbeats per server), in order: (0, 1, 0),
      (0, 1, 1), (1, 1, 0), (1, 1, 1), (2, 1, 1), (1, 2, 1), (2, 2, 1), (2, 2, 2). Each search
      has a budget of 6 hours and 1.2 billion generated states. A rung is skipped if a
      smaller rung, one with every bound at most as large and at least one smaller,
      did not complete for both algorithms. Every rung that completes for both
      algorithms is reported; none is dropped. This replaces the sensitivity check of §6.
   M14 counts the distinct states of the compared fields of §6. The search state also
   holds each algorithm's internal state, its pending timers, and the bound counters, so
   successors are computed exactly. Random number generators compare equal whatever their
   position, so states that differ only in the numbers a server will draw next are one
   state; both algorithms draw random numbers only for timer durations, which the model
   does not model. The model uses the default `Config` (64 entries per
   message), 3 servers, no crashes, and an unordered network that never duplicates a
   message; a message never delivered models a lost one.
5. **E6 in Phase 2.** The run of E6 in Phase 2 is a check of the adapter. The reported E6
   is the run at the data-collection tag.
6. **E8.** Both control-plane sizes, 3 and 5, run for each algorithm. Control-plane traffic
   uses the paper-like delay; data-plane traffic has no injected delay. The 100,000
   vectors are the first 100,000 GloVe-25 training vectors, loaded by 64 concurrent
   writers before the 4 clients start. The fault comes 2 s after the clients start. M21
   ends at the first acknowledgment to shard 0 at an epoch newer than the killed primary's,
   so an acknowledgment already in flight from the killed primary does not count. Trials
   are capped at 60 s.

### A6. 2026-10-25: Real-cluster A/A failure and the harness fix

**Outcome.** The real-cluster A/A test (§9.2, amendment A1.9) failed. Results:
`experiments/results/AA-real/20261025T015302Z-b0bd0c9`. No Holm-corrected test was
significant, and four of the five E1 ratio intervals lay within [0.95, 1.05], but the p99
commit latency interval was [0.942, 0.991] (arm A 264.2 ms, arm B 254.6 ms).

**Cause.** The arms differ only in their seeds, which set election timeouts and so do not
act during steady state; the p99 of a trial did not drift with its position in the run
order (correlation 0.07). The harness was noisy. Each trial committed only about 900
commands, because every commit waited for `F_FULLFSYNC` (amendment A4.4, about 4 ms) on
the leader and on each follower, and the three servers' flushes queued on the machine's one
SSD. A trial's p99 was therefore about its 9th-slowest commit, and occasional stalls of the
shared device made it vary widely between trials (standard deviation 42–70 ms, maximum
830 ms).

**Fix.** Storage on the real cluster calls `fsync(2)` instead of `F_FULLFSYNC`; setting
`RVS_FSYNC=full` restores `F_FULLFSYNC`. Every write
still reaches the drive before the server acts on it, which is what the faults the
experiments inject, process crashes, require; it is no longer forced out of the drive's
own cache, which only a power failure would need. Both algorithms use the same storage, so
the comparison is unchanged. Amendment A4.4 is replaced by this rule.

**Check of the fix.** Before the official rerun, a scratch A/A run with 25 trials per arm
showed: the p99 coefficient of variation across trials fell from
0.209 to 0.039, and every E1 ratio interval lay within [0.95, 1.05] (p99: [0.993, 1.011]).
Median commit latency fell from 173 ms to 36 ms and throughput rose from 90 to 445 commits
per second, close to the simulator's A/A results (31.7 ms, 502 per second). It was not part of the pre-registered protocol.

**Decision.** The real-cluster A/A test is rerun in full with the fixed harness, and E2 on
the real cluster is rerun with it too, so every real-cluster result comes from one
harness. The failed run and the first E2 run stay in the repository and are reported.

### A7. 2026-10-25: Data collection restarted at `data-v2`

**Outcome.** Data collection began at `data-v1`. E4 completed
(`experiments/results/E4/20261025T055422Z-d6e3425`). E6 had completed its first rung for
both algorithms and was searching the second when we stopped it: an exploratory check of
the E4c result, not part of this protocol, had found a bug in both algorithms. After a
reply, each leader sent at most one message of up to 64 entries, so a backlog moved one
batch per round trip instead of up to the in-flight limit (amendment A1.4;
`docs/PAXOS_SPEC.md` amendment A2.5; `docs/BUGLOG.md`).

**Fix.** Both leaders send messages until `max_entries_in_flight` entries are
unacknowledged or none are left. The fix is tagged `data-v2`.

**Decision.**

- By §10 and amendment A3.2, every experiment, E1–E8, is rerun for both algorithms at
  `data-v2`, including E2 on the real cluster and the exploratory E2 on the LAN-like
  network. Because the code under test changed, the validation campaign (§9.1) and both
  A/A tests (§9.2) are rerun first, for both algorithms.
- Runs are made from commits whose code equals `data-v2`. Commits after the tag change only
  documents and results, and each run's manifest records its commit.
- The `data-v1` E4 results stay in the repository and are reported as superseded. The
  partial `data-v1` E6 output was not committed and is not reported: we stopped the run, the
  harness did not fail.

### A8. 2026-10-25: Descriptive measures and an exploratory load sweep, fixed before their data

These were added after `data-v2` was tagged and before any run at it, so no data of the
experiments they touch existed; the only earlier result, the superseded `data-v1` E4 run,
has none of these measures. They decide no hypothesis: H1–H6 and their decision rules are
unchanged.

1. **Descriptive measures in E1**, in the simulator and on the real cluster, per trial:
   - the 99.9th percentile (nearest rank) and the maximum commit latency, over the same
     replies as M7;
   - the storage syncs that wrote something, and the bytes they wrote, of all servers
     during the measurement window, per commit. Bytes are counted as the server's
     write-ahead log writes them, a 4-byte length and the encoded record; the simulator
     sizes the same records the same way;
   - on the real cluster only, the CPU time, user plus system, of all server processes
     during the window per commit (from `getrusage`), and the largest peak resident memory
     of any server. The counters are read from each server's status at the start and the
     end of the window. The CPU time of each server's delay thread, which holds incoming
     messages for the injected delay and spins for the last 300 µs of each (amendment
     A4.3), is measured with the thread's own CPU clock and subtracted: it is harness, not
     consensus, and at low rates it would be most of a server's CPU time.

   They are reported as medians, with the ratio of medians (Multi-Paxos over Raft) and its
   90% bootstrap interval, and are not tested, so the Holm family of the pre-registered
   tests is unchanged.
2. **E1-load (exploratory).** Commit latency against offered load, on the real cluster
   only, because the simulator gives storage and processing no time and so has no
   saturation point.
   - **Configurations:** 3 and 5 servers, both algorithms, the paper-like network, offered
     loads of 1,000, 2,000, 4,000, 6,000, 8,000, and 10,000 commands per second. Seeds 1–30
     per configuration, so 720 trials (`experiments/configs/E1-load.toml`).
   - **Procedure:** as E1's real-cluster trial, but commands go out at the offered rate
     whatever the replies: command `i` is due `i / rate` seconds after the start, each in
     a session of its own. Latency runs from the moment a command was due, so a backlog in
     the client counts against the cluster. The first 2 s are warm-up and the next 10 s
     are measured. Throughput counts the replies received in the window; latency covers
     the commands due in the window. A command with no reply within 2 s of when it was due
     is late and counts as slower than every reply. Clients follow amendment A1.1 but give
     up after 2 s, and their injected delays are a timed sleep without the final spin of
     A4.3: with thousands of commands in flight, the spins would take several of the
     machine's 8 cores from the servers. A first scratch pilot with spinning clients
     starved the servers at 8,000 commands per second.
   - **Measures per trial:** commands offered, replies, throughput, late commands, the
     median, p99, p99.9, and maximum latency, M9, and the measures of item 1.
   - **Rates.** The rates were chosen from two scratch pilots (seeds 1–2, 250–16,000
     commands per second), the second with the clients and the CPU measure described here,
     to span from well below to above the points where the configurations stopped keeping
     up: between 4,000 and 8,000 commands per second with 5 servers, and between 8,000 and
     12,000 with 3. The pilots are not reported.
   - **Analysis:** for each configuration and rate, the medians across trials; the highest
     sustained rate, at which the median throughput is at least 95% of the offered rate and
     the median trial has no late command; and latency against throughput. No tests.
   - E1-load runs after E1.
3. **The tag.** These changes add measurement code only and change neither algorithm, so
   the rule that only bug fixes follow `data-v1` (`docs/PLAN.md` §4.3) still holds. They
   are tagged `data-v3` so that every run comes from one version of the code: every run
   amendment A7 lists, and E1-load, is made at `data-v3`, from commits whose code equals
   it, as A7 requires of `data-v2`. No run was made at `data-v2`.

### A9. 2026-10-25: An analysis bug fixed before any run at `data-v3`

**Outcome.** Before any run at `data-v3`, an audit of the analysis code found that a
comparison without data would have been given a result (`docs/BUGLOG.md`). A missing
p-value became 0 before the Holm correction, so that comparison read as significant, and
the Wilcoxon wrapper returned 1 for an empty sample, so it read as no difference.

**Fix.** A comparison without data has no p-value, is left out of the Holm family, and its
verdict reads "no data". Tests in `analysis/tests` cover the statistical procedures and run
every analysis script; `cargo xtask ci` and CI run them. The analysis output on the results
committed so far is unchanged.

**Decision.** By amendment A3.2 the fix is tagged `data-v4`. The code that runs the
experiments, `crates/`, the experiment commands of `xtask`, `Cargo.lock`, and
`experiments/configs/`, is the same as at `data-v3`. Every run that amendments A7 and A8
list is made at `data-v4`, from commits whose code equals it. No run was made at `data-v3`.

### A10. 2026-10-26: Re-sent entries counted from the election; AA, E3, and E4 rerun

**Outcome.** In the Phase 6 analysis, E3's median M10 for Multi-Paxos at k = 10 was 0. The
cause was a measurement bug (`docs/BUGLOG.md`). M10 counted a new leader's entries only
after the input in which it became leader, while §5 defines it from the election. A new
leader sends its first messages in that input, Multi-Paxos's re-proposals among them, so
M10 left them out for both algorithms, in the simulator and on the real cluster. H3's
direction does not depend on it; the reported sizes do.

**Fix.** M10 counts from the input that elects the leader. The fix changes the M10
computation of E3 and E4a, on both environments, and the shared function that finds the
new leader, which only the failover and recovery procedures call.

**Decision.** The fix is tagged `data-v5`. The runs that use the changed code are rerun at
`data-v5`: the simulator A/A test, whose E3 part reports M10 and gates the A/B runs, then
E3 and E4. Their `data-v4` runs stay in the repository and are superseded. Every other run
is kept at `data-v4`, departing from A3.2's rule that every experiment is rerun after a bug
fix, because the fix cannot change them:

1. Only the AA, E3, and E4 configs run the failover or recovery procedure.
2. With the fix, the first 50 seeds of every other simulator run (both validation
   campaigns, E1, E2, E2-lan, and E5) and E6's smallest rung reproduced their `data-v4`
   rows exactly, as did the steady-state part of the A/A test.
3. On the real cluster the change is confined to E3's M10.

Before the fix was tagged, a scratch rerun of E3 and E4a on seeds 1–200 reproduced every
`data-v4` value except M10.

### A11. 2026-10-26: Fairness audit after data collection; no rerun

**Outcome.** After data collection, an audit compared the two implementations and the
harness, looking for differences the matched settings of §3 and amendment A1 do not cover,
and checked the committed results.

It found no difference in the inputs, settings, or rules the harness applies to the two
algorithms:

- Every A/B configuration gives both algorithms the same seeds and parameters.
- E3 records the number of followers that received the uncommitted entries. That number
  is a procedure choice drawn from the trial's seed, and it is the same for both
  algorithms in all 8,400 E3 seed pairs (simulator and real cluster).
- Every run used the same machine and compiler, one run at a time.

It did find the following:

1. **Heartbeat contents differ.** A Multi-Paxos heartbeat resends up to 64 of a follower's
   oldest unacknowledged entries. A Raft heartbeat to a replicating follower carries only
   entries never sent (amendment A1.4), and a lost message is repaired after the follower
   rejects a later one. `docs/PAXOS_SPEC.md` §7 wrongly lists this behavior as matched
   (`docs/PAXOS_SPEC.md` amendment A4). In both algorithms, sending entries does not reset
   the heartbeat timer, so heartbeats go out under load too.
2. **Multi-Paxos followers rewrite entries they hold.** A Multi-Paxos follower writes every
   entry an `Accept` carries, while a Raft follower skips an entry it already holds with
   the same term. Storage counts and syncs every write under both algorithms, so a resent
   entry costs Multi-Paxos storage bytes and can cost it a sync.

   Items 1 and 2 can add storage syncs, storage bytes, network bytes, and CPU time to
   Multi-Paxos. Item 1 also changes how each algorithm repairs a lost message. A
   Multi-Paxos heartbeat resends it, while Raft resends it after a rejection, which comes
   sooner when more entries follow and later when none do. How much of the E1 and E4
   differences these items explain was not measured.
3. **The real-cluster transport can drop messages without counting them.** The stream to
   each peer holds at most 4,096 messages, and a message that finds it full is dropped.
   The sender has already counted the message as sent, and nothing counts the drop. It is
   not known whether this happened in any trial. The simulator does not use this
   transport.
4. **The measurement log is part of the CPU and memory measures.** Every real-cluster
   trial starts its servers with `--record`. Each server then keeps an entry for every
   message it sends until the trial ends, and the CPU time and peak memory of amendment A8
   include that work. The work grows with the number of messages sent.
5. **E1-load's CPU time per commit leaves out stalled trials.** A trial with no commit has
   no CPU time per commit, so the medians cover only the trials that committed: 316 of
   Raft's 360 and 356 of Multi-Paxos's 360. Latency medians count a stalled trial as
   slower than any reply.
6. **The environment is controlled but not recorded beyond the manifest.**
   - Servers are not pinned to cores, on a machine with 6 performance and 2 efficiency
     cores.
   - Nothing checks or records the machine's load; amendment A4.10 is a procedure.
   - In an experiment with both environments, the real-cluster trials start right after
     the simulator trials, which run on every core, with no pause between them.
   - Result rows carry no time.
   - Manifests do not record `RVS_FSYNC` or the build mode.

   Real-cluster trials run in a shuffled order with the algorithms interleaved (A4.2), so
   these add noise to both algorithms rather than favoring one. The real-cluster A/A test,
   with every ratio of medians within 1%, bounds that noise.
7. **Two orders are fixed, not shuffled.**
   - E6 searches each rung for Raft first, then for Multi-Paxos. Every incomplete search
     stopped at the cap of 1.2 billion generated states, after 747–1,122 s, well within
     its 6 h budget, so the order could not change which searches completed.
   - `bench dataplane` checks Raft first. Its checks are pass or fail.
8. **E8 keeps its trial folders.** A4.1 says each trial's data folder is deleted after the
   trial; E8's are not. Each E8 trial still starts in a new, empty folder.
9. **Censored trials.** The E3 and E4 analyses drop censored trials. No committed E3 or E4
   trial is censored, so this changes no value.

**Decision.** No experiment is rerun, and no code changes:

- Items 1 and 2 are what each algorithm's specification prescribes, not bugs. Changing
  either algorithm now would change the frozen design rather than fix a bug (§10,
  amendment A3.2).
- The other items concern measurement or the environment, in code shared by both
  algorithms:
  - Items 4 and 5 fall in descriptive or exploratory measures that decide no hypothesis.
  - Item 6 adds noise that the A/A test bounds.
  - Items 7–9 change no committed value.
  - Whether item 3 happened is not known. A rerun without a counter for dropped messages
    would not show it.

`docs/REPORT.md` §5 and `docs/RESULTS.md` disclose the findings.

### A12. 2026-11-17: Corrections after a second audit; no rerun

**Outcome.** A second audit after data collection checked the measurement code, the
procedures, and the documents against the committed results. It found no bug that changes
a committed value or a registered decision. It found statements in this protocol and its
amendments that are inaccurate or incomplete, consequences of design choices that no
document recorded, and defects in shared code that no experiment exercises. It also found
a step in the Multi-Paxos safety argument that does not follow (`docs/PAXOS_SPEC.md`
amendment A5).

1. **E3 and E4a: the subset is the followers that can receive the entries.** §6 E3 and
   amendment A5.1 say the messages carrying the uncommitted entries reach a random subset
   of followers, and A11 says E3 records the number of followers that received them. The
   procedure drops the messages that carry entries to the followers outside the subset
   (amendment A1.5), so the subset is the followers that can receive the entries. The
   leader proposes the `k` commands one at a time, sending each in a message of its own,
   and crashes before handling any further input. Each message has its own delay (§3; on
   the real cluster, amendment A4.3), so the messages can arrive out of order, and nothing
   repairs a gap after the crash. A Raft follower rejects a message whose preceding entry
   it lacks, so it keeps only the entries below the lowest-index message that arrived
   ahead of its predecessor, and a follower the leader was still probing (amendment A1.4)
   is sent none of them. A Multi-Paxos follower writes every entry that reaches it. The
   subset therefore fixes which followers can receive the entries, not which hold them.
   A11's finding stands: the subset is drawn from the seed and is the same for both
   algorithms.
2. **E4a: under Raft, the second leader sends its entries to no follower.** In amendment
   A5.1 the second leader appends `k` commands and crashes as soon as it is elected. A new
   Raft leader probes every follower (amendment A1.4) and sends a follower no new entries
   until the follower answers the probe, so under Raft the second leader's `k` entries are
   sent to no follower. A Multi-Paxos leader sends them to the followers in the subset.
   This matters only with 5 servers: with 3, the second subset (size uniform in
   `0..=⌊N/2⌋ − 1`) is always empty.
3. **M10 is undefined when the new leader leaves its term first.** M10 runs from the new
   leader's election until its no-op is committed (§5). The code records it only if the
   no-op commits while that leader still holds its term; otherwise it is left empty,
   although the trial is ready and not censored. The paired analysis
   (`analysis/compare.py`, `paired()`) drops each seed pair with an empty value; no rule
   in §8 or §10 covers this case. It happened only with 5 servers, where the M10 tests
   used 992, 947, 945, and 958 pairs in E3 (k = 0, 10, 100, 1000) and 977 and 973 in E4a
   (k = 10, 100). Every 3-server configuration kept all 1,000 pairs, and no value is
   missing on the real cluster or in the A/A test. The missing values are mostly Raft's:
   126 against 33 in E3 (by k: 2, 48, 43, and 33 against 6, 5, 12, and 10, so not at
   k = 0) and 35 against 16 in E4a. H3 holds with every missing value set to its worst
   case. This adds to A11 item 9, which covers censored trials only.
4. **M4 includes the new leader's first messages.** §5 defines M4 from the crash until the
   new leader is elected. The measurement ends after the input in which the new leader is
   elected, so M4 includes what that leader sends in that input: for Multi-Paxos, an
   `Accept` to each follower with up to 64 entries, its re-proposals and then its no-op;
   for Raft, an `AppendEntries` to each follower with its no-op. Since amendment A10, M10
   counts from that same input, so those messages count in M4 and the entries they carry
   count in M10. The rule is the same for both algorithms and both environments, and no
   committed value changes.
5. **M6 was tested in every E5 scenario.** §6 E5 measures M6 in P3 and P5, where the
   leader keeps a majority, so every leader change is unnecessary. The analysis
   (`analysis/e5.py`) compares the count of amendment A5.3, the terms with a new leader
   from the fault until 3 s after it heals, in every scenario: in the simulator in one
   Holm family with the other E5 tests, and on the real cluster in P1 as well as P3. In
   P1, P2, and P4 the fault makes a leader change necessary, so there the count is of
   leader changes, not of unnecessary ones. Leaving those tests out of their Holm families
   changes no other decision.
6. **What E8's C1 check can detect (amendment A3.3).** In E8 the old primary is killed, so
   it serves nothing after the fault, and the check reads the serve logs only of the data
   nodes still running (`crates/bench/src/dataplane.rs`). E8's C1 check therefore compares
   only the surviving data nodes. It would catch two of them serving a shard at one epoch,
   or an older epoch served after a newer one, but it cannot observe an overlap between
   the old and the new primary, the case the lease rule prevents (`docs/DESIGN.md` §5
   claim L1, §7 C1). The evidence against that overlap is the Phase 4 primary-partition
   check, one run per algorithm, which checked 245,202 (Raft) and 242,004 (Multi-Paxos)
   served requests, and the argument in `docs/DESIGN.md` §7.
7. **M21 moves in steps of about 0.53 s (amendment A5.6).** M21 ends when a client's write
   to shard 0 is acknowledged at the new epoch, which happens only when a client retries.
   A vector client blocked on shard 0 retries after a backoff that starts at 20 ms and
   doubles up to 500 ms, and reads the shard map from the control-plane leader after each
   wait (`crates/client/src/data.rs`). Recovery times therefore fall in clusters about
   0.53 s apart: about 3.49 and 4.02 s in S1, and 4.02, 4.56, 5.09, and 5.62 s in S2. One
   step is wider than the ±5% margin of S1's equivalence test, so S1 could not show
   equivalence at this resolution, which is not evidence of a difference. The lease still
   sets the lower bound on M21 (§6 E8).
8. **Raft's rejection rule as coded (amendment A1.4).** A1.4 says each reply echoes the
   `prev_log_index` it answers, "so stale rejections are ignored". As coded
   (`crates/raft/src/replication.rs`), a leader replicating to a follower ignores a
   rejection only if its `prev_log_index` is at or below the follower's `match_index`; any
   other rejection, including one that answers a message sent before the leader last
   moved `next_index`, sends the follower back to probing from `match_index + 1`. A leader
   probing a follower ignores a rejection that does not answer the outstanding probe. The
   comments in `crates/raft/src/lib.rs` and `replication.rs` that say rejections of
   messages sent before the last change are ignored are inaccurate. E7's line counts
   include comment lines, so the comments are left unchanged and E7's measurement still
   matches the code.
9. **The fault campaign (amendment A1.8).** The `faults` column of the validation runs
   (mean 82.86), reported as faults per seed, counts fault-schedule entries: a start and
   an undo for each fault, one entry for a leader crash, whose restart is scheduled when
   it happens, and one final heal. The expected number of faults is about 44 per seed, an
   estimate from the generator; the exact count was not recorded. A1.8 says each fault
   lasts 100 ms to 5 s; that is the range its duration is drawn from. Most undos reset a
   network setting that other faults share, or restart the server, so overlapping faults
   can end one another early, and a crash during an input can outlast its draw. The
   realized durations were not recorded.
10. **Exploratory analyses.** These were decided after seeing the data, use only committed
    results, and are not part of the pre-registered protocol.
    - **E3 election rounds by followers reached.** For the seeds whose subset is every
      follower, Raft needed more than one election round in 48.9–50.8% of trials at
      k ≥ 10, against 27.4% at k = 0 (3 servers, 321 seeds), and in 41.1–48.3% against
      17.9% (5 servers, 207 seeds). Multi-Paxos needed more than one in 8.4–9.7% against
      8.4%, and in 13.5–21.3% against 21.3%. On 3 servers Raft's median M1 for these
      seeds was 226.1 ms at k = 0 against 253.0–254.1 ms at k ≥ 10. Over all E3 trials, a
      vote was refused for a stale log in 1,438 of the 1,564 Raft trials with more than
      one round on 3 servers, and in 1,210 of 1,234 on 5. The election restriction is
      still the mechanism: per-message delays (item 1) create the log differences it acts
      on, even when the subset is every follower.
    - **M16 by experiment.** Raft's M16 totals 139,949 entries over the E3–E5 simulator
      trials, 96.3% of them in E5. The tally behind the explanation that most are a new
      leader's `AppendEntries` reaching a candidate of the same term (`docs/RESULTS.md`)
      covers E3 seeds 1–200 only: 495 entries, 0.35% of the total. What produces the E5
      entries was not examined.
11. **Defects in shared code that no experiment exercises (not fixed).**
    - Control-plane storage stops replaying its log at the first incomplete record, and
      new records are appended after it, so a server restarted more than once after a
      crash during a write can lose state it synced after the first restart
      (`crates/controlplane/src/storage.rs`).
    - A data node that restarts before its old incarnation has been marked dead and
      removed from its shards is registered alive under its new incarnation, and its
      shards stay assigned to the old one; a shard it led gets no new primary
      (`crates/controlplane/src/leases.rs`).
    - A primary checks `minInSync` when it admits a write (`crates/datanode/src/node.rs`).
      A write already admitted is acknowledged by the members still in its ack set, so if
      a `ShrinkInSync` commits while it waits, it can be acknowledged with fewer than
      `minInSync` copies (`docs/DESIGN.md` §6.2).

    No real-cluster experiment restarts a data node or a control-plane server (the
    integration test restarts one control-plane server once; the simulator's restarts in
    E4 and the validation campaign use its own in-memory storage, not
    `crates/controlplane/src/storage.rs`, and the simulator has no data nodes), and no
    experiment or check delays data-plane traffic (amendment A5.6). No reported result
    depends on these defects, and every C2 check passed.

**Decision.** No experiment is rerun, and no code behavior changes:

- No item changes a committed value or a registered decision. Items 1 and 2 follow from
  the network model of §3, Raft's flow control (amendment A1.4), and the procedures of §6
  and amendment A5.1, which apply the same rules to both algorithms; changing them now
  would change the frozen protocol rather than fix a bug. H3 holds with every missing M10
  value set to its worst case (item 3).
- Items 3–9 record what a measure, a check, or a rule does; the committed values stand. A
  finer M21 (item 7) would need a changed client and a rerun of E8.
- Item 10's analyses are exploratory and decide no hypothesis.
- The defects of item 11 are not fixed, because no reported result depends on them.
  `docs/BUGLOG.md` records a bug in the same commit as its fix, so they are recorded here.

`docs/REPORT.md`, `docs/RESULTS.md`, `docs/SLIDES.md`, `docs/PLAN.md`, and
`docs/DESIGN.md` correct the statements that repeat these items. The correction to the
Multi-Paxos safety argument is `docs/PAXOS_SPEC.md` amendment A5.

### A13. 2026-12-04: The published repository; no rerun

**Outcome.** The repository is published as one commit, without the development history
or its tags. Before publication, a cleanup corrected comments, help text, and documents,
and removed unused code. Nothing in it changes a committed result.

1. **Version names.** `protocol-v1` and `data-v1` to `data-v5` were tags in the
   development history. This protocol, `docs/PAXOS_SPEC.md`, `docs/PLAN.md`,
   `docs/REPORT.md`, and `docs/RESULTS.md` keep them as names of versions of the code and
   documents. `protocol-v1` is this protocol and `docs/PAXOS_SPEC.md` as frozen on
   2026-10-20 at 16:22 UTC. `data-v1` is the data-collection code (amendment A3.2),
   `data-v2` adds the in-flight fix (A7), `data-v3` the measures of A8, `data-v4` the
   analysis fix of A9, with experiment code equal to `data-v3`, and `data-v5` the M10 fix
   of A10.
2. **The frozen text.** In this document and in `docs/PAXOS_SPEC.md`, the text above the
   Amendments heading is the `protocol-v1` text and has not changed; every later change is
   a dated amendment. The freeze came before any data and before any algorithm code: at
   `protocol-v1`, `crates/raft/src` and `crates/paxos/src` held only a module comment. The
   earliest committed result, `experiments/results/validation/20261020T173107Z-a1944ad`,
   started at 17:31:07 UTC on 2026-10-20, and data collection began at `data-v1` on
   2026-10-25.
3. **Results and their commits.** Each results folder's suffix and each manifest's
   `commit` field name a commit of the development history, which is not published.
   Compared on `crates/`, `xtask/`, `Cargo.toml`, `Cargo.lock`, `experiments/configs/`,
   and `analysis/`, without Markdown files, the code of each run is as follows. The 15
   runs that amendments A7 and A8 list equal `data-v4`, and the 3 reruns of A10 equal
   `data-v5`. The superseded E4 run equals `data-v1`, as do the two A6 reruns made just
   before it was named; the other 11 runs, from Phases 1–4, equal none of these versions.
4. **E7's code.** The files E7 measured, in `crates/raft/src` and `crates/paxos/src`, are
   identical to `data-v4` and `data-v5`.
5. **Code changed since `data-v5`.** `experiments/configs/` and the algorithm code of
   item 4 are unchanged. Relative to `data-v4`, the code also differs by the changes of
   `data-v5`: the A10 fix in `crates/bench`, and a change to the E6 summary in
   `analysis/e6.py` with its test. The changes since `data-v5` to `crates/`, `xtask/`,
   `Cargo.toml`, `Cargo.lock`, and `analysis/` are of these kinds:
   - Comments and doc comments, in every crate (in `raft` and `paxos`, only in their
     tests), in `xtask`, and in the root `Cargo.toml`.
   - Help text: `bench` (`--algorithm` also applies to `dataplane`), `rvs`
     (`propose-bench`), the control-plane server's `--seed` (XOR, which the code already
     did, instead of plus), and `cargo xtask ci`.
   - Unused code removed, none of it used outside tests at `data-v5`: two accessors of
     the vector client; the control plane's cluster-file helper, whose one test now builds
     the file itself, and its data-node restart helper; the data node's `merge` and its
     test; a test and a `Default` derive in `crates/modelcheck`; the simulator's counters
     of messages by type, of dropped and delivered messages, and of client replies, its
     `after_input` hook, the `id` field of `ServerView`, two fields of `Confirmation`, a
     value it stored and never read, and two time conversions; three wrappers in `xtask`,
     whose commands now call the shared runner function with the same arguments; and the
     `[workspace.dependencies]` entry for `datanode`, which no crate used.
   - A flag removed from the vector client's search loop. It was set only when a shard's
     reply was not `Found`, and such a shard is also missing from the results, which the
     loop's other condition already checks.
   - Tests: new tests of the control-plane and vector-store clients
     (`crates/client/tests/clients/`, with `tokio-stream` as a dev-dependency, the only
     change to `Cargo.lock`) and of the control-plane state machine. A Raft test's helper
     is inlined, the simulator test's assertion on the removed counter of client replies
     is removed, and an `xtask` test fixture is renamed.
   - Repository check: `bench`'s allowed dependencies no longer list `datanode`, which
     `bench` never depended on.
   - Analysis: the scripts add the effect sizes and the E2 sensitivity analysis of §8 and
     figures, some of them committed in `docs/figures/`, and change some printed labels
     and docstrings; `e6.py` no longer falls back to the E6-check results when no E6 run
     exists. They read the committed results and change none of them.

   Of these, this cleanup removes the unused `client_replies` counter from `sim::Metrics`
   and the test assertion that compared it with `replies()`, removes the redundant flag in
   the client's search loop, inlines the test helper, renames the test fixture, changes
   the help text of `bench` (`--algorithm` also applies to `dataplane`) and `rvs`
   (`propose-bench`), and corrects comments; no runtime behavior or result changes.
6. **Documents.** `docs/SLIDES.md`, which amendment A12 lists among the documents that
   carry its corrections, is removed; every result and figure it showed is in
   `docs/REPORT.md`. `docs/BUGLOG.md` and `CONTRIBUTING.md` no longer cite commits: a bug
   is recorded when it is fixed, and "Logged late" marks an entry recorded after the fix
   was made. A12's "in the same commit as its fix" refers to the earlier wording.

**Decision.** No experiment is rerun, and no committed result changes:

- The algorithm code that E7 measured and every experiment config are the same as at
  `data-v5` (items 4 and 5).
- Apart from help text, the code changes since `data-v5` do not change what the code that
  runs the experiments does: they touch comments, tests, and code that nothing used, the
  `xtask` commands make the same runner call as before, and the flag removed from the
  client's search loop never changed when it retries. The analysis scripts read the
  committed results and change none of them.
- Item 3 ties 21 of the 32 runs to a named version (`data-v1`, `data-v4`, or `data-v5`);
  every run's folder and manifest still name its commit, though that commit is not
  published.

## References

1. D. Ongaro and J. Ousterhout. *In Search of an Understandable Consensus Algorithm
   (Extended Version)*. 2014. https://raft.github.io/raft.pdf
2. H. Howard and R. Mortier. *Paxos vs Raft: Have We Reached Consensus on Distributed
   Consensus?* PaPoC 2020. https://arxiv.org/abs/2004.05074
3. Stateright. https://github.com/stateright/stateright
4. rust-code-analysis. https://mozilla.github.io/rust-code-analysis/
