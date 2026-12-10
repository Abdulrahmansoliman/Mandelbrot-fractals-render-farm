# Network failures

I can now stop coordinators from talking to each other while their processes
keep running. This demonstrates the difference between a crashed process and
a network partition.

## Try it

To run failures automatically, open **Simulation settings → Plan chaos** before
starting. Add timed actions and restoration, save the plan, then start a new
simulation. See [the chaos planner](CHAOS_PLAN.md).

1. Restart `python main.py` after updating the Python code, then refresh the dashboard.
2. Start a new simulation. Choose enough tiles to watch rendering progress.
3. Under **Live cluster → Network partitions**, press **Isolate leader**.
4. The selected coordinator stays alive. Its links to both peers are blocked
   in both directions. The other two coordinators can elect a leader and
   continue committing work.
5. Press **Restore network**. Watch the isolated node learn the current term
   and catch up with the committed log and queue.

I can also select a coordinator and press **Isolate node** to block all its peer
links. The two other controls let me choose the exact failure:

- **Block selected link**: choose the first and second coordinator. Only that
  pair is blocked, in both directions. Existing rules for other pairs stay as
  they are. For example, blocking node_1 and node_2 leaves each one's link to
  node_3 available. This is a link failure; it does not necessarily split the
  whole cluster into disconnected groups.
- **Total partition**: block every coordinator pair in one action. No node has
  a majority, so no new work can commit until communication is restored.

Each active connection has a **Remove rule** button. It clears that pair's block,
delay and message loss in both directions, including worker connections. Other
pairs keep their settings. For example, removing node_1 ↔ node_2 leaves a loss
rule on node_1 ↔ node_3 active. It also lets me heal one link of a total partition.
This uses the existing `/network/configure` operation with zero delay/loss and
Block unchecked. The removal is recorded as a network rule change; the recovery
timing panel still measures the separate **Restore network** action.

**Restore network** clears all blocks, delays and loss rules. The panel lists both
blocked pairs and delay/loss rules. A node is labelled isolated only when all of
its peer links are blocked.

Coordinator partition shortcuts leave existing worker rules unchanged. Dashboard monitoring stays connected.
A worker can therefore contact the isolated old leader, but that leader cannot
confirm a new assignment or completion without a majority. The worker retries
through the other coordinator addresses using the existing retry code.

The cards can temporarily show two leaders in different terms. These are each
node's local beliefs. A Leader label does not prove that the node has a majority.
Local committed pixels can still be displayed during a partition. Authoritative
operations, including the final image download, still require the existing
Raft confirmation step.

## Where the code lives

| File | Responsibility |
| --- | --- |
| `network/faults.py` | Save blocked links, per-link delay/loss settings and worker IDs; derive coordinator isolation. |
| `network/client.py` | Check the rules around actual HTTP sends and replies. |
| `protocols/Raft/transport.py` | Use those checks for vote, replication, acknowledgment and forwarded broadcast messages. |
| `protocols/Raft/server.py` | Check incoming coordinator messages and worker task requests before processing them. |
| `worker/worker.py` | Use the same fault helper while retaining the existing result and retry loop. |
| `cluster/network_routes.py` | Validate and apply partition, delay/loss and restore controls. |
| `dashboard/static/network.js` | Show the current rules and handle the buttons. |

The control server is the only rule writer. It replaces a small JSON file
atomically, so other processes read a complete old or new version. Each run has
its own file. Coordinator restarts within that run retain its rules. Starting
a new simulation or restarting the saved simulation creates a new run with
normal communication. Stopping a simulation alone does not clear its rules.

Rules are checked before sending, before handling incoming messages, and before
accepting the HTTP reply. A request handled before the partition may already
have changed durable state even if its reply is then blocked. That outcome is
uncertain; a lost reply does not undo a committed command. Self-messages are
allowed. Unreadable rules fail closed for coordinator links.

This is application-level message fault injection on one computer. It does not
change the operating system firewall or simulate individual TCP packets. There
is no special recovery algorithm in the fault controller: the existing Raft
elections, replication, commitment checks and worker retries provide recovery.

## API and events

- `GET /network`: the current run ID, rule revision, isolated nodes and blocked pairs.
- `POST /network/isolate`: `{"run_id": "...", "node_id": "node_1"}`.
- `POST /network/block-link`: `{"run_id": "...", "source": "node_1", "target": "node_2"}`.
- `POST /network/partition-all`: `{"run_id": "..."}`.
- `POST /network/restore`: `{"run_id": "..."}`.

An old run ID is rejected. **Isolate leader** additionally sends `expected_term`
and checks that the selected node still reports leadership in that term. This
is an observation check, not an atomic guarantee about all cluster roles.

The event history records `network.partition_created`, `network.message_blocked`
and `network.restored`. Blocked arrows are red and labelled **blocked**. The first
block per direction and phase is important; repeated blocks remain in detailed
history. Ordinary timeouts are still shown as uncertain, not proven drops.

## Watching recovery

The status strip above the live nodes explains what the monitor can currently see:

- **Waiting for majority**: the configured blocked links or stopped processes prevent any coordinator from reaching a majority. New assignments and completions cannot commit.
- **Waiting for leader communication**: a majority may be possible, but no observed leader has recent successful replication acknowledgements from enough peers.
- **Synchronizing after recovery**: a leader has fresh majority contact after Restore network, while one or more coordinator snapshots still trail its committed position or report another term/leader.
- **Recovery observed**: the first catch-up has been observed and timed. Ordinary lag from later writes does not restart this display. This is monitoring information; requests still go through normal Raft commitment checks.

After **Restore network**, four measurements appear:

| Measurement | What I observed |
| --- | --- |
| Majority contact | The leader received fresh replication acknowledgements after restoration, counting itself toward the majority. |
| New commit | Its committed position advanced beyond the largest position observed before restoration. This can be a synchronization command. |
| Next tile completed | The same job has an additional committed and applied tile completion. This measures useful rendering progress separately from generic commits. |
| Replicas caught up | Every coordinator snapshot agrees on the term, leader and job, and has committed and applied at least the leader's observed committed position. |

These are elapsed seconds from restoration to the monitor's first observation, not exact election durations or fixed performance guarantees. A new election is not always necessary. Snapshot polling, a paused/hidden dashboard and demo pacing affect the measurements. The monitor compares positions; the automated test also compares actual saved log entries and image pixels. An unavailable observation remains **Not observed yet**. A finished job shows **No unfinished job** for tile recovery.

Recent contact means an accepted replication acknowledgement in the current term within three heartbeat intervals. Blocked links never count, even if an old acknowledgement is recent. After restoration, the monitor also requires acknowledgements newer than that restoration. This diagnostic data is in memory only and does not change Raft voting, commitment or persistence rules.

The latest restoration measurements stay available during this run. Another network change clears their display; another Restore network starts new measurements. Observed milestones are saved as `network.recovery_observed` events, so the history retains previous measurements.

`dashboard/recovery.py` handles observation and measurement, `dashboard/static/recovery.js` displays it, and the control route starts measurement when links are restored. Monitoring does not append Raft commands.

## Checks

```powershell
.\.venv\Scripts\python.exe -m Tests.test_network_faults
.\.venv\Scripts\python.exe -m Tests.test_network_partition
.\.venv\Scripts\python.exe -m Tests.test_total_partition
.\.venv\Scripts\python.exe -m Tests.test_recovery_monitor
node Tests/test_dashboard_ui.mjs
node Tests/test_recovery_ui.mjs
```

The real-process test checks leader isolation, minority refusal, majority
progress, preserved committed SQLite entries, replica catch-up, a repeated
completion and the final PNG. It also checks blocking a selected pair without
blocking the other links, follower isolation, and the total-partition endpoint.
Its printed leader observation time includes polling and test work;
it is not a precise election benchmark.

The total-partition test starts with one committed tile, another assigned tile and pending work. It blocks every coordinator pair while keeping their processes alive, verifies that no new requests are confirmed and no committed prefix changes, and checks that a worker retains and retries its result. After healing it verifies all tiles finish, committed logs agree, a duplicate completion is safe, and the PNG matches a local render. It uses temporary databases and separate ports, leaving the dashboard's active simulation untouched.

## Delay, loss and worker connections

Under **Failure controls → Network failures**, the **Delay, loss and worker connections** form lets me choose a node or worker, then one coordinator or **All coordinators**. Rules apply in both directions. Applying a rule replaces the settings for those connections only; other connections keep their rules. Zero values with Block unchecked clear the selected connections.

- **Delay each way (ms)**: 0–10,000 ms of fixed added latency before an outgoing message and before its HTTP reply is accepted. For example, 100 ms adds at least 200 ms to a plain request/reply exchange. Raft acknowledgements are separate HTTP requests, so their delays also contribute. These waits run in transport threads or worker processes, not the coordinator event loop.
- **Request loss (%)**: independently drop this percentage of outgoing requests before HTTP transmission.
- **Response loss (%)**: independently drop this percentage of Raft `RequestVoteResult` and `AppendEntriesResult` messages before sending, and HTTP replies after the receiver may have processed the request. The two are distinct messages, not two samples for the same response. HTTP success alone does not count as a Raft acknowledgement.
- **Block connection**: disconnect a worker from one or all coordinators, or block the selected coordinator links. A blocked link takes precedence over delay and loss settings.

I can try `worker_1 → All coordinators → Block connection`. The worker remains alive but cannot request work or report its result. A running assignment can expire and be reassigned through Raft. After restoration, retries may succeed or return an explicit stale-attempt rejection. A rejected stale result does not delete the task or the newer result.

For a lost completion reply, the coordinator can already have committed the result. The worker keeps that result and retries the same task and attempt. The coordinator acknowledges a previously accepted completion without committing it twice.

Injected delays consume the caller's timeout budget. An outgoing delay that exhausts it prevents transmission; a timeout after transmission leaves the outcome uncertain. This application-level simulation reports an injected drop as a connection failure; it does not wait for a TCP packet timeout. Existing HTTP connect/read timeouts still apply. Changing a delay to zero or restoring the network releases pending injected waits within approximately 50 ms; it cannot cancel an HTTP operation already being processed.

Every loss decision is independent, not a promise that exactly 20 of each 100 messages will be lost. Slow demo pacing remains separate: it scales teaching timers, while these fault settings use the exact milliseconds entered. Large delays and losses can prevent progress until I restore communication.

Rules and individual injected failures appear in event history as `network.rules_changed`, `network.message_delayed`, `network.message_dropped` and `network.message_blocked`. Repeats stay in detailed history, while the first event for a link/phase/revision appears in Key events. Recent traffic distinguishes **Delayed**, **Dropped**, and **Reply uncertain**. Restore clears every worker and coordinator rule and starts the existing recovery observations.

The form calls `POST /network/configure` with `run_id`, `source`, `target` (`all` or a coordinator ID), `delay_ms`, `request_loss_percent`, `response_loss_percent`, and `blocked`. Stale simulation IDs and invalid values are rejected. Rules apply to instrumented application traffic; monitoring and arbitrary external clients do not receive artificial delay/loss. Incoming worker task requests still enforce blocked links by worker ID.

```powershell
.\.venv\Scripts\python.exe -m Tests.test_network_impairments
.\.venv\Scripts\python.exe -m Tests.test_network_worker_recovery
node Tests/test_traffic_events.mjs
```

The new real-process test loses completion replies, restores and confirms the same result, disconnects a live worker until its task expires, and finishes with another worker under delay and random loss. It checks stale-result rejection, one committed completion per tile, equal committed logs and the PNG pixels. Tests use temporary databases and separate ports.

The next extension is a combined chaos demo with repeatable schedules and separate election and useful-work recovery measurements.
