# Recording events

I use `EventRecorder` to explain what happened during a run. It records facts
from the existing code; it does not make scheduling or Raft decisions.

## The code

| File | Role |
| --- | --- |
| `events/recorder.py` | `EventRecorder`: builds events, prints useful messages and writes rotating JSONL files in a background thread. |
| `events/context.py` | Carries message IDs through HTTP requests and their replies. |
| `events/reader.py` | `EventReader`: reads new file content and supplies pages of events. |
| `cluster/manager.py` | Creates the run ID and records process starts, kills, observed exits and restarts. |
| `cluster/server.py` | Provides `GET /events?after=0&limit=100` on the controls server, normally port 8080. |

Each process gets its own recorder. Inside one coordinator process, its Raft
node, transport and task coordinator use the same recorder. They share the
format with the other processes, but do not share a Python object over the network.

The important call looks like this:

```python
self.events.record(
    "raft.ack_received",
    "node_2 confirmed saving 5 log entries.",
    sender="node_2",
    term=3,
    ack=5,
)
```

The recorder adds the timestamp, node ID, process ID and event ID automatically.
The caller supplies the meaning and relevant details. It adds the event to a
bounded memory queue; a writer thread handles file I/O. It does not await any
Raft acknowledgement or commit a Raft entry.

## Following one completion

1. The worker records that rendering finished, then sends its result.
2. Its `network.send_started` event has a new `message_id` and an `operation_id`.
3. The coordinator records `network.message_received` with that same message ID.
4. The leader records `raft.log_saved` only after SQLite saves the command.
5. Replication sends and follower receipts have matching message IDs. The follower
   saves the entries, then prepares its acknowledgement. The acknowledgement has
   its own message ID and a `reply_to` pointing at the replication request.
6. The leader receives acknowledgements. When a majority permits commitment,
   it saves the new committed length and records `raft.entries_committed`.
7. Its coordinator applies `COMPLETE_TASK` and records `queue.command_applied`.
8. The worker receives acceptance and records `task.completion_confirmed`.
9. Followers record their own commitment and application when they learn the
   leader's committed length. They may do this after the worker receives acceptance.

HTTP success alone is not proof of commitment. A timeout does not prove that the
receiver missed a message. The events keep those outcomes separate. An HTTP 503
is a response that can trigger a retry, not a confirmed network drop.

## Useful fields

| Field | Meaning |
| --- | --- |
| `run_id` | One launcher run. Node restarts keep it; restarting the whole launcher creates a new one. |
| `start_id`, `sequence` | One process's recorder instance and its local event order. Restarting creates a new `start_id`. |
| `event_id` | The start ID plus sequence, so events from different processes and restarts have different IDs. |
| `timestamp` | UTC time for display. |
| `monotonic_ns`, `duration_ms` | Local elapsed-time measurements, unaffected by changes to wall-clock time. |
| `message_id` | One HTTP attempt, shared by its send and receive events. |
| `reply_to` | The incoming request that caused an outgoing reply or forwarded request. |
| `operation_id` | One worker API operation, retained across its HTTP retries. |
| `term`, `log_index`, `log_start`, `log_end` | Raft term and log position. Ranges include `log_start` and exclude `log_end`. |
| `task_id`, `worker_id`, `attempt` | The assignment or result involved. |
| `job_id` | The committed creation entry's term and index. Replaying that job preserves its identity. |
| `replay` | True when a restarted node rebuilds its queue from old committed history. |

The IDs in HTTP headers are for tracing. Existing worker IDs and attempt numbers
still decide whether an assignment or completion retry is valid.

Periodic replication may carry several commands. I connect it to commands using
log ranges and terms, rather than assuming every send belongs to one worker request.

## Events I can use

| Area | Examples |
| --- | --- |
| Network | `network.send_started`, `network.message_received`, `network.http_succeeded`, `network.http_response`, `network.send_failed` |
| Elections | `raft.election_started`, `raft.vote_decided`, `raft.leader_elected`, `raft.leader_followed`, `raft.stepped_down` |
| Replication | `raft.log_saved`, `raft.ack_prepared`, `raft.ack_received`, `raft.prefix_rejected`, `raft.replication_retry`, `raft.entries_committed` |
| Queue | `queue.command_applied` with `CREATE_JOB`, `ASSIGN_TASK`, `COMPLETE_TASK` or `EXPIRE_TASK` |
| Worker | `task.assignment_received`, `task.render_started`, `task.render_finished`, `task.completion_confirmed`, `worker.retry_wait` |
| Completion | `task.completion_duplicate`, `task.completion_rejected`, `job.finished` |
| Processes | `process.spawned`, `process.ready`, `process.kill_requested`, `process.exit_observed`, `process.restart_requested`, `node.state_loaded` |

Job creation events include the actual job settings. Large pixel arrays, log
contents and replication suffixes are excluded from events. The single-coordinator
mode records queue changes with `protocol: single`; it does not claim Raft commitment.

`DEBUG` events are saved without printing every heartbeat. Important changes
print readable messages. Repeated link failures are summarized in the terminal;
their individual attempts remain in the files when recording keeps up.

## Reading without loading the entire history

The API returns `events`, `next_cursor`, `has_more`, `gap`, `oldest_cursor` and
`run_id`. Request the next page using the previous `next_cursor`. The maximum
page size is 500. A new run needs a fresh cursor starting at zero.

The reader remembers byte offsets, scans a bounded amount per call, and holds
the latest 5,000 collected events. It reads complete JSONL lines; a line still
being written is picked up on a later call. `has_more` means more data can be
collected or paged. If a reader falls behind retention, `gap` warns that history
is incomplete. The flag is conservative and can remain true for the run.

The cursor is collection order, not a global event order or Raft log position.
Files from different processes can arrive at different times. Use local sequence
numbers, message IDs and log positions to follow cause and effect. Wall clocks
on separate machines may disagree, so timestamps alone cannot prove ordering.

## Storage and measurement limits

`python main.py` writes to `data/events/<run_id>/`. Each process start writes
segments of about 2 MB each. All segments are kept by default for full history.
An explicit `max_files` option still enables limited retention for tests or other callers.
Old runs and restarted-process files remain available and need separate cleanup
for long experiments. `run.json` stores mode, node addresses, worker count,
task timeout, simulation ID, start time and configured job settings. The actual
Raft job creation is also recorded when its committed command is applied.

## Full simulation history

The dashboard's **Simulation history** button reads saved events, including those
older than the live timeline's memory limit. **View full history** also appears
when a job finishes. I can select an earlier simulation, filter events, move
through pages, and download the whole selected snapshot as text or JSONL.

`simulation_id` stays the same when restarting saved work. Each session still has
its own `run_id`. New simulations get a different simulation ID. Older run files
without this field appear as separate histories; already deleted segments cannot
be recovered.

`events/history.py` indexes the saved JSONL files in `data/events/history.sqlite`.
This is a disposable search index, separate from the Raft databases. It reads only
complete lines and keeps the browser to 200 events per page. Pagination uses a
fixed snapshot so newly arriving events cannot move rows between pages. Refresh
includes newer recorded events; downloads ignore the filters and use the same snapshot.
Events are sorted by recorded UTC time, which is not a guarantee of causal order.
Recording gaps and unreadable events are shown as warnings.

The history endpoints are `GET /dashboard/history`,
`GET /dashboard/history/{simulation_id}/events`, and
`GET /dashboard/history/{simulation_id}/export?format=txt` (or `jsonl`).
They work while nodes are stopped and do not send commands to Raft.

The recorder queues up to 2,048 events and never waits for space. Overload can
drop trace events; a later `recording.gap` reports the number when writing catches
up. An I/O error produces a warning and leaves the application running. Normal
shutdown tries to flush the buffer. A forced kill can lose pending or partial
records, and this loss cannot always be counted. These files are diagnostics;
Raft's SQLite database remains the recovery source.

Several replicas apply the same completion. For statistics, group by committed
entry identity or filter to leader applications, and exclude `replay: true`.
Do not count three replicas applying one completion as three completed tasks.
Repeated worker computation is a different metric from repeated acceptance.

The manager records when it requests a kill and when it observes an exit. An
external crash is observed on the next status/event poll or process control
operation; that timestamp is not necessarily the exact crash instant. Leader
election and the first useful committed completion are separate recovery measures.

This collector reads local files. Moving nodes to separate machines will need
event forwarding or another collection service. Network drop/delay injection
and automatic benchmark tables are later steps. The [live dashboard](DASHBOARD.md)
now reads these events and shows message activity and process controls.

To test this implementation:

```powershell
python -m Tests.test_events
python -m Tests.test_events_cluster
```

The cluster test uses fresh temporary databases and free ports. It checks send,
receive and ACK correlation, a leader crash, node and worker restarts, saved
state replay, command ordering and incremental event reads without adding Raft
commands.
