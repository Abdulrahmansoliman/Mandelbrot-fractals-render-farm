# Project plan

## What I want to finish

I want to submit a Mandelbrot rendering job, watch several workers complete its
tiles, and see the system recover when workers, coordinators, or network links
fail. The main focus is the distributed system. The image is the workload that
helps me demonstrate it.

For my one-to-two-day target, I will prioritize a complete demo using the single
coordinator and Raft modes. VSR and gossip are later extensions, after this demo
works. This is the order of work, not a promise that every extension fits that
deadline.

## Where I am now

- [x] Calculate Mandelbrot pixels and render individual tiles.
- [x] Split a job into tiles and track tasks in an in-memory queue.
- [x] Run workers against a single coordinator over HTTP.
- [x] Kill and restart workers, with task timeout recovery.
- [x] Implement the core Raft election, replication, commitment, and SQLite storage.
- [x] Test standalone Raft leader failure, replacement, and restarted-node catch-up.

Raft now creates jobs, assigns tasks, accepts results and recovers expired tasks.
Every node rebuilds its queue from committed SQLite history. Workers find the
leader and retry uncertain requests without recalculating the result. A test
covers a lost completion reply, worker and leader crashes, and restart recovery.
One launcher now starts either mode with workers and independent kill/restart
controls. Full image output and structured event recording now work. The live
dashboard, coordinator partitions, message delay/loss and worker-link failures now work.
The chaos planner schedules failures. The comparison screen measures single
coordinator and Raft runs, including worker/coordinator crashes, and saves summaries.

## 1. Connect Raft to the task queue

- [x] Add a `RaftCoordinator` alongside `SingleCoordinator`.
- [x] Implement `CREATE_JOB` and `ASSIGN_TASK` commands.
- [x] Implement `COMPLETE_TASK` and `EXPIRE_TASK` commands.
- [x] Apply committed job and assignment commands in order on every coordinator.
- [x] Return successful assignments only after commitment and application.
- [x] Return completion acknowledgments only after commitment and application.
- [x] Rebuild jobs and assignments from the committed history after a restart.
- [x] Establish the committed state before serving task requests with `SYNC_QUEUE`.

I will have one logical durable queue with a local copy on each coordinator.
The leader proposes changes; followers apply the same committed changes.
Followers must not independently expire tasks using their own clocks. This
follows Raft's [replicated state machine model](https://raft.github.io/raft.pdf).

Example: the leader commits "assign task 5 to worker 2" before sending that
assignment to worker 2.

**Finished when:** queue replicas agree after catching up, and restarting a
coordinator restores its committed jobs, assignments, attempts, and results.

## 2. Make workers survive a leader change

- [x] Give workers the coordinator addresses and a way to find the current leader.
- [x] Retry communication failures without terminating the worker loop.
- [x] Keep request identities so a retried request can return its previous outcome.
- [x] Acknowledge a repeated accepted completion safely, without applying it twice.
- [x] Reject results from obsolete task attempts.
- [x] Define how task deadlines work after a leader change.
- [x] Use authoritative job status before deciding that a worker should exit.

**Finished when:** I can kill the leader during rendering and the workers continue
through the replacement leader without restarting the job. A lost completion
response does not lose the accepted result or create another completion.

## 3. Create one launcher and independent failure controls

- [x] Start either one baseline coordinator or three Raft coordinators.
- [x] Start a configurable number of worker processes.
- [x] Kill and restart individual workers and coordinators.
- [x] Keep the launcher and surviving nodes running when one coordinator dies.
  The control API reports process status and restarts a stopped node on request.
- [x] Preserve each Raft coordinator's own database when restarting it.
- [x] Keep worker lifecycle control independent of the current Raft leader.

**Finished when:** one startup command launches the selected mode, and stopping
one node does not automatically stop the rest of the experiment.

## 4. Finish job submission and image assembly

- [x] Accept and validate job settings through the API.
- [x] Add a job form to the dashboard.
- [x] Configure worker count, start a new isolated simulation, stop it, or restart saved work.
- [x] Limit the cluster to one job and identify its committed creation entry in events.
- [ ] Support multiple jobs with identities in task/result APIs.
- [x] Assemble accepted tile results into their correct image positions.
- [x] Convert iteration counts into colors and provide a PNG for download.
- [x] Report completed, still-running and failed job outcomes through the API.
- [x] Rebuild the final image from committed results after leader recovery.

For the first version, I will use small jobs and replicate the tile results in
the log. I can move large results to separate durable storage later.

**Finished when:** a submitted job produces a complete PNG with no missing or
misplaced tiles, including after a worker or leader failure.

## 5. Record events for visualization and statistics

- [x] Record message sends, receives, HTTP outcomes and timeouts.
- [x] Record configured coordinator partitions, blocked messages and network restoration.
- [x] Record injected drops and delays, including the affected link and request/reply phase.
- [x] Record elections, leader changes, node stops and node restarts.
- [x] Record task assignments, retries, accepted completions and job completion.
- [x] Include timestamps, sender, receiver, message type, term and task ID where relevant.
- [x] Give events enough identifiers to connect a send with its response or failure.
- [x] Keep HTTP success, replication acknowledgment and commitment distinct.
- [x] Save launch configuration, submitted job settings and rotating event files.
- [x] Expose incremental event pages for the dashboard and mark restored queue history.

The event files are a bounded diagnostic trace, separate from Raft recovery
storage. Forced kills can lose their buffered tail. See [the event guide](EVENTS.md)
for fields, API use, collection limits and measurement rules.

**Finished when:** I can explain a failure and its recovery from recorded events,
including successful communication that is currently silent in the terminal.

## 6. Build the live dashboard

- [x] Show coordinators, their roles, terms, log lengths, and committed lengths.
- [x] Show workers and their current assignments.
- [x] Draw message arrows from actual recorded events.
- [x] Show pending, running, completed, and failed task counts.
- [x] Add controls to submit jobs, kill nodes, and restart nodes.
- [x] Show an event timeline, rendering progress, and the final image.
- [x] Display accepted tiles progressively, with an expandable image preview.

**Finished when:** someone watching the dashboard can see what failed, which node
took over, and when useful work resumed without reading terminal output.

## 7. Build repeatable chaos experiments

- [x] Add a pre-start chaos planner with timed process/network actions, cancellation and recorded outcomes. See [the planner](CHAOS_PLAN.md).
- [ ] Kill a busy worker and verify task reassignment.
- [ ] Kill the current leader while work is running.
- [x] Delay and drop real protocol messages, including responses.
- [x] Block worker links, expire a disconnected worker's assignment, reject its obsolete result, and recover after restoration.
- [x] Partition three coordinators into groups of one and two, including a case
  where the old leader is isolated.
- [x] Heal the partition and verify committed log catch-up.
- [x] Test a total partition: no new commitment until communication returns.
- [x] Restart stopped nodes without clearing their databases in the process recovery tests.
- [ ] Lose a completion acknowledgment, change leaders, and retry the completion.
- [ ] Combine failures in a scripted demo with recorded timing and random seeds.

I will check that committed work survives, stale results are rejected, and an
isolated minority cannot confirm new queue changes. The majority can continue
when it can elect a leader and communicate with available workers. Workers may
finish existing computations while commitment is unavailable.

**Finished when:** the tests check recovery and correctness automatically, and the
dashboard shows the same failures occurring in the actual processes and messages.

## 8. Generate benchmark results

- [x] Compare `SingleCoordinator` and Raft using the same workload, worker count,
  and progress-triggered worker/coordinator failure scenario.
- [x] Measure completion time and throughput in tiles per second.
- [x] Measure successful election rounds separately from the time until another
  accepted tile is observed after a failure.
- [x] Count recorded task retries and repeated computations; audit accepted results.
- [x] Check saved committed prefixes and result hashes at recovery/final checkpoints.
- [x] Add delay, dropped requests/replies, worker disconnection and Raft partition/healing benchmarks.
- [x] Check that all Raft replicas catch up to the final result manifest and committed prefix.
- [ ] Extend correctness checks beyond those checkpoints.
- [ ] Add memory usage and network traffic after the core measurements work.
- [x] Repeat experiments and show individual trials, failed runs and unavailable metrics.
- [x] Save results, display a comparison table and export JSON.
- [x] Add throughput-over-time charts with failure, election, restoration and recovery markers.

See [statistics and summaries](STATISTICS.md) for precise timing definitions and
the limits of checkpoint checks. The summary keeps main events separate from
routine communication in full history.

The chart marks failure, election and recovery events. I distinguish repeated
computation from accepting a task completion twice. The single-coordinator
baseline may stop making progress after its coordinator fails; that is a result
to report, not a run to hide.

**Finished when:** the comparison is generated from real measurements with clear
definitions of recovery time and success.

## 9. Package, deploy, and prepare the demonstration

- [ ] Package coordinators, workers, and the dashboard with configurable addresses.
- [ ] Keep separate persistent storage for each coordinator.
- [ ] Add a reproducible startup configuration and a chaos-demo command.
- [ ] Run the failure and recovery checks in the deployed environment.
- [ ] Update the README and diagrams to match what is actually implemented.
- [ ] Document setup, startup, test commands, expected behavior, and limitations.
- [ ] Keep destructive demo controls restricted to the intended demo environment.

Docker Compose is an option for a reproducible deployment on one host. It can
define and start multiple services together. A single-host deployment demonstrates
process and simulated network failures; separate machines would be needed to
demonstrate surviving the loss of an entire host. See the
[Docker Compose documentation](https://docs.docker.com/compose/intro/features-uses/).

**Finished when:** another person can start the system, submit a job, run the chaos
demo, and inspect the resulting image and measurements using the documented steps.

## Later: add the other protocol modes

- [ ] Implement Viewstamped Replication and test its replication and view changes.
- [ ] Define the task ownership, duplicate-work, and merge rules for a gossip mode.
- [ ] Implement gossip with an appropriate convergent state representation.
- [ ] Test convergence after partitions heal.
- [ ] Reuse the renderer, event format, dashboard, fault controls, and benchmark runner.
- [ ] Compare each mode against its stated guarantees, not execution time alone.

These are additional protocol implementations. Gossip is not a direct replacement
for Raft's strongly consistent task queue, so its assignment and reconciliation
rules need an explicit design.

## My next coding task

Continue with **step 7: a combined, repeatable chaos demonstration**.
The first live dashboard is implemented; see [the dashboard guide](DASHBOARD.md).
Network faults are connected to the controls and event history; see [network failures](NETWORK_FAILURES.md).
