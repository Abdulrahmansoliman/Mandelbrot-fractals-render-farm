# Mandelbrot Fractals Render Farm

## What am I doing?

I am building a system that uses several worker processes to draw one
Mandelbrot image. I split the image into small rectangles called **tiles**.
Each worker calculates some tiles, then I put the results together into one image.

The main goal is to learn how to share work between workers and recover when
something fails. For example, if one worker stops halfway through, another
worker should finish its missing tiles. I should not need to start the whole
image again.

The project now has networked workers, three coordinators using Raft, saved
state in SQLite, and a dashboard. I can stop processes or interrupt their
communication while the image is being drawn and see what happens.

[Open the deployed dashboard](https://mandelbrot-soliman.swedencentral.cloudapp.azure.com/)
(shared login required).

## What is a Mandelbrot image?

For each pixel, I choose a complex number `c` based on its position. I start
with `z = 0` and repeat this equation:

```text
z = z*z + c
```

If `abs(z)` becomes greater than `2`, I stop and use the number of iterations
to choose a color. If it does not escape within my iteration limit, I color
that pixel black. This gives me a picture like this:

![Example Mandelbrot image with a black shape and colored edges](docs/images/mandelbrot-example.png)

*This is a reference render. The dashboard builds its image from the results
returned by the workers.*

Mandelbrot works well for this project because each pixel can be calculated
independently. Workers can calculate different parts of the same image without
waiting for each other's results. Larger images and higher iteration limits
give them more work to share.

## What does the user choose?

The user chooses the image size, the area to draw, the iteration limit, and
how many workers to run. Here is an example of the image settings:

```json
{
  "width": 800,
  "height": 600,
  "real_min": -2.0,
  "real_max": 1.0,
  "imag_min": -1.125,
  "imag_max": 1.125,
  "max_iterations": 100,
  "tile_size": 100
}
```

| Input | What it means |
| --- | --- |
| `width`, `height` | I want an image that is 800 pixels wide and 600 pixels high. |
| `real_min`, `real_max` | The left and right edges of the area I want to draw. |
| `imag_min`, `imag_max` | The bottom and top edges. Changing these bounds lets me zoom in. |
| `max_iterations` | I repeat the equation at most 100 times for each pixel. A higher limit takes more work. |
| `tile_size` | I split the image into tiles of up to 100 x 100 pixels. |

These settings give **48 tiles**: eight across and six down. If the image size
does not divide evenly, the tiles at the edges are smaller. The deployed demo
has lower image limits because it runs on a small VM.

## How does a tile become part of the image?

1. **Create the job.** The coordinator checks the settings. In Raft mode, job
   creation is committed before the coordinators create their local tasks.
2. **Split the image.** Each tile gets an ID and pixel bounds. It starts as
   `PENDING`, which means no worker is currently assigned to it.
3. **Assign a tile.** A worker asks for work. The leader chooses a pending tile
   and records an assignment through Raft. Once that assignment is committed,
   it becomes `RUNNING` and the leader sends it to the worker.
4. **Calculate the pixels.** The worker uses the job settings and the tile's
   position in the full image. It returns a grid of iteration counts.
5. **Accept the result.** The leader checks the worker, attempt, and result.
   It replicates and commits the completion before confirming success to the
   worker. The task becomes `COMPLETED`.
6. **Build the image.** The assembler converts accepted counts into colors and
   places each tile in its correct position. The dashboard shows progress tile
   by tile, and the complete image can be downloaded as a PNG.

For example, the first tile from the settings above is:

```json
{
  "task_id": 0,
  "row_start": 0,
  "row_end": 100,
  "col_start": 0,
  "col_end": 100
}
```

This means rows 0-99 and columns 0-99: the top-left 100 x 100 pixels.
The end values are excluded, so neighboring tiles do not overlap. The worker
also needs the shared job settings; the tile only describes its part of the image.

## Why three coordinators and Raft?

With only one coordinator, workers depend on that process to receive tasks and
submit results. If it crashes, there is no replacement ready to take over.

In Raft mode, one of the three coordinators is the **leader**. The other two
are **followers**. The leader handles changes, but those changes must be
replicated and committed before it confirms them to a worker.

Each coordinator has its own log in SQLite and its own task queue in memory.
There is no separate queue server. The log stores commands such as creating a
job, assigning a task, accepting a result, and expiring an assignment.

**Saving, committing, and applying are different steps:**

- **Save:** write the entry to the local log. This alone does not mean the
  cluster has agreed to keep it.
- **Commit:** Raft establishes that the entry is part of the agreed history.
  A new entry from the current leader's term needs a majority: two of the three
  coordinators, including the leader itself.
- **Apply:** execute that committed command on the local queue. For example,
  an assignment changes a task from `PENDING` to `RUNNING`.

Followers apply the same commands when they learn which entries are committed.
Their queues may briefly lag behind, but applying the same history gives them
the same task state. After a restart, a coordinator rebuilds its queue from its
committed log instead of starting with an empty job.

## What happens when something fails?

### A worker stops

Its task does not disappear. The assignment has a deadline. When it expires,
the leader proposes an expiration through Raft. Once committed, the task can
be assigned again with a new attempt number.

If the old worker returns later, its obsolete attempt cannot overwrite the
new assignment. If a task exhausts its allowed attempts, it becomes `FAILED`.
That failed-task list serves as the **dead-letter queue**. I can inspect it
and request a retry from the dashboard; in Raft mode, that retry is committed too.

### The leader stops

The remaining coordinators can elect a new leader. Workers try coordinators
again while leadership changes. When the old leader restarts, it catches up
with the current leader's log.

Committed work survives this leader failure. An entry that was only written
locally and never committed may be replaced. That is why the leader waits for
commitment before reporting success.

### The result was accepted, but the reply was lost

The worker cannot tell whether its result was accepted, so it sends it again.
An identical completion for the same accepted attempt returns success again
without completing the task twice. A conflicting result is rejected.

This is **idempotency**: repeating the request has the same effect on task
state. It does not mean the network delivers every message exactly once, or
that a tile can never be calculated twice.

### The network is partitioned

If one coordinator is isolated, the two connected coordinators can continue.
The isolated coordinator cannot commit new work on its own, even if it still
believes it is the leader.

If all three are isolated, new commits stop. Raft cannot repair the network.
After communication is restored, the nodes can establish leadership, catch up,
and continue the work.

## What can I see and change in the dashboard?

I can watch the coordinators, workers, message activity, and image progress
next to each other. Each coordinator shows its role, log and commit lengths,
and local task counts.

During a run, I can kill or restart a worker or coordinator, isolate the leader,
block a selected link, or create a total partition. I can also add delays,
drop requests or replies, and disconnect workers from coordinators. These
network faults are simulated in the communication code while processes stay alive.

Actions can be scheduled before the run or triggered manually. Slow demo mode
makes the activity easier to follow. Pause suspends the actual simulation
processes, not just the display.

The history records detailed events. The summary focuses on major changes,
and the graphs show rendering progress and recovery. There is also a comparison
runner for the single-coordinator and Raft versions using the same workload.
The single-coordinator version has no replicated backup and loses its in-memory
queue when that coordinator restarts.

## What have I tested?

The tests cover the renderer and tile boundaries, task assignments and retries,
duplicate completions, SQLite recovery, Raft elections and replication, and
image assembly. Integration tests also run real processes, interrupt them,
and check whether rendering and recovery complete.

The tests are in [Tests](Tests). They include cases where a completion reply is
lost, a leader crashes, a restarted coordinator catches up, and a partition
is healed. Passing these tests checks those scenarios; it does not prove that
every possible failure sequence is handled.

## What are the limits?

The deployed version runs separate processes on **one Azure VM**. This lets me
demonstrate process failures and recovery, but losing that VM would stop all
three coordinators. It is not a deployment across three independent machines.

Tile results are stored in the replicated log. That makes it possible to
recover the image, but large images make the log expensive. Log compaction is
not implemented, and the deployed VM has only 1 GB of RAM.

Splitting the image and assembling results resembles a map/reduce workflow,
but this is not a general MapReduce implementation.

I also tried separate Docker containers for the coordinators. The deployed
version now uses processes after slow control operations on the small VM.
The [Docker version](https://github.com/Abdulrahmansoliman/Mandelbrot-fractals-render-farm/tree/docker-azure-2026-12-11)
is preserved, and Docker remains an optional runtime.

## More details

- [Dashboard controls](docs/DASHBOARD.md), [network failures](docs/NETWORK_FAILURES.md), and [scheduled chaos](docs/CHAOS_PLAN.md).
- [Statistics and comparisons](docs/STATISTICS.md) and [event recording](docs/EVENTS.md).
- [Azure deployment](docs/AZURE.md) and [optional Docker mode](docs/DOCKER.md).
- [Early architecture diagrams](docs/diagrams). These show the original design;
  some details, such as lease renewal, were planned but are not implemented.
