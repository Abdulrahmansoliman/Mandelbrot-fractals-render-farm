# Dashboard design

The dashboard is a distributed-systems lab: the main view should explain what the
cluster is doing while showing the image it produces.

- Keep the cluster, message arrows, workers, and rendered image in the workspace.
- Put job configuration in **Configure run**. Keep **Live controls** directly
  above Compute and Output: **Network & failures** expands inline, leaving the
  simulation usable. Show the active fault count even when collapsed.
- Keep common failure actions in one row. Expand node/link controls and delay,
  loss, and worker settings separately. Use 44px controls and wrapping layouts.
- Use teal for primary actions, gold for the leader, and red for destructive
  controls. Followers share a neutral color; role labels also identify state.
- Keep history, summaries, graphs, and protocol comparisons in their own views.
- Use the dark navigation rail on desktop and a compact navigation bar on smaller
  screens. Stack the two workspace panels when they would otherwise be cramped.
- Preserve readable arrow labels and space between the coordinator and worker
  rows. Avoid decorative animation, glass effects, and color-only indicators.

`workspace.css` owns the dashboard shell and visual theme. `styles.css` retains
the component styles. `workspace.js` handles the setup dialog, inline control
toggle, and action feedback; it does not control simulation state.

The setup dialog closes when a run starts, allowing the first election to remain
visible. Opening settings, closing them, and pausing the display do not stop the
simulation. Dialogs use native keyboard focus containment and Escape behavior.

The dashboard's **Start new simulation** button submits the settings from
Configure run. **Pause simulation** suspends the local coordinator and worker
processes in memory; it becomes **Resume simulation**. Scheduled chaos keeps its
remaining delay. While paused, the dashboard labels its last observed snapshot
and disables process and network mutations. Stop and start-new remain available.

This is process suspension, not a virtual clock: real-time HTTP, election and
task deadlines can expire during the pause. Resume can therefore trigger normal
elections or retries. Reported elapsed performance times include pauses.
**Pause live view**, beside the arrow filter, only freezes the display.

Process suspension uses psutil. Install the updated requirements and restart
the dashboard server after updating; refreshing a browser cannot load new
backend routes into an already-running server.
