import {setupWorkspace, showWorkspaceNotice} from './workspace.js?v=workspace-25';
import {byId, getJSON, post, request} from './api.js';
import {ClusterView} from './cluster.js?v=idempotency-26';
import {Timeline} from './timeline.js';
import {TilePreview} from './preview.js?v=message-lanes-5';
import {SimulationControls} from './simulation.js?v=workspace-25';
import {ElectionTrail} from './election.js?v=demo-pace-8';
import {HistoryView} from './history.js';
import {NetworkControls} from './network.js?v=workspace-25';
import {RecoveryView} from './recovery.js?v=network-recovery-9';
import {SummaryView, ComparisonView} from './statistics.js?v=simple-graphs-22';
import {SimulationCharts} from './simulation_charts.js?v=simple-graphs-22';

setupWorkspace();
const timeline = new Timeline();
const election = new ElectionTrail();
const cluster = new ClusterView(id => timeline.selectActor(id), retryFailedTask, resendCompletion);
const preview = new TilePreview(id => timeline.selectTask(id));
let state = null;
let cursor = 0;
let runId = null;
let paused = false;
let lastUpdated = null;
const simulation = new SimulationControls(notice, resumeLive);
const history = new HistoryView(() => simulation.info?.simulation_id);
const summary = new SummaryView(simulation, history);
const comparison = new ComparisonView(simulation, summary, notice);
const network = new NetworkControls(simulation, notice, resumeLive);
const recovery = new RecoveryView();
const simulationCharts = new SimulationCharts();

function notice(message, error = false) {
  showWorkspaceNotice(message, error);
  byId('notice').hidden = false;
  byId('notice').classList.toggle('error', error);
  byId('notice').textContent = message;
}

async function action(button, operation) {
  if (button.dataset.busy) return;
  button.dataset.busy = 'true';
  button.disabled = true;
  const label = button.textContent;
  button.textContent = 'Working…';
  try { await operation(); }
  catch (error) { notice(error.message, true); }
  finally {
    delete button.dataset.busy;
    button.textContent = label;
    button.disabled = false;
  }
}

async function control(button, kind, id, operation) {
  if (simulation.isChanging || simulation.info?.phase === 'paused') return;
  await action(button, async () => {
    const result = await post(`/${kind}/${encodeURIComponent(id)}/${operation}`);
    const changed = result[operation === 'kill' ? 'killed' : 'restarted'];
    resumeLive();
    notice(changed ? `${id} ${operation === 'kill' ? 'stopped' : 'restarted'}. Watch the cluster recover.`
      : `${id} was already ${operation === 'kill' ? 'stopped' : 'running'}.`);
  });
}

byId('cluster-stage').addEventListener('click', event => {
  const button = event.target.closest('button[data-action]');
  if (button) control(button, button.dataset.kind, button.dataset.id, button.dataset.action);
});

byId('kill-leader').addEventListener('click', () => {
  if (state?.leader_id) control(byId('kill-leader'), 'nodes', state.leader_id, 'kill');
});

function setPaused(value) {
  paused = value;
  byId('pause').textContent = paused ? 'Resume live view' : 'Pause live view';
  byId('pause').setAttribute('aria-pressed', String(paused));
  byId('paused-banner').hidden = !paused;
  byId('connection').textContent = paused ? 'Live view paused' : 'Refreshing...';
  cluster.setTrafficPaused(paused || simulation.info?.phase === 'paused');
}

function resumeLive() { setPaused(false); }
byId('pause').addEventListener('click', () => setPaused(!paused));
byId('resume-live').addEventListener('click', resumeLive);

byId('download').addEventListener('click', () => action(byId('download'), async () => {
  const response = await request('/dashboard/image?download=true');
  const url = URL.createObjectURL(await response.blob());
  const link = document.createElement('a');
  link.href = url;
  link.download = 'mandelbrot.png';
  link.click();
  setTimeout(() => URL.revokeObjectURL(url), 1000);
  notice('The completed PNG is ready to download.');
}));

function adoptRun(nextRunId) {
  if (!nextRunId || nextRunId === runId) return;
  if (runId) {
    cursor = 0;
    timeline.reset();
    election.reset();
    cluster.resetTraffic();
    cluster.selected = null;
    preview.reset();
  }
  runId = nextRunId;
}

async function resendCompletion(operation) {
  if (simulation.isChanging || simulation.info?.phase !== 'running'
      || simulation.info.run_id !== operation.run_id) {
    throw new Error('The simulation changed or is not running.');
  }
  const result = await post(`/dashboard/tasks/${operation.task_id}/resend-completion`, {
    run_id: operation.run_id, job_id: operation.job_id, attempt: operation.attempt,
  });
  if (simulation.info?.run_id !== operation.run_id) return '';
  if (!result.accepted || result.status !== 'already_completed' || !result.task_unchanged) {
    throw new Error('Duplicate handling was not confirmed. Check the task and event history.');
  }
  return `Task ${operation.task_id}: duplicate recognized. Result and task state unchanged; no second completion was applied.`;
}

async function retryFailedTask(operation) {
  if (simulation.isChanging || simulation.info?.phase !== 'running'
      || simulation.info.run_id !== operation.run_id) {
    throw new Error('The simulation changed or is not running.');
  }
  const result = await post(`/dashboard/tasks/${operation.task_id}/retry`, {
    run_id: operation.run_id, job_id: operation.job_id, attempt: operation.attempt,
  });
  if (simulation.info?.run_id !== operation.run_id) return '';
  resumeLive();
  return `Task ${operation.task_id}: ${result.status === 'already_requeued' ? 'this retry was already accepted' : 'retry accepted'}. `
    + `Attempt limit is now ${result.attempt_limit}; earlier attempt numbers stay unchanged. `
    + 'Watch the live queue update. Restart a stopped worker if none remain running.';
}

async function refreshState() {
  const requestedRun = runId;
  const next = await getJSON('/dashboard/state');
  if (paused || document.hidden || requestedRun !== runId || next.run_id !== runId) return;
  next.simulation_phase = simulation.info?.phase;
  next.controls_disabled = simulation.isChanging || simulation.info?.phase === 'paused';
  state = next;
  network.update(next);
  recovery.update(next);
  lastUpdated = new Date();
  byId('connection').textContent = `Updated ${lastUpdated.toLocaleTimeString()}`;
  byId('mode').textContent = next.mode === 'raft' ? 'Raft' : 'Single coordinator';
  byId('cluster-stage').classList.remove('is-stale');
  timeline.setActors([...next.nodes.map(node => node.node_id), ...Object.keys(next.workers)]);
  cluster.render(next);
  preview.update(next);
  if (simulation.info?.phase === 'paused') byId('download').disabled = true;
  const counts = next.preview?.counts;
  byId('finished-history').hidden = !counts || counts.PENDING + counts.RUNNING > 0
    || counts.COMPLETED + counts.FAILED === 0;
  byId('finished-summary').hidden = byId('finished-history').hidden;
  simulationCharts.update(simulation.info, next);

}

async function refreshEvents() {
  const requestedRun = runId;
  for (let pageNumber = 0; pageNumber < 4; pageNumber++) {
    const page = await getJSON(`/events?after=${cursor}&limit=500`);
    if (paused || document.hidden || requestedRun !== runId || page.run_id !== runId) return;
    cursor = page.next_cursor;
    timeline.add(page.events);
    election.add(page.events);
    cluster.recordEvents(page.events);
    byId('event-gap').hidden = !page.gap && !timeline.events.some(event => event.event_type === 'recording.gap');
    if (!page.has_more) break;
  }
}

async function poll() {
  try {
    await simulation.refresh();
    adoptRun(simulation.info.run_id);
    if (state?.run_id !== simulation.info.run_id) simulationCharts.update(simulation.info, null);
    cluster.setPace(simulation.info.settings.speed_factor || 1);
    cluster.setTrafficPaused(paused || simulation.info.phase === 'paused');
  }
  catch (error) {
    simulation.info = null;
    byId('simulation-status').textContent = 'Dashboard server unavailable. Run python main.py to reconnect.';
    byId('submit-job').disabled = true;
    byId('start-simulation').disabled = true;
    byId('pause-simulation').disabled = true;
    byId('restart-simulation').disabled = true;
    byId('stop-simulation').disabled = true;
    byId('plan-chaos').disabled = true;
    byId('cancel-chaos').disabled = true;
  }
  network.render();
  if (simulation.isChanging) {
    byId('connection').textContent = 'Watching startup...';
    byId('kill-leader').disabled = true;
    for (const button of byId('cluster-stage').querySelectorAll('button[data-action]')) button.disabled = true;
  }
  if (runId && !paused && !document.hidden) {
    try {
      await refreshState();
      if (!paused && !document.hidden && simulation.info?.phase !== 'paused') preview.loadTiles();
    } catch (error) {
      byId('connection').textContent = `Live data unavailable${lastUpdated ? ` · last update ${lastUpdated.toLocaleTimeString()}` : ''}`;
      byId('cluster-stage').classList.add('is-stale');
      byId('kill-leader').disabled = true;
      byId('download').disabled = true;
    }
  }
  setTimeout(poll, simulation.isChanging || (simulation.info?.settings.speed_factor || 1) > 1 ? 300 : 1000);
}

async function pollEvents() {
  if (runId && !paused && !document.hidden) {
    try {
      await refreshEvents();
      byId('event-gap').textContent = 'Some event history is unavailable. This timeline is a diagnostic trace; task counts come from node snapshots.';
    } catch (error) {
      byId('event-gap').hidden = false;
      byId('event-gap').textContent = 'The event feed is unavailable. Showing the last received events; retrying automatically.';
    }
  }
  setTimeout(pollEvents, 250);
}

poll();
pollEvents();
