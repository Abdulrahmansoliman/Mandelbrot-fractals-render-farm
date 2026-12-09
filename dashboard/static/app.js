import {byId, getJSON, post, request} from './api.js';
import {ClusterView} from './cluster.js';
import {Timeline} from './timeline.js';
import {TilePreview} from './preview.js';
import {SimulationControls} from './simulation.js';
import {HistoryView} from './history.js';

const timeline = new Timeline();
const cluster = new ClusterView(id => timeline.selectActor(id));
const preview = new TilePreview(id => timeline.selectTask(id));
let state = null;
let cursor = 0;
let runId = null;
let paused = false;
let lastUpdated = null;
const simulation = new SimulationControls(notice, resumeLive);
const history = new HistoryView(() => simulation.info?.simulation_id);

function notice(message, error = false) {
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
  if (simulation.isChanging) return;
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
  if (paused) cluster.messages.clear();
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

async function refreshState() {
  const next = await getJSON('/dashboard/state');
  if (paused || document.hidden) return;
  if (runId && runId !== next.run_id) {
    cursor = 0;
    timeline.reset();
    cluster.messages.clear();
    cluster.selected = null;
    preview.reset();
  }
  runId = next.run_id;
  next.simulation_phase = simulation.info?.phase;
  state = next;
  lastUpdated = new Date();
  byId('connection').textContent = `Updated ${lastUpdated.toLocaleTimeString()}`;
  byId('mode').textContent = next.mode === 'raft' ? 'Raft' : 'Single coordinator';
  byId('cluster-stage').classList.remove('is-stale');
  timeline.setActors([...next.nodes.map(node => node.node_id), ...Object.keys(next.workers)]);
  cluster.render(next);
  preview.update(next);
  const counts = next.preview?.counts;
  byId('finished-history').hidden = !counts || counts.PENDING + counts.RUNNING > 0
    || counts.COMPLETED + counts.FAILED === 0;

}

async function refreshEvents() {
  for (let pageNumber = 0; pageNumber < 4; pageNumber++) {
    const page = await getJSON(`/events?after=${cursor}&limit=500`);
    if (paused || document.hidden) return;
    if (runId && page.run_id !== runId) { cursor = 0; return; }
    cursor = page.next_cursor;
    timeline.add(page.events);
    cluster.recordEvents(page.events);
    byId('event-gap').hidden = !page.gap && !timeline.events.some(event => event.event_type === 'recording.gap');
    if (!page.has_more) break;
  }
}

async function poll() {
  try { await simulation.refresh(); }
  catch (error) {
    byId('simulation-status').textContent = 'Dashboard server unavailable. Run python main.py to reconnect.';
    byId('submit-job').disabled = true;
    byId('restart-simulation').disabled = true;
    byId('stop-simulation').disabled = true;
  }
  if (simulation.isChanging) {
    byId('connection').textContent = 'Simulation is changing...';
    cluster.messages.clear();
    byId('cluster-stage').classList.add('is-stale');
    byId('kill-leader').disabled = true;
    for (const button of byId('cluster-stage').querySelectorAll('button[data-action]')) button.disabled = true;
  }
  if (!simulation.isChanging && !paused && !document.hidden) {
    const results = await Promise.allSettled([refreshState(), refreshEvents()]);
    if (results[0].status === 'rejected') {
      byId('connection').textContent = `Live data unavailable${lastUpdated ? ` · last update ${lastUpdated.toLocaleTimeString()}` : ''}`;
      byId('cluster-stage').classList.add('is-stale');
      byId('kill-leader').disabled = true;
      byId('download').disabled = true;
    }
    if (results[1].status === 'rejected') {
      byId('event-gap').hidden = false;
      byId('event-gap').textContent = 'The event feed is unavailable. Showing the last received events; retrying automatically.';
    } else {
      byId('event-gap').textContent = 'Some event history is unavailable. This timeline is a diagnostic trace; task counts come from node snapshots.';
    }
    if (results[0].status === 'fulfilled' && !paused && !document.hidden) preview.loadTiles();
  }
  setTimeout(poll, 1000);
}

poll();
