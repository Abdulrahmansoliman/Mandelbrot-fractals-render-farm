import assert from 'node:assert/strict';

const draws = [];
const context = {clearRect() {}, fillRect() {}, strokeRect() {}, drawImage(...args) { draws.push(args); }};
const elements = new Map();
function element(id) {
  if (!elements.has(id)) elements.set(id, {
    value: '', textContent: '', innerHTML: '', hidden: false, dataset: {}, style: {},
    firstChild: {textContent: ''}, options: [],
    addEventListener() {}, querySelectorAll() { return []; },
    replaceChildren(...options) { this.options = options; },
    append() {}, setAttribute() {}, getContext() { return context; },
    getBoundingClientRect() { return {left: 0, top: 0, width: 800, height: 600}; },
  });
  return elements.get(id);
}
globalThis.document = {getElementById: element};
globalThis.Option = class { constructor(text, value) { this.text = text; this.value = value; } };
globalThis.ResizeObserver = class { observe() {} };
globalThis.setInterval = () => 0;
globalThis.createImageBitmap = async () => ({close() {}});

const {Timeline} = await import('../dashboard/static/timeline.js');
const timeline = new Timeline();
element('event-kind').value = 'important';
timeline.add([{event_id: 'leader', cursor: 1, level: 'INFO', node_id: 'node_2',
  message: 'Leader elected <script>bad()</script>', event_type: 'raft.leader_elected', timestamp: new Date().toISOString()}]);
timeline.add(Array.from({length: 700}, (_, i) => ({event_id: `heartbeat-${i}`, cursor: i + 2,
  level: 'DEBUG', event_type: 'network.send_started', message: 'Heartbeat', timestamp: new Date().toISOString()})));
assert.match(element('event-list').innerHTML, /Leader elected/);
assert.doesNotMatch(element('event-list').innerHTML, /<script>/);
assert.equal(timeline.keyEvents.length, 1);
assert.equal(timeline.events.length, 500);
timeline.add([{event_id: 'leader', cursor: 1, level: 'INFO'}]);
assert.equal(timeline.keyEvents.length, 1);

const {TilePreview} = await import('../dashboard/static/preview.js');
const preview = new TilePreview(() => {});
const snapshot = {job_id: '1:0', job: {width: 4, height: 2}, counts: {PENDING: 0, RUNNING: 1, COMPLETED: 1, FAILED: 0},
  tasks: [{task_id: 0, status: 'RUNNING', row_start: 0, row_end: 2, col_start: 0, col_end: 2},
    {task_id: 1, status: 'COMPLETED', row_start: 0, row_end: 2, col_start: 2, col_end: 4}]};
const state = {run_id: 'run', preview: snapshot, preview_source: 'node_1', leader_id: 'node_1', mode: 'raft'};
preview.update(state);
const requests = [];
globalThis.fetch = async path => { requests.push(path); return new Response(new Blob(['tile'])); };
await preview.loadTiles();
await preview.loadTiles();
assert.equal(requests.length, 1, 'Fetch each completed tile once');
assert.match(requests[0], /tiles\/1/);
assert.equal(draws.length, 1);
preview.update({...state, preview: null, leader_id: null});
assert.equal(preview.painted.size, 1, 'Retain completed pixels when no node is reachable');
assert.match(element('preview-source').textContent, /Keeping previously observed pixels/);

let release;
preview.update(state);
globalThis.fetch = () => new Promise(resolve => { release = () => resolve(new Response(new Blob(['old tile']))); });
preview.painted.clear();
const pending = preview.loadTiles();
preview.update({...state, preview: {...snapshot, job_id: '2:0'}});
release();
await pending;
assert.equal(draws.length, 1, 'A response for an old job must not paint the new job');

const {ClusterView} = await import('../dashboard/static/cluster.js');
const cluster = new ClusterView(() => {});
cluster.cards.set('node_1', {dataset: {endpoint: 'node_1'}, getBoundingClientRect: () => ({left: 0, top: 60, bottom: 160, width: 100})});
cluster.cards.set('node_2', {dataset: {endpoint: 'node_2'}, getBoundingClientRect: () => ({left: 200, top: 60, bottom: 160, width: 100})});
cluster.recordEvents([
  {message_id: 'send', sender: 'node_1', receiver: 'node_2', message_type: 'AppendEntries', event_type: 'network.send_started', timestamp: new Date().toISOString()},
  {message_id: 'ack', sender: 'node_2', receiver: 'node_1', message_type: 'AppendEntriesResult', event_type: 'network.message_received', timestamp: new Date().toISOString()},
]);
assert.equal((element('traffic').innerHTML.match(/class="message"/g) || []).length, 1, 'Opposite directions must not overlap labels');
assert.match(element('traffic').innerHTML, /Log ACK/);
preview.reset();
assert.equal(preview.snapshot, null);
assert.equal(preview.painted.size, 0);
assert.equal(element('progress').value, 0);
assert.equal(element('preview-empty').hidden, false);
timeline.reset();
assert.equal(timeline.keyEvents.length, 0);
assert.equal(timeline.events.length, 0);

const {SimulationControls} = await import('../dashboard/static/simulation.js');
const fields = Object.fromEntries(['width', 'height', 'worker_count', 'task_timeout'].map(name => [name, element(name)]));
element('job-form').elements = fields;
const simulation = new SimulationControls(() => {}, () => {});
simulation.info = {run_id: 'first', phase: 'stopped', coordinator_count: 3,
  settings: {worker_count: 7, task_timeout: 30, job: {width: 800, height: 600}}};
simulation.render();
assert.equal(fields.worker_count.value, 7);
assert.equal(element('stop-simulation').disabled, true);
fields.worker_count.value = 12;
simulation.render();
assert.equal(fields.worker_count.value, 12, 'Polling must preserve settings being edited');
simulation.info.phase = 'electing';
simulation.render();
assert.equal(element('submit-job').textContent, 'Working…');
assert.equal(element('restart-simulation').disabled, true);
simulation.info.phase = 'running';
simulation.info.startup = {node_1: {state: 'starting', elapsed_seconds: 12.5}};
simulation.render();
assert.equal(simulation.isChanging, true);
assert.match(element('simulation-status').textContent, /node_1 \(12.5s\)/);
const {HistoryView} = await import('../dashboard/static/history.js');
element('history-filters').elements = [];
element('history-simulation').value = 'first';
const history = new HistoryView(() => 'first');
const historyPage = {snapshot: 6001, offset: 0, total: 6001, has_more: true, warnings: [],
  simulation: {sessions: ['one', 'two']},
  events: [{event_id: 'start', node_id: 'node_1', event_type: 'raft.leader_elected',
    message: '<script>bad()</script>', timestamp: '2026-01-01T10:00:00.001+00:00'}]};
globalThis.fetch = async () => new Response(JSON.stringify(historyPage));
await history.load(true);
assert.match(element('history-list').innerHTML, /&lt;script&gt;/);
assert.doesNotMatch(element('history-list').innerHTML, /<script>/);
assert.match(element('history-status').textContent, /6,001/);
assert.match(element('history-json').href, /first\/export\?format=jsonl&snapshot=6001/);
assert.equal(element('history-next').disabled, false);
let releaseHistory;
globalThis.fetch = () => new Promise(resolve => { releaseHistory = () => resolve(new Response(JSON.stringify(historyPage))); });
const oldHistory = history.load();
element('history-simulation').value = 'second';
globalThis.fetch = async () => new Response(JSON.stringify({...historyPage, events: [], total: 0, snapshot: 0, has_more: false}));
await history.load(true);
releaseHistory();
await oldHistory;
assert.equal(history.snapshot, 0, 'Late history responses must not replace the selected simulation');
assert.match(element('history-json').href, /second\/export/);
assert.equal(element('history-next').disabled, true);
element('history-dialog').showModal = () => { element('history-dialog').open = true; };
element('history-filters').reset = () => {};
globalThis.fetch = async () => new Response(JSON.stringify({detail: 'Not Found'}), {status: 404});
await history.open('first');
assert.match(element('history-status').textContent, /server has not loaded the history API/);
assert.match(element('history-status').textContent, /Ctrl\+C/);
console.log('UI checks passed: important-event retention, escaped text, committed-only tile fetching, image retention, stale-response rejection, and readable traffic arrows.');
