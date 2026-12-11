import assert from 'node:assert/strict';

const draws = [];
const context = {clearRect() {}, fillRect() {}, strokeRect() {}, drawImage(...args) { draws.push(args); }};
const elements = new Map();
function makeElement() {
  return {
    value: '', textContent: '', hidden: false, dataset: {}, style: {},
    firstChild: {textContent: ''}, options: [], children: [], markup: '', attributes: {},
    classList: {toggle() {}},
    get innerHTML() { return this.markup + this.children.map(child => child.innerHTML).join(''); },
    set innerHTML(value) {
      this.markup = value;
      this.children = [];
      this.path = {getTotalLength: () => 100, getPointAtLength: length => ({x: length, y: 0})};
      this.dot = {style: {}, setAttribute() {}};
    },
    addEventListener() {}, querySelectorAll() { return []; },
    querySelector(selector) { return selector === 'path.message' ? this.path : this.dot; },
    replaceChildren(...options) { this.options = options; },
    append(child) { child.parent = this; this.children.push(child); },
    remove() { this.parent.children = this.parent.children.filter(child => child !== this); },
    setAttribute(name, value) { this.attributes[name] = value; },
    getContext() { return context; },
    getBoundingClientRect() { return {left: 0, top: 0, width: 800, height: 600}; },
  };
}
function element(id) {
  if (!elements.has(id)) elements.set(id, makeElement());
  return elements.get(id);
}
globalThis.document = {getElementById: element, createElementNS: () => makeElement(), hidden: false};
globalThis.Option = class { constructor(text, value) { this.text = text; this.value = value; } };
globalThis.ResizeObserver = class { observe() {} };
globalThis.setInterval = () => 0;
globalThis.requestAnimationFrame = () => 1;
globalThis.cancelAnimationFrame = () => {};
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
assert.equal(element('canvas-wrap').style.width, '100%', 'Fit uses the full preview width');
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
const statusClasses = new Map();
const statusButtons = ['kill', 'restart'].map(action => ({dataset: {action}}));
const statusCard = {dataset: {endpoint: 'node_1'},
  classList: {toggle(name, value) { statusClasses.set(name, value); }},
  querySelector() { return {setAttribute() {}}; }, querySelectorAll() { return statusButtons; }};
cluster.state = {simulation_phase: 'running'};
cluster.updateCard(statusCard, null, 'Status unknown');
assert.equal(statusClasses.get('stopped'), false, 'Unknown status is not proof of a stopped node');
assert.ok(statusButtons.every(button => button.disabled), 'Unknown status must not enable an unsafe restart');
cluster.updateCard(statusCard, false, 'Stopped');
assert.equal(statusButtons[1].disabled, false, 'A confirmed stopped node can be restarted');
cluster.updateCard(statusCard, true, 'Follower');
assert.equal(statusButtons[0].disabled, false, 'A confirmed live node can be killed');
cluster.cards.set('node_1', {dataset: {endpoint: 'node_1', position: '0'}, getBoundingClientRect: () => ({left: 0, top: 132, height: 120, width: 150})});
cluster.cards.set('node_2', {dataset: {endpoint: 'node_2', position: '1'}, getBoundingClientRect: () => ({left: 300, top: 132, height: 120, width: 150})});
element('nodes').getBoundingClientRect = () => ({left: 0, top: 132, height: 120, width: 800});
element('workers').getBoundingClientRect = () => ({left: 0, top: 364, height: 100, width: 800});
cluster.recordEvents([
  {message_id: 'send', sender: 'node_1', receiver: 'node_2', message_type: 'AppendEntries', event_type: 'network.send_started', timestamp: new Date().toISOString()},
  {message_id: 'ack', sender: 'node_2', receiver: 'node_1', message_type: 'AppendEntriesResult', event_type: 'network.message_received', timestamp: new Date().toISOString()},
]);
assert.equal((element('traffic').innerHTML.match(/class="message"/g) || []).length, 2, 'Show both requests and replies');
assert.match(element('traffic').innerHTML, /Replicate/);
assert.match(element('traffic').innerHTML, /Log ACK/);
assert.doesNotMatch(element('traffic').innerHTML, /NaN|undefined/);
const {trafficPath} = await import('../dashboard/static/traffic.js');
const origin = {left: 40, top: 30};
const top = {left: 320, top: 70, width: 180, height: 180};
for (const bottom of [{left: 60, top: 400, width: 180, height: 180},
  {left: 600, top: 70, width: 180, height: 180}]) {
  const outgoing = trafficPath(top, bottom, origin, true, true);
  const incoming = trafficPath(bottom, top, origin, true, true);
  assert.notEqual(outgoing.d, incoming.d);
  assert.ok(Math.hypot(outgoing.label.x - incoming.label.x, outgoing.label.y - incoming.label.y) > 40,
    'Opposite labels need separate lanes on horizontal and diagonal links');
  assert.ok(Math.abs(outgoing.angle) <= 90 && Math.abs(incoming.angle) <= 90, 'Labels stay upright');
}
assert.equal(trafficPath(top, top, origin, true, true), null);
cluster.resetTraffic();
cluster.recordEvents([
  {message_id: 'blocked', sender: 'node_1', receiver: 'node_2', message_type: 'AppendEntries', event_type: 'network.send_started', timestamp: new Date().toISOString()},
  {message_id: 'blocked', sender: 'node_1', receiver: 'node_2', message_type: 'AppendEntries', event_type: 'network.message_blocked', timestamp: new Date().toISOString()},
  {message_id: 'blocked', sender: 'node_1', receiver: 'node_2', message_type: 'AppendEntries', event_type: 'network.send_failed', timestamp: new Date().toISOString()},
]);
assert.match(element('traffic').innerHTML, /arrow-blocked/);
assert.match(element('traffic-list').innerHTML, /Replicate.*Blocked/);
assert.match(element('traffic').innerHTML, /class="message-label"/, 'Message names stay visible on the curved arrows');
assert.doesNotMatch(element('traffic').innerHTML, /<rect/, 'Message labels use plain text without boxes');
const trafficBeforePause = element('traffic-list').innerHTML;
const messagesBeforePause = cluster.messages.size;
cluster.setTrafficPaused(true);
assert.doesNotMatch(element('traffic').innerHTML, /class="message"/, 'Pausing animations clears the live arrows');
assert.equal(element('traffic-list').innerHTML, trafficBeforePause, 'Pausing preserves recent message details');
assert.equal(cluster.messages.size, messagesBeforePause, 'Pausing animations must not discard recorded messages');
cluster.recordEvents([{message_id: 'paused-vote', sender: 'node_2', receiver: 'node_1',
  message_type: 'RequestVote', event_type: 'network.send_started', timestamp: new Date().toISOString()}]);
assert.doesNotMatch(element('traffic').innerHTML, /class="message"/, 'New messages do not animate while paused');
assert.match(element('traffic-list').innerHTML, /Vote request/, 'Message recording continues while animations are paused');
cluster.setTrafficPaused(false);
cluster.state = {workers: {worker_1: {alive: true}}};
cluster.cards.set('worker_1', {dataset: {endpoint: 'worker_1'}, getBoundingClientRect: () => ({left: 100, top: 500, height: 100, width: 100})});
cluster.recordEvents([{message_id: 'task-request', sender: 'worker_1', receiver: 'node_1',
  message_type: 'TaskRequest', event_type: 'network.send_started', timestamp: new Date().toISOString()}]);
assert.match(element('traffic-list').innerHTML, /Task request/, 'All messages is the default view');
element('traffic-mode').value = 'raft';
cluster.drawTraffic();
assert.doesNotMatch(element('traffic-list').innerHTML, /Task request/, 'Raft view excludes worker traffic');
element('traffic-mode').value = 'workers';
cluster.drawTraffic();
assert.match(element('traffic-list').innerHTML, /worker_1 → node_1.*Task request/);
assert.doesNotMatch(element('traffic-list').innerHTML, /Replicate|Log ACK/);
element('traffic-mode').value = 'all';
cluster.drawTraffic();
assert.match(element('traffic-list').innerHTML, /Replicate/);
assert.match(element('traffic-list').innerHTML, /Task request/);
cluster.selected = 'worker_1';
cluster.drawTraffic();
assert.doesNotMatch(element('traffic-list').innerHTML, /Replicate|Log ACK/, 'Selection focuses the arrows and their list');
cluster.resetTraffic();
assert.equal(cluster.messages.size, 0, 'A new simulation clears recorded traffic');
assert.doesNotMatch(element('traffic').innerHTML, /class="message"/);
assert.match(element('traffic-list').innerHTML, /No recent messages/, 'A reset clears the recent-message list too');
preview.reset();
assert.equal(preview.snapshot, null);
assert.equal(preview.painted.size, 0);
assert.equal(element('progress').value, 0);
assert.equal(element('preview-empty').hidden, false);
timeline.reset();
assert.equal(timeline.keyEvents.length, 0);
assert.equal(timeline.events.length, 0);

const {SimulationControls} = await import('../dashboard/static/simulation.js');
const fields = Object.fromEntries(['width', 'height', 'worker_count', 'task_timeout', 'speed_factor'].map(name => [name, element(name)]));
element('job-form').elements = fields;
const simulation = new SimulationControls(() => {}, () => {});
simulation.info = {run_id: 'first', phase: 'stopped', coordinator_count: 3,
  settings: {worker_count: 7, task_timeout: 30, speed_factor: 3, job: {width: 800, height: 600}}};
simulation.render();
assert.equal(fields.worker_count.value, 7);
assert.equal(fields.speed_factor.value, 3);
assert.match(element('simulation-status').textContent, /Slow demo/);
assert.equal(element('stop-simulation').disabled, true);
fields.worker_count.value = 12;
fields.speed_factor.value = 6;
simulation.render();
assert.equal(fields.worker_count.value, 12, 'Polling must preserve settings being edited');
assert.equal(fields.speed_factor.value, 6, 'Polling must preserve the next run\'s chosen pace');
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
const {NetworkControls} = await import('../dashboard/static/network.js');
const networkSimulation = {info: {run_id: 'network-run', phase: 'running'}, isChanging: false};
const notices = [];
const network = new NetworkControls(networkSimulation, text => notices.push(text), () => {});
const networkState = {run_id: 'network-run', mode: 'raft', leader_id: 'node_2',
  nodes: [{node_id: 'node_2', state: {role: 'Leader', term: 4}}],
  network: {nodes: ['node_1', 'node_2', 'node_3'], revision: 0, isolated_nodes: [], blocked_links: []}};
network.update(networkState);
assert.equal(element('isolate-leader').disabled, false);
assert.equal(element('restore-network').disabled, true);
let releasePartition;
globalThis.fetch = (path, options) => {
  assert.equal(path, '/network/isolate');
  assert.deepEqual(JSON.parse(options.body), {run_id: 'network-run', node_id: 'node_2', expected_term: 4});
  return new Promise(resolve => {
    releasePartition = () => resolve(new Response(JSON.stringify({...networkState.network, revision: 1,
      isolated_nodes: ['node_2'], blocked_links: [{source: 'node_1', target: 'node_2'}]})));
  });
};
const isolating = network.perform('leader');
assert.equal(element('isolate-leader').disabled, true);
assert.match(element('network-status').textContent, /Updating/);
releasePartition();
await isolating;
assert.equal(element('restore-network').disabled, false);
assert.match(element('network-status').textContent, /Blocked in both directions/);
network.update(networkState);
assert.equal(network.state.network.revision, 1, 'An older poll must not undo newer control feedback');
globalThis.fetch = async () => new Response(JSON.stringify({detail: 'Try again'}), {status: 503});
await network.perform('restore');
assert.equal(notices.at(-1), 'Try again');
assert.equal(element('restore-network').disabled, false, 'A failed restore remains retryable');
let releaseRestore;
globalThis.fetch = () => new Promise(resolve => {
  releaseRestore = () => resolve(new Response(JSON.stringify({...networkState.network, revision: 2})));
});
const restoring = network.perform('restore');
networkSimulation.info.run_id = 'next-run';
network.update({...networkState, run_id: 'next-run'});
releaseRestore();
await restoring;
assert.equal(network.state.network.revision, 0, 'An old run response must not change the new run');
assert.equal(element('network-source').value, 'node_1');
assert.equal(element('network-target').value, 'node_2');
assert.equal(element('block-link').disabled, false);
element('network-target').value = 'node_1';
network.render();
assert.equal(element('block-link').disabled, true);
assert.match(element('network-link-help').textContent, /two different/);
globalThis.fetch = () => { throw new Error('Same-node link must not be sent'); };
await network.perform('block-link');
element('network-target').value = 'node_3';
globalThis.fetch = async (path, options) => {
  assert.equal(path, '/network/block-link');
  assert.deepEqual(JSON.parse(options.body), {run_id: 'next-run', source: 'node_1', target: 'node_3'});
  return new Response(JSON.stringify({...networkState.network, revision: 1,
    blocked_links: [{source: 'node_1', target: 'node_3'}]}));
};
await network.perform('block-link');
assert.equal(element('block-link').disabled, true);
assert.equal(element('restore-network').disabled, false, 'A partial link block must enable Restore');
assert.equal(element('partition-all').disabled, false);
globalThis.fetch = async (path, options) => {
  assert.equal(path, '/network/partition-all');
  assert.deepEqual(JSON.parse(options.body), {run_id: 'next-run'});
  return new Response(JSON.stringify({...networkState.network, revision: 2, total_partition: true,
    isolated_nodes: ['node_1', 'node_2', 'node_3'],
    blocked_links: [{source: 'node_1', target: 'node_2'}, {source: 'node_1', target: 'node_3'}, {source: 'node_2', target: 'node_3'}]}));
};
await network.perform('partition-all');
assert.equal(element('partition-all').disabled, true);
assert.equal(element('restore-network').disabled, false);
assert.match(element('network-status').textContent, /Total partition active/);
globalThis.fetch = async (path, options) => {
  assert.equal(path, '/network/restore');
  return new Response(JSON.stringify({...networkState.network, revision: 3, total_partition: false}));
};
await network.perform('restore');
assert.equal(element('block-link').disabled, false);
assert.equal(element('partition-all').disabled, false);
assert.equal(element('restore-network').disabled, true);
network.update({...networkState, run_id: 'next-run', network: {...networkState.network, revision: 3, workers: ['worker_1', 'worker_2']}});
assert.equal(element('fault-source').options.at(-1).value, 'worker_2');
element('fault-source').value = 'worker_1';
element('fault-target').value = 'all';
element('fault-delay').value = '250';
element('fault-request-loss').value = '20';
element('fault-response-loss').value = '35';
element('fault-blocked').checked = false;
const impaired = {...networkState.network, workers: ['worker_1', 'worker_2'], revision: 4, link_faults: [
  {source: 'node_1', target: 'worker_1', delay_ms: 250, request_loss_percent: 20, response_loss_percent: 35},
]};
globalThis.fetch = async (path, options) => {
  assert.equal(path, '/network/configure');
  assert.deepEqual(JSON.parse(options.body), {run_id: 'next-run', source: 'worker_1', target: 'all',
    delay_ms: 250, request_loss_percent: 20, response_loss_percent: 35, blocked: false});
  return new Response(JSON.stringify(impaired));
};
await network.perform('configure');
assert.equal(element('restore-network').disabled, false, 'Delay/loss alone must enable Restore');
assert.match(element('network-rules').innerHTML, /250 ms each way/);
assert.match(element('network-status').textContent, /Delay or loss/);
network.update({...networkState, run_id: 'next-run'});
assert.equal(network.state.network.revision, 4, 'Old polls cannot erase a fault rule');
element('fault-target').value = 'node_1';
network.loadSelectedRule();
assert.equal(element('fault-response-loss').value, 35);
globalThis.fetch = async () => new Response(JSON.stringify({detail: 'Invalid connection'}), {status: 422});
await network.perform('configure');
assert.equal(element('fault-error').hidden, false);
assert.match(element('fault-error').textContent, /Invalid connection/);
globalThis.fetch = async () => new Response(JSON.stringify({...networkState.network, revision: 5, link_faults: []}));
await network.perform('restore');
assert.equal(element('restore-network').disabled, true);
assert.equal(element('network-rules').innerHTML, '');
console.log('UI checks passed: events, committed tiles, readable traffic, partitions, worker rules, delay/loss controls, stale polls and restore.');
