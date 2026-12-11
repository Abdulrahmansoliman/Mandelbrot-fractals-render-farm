import assert from 'node:assert/strict';

const elements = new Map();
const element = id => {
  if (!elements.has(id)) elements.set(id, {
    innerHTML: '', textContent: '', hidden: false, disabled: false, open: false, listeners: {},
    addEventListener(type, callback) { this.listeners[type] = callback; },
    showModal() { this.open = true; },
    close() { this.open = false; this.listeners.close?.(); },
  });
  return elements.get(id);
};
globalThis.document = {getElementById: element};
const requests = [];
const pending = [];
globalThis.fetch = (url) => {
  requests.push(url);
  return new Promise(resolve => pending.push(resolve));
};
const {SimulationCharts} = await import('../dashboard/static/simulation_charts.js');
const {simulationCharts} = await import('../dashboard/static/simulation_plot.js');
const data = {simulation: {mode: 'raft'}, outcome: 'All tiles completed', warnings: [], timeline: {
  duration_seconds: 2, bucket_seconds: 1, note: 'Recorded job timing.', accepted_completions: 1,
  samples: [{start_seconds: 0, end_seconds: 1, completed: 0, tiles_per_second: 0},
    {start_seconds: 1, end_seconds: 2, completed: 1, tiles_per_second: 1}],
  markers: [{seconds: -1, kind: 'election', node: 'node_1', message: '<script>bad</script>'}],
}};
const view = new SimulationCharts();
const info = {simulation_id: 'ordinary-run'};
const state = (pending = 0) => ({preview: {counts: {PENDING: pending, RUNNING: 0, COMPLETED: 1, FAILED: 0}}});
view.update(info, state(1));
assert.equal(element('simulation-graphs').open, false);
assert.equal(requests.length, 0);
view.update(info, state());
assert.equal(element('simulation-graphs').open, false, 'Finishing must not open graphs automatically');
assert.equal(element('finished-graphs').hidden, false);
assert.equal(requests.length, 0, 'Do not load graph history until requested');
element('finished-graphs').listeners.click();
assert.equal(element('simulation-graphs').open, true);
assert.deepEqual(requests, ['/dashboard/summary/ordinary-run']);
pending.shift()({ok: true, json: async () => data});
await new Promise(resolve => setImmediate(resolve));
const html = element('simulation-graphs-content').innerHTML;
assert.equal((html.match(/<svg /g) || []).length, 2);
assert.match(html, /Throughput over time/);
assert.match(html, /Rendering progress/);
assert.match(html, /<details class="detailed-throughput"><summary>Detailed throughput/);
assert.doesNotMatch(html.split('<details class="detailed-throughput">')[0], /Election started|marker-row/);
assert.match(html, /Seconds from job creation/);
assert.match(html, /&lt;script&gt;/);
assert.doesNotMatch(html, /trial undefined|NaN|Infinity|<script>/);
assert.equal(new Set([...html.matchAll(/ id="([^"]+)"/g)].map(match => match[1])).size, 4);
view.update(info, state());
assert.equal(requests.length, 1, 'Do not read all history on every dashboard poll');
const oldRequest = view.load();
view.update({simulation_id: 'new-run'}, state(1));
pending.shift()({ok: true, json: async () => data});
await oldRequest;
assert.equal(element('simulation-graphs-content').innerHTML, '');
assert.equal(element('simulation-graphs').open, false, 'An old response must not reopen graphs for a new job');
view.update(info, state());
element('open-graphs').listeners.click();
pending.shift()({ok: false, status: 503, json: async () => ({detail: 'Unavailable'})});
await new Promise(resolve => setImmediate(resolve));
assert.match(element('simulation-graphs-status').textContent, /Refresh graphs/);
assert.equal(element('refresh-simulation-graphs').disabled, false);
const closedRequest = view.load();
element('close-simulation-graphs').listeners.click();
pending.shift()({ok: true, json: async () => data});
await closedRequest;
assert.equal(element('simulation-graphs').open, false);
assert.equal(element('simulation-graphs-content').innerHTML, '', 'Closing must ignore in-flight responses');
assert.match(simulationCharts({}), /No recorded chart data/);
const manyEvents = simulationCharts({...data, timeline: {...data.timeline, duration_seconds: 120.429,
  markers: Array.from({length: 32}, (_, index) => ({seconds: index * 3, kind: 'failure', message: `Failure ${index}`}))}});
const simple = manyEvents.split('<details class="detailed-throughput">')[0];
assert.ok((simple.match(/<circle /g) || []).length <= 6);
assert.match(simple, /of 32 major events/);
assert.doesNotMatch(simple, />120\.429<|marker-row/);
console.log('Simulation graphs passed: opened only on request, simple progress, detailed chart collapsed, limited markers, stale responses, close and retry.');
