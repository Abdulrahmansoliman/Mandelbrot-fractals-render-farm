import assert from 'node:assert/strict';

const elements = new Map();
const element = id => {
  if (!elements.has(id)) elements.set(id, {
    value: '', textContent: '', innerHTML: '', hidden: false, disabled: false, open: false, listeners: {},
    addEventListener(type, callback) { this.listeners[type] = callback; },
    replaceChildren(...options) { this.options = options; this.value = options[0]?.value || ''; },
    showModal() { this.open = true; },
    close() { this.open = false; this.listeners.close?.(); },
    reportValidity() { return true; },
  });
  return elements.get(id);
};
globalThis.document = {getElementById: element};
globalThis.Option = class { constructor(text, value) { this.text = text; this.value = value; } };
globalThis.setTimeout = () => 1;
globalThis.clearTimeout = () => {};
globalThis.FormData = class {
  constructor(form) { this.values = Object.entries(form.fields); }
  [Symbol.iterator]() { return this.values[Symbol.iterator](); }
};

const settings = {job: {width: 128, height: 96, tile_size: 16, max_iterations: 100,
  real_min: -2, real_max: 1, imag_min: -1, imag_max: 1}, worker_count: 7, task_timeout: 10,
  scenario: 'coordinator_crash', failure_progress: 0.25, restart_after: 3, timeout_seconds: 120, repetitions: 1};
element('job-form').fields = {...settings.job, worker_count: '7', task_timeout: '30', speed_factor: '6'};
element('job-form').elements = Object.fromEntries(Object.entries(element('job-form').fields).map(([key, value]) => [key, {value}]));
element('comparison-form').fields = Object.fromEntries(Object.entries(settings).filter(([key]) => !['job', 'worker_count'].includes(key)));
const result = {benchmark_id: 'comparison', created_at: '2026-12-10T12:00:00Z', status: 'finished', settings, runs: [
  {mode: 'single', trial: 1, simulation_id: 'single', status: 'timed_out', completion_seconds: null,
    missing_results: null, lost_accepted_results: 2, duplicate_computations: 3, task_retries: 4},
  {mode: 'raft', trial: 1, simulation_id: 'raft', status: 'completed', completion_seconds: 5,
    tiles_per_second: 10, election_seconds: [0.2, 0.3], recovery_seconds: 3, missing_results: 0,
    lost_committed_operations: 0, lost_accepted_results: 0, duplicate_computations: 1, task_retries: 2},
]};
const requests = [];
const pending = [];
let savedComparisons = [result];
globalThis.fetch = async (path, options) => {
  requests.push({path, options});
  if (path.startsWith('/dashboard/summary/')) return new Promise(resolve => pending.push(resolve));
  return {ok: true, json: async () => options.method === 'POST' ? {benchmark_id: 'comparison'} : {benchmarks: savedComparisons}};
};
const {ComparisonView, SummaryView} = await import('../dashboard/static/statistics.js');
const {throughputCharts} = await import('../dashboard/static/throughput.js');
const simulation = {info: {phase: 'running', run_id: 'live'}, async refresh() {},
  async perform(action) { assert.equal(action, 'stop'); this.info.phase = 'stopped'; }};
const summary = new SummaryView(simulation, {open(id) { requests.push({history: id}); }});
const comparison = new ComparisonView(simulation, summary, () => {});
element('comparison-scenario').value = 'response_loss';
comparison.configureScenario();
assert.equal(element('comparison-loss-field').hidden, false);
assert.equal(element('comparison-delay-field').hidden, true);
assert.equal(element('comparison-loss').disabled, false);
assert.equal(element('comparison-delay').disabled, true);
assert.match(element('comparison-scenario-note').textContent, /after the server handles/);
element('comparison-scenario').value = 'total_partition';
comparison.configureScenario();
assert.match(element('comparison-scenario-note').textContent, /Raft only/);
assert.equal(element('comparison-loss-field').hidden, true);
assert.equal(element('comparison-loss').disabled, true, 'An unused hidden field must not prevent form submission');
await comparison.open();
assert.equal(element('comparison-start').disabled, true, 'An active live job must prevent a competing benchmark');
assert.match(element('comparison-table').innerHTML, /Not applicable/);
assert.match(element('comparison-table').innerHTML, /Not measured/);
assert.match(element('comparison-table').innerHTML, /timed out/);
assert.match(element('comparison-table').innerHTML, /View summary/);
assert.match(element('comparison-config').textContent, /Real bounds \[-2, 1\]/);
await element('comparison-stop-live').listeners.click();
assert.equal(element('comparison-start').disabled, false);
await comparison.start();
const payload = JSON.parse(requests.find(request => request.path === '/benchmarks' && request.options.method === 'POST').options.body);
assert.deepEqual(payload.job, settings.job);
assert.equal(payload.worker_count, 7);
assert.equal(payload.task_timeout, 10);
assert.equal(payload.speed_factor, undefined, 'Demo pacing must not enter benchmark measurements');
assert.equal(payload.chaos_plan, undefined);

savedComparisons = [];
const comparisonsStarted = requests.filter(request => request.options.method === 'POST').length;
await comparison.open();
assert.equal(element('comparison-empty').hidden, false);
assert.equal(element('comparison-select').disabled, true);
assert.equal(element('comparison-select').options[0].text, 'No saved comparisons yet');
assert.match(element('comparison-table').innerHTML, /No comparison has been run yet/);
assert.match(element('comparison-status').textContent, /Choose a scenario and click Run comparison/);
assert.equal(element('comparison-start').disabled, false);
assert.equal(requests.filter(request => request.options.method === 'POST').length, comparisonsStarted,
  'Opening statistics must not start a benchmark');
simulation.info.phase = 'running';
comparison.render();
assert.match(element('comparison-status').textContent, /Pause live view only pauses the display/);
assert.equal(element('comparison-start').disabled, true);
simulation.info.phase = 'stopped';

const data = {recorded_events: 300, highlight_count: 1, simulation: {mode: 'raft', sessions: [{}]},
  task_retries: 2, duplicate_computations: 1, completion_reply_retries: 4, leaders_elected: 2,
  elections_started: 3, outcome: 'All tiles completed', warnings: [], measurement_note: 'Recorded events only',
  highlights: [{node_id: 'node_1', event_type: 'raft.leader_elected', message: '<img src=x>', timestamp: '2026-12-10T12:00:00Z'}]};
element('summary-simulation').value = 'old';
const old = summary.load();
element('summary-simulation').value = 'new';
const current = summary.load();
pending[1]({ok: true, json: async () => data});
await current;
pending[0]({ok: true, json: async () => ({...data, outcome: 'STALE RESULT'})});
await old;
assert.match(element('summary-metrics').innerHTML, /All tiles completed/);
assert.doesNotMatch(element('summary-metrics').innerHTML, /STALE RESULT/);
assert.match(element('summary-events').innerHTML, /&lt;img src=x&gt;/);
assert.doesNotMatch(element('summary-events').innerHTML, /<img/);
element('summary-history').listeners.click();
assert.equal(requests.at(-1).history, 'new');

simulation.info.simulation_id = 'current';
const statistics = comparison.loadSimulation();
pending[2]({ok: true, json: async () => ({...data, job_duration_seconds: 87.549, completed_tiles: 48,
  election_seconds: [0.0781, 0.1142], simulation: {...data.simulation, worker_count: 3}})});
await statistics;
assert.match(element('statistics-simulation-status').textContent, /Raft · 3 workers · All tiles completed/);
assert.match(element('statistics-simulation-metrics').innerHTML, /87.549/);
assert.match(element('statistics-simulation-metrics').innerHTML, /48/);
assert.match(element('statistics-simulation-metrics').innerHTML, /0.548/);
assert.match(element('statistics-simulation-note').textContent, /different clock/);
assert.equal(element('statistics-view-summary').disabled, false);
assert.equal(element('comparison-empty').hidden, false, 'A saved simulation is distinct from a controlled comparison');

comparison.items = [{...result, status: 'cancelled', runs: []}];
element('comparison-select').value = result.benchmark_id;
comparison.render();
assert.match(element('comparison-table').innerHTML, /No run records were saved/);
assert.doesNotMatch(element('comparison-table').innerHTML, /in progress/);

const closedLoad = comparison.loadSimulation();
element('statistics-dialog').close();
pending[3]({ok: true, json: async () => ({...data, completed_tiles: 999})});
await closedLoad;
assert.equal(element('statistics-simulation-metrics').innerHTML, '', 'A closed dialog must ignore an old statistics response');
globalThis.fetch = async () => ({ok: false, status: 404, json: async () => ({detail: 'Not Found'})});
await comparison.refresh();
assert.equal(element('comparison-start').disabled, true, 'An unavailable API must not leave Run comparison enabled');
assert.match(element('comparison-status').textContent, /Restart python main.py/);

const timeline = {duration_seconds: 2, accepted_completions: 1, network_events: {dropped_replies: 3},
  samples: [{start_seconds: 0, end_seconds: 1, completed: 1, tiles_per_second: 1},
    {start_seconds: 1, end_seconds: 2, completed: 0, tiles_per_second: 0}],
  markers: [{seconds: -2, kind: 'leader', node: 'node_1', message: '<img src=x>'},
    {seconds: 1, kind: 'failure', node: 'manager', message: 'Lost replies'}]};
const charts = throughputCharts([{mode: 'raft', trial: 1, status: 'completed', timeline}]);
assert.match(charts, /<svg/);
assert.match(charts, /3 dropped replies/);
assert.match(charts, /Event markers \(2\)/);
assert.match(charts, /-2 s/);
assert.match(charts, /&lt;img src=x&gt;/);
assert.doesNotMatch(charts, /<img|NaN|Infinity/);
assert.match(charts, /Throughput data/);
assert.match(throughputCharts([result.runs[0]]), /Older comparisons/);
comparison.items = [{...result, runs: [{mode: 'single', trial: 1, status: 'not_applicable', reason: 'Raft only'},
  {...result.runs[1], timeline}]}];
element('comparison-select').value = result.benchmark_id;
comparison.render();
assert.match(element('comparison-table').innerHTML, /Not run/);
assert.doesNotMatch(element('comparison-table').innerHTML, /data-summary="undefined"/);
assert.match(element('comparison-charts').innerHTML, /<svg/);
element('comparison-charts').innerHTML = 'KEEP EXPANDED DETAILS';
comparison.render();
assert.equal(element('comparison-charts').innerHTML, 'KEEP EXPANDED DETAILS', 'Polling unchanged results must not collapse chart details');
console.log('Statistics UI passed: existing-run statistics, empty comparison guidance, pause/stop explanation, matched configuration, stale responses, unavailable API and history navigation.');
