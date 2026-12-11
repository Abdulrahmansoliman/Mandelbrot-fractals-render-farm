import assert from 'node:assert/strict';

const elements = new Map();
function makeElement() {
  const children = new Map();
  return {
    value: '', textContent: '', innerHTML: '', hidden: false, disabled: false,
    dataset: {}, attributes: {}, options: [], firstChild: {textContent: ''},
    style: {setProperty() {}}, classList: {toggle() {}, add() {}, remove() {}}, listeners: {},
    addEventListener(type, callback) { this.listeners[type] = callback; },
    setAttribute(name, value) { this.attributes[name] = value; },
    querySelector(selector) {
      if (!children.has(selector)) children.set(selector, makeElement());
      return children.get(selector);
    },
    querySelectorAll() { return []; },
    replaceChildren(...options) { this.options = options; },
    getBoundingClientRect() { return {left: 0, top: 0, width: 800, height: 600}; },
    getContext() { return {clearRect() {}}; },
    scrollIntoView() { this.scrolled = true; },
  };
}
function element(id) {
  if (!elements.has(id)) elements.set(id, makeElement());
  return elements.get(id);
}
const formInputs = ['width', 'height', 'worker_count', 'task_timeout', 'speed_factor', 'submit-job'];
element('job-form').elements = Object.fromEntries(formInputs.map(id => [id, element(id)]));
element('job-form').querySelectorAll = () => formInputs.map(element);
element('cluster-stage').querySelectorAll = () => [element('process-kill')];
element('event-kind').value = 'important';
globalThis.document = {getElementById: element, hidden: false};
globalThis.Option = class { constructor(text, value) { this.text = text; this.value = value; } };
globalThis.ResizeObserver = class { observe() {} };
globalThis.setInterval = () => 1;
globalThis.requestAnimationFrame = () => 1;
globalThis.cancelAnimationFrame = () => {};
const timers = [];
globalThis.setTimeout = (callback, delay) => { timers.push({callback, delay}); return timers.length; };
const flush = () => new Promise(resolve => setImmediate(resolve));
async function runTimer(name) {
  const index = timers.findIndex(timer => timer.callback.name === name);
  assert.notEqual(index, -1, `${name} must schedule another refresh`);
  timers.splice(index, 1)[0].callback();
  await flush();
}

const settings = {worker_count: 2, task_timeout: 30, speed_factor: 3, job: {width: 800, height: 600}};
let simulation = {run_id: 'first-run', phase: 'electing', coordinator_count: 3, settings};
const requests = [];
const response = body => ({ok: true, json: async () => body});
globalThis.fetch = (path, options) => {
  if (path === '/simulation') return Promise.resolve(response({...simulation}));
  return new Promise(resolve => requests.push({path, options, resolve: body => resolve(response(body))}));
};
function takeRequest(prefix) {
  const request = requests.find(item => !item.taken && item.path.startsWith(prefix));
  assert.ok(request, `Expected a request to ${prefix}`);
  request.taken = true;
  return request;
}
const state = run_id => ({run_id, mode: 'raft', nodes: [], workers: {}, leader_id: 'node_1', preview: null,
  network: {nodes: ['node_1', 'node_2'], revision: 0, isolated_nodes: [], blocked_links: []}});
const event = (id, type, cursor, node_id = 'node_1') => ({event_id: id, event_type: `raft.${type}`,
  cursor, node_id, term: 1, level: 'INFO', message: `${type}: ${id}`, timestamp: new Date().toISOString()});
const page = (run_id, events, next_cursor) => ({run_id, events, next_cursor, has_more: false, gap: false});
function assertStartupControlsDisabled() {
  for (const id of ['submit-job', 'start-simulation', 'pause-simulation', 'restart-simulation', 'stop-simulation', 'kill-leader', 'process-kill',
    'isolate-node', 'isolate-leader', 'block-link', 'partition-all', 'restore-network']) {
    assert.equal(element(id).disabled, true, `${id} must stay disabled during startup`);
  }
}

await import('../dashboard/static/app.js?startup-integration');
await flush();
const firstState = takeRequest('/dashboard/state');
assertStartupControlsDisabled();
await runTimer('pollEvents');
const firstEvents = takeRequest('/events?after=0');
firstEvents.resolve(page('first-run', [event('first-vote', 'election_started', 1)], 1));
await flush();
assert.match(element('election-list').innerHTML, /first-vote/,
  'The first vote must appear while the dashboard state request is still pending');
assert.equal(element('election-summary').textContent, 'node_1 started an election in term 1');
assertStartupControlsDisabled();

await runTimer('pollEvents');
const oldEvents = takeRequest('/events?after=1');
firstState.resolve(state('first-run'));
await flush();
assert.match(element('cluster-health').textContent, /Watching startup/);
assertStartupControlsDisabled();
simulation = {...simulation, run_id: 'second-run'};
await runTimer('poll');
const secondState = takeRequest('/dashboard/state');
assert.equal(element('election-summary').textContent, 'Waiting for the first election');
assert.doesNotMatch(element('election-list').innerHTML, /first-vote/);
oldEvents.resolve(page('first-run', [event('stale-leader', 'leader_elected', 999)], 999));
await flush();
assert.equal(element('election-summary').textContent, 'Waiting for the first election');
assert.doesNotMatch(element('election-list').innerHTML, /stale-leader/);

await runTimer('pollEvents');
const secondEvents = takeRequest('/events?after=0');
secondEvents.resolve(page('second-run', [event('fresh-start', 'election_started', 1, 'node_2'),
  event('fresh-leader', 'leader_elected', 2, 'node_2')], 2));
await flush();
assert.equal(element('election-summary').textContent, 'node_2 elected leader in term 1');
assert.match(element('election-list').innerHTML, /fresh-start.*fresh-leader/);
assert.doesNotMatch(element('election-list').innerHTML, /first-vote|stale-leader/);
secondState.resolve({...state('first-run'), mode: 'single', leader_id: 'stale_state_leader'});
await flush();
assert.equal(element('mode').textContent, 'Raft', 'A stale state response must not replace the displayed state');
assert.doesNotMatch(element('cluster-summary').textContent, /stale_state_leader/);
assert.equal(element('election-summary').textContent, 'node_2 elected leader in term 1');
assertStartupControlsDisabled();

const {SimulationControls} = await import('../dashboard/static/simulation.js?v=demo-pace-8');
const changed = [];
const controls = new SimulationControls(() => {}, () => changed.push('resumed'));
simulation = {...simulation, phase: 'running'};
controls.info = simulation;
const starting = controls.perform('new', {speed_factor: 6});
const startRequest = takeRequest('/simulation/new');
assert.deepEqual(changed, ['resumed'], 'Starting must resume live updates before the POST finishes');
assert.equal(controls.isChanging, true);
assert.equal(element('cluster-title').scrolled, true);
assert.equal(JSON.parse(startRequest.options.body).speed_factor, 6);
startRequest.resolve(simulation);
await starting;
assert.equal(controls.isChanging, false);

let submitted = false;
element('job-form').checkValidity = () => true;
element('job-form').requestSubmit = () => { submitted = true; };
element('start-simulation').listeners.click();
assert.equal(submitted, true, 'Dashboard start must submit the existing configured form');
element('job-form').checkValidity = () => false;
element('settings-dialog').showModal = () => { element('settings-dialog').open = true; };
element('settings-dialog').close = () => { element('settings-dialog').open = false; };
element('job-form').reportValidity = () => { element('job-form').reported = true; };
element('start-simulation').listeners.click();
assert.equal(element('settings-dialog').open, true);
assert.equal(element('job-form').reported, true);

const pausing = controls.perform('pause');
const pauseRequest = takeRequest('/simulation/pause');
assert.equal(JSON.parse(pauseRequest.options.body).run_id, simulation.run_id);
simulation = {...simulation, phase: 'paused'};
pauseRequest.resolve(simulation);
await pausing;
assert.equal(element('pause-simulation').textContent, 'Resume simulation');
assert.equal(element('pause-simulation').disabled, false);
assert.equal(element('simulation-paused-banner').hidden, false);
const resuming = controls.perform('resume');
simulation = {...simulation, phase: 'running'};
takeRequest('/simulation/resume').resolve(simulation);
await resuming;
assert.equal(element('pause-simulation').textContent, 'Pause simulation');
assert.equal(element('simulation-paused-banner').hidden, true);

console.log('Startup UI checks passed: independent election polling, startup controls, stale-run rejection, and immediate live resume.');
