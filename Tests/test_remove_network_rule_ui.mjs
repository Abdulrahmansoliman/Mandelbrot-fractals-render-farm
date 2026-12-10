import assert from 'node:assert/strict';

const elements = new Map();
function element(id) {
  if (!elements.has(id)) elements.set(id, {
    value: '', innerHTML: '', textContent: '', checked: false, hidden: false, disabled: false,
    options: [], listeners: {}, classList: {toggle() {}},
    addEventListener(type, callback) { this.listeners[type] = callback; },
    replaceChildren(...options) { this.options = options; },
  });
  return elements.get(id);
}
globalThis.document = {getElementById: element};
globalThis.Option = class { constructor(text, value) { this.text = text; this.value = value; } };
const {NetworkControls} = await import('../dashboard/static/network.js');
const simulation = {info: {run_id: 'run', phase: 'running'}, isChanging: false};
const notices = [];
const controls = new NetworkControls(simulation, message => notices.push(message), () => {});
const pair = (source, target) => ({source, target});
const loss = (source, target) => ({...pair(source, target), delay_ms: 0, request_loss_percent: 34, response_loss_percent: 23});
let state = {run_id: 'run', mode: 'raft', nodes: [], workers: {},
  network: {nodes: ['node_1', 'node_2', 'node_3'], workers: ['worker_1'], revision: 1,
    isolated_nodes: [], blocked_links: [], link_faults: [loss('node_1', 'node_2'), loss('node_1', 'node_3')]}};
controls.update(state);
assert.equal((element('network-rules').innerHTML.match(/data-remove-rule/g) || []).length, 2);
assert.match(element('network-rules').innerHTML, /34% request loss.*23% response loss/);
const requests = [];
let release;
globalThis.fetch = (path, options) => {
  requests.push({path, payload: JSON.parse(options.body)});
  return new Promise(resolve => { release = network => resolve(new Response(JSON.stringify(network))); });
};
const clickRemove = (source, target) => element('network-rules').listeners.click({
  target: {closest: () => ({disabled: false, dataset: {source, target}})},
});
element('fault-source').value = 'node_2';
element('fault-target').value = 'node_1';
controls.loadSelectedRule();
const removing = clickRemove('node_1', 'node_2');
assert.deepEqual(requests[0], {path: '/network/configure', payload: {run_id: 'run', source: 'node_1', target: 'node_2',
  delay_ms: 0, request_loss_percent: 0, response_loss_percent: 0, blocked: false}});
assert.match(element('network-rules').innerHTML, /disabled/);
await clickRemove('node_1', 'node_3');
assert.equal(requests.length, 1, 'Only one update may be in flight');
const remaining = {...state.network, revision: 2, link_faults: [loss('node_1', 'node_3')]};
release(remaining);
await removing;
assert.doesNotMatch(element('network-rules').innerHTML, /data-target="node_2"/);
assert.match(element('network-rules').innerHTML, /node_1 ↔ node_3/);
assert.equal(element('fault-request-loss').value, 0, 'Refresh the cleared pair even when the form uses reverse order');
assert.equal(element('restore-network').disabled, false);
controls.update(state);
assert.equal(controls.state.network.revision, 2, 'An older poll must not restore a removed rule');

state = {...state, network: {...remaining, revision: 3,
  blocked_links: [pair('node_1', 'node_2'), pair('node_1', 'worker_1')],
  link_faults: [...remaining.link_faults, loss('node_1', 'worker_1')]}};
controls.update(state);
assert.equal((element('network-rules').innerHTML.match(/data-remove-rule/g) || []).length, 3,
  'Blocks appear too, and mixed rules get one button per connection');
assert.match(element('network-rules').innerHTML, /Blocked in both directions/);
const removingWorker = clickRemove('node_1', 'worker_1');
assert.equal(requests.at(-1).payload.source, 'worker_1');
assert.equal(requests.at(-1).payload.target, 'node_1');
release({...remaining, revision: 4, blocked_links: [pair('node_1', 'node_2')]});
await removingWorker;
assert.doesNotMatch(element('network-rules').innerHTML, /worker_1/);
assert.match(element('network-rules').innerHTML, /node_1 ↔ node_2/);

globalThis.fetch = async () => new Response(JSON.stringify({detail: 'Try again'}), {status: 503});
await clickRemove('node_1', 'node_2');
assert.match(element('network-rules').innerHTML, /node_1 ↔ node_2/);
assert.equal(notices.at(-1), 'Try again');
assert.equal(controls.busy, false);

globalThis.fetch = (path, options) => new Promise(resolve => {
  release = () => resolve(new Response(JSON.stringify({...remaining, revision: 5})));
});
const oldRemoval = clickRemove('node_1', 'node_2');
simulation.info.run_id = 'next';
controls.update({...state, run_id: 'next', network: {...state.network, revision: 0}});
release();
await oldRemoval;
assert.equal(controls.state.network.revision, 0, 'A response from a previous run must not change this run');
globalThis.fetch = () => { throw new Error('No request allowed'); };
await controls.perform('remove-rule', pair('unknown', 'node_1'));
simulation.info.phase = 'stopped';
controls.render();
assert.match(element('network-rules').innerHTML, /disabled/);
await controls.perform('remove-rule', pair('node_1', 'node_2'));
console.log('Per-connection removal UI passed: independent links, blocks, worker pairs, busy controls, errors and stale responses.');
