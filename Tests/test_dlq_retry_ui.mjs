import assert from 'node:assert/strict';

const elements = new Map();
const element = id => {
  if (!elements.has(id)) elements.set(id, {
    value: '', textContent: '', innerHTML: '', hidden: false, disabled: false, attributes: {}, listeners: {},
    classList: {toggle() {}}, focus() { this.focused = true; },
    setAttribute(name, value) { this.attributes[name] = value; },
    addEventListener(name, callback) { this.listeners[name] = callback; },
  });
  return elements.get(id);
};
globalThis.document = {getElementById: element};
const {LocalTaskView} = await import('../dashboard/static/local_tasks.js');
const requests = [];
let resolve, reject;
const view = new LocalTaskView(operation => {
  requests.push(operation);
  return new Promise((yes, no) => { resolve = yes; reject = no; });
});
const failed = {task_id: 0, attempt: 3, attempt_limit: 3, status: 'FAILED'};
const node = {node_id: 'node_2', state: {job: {}, job_id: 'job', max_attempts: 3,
  tasks: [failed, {task_id: 1, attempt: 1, status: 'COMPLETED', completed_by: 'worker_1'}]}};
const state = {run_id: 'run', mode: 'raft', simulation_phase: 'running', leader_id: 'node_1', workers: {worker_1: {alive: false}}};
view.update(node, state);
assert.match(element('local-tasks-body').innerHTML, /3 \/ 3/);
assert.match(element('local-tasks-body').innerHTML, /data-retry-task="0"/);
assert.doesNotMatch(element('local-tasks-body').innerHTML, /data-retry-task="1"/);
assert.match(element('local-task-retry-help').textContent, /3 more attempts/);
assert.match(element('local-task-retry-help').textContent, /No workers are running/);
assert.match(element('local-task-retry-help').textContent, /leader must commit/);

const retry = view.retry(0);
await view.retry(0);
await view.retry(1);
assert.equal(requests.length, 1, 'No duplicate clicks or retry of completed tasks');
assert.deepEqual(requests[0], {run_id: 'run', job_id: 'job', task_id: 0, attempt: 3, node_id: 'node_2'});
assert.match(element('local-tasks-body').innerHTML, /disabled.*Waiting/s);
view.update(node, state);
assert.equal(element('local-tasks-body').attributes['aria-busy'], 'true');
assert.equal(node.state.tasks[0].status, 'FAILED', 'The UI must wait for actual committed state');
resolve('Task 0 retry accepted.');
await retry;
assert.match(element('local-task-feedback').textContent, /accepted/);
assert.equal(element('local-task-status').focused, true);

const failedRetry = view.retry(0);
reject(new Error('No majority is available.'));
await failedRetry;
assert.match(element('local-task-feedback').textContent, /No majority/);
assert.match(element('local-task-feedback').textContent, /lost reply/);
assert.equal(view.busy, null);

const staleRetry = view.retry(0);
view.update({...node, state: {...node.state, job_id: 'new-job'}}, {...state, run_id: 'new-run'});
resolve('Wrong simulation message');
await staleRetry;
assert.equal(element('local-task-feedback').textContent, '');

const before = requests.length;
for (const changes of [{simulation_phase: 'stopped'}, {controls_disabled: true}, {leader_id: null}]) {
  view.update(node, {...state, ...changes});
  assert.match(element('local-tasks-body').innerHTML, /disabled/);
  await view.retry(0);
}
assert.equal(requests.length, before);
view.update(node, state);
node.state.tasks[0] = {...failed, status: 'PENDING', attempt_limit: 6};
view.update(node, state);
assert.doesNotMatch(element('local-tasks-body').innerHTML, /data-retry-task/);
assert.equal(element('local-task-retry-help').hidden, true);
console.log('DLQ UI passed: failed-only action, budget, busy state, stale runs, errors, focus, and worker guidance.');
