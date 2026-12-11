import assert from 'node:assert/strict';

const elements = new Map();
const element = id => {
  if (!elements.has(id)) elements.set(id, {
    value: '', textContent: '', innerHTML: '', hidden: false, disabled: false, listeners: {},
    classList: {toggle() {}}, focus() {}, setAttribute() {},
    addEventListener(name, callback) { this.listeners[name] = callback; },
  });
  return elements.get(id);
};
globalThis.document = {getElementById: element};
const {LocalTaskView} = await import('../dashboard/static/local_tasks.js');
const operations = [];
let resolve, reject;
const view = new LocalTaskView(null, operation => {
  operations.push(operation);
  return new Promise((yes, no) => { resolve = yes; reject = no; });
});
const node = {node_id: 'node_2', state: {job: {}, job_id: 'job', tasks: [
  {task_id: 0, status: 'COMPLETED', attempt: 1, completed_by: 'worker_1'},
  {task_id: 1, status: 'RUNNING', attempt: 1, worker_id: 'worker_2'},
]}};
const state = {run_id: 'run', mode: 'raft', simulation_phase: 'running', leader_id: 'node_1', workers: {}};
view.update(node, state);
assert.match(element('local-tasks-body').innerHTML, /data-resend-task="0"/);
assert.doesNotMatch(element('local-tasks-body').innerHTML, /data-resend-task="1"/);
const pending = view.resend(0);
await view.resend(0);
await view.resend(1);
assert.equal(operations.length, 1);
assert.deepEqual(operations[0], {run_id: 'run', job_id: 'job', task_id: 0, attempt: 1, node_id: 'node_2'});
assert.match(element('local-tasks-body').innerHTML, /disabled.*Checking/s);
resolve('Duplicate recognized. Task unchanged.');
await pending;
assert.match(element('local-task-feedback').textContent, /Duplicate recognized/);
assert.equal(node.state.tasks[0].status, 'COMPLETED');
const failed = view.resend(0);
reject(new Error('Leader unavailable'));
await failed;
assert.match(element('local-task-feedback').textContent, /Leader unavailable/);
const stale = view.resend(0);
view.update(node, {...state, run_id: 'new-run'});
resolve('Old result');
await stale;
assert.equal(element('local-task-feedback').textContent, '');
const count = operations.length;
for (const changes of [{simulation_phase: 'paused'}, {simulation_phase: 'stopped'},
  {controls_disabled: true}, {leader_id: null}, {mode: 'single'}]) {
  view.update(node, {...state, ...changes});
  await view.resend(0);
}
assert.equal(operations.length, count);
assert.doesNotMatch(element('local-tasks-body').innerHTML, /data-resend-task/);
console.log('Completion resend UI passed: completed-only action, busy feedback, errors, stale selections and run guards.');
