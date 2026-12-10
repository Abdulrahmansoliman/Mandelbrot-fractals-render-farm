import assert from 'node:assert/strict';

const elements = new Map();
function makeElement() {
  const children = new Map();
  return {
    value: '', textContent: '', innerHTML: '', hidden: false, disabled: false,
    dataset: {}, listeners: {}, style: {setProperty() {}}, classList: {toggle() {}},
    focusCalls: 0, scrollCalls: 0, attributes: {}, open: false, modalCalls: 0,
    showModal() { this.open = true; this.modalCalls += 1; },
    close() { this.open = false; },
    focus() { this.focusCalls += 1; },
    scrollIntoView() { this.scrollCalls += 1; },
    addEventListener(type, callback) { this.listeners[type] = callback; },
    setAttribute(name, value) { this.attributes[name] = value; },
    append() {}, remove() {}, querySelectorAll() { return []; },
    querySelector(selector) {
      if (!children.has(selector)) children.set(selector, makeElement());
      return children.get(selector);
    },
  };
}
function element(id) {
  if (!elements.has(id)) elements.set(id, makeElement());
  return elements.get(id);
}
globalThis.document = {getElementById: element, createElement: makeElement};
globalThis.ResizeObserver = class { observe() {} };
globalThis.setInterval = () => 0;

const {ClusterView} = await import('../dashboard/static/cluster.js');
const selections = [];
const cluster = new ClusterView(id => selections.push(id));
cluster.drawTraffic = () => {};
const pending = {task_id: 0, status: 'PENDING', worker_id: null, attempt: 0};
const done = {...pending, status: 'COMPLETED', completed_by: 'worker_1', attempt: 2};
const local = (role, task) => ({role, term: 1, leader_id: 'node_1', job_id: '1:0', job: {width: 2, height: 2},
  observed_at: new Date().toISOString(), log_length: 3, commit_length: 3, applied_length: 3,
  counts: {PENDING: task.status === 'PENDING' ? 1 : 0, RUNNING: 0, COMPLETED: task.status === 'COMPLETED' ? 1 : 0, FAILED: 0},
  tasks: [task]});
const state = {mode: 'raft', run_id: 'one', leader_id: 'node_1', workers: {},
  nodes: [
    {node_id: 'node_1', alive: true, reachable: true, state: local('Leader', done)},
    {node_id: 'node_2', alive: true, reachable: true, state: local('Follower', pending)},
  ], preview: local('Leader', done)};
cluster.render(state);
assert.equal(element('inspector').hidden, true);
const nodeName = cluster.cards.get('node_2').querySelector('.entity-name');
nodeName.listeners.click();
assert.equal(cluster.selected, 'node_2');
assert.equal(selections.at(-1), 'node_2');
assert.equal(nodeName.attributes['aria-controls'], 'inspector');
assert.equal(element('inspector').hidden, false);
assert.equal(element('inspector').open, true, 'Clicking a node opens a modal above the dashboard');
assert.equal(nodeName.attributes['aria-haspopup'], 'dialog');
assert.equal(element('inspector').modalCalls, 1);
assert.equal(element('inspector-title').focusCalls, 1);
assert.match(cluster.cards.get('node_1').querySelector('.local-task-counts').innerHTML, /Completed<\/dt><dd>1/);
assert.match(cluster.cards.get('node_2').querySelector('.local-task-counts').innerHTML, /Completed<\/dt><dd>0/);
assert.match(element('local-tasks-body').innerHTML, /Pending/);
assert.doesNotMatch(element('local-tasks-body').innerHTML, /Completed|worker_1/,
  'An isolated follower must show its own queue, not the preview source');

state.nodes[1].state = local('Follower', done);
cluster.render(state);
assert.equal(element('inspector').scrollCalls, 0, 'Opening and polling must not move the page');
assert.equal(element('inspector').modalCalls, 1, 'Polling must not reopen the modal');
assert.equal(element('inspector-title').focusCalls, 1, 'Polling must not steal focus');
assert.match(element('local-tasks-body').innerHTML, /Completed.*\n.*worker_1.*\n.*2/s,
  'The selected node updates after catching up and retains the completing worker');

state.nodes[1].state = null;
state.nodes[1].alive = false;
state.nodes[1].reachable = false;
state.nodes[1].error = 'Process stopped';
cluster.render(state);
assert.equal((cluster.cards.get('node_2').querySelector('.local-task-counts').innerHTML.match(/<dd>—<\/dd>/g) || []).length, 4);
assert.match(element('local-tasks-body').innerHTML, /unavailable/);
assert.doesNotMatch(element('local-tasks-body').innerHTML, /worker_1/);

state.nodes[1].state = local('Follower', pending);
state.nodes[1].state.tasks = Array.from({length: 60}, (_, task_id) => ({...done, task_id}));
state.nodes[1].state.tasks[0] = {...pending, status: 'RUNNING', worker_id: '<img onerror=bad()>', attempt: 3};
cluster.render(state);
assert.equal((element('local-tasks-body').innerHTML.match(/<tr>/g) || []).length, 25);
assert.equal(element('local-tasks-page').textContent, '1–25 of 60 tasks');
assert.doesNotMatch(element('local-tasks-body').innerHTML, /<img/);
element('local-tasks-next').listeners.click();
assert.equal(element('local-tasks-page').textContent, '26–50 of 60 tasks');
cluster.render(state);
assert.equal(element('local-tasks-page').textContent, '26–50 of 60 tasks', 'Polling preserves the page');
element('local-task-status').value = 'RUNNING';
element('local-task-status').listeners.change();
assert.match(element('local-tasks-body').innerHTML, /Running/);
assert.doesNotMatch(element('local-tasks-body').innerHTML, /Completed/);
assert.equal(element('local-tasks-pagination').hidden, true);
element('local-task-status').value = 'FAILED';
element('local-task-status').listeners.change();
assert.match(element('local-tasks-body').innerHTML, /No tasks match/);

cluster.selected = 'node_1';
cluster.render(state);
assert.equal(element('local-task-status').value, '', 'Switching nodes resets the filter');
cluster.selected = null;
cluster.render(state);
assert.equal(element('local-tasks').hidden, true);
assert.equal(element('inspector').open, false, 'Clearing selection for a new run closes the modal');

state.nodes[0].state = {...local('Follower', pending), job: null, job_id: null, tasks: []};
cluster.selected = 'node_1';
cluster.render(state);
assert.match(element('local-tasks-body').innerHTML, /No job has been applied/);
element('inspector-close').listeners.click();
assert.equal(cluster.selected, null);
assert.equal(element('inspector').hidden, true);
assert.equal(selections.at(-1), '');
assert.equal(cluster.cards.get('node_1').querySelector('.entity-name').focusCalls, 1,
  'Closing returns keyboard focus to the selected node');
nodeName.listeners.click();
let prevented = false;
element('inspector').listeners.cancel({preventDefault() { prevented = true; }});
assert.equal(prevented, true);
assert.equal(element('inspector').open, false, 'Escape closes the modal');
assert.equal(cluster.selected, null);
assert.equal(nodeName.focusCalls, 1, 'Escape returns focus to the coordinator name');
nodeName.listeners.click();
assert.equal(element('inspector').open, true, 'The same coordinator can be opened again');
console.log('Local task UI passed: independent replicas, catch-up, unavailable state, filters, pagination and escaped worker IDs.');
