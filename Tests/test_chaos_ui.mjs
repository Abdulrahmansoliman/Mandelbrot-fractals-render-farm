import assert from 'node:assert/strict';

const elements = new Map();
function el(id) {
  if (!elements.has(id)) elements.set(id, {
    value: '', hidden: false, disabled: false, checked: false, innerHTML: '', textContent: '', listeners: {},
    addEventListener(name, callback) { this.listeners[name] = callback; },
    replaceChildren(...options) { this.options = options; this.value = options[0]?.value || ''; },
    focus() { this.focused = true; },
    showModal() { this.open = true; },
    close() { this.open = false; },
    reportValidity() { return true; },
    reset() {
      el('chaos-after').value = '5';
      for (const id of ['chaos-delay', 'chaos-request-loss', 'chaos-response-loss']) el(id).value = '0';
      el('chaos-blocked').checked = false;
    },
  });
  return elements.get(id);
}
globalThis.document = {getElementById: el};
globalThis.Option = class { constructor(text, value) { this.text = text; this.value = value; } };
el('job-form').elements = {worker_count: {value: '7'}};
const {ChaosPlanner, describeStep} = await import('../dashboard/static/chaos.js');
const simulation = {info: {mode: 'raft', run_id: 'run', node_ids: ['node_1', 'node_2', 'node_3'],
  settings: {chaos_plan: []}, chaos: {phase: 'idle', steps: []}}, isChanging: false};
const notices = [];
const planner = new ChaosPlanner(simulation, (...args) => notices.push(args));
planner.update(simulation.info);
el('plan-chaos').listeners.click();
assert.equal(el('chaos-dialog').open, true);
assert.equal(el('chaos-after').focused, true);
assert.equal(el('chaos-source').options.length, 7);
el('chaos-action').value = 'configure_link';
el('chaos-action').listeners.change();
el('chaos-source').value = 'worker_7';
el('chaos-source').listeners.change();
el('chaos-target').value = 'all';
el('chaos-after').value = '9';
el('chaos-delay').value = '300';
el('chaos-request-loss').value = '25';
el('chaos-response-loss').value = '50';
el('chaos-blocked').checked = true;
el('chaos-step-form').listeners.submit({preventDefault() {}});
assert.equal(planner.plan.length, 0, 'Draft changes must not affect the saved plan');
assert.equal(planner.draft[0].source, 'worker_7');
assert.match(describeStep(planner.draft[0]), /300 ms.*25%.*50%/);
planner.editStep(0);
assert.equal(el('chaos-save').disabled, true, 'An unfinished edit must be applied before saving');
el('chaos-after').value = '2';
planner.addStep();
assert.equal(el('chaos-save').disabled, false);
assert.equal(planner.draft[0].after_seconds, 2);
el('chaos-save').listeners.click();
assert.equal(planner.getPlan()[0].blocked, true);
assert.equal(el('chaos-dialog').open, false);
assert.match(el('chaos-plan-summary').textContent, /1 actions planned/);
assert.match(notices.at(-1)[0], /Start new simulation/);

planner.open();
el('chaos-clear').listeners.click();
el('chaos-close').listeners.click();
assert.equal(planner.getPlan().length, 1, 'Closing without saving must preserve the previous plan');
planner.open();
el('chaos-example').listeners.click();
assert.deepEqual(planner.draft.map(step => step.after_seconds), [5, 12, 18, 30]);
planner.editStep(0);
el('chaos-reset-editor').listeners.click();
assert.equal(el('chaos-save').disabled, false);
el('chaos-save').listeners.click();
assert.equal(planner.getPlan().length, 4);
planner.update({...simulation.info, settings: {chaos_plan: []}});
assert.equal(planner.getPlan().length, 4, 'Polling must not overwrite edits for the next run');

simulation.info.chaos = {phase: 'running', elapsed_seconds: 7, steps: [
  {after_seconds: 5, action: 'kill_leader', status: 'failed', detail: '<bad leader>', actual_seconds: 5.2},
  {after_seconds: 8, action: 'restore_network', status: 'pending', detail: ''},
]};
planner.update(simulation.info);
assert.equal(el('chaos-progress').hidden, false);
assert.match(el('chaos-results').innerHTML, /&lt;bad leader&gt;/);
assert.match(el('chaos-results').innerHTML, /started at \+5.2s/);
assert.equal(el('cancel-chaos').disabled, false);
let sent;
globalThis.fetch = async (path, options) => {
  sent = {path, body: JSON.parse(options.body)};
  return {ok: true, json: async () => ({...simulation.info, chaos: {...simulation.info.chaos, phase: 'cancelled'}})};
};
await planner.cancel();
assert.equal(sent.path, '/simulation/chaos/cancel');
assert.deepEqual(sent.body, {run_id: 'run'});
assert.equal(el('cancel-chaos').disabled, true);
simulation.isChanging = true;
planner.update(simulation.info);
assert.equal(el('plan-chaos').disabled, true);
console.log('Chaos UI passed: drafts, seven workers, per-link settings, edit/cancel/save, next-run preservation, progress, and cancellation.');
