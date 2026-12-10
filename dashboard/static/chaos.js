import {byId, escapeHTML, post} from './api.js';

export const chaosActions = {
  kill_worker: ['Kill worker', 'worker'],
  restart_worker: ['Restart worker', 'worker'],
  kill_leader: ['Kill current leader', 'none'],
  restart_killed_leader: ['Restart the leader killed by this plan', 'none'],
  kill_node: ['Kill coordinator', 'node'],
  restart_node: ['Restart coordinator', 'node'],
  isolate_leader: ['Isolate current leader', 'none'],
  isolate_node: ['Isolate coordinator', 'node'],
  block_link: ['Block two coordinators', 'pair'],
  partition_all: ['Total coordinator partition', 'none'],
  configure_link: ['Set delay, loss or worker block', 'link'],
  restore_network: ['Restore all network connections', 'none'],
};

export function describeStep(step) {
  const [name, kind] = chaosActions[step.action] || [step.action, 'none'];
  if (kind === 'none') return name;
  if (kind === 'node' || kind === 'worker') return `${name}: ${step.source}`;
  const link = `${step.source} ↔ ${step.target === 'all' ? 'all coordinators' : step.target}`;
  if (kind === 'pair') return `${name}: ${link}`;
  return `${link}: ${step.blocked ? 'blocked, ' : ''}${step.delay_ms || 0} ms delay, `
    + `${step.request_loss_percent || 0}% requests lost, ${step.response_loss_percent || 0}% replies lost`;
}

export class ChaosPlanner {
  constructor(simulation, notice) {
    this.simulation = simulation;
    this.notice = notice;
    this.plan = [];
    this.draft = [];
    this.editing = null;
    this.loaded = false;
    this.cancelling = false;
    byId('chaos-action').replaceChildren(...Object.entries(chaosActions).map(([id, [label]]) => new Option(label, id)));
    byId('plan-chaos').addEventListener('click', () => this.open());
    byId('chaos-close').addEventListener('click', () => byId('chaos-dialog').close());
    byId('chaos-action').addEventListener('change', () => this.renderEditor());
    byId('chaos-source').addEventListener('change', () => this.renderTargets());
    byId('chaos-step-form').addEventListener('submit', event => { event.preventDefault(); this.addStep(); });
    byId('chaos-reset-editor').addEventListener('click', () => this.resetEditor());
    byId('chaos-draft').addEventListener('click', event => {
      const button = event.target.closest('button[data-step]');
      if (!button) return;
      const index = Number(button.dataset.step);
      if (button.dataset.action === 'edit') this.editStep(index);
      else { this.draft.splice(index, 1); this.resetEditor(); this.renderDraft(); }
    });
    byId('chaos-example').addEventListener('click', () => {
      this.draft = [
        {after_seconds: 5, action: 'kill_worker', source: 'worker_1'},
        {after_seconds: 12, action: 'restart_worker', source: 'worker_1'},
        {after_seconds: 18, action: 'isolate_leader'},
        {after_seconds: 30, action: 'restore_network'},
      ];
      this.resetEditor();
      this.renderDraft();
    });
    byId('chaos-clear').addEventListener('click', () => { this.draft = []; this.resetEditor(); this.renderDraft(); });
    byId('chaos-save').addEventListener('click', () => {
      this.plan = this.draft.map(step => ({...step})).sort((a, b) => a.after_seconds - b.after_seconds);
      byId('chaos-dialog').close();
      this.update(this.simulation.info);
      this.notice(this.plan.length ? 'Chaos plan saved for the next new simulation. Click Start new simulation to run it.'
        : 'No automatic chaos is planned for the next simulation.');
    });
    byId('cancel-chaos').addEventListener('click', () => this.cancel());
  }

  getPlan() { return this.plan.map(step => ({...step})); }

  open() {
    if (!this.simulation.info || this.simulation.isChanging) return;
    this.draft = this.getPlan();
    this.nodes = this.simulation.info.node_ids || [];
    const count = Number(byId('job-form').elements.worker_count.value);
    this.workers = Array.from({length: Math.min(16, Math.max(1, count))}, (_, index) => `worker_${index + 1}`);
    this.resetEditor();
    this.renderDraft();
    byId('chaos-dialog').showModal();
    byId('chaos-after').focus();
  }

  resetEditor() {
    this.editing = null;
    byId('chaos-step-form').reset();
    byId('chaos-action').value = 'kill_worker';
    byId('chaos-add').textContent = 'Add action';
    byId('chaos-reset-editor').hidden = true;
    byId('chaos-save').disabled = false;
    byId('chaos-error').textContent = '';
    this.renderEditor();
  }

  renderEditor() {
    const kind = chaosActions[byId('chaos-action').value][1];
    const sources = kind === 'worker' ? this.workers : kind === 'link' ? [...this.nodes, ...this.workers] : this.nodes;
    const previous = byId('chaos-source').value;
    byId('chaos-source').replaceChildren(...sources.map(id => new Option(id, id)));
    if (sources.includes(previous)) byId('chaos-source').value = previous;
    byId('chaos-source-wrap').hidden = kind === 'none';
    byId('chaos-target-wrap').hidden = !['pair', 'link'].includes(kind);
    byId('chaos-link-settings').hidden = kind !== 'link';
    for (const id of ['chaos-delay', 'chaos-request-loss', 'chaos-response-loss', 'chaos-blocked']) {
      byId(id).disabled = kind !== 'link';
    }
    this.renderTargets();
  }

  renderTargets() {
    const kind = chaosActions[byId('chaos-action').value][1];
    const targets = this.nodes.filter(id => id !== byId('chaos-source').value);
    if (kind === 'link') targets.unshift('all');
    const previous = byId('chaos-target').value;
    byId('chaos-target').replaceChildren(...targets.map(id => new Option(id === 'all' ? 'All coordinators' : id, id)));
    if (targets.includes(previous)) byId('chaos-target').value = previous;
  }

  addStep() {
    if (!byId('chaos-step-form').reportValidity()) return;
    if (this.draft.length >= 30 && this.editing === null) {
      byId('chaos-error').textContent = 'Use at most 30 actions per plan.';
      return;
    }
    const action = byId('chaos-action').value;
    const kind = chaosActions[action][1];
    const step = {after_seconds: Number(byId('chaos-after').value), action};
    if (kind !== 'none') step.source = byId('chaos-source').value;
    if (['pair', 'link'].includes(kind)) step.target = byId('chaos-target').value;
    if (kind === 'link') Object.assign(step, {
      delay_ms: Number(byId('chaos-delay').value),
      request_loss_percent: Number(byId('chaos-request-loss').value),
      response_loss_percent: Number(byId('chaos-response-loss').value),
      blocked: byId('chaos-blocked').checked,
    });
    if (this.editing === null) this.draft.push(step);
    else this.draft[this.editing] = step;
    this.draft.sort((a, b) => a.after_seconds - b.after_seconds);
    this.resetEditor();
    this.renderDraft();
    byId('chaos-after').focus();
  }

  editStep(index) {
    const step = this.draft[index];
    this.resetEditor();
    this.editing = index;
    byId('chaos-after').value = step.after_seconds;
    byId('chaos-action').value = step.action;
    this.renderEditor();
    if (step.source) byId('chaos-source').value = step.source;
    this.renderTargets();
    if (step.target) byId('chaos-target').value = step.target;
    byId('chaos-delay').value = step.delay_ms || 0;
    byId('chaos-request-loss').value = step.request_loss_percent || 0;
    byId('chaos-response-loss').value = step.response_loss_percent || 0;
    byId('chaos-blocked').checked = step.blocked || false;
    byId('chaos-add').textContent = 'Update action';
    byId('chaos-reset-editor').hidden = false;
    byId('chaos-save').disabled = true;
    byId('chaos-after').focus();
  }

  renderDraft() {
    byId('chaos-draft').innerHTML = this.draft.map((step, index) => `<li>
      <strong>+${step.after_seconds}s</strong><span>${escapeHTML(describeStep(step))}</span>
      <div><button type="button" data-action="edit" data-step="${index}" aria-label="Edit action ${index + 1}">Edit</button>
      <button type="button" data-action="remove" data-step="${index}" aria-label="Remove action ${index + 1}">Remove</button></div></li>`).join('')
      || '<li class="empty">No actions yet. Add one below, or load the example.</li>';
    byId('chaos-save').textContent = `Save plan (${this.draft.length} actions)`;
    byId('chaos-save').disabled = this.editing !== null;
  }

  update(info) {
    if (!info) return;
    if (!this.loaded) { this.plan = (info.settings.chaos_plan || []).map(step => ({...step})); this.loaded = true; }
    const supported = Array.isArray(info.node_ids) && info.chaos;
    byId('plan-chaos').disabled = this.simulation.isChanging || info.mode !== 'raft' || !supported;
    byId('chaos-plan-summary').textContent = info.mode !== 'raft' ? 'Scheduled chaos requires Raft mode'
      : !supported ? 'Restart python main.py to enable the chaos planner'
      : this.plan.length ? `${this.plan.length} actions planned for the next new simulation` : 'No automatic failures planned';
    const chaos = info.chaos;
    byId('chaos-progress').hidden = !chaos?.steps?.length;
    if (!chaos?.steps?.length) return;
    const labels = {waiting: 'Waiting for job startup', running: 'Chaos running', finished: 'Chaos plan finished', cancelled: 'Chaos plan cancelled'};
    byId('chaos-progress-summary').textContent = `${labels[chaos.phase] || chaos.phase} · +${chaos.elapsed_seconds}s`;
    byId('cancel-chaos').disabled = this.cancelling || this.simulation.isChanging || !['waiting', 'running'].includes(chaos.phase);
    const html = chaos.steps.map(step => `<li class="chaos-${step.status}"><strong>+${step.after_seconds}s</strong>
      <span>${escapeHTML(describeStep(step))}<small>${escapeHTML(step.detail || 'Waiting for scheduled time')}${step.actual_seconds == null ? '' : ` · started at +${step.actual_seconds}s`}</small></span>
      <span class="chaos-result">${escapeHTML(step.status)}</span></li>`).join('');
    if (byId('chaos-results').innerHTML !== html) byId('chaos-results').innerHTML = html;
  }

  async cancel() {
    if (this.cancelling || !this.simulation.info) return;
    this.cancelling = true;
    this.update(this.simulation.info);
    try {
      const info = await post('/simulation/chaos/cancel', {run_id: this.simulation.info.run_id});
      if (info.run_id === this.simulation.info?.run_id) this.simulation.info = info;
      this.notice('Pending chaos cancelled. Existing failures stay active until you restore the network or restart stopped processes.');
    } catch (error) { this.notice(error.message, true); }
    finally { this.cancelling = false; this.update(this.simulation.info); }
  }
}
