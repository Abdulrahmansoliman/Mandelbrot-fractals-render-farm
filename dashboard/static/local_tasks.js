import {byId, escapeHTML} from './api.js';

const statuses = ['PENDING', 'RUNNING', 'COMPLETED', 'FAILED'];
const label = status => status[0] + status.slice(1).toLowerCase();

export function taskCounts(local) {
  return statuses.map(status => `<div><dt>${label(status)}</dt><dd>${escapeHTML(local?.counts?.[status] ?? '—')}</dd></div>`).join('');
}

export class LocalTaskView {
  constructor(onRetry = null, onResend = null) {
    this.onRetry = onRetry;
    this.onResend = onResend;
    this.busy = null;
    this.state = null;
    this.node = null;
    this.page = 0;
    this.pageSize = 25;
    byId('local-tasks-body').addEventListener('click', event => {
      const button = event.target.closest('button[data-retry-task]');
      if (button && !button.disabled) this.retry(Number(button.dataset.retryTask));
      const resend = event.target.closest('button[data-resend-task]');
      if (resend && !resend.disabled) this.resend(Number(resend.dataset.resendTask));
    });
    byId('local-task-status').addEventListener('change', () => {
      this.page = 0;
      this.render();
    });
    byId('local-tasks-previous').addEventListener('click', () => {
      this.page = Math.max(0, this.page - 1);
      this.render();
    });
    byId('local-tasks-next').addEventListener('click', () => {
      this.page += 1;
      this.render();
    });
  }

  update(node, state = null) {
    if (node?.node_id !== this.node?.node_id || node?.state?.job_id !== this.node?.state?.job_id
        || state?.run_id !== this.state?.run_id) {
      this.page = 0;
      byId('local-task-status').value = '';
      byId('local-task-feedback').textContent = '';
    }
    this.node = node;
    this.state = state;
    this.render();
  }

  canRetry() {
    return this.onRetry && this.canAct();
  }

  canResend() {
    return this.onResend && this.state?.mode === 'raft' && this.canAct();
  }

  canAct() {
    return !this.busy && this.state?.simulation_phase === 'running'
      && !this.state.controls_disabled && this.state.leader_id && this.node?.state?.job_id;
  }

  retry(taskId) { return this.perform(taskId, false); }

  resend(taskId) { return this.perform(taskId, true); }

  async perform(taskId, resend) {
    const task = this.node?.state?.tasks.find(item => item.task_id === taskId);
    if (resend ? !this.canResend() || task?.status !== 'COMPLETED' || !task.completed_by
      : !this.canRetry() || task?.status !== 'FAILED') return;
    const operation = {run_id: this.state.run_id, job_id: this.node.state.job_id,
      task_id: taskId, attempt: task.attempt, node_id: this.node.node_id};
    this.busy = operation;
    const feedback = byId('local-task-feedback');
    feedback.classList.toggle('error', false);
    feedback.textContent = resend ? `Resending task ${taskId}'s saved completion. Checking the response…`
      : `Requesting retry of task ${taskId}. Waiting for acceptance…`;
    this.render();
    try {
      const message = await (resend ? this.onResend : this.onRetry)(operation);
      if (this.sameView(operation)) feedback.textContent = message;
    } catch (error) {
      if (this.sameView(operation)) {
        feedback.classList.toggle('error', true);
        feedback.textContent = `${error.message} Refresh the live view before trying again; a lost reply may hide a successful retry.`;
      }
    } finally {
      this.busy = null;
      this.render();
      if (this.sameView(operation)) byId('local-task-status').focus();
    }
  }

  sameView(operation) {
    return this.state?.run_id === operation.run_id && this.node?.state?.job_id === operation.job_id
      && this.node?.node_id === operation.node_id;
  }

  render() {
    byId('local-tasks').hidden = !this.node;
    if (!this.node) return;
    const local = this.node.state;
    const filter = byId('local-task-status').value;
    const tasks = (local?.tasks || []).filter(task => !filter || task.status === filter)
      .sort((a, b) => a.task_id - b.task_id);
    const pages = Math.ceil(tasks.length / this.pageSize);
    this.page = Math.min(this.page, Math.max(0, pages - 1));
    const start = this.page * this.pageSize;
    const visible = tasks.slice(start, start + this.pageSize);
    const empty = !local ? 'Local task state unavailable. Waiting for this node to respond.'
      : !local.job ? 'No job has been applied on this node yet.'
      : !local.tasks?.length ? 'No tasks on this node.' : 'No tasks match this status.';
    byId('local-tasks-caption').textContent = `Local task state · ${this.node.node_id}`;
    byId('local-tasks-note').textContent = 'This node’s own copy. In Raft, it changes when committed commands are applied; replicas can temporarily differ.';
    byId('local-task-status').disabled = !local;
    const help = byId('local-task-retry-help');
    help.hidden = !local?.tasks?.some(task => task.status === 'FAILED');
    help.textContent = `Failed tasks are in the dead-letter queue (DLQ). Retry task moves only that task back to pending with ${local?.max_attempts ?? 'the configured number of'} more attempts. Restore faulty connections first. `
      + (this.state?.mode === 'raft' ? 'The leader must commit this change. ' : '')
      + (this.state?.simulation_phase !== 'running' ? 'Start the simulation to enable retry. '
        : !this.state?.leader_id ? 'Waiting for a reachable leader. ' : '')
      + (!Object.values(this.state?.workers || {}).some(worker => worker.alive)
        ? 'No workers are running: restart a worker using its Restart button to process retried tasks.'
        : 'Workers that have stopped must be restarted to do more work.');
    byId('local-tasks-body').setAttribute('aria-busy', String(!!this.busy));
    const markup = visible.map(task => `<tr><th scope="row">${escapeHTML(task.task_id)}</th>
      <td>${escapeHTML(label(task.status))}</td>
      <td>${escapeHTML(task.worker_id || task.completed_by || '—')}</td>
      <td>${escapeHTML(task.attempt)}${task.attempt_limit ? ` / ${escapeHTML(task.attempt_limit)}` : ''}</td>
      <td>${task.status === 'FAILED' ? `<button data-retry-task="${escapeHTML(task.task_id)}"
        aria-label="Retry failed task ${escapeHTML(task.task_id)}" ${this.canRetry() ? '' : 'disabled'}>${this.busy?.task_id === task.task_id ? 'Waiting…' : 'Retry task'}</button>`
        : task.status === 'COMPLETED' && task.completed_by && this.state?.mode === 'raft' && this.onResend
          ? `<button data-resend-task="${escapeHTML(task.task_id)}" aria-label="Resend completion for task ${escapeHTML(task.task_id)}"
              ${this.canResend() ? '' : 'disabled'}>${this.busy?.task_id === task.task_id ? 'Checking…' : 'Resend completion'}</button>` : '—'}</td></tr>`).join('')
      || `<tr><td colspan="5" class="empty">${empty}</td></tr>`;
    const body = byId('local-tasks-body');
    if (body.innerHTML !== markup) body.innerHTML = markup;
    byId('local-tasks-page').textContent = tasks.length ? `${start + 1}–${start + visible.length} of ${tasks.length} tasks` : 'No tasks to display';
    byId('local-tasks-previous').disabled = this.page === 0;
    byId('local-tasks-next').disabled = this.page + 1 >= pages;
    byId('local-tasks-pagination').hidden = tasks.length <= this.pageSize;
  }
}
