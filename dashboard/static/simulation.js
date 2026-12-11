import {byId, getJSON, post} from './api.js';
import {ChaosPlanner} from './chaos.js?v=chaos-plan-11';

const changing = ['starting', 'restarting', 'stopping', 'electing', 'creating_job', 'pausing'];

export class SimulationControls {
  constructor(notice, onChanged) {
    this.notice = notice;
    this.onChanged = onChanged;
    this.info = null;
    this.busy = false;
    this.initialized = false;
    this.chaos = new ChaosPlanner(this, notice);
    byId('start-simulation').addEventListener('click', () => {
      if (!this.info || this.isChanging) return;
      const form = byId('job-form');
      if (!form.checkValidity()) {
        const dialog = byId('settings-dialog');
        if (!dialog.open) dialog.showModal();
        form.reportValidity();
        return;
      }
      form.requestSubmit();
    });
    byId('job-form').addEventListener('submit', event => {
      event.preventDefault();
      const values = Object.fromEntries([...new FormData(event.target)].map(([key, value]) => [key, Number(value)]));
      const {worker_count, task_timeout, speed_factor, ...job} = values;
      if (job.real_min >= job.real_max || job.imag_min >= job.imag_max) {
        this.notice('Each minimum bound must be smaller than its maximum.', true);
        return;
      }
      this.perform('new', {worker_count, task_timeout, speed_factor, job, chaos_plan: this.chaos.getPlan()});
    });
    byId('stop-simulation').addEventListener('click', () => this.perform('stop'));
    byId('pause-simulation').addEventListener('click', () => this.perform(this.info?.phase === 'paused' ? 'resume' : 'pause'));
    byId('restart-simulation').addEventListener('click', () => this.perform('restart'));
    byId('preset').addEventListener('change', event => {
      if (event.target.value === 'custom') return;
      const [width, height] = event.target.value.split(',');
      byId('job-form').elements.width.value = width;
      byId('job-form').elements.height.value = height;
    });
    for (const name of ['width', 'height']) {
      byId('job-form').elements[name].addEventListener('input', () => byId('preset').value = 'custom');
    }
  }

  get isChanging() {
    return this.busy || this.info?.benchmark_running || changing.includes(this.info?.phase)
      || Object.values(this.info?.startup || {}).some(node => node.state === 'starting');
  }

  async refresh() {
    this.info = await getJSON('/simulation');
    this.render();
  }

  render() {
    if (!this.info) return;
    const {phase, settings, coordinator_count} = this.info;
    const form = byId('job-form');
    if (!this.initialized) {
      for (const [key, value] of Object.entries({...settings.job, worker_count: settings.worker_count,
        task_timeout: settings.task_timeout, speed_factor: settings.speed_factor || 1})) {
        if (form.elements[key]) form.elements[key].value = value;
      }
      const size = `${form.elements.width.value},${form.elements.height.value}`;
      byId('preset').value = ['800,600', '1200,900'].includes(size) ? size : 'custom';
      this.initialized = true;
    }
    const labels = {stopped: 'Simulation stopped', running: 'Simulation running', paused: 'Simulation paused', pausing: 'Pausing processes…', starting: 'Starting processes…',
      restarting: 'Restarting from saved work…', stopping: 'Stopping processes…', electing: 'Waiting for a Raft leader…',
      creating_job: 'Committing the new job…', failed: 'Simulation could not start'};
    const pace = {1: 'Normal pace', 3: 'Slow demo', 6: 'Extra slow demo'}[settings.speed_factor || 1];
    byId('simulation-status').textContent = `${labels[phase] || phase} · ${coordinator_count} coordinators · ${settings.worker_count} workers configured · ${pace}`;
    if (this.info.execution === 'docker') byId('simulation-status').textContent += ' · Coordinators in Docker; workers local';
    const starting = Object.entries(this.info.startup || {}).filter(([, node]) => node.state === 'starting');
    if (starting.length) {
      byId('simulation-status').textContent += ' · Waiting for HTTP readiness: '
        + starting.map(([id, node]) => `${id} (${node.elapsed_seconds}s)`).join(', ');
    }
    byId('job-form').setAttribute('aria-busy', String(this.isChanging));
    for (const input of form.querySelectorAll('input, select, button')) input.disabled = this.isChanging;
    byId('preset').disabled = this.isChanging;
    byId('start-simulation').disabled = this.isChanging;
    byId('start-simulation').textContent = this.isChanging ? 'Working\u2026' : 'Start new simulation';
    byId('pause-simulation').disabled = this.isChanging || !['running', 'paused'].includes(phase);
    byId('pause-simulation').textContent = phase === 'paused' ? 'Resume simulation' : 'Pause simulation';
    byId('pause-simulation').setAttribute('aria-pressed', String(phase === 'paused'));
    byId('simulation-paused-banner').hidden = phase !== 'paused';
    byId('stop-simulation').disabled = this.isChanging || phase === 'stopped' || phase === 'failed';
    byId('restart-simulation').disabled = this.isChanging;
    byId('submit-job').textContent = this.isChanging ? 'Working…' : 'Start new simulation';
    byId('job-message').textContent = this.info.error || (this.isChanging
      ? 'Starting real processes can take several seconds. The status above updates as they start.'
      : 'Start new uses these settings and fresh storage. Restart saved keeps the existing job and settings.');
    this.chaos.update(this.info);
    if (this.info.benchmark_running) byId('job-message').textContent = 'A comparison is running. Use Statistics & comparison to view progress or cancel it.';
  }

  async perform(operation, settings = {}) {
    if (!this.info || this.isChanging) return;
    const settingsDialog = byId('settings-dialog');
    if (settingsDialog?.open) settingsDialog.close();
    this.busy = true;
    this.render();
    this.onChanged();
    if (['new', 'restart'].includes(operation)) {
      byId('cluster-title').scrollIntoView({block: 'start',
        behavior: globalThis.matchMedia?.('(prefers-reduced-motion: reduce)').matches ? 'instant' : 'smooth'});
    }
    const progress = {new: 'Starting a new simulation. Previous work stays saved.', stop: 'Stopping the simulation…',
      restart: 'Restarting the simulation…', pause: 'Pausing the coordinator and worker processes…', resume: 'Resuming the simulation…'};
    this.notice(progress[operation]);
    try {
      this.info = await post(`/simulation/${operation}`, {run_id: this.info.run_id, ...settings},
        {signal: AbortSignal.timeout(120000 * (settings.speed_factor || this.info.settings.speed_factor || 1))});
      this.onChanged();
      const completed = {new: 'New simulation started. Workers are rendering the new job.',
        stop: 'Simulation stopped. The dashboard stays open and the work is saved.',
        restart: 'Saved simulation restarted. Finished jobs remain finished; choose Start new simulation to render again.',
        pause: 'Simulation paused. Coordinators, workers and scheduled chaos are paused.',
        resume: 'Simulation resumed. Expired deadlines may trigger elections or retries.'};
      this.notice(completed[operation]);
    } catch (error) {
      this.notice(`${error.message} Check the simulation status before retrying.`, true);
    } finally {
      this.busy = false;
      await this.refresh().catch(() => this.render());
    }
  }
}
