import {byId, escapeHTML, getJSON, post} from './api.js';
import {throughputCharts} from './throughput.js?v=simple-graphs-22';
import {simulationCharts} from './simulation_plot.js?v=simple-graphs-22';

const number = (value, digits = 3) => value == null ? 'Not measured' : Number(value).toLocaleString(undefined, {maximumFractionDigits: digits});
const card = (label, value) => `<div><dt>${escapeHTML(label)}</dt><dd>${escapeHTML(value)}</dd></div>`;

export class SummaryView {
  constructor(simulation, history) {
    this.simulation = simulation;
    this.history = history;
    this.generation = 0;
    byId('open-summary').addEventListener('click', () => this.open());
    byId('finished-summary').addEventListener('click', () => this.open());
    byId('close-summary').addEventListener('click', () => byId('summary-dialog').close());
    byId('summary-dialog').addEventListener('close', () => { this.generation++; });
    byId('summary-simulation').addEventListener('change', () => this.load());
    byId('refresh-summary').addEventListener('click', () => this.load());
    byId('summary-history').addEventListener('click', () => {
      const id = byId('summary-simulation').value;
      byId('summary-dialog').close();
      this.history.open(id);
    });
  }

  async open(preferred = this.simulation.info?.simulation_id) {
    if (!byId('summary-dialog').open) byId('summary-dialog').showModal();
    const generation = ++this.generation;
    byId('summary-status').textContent = 'Reading saved simulations…';
    byId('summary-metrics').innerHTML = '';
    byId('summary-events').innerHTML = '';
    byId('summary-note').textContent = '';
    try {
      const {simulations} = await getJSON('/dashboard/history');
      if (generation !== this.generation) return;
      byId('summary-simulation').replaceChildren(...simulations.map(item => new Option(
        `${new Date(item.started_at).toLocaleString()} · ${item.mode} · ${item.worker_count} workers · ${item.simulation_id.slice(0, 8)}`, item.simulation_id)));
      if (simulations.some(item => item.simulation_id === preferred)) byId('summary-simulation').value = preferred;
      if (!simulations.length) { byId('summary-status').textContent = 'Start a simulation to record a summary.'; return; }
      await this.load();
    } catch (error) { if (generation === this.generation) byId('summary-status').textContent = error.message; }
  }

  async load() {
    const id = byId('summary-simulation').value;
    if (!id) return;
    const generation = ++this.generation;
    byId('summary-status').textContent = 'Reading main events…';
    byId('summary-metrics').innerHTML = '';
    byId('summary-events').innerHTML = '';
    byId('summary-note').textContent = '';
    try {
      const data = await getJSON(`/dashboard/summary/${id}`);
      if (generation !== this.generation) return;
      this.render(data);
    } catch (error) {
      if (generation !== this.generation) return;
      byId('summary-status').textContent = error.status === 404 ? 'Summary unavailable. If the server is outdated, restart python main.py.' : error.message;
      byId('summary-events').innerHTML = '';
      byId('summary-metrics').innerHTML = '';
    }
  }

  render(data) {
    byId('summary-status').textContent = `${data.recorded_events.toLocaleString()} recorded events → ${data.highlight_count} main events. Showing the latest ${data.highlights.length}. ${data.simulation.sessions.length} session(s).`;
    const metric = data.benchmarks?.[0];
    byId('summary-metrics').innerHTML = [
      card('Job outcome', data.outcome),
      card('Task reassignments', number(data.task_retries, 0)),
      card('Repeated computations started', number(data.duplicate_computations, 0)),
      card('Retried completion confirmed', number(data.completion_reply_retries, 0)),
      card('Leaders elected', data.simulation.mode === 'single' ? 'Not applicable' : number(data.leaders_elected, 0)),
      ...(data.simulation.mode === 'single' ? [] : [card('Election rounds started', number(data.elections_started, 0))]),
      card('Recorded job duration', data.job_duration_seconds == null ? 'Not available yet' : `${number(data.job_duration_seconds)} s`),
      ...(metric ? [card('Missing final results (audit)', number(metric.missing_results, 0)),
        card('Lost committed entries (checkpoint)', metric.mode === 'single' ? 'Not applicable' : number(metric.lost_committed_operations, 0))] : []),
    ].join('');
    byId('summary-note').textContent = [data.measurement_note, ...data.warnings].join(' ');
    byId('summary-events').innerHTML = data.highlights.map(event => `<li><time>${escapeHTML(new Date(event.timestamp).toLocaleTimeString())}</time>
      <div><p><strong>${escapeHTML(event.node_id)}</strong> ${escapeHTML(event.message)}</p><small>${escapeHTML(event.event_type)}</small></div></li>`).join('')
      || '<li class="empty">No major events have been recorded yet.</li>';
  }
}

export class ComparisonView {
  constructor(simulation, summary, notice) {
    this.simulation = simulation;
    this.summary = summary;
    this.notice = notice;
    this.items = [];
    this.generation = 0;
    this.busy = false;
    this.simulationGeneration = 0;
    this.resultsLoaded = false;
    byId('open-statistics').addEventListener('click', () => this.open());
    byId('close-statistics').addEventListener('click', () => byId('statistics-dialog').close());
    byId('statistics-dialog').addEventListener('close', () => { this.generation++; this.simulationGeneration++; clearTimeout(this.timer); });
    byId('statistics-refresh-simulation').addEventListener('click', () => this.loadSimulation());
    byId('statistics-view-summary').addEventListener('click', () => {
      const id = this.simulation.info?.simulation_id;
      if (!id) return;
      byId('statistics-dialog').close();
      this.summary.open(id);
    });
    byId('comparison-form').addEventListener('submit', event => { event.preventDefault(); this.start(); });
    byId('comparison-scenario').addEventListener('change', () => this.configureScenario());
    byId('comparison-select').addEventListener('change', () => this.render());
    byId('comparison-refresh').addEventListener('click', () => this.refresh());
    byId('comparison-cancel').addEventListener('click', () => this.cancel());
    byId('comparison-stop-live').addEventListener('click', async () => { await this.simulation.perform('stop'); this.render(); });
    byId('comparison-table').addEventListener('click', event => {
      const button = event.target.closest('button[data-summary]');
      if (!button) return;
      byId('statistics-dialog').close();
      this.summary.open(button.dataset.summary);
    });
  }

  async open() {
    if (!byId('statistics-dialog').open) byId('statistics-dialog').showModal();
    const form = byId('job-form');
    byId('comparison-workload').textContent = `Uses Simulation settings: ${form.elements.width.value} × ${form.elements.height.value} pixels, tile size ${form.elements.tile_size.value}, ${form.elements.max_iterations.value} iterations, ${form.elements.worker_count.value} workers. Close this window to change those settings. Both modes use normal pace and fresh storage.`;
    this.configureScenario();
    this.render();
    await Promise.all([this.loadSimulation(), this.refresh()]);
  }

  configureScenario() {
    const scenario = byId('comparison-scenario').value;
    byId('comparison-delay-field').hidden = scenario !== 'network_delay';
    byId('comparison-loss-field').hidden = !['request_loss', 'response_loss'].includes(scenario);
    byId('comparison-delay').disabled = byId('comparison-delay-field').hidden;
    byId('comparison-loss').disabled = byId('comparison-loss-field').hidden;
    const notes = {
      network_delay: 'Delay applies to each request and reply on every worker–coordinator link in both modes. Coordinator-to-coordinator links stay normal.',
      request_loss: 'Randomly drop outgoing requests on every worker–coordinator link in both modes. The same percentage is used, not the same random packet sequence.',
      response_loss: 'Randomly discard HTTP replies on every worker–coordinator link after the server handles the request. Workers retry uncertain results.',
      worker_disconnect: 'Disconnect one busy worker from every coordinator. Other workers and coordinator links stay connected.',
      leader_partition: 'Raft only: isolate the current leader from both followers, then heal. Workers and monitoring remain connected. Single coordinator is marked not applicable.',
      total_partition: 'Raft only: block every coordinator pair, then heal. No node has a majority while the partition holds. Single coordinator is marked not applicable.',
    };
    byId('comparison-scenario-note').textContent = notes[scenario] || 'Both modes face the same workload and process failure. Each run uses fresh storage.';
  }

  async loadSimulation() {
    const generation = ++this.simulationGeneration;
    const id = this.simulation.info?.simulation_id;
    byId('statistics-simulation-metrics').innerHTML = '';
    byId('statistics-simulation-charts').innerHTML = '';
    byId('statistics-simulation-note').textContent = '';
    byId('statistics-view-summary').disabled = true;
    byId('statistics-simulation-status').textContent = id ? 'Reading the recorded statistics for your simulation…' : 'Start a simulation to record statistics here.';
    if (!id) return;
    try {
      const data = await getJSON(`/dashboard/summary/${id}`);
      if (generation !== this.simulationGeneration || id !== this.simulation.info?.simulation_id) return;
      const duration = data.job_duration_seconds;
      byId('statistics-simulation-charts').innerHTML = simulationCharts(data, 'statistics-simulation');
      const throughput = duration > 0 && data.completed_tiles != null ? data.completed_tiles / duration : null;
      const mode = data.simulation.mode === 'single' ? 'Single coordinator' : 'Raft';
      byId('statistics-simulation-status').textContent = `${mode} · ${data.simulation.worker_count} workers · ${data.outcome}.`;
      byId('statistics-simulation-metrics').innerHTML = [
        card('Completed tiles', number(data.completed_tiles, 0)),
        card('Recorded job duration (s)', number(duration)),
        card('Recorded tiles / s', number(throughput)),
        card('Task reassignments', number(data.task_retries, 0)),
        card('Repeated computations', number(data.duplicate_computations, 0)),
        card('Winning election rounds (s)', data.simulation.mode === 'single' ? 'Not applicable'
          : (data.election_seconds || []).map(value => number(value)).join(', ') || 'Not measured'),
      ].join('');
      byId('statistics-simulation-note').textContent = [
        'These are recorded statistics for your existing simulation. Duration runs from job creation to its recorded completion and includes demo pacing. It uses a different clock from the controlled comparisons below. Missing-result and committed-log audits are available only in benchmark runs.',
        data.measurement_note, ...(data.warnings || []),
      ].join(' ');
      byId('statistics-view-summary').disabled = false;
    } catch (error) {
      if (generation !== this.simulationGeneration) return;
      byId('statistics-simulation-status').textContent = error.status === 404
        ? 'No saved statistics for this simulation yet. Start a simulation, or choose an earlier one in View summary.'
        : `Could not load simulation statistics: ${error.message} Use Refresh statistics to retry.`;
    }
  }

  async refresh(preferred = byId('comparison-select').value) {
    clearTimeout(this.timer);
    const generation = ++this.generation;
    try {
      const data = await getJSON('/benchmarks');
      if (generation !== this.generation) return;
      this.items = data.benchmarks;
      this.resultsLoaded = true;
      byId('comparison-select').replaceChildren(...this.items.map(item => new Option(
        `${new Date(item.created_at).toLocaleString()} · ${item.settings.scenario.replaceAll('_', ' ')} · ${item.status}`, item.benchmark_id)));
      if (!this.items.length) byId('comparison-select').replaceChildren(new Option('No saved comparisons yet', ''));
      byId('comparison-select').disabled = !this.items.length;
      if (this.items.some(item => item.benchmark_id === preferred)) byId('comparison-select').value = preferred;
      this.render();
    } catch (error) {
      if (generation === this.generation) {
        this.resultsLoaded = false;
        this.render();
        byId('comparison-status').textContent = `${error.message} Restart python main.py if the statistics API has not loaded.`;
      }
    }
    if (generation === this.generation && byId('statistics-dialog').open) this.timer = setTimeout(() => this.refresh(), 2000);
  }

  render() {
    const selected = this.items.find(item => item.benchmark_id === byId('comparison-select').value);
    const active = this.items.find(item => item.status === 'running');
    const liveRunning = this.simulation.info && !['stopped', 'failed'].includes(this.simulation.info.phase);
    byId('comparison-start').disabled = this.busy || !!active || !!liveRunning || !this.simulation.info || !this.resultsLoaded;
    byId('comparison-empty').hidden = !this.resultsLoaded || this.items.length > 0;
    byId('comparison-stop-live').hidden = !liveRunning;
    byId('comparison-status').textContent = active ? `${active.current || 'Starting'} — comparisons run on the server. Closing this window does not stop them.`
      : liveRunning ? 'Pause live view only pauses the display. Click Stop live simulation, then Run comparison, so the live workers do not compete for CPU.'
      : selected ? `Comparison ${selected.status}${selected.error ? ': ' + selected.error : ''}.`
      : this.resultsLoaded ? 'The simulation is stopped. Choose a scenario and click Run comparison to measure both modes.' : 'Loading saved comparisons…';
    byId('comparison-cancel').disabled = !active || this.busy;
    byId('comparison-export').hidden = !selected;
    if (selected) byId('comparison-export').href = `/benchmarks/${selected.benchmark_id}/export`;
    byId('comparison-config').textContent = selected ? `Saved workload: ${selected.settings.job.width} × ${selected.settings.job.height}, tiles ${selected.settings.job.tile_size}px, ${selected.settings.job.max_iterations} iterations, ${selected.settings.worker_count} workers. Real bounds [${selected.settings.job.real_min}, ${selected.settings.job.real_max}], imaginary bounds [${selected.settings.job.imag_min}, ${selected.settings.job.imag_max}]. Scenario: ${selected.settings.scenario.replaceAll('_', ' ')}; failure after ${selected.settings.failure_progress * 100}% completed. Task timeout ${selected.settings.task_timeout}s; restart after ${selected.settings.restart_after}s; run limit ${selected.settings.timeout_seconds}s. ${selected.settings.repetitions} repetition(s).` : '';
    if (selected && ['network_delay', 'request_loss', 'response_loss'].includes(selected.settings.scenario)) {
      byId('comparison-config').textContent += ` Worker-link delay ${selected.settings.delay_ms}ms; loss ${selected.settings.loss_percent}% (only the selected fault applies).`;
    }
    const chartKey = JSON.stringify([selected?.benchmark_id, (selected?.runs || []).map(run =>
      [run.mode, run.trial, run.status, run.timeline?.duration_seconds])]);
    if (chartKey !== this.chartKey) {
      this.chartKey = chartKey;
      byId('comparison-charts').innerHTML = throughputCharts(selected?.runs || []);
    }
    byId('comparison-table').innerHTML = (selected?.runs || []).map(run => `<tr>
      <th scope="row">${run.mode === 'raft' ? 'Raft (3 nodes)' : 'Single coordinator'}<small>Trial ${run.trial}</small></th>
      <td>${escapeHTML(run.status.replaceAll('_', ' '))}${run.error || run.reason ? `<small>${escapeHTML(run.error || run.reason)}</small>` : ''}${run.replicas_caught_up === true ? '<small>All replica checkpoints matched</small>' : ''}</td>
      <td>${number(run.completion_seconds)}</td><td>${number(run.tiles_per_second)}</td>
      <td>${run.mode === 'single' ? 'Not applicable' : (run.election_seconds || []).map(value => number(value)).join(', ') || 'Not measured'}</td>
      <td>${selected.settings.scenario === 'normal' ? 'Not applicable' : number(run.recovery_seconds)}</td>
      <td>${selected.settings.scenario === 'normal' ? 'Not applicable' : number(run.after_restore_seconds)}</td>
      <td>${number(run.task_retries, 0)}</td><td>${number(run.duplicate_computations, 0)}</td>
      <td>${number(run.missing_results, 0)}</td><td>${run.mode === 'single' ? 'Not applicable' : number(run.lost_committed_operations, 0)}</td>
      <td>${number(run.lost_accepted_results, 0)}</td>
      <td>${run.simulation_id ? `<button type="button" data-summary="${escapeHTML(run.simulation_id)}">View summary</button>` : 'Not run'}</td></tr>`).join('')
      || `<tr><td colspan="13">${selected ? (selected.status === 'running'
        ? 'Comparison in progress. Each finished run adds a row here.' : 'No run records were saved for this comparison.')
        : 'No comparison has been run yet. Your existing simulation statistics are above; use Run comparison for a matched single-coordinator and Raft experiment.'}</td></tr>`;
    byId('comparison-warnings').textContent = (selected?.runs || []).flatMap(run => (run.recording_warnings || []).map(warning => `${run.mode}, trial ${run.trial}: ${warning}`)).join(' ');
  }

  async start() {
    if (this.busy || !this.simulation.info || !byId('job-form').reportValidity()) return;
    const values = Object.fromEntries([...new FormData(byId('job-form'))].map(([key, value]) => [key, Number(value)]));
    const {worker_count, task_timeout, speed_factor, ...job} = values;
    const settings = Object.fromEntries([...new FormData(byId('comparison-form'))].map(([key, value]) => [key, key === 'scenario' ? value : Number(value)]));
    byId('comparison-error').textContent = '';
    this.busy = true;
    this.render();
    try {
      const result = await post('/benchmarks', {run_id: this.simulation.info.run_id, job, worker_count, ...settings});
      await this.simulation.refresh();
      await this.refresh(result.benchmark_id);
    } catch (error) { this.notice(error.message, true); byId('comparison-error').textContent = error.message; }
    finally { this.busy = false; this.render(); }
  }

  async cancel() {
    const active = this.items.find(item => item.status === 'running');
    if (!active || this.busy) return;
    this.busy = true;
    this.render();
    try { await post(`/benchmarks/${active.benchmark_id}/cancel`); await this.refresh(); }
    catch (error) { byId('comparison-error').textContent = error.message; }
    finally { this.busy = false; this.render(); }
  }
}
