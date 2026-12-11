import {byId, escapeHTML} from './api.js';
import {raftTrafficPath, workerTrafficPath} from './traffic.js?v=curved-messages-6';
import {TrafficEffects} from './traffic_effects.js?v=demo-pace-8';
import {mergeTrafficEvent, trafficOutcome} from './traffic_events.js?v=network-faults-10';
import {LocalTaskView, taskCounts} from './local_tasks.js?v=idempotency-26';

export class ClusterView {
  constructor(onSelect, onRetry = null, onResend = null) {
    this.onSelect = onSelect;
    this.cards = new Map();
    this.messages = new Map();
    this.effects = new TrafficEffects(byId('traffic'));
    this.trafficPaused = false;
    this.state = null;
    this.selected = null;
    this.localTasks = new LocalTaskView(onRetry, onResend);
    byId('inspector-close').addEventListener('click', () => this.closeInspector());
    byId('inspector').addEventListener('cancel', event => {
      event.preventDefault();
      this.closeInspector();
    });
    byId('traffic-mode').addEventListener('change', () => this.drawTraffic());
    new ResizeObserver(() => this.drawTraffic()).observe(byId('cluster-stage'));
    setInterval(() => this.drawTraffic(), 500);
  }

  closeInspector() {
    const card = this.cards.get(this.selected);
    this.selected = null;
    this.onSelect('');
    this.render(this.state);
    card?.querySelector('.entity-name').focus({preventScroll: true});
  }

  card(id, kind) {
    if (this.cards.has(id)) return this.cards.get(id);
    const card = document.createElement('article');
    card.className = kind === 'nodes' ? 'node-card' : 'worker-card';
    card.dataset.endpoint = id;
    const identity = `<div class="entity-heading"><button class="entity-name"></button><span class="role"></span></div>`;
    card.innerHTML = `${identity}${kind === 'nodes' ? `
      <div class="node-meta"><span class="node-term"></span><span class="fault-label" hidden></span></div>
      <dl class="node-counts">
        <div><dt>Log</dt><dd class="log-length"></dd></div>
        <div><dt>Commit</dt><dd class="commit-length"></dd></div>
        <div><dt>Applied</dt><dd class="applied-length"></dd></div>
      </dl>
      <section class="local-task-summary" aria-label="Local task state">
        <h4>Local task state</h4>
        <dl class="local-task-counts"></dl>
      </section>` : `<p class="facts"></p>`}
      <div class="entity-actions">
      <button class="danger" data-action="kill">Kill</button><button data-action="restart">Restart</button></div>`;
    const title = card.querySelector('.entity-name');
    title.textContent = id;
    title.setAttribute('aria-controls', 'inspector');
    title.setAttribute('aria-haspopup', 'dialog');
    title.addEventListener('click', () => {
      this.selected = id;
      if (this.selected && kind === 'workers' && byId('traffic-mode').value === 'raft') {
        byId('traffic-mode').value = 'workers';
      }
      this.onSelect(this.selected || '');
      this.render(this.state);
      const panel = byId('inspector');
      if (!panel.open) panel.showModal();
      byId('inspector-title').focus({preventScroll: true});
    });
    for (const button of card.querySelectorAll('[data-action]')) {
      button.dataset.kind = kind;
      button.dataset.id = id;
      button.setAttribute('aria-label', `${button.textContent} ${id}`);
    }
    byId(kind).append(card);
    this.cards.set(id, card);
    return card;
  }

  updateCard(card, alive, role) {
    card.classList.toggle('stopped', alive === false);
    card.classList.toggle('leader', role === 'Leader');
    card.classList.toggle('selected', card.dataset.endpoint === this.selected);
    card.querySelector('.entity-name').setAttribute('aria-pressed', card.dataset.endpoint === this.selected);
    card.querySelector('.role').textContent = role;
    for (const button of card.querySelectorAll('[data-action]')) {
      if (!button.dataset.busy) button.disabled = this.state.controls_disabled
        || (this.state.simulation_phase && this.state.simulation_phase !== 'running')
        || (button.dataset.action === 'kill' ? alive !== true : alive !== false);
    }
  }

  render(state) {
    if (!state) return;
    this.state = state;
    const ids = new Set([...state.nodes.map(node => node.node_id), ...Object.keys(state.workers)]);
    for (const [id, card] of this.cards) {
      if (!ids.has(id)) { card.remove(); this.cards.delete(id); }
    }
    const nodes = [...state.nodes].sort((a, b) => a.node_id.localeCompare(b.node_id));
    for (const [index, node] of nodes.entries()) {
      const local = node.state;
      const role = local?.role || (node.startup_state === 'not_started' ? 'Waiting to start'
        : node.startup_state === 'starting' ? 'Starting' : node.alive === null ? 'Status unknown'
          : node.alive ? 'No status reply' : 'Stopped');
      const card = this.card(node.node_id, 'nodes');
      this.updateCard(card, node.alive, role);
      card.querySelector('.node-term').textContent = local ? `Term ${local.term ?? '—'}` : 'Status unavailable';
      for (const [field, selector] of [['log_length', '.log-length'], ['commit_length', '.commit-length'], ['applied_length', '.applied-length']]) {
        card.querySelector(selector).textContent = local?.[field] ?? '—';
      }
      card.querySelector('.local-task-counts').innerHTML = taskCounts(local);
      card.dataset.position = index;
      card.style.order = index;
      const isolated = state.network?.isolated_nodes.includes(node.node_id);
      card.classList.toggle('partitioned', !!isolated);
      card.querySelector('.fault-label').hidden = !isolated;
      card.querySelector('.fault-label').textContent = isolated ? 'Isolated' : '';
    }
    byId('workers').style.setProperty('--worker-columns', Math.min(4, Math.max(1, Object.keys(state.workers).length)));
    for (const [id, process] of Object.entries(state.workers)) {
      const task = state.preview?.tasks.find(task => task.status === 'RUNNING' && task.worker_id === id);
      const finished = process.exit_code === 0 && state.preview?.tasks.length > 0
        && state.preview.counts.PENDING === 0 && state.preview.counts.RUNNING === 0;
      const role = process.alive ? (task ? 'Assigned' : 'Online') : finished ? 'Finished' : 'Stopped';
      const card = this.card(id, 'workers');
      this.updateCard(card, process.alive, role);
      card.querySelector('.facts').textContent = task ? `Task ${task.task_id} · attempt ${task.attempt}` : 'No active assignment observed';
    }
    const responding = state.nodes.filter(node => node.reachable).length;
    byId('cluster-summary').textContent = `${responding}/${state.nodes.length} responding to the monitor. Observed leader: ${state.leader_id || 'none'}.`;
    if (state.simulation_phase === 'paused') byId('cluster-summary').textContent = 'Simulation paused. Showing the last snapshot before pause.';
    const health = byId('cluster-health');
    const stopped = state.nodes.filter(node => node.alive === false).length;
    health.hidden = false;
    health.textContent = ['starting', 'restarting', 'electing', 'creating_job'].includes(state.simulation_phase)
      ? 'Watching startup and the first election. Process controls become available when startup finishes.'
      : state.simulation_phase === 'paused' ? 'Coordinators and workers are suspended. Resume simulation to continue.'
      : !state.nodes.length ? 'No processes started. Open Configure run to start a simulation.'
      : state.simulation_phase === 'stopped' ? 'Simulation stopped. Use Restart saved simulation to recover this work, or Start new simulation for a fresh job.'
      : stopped > state.nodes.length - (Math.floor(state.nodes.length / 2) + 1) ? 'Too few coordinators are running for a majority. Restart stopped nodes to allow Raft to commit work.'
      : state.nodes.some(node => node.alive === null) ? 'Some container statuses are unavailable. Retrying checks automatically; this does not confirm a stopped node.'
      : !state.leader_id ? 'Waiting for an elected leader. Watch the election events below.'
      : state.preview?.tasks.length && state.preview.counts.COMPLETED === state.preview.tasks.length
        ? 'Image finished. Coordinators keep running; start a new simulation to render another image.' : '';
    health.hidden = !health.textContent;
    health.classList.toggle('finished', health.textContent.startsWith('Image finished.'));
    const killLeader = byId('kill-leader');
    if (!killLeader.dataset.busy) killLeader.disabled = state.controls_disabled || !state.leader_id;
    this.renderInspector();
    this.drawTraffic();
  }

  renderInspector() {
    const panel = byId('inspector');
    if (!this.selected && panel.open) panel.close();
    panel.hidden = !this.selected;
    const node = this.state.nodes.find(node => node.node_id === this.selected);
    let title = 'Inspect a node or worker';
    let detail = 'Select its name to see local state and filter the timeline.';
    if (node) {
      title = node.node_id;
      detail = node.state
        ? `${node.state.role}, term ${node.state.term ?? '—'}. Local leader: ${node.state.leader_id || 'unknown'}.\nSaved ${node.state.log_length ?? '—'} entries; committed ${node.state.commit_length ?? '—'}; applied ${node.state.applied_length ?? '—'}.\nQueue: ${Object.entries(node.state.counts).map(([name, count]) => `${count} ${name.toLowerCase()}`).join(', ')}.\nObserved ${new Date(node.state.observed_at).toLocaleTimeString()}.`
        : node.error;
    } else if (this.selected && this.state.workers[this.selected]) {
      title = this.selected;
      const worker = this.state.workers[this.selected];
      const task = this.state.preview?.tasks.find(task => task.status === 'RUNNING' && task.worker_id === this.selected);
      detail = `Process ${worker.pid}: ${worker.alive ? 'running' : 'stopped'}.\n` +
        (task ? `Assigned task ${task.task_id}, attempt ${task.attempt}. The assignment remains until completion or committed expiry.` : 'No active assignment in the latest observed queue.');
    }
    panel.querySelector('h3').textContent = title;
    panel.querySelector('p').textContent = detail;
    this.localTasks.update(node, this.state);
  }

  recordEvents(events) {
    for (const event of events) {
      if (Date.now() - Date.parse(event.timestamp) > 5000) continue;
      const previous = this.messages.get(event.message_id);
      const message = mergeTrafficEvent(previous, event);
      if (message) this.messages.set(event.message_id, message);
    }
    this.drawTraffic();
  }

  setTrafficPaused(paused) {
    this.trafficPaused = paused;
    if (paused) this.effects.clear();
  }

  setPace(factor) {
    this.effects.speedFactor = [1, 3, 6].includes(factor) ? factor : 1;
  }

  resetTraffic() {
    this.messages.clear();
    this.effects.clear(true);
    this.drawTraffic();
  }

  endpoint(value) {
    if (this.cards.has(value)) return this.cards.get(value);
    const node = this.state?.nodes.find(node => node.url.replace(/\/$/, '') === value?.replace(/\/$/, ''));
    return node ? this.cards.get(node.node_id) : null;
  }

  drawTraffic() {
    for (const [id, event] of this.messages) {
      if (Date.now() - event.shownAt > 15000) this.messages.delete(id);
    }
    const svg = byId('traffic');
    const bounds = byId('cluster-stage').getBoundingClientRect();
    svg.setAttribute('viewBox', `0 0 ${bounds.width} ${bounds.height}`);
    const rows = [];
    const mode = byId('traffic-mode').value || 'all';
    const paths = new Set();
    const routes = [];
    for (const event of [...this.messages.values()].reverse()) {
      if (Date.now() - event.shownAt > 10000) continue;
      const from = this.endpoint(event.sender);
      const to = this.endpoint(event.receiver);
      if (!from || !to || from === to) continue;
      const workerMessage = !!this.state?.workers && (Object.hasOwn(this.state.workers, from.dataset.endpoint)
        || Object.hasOwn(this.state.workers, to.dataset.endpoint));
      if ((mode === 'raft' && workerMessage) || (mode === 'workers' && !workerMessage)) continue;
      if (this.selected && ![from.dataset.endpoint, to.dataset.endpoint].includes(this.selected)) continue;
      const key = `${from.dataset.endpoint}:${to.dataset.endpoint}`;
      if (paths.has(key)) continue;
      paths.add(key);
      const {status, label: outcome} = trafficOutcome(event);
      const color = {sent: '#2454ad', received: '#167044', uncertain: '#925700', blocked: '#af2939'}[status];
      const names = {AppendEntries: 'Replicate', AppendEntriesResult: 'Log ACK', RequestVote: 'Vote request',
        RequestVoteResult: 'Vote reply', TaskRequest: 'Task request', TaskCompletion: 'Result',
        '/tasks/request': 'Task request', '/tasks/complete': 'Result'};
      const type = event.heartbeat ? 'Heartbeat' : (names[event.message_type || event.path] || event.message_type || 'HTTP');
      const route = `${from.dataset.endpoint} → ${to.dataset.endpoint}`;
      rows.push(`<li><span class="message-route">${escapeHTML(route)}</span><span>${escapeHTML(type)}</span><span class="message-outcome ${status}">${outcome}</span></li>`);
      routes.push({from, to, workerMessage, status, color, type, outcome, route, key, event});
    }
    const workerLimit = Math.min(3, Math.max(1, Math.floor(bounds.width / 150)));
    const workerRoutes = routes.filter(route => route.workerMessage).slice(0, workerLimit);
    workerRoutes.sort((a, b) => a.route.localeCompare(b.route));
    const pulses = [];
    for (const route of routes) {
      const {from, to, workerMessage, status, color, type, outcome} = route;
      const lane = workerRoutes.indexOf(route);
      if (workerMessage && lane === -1) continue;
      const path = workerMessage
        ? workerTrafficPath(from.getBoundingClientRect(), to.getBoundingClientRect(), bounds,
          Object.hasOwn(this.state.workers, from.dataset.endpoint), byId('workers').getBoundingClientRect(),
          byId('nodes').getBoundingClientRect(), lane, workerRoutes.length)
        : raftTrafficPath(from.getBoundingClientRect(), to.getBoundingClientRect(), bounds,
          Number(from.dataset.position), Number(to.dataset.position));
      if (!path) continue;
      let markup = `<path class="message-halo" d="${path.d}"/>`;
      markup += `<path class="message" d="${path.d}" stroke="${color}" ${['uncertain', 'blocked'].includes(status) ? 'stroke-dasharray="7 5"' : ''} marker-end="url(#arrow-${status})"><title>${escapeHTML(`${route.route}: ${type} · ${outcome}`)}</title></path>`;
      const maxCharacters = Math.min(18, Math.floor((path.labelWidth || 144) / 7));
      const shortType = type.length > maxCharacters ? `${type.slice(0, maxCharacters - 1)}…` : type;
      const halfWidth = shortType.length * 3.5;
      const anchor = path.label.x - halfWidth < 4 ? 'start'
        : path.label.x + halfWidth > bounds.width - 4 ? 'end' : 'middle';
      markup += `<g class="message-label" transform="translate(${path.label.x},${path.label.y})">
        <text text-anchor="${anchor}" dy="-6" fill="${color}">${escapeHTML(shortType)}</text></g>`;
      markup += `<circle class="message-dot" r="4" cx="${path.start.x}" cy="${path.start.y}" fill="${color}"/>`;
      pulses.push({key: route.key, id: route.event.message_id, shownAt: route.event.shownAt,
        received: route.event.received, blocked: route.event.blocked, markup});
    }
    if (this.trafficPaused || document.hidden) this.effects.clear();
    else this.effects.sync(pulses);
    byId('traffic-list').innerHTML = rows.join('') || '<li class="empty">No recent messages in this view.</li>';
    byId('traffic-overflow').hidden = routes.filter(route => route.workerMessage).length <= workerRoutes.length;
    byId('traffic-overflow').textContent = `Showing ${workerLimit} recent worker links. Select a worker to focus its messages; the list includes the other links.`;
  }
}
