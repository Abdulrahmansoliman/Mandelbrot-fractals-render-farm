import {byId, post, escapeHTML} from './api.js';

export class NetworkControls {
  constructor(simulation, notice, onChanged) {
    this.simulation = simulation;
    this.notice = notice;
    this.onChanged = onChanged;
    this.state = null;
    this.busy = false;
    this.nodeList = '';
    this.participantList = '';
    this.rulesMarkup = null;
    byId('network-fault-form').addEventListener('submit', event => {
      event.preventDefault();
      this.perform('configure');
    });
    for (const id of ['fault-source', 'fault-target']) {
      byId(id).addEventListener('change', () => { this.loadSelectedRule(); this.render(); });
    }
    byId('isolate-node').addEventListener('click', () => this.perform('isolate'));
    byId('isolate-leader').addEventListener('click', () => this.perform('leader'));
    byId('block-link').addEventListener('click', () => this.perform('block-link'));
    byId('partition-all').addEventListener('click', () => this.perform('partition-all'));
    byId('restore-network').addEventListener('click', () => this.perform('restore'));
    byId('network-rules').addEventListener('click', event => {
      const button = event.target.closest('button[data-remove-rule]');
      if (button && !button.disabled) return this.perform('remove-rule', button.dataset);
    });
    for (const id of ['network-node', 'network-source', 'network-target']) {
      byId(id).addEventListener('change', () => this.render());
    }
  }

  update(state) {
    if (this.state?.run_id === state.run_id && this.state.network?.revision > state.network?.revision) {
      state = {...state, network: this.state.network};
    }
    this.state = state;
    const nodes = state.network?.nodes || [];
    const key = nodes.join(',');
    if (key !== this.nodeList) {
      for (const id of ['network-node', 'network-source', 'network-target']) {
        const select = byId(id);
        const selected = select.value;
        select.replaceChildren(...nodes.map(node => new Option(node, node)));
        select.value = nodes.includes(selected) ? selected : nodes[id === 'network-target' ? 1 : 0] || '';
      }
      this.nodeList = key;
    }
    const participants = [...nodes, ...(state.network?.workers || [])];
    const participantKey = participants.join(',');
    if (participantKey !== this.participantList) {
      for (const [id, values] of [['fault-source', participants], ['fault-target', ['all', ...nodes]]]) {
        const select = byId(id);
        const selected = select.value;
        select.replaceChildren(...values.map(value => new Option(value === 'all' ? 'All coordinators' : value, value)));
        select.value = values.includes(selected) ? selected : values[0] || '';
      }
      this.participantList = participantKey;
    }
    this.render();
  }

  loadSelectedRule() {
    const source = byId('fault-source').value, target = byId('fault-target').value;
    const matches = rule => [rule.source, rule.target].includes(source) && [rule.source, rule.target].includes(target);
    const rule = this.state?.network?.link_faults?.find(matches);
    byId('fault-delay').value = rule?.delay_ms || 0;
    byId('fault-request-loss').value = rule?.request_loss_percent || 0;
    byId('fault-response-loss').value = rule?.response_loss_percent || 0;
    byId('fault-blocked').checked = this.state?.network?.blocked_links?.some(matches) || false;
    byId('fault-error').hidden = true;
  }

  connectionRules() {
    const connections = new Map();
    for (const link of this.state?.network?.blocked_links || []) {
      connections.set(JSON.stringify([link.source, link.target]), {...link, blocked: true});
    }
    for (const rule of this.state?.network?.link_faults || []) {
      const key = JSON.stringify([rule.source, rule.target]);
      connections.set(key, {...connections.get(key), ...rule});
    }
    return [...connections.values()].sort((a, b) => a.source.localeCompare(b.source) || a.target.localeCompare(b.target));
  }

  render() {
    const rules = this.state?.network;
    const sameRun = this.state?.run_id === this.simulation.info?.run_id;
    const available = !!rules && sameRun && this.state.mode === 'raft' && !this.busy && !this.simulation.isChanging && this.simulation.info?.phase !== 'paused';
    const running = available && this.simulation.info?.phase === 'running';
    const isolated = rules?.isolated_nodes || [];
    const links = rules?.blocked_links || [];
    const faults = rules?.link_faults || [];
    const source = byId('network-source').value;
    const target = byId('network-target').value;
    const blocked = links.some(link => [link.source, link.target].includes(source) && [link.source, link.target].includes(target));
    for (const id of ['network-node', 'network-source', 'network-target']) byId(id).disabled = !running;
    byId('isolate-node').disabled = !running || isolated.includes(byId('network-node').value);
    byId('isolate-leader').disabled = !running || !this.state?.leader_id || isolated.includes(this.state.leader_id);
    byId('block-link').disabled = !running || !source || !target || source === target || blocked;
    byId('partition-all').disabled = !running || !!rules?.total_partition;
    byId('restore-network').disabled = !available || (links.length === 0 && faults.length === 0);
    for (const id of ['fault-source', 'fault-target', 'fault-delay', 'fault-request-loss', 'fault-response-loss', 'fault-blocked']) {
      byId(id).disabled = !running;
    }
    byId('apply-faults').disabled = !running || byId('fault-source').value === byId('fault-target').value;
    byId('network-link-help').textContent = source === target ? 'Choose two different coordinators.'
      : blocked ? 'This pair is already blocked in both directions.'
      : 'Blocks both directions between the selected pair. Other links keep their current rules.';
    byId('network-status').textContent = this.busy ? 'Updating network rules...'
      : !rules || !sameRun ? 'Waiting for network rules...'
      : this.state.mode !== 'raft' ? 'Coordinator partitions are available in Raft mode.'
      : links.length ? `${rules.total_partition ? 'Total partition active. No coordinator has a majority. ' : ''}Blocked in both directions: ${links.map(link => `${link.source} ↔ ${link.target}`).join('; ')}.`
      : faults.length ? `Delay or loss rules active on ${faults.length} connection(s).`
      : 'No network faults are configured.';
    byId('network-status').classList.toggle('partition-active', links.length > 0 || faults.length > 0);
    const connections = this.connectionRules();
    byId('open-failures').textContent = `Network & failures${connections.length ? ` (${connections.length})` : ''}`;
    byId('open-failures').classList.toggle('faults-active', connections.length > 0);
    const markup = connections.map(rule => {
      const pair = `${rule.source} ↔ ${rule.target}`;
      const details = [];
      if (rule.blocked) details.push('Blocked in both directions');
      if (rule.delay_ms || rule.request_loss_percent || rule.response_loss_percent) {
        details.push(`${rule.delay_ms} ms each way · ${rule.request_loss_percent}% request loss · ${rule.response_loss_percent}% response loss`);
      }
      return `<li><div><strong>${escapeHTML(pair)}</strong><span>${escapeHTML(details.join(' · '))}</span></div>
        <button type="button" data-remove-rule data-source="${escapeHTML(rule.source)}" data-target="${escapeHTML(rule.target)}"
          aria-label="Remove rule for ${escapeHTML(pair)}" ${running ? '' : 'disabled'}>Remove rule</button></li>`;
    }).join('');
    if (this.rulesMarkup !== markup) {
      byId('network-rules').innerHTML = markup;
      this.rulesMarkup = markup;
    }
  }

  async perform(operation, connection = null) {
    if (this.busy || this.simulation.isChanging || !this.state?.network) return;
    const runId = this.state.run_id;
    if (runId !== this.simulation.info?.run_id) return;
    if (this.state.mode !== 'raft' || (operation !== 'restore' && this.simulation.info?.phase !== 'running')) return;
    const payload = {run_id: runId};
    let path = operation;
    let message;
    if (operation === 'remove-rule') {
      const rule = this.connectionRules().find(rule => rule.source === connection?.source && rule.target === connection?.target);
      if (!rule) return;
      path = 'configure';
      const nodes = this.state.network.nodes;
      payload.source = nodes.includes(rule.target) ? rule.source : rule.target;
      payload.target = nodes.includes(rule.target) ? rule.target : rule.source;
      payload.delay_ms = 0;
      payload.request_loss_percent = 0;
      payload.response_loss_percent = 0;
      payload.blocked = false;
      message = `Removed faults for ${rule.source} ↔ ${rule.target}. Other connections keep their rules.`;
    } else if (operation === 'configure') {
      if (byId('network-fault-form').reportValidity?.() === false) return;
      payload.source = byId('fault-source').value;
      payload.target = byId('fault-target').value;
      payload.delay_ms = Number(byId('fault-delay').value);
      payload.request_loss_percent = Number(byId('fault-request-loss').value);
      payload.response_loss_percent = Number(byId('fault-response-loss').value);
      payload.blocked = !!byId('fault-blocked').checked;
      if (!payload.source || !payload.target || payload.source === payload.target) return;
      message = `Updated network rules for ${payload.source}. Watch the active rules and recorded events below.`;
    } else if (operation === 'block-link') {
      payload.source = byId('network-source').value;
      payload.target = byId('network-target').value;
      if (!payload.source || !payload.target || payload.source === payload.target) return;
      message = `Blocked ${payload.source} ↔ ${payload.target}. Other link rules are unchanged.`;
    } else if (operation === 'partition-all') {
      message = 'Total partition active. Every coordinator pair is blocked. Restore the network to allow new commitments.';
    } else if (operation === 'restore') {
      message = 'All blocks, delays and loss rules cleared. Watch Raft and workers recover.';
    } else if (operation === 'isolate' || operation === 'leader') {
      path = 'isolate';
      payload.node_id = operation === 'leader' ? this.state.leader_id : byId('network-node').value;
      if (!payload.node_id) return;
      if (operation === 'leader') {
        const node = this.state.nodes.find(node => node.node_id === payload.node_id);
        if (node?.state?.role !== 'Leader') return;
        payload.expected_term = node.state.term;
      }
      message = `${payload.node_id} is isolated from other coordinators. Its process is still running.`;
    } else return;
    this.busy = true;
    byId('fault-error').hidden = true;
    this.render();
    try {
      const result = await post(`/network/${path}`, payload);
      if (this.simulation.info?.run_id !== runId) return;
      this.state = {...this.state, network: result};
      if (operation === 'remove-rule' && [payload.source, payload.target].includes(byId('fault-source').value)
          && [payload.source, payload.target].includes(byId('fault-target').value)) this.loadSelectedRule();
      this.notice(message);
      this.onChanged();
    } catch (error) {
      if (this.simulation.info?.run_id !== runId) return;
      byId('fault-error').textContent = error.message;
      byId('fault-error').hidden = false;
      this.notice(error.message, true);
    } finally {
      this.busy = false;
      this.render();
    }
  }
}
