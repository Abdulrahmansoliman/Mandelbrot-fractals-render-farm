import {escapeHTML} from './api.js';

const kinds = {
  failure: ['Failure', '#b42335', 25], restore: ['Restore / restart', '#087464', 39],
  election: ['Election started', '#986000', 53], leader: ['Leader elected', '#7042ad', 67],
  recovery: ['Accepted work', '#2454ac', 81],
};
const n = value => Number(value).toLocaleString(undefined, {maximumFractionDigits: 3});

export function throughputCharts(runs, options = {}) {
  const measured = runs.filter(run => run.timeline?.samples?.length);
  if (!measured.length) return '<p class="empty">Charts appear after each new benchmark run finishes. Older comparisons without recorded chart data are still available in the table.</p>';
  const start = Math.min(0, ...measured.flatMap(run => run.timeline.markers.map(marker => marker.seconds)));
  const end = Math.max(1, ...measured.map(run => run.timeline.duration_seconds));
  const peak = options.cumulative
    ? Math.max(1, ...measured.map(run => run.timeline.accepted_completions))
    : Math.max(1, ...measured.flatMap(run => run.timeline.samples.map(sample => sample.tiles_per_second)));
  const maximum = Math.ceil(peak);
  const x = value => 58 + 634 * (value - start) / (end - start);
  const y = value => 242 - 132 * value / maximum;
  const legend = Object.entries(kinds).map(([, [label, color]]) => `<span style="--marker-color:${color}">${label}</span>`).join('');
  const rows = ['Fault', 'Heal', 'Vote', 'Lead', 'Work'].map((label, index) => `<text class="marker-row" x="49" y="${29 + index * 14}" text-anchor="end">${label}</text>`).join('');
  const charts = measured.map((run, index) => {
    const data = run.timeline;
    const name = options.title || `${run.mode === 'raft' ? 'Raft' : 'Single coordinator'} · trial ${run.trial}`;
    const unit = options.cumulative ? 'Accepted completions' : 'Tiles / second';
    const chartId = `${options.id || 'throughput'}-${index}`;
    const color = run.mode === 'raft' ? '#087464' : '#2454ac';
    let total = 0;
    const values = data.samples.map(sample => options.cumulative ? (total += sample.completed) : sample.tiles_per_second);
    const path = options.cumulative
      ? `M${x(0)},${y(0)} ` + data.samples.map((sample, i) => `H${x(sample.end_seconds)}V${y(values[i])}`).join(' ')
      : data.samples.map((sample, i) => `M${x(sample.start_seconds)},${y(values[i])}H${x(sample.end_seconds)}`).join(' ');
    const joins = options.cumulative ? '' : data.samples.slice(1).map((sample, i) => `M${x(sample.start_seconds)},${y(values[i])}V${y(values[i + 1])}`).join(' ');
    const ticks = Array.from({length: 5}, (_, i) => i / 4);
    const grid = ticks.map(fraction => `<line x1="58" x2="692" y1="${y(fraction * maximum)}" y2="${y(fraction * maximum)}" class="chart-grid"/>
      <text x="49" y="${y(fraction * maximum) + 4}" text-anchor="end">${n(fraction * maximum)}</text>
      <text x="${x(start + (end - start) * fraction)}" y="263" text-anchor="middle">${n(start + (end - start) * fraction)}</text>`).join('');
    const markers = data.markers.map(marker => {
      const style = kinds[marker.kind];
      if (!style) return '';
      return `<g><title>${escapeHTML(`${n(marker.seconds)}s · ${style[0]} · ${marker.node}: ${marker.message}`)}</title>
        <line x1="${x(marker.seconds)}" x2="${x(marker.seconds)}" y1="${style[2]}" y2="242" stroke="${style[1]}" stroke-opacity=".22" stroke-dasharray="3 4"/>
        <circle cx="${x(marker.seconds)}" cy="${style[2]}" r="4" fill="${style[1]}"/></g>`;
    }).join('');
    const events = data.markers.map(marker => `<li><time>${n(marker.seconds)} s</time><span><strong>${escapeHTML(kinds[marker.kind]?.[0] || marker.kind)}</strong> · ${escapeHTML(marker.node)}: ${escapeHTML(marker.message)}</span></li>`).join('');
    const counts = data.network_events || {};
    return `<article class="throughput-card"><h4>${escapeHTML(name)}</h4><p>${escapeHTML(run.status.replaceAll('_', ' '))} · ${n(data.accepted_completions)} recorded accepted completions</p>
      <svg viewBox="0 0 720 295" role="img" aria-labelledby="${chartId}-title ${chartId}-description">
        <title id="${chartId}-title">${escapeHTML(name)}: ${unit}</title>
        <desc id="${chartId}-description">Step chart with event markers in separate rows above the plot. Exact values and events are listed below.</desc>
        ${grid}${rows}<text x="58" y="103">${unit}</text>
        <line x1="${x(0)}" x2="${x(0)}" y1="18" y2="242" stroke="#8995a8" stroke-dasharray="2 4"/>
        ${markers}<path d="${path} ${joins}" fill="none" stroke="${color}" stroke-width="2.5"/>
        <text x="375" y="289" text-anchor="middle">${escapeHTML(options.axis || 'Seconds from worker release (0)')}</text>
      </svg>
      <p class="footnote">Recorded fault events: ${n(counts.delayed || 0)} delays · ${n(counts.dropped_requests || 0)} dropped requests · ${n(counts.dropped_replies || 0)} dropped replies · ${n(counts.blocked || 0)} blocked messages.</p>
      <details class="chart-events"><summary>Event markers (${data.markers.length})</summary><ol>${events || '<li>No failure or election markers recorded.</li>'}</ol></details>
      <details><summary>Throughput data</summary><div class="chart-data"><table class="stats-table"><thead><tr><th>Interval (s)</th><th>Accepted tiles</th><th>Tiles / s</th></tr></thead><tbody>${data.samples.map(sample => `<tr><td>${n(sample.start_seconds)}–${n(sample.end_seconds)}</td><td>${n(sample.completed)}</td><td>${n(sample.tiles_per_second)}</td></tr>`).join('')}</tbody></table></div></details>
    </article>`;
  }).join('');
  return `<p class="footnote">${escapeHTML(options.note || 'Both modes use the same axes. Each step is a one-second bin; the last bin uses its actual duration. Zero is worker release; startup elections appear before zero. Lines end when observation ends. Replica copies and repeated HTTP replies count once; recomputed results after a single-coordinator restart count again. Lost buffered events can undercount these rates.')}</p>
    <div class="chart-legend">${legend}</div><div class="throughput-grid">${charts}</div>`;
}
