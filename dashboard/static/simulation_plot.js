import {escapeHTML} from './api.js';
import {throughputCharts} from './throughput.js?v=simple-graphs-22';

const number = value => Number(value).toLocaleString(undefined, {maximumFractionDigits: 1});

function scale(maximum) {
  const raw = Math.max(1, maximum) / 4;
  const power = 10 ** Math.floor(Math.log10(raw));
  const step = [1, 2, 5, 10].find(value => value * power >= raw) * power;
  const end = Math.ceil(Math.max(1, maximum) / step) * step;
  return {end, ticks: Array.from({length: Math.round(end / step) + 1}, (_, index) => index * step)};
}

function selectedEvents(markers, duration) {
  const major = markers.filter(marker => marker.seconds >= 0
    && ['failure', 'restore', 'leader', 'recovery'].includes(marker.kind));
  const candidates = major.length <= 6 ? major
    : Array.from({length: 6}, (_, index) => major[Math.round(index * (major.length - 1) / 5)]);
  const visible = [];
  for (const marker of candidates) {
    if (!visible.length || marker.seconds - visible.at(-1).seconds >= duration * 0.06) visible.push(marker);
  }
  return {major, visible};
}

export function simulationCharts(data, id = 'simulation') {
  const timeline = data.timeline;
  if (!timeline?.samples?.length) return '<p class="empty">No recorded chart data yet. Use Refresh graphs after job events have been saved.</p>';
  const horizontal = scale(timeline.duration_seconds);
  const vertical = scale(timeline.accepted_completions);
  const x = value => 65 + 620 * value / horizontal.end;
  const y = value => 275 - 185 * value / vertical.end;
  let total = 0;
  const rows = timeline.samples.map(sample => ({...sample, total: total += sample.completed}));
  const path = `M${x(0)},${y(0)} ` + rows.map(row => `H${x(row.end_seconds)}V${y(row.total)}`).join(' ');
  const grid = vertical.ticks.map(value => `<line x1="65" x2="685" y1="${y(value)}" y2="${y(value)}" class="chart-grid"/>
    <text x="52" y="${y(value) + 5}" text-anchor="end">${number(value)}</text>`).join('');
  const ticks = horizontal.ticks.map(value => `<text x="${x(value)}" y="300" text-anchor="middle">${number(value)}</text>`).join('');
  const {major, visible} = selectedEvents(timeline.markers, horizontal.end);
  const markers = visible.map((marker, index) => `<g><title>${escapeHTML(`${number(marker.seconds)} s: ${marker.message}`)}</title>
    <line x1="${x(marker.seconds)}" x2="${x(marker.seconds)}" y1="61" y2="275" stroke="#8995a8" stroke-dasharray="4 5"/>
    <circle cx="${x(marker.seconds)}" cy="47" r="13" fill="#203451"/>
    <text class="graph-marker-number" x="${x(marker.seconds)}" y="52" text-anchor="middle">${index + 1}</text></g>`).join('');
  const events = visible.map(marker => `<li><strong>${number(marker.seconds)} s</strong> — ${escapeHTML(marker.message)}</li>`).join('');
  const runs = [{mode: data.simulation.mode, status: data.outcome, timeline}];
  const detailed = throughputCharts(runs, {id: `${id}-rate`, title: 'Throughput over time',
    axis: 'Seconds from job creation (0)',
    note: `${timeline.note} Bins: ${timeline.bucket_seconds} seconds; the final bin uses its actual duration.`});
  return `<div class="simulation-plots">
    <dl class="stats-cards">
      <div><dt>Recorded duration</dt><dd>${number(timeline.duration_seconds)} s</dd></div>
      <div><dt>Accepted tile results</dt><dd>${number(timeline.accepted_completions)}</dd></div>
      <div><dt>Task reassignments</dt><dd>${data.task_retries == null ? 'Not measured' : number(data.task_retries)}</dd></div>
    </dl>
    <article class="throughput-card simple-progress"><h3>Rendering progress</h3>
      <p>The line rises when tile results are accepted. Flat sections mean no new accepted results.</p>
      <svg viewBox="0 0 720 340" role="img" aria-labelledby="${id}-progress-title ${id}-progress-description">
        <title id="${id}-progress-title">Rendering progress: accepted tile results over time</title>
        <desc id="${id}-progress-description">The cumulative line ends at ${number(timeline.accepted_completions)} results after ${number(timeline.duration_seconds)} seconds. Numbered events are explained below. Exact values are in Progress data.</desc>
        ${grid}${ticks}<text x="65" y="80">Accepted tiles</text>${markers}
        <path d="${path}" fill="none" stroke="#2454ac" stroke-width="3"/>
        <text x="375" y="330" text-anchor="middle">Seconds since job creation</text>
      </svg>
      <p class="footnote">${major.length ? `${visible.length} of ${major.length} major events marked; nearby events are left out to keep the graph readable. All events are in Detailed throughput below.` : 'No major failure or recovery events recorded during this job.'}</p>
      ${events ? `<ol class="graph-key-events">${events}</ol>` : ''}
      <details><summary>Progress data</summary><div class="chart-data"><table class="stats-table"><thead><tr><th>Time (s)</th><th>Total accepted tiles</th></tr></thead><tbody>${rows.map(row => `<tr><td>${number(row.end_seconds)}</td><td>${row.total}</td></tr>`).join('')}</tbody></table></div></details>
    </article>
    <p class="footnote">Recorded accepted work, including demo pacing and downtime. Replica copies count once. Recomputed results after a single-coordinator restart count again. Missing events can undercount progress; this graph does not prove that no results were lost.</p>
    <details class="detailed-throughput"><summary>Detailed throughput and all event markers</summary>${detailed}</details>
  </div>`;
}
