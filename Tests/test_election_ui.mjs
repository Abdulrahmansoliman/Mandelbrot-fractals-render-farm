import assert from 'node:assert/strict';

const elements = new Map();
globalThis.document = {
  getElementById(id) {
    if (!elements.has(id)) elements.set(id, {textContent: '', innerHTML: ''});
    return elements.get(id);
  },
};

const {ElectionTrail} = await import('../dashboard/static/election.js');
const trail = new ElectionTrail();
const summary = elements.get('election-summary');
const list = elements.get('election-list');
const event = (id, type, cursor, term = 1, node = 'node_1') => ({
  event_id: id, event_type: `raft.${type}`, cursor, term, node_id: node,
  timestamp: '2026-01-01T10:00:00.001+00:00', message: `${type}: ${id}`, level: 'INFO',
});

assert.equal(summary.textContent, 'Waiting for the first election');
trail.add([event('split-start', 'election_started', 1)]);
assert.equal(summary.textContent, 'node_1 started an election in term 1');
trail.add([event('winner', 'leader_elected', 10, 2, 'node_2')]);
assert.equal(summary.textContent, 'node_2 elected leader in term 2');
trail.add([
  event('late-split-vote', 'vote_decided', 2, 1, 'node_3'),
  event('new-term', 'stepped_down', 5, 2),
  event('winner-start', 'election_started', 6, 2, 'node_2'),
  event('winner-vote', 'vote_counted', 9, 2, 'node_2'),
  event('followed', 'leader_followed', 11, 2, 'node_3'),
]);
assert.deepEqual(trail.events.map(item => item.event_id),
  ['split-start', 'late-split-vote', 'new-term', 'winner-start', 'winner-vote', 'winner', 'followed']);
assert.match(list.innerHTML, /<time datetime="2026-01-01T10:00:00.001\+00:00">/);
assert.match(list.innerHTML, /<strong>node_3<\/strong>/);
assert.ok(list.innerHTML.indexOf('data-event="winner-vote"') < list.innerHTML.indexOf('data-event="winner"'));
assert.equal(summary.textContent, 'node_2 elected leader in term 2');

trail.add([event('winner', 'leader_elected', 10, 2, 'node_2'),
  event('same-page', 'vote_decided', 8, 2), event('same-page', 'vote_decided', 8, 2)]);
assert.equal(trail.events.filter(item => item.event_id === 'winner').length, 1);
assert.equal(trail.events.filter(item => item.event_id === 'same-page').length, 1);
const initialIds = trail.events.map(item => item.event_id);
trail.add([event('later-start', 'election_started', 12, 3), event('later-leader', 'leader_elected', 13, 3)]);
trail.add(Array.from({length: 1500}, (_, i) => ({...event(`noise-${i}`, 'heartbeat', 14 + i),
  event_type: i % 2 ? 'network.send_started' : 'task.completed'})));
assert.deepEqual(trail.events.map(item => item.event_id), initialIds);
assert.equal(summary.textContent, 'node_2 elected leader in term 2');
assert.doesNotMatch(list.innerHTML, /later-start|later-leader|noise-/);

trail.reset();
trail.add([event('premature-new-term', 'election_started', 20, 3), event('first-winner', 'leader_elected', 10, 2)]);
assert.deepEqual(trail.events.map(item => item.event_id), ['first-winner']);
trail.add([event('earliest-winner', 'leader_elected', 5, 1, 'node_3')]);
assert.deepEqual(trail.events.map(item => item.event_id), ['earliest-winner']);
assert.equal(summary.textContent, 'node_3 elected leader in term 1');

trail.reset();
trail.add(Array.from({length: 80}, (_, i) => event(`split-${i}`, i ? 'vote_decided' : 'election_started', i + 1)));
trail.add([event('eventual-winner', 'leader_elected', 100, 2, 'node_2')]);
assert.equal(trail.events.length, 60);
assert.equal(trail.events[0].event_id, 'split-0');
assert.equal(trail.events.at(-1).event_id, 'eventual-winner');
assert.equal(summary.textContent, 'node_2 elected leader in term 2');

trail.reset();
trail.add([{...event('unsafe"<id>', 'election_started', 1, 1, '<img src=x onerror=alert(1)>'),
  timestamp: '"><svg onload=alert(1)>', message: '<script>bad()</script> & "quoted"'}]);
assert.doesNotMatch(list.innerHTML, /<script>|<img|<svg/);
assert.match(list.innerHTML, /&lt;script&gt;bad\(\)&lt;\/script&gt; &amp; &quot;quoted&quot;/);
assert.match(list.innerHTML, /data-event="unsafe&quot;&lt;id&gt;"/);
assert.equal(summary.textContent, '<img src=x onerror=alert(1)> started an election in term 1');
trail.reset();
assert.equal(trail.events.length, 0);
assert.equal(trail.firstLeader, null);
assert.equal(summary.textContent, 'Waiting for the first election');
assert.doesNotMatch(list.innerHTML, /unsafe|script/);
trail.add([event('fresh-winner', 'leader_elected', 1, 5)]);
assert.equal(summary.textContent, 'node_1 elected leader in term 5');

console.log('Election UI checks passed: retained first election, late arrivals, deduplication, bounded memory, escaped text, and reset.');
