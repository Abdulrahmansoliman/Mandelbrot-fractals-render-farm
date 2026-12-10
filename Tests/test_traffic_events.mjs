import assert from 'node:assert/strict';
import {mergeTrafficEvent, trafficOutcome} from '../dashboard/static/traffic_events.js';

const base = {message_id: 'request-1', sender: 'node_1', receiver: 'node_2'};
const sent = {...base, event_type: 'network.send_started'};
const received = {...base, event_type: 'network.message_received'};
const failed = {...base, event_type: 'network.send_failed', delivery: 'uncertain'};
const replyBlocked = {...base, sender: 'node_2', receiver: 'node_1',
  event_type: 'network.message_blocked', phase: 'reply'};

for (const events of [[sent, received, failed], [failed, received, sent], [received, sent, failed]]) {
  let record;
  events.forEach((event, index) => { record = mergeTrafficEvent(record, event, 100 + index * 100); });
  assert.equal(record.shownAt, 100);
  assert.equal(record.received, true);
  assert.equal(record.failed, true);
  assert.equal(record.blocked, false);
  assert.deepEqual(trafficOutcome(record), {status: 'uncertain', label: 'Received; reply uncertain'});
}

for (const events of [[sent, received, replyBlocked], [replyBlocked, sent, received], [received, replyBlocked, sent]]) {
  let record;
  events.forEach((event, index) => { record = mergeTrafficEvent(record, event, index); });
  assert.equal(record.sender, 'node_1');
  assert.equal(record.receiver, 'node_2');
  assert.equal(record.shownAt, 0, 'Keep a zero first-seen timestamp too');
  assert.equal(record.blocked, false);
  assert.equal(record.replyBlocked, true);
  assert.deepEqual(trafficOutcome(record), {status: 'uncertain', label: 'Received; reply uncertain'});
}

const replyOnly = mergeTrafficEvent(null, replyBlocked, 40);
assert.equal(replyOnly.sender, 'node_1');
assert.equal(replyOnly.receiver, 'node_2');
assert.deepEqual(trafficOutcome(replyOnly), {status: 'uncertain', label: 'Reply uncertain'});

for (const phase of ['send', 'receive']) {
  const blocked = mergeTrafficEvent(null, {...base, event_type: 'network.message_blocked', phase}, 50);
  assert.equal(blocked.sender, 'node_1');
  assert.equal(blocked.receiver, 'node_2');
  assert.deepEqual(trafficOutcome(blocked), {status: 'blocked', label: 'Blocked'});
}
const unsent = mergeTrafficEvent(null, {...failed, delivery: 'not_sent'}, 60);
assert.deepEqual(trafficOutcome(unsent), {status: 'blocked', label: 'Blocked'});

let duplicate = mergeTrafficEvent(null, received, 70);
duplicate = mergeTrafficEvent(duplicate, received, 170);
duplicate = mergeTrafficEvent(duplicate, sent, 270);
assert.equal(duplicate.shownAt, 70, 'Duplicate or late evidence must not restart the pulse');
assert.deepEqual(trafficOutcome(duplicate), {status: 'received', label: 'Received'});

const terminal = mergeTrafficEvent(null, {message_id: 'forward-1', receiver: 'node_2',
  node_id: 'node_1', event_type: 'network.send_failed'}, 80);
assert.equal(terminal.sender, 'node_1', 'A sender-side terminal event can identify its source by recorder node');
assert.equal(terminal.receiver, 'node_2');
assert.deepEqual(trafficOutcome(terminal), {status: 'uncertain', label: 'Reply uncertain'});

const attempts = new Map();
for (const [index, message_id] of ['attempt-1', 'attempt-2'].entries()) {
  const event = {...sent, message_id, operation_id: 'same-operation'};
  attempts.set(message_id, mergeTrafficEvent(attempts.get(message_id), event, 1000 + index * 100));
}
assert.equal(attempts.size, 2, 'Retries with distinct message IDs are separate messages');
assert.equal(attempts.get('attempt-1').shownAt, 1000);
assert.equal(attempts.get('attempt-2').shownAt, 1100);
assert.equal(mergeTrafficEvent(null, {event_type: 'network.send_started'}), null);
assert.equal(mergeTrafficEvent(null, {...base, event_type: 'network.link_available'}), null);
assert.equal(mergeTrafficEvent(null, {...base, event_type: 'raft.committed'}), null);

console.log('Traffic event checks passed: evidence order, reply direction, late/duplicate events, and retry identities.');

const drop = mergeTrafficEvent(null, {...base, event_type: 'network.message_dropped', phase: 'send'}, 50);
assert.deepEqual(trafficOutcome(drop), {status: 'blocked', label: 'Dropped'});
let delayed = mergeTrafficEvent(null, {...base, event_type: 'network.message_delayed', phase: 'send'}, 50);
assert.deepEqual(trafficOutcome(delayed), {status: 'sent', label: 'Delayed'});
delayed = mergeTrafficEvent(delayed, received, 60);
assert.deepEqual(trafficOutcome(delayed), {status: 'received', label: 'Received'});
const lostReply = mergeTrafficEvent(delayed, {...replyBlocked, event_type: 'network.message_dropped'}, 70);
assert.equal(lostReply.sender, 'node_1');
assert.equal(lostReply.receiver, 'node_2');
assert.deepEqual(trafficOutcome(lostReply), {status: 'uncertain', label: 'Received; reply uncertain'});
const delayedReply = mergeTrafficEvent(null, {...replyBlocked, event_type: 'network.message_delayed'}, 80);
assert.equal(delayedReply.sender, 'node_1');
assert.equal(delayedReply.blocked, false);
console.log('Delay and loss events preserve request direction and distinguish dropped requests from uncertain replies.');
