const messageEvents = new Set([
  'network.send_started',
  'network.message_received',
  'network.send_failed',
  'network.message_blocked',
  'network.message_dropped',
  'network.message_delayed',
  'network.http_succeeded',
  'network.http_response',
]);

export function mergeTrafficEvent(previous, event, now = Date.now()) {
  if (!event.message_id || !messageEvents.has(event.event_type)) return null;
  if (previous?.message_id !== event.message_id) previous = null;

  const fault = ['network.message_blocked', 'network.message_dropped'].includes(event.event_type);
  const replyBlocked = fault && event.phase === 'reply';
  const replyEvent = event.phase === 'reply' && (fault || event.event_type === 'network.message_delayed');
  const requestBlocked = (fault && !replyBlocked)
    || (event.event_type === 'network.send_failed' && ['not_sent', 'not_processed'].includes(event.delivery));
  const sender = replyEvent ? event.receiver : event.sender;
  const receiver = replyEvent ? event.sender : event.receiver;
  const senderRecorded = ['network.send_failed', 'network.http_succeeded', 'network.http_response'].includes(event.event_type);

  return {
    ...previous,
    ...event,
    sender: previous?.sender ?? sender ?? (senderRecorded ? event.node_id : undefined),
    receiver: previous?.receiver ?? receiver,
    shownAt: previous?.shownAt ?? now,
    received: !!previous?.received || event.event_type === 'network.message_received',
    failed: !!previous?.failed || event.event_type === 'network.send_failed' || replyBlocked,
    blocked: !!previous?.blocked || requestBlocked,
    replyBlocked: !!previous?.replyBlocked || replyBlocked,
    dropped: !!previous?.dropped || (event.event_type === 'network.message_dropped' && !replyBlocked),
    delayed: !!previous?.delayed || event.event_type === 'network.message_delayed',
  };
}

export function trafficOutcome(event) {
  if (event.dropped) return {status: 'blocked', label: 'Dropped'};
  if (event.blocked) return {status: 'blocked', label: 'Blocked'};
  if (event.received && event.failed) return {status: 'uncertain', label: 'Received; reply uncertain'};
  if (event.received) return {status: 'received', label: 'Received'};
  if (event.failed) return {status: 'uncertain', label: 'Reply uncertain'};
  if (event.delayed) return {status: 'sent', label: 'Delayed'};
  return {status: 'sent', label: 'Sent'};
}
