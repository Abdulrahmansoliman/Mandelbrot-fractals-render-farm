from threading import Lock
from contextlib import suppress
import random
import time

import requests


class NetworkFault(requests.ConnectionError):
    def __init__(self, message, delivery):
        super().__init__(message)
        self.delivery = delivery


class FaultyHttpClient:
    def __init__(self, faults=None, events=None):
        self.faults = faults
        self.events = events
        self.reported = {}
        self.lock = Lock()

    def check(self, sender, receiver, phase="send", fields=None):
        if self.faults is None:
            return
        delivery = {"send": "not_sent", "receive": "not_processed", "reply": "uncertain"}[phase]
        try:
            revision = self.faults.blocked_revision(sender, receiver)
        except (OSError, ValueError, TypeError) as error:
            raise NetworkFault("Network rules unavailable; communication withheld", delivery) from error
        if revision is None:
            return
        key = (sender, receiver, phase)
        with self.lock:
            first = self.reported.get(key) != revision
            self.reported[key] = revision
        if self.events:
            details = dict(fields or {})
            details.update(sender=sender, receiver=receiver, phase=phase, delivery=delivery, rule_revision=revision)
            self.events.record("network.message_blocked", f"Partition blocked {sender} -> {receiver} ({phase}); repeated blocks stay in detailed history.",
                               level="WARNING" if first else "DEBUG", **details)
        raise NetworkFault(f"Injected partition blocks {sender} -> {receiver} ({phase})", delivery)

    def post(self, client, url, sender, receiver, fields=None, **kwargs):
        return self._request(client.post, (url,), sender, receiver, fields, kwargs)

    def request(self, client, method, url, sender, receiver, fields=None, **kwargs):
        return self._request(client.request, (method, url), sender, receiver, fields, kwargs)

    def _record_fault(self, kind, message, sender, receiver, phase, policy, fields, **extra):
        key = (sender, receiver, phase, kind)
        with self.lock:
            first = self.reported.get(key) != policy["revision"]
            self.reported[key] = policy["revision"]
        if self.events:
            details = dict(fields or {})
            details.update(sender=sender, receiver=receiver, phase=phase, rule_revision=policy["revision"], **extra)
            self.events.record(kind, message, level="WARNING" if first else "DEBUG", **details)

    def _policy(self, sender, receiver, delivery):
        if self.faults is None:
            return {"revision": 0, "blocked": False}
        try:
            return self.faults.link_policy(sender, receiver)
        except (OSError, ValueError, TypeError) as error:
            raise NetworkFault("Network rules unavailable; communication withheld", delivery) from error

    def _inject(self, sender, receiver, phase, fields, deadline):
        delivery = "not_sent" if phase == "send" else "uncertain"
        self.check(sender, receiver, phase=phase, fields=fields)
        policy = self._policy(sender, receiver, delivery)
        is_response = phase == "reply" or (fields or {}).get("message_type") in ("RequestVoteResult", "AppendEntriesResult")
        rate = policy.get("response_loss_percent" if is_response else "request_loss_percent", 0)
        if rate and random.random() * 100 < rate:
            message = f"Dropped {'response' if is_response else 'request'} {sender} -> {receiver} ({rate:g}% loss rule)."
            self._record_fault("network.message_dropped", message, sender, receiver, phase, policy, fields,
                               delivery=delivery, loss_percent=rate)
            raise NetworkFault(message, delivery)
        delay = policy.get("delay_ms", 0) / 1000
        if not delay:
            return
        self._record_fault("network.message_delayed", f"Delaying {sender} -> {receiver} ({phase}) by {delay:g}s.",
                           sender, receiver, phase, policy, fields, delay_ms=policy["delay_ms"])
        until = time.monotonic() + delay
        while time.monotonic() < until:
            current = self._policy(sender, receiver, delivery)
            self.check(sender, receiver, phase=phase, fields=fields)
            if current["revision"] != policy["revision"] and current.get("delay_ms", 0) != policy["delay_ms"]:
                return
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise NetworkFault("Injected delay exhausted the HTTP timeout", delivery)
            time.sleep(max(0, min(0.05, until - time.monotonic(), remaining)))

    def _request(self, send, args, sender, receiver, fields, kwargs):
        timeout = kwargs.get("timeout", 30)
        budget = sum(timeout) if isinstance(timeout, tuple) else timeout
        deadline = time.monotonic() + (budget if budget is not None else float("inf"))
        self._inject(sender, receiver, "send", fields, deadline)
        headers = dict(kwargs.pop("headers", {}))
        headers["X-Raft-Sender"] = sender
        if self.faults is not None:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise NetworkFault("Injected delay exhausted the HTTP timeout", "not_sent")
            kwargs["timeout"] = tuple(min(value, remaining) for value in timeout) if isinstance(timeout, tuple) else min(timeout or remaining, remaining)
        response = send(*args, headers=headers, **kwargs)
        try:
            self._inject(receiver, sender, "reply", fields, deadline)
            if self.faults is not None and time.monotonic() > deadline:
                raise NetworkFault("HTTP reply arrived after the fault simulation timeout", "uncertain")
        except BaseException:
            with suppress(Exception):
                response.close()
            raise
        return response
