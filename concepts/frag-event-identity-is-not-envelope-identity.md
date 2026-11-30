---
type: belief
id: frag-event-identity-is-not-envelope-identity
provenance: multi-user chat architecture W5 — typed trace events needed transport beside the store op log without smuggling store semantics into them
ts: 2026-11-29
---

Belief: the opdist envelope's `(actor, seq)` is redelivery identity, not
fact identity. Typed first-party trace events therefore move as their
own v2 `op="events"` envelope: the transport collapses echo and
re-broadcast through any hub chain exactly as it does for store ops,
while each carried row dedupes on its own `event_id` (or `natural_key`)
at the receiver.

A partially refused envelope is never marked seen — the sender will
redeliver, and the already-applied rows dedupe by event key, so
per-row refusal costs a retry, never a silent gap or a doubled fact.
Validation refuses malformed frames individually: one bad row does not
poison the rest of the batch, and it does not pretend to have succeeded.
