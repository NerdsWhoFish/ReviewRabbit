# Retain confirmed-unsent feedback for hook pickup

- **Status** Proposed

## Decision outcome

After bounded automatic wake attempts that confirmed no handoff, keep the original delivery in a durable claim-only state. Use the same open-delivery index, credential, root, and access checks as ordinary hook pickup. A host that may have accepted the feedback does not qualify: a lost or malformed reply, a failed resume after acceptance, or a broker restart with an in-flight reservation stays unconfirmed and is never replayed automatically.

If newer native activity supersedes a reservation that confirmed no handoff, refund the attempt when saving the result. A fresh Stop may have missed its claim while the reservation was in flight. A confirmed or ambiguous handoff still stands. Codex's [inbound overload rejection](https://github.com/openai/codex/blob/rust-v0.180.0/codex-rs/app-server-transport/src/transport/mod.rs#L232-L255) is a safe miss because the request was not dispatched.

## Context and options

Automatic wake can miss when the connected host or original thread is unavailable. Marking a confirmed miss terminal loses feedback a later hook could have collected. Keeping it pending with no bound repeats native work. A separate retry or fallback queue needs another owner and deduplication contract. Claim-only keeps one record and one arbitration point while stopping automatic sends.

## Consequences

- The review verdict stays independent of delivery. Host acceptance is not proof that a turn consumed the feedback.
- Claim-only feedback pins its review under [the history retention policy](0009-bound-review-history.md) and remains in the open-delivery index until the owner claims and acknowledges it. Abandoned sessions can therefore retain feedback and review snapshots beyond the history window.
- A detached approval without notes remains a five-minute, claim-only notice under the existing expiry rules. It is never sent to the native input queue.
