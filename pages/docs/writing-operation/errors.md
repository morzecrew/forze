---
title: Errors & failures
icon: lucide/triangle-alert
summary: How Forze represents failure, how it propagates, and how it reaches the edge
---

In Forze a failure is a typed value with a **kind**. A handler (or a stage)
raises a `CoreException`; its kind says *what* went wrong; the operation aborts
and its transaction rolls back; and the edge turns it into a response. One model,
end to end.

![A handler raises a typed CoreException; the operation aborts and its transaction rolls back, stage hooks observe the failure without swallowing it, and the edge exposes details or logs them server-side by the kind's egress policy](../_diagrams/light/errors-flow.svg#only-light){ data-src="../_diagrams/light/errors-flow.svg#only-light" }
![A handler raises a typed CoreException; the operation aborts and its transaction rolls back, stage hooks observe the failure without swallowing it, and the edge exposes details or logs them server-side by the kind's egress policy](../_diagrams/dark/errors-flow.svg#only-dark){ data-src="../_diagrams/dark/errors-flow.svg#only-dark" }

## The failure taxonomy

Raise a failure through the `exc` factory — the kind is the method:

```python
from forze.base.exceptions import exc

raise exc.domain("A shipped order is final.")
raise exc.conflict("Email already registered.", code="email_taken")
```

Every `CoreException` carries a `kind`, a human `summary`, a machine `code`
(defaults to `core.<kind>`), and optional `details`. The kinds:

| Kind | Use it for |
|------|------------|
| `validation` | malformed input |
| `domain` | a business rule was violated |
| `precondition` | a required state wasn't met (e.g. a stale revision) |
| `conflict` | the change collides with current state |
| `concurrency` | a transient, retryable contention failure |
| `not_found` | the target doesn't exist |
| `authentication` / `authorization` | who they are / what they may do |
| `configuration` | the app is wired wrong (a startup-time mistake) |
| `infrastructure` | a backing system failed (transient) |
| `throttled` | a rate limit rejected the call (transient — capacity refills) |
| `timeout` | the invocation's [time budget](../running-in-prod/deadlines.md) ran out (final — the budget is spent) |
| `unavailable` | it works, but is switched off right now — a feature flag, a maintenance window (transient) |
| `internal` | an unexpected bug |

## Raising aborts the operation

A raised `CoreException` propagates straight out: the operation stops, the
transaction **rolls back** (no partial writes), and deferred after-commit work
never runs. Stage hooks observe the failure — `finally_` and `on_failure` get to
clean up — but they don't swallow it; the kind reaches the caller intact.

## Outcomes, when you need them

Handlers return their result or raise. When code needs the *outcome* rather than
a raise — a `finally_` hook, say — it receives an `Outcome`: `Success(value)` or
`Failure(exc)`. A cancelled operation (a disconnect, shutdown, the time budget) is a
`Failure` whose `exc` is a `timeout` error, code `operation_cancelled` or
`deadline_exceeded`; `on_failure` does not run for it, and the cancellation still
propagates.

## Two flags every kind carries

Beyond its meaning, each kind has an **egress policy** with two booleans:

- **`expose_details`** — are the details safe to show a caller? (`internal`,
  `authentication`, `authorization`, `configuration`, `infrastructure`,
  `throttled`, `timeout`, and `unavailable` say no.) An error an integration translated from its
  backend's never shows its details, whatever its kind: they describe the failed
  call, and stay on the exception for your code and your logs.
- **`retryable`** — is this transient? Only **`concurrency`**,
  **`infrastructure`**, **`throttled`**, and **`unavailable`** are. This flag is what the
  [resilience](../running-in-prod/resilience.md) retry policies key on — you can only retry a kind
  that declares itself retryable. (`timeout` is deliberately *not* retryable:
  within one invocation the budget is spent; a fresh invocation carries a
  fresh deadline.)

## At the edge

Core stays transport-neutral — it never picks an HTTP status. The
[FastAPI integration](../integrations/fastapi.md) turns a `CoreException` into a response,
exposing details only when the kind's policy allows and logging the rest
server-side. Raise `unavailable` rather than `infrastructure` for something an
operator switched off: it answers 503, but its summary reaches the client and it
is not logged as a server error, since nothing is broken.
