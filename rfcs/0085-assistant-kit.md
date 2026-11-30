# RFC 0085 — Assistant kit: a usage budget, streamed operations and a conversation store

- **Status:** 📝 Draft — proposed 2026-11-30, not scheduled. P1a and P1b are independent single
  PRs; each later phase is one PR, gated as §12 lists.
- **Scope:** Two standalone pieces and one kit, all additive.
  - **A usage budget** (P1a): `CounterBudget` in `forze_kits.scopes`, a per-subject, per-day
    budget over a counter the app already has. A unit of work reserves a share with one atomic
    increment, which is also the admission check, and settles it with one more when it ends.
  - **Streamed operations** (P1b, P2): `open_operation_stream` in core execution, beside
    `run_operation`, keeps an operation open while its body streams. The body then runs inside
    the operation's deadline, drain slot, read-only flag, hooks and audit, and a failure before
    the first byte still answers with an ordinary status. A `stream=` field on `RouteBinding`
    lets the generated FastAPI routes serve such an operation. P2 moves forze's own streamed
    download routes onto it.
  - **The assistant kit** (P3–P5): `forze_kits.integrations.assistant`, a conversation store
    whose rows name no SDK type, a server-side history rebuild, and a summary once a
    conversation passes a token threshold. PydanticAI's message types are reached only through
    one adapter module behind a new `pydantic-ai` extra.

  Core forze gains no chat vocabulary: no port, contract, context accessor or message type. The
  kit runs no loop. It calls no model itself, chooses no tool and holds no prompt; the agent run,
  the tool palette and the reply's wire format stay with the app and its SDK. Not covered: a turn
  runner, a tool-palette adapter, SDKs other than PydanticAI, token streaming through the
  inference seam, the AI SDK stream protocol itself, and streaming over MCP or the CLI (§8).
- **Related:**
  - [`src/forze/application/execution/operations/run/invoke.py`](../src/forze/application/execution/operations/run/invoke.py)
    (`run_operation` `:362`; the deadline in `ResolvedOperation._run` `:92-155`; the drain gate
    and read-only flag in `__call__` `:161-275`) and
    [`run/plan.py:78-123`](../src/forze/application/execution/operations/run/plan.py)
    (`_run_scope_body`, where `finally` hooks build their outcome);
  - [`descriptors.py:61`](../src/forze/application/execution/operations/descriptors.py)
    (`OperationDescriptor.streams`);
  - [`src/forze_fastapi/routes/_attach.py`](../src/forze_fastapi/routes/_attach.py)
    (`RouteBinding` `:136`, `_operation_runner` `:303`, `attach_operation_routes` `:880`, the
    `streams` refusal `:1029`), [`storage.py`](../src/forze_fastapi/routes/storage.py)
    (`streamed_download_response` `:546`, `_streaming_download_endpoint` `:579`) and
    [`stored_file.py:94`](../src/forze_fastapi/routes/stored_file.py);
  - [`src/forze/application/execution/context/drain.py`](../src/forze/application/execution/context/drain.py)
    (in-flight accounting for shutdown);
  - [`src/forze/application/hooks/audit/plans.py`](../src/forze/application/hooks/audit/plans.py)
    (`Audited`, `_AuditFinally` `:233-266`);
  - [`src/forze/application/contracts/counter/ports.py`](../src/forze/application/contracts/counter/ports.py)
    and [`expiry.py:76`](../src/forze/application/contracts/counter/expiry.py)
    (`counter_capabilities`);
  - [`src/forze/application/contracts/inference/metering.py`](../src/forze/application/contracts/inference/metering.py)
    (`InferenceUsage`, `InferenceMeter`);
  - [`src/forze_kits/integrations/agent_tools/`](../src/forze_kits/integrations/agent_tools/__init__.py)
    (the operation-tool bridge) and
    [`src/forze_kits/integrations/proposal/`](../src/forze_kits/integrations/proposal/__init__.py)
    (a kit whose model work arrives through a callable the app passes);
  - [`src/forze_fastapi/exceptions.py:215-295`](../src/forze_fastapi/exceptions.py)
    (`retry_at` becomes `Retry-After`);
  - [RFC 0022](0022-sensitive-egress-gate.md) §2 and rows 3, 4 and 6 (the AI doctrine),
    [RFC 0006](0006-llm-adapters-token-streaming.md) (its Scope puts conversation state in
    "app/kits territory"), [RFC 0023](0023-operation-tool-bridge.md) (operations as tools),
    [RFC 0060](0060-audit-spec.md) (audit), [RFC 0066](0066-storage-guarantees.md) (declared
    uniqueness).
- **Origin:** Two services built on forze each carry their own copy of one chat-assistant stack:
  a conversation store, a history rebuilt on the server and summarized past about 100,000
  tokens, a daily token budget, and a streamed reply route. Both pin `pydantic-ai-slim==2.61.0`
  and stream the AI SDK v6 UI message format. The copies have drifted apart in small ways (§2).

---

## 1. Summary

- **Take the two general pieces first.** Neither is about chat, and each passes RFC 0022's
  test ("would this exist if LLMs didn't?").
  - The **budget** fits anything metered per subject per day: tokens, export rows, API credits.
    `reserve` is one atomic `incr` that also admits; `settle` is one `incr` or `decr` of what
    was spent minus what was held (§5.2).
  - **Streamed operations** fix a gap forze already has, not one the services made. Its own
    download routes return a stream that "outlives the invocation"
    ([`storage/handlers.py:189-195`](../src/forze_kits/aggregates/storage/handlers.py)). The body
    therefore runs with no deadline, no drain slot and no read-only flag, and the audit row is
    written before the first byte. The runner runs the operation in a child task, with a pump as
    its innermost handler that feeds a zero-buffer channel, so everything the operation binds
    covers the body (§5.3).
- **Then the kit.** Both services already store the same SDK-neutral rows: conversations,
  messages, steps and tool calls. PydanticAI appears only where those rows are turned into
  `ModelMessage`s and where stream events are turned into rows. The kit keeps the rows neutral
  and puts those two mappings in one adapter module behind an optional extra (§5.5, §5.6).
- **The kit does not reverse "not a chat surface".** That sentence describes the tool bridge,
  which stays tool vocabulary. What the kit narrows is RFC 0022's line that a messages and memory
  surface "belongs to the app". RFC 0006 already says "app/kits territory". §5.1 gives the exact
  row to append to RFC 0022 and the two docs sentences to change. They land with P3, the first
  phase that stores a conversation.
- **The turn stays app code.** Running the agent, wrapping up at the limits, and deciding what a
  tool's result shows the user are the loop, and the two services already differ there. The kit
  ships the parts, which take each service's turn module from 700–880 lines to a few hundred
  (§5.8).

## 2. Motivation

**The duplicated stack.** Measured 2026-11-30 in the two services. Line similarity is
`difflib.SequenceMatcher` over lines.

| Part | Service A | Service B | Line similarity |
|---|---|---|---|
| Store: models and specs for four collections | 333 | 289 | same fields, two differ (below) |
| History rebuild and compaction (`history.py`) | 339 | 314 | 0.62 |
| Daily token budget (`budget.py`) | 133 | 101 | 0.54 |
| Turn: save, record, stream, finish (`turn.py`) | 882 | 703 | 0.61 |
| Routes and conversation operations | 274 | 156 + 246 | — |
| **Four parts together** | **≈1,960** | **≈1,810** | |
| Agent, tool palette, prompt (app policy, stays) | 556 | 632 | — |

Both stores hold the same four collections. A conversation carries its owner, title,
`last_message_at`, `summary` and `summarized_through`. A message carries its conversation, `seq`,
role, text, status (`streaming`, `complete`, `stopped` or `failed`), error code, model and three
token counts. A step is one model request: reasoning, text and input tokens. A tool call carries
the model's call id, the operation, its arguments, the result, an error flag and code, and a
duration. They differ in two fields. Service A soft-deletes conversations, and Service B keeps a
tool's whole result for the client beside the cut copy the model read. No field holds a
PydanticAI type.

**Where they drifted.** Each difference below is a decision one copy made and the other did not:

- **Budget.** Service A gives each day's counter a two-day TTL; Service B lets dated keys stay.
  Service A puts the reset instant in `details` so forze turns it into `Retry-After`; Service B
  writes it into the message text.
- **History reads.** Service A batches its `$in` reads of steps and tool calls; Service B reads
  them in one query each, unbounded.
- **Limits.** When a turn runs out of requests or time, Service A makes one last request without
  tools to answer from what the calls returned. Service B fails the turn.
- **Language.** The summary prompt and the transcript labels are in a different language in each
  service.

**The streamed body runs outside its operation.** Service B starts a turn through its registry,
so the start is governed, and then returns `StreamingResponse(stream_turn(turn))`. Service A's
chat route never enters the registry. In both, the body runs after the operation (or the route)
has returned, and both stream functions bind the identity again by hand. Service B binds the
tenant too, with the comment "the response streams after the route returned: bind who and where
again". Neither stream is under a deadline: each passes PydanticAI its own `timeout=`. Neither
counts in the drain gate. No audit row reflects how an answer ended: Service B's row is written
when the start returns, and Service A's route is not an operation at all. One service's attachment download also buffers the whole file in memory; forze's
streamed download route would serve it, and that route has the same gap (§3.1).

**A body that never starts leaks its reservation.** Both services reserve budget before they
return the stream and settle it in the stream's `finally`. A `StreamingResponse` that never
iterates its generator — say the client was gone before the first byte — never runs that
`finally`. The reservation then stays charged until midnight, and the answer stays `streaming`
until the next turn marks it stale.

## 3. Current state

### 3.1 Operations, and bodies that outlive them

- **The operation's scope is one `await`.** `run_operation` resolves the operation and awaits
  it (`invoke.py:362-409`). Everything the operation binds lives inside that await:
  - the drain gate admits and counts it (`gate.admit`, `:222`);
  - the read-only flag of a QUERY is set (`:240`);
  - the plan's deadline is enforced by `asyncio.timeout(remaining)` (`:125`);
  - the `before`, wrap, `on_success` and `finally` hooks run (`plan.py:78-123`);
  - the plan's transaction, if it declares one, is open.

  The operation runner and the execution contracts have no async iterator anywhere: a search of
  `src/forze/application/execution/operations` and `src/forze/application/contracts/execution`
  for `AsyncIterator` or `AsyncGenerator` finds nothing.
- **`streams=True` already names the gap.** The descriptor field marks a result that "carries a
  byte stream (a single-use async chunk iterator), not a JSON value", and says to serve it from a
  streaming route (`descriptors.py:61-65`). MCP, agent tools, generated HTTP routes and
  `forze ops` refuse such an operation (`_attach.py:1029-1034`).
- **forze's two streaming routes let the body outlive the operation.**
  `attach_stored_file_download_route` (`stored_file.py:94`) and the storage kit's
  `_streaming_download_endpoint` (`storage.py:579`) run `download_stream` and hand its chunks to
  a `StreamingResponse` through `streamed_download_response` (`storage.py:546`). The handler says
  so: the chunks are consumed "*after* this operation returns … so the stream outlives the
  invocation" (`storage/handlers.py:189-195`). So does the DTO: "consumes after the operation
  returns" (`stored_file/dto.py:116-121`).
- **Shutdown waits only for what the gate counts.** It flips the gate and gives "in-flight
  operations … a bounded window to finish before the clients they depend on are closed"
  (`drain.py:17-21`). A body still streaming is not in flight.
- **Identity reaches the body; the operation's own bindings do not.** The security middleware
  binds identity around the whole ASGI exchange, response included
  (`middlewares/security.py:253`). What the *operation* binds — deadline, read-only flag,
  active-operation marker, drain slot — ends when it returns.
- **Audit is written before the body runs.** A non-transactional or read operation's row comes
  from the outer `finally` (`hooks/audit/plans.py:233-266`), which runs when the operation
  returns its stream handle.
- **A cancelled operation reaches its `finally` hooks as a `Failure`**, carrying a `timeout`
  error (`operation_cancelled`, or `deadline_exceeded` past the deadline). That is fixed in core
  separately from this RFC (row 29). A client stop inside a streamed operation must still not
  cancel through the hooks (§5.3): it is not a failure of the operation.

### 3.2 Budget-like pieces

- **Counters already do the hard part.** `CounterPort.incr(by, suffix=, ttl=)` and `decr` are
  atomic, signed and allowed below zero; `incr(0)` reads without creating the counter; and a
  `ttl` starts only when an increment creates the counter (`counter/ports.py:1-36`). Redis,
  Postgres, Mongo, Firestore and the mock all report `CounterCapabilities(expiry=True)`.
  `counter_capabilities(port)` answers for any other backend (`expiry.py:76`).
- **There is no reserve-and-settle budget.** Searching `src` for classes named `*Quota`,
  `*Budget` or `*RateLimit`, and for methods named `reserve` or `settle`, finds only these:
  - `RateLimitStrategy`, a token bucket with one permit per call, keyed by `(policy, route)`
    (`resilience/value_objects.py:93`, `stores.py:44`);
  - `RetryBudget` and `BudgetState`, which cap retries;
  - `OutboxPassBudget`;
  - unrelated `settle` helpers in leadership and load.

  None of them is weighted, keyed per subject, held across a unit of work, or reset at a
  calendar boundary.
- **The inference meter does not see these calls.** `ctx.inference.metered()` (0.25.0) sums
  `InferenceUsage(input_tokens, output_tokens)` for calls made through forze's inference seam,
  and has no cached-input count (`inference/metering.py`). Both services call their model
  through PydanticAI's own OpenAI-compatible provider, so the meter never sees those calls; their
  usage arrives as PydanticAI's `RunUsage`.
- **`Retry-After` already works.** A throttled error's `details["retry_at"]` becomes an
  HTTP-date `Retry-After`, and its other details stay withheld (`exceptions.py:215-295`).

### 3.3 The AI membrane, and the wording this RFC touches

- **The doctrine is locked.** RFC 0022 §2 has forze govern four edges — the call, the tools, the
  context and the lifecycle — and own no loop. Its test is "would this exist if LLMs didn't?",
  and "a messages/turns/planning/memory surface fails, and belongs to the app" (rows 4 and 6,
  locked 08-01). Row 3, "usage/cost parsing stays app code", was already narrowed when 0.25.0
  shipped `InferenceUsage`.
- **RFC 0006 says kits.** Its Scope: "agent loops, conversation state, tool orchestration and
  prompt DSLs are permanently app/kits territory."
- **"Not a chat surface" describes the bridge.** The bridge's module docstring calls it "not an
  orchestrator, not a tool runtime, and not a chat surface"
  (`agent_tools/__init__.py:9-10`). Its value objects are "tool vocabulary and not chat
  vocabulary" (`agent_tools/value_objects.py:3-7`).
- **Two docs sentences assign the conversation to the app's SDK.**
  [`pages/docs/data-events/agent-tools.md:204-206`](../pages/docs/data-events/agent-tools.md):
  "**Not an agent loop.** The loop is yours — your SDK owns the conversation, the turns, and the
  prompt."
  [`pages/docs/integrations/inference.md:330-336`](../pages/docs/integrations/inference.md):
  "An app that owns a multi-turn agent loop — conversation state, tool-call orchestration,
  streaming tokens to a user — should use its provider's SDK for the model and operations as
  tools for the tools."
- **Both services already use the bridge.** Their palettes project read-only operations with
  `operation_tools` and dispatch with `dispatch_tool_use`. What remains in each palette is app
  policy: field cuts, result caps, aliases.

### 3.4 What forze has for conversations

Nothing. In `src`, the word "conversation" appears only in the bridge's docstrings. A search of
`pyproject.toml`, `src`, `examples` and `pages/docs` for `pydantic_ai` or `pydantic-ai` finds
nothing, and neither does a search of `src` and `pages/docs` for `vercel`, `ui-message` or
`useChat`. forze neither depends on PydanticAI nor encodes the AI SDK stream.

### 3.5 Packaging constraints

- **Core cannot import kits.** "Core forze must not import forze_kits" is a forbidden contract
  (`pyproject.toml:1008`).
- **Kits are importable only by `forze_fastapi`.** "Only sanctioned consumers may import
  forze_kits" lists `forze_fastapi` as the only allowed importer (`:1067`).
- **Kits import no optional dependency.** No module in `forze_kits` imports an optional
  third-party package today; the only import guards are `forze_fastapi`'s and the integration
  packages'.

## 4. Goals / Non-goals

**Goals**

- A budget any app can put in front of metered work. Admission and the reservation are one
  atomic increment, so turns started together cannot all pass the check.
- A streamed operation whose body is covered by the operation's deadline, drain slot, read-only
  flag, identity, hooks and audit, and whose failures before the first byte answer with their
  ordinary status. forze's own downloads get the same coverage.
- A conversation store, history rebuild and summary that both services can port to, with stored
  rows that do not change when PydanticAI does.
- No change to core's AI posture. The doctrine change is one appended row with its boundary
  stated.

**Non-goals**

- **A turn runner or agent loop.** That is the loop (§5.8).
- **An SDK-neutral message model that stands in for the SDK's.** The neutral layer is the stored
  rows, not a third message type that apps would translate to and from.
- **Re-implementing the AI SDK UI message protocol.** PydanticAI's `VercelAIEventStream` encodes
  it, and both services use that encoder.
- **Token streaming through `ctx.inference`.** RFC 0006 tier 1 stays demand-gated, and neither
  service calls the seam for chat.
- **Budgets with per-subject limits, plans, or monthly windows** (row 7).

## 5. Design

### 5.1 Where each piece lives, and the doctrine

| Piece | Home | Passes 0022's test? |
|---|---|---|
| `CounterBudget` | `forze_kits/scopes/budget.py` | yes: any per-subject daily meter |
| `open_operation_stream` | `forze/application/execution/operations/run/stream.py` | yes: file downloads |
| `RouteBinding.stream` | `forze_fastapi/routes/_attach.py` | yes |
| Store, transcript, recorder, compaction | `forze_kits/integrations/assistant/` | no — hence the row below |
| PydanticAI adapter | `forze_kits/integrations/assistant/pydantic_ai.py`, `pydantic-ai` extra | no |

**Why a kit does not reverse "not a chat surface".** That phrase is about the bridge, and the
bridge does not change: it still projects operations into tools and dispatches them one at a
time. Core also stays where RFC 0022 put it — no messages, turns or memory, and no
LLM-named port. What the kit changes is the last sentence of RFC 0022 §2: a messages and memory
surface "belongs to the app". The kit makes that "the app, or one opt-in kit that does not run
the loop". This is RFC 0006's wording ("app/kits territory"), adopted under a stated boundary.

The PR that ships P3 appends this row to RFC 0022's decision log. The log is append-only and
RFC 0022 is Complete, so its §2 prose stays as written:

> | 7 | Row 4 narrowed by RFC 0085: core still owns no loop and no messages, turns or memory
> surface, and the review test still applies to core. One opt-in kit,
> `forze_kits.integrations.assistant`, may store the conversations an app's own SDK runs,
> rebuild their history and summarize it. It calls no model itself (a summary goes through a
> callable the app passes), chooses and dispatches no tool, and holds no prompt. A proposal that
> would give the kit any of those three reopens this row. | locked (date of P3) |

The same PR changes the two docs sentences of §3.3:

- `agent-tools.md:204-206` becomes: "**Not an agent loop.** The loop is yours — your SDK runs
  the turns and owns the prompt. Keeping the conversation on the server is the assistant kit's
  job, not the bridge's." Here "assistant kit" links to `data-events/assistant.md`.
- `inference.md:330-336` keeps its sentence and adds: "If the app keeps conversations on the
  server, the assistant kit stores them and rebuilds their history, and a usage budget limits
  what each user spends per day." Both names link to their docs.

The bridge docstrings stay unchanged: they remain true.

### 5.2 The usage budget (P1a)

```python
# forze_kits/scopes/budget.py
@final
@attrs.define(slots=True, kw_only=True, frozen=True)
class CounterBudget:
    """A per-subject, per-day budget over a counter: reserve before the work, settle after."""

    counter: CounterSpec
    limit: int              # units a subject may spend in one day, >= 1
    hold: int               # what one unit of work reserves when it starts, >= 1
    tz: tzinfo = UTC        # whose midnight ends the day
    code: str = "budget_spent"

    async def reserve(self, ctx: ExecutionContext, subject: str) -> "BudgetReservation": ...
    async def charge(self, ctx: ExecutionContext, subject: str, spent: int) -> int: ...
    async def left(self, ctx: ExecutionContext, subject: str) -> int: ...
    def resets_at(self, now: datetime | None = None) -> datetime: ...


@final
@attrs.define(slots=True, kw_only=True, eq=False)
class BudgetReservation:
    budget: CounterBudget
    subject: str
    day: date               # the day it was charged to; settle charges this day, not today

    async def settle(self, ctx: ExecutionContext, spent: int) -> int | None: ...
```

- **The key.** The counter suffix is `f"{subject}:{day.isoformat()}"`. The day is read in `tz`
  from forze's `utcnow()`, so a frozen or simulated clock drives it.
- **Admission is the reservation.** `reserve` runs `after = incr(hold, suffix=key, ttl=ttl)`. If
  `after - hold >= limit`, meaning the day was spent before this reservation, it gives the hold
  back with one `decr` and raises
  `exc.throttled("The budget for today is spent", code=self.code, details={"retry_at": resets_at})`,
  which reaches the client as **429** with `Retry-After`. Of reservations made together, only
  the first can start past what is left. A subject can overspend by at most what each admitted
  unit spends beyond its hold, and both services accept that.
- **A refused hold is visible until it is given back.** Between a refused reservation's `incr`
  and its `decr`, another reservation reads that hold as spend and can be refused too. The
  give-back runs under the same cancellation shield as `settle`, so the window is one counter
  round trip, and it errs toward refusing, never toward overspending. A process that dies inside
  it leaves the hold charged until the day ends, as a crash between reserve and settle does
  (§9). A compare-and-increment on the counter port would close the window but would have to
  land in every counter backend, so it waits for a service that measures the over-refusal.
- **Settle.** `settle` makes one `incr` or `decr` of `spent - hold`, charged to the reservation's
  `day`, so a turn that crosses midnight is charged to the day it started. It runs under a
  cancellation shield, because it is called from `finally` blocks that a disconnect is
  cancelling. A second call returns `None` and changes nothing, so error paths can settle without
  bookkeeping. `settle(ctx, 0)` is the release.
- **`charge` and `left`.** `charge` adds spend with no reservation: work that is metered but not
  gated. `left` is `max(limit - incr(0), 0)`, for a status route.
- **TTL.** The TTL is two days when `counter_capabilities(port).expiry` holds, and none
  otherwise. Without one, dated keys stay at a few bytes per subject per day.
- **No units.** The budget knows no tokens. Turning usage into units is the caller's job:
  `TokenUsage.cost()` from the kit (§5.5), or `meter.tokens or 0` from forze's inference meter.

### 5.3 Streamed operations (P1b)

```python
# forze/application/execution/operations/run/stream.py
@final
@attrs.define(slots=True, kw_only=True, frozen=True, eq=False)
class OperationStream[R]:
    head: R                                # the handler's result; its own iterator is the operation's
    chunks: AsyncIterator[bytes | str]     # what to send, pumped from inside the operation


@asynccontextmanager
async def open_operation_stream[R](
    registry: FrozenOperationRegistry,
    op: StrKey,
    args: Any,
    ctx: ExecutionContext,
    *,
    chunks: Callable[[R], AsyncIterator[bytes | str]] = attrgetter("chunks"),
) -> AsyncIterator[OperationStream[R]]: ...
```

**The handler does not change shape.** It returns a value that carries its body as an async
iterator: a `chunks` attribute, or wherever the `chunks=` accessor points. Everything it does
before it returns is the *head phase*: validation, ownership, the budget reservation, saving the
rows. A `CoreException` raised there is an ordinary failure.

**How the runner keeps the body inside:**

1. **Refusals at open.** The descriptor must say `streams=True`. The plan may declare neither a
   transaction route nor two-phase, because the body would hold the transaction for the whole
   stream. Retry and hedge wraps are refused too, because a sent head cannot be replayed; the
   frozen plan is read for them (row 16). Each refusal is `configuration`. Writes in a streamed
   handler open their own short transactions, as both services already do per step.
2. **A child task.** The runner resolves the operation and replaces its handler with a pump, using
   `attrs.evolve` on the `ResolvedOperation`. It then runs the operation in a child task. That
   task is a fresh top-level driver: the drain gate admits and counts it, and it inherits the
   identity, tenant, invocation metadata and caller deadline through its copied context.
3. **The pump.** The pump is the innermost handler stage, inside every hook. It calls the real
   handler and takes the iterator. It **starts the body**, awaiting the first chunk, and only then
   hands the head and that chunk to the caller. Every body that was handed over has therefore
   started, so its `finally` runs: a budget settles, an S3 response closes. It then sends each
   chunk over a zero-buffer channel and returns the head once the body is exhausted. The
   `on_success`, dispatch and `finally` hooks and the audit row therefore see the stream end, not
   its start. A body that ends before its first chunk is an empty stream: the head comes back
   with nothing to send, and the response is an empty 200.
   `open_operation_stream(..., prime=False)` hands the head back before the first chunk, for a
   route that may answer without a body (a 304, a ranged 206). Leaving the context without
   reading a chunk then closes the never-started body through the result's `aclose()`, so the
   runner refuses `prime=False` for a result that has none. A read failure on the first chunk
   then ends a 200 short instead of answering with an error status.
4. **Before the head.** A failure before the head raises out of `__aenter__`, and the route
   answers 404, 409 or 429 as for any operation.
5. **The client stops.** A disconnect, or a caller leaving the context early, makes the runner
   cancel the body *inside the pump's own scope*. The body sees the cancellation at its current
   await and runs its cleanup, which is where a turn is saved as `stopped`. The pump then closes
   the body and returns normally. No cancellation crosses the operation's hooks, so a client
   stop is never recorded as a failed operation. The audit records an admitted
   operation, because access was granted; the answer's own row says `stopped`.
6. **The body fails after the head.** The pump raises, so the operation fails: `on_failure` runs,
   `finally` sees a `Failure`, and the audit records `failed`. The caller's `chunks` iteration
   re-raises, and the response ends short, because a status cannot change after the headers are
   sent. A format that wants an in-band error part, as the AI SDK stream does, emits it from the
   body before raising, which both services' bodies already do.
7. **The deadline fires.** The operation's own `asyncio.timeout` cancels the task, and the result
   is `exc.timeout(code="deadline_exceeded")`, handled as in 6.
8. **Exit.** Leaving the context waits for the operation task under a shield, so hooks and audit
   finish before the response's handling ends.

**The FastAPI surface** adds one field to `RouteBinding`, so `attach_operation_routes` needs no
sibling generator:

```python
@final
@attrs.define(slots=True, kw_only=True, frozen=True)
class StreamBinding:
    respond: Callable[[Any, AsyncIterator[bytes | str]], StreamingResponse]
    media_type: str            # documented as the 200's content in OpenAPI


# RouteBinding gains:
stream: StreamBinding | None = None
```

- **Serve or refuse.** A `streams=True` operation whose binding carries `stream=` is served, and
  one without it is refused as today (`_attach.py:1029`).
- **The endpoint.** The endpoint builders stay as they are. The streamed runner they call opens
  the stream, calls `respond(head, chunks)`, and returns a response that **owns** the opened
  context: its `__call__` sends the body inside `async with`. A response that fails to send still
  closes the operation.
- **No re-binding.** Identity needs no re-binding in the body; the stream is inside the
  operation.

A chat route then reads:

```python
RouteBinding(
    method="POST", path="/chat", build=body_endpoint,
    stream=StreamBinding(respond=ui_stream_response, media_type="text/event-stream"),
)
```

### 5.4 forze's download routes on the runner (P2)

- **Two endpoints move.** The storage kit's `_streaming_download_endpoint` opens `download_stream`
  through `open_operation_stream`. The stored-file route does too, with
  `chunks=lambda r: r.stream.chunks`.
- **One new keyword.** `streamed_download_response(streamed, *, chunks=None)` serves the pumped
  iterator instead of the head's own.
- **Answers without a body read no body.** The stored-file route decides a **304** or a ranged
  **206** from the stream's validators, so it opens with `prime=False` and decides before any
  chunk is read: a body read failure cannot replace a 304. It then leaves the opened context
  before it answers, which closes a body that today is never consumed. The storage route decides
  both before opening, so it is unchanged there. Range windows keep running through the buffered
  `download_range` operation.
- **What changes for apps.** A download body now counts in the drain and runs under the
  operation's read-only flag. It is cut at a deadline too, if the app bound a plan deadline on a
  download operation or honours the deadline-budget header. Neither kit declares a deadline on
  its download operations, so this is a `Changed` entry, not a break.

### 5.5 The conversation store (P3)

```python
# forze_kits/integrations/assistant/kit.py
@final
@attrs.define(slots=True, kw_only=True, frozen=True)
class AssistantKitSpec:
    name: str = "assistant"                 # collections <name>_conversations, _messages, _steps, _tool_calls
    tx_route: StrKey                        # the transaction route the kit's writes use
    title_length: int = 80
    retention: timedelta | None = None      # purge after the last message; None keeps forever
    stale_after: timedelta = timedelta(minutes=5)
    compact_above: int = 100_000            # P5
    keep_messages: int = 4                  # P5
```

- **The schema.** There are four document specs, built from the spec, with the fields of §2:
  both services' fields, plus Service B's `output` on a tool call. No field names an SDK type
  (row 20). The message spec declares `(conversation_id, seq)` unique through the
  storage-guarantees convention. The kit contributes its specs to the app's inventory
  (`SpecSource.KIT`), as the proposal kit does, so startup refuses a catalogued collection that
  no dependency binds.
- **Ownership.** A conversation is its principal's. Every read and write filters by the
  invocation's identity, never by its arguments, and another principal's id answers not found
  (row 23).
- **Operations** (`AssistantKernelOp`), ordinary JSON operations that the generated routes and
  MCP can serve:
  - `list`: the owner's conversations, latest first, paginated;
  - `get`: the conversation with its messages, steps and calls, an old `streaming` answer read as
    `stopped`;
  - `rename`;
  - `delete`: a hard delete of the conversation and its rows;
  - `purge`: everything past `retention`, which the app schedules, for example as a durable cron.
- **`open_turn(ctx, kit, conversation_id, text, *, regenerate) -> OpenTurn`** does all of the
  following in one transaction on `tx_route`:
  - refuses with `configuration` unless the invocation has a deadline no later than
    `stale_after` from now, so no answer can stream past `stale_after`;
  - creates the conversation, titled with the first `title_length` characters, or finds the
    owner's conversation and bumps `last_message_at` against its `rev`, so a second turn racing
    on the same conversation gets **409**;
  - refuses with **409** while the conversation's latest answer is `streaming` and younger than
    `stale_after`: that answer is still live, so the turn that opened it stays exclusive until
    it closes, not only until its `open_turn` commits;
  - marks older `streaming` answers `stopped`: past `stale_after`, the deadline has cut their
    turn or its process is gone, so nothing can still write them;
  - for a regenerate, drops the messages after the last user message; otherwise it saves the
    user's message at the next `seq`;
  - saves the answer as `streaming`.
- **`TurnRecorder(ctx, kit, turn)`** is the neutral write side, with three calls:
  - `step(reasoning=, text=, calls=, input_tokens=)` saves one model request and its calls when
    that request ends;
  - `returned(call_id, result=, is_error=, error_code=, output=, duration_ms=)` fills in a call's
    result;
  - `close(status=, code=, usage=, model=)` saves the answer's text, outcome and usage. It is
    shielded, and a second call changes nothing.
- **`read_transcript(ctx, kit, conversation, *, before)`** returns a `Transcript`: the
  conversation and its messages after the summary mark and before `before`, with their steps and
  calls grouped. The `$in` reads are batched (Service A's behavior, not Service B's).
  `last_input_tokens()` skips steps that counted nothing, as both services do.
- **`TokenUsage`.** `TokenUsage(input_tokens, cached_input_tokens, output_tokens)` provides
  `cost(cached_share=10)`: fresh input, plus cached input divided by `cached_share`, plus output.

### 5.6 The PydanticAI adapter (P4)

- **Packaging.** `forze_kits/integrations/assistant/pydantic_ai.py` imports PydanticAI behind a
  guard that names the extra. The new extra is `pydantic-ai = ["pydantic-ai-slim>=2.61.0,<3"]`.
  The rest of the kit imports without it.
- **What the module provides:**
  - `to_model_messages(transcript, *, tool_name, summary_lead) -> list[ModelMessage]` is the
    rebuild both services carry. The summary comes first, as a user prompt. Each step's
    reasoning goes back as a `ThinkingPart`, because a thinking model refuses tools without it.
    Each call's result becomes a `ToolReturnPart` with outcome `success`, `failed` or
    `interrupted` (a call with no result means the turn ended first). Adjacent requests are
    merged, as PydanticAI merges them before the model sees them.
  - `RunObserver(recorder, operation_of)` feeds `AgentStreamEvent`s to a `TurnRecorder`: each
    response is saved as a step when it ends, results are filled in as they return, and when a
    turn stops, the partial step and an estimated usage for the request in flight are saved.
  - `token_usage(RunUsage) -> TokenUsage`.
  - `coded_ui_stream(code_of)` subclasses `VercelAIEventStream`. Its error parts carry a code,
    never the exception's text, and its tool parts are renamed from the model-facing alias to the
    operation key. These are the two behaviors both services copied.
  - `summarizer(agent, instructions) -> Summarizer` (P5) runs the agent with no toolsets and a
    one-request limit.
- **The wire format stays PydanticAI's.** The adapter adds nothing to the AI SDK protocol beyond
  those two behaviors.

### 5.7 History compaction (P5)

```python
Summarizer = Callable[[str], Awaitable[Summary]]       # Summary(text: str, usage: TokenUsage)

async def compact(
    ctx: ExecutionContext,
    kit: AssistantKitSpec,
    conversation: ReadConversation,
    *,
    summarize: Summarizer,
    before: int,
    labels: TranscriptLabels = TranscriptLabels(),
) -> Compaction | None: ...
```

- **When it runs.** It runs when the previous turn's last request that reported tokens took more
  than `compact_above` input tokens, and the conversation holds more than `keep_messages`
  messages.
- **What it does.** It renders the old summary and every message except the last `keep_messages`
  as plain text, using `labels`, since the two services write them in different languages. It
  passes that text to the app's `summarize` and saves the summary and `summarized_through`
  against the conversation's `rev`.
- **Failure.** A failure fails the turn, and the next turn tries again.
- **The kit never calls a model.** `summarize` is the app's, typically the adapter's
  `summarizer(agent, …)`. This is the line the 0022 row in §5.1 draws.

### 5.8 What an app's turn becomes

```python
@attrs.define(slots=True, kw_only=True, frozen=True)
class Chat(Handler[ChatDTO, TurnStream]):      # descriptor: streams=True
    ctx: ExecutionContext

    async def __call__(self, args: ChatDTO) -> TurnStream:
        user = str(require_authn(self.ctx).principal_id)
        hold = await BUDGET.reserve(self.ctx, user)                       # 429 before the head
        try:
            turn = await open_turn(self.ctx, KIT, args.conversation_id, args.text,
                                   regenerate=args.regenerate)            # 404 / 409 before it
        except BaseException:
            await hold.settle(self.ctx, 0)
            raise
        return TurnStream(turn=turn, chunks=self._body(turn, hold))

    async def _body(self, turn: OpenTurn, hold: BudgetReservation) -> AsyncIterator[str]:
        recorder = TurnRecorder(self.ctx, KIT, turn)
        usage = TokenUsage()
        try:
            ...  # app policy: compact, to_model_messages, agent.run_stream_events,
                 # RunObserver, coded_ui_stream, wrap-up at the limits or not
        finally:
            try:
                await recorder.close(...)
            finally:
                await hold.settle(self.ctx, usage.cost())    # settles even if close fails
```

The agent, its limits, the wrap-up policy, the prompt and the palette stay the app's. The
identity re-binding, the reservation leak and the outside-the-operation body are gone.

### 5.9 Alternatives considered

- **Where the budget lives.**
  - *A `reserve` method on `CounterPort`*: rejected, because a budget is a policy over a counter,
    not something a backend can do.
  - *A weighted, per-subject `RateLimitStrategy`*: rejected. A bucket admits one call at a time,
    refills continuously and never settles, while this budget resets at a wall-clock midnight and
    charges after the fact.
  - *A read-then-increment check*: rejected, because every turn started in the same instant
    passes it.
- **Where the stream runner lives.**
  - *A kit*: rejected. It would need the runner's internals — the resolved operation, its plan,
    the drain slot — which a kit should not reach. Every transport that streams would then go
    through a kit to get an operation's scope right.
  - *The FastAPI route alone, binding an ambient sink through a `ContextVar`*: rejected. It is a
    second runner per surface, and it still sits outside the drain gate.
  - *Keep the body outside and re-bind identity, as the services do*: rejected. That covers one
    binding of six.
- **How the body stays inside.**
  - *Make the pipeline generator-aware*, so hooks, wraps and transactions iterate a body:
    rejected. Every stage would need a streaming variant.
  - *Hold the operation's cancel scope and context tokens across the yields of the response's own
    generator*: rejected. That is the hazard PEP 789 describes — a cancel scope or a context
    token spanning a generator's yields, driven from another frame.
  - The chosen pump and channel need neither: the body runs in one task under one scope.
- **Head first, or head with the first chunk.** Handing over the head before the body starts saves
  the latency to the first chunk, but leaves bodies that never start, whose `finally` never runs.
  That is the reservation leak of §2.
- **The PydanticAI coupling.**
  - *(a) Store `ModelMessage` JSON*: rejected. The stored history would follow a pinned SDK's
    serialization, with a migration every time it changes, and steps and calls would lose their
    queryable rows.
  - *(b) Neutral rows, with each app writing its own mapping*: rejected. It leaves the most
    duplicated 300 lines in each app.
  - *(c) A separate `forze_pydantic_ai` package*: the close second. It keeps `forze_kits` free of
    optional imports, but costs a package of the integration shape (client, adapters, lifecycle)
    that a pure mapping does not have, plus a change to the kits-protection contract. Revisit it
    when a second SDK adapter appears.
  - *(d) The chosen form*: neutral rows, with one guarded module behind an extra.
- **Ship the turn.** Rejected (row 22). The two services already differ on wrap-up and on what a
  tool's result shows the user, so a shared turn would grow a flag per difference. It is also the
  loop.
- **The kit's name.**
  - *`conversation`*: rejected. A neutral name for an LLM-shaped kit is the costume RFC 0022
    dissolved `LlmEgressConfig` for.
  - *`chat`*: rejected, because it names the UI, not the stored thing.
  - *`assistant`*, with the doctrine row stated, is honest about what it is.

## 6. Tests

- **P1a.** Unit tests over the mock counter:
  - the admission edge: spent-before at `limit - 1` admits, and at `limit` it refuses and gives
    the hold back;
  - settle with a positive delta, a negative delta, twice, and under cancellation;
  - a turn crossing midnight is charged to its reserved day;
  - `resets_at` across a DST change in a `ZoneInfo` zone;
  - the TTL is passed only when expiry is supported;
  - the refusal reaches a FastAPI client as 429 with `Retry-After`.

  Integration tests on Redis and Postgres counters fire N concurrent reservations at the edge and
  check that exactly the admissible ones pass.
- **P1b.** Over the mock, through `TestClient` with `RouteBinding(stream=...)`:
  - a head failure answers its status, and chunks arrive in order;
  - a plan deadline cuts a sleeping body with `deadline_exceeded`;
  - `runtime.shutdown()` waits for an open stream within its window;
  - a QUERY stream's body is refused a write port;
  - identity is bound in the body with no re-binding;
  - a disconnect runs the body's cleanup, the operation returns normally, the audit records
    admitted, and no `CancelledError` reaches a hook;
  - a failure after the head audits `failed`;
  - `on_success` hooks run after the last chunk;
  - the transaction-route, two-phase and retry-wrap refusals;
  - a body whose head is never consumed still runs its `finally`.

  One test pins what `finally` hooks see when a deadline fires mid-body (row 29).
- **P2.** The existing download suites pass unchanged. New tests check that a download body holds
  the drain, that the read-only flag holds in the body, and that a 304 closes the opened stream.
- **P3.** On the mock, and on Postgres and Mongo through the shared document conformance setup:
  - owner isolation;
  - two concurrent turns on one conversation, where one gets 409;
  - regenerate drops later messages;
  - a stale answer becomes `stopped` on the next `open_turn`;
  - purge by retention;
  - a transcript read with a summary mark and `before`, its `$in` reads batched past the chunk
    size.
- **P4.**
  - Golden rebuild cases: reasoning, an interrupted call, a failed call, merged requests, a
    summary.
  - A real `Agent` on PydanticAI's `TestModel` driven through `RunObserver`, whose rows round-trip
    to the same messages.
  - A provider exception's text never appears in the stream.
  - A missing extra fails with an error naming it.
- **P5.** Compaction is due or not due at the threshold and at `keep_messages`. The token reading
  skips steps that counted nothing. The summary is saved against `rev`. A summarizer failure
  surfaces. The `summarizer` call runs with no tools and one request.

## 7. Docs

- **P1a.** A how-to section, "Limit what each user spends per day", placed by the `altitude-docs`
  skill next to the counter documentation
  ([`reference/contracts/stores.md`](../pages/docs/reference/contracts/stores.md)).
- **P1b.**
  - The streamed binding in [`fastapi.md`](../pages/docs/integrations/fastapi.md) (Routes) and
    [`reference/fastapi-routes.md`](../pages/docs/reference/fastapi-routes.md).
  - One line each in [`deadlines.md`](../pages/docs/running-in-prod/deadlines.md) and the shutdown
    page: a streamed operation's body is inside its deadline and its drain.
  - The `streams` descriptor's docstring stops saying the body is consumed after the operation
    returns.
- **P2.** The storage and stored-file download docs lose "outlives the invocation", and the
  changelog gets a `Changed` entry about the deadline.
- **P3–P5.**
  - A new page, `pages/docs/data-events/assistant.md`. It explains what the kit owns and what it
    leaves to the SDK, and shows a how-to built on `examples/recipes/assistant/`, a test-backed
    example that runs on PydanticAI's `TestModel`.
  - The two sentence changes and the RFC 0022 row from §5.1.
  - The page states the doctrine boundary in its first screen, so it is not read as forze
    shipping an agent framework.

## 8. Out of scope

- **A PydanticAI toolset adapter for `OperationToolset`.** Both palettes are mostly app policy
  (field cuts, result caps, aliases); the adapter itself is about 40 lines. Demand-gated.
- **Adapters for other SDKs** (the OpenAI Agents SDK, Anthropic's SDK). The neutral rows make
  each one additive. Demand-gated, and the trigger for revisiting row 21's packaging.
- **Resuming a stream mid-answer.** Steps are saved as they end, so a client that reconnects
  re-reads the conversation.
- **Streaming over MCP, agent tools or `forze ops`.** These JSON surfaces keep refusing
  `streams=True`.
- **Soft deletion of conversations.** One service wants it. The soft-deletion kit composes with
  the conversation spec; the kit's `delete` stays hard.
- **Monthly or rolling budget windows, and per-subject limits** (row 7).

## 9. Risks

- **Doctrine creep.** A kit named "assistant" invites the loop next. The boundary is a locked row
  that names what reopens it (§5.1), and the kit's docstring and docs page repeat it.
- **PydanticAI churn.** The adapter subclasses `VercelAIEventStream`'s hooks (`on_error`,
  `on_cancelled`, `before_stream`, `after_stream`, `handle_run_result`), as both services do. A
  2.x release that moves them breaks the adapter. Stored rows are unaffected, the extra caps
  below 3, and P4's tests run a real agent.
- **Shutdown waits longer.** Streams now count in flight, so a deploy with long answers open waits
  out the drain window; uvicorn's graceful timeout still bounds it. That is the point, but it
  will be noticed.
- **Deadlines now cut download bodies** where an app bound one (§5.4).
- **The head waits for the first chunk.** The cost is negligible for a turn, whose first part is
  immediate. For a download, it is the first storage read.
- **Crash between reserve and settle.** A process that dies mid-turn leaves its hold charged until
  midnight. Both services accept this, and the cost is bounded by the hold.
- **The budget is soft.** Concurrent turns can each overspend by their spend beyond the hold. Each
  service picks `hold` to make that small.

## 10. Unresolved questions

- **Whether PydanticAI 2.61's stream hooks are stable enough to subclass.** Settled at P4. The
  fallback is to wrap `transform_stream` output instead of subclassing it.

## 11. Decisions

| # | Grade | Decision |
| --- | --- | --- |
| 1 | `LOCKED` | **It ships as an opt-in kit, `forze_kits.integrations.assistant`; core gains no chat vocabulary** — no port, contract, `ctx` accessor or message type. "Core forze must not import forze_kits" stays as it is. Owner's decision. |
| 2 | `LOCKED` | **The kit owns no loop.** It calls no model itself (summaries go through an app-passed callable), chooses and dispatches no tool, and holds no prompt. The PR that ships P3 appends §5.1's row 7 to RFC 0022's decision log and changes the two docs sentences quoted there. Giving the kit any of the three reopens this row. |
| 3 | `ASSUMED` | **It is named `assistant`**, not `conversation` (a neutral name on an LLM-shaped kit is the costume RFC 0022 dissolved) and not `chat` (that names the UI). |
| 4 | `ASSUMED` | **P1a, P1b and P2 change no doctrine.** Each passes the "would this exist if LLMs didn't?" test, through metered quotas and file downloads. No wording changes before P3. |
| 5 | `ASSUMED` | **The budget is `CounterBudget` in `forze_kits.scopes`, over a `CounterSpec` the app passes, counting unit-free integers.** It beat a `CounterPort.reserve` method (a policy, not a backend capability) and a weighted `RateLimitStrategy` (per-call admission, continuous refill, no settle). |
| 6 | `ASSUMED` | **`reserve` is one atomic `incr` of `hold` that also admits**: it refuses when the spend before it reached `limit`, and gives the hold back with one `decr`. **`settle` is one `incr` or `decr` of `spent - hold` on the reserved day**, shielded from cancellation. A second call is a no-op, and `settle(0)` is the release. |
| 7 | `ASSUMED` | **The window is a calendar day in `tz`, read from `utcnow()`, with one integer limit per budget.** Monthly or rolling windows and per-subject limits are demand-gated, and adding them is additive. |
| 8 | `ASSUMED` | **The TTL is two days when `counter_capabilities` reports expiry, and none otherwise.** This reconciles the two services. |
| 9 | `ASSUMED` | **A refusal is `exc.throttled(code, details={"retry_at": next_midnight})`**, so the client gets 429 with `Retry-After` and no other detail. |
| 10 | `ASSUMED` | **The budget knows no tokens.** Usage weighting lives in the kit's `TokenUsage.cost(cached_share=10)`. An app on forze's inference seam charges `meter.tokens`, which has no cached count. |
| 11 | `LOCKED` | **A streamed operation's body runs inside the operation**: its deadline, drain slot, read-only flag, identity, hooks and audit cover it. Failures before the first byte answer with their ordinary status. Owner's decision. |
| 12 | `ASSUMED` | **The runner is core's `open_operation_stream`, beside `run_operation`.** Only the operation runner owns the drain slot, the deadline and the hook scope, and the runner is not chat. It beat a kit (it would need runner internals that a kit should not reach) and a transport-only `ContextVar` sink (a runner per surface, still outside the drain gate). |
| 13 | `ASSUMED` | **The mechanics:** a child task runs the operation; a pump, as its innermost handler, starts the body and hands over the head together with the first chunk, then feeds a zero-buffer channel. The response owns the opened context. Priming beat head-first, because every handed-over body then runs its `finally`. `prime=False` is the exception for a route that may answer without a body, and requires the result's `aclose()`. |
| 14 | `ASSUMED` | **A client stop cancels the body inside the pump's scope, and the operation then returns normally** (audited as admitted; the answer row says `stopped`). A failure after the head fails the operation (audited `failed`) and ends the response short. A deadline is a `deadline_exceeded` failure. |
| 15 | `ASSUMED` | **Opening refuses** a descriptor without `streams=True`, a plan with a transaction route, and a two-phase plan, each with `configuration`. Writes in a streamed handler open their own transactions. |
| 16 | `ASSUMED` | **Retry and hedge wraps on a streamed operation are refused by reading the frozen plan**, when the route is attached and again when the stream opens, as `configuration`. A runtime re-entry guard lost: it would refuse only after a client had been answered once, where reading the plan refuses at startup like the other refusals in §5.3. |
| 17 | `ASSUMED` | **FastAPI support is `RouteBinding.stream: StreamBinding(respond, media_type)`.** `attach_operation_routes` serves a `streams=True` operation that has one and refuses one without, as today. This beat a second generator added for one difference. |
| 18 | `ASSUMED` | **The runner reads the body from the result's `chunks`, or from a `chunks=` accessor.** No new carrier type; the stored-file result passes `lambda r: r.stream.chunks`. |
| 19 | `ASSUMED` | **P2 moves both streamed download routes onto the runner** and adds `chunks=` to `streamed_download_response`. A deadline bound on a download operation, or sent in the budget header, now cuts its body: a `Changed` entry. |
| 20 | `LOCKED` | **Stored rows name no SDK type**: four collections — conversations, messages, steps and tool calls — with the fields both services already store. Reversing this means migrating stored history. |
| 21 | `ASSUMED` | **PydanticAI is a deliberate dependency of one module**, `assistant/pydantic_ai.py`, behind the `pydantic-ai` extra (`pydantic-ai-slim>=2.61.0,<3`) and an import guard. It beat storing `ModelMessage` JSON (data tied to an SDK), apps writing their own mappings (the duplication stays), and a separate `forze_pydantic_ai` package (the close second; revisit at a second SDK). |
| 22 | `ASSUMED` | **The kit ships parts, not the turn.** It ships the store operations, `open_turn`, `TurnRecorder`, the transcript, the rebuild, compaction and error masking. The agent run, the wrap-up at limits, and what a tool's result shows the user stay app code: the services already differ there, and it is the loop. |
| 23 | `ASSUMED` | **A conversation belongs to the invocation's principal.** Every kit operation filters by it, never by its arguments, and another principal's id answers not found. |
| 24 | `ASSUMED` | **A turn is exclusive per conversation for its whole stream.** `open_turn` serializes concurrent opens through the conversation's `rev` (the loser gets 409), backed by a declared unique `(conversation_id, seq)`, and refuses with 409 while the latest answer is a live `streaming` one (row 26). A separate lease field lost: the `streaming` status bounded by the deadline is already one. |
| 25 | `ASSUMED` | **`delete` is a hard delete of the conversation and its rows; `purge` removes everything past `retention`.** Scheduling the purge stays the app's. |
| 26 | `ASSUMED` | **A `streaming` answer older than `stale_after` (5 minutes) reads as `stopped`**, and the next `open_turn` saves it as `stopped`. Age alone is safe because `open_turn` requires a deadline within `stale_after`, so a live answer is never that old. A heartbeat lost: it would add a write per interval to every turn for what the deadline already bounds. |
| 27 | `ASSUMED` | **Compaction:** past `compact_above` (100,000) input tokens on the previous turn's last request that reported any, it folds everything but the last `keep_messages` (4) and the old summary into a new summary, through the app's `Summarizer`, saved against `rev`. A failure fails the turn. The transcript labels are configurable. |
| 28 | `ASSUMED` | **The AI SDK stream stays PydanticAI's `VercelAIEventStream`.** The adapter adds only code-only error parts and tool parts named by operation key. |
| 29 | `ASSUMED` | **A cancelled operation reaches its `finally` hooks as a `Failure`** carrying a `timeout` error, fixed in core separately. A deadline mid-body is therefore a failed operation, which P1b's test pins; a client stop never cancels through the hooks (§5.3). |
| 30 | `ASSUMED` | **No `OperationToolset` adapter for PydanticAI and no other SDK adapters in this RFC**; both are demand-gated. |
| 31 | `ASSUMED` | **Phasing as in §12, one PR per phase.** P1a and P1b are independent of each other; P1b waits for the core cancellation fix. |

## 12. Phasing

| Phase | Ships | Gated on |
|---|---|---|
| **P1a** | `CounterBudget` and `BudgetReservation` in `forze_kits.scopes`, docs section, changelog `Added` | nothing |
| **P1b** | `open_operation_stream` and `OperationStream` in core execution; `StreamBinding` and `RouteBinding.stream` in `forze_fastapi`; the row 29 test | the core fix that reports a cancelled operation to its `finally` hooks as a failure (row 29) |
| **P2** | Both streamed download routes on the runner; `streamed_download_response(chunks=)`; changelog `Changed` | P1b |
| **P3** | The kit: specs, models, `AssistantKitSpec`, the five operations, `open_turn`, `TurnRecorder`, `read_transcript`, `TokenUsage`; RFC 0022's row 7 and the two docs sentences | P1a, P1b (its docs page shows a turn that uses both) |
| **P4** | `assistant/pydantic_ai.py` and the `pydantic-ai` extra; the example under `examples/recipes/assistant/` | P3 |
| **P5** | `compact`, `TranscriptLabels`, the adapter's `summarizer` | P4 |

The services port in the same order: the budget and the route first, which removes the
re-binding and the leak, then the store, then the rebuild and the summary. A service can stop
after P2 and keep its own store.
