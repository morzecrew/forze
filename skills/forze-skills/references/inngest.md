# Inngest durable functions

Durable functions on Inngest: event and function specs, registration, steps, serving over FastAPI, and the self-hosted Postgres runner. Pick this **or** [Temporal](temporal.md) per use case, never both for the same work.

## Event spec

```python
from forze.application.contracts.durable.function import DurableFunctionEventSpec
from forze.base.serialization import PydanticModelCodec

invoice_paid = DurableFunctionEventSpec(
    name="app/invoice.paid",
    codec=PydanticModelCodec(model_type=InvoicePaidPayload),
)
```

## Function spec

```python
from forze.application.contracts.durable.function import (
    DurableFunctionCronTrigger,
    DurableFunctionEventTrigger,
    DurableFunctionInvokeSpec,
    DurableFunctionSpec,
)

on_invoice_paid = DurableFunctionSpec(
    name="on-invoice-paid",
    run=DurableFunctionInvokeSpec(args_type=InvoicePaidPayload, return_type=Result),
    triggers=(DurableFunctionEventTrigger(event="app/invoice.paid"),),
)
```

## Runtime wiring (API)

```python
from forze.application.execution import DepsRegistry, LifecyclePlan
from forze_inngest import InngestClient, InngestDepsModule, InngestEventConfig, inngest_lifecycle_step

client = InngestClient(app_id="my-app")
module = InngestDepsModule(
    client=client,
    events={invoice_paid.name: InngestEventConfig()},
)

deps = DepsRegistry.from_modules(module)
lifecycle = LifecyclePlan.from_steps(inngest_lifecycle_step())
```

## Emit events

There is no `ctx.durable_function_event(...)`. Use `resolve_configurable` with
`route=spec.name`:

```python
port = ctx.deps.resolve_configurable(
    ctx,
    DurableFunctionEventCommandDepKey,
    invoice_paid,
    route=invoice_paid.name,
)
await port.send(InvoicePaidPayload(invoice_id="inv-1"))
```

## Worker: register and serve

**Canonical (frozen registry operation):** set `operation` on the spec and bind the
same `frozen_registry` as HTTP routes.

```python
from forze_inngest import InngestFunctionBinding, register_functions
from forze_inngest.fastapi import serve

scan_spec = DurableFunctionSpec(
    name="scan-inbox",
    operation="jobs.scan_inbox",
    run=DurableFunctionInvokeSpec(args_type=CronTickArgs, return_type=None),
    triggers=(DurableFunctionCronTrigger(expression="0 */3 * * *"),),
)

binding = InngestFunctionBinding.for_registry_operation(scan_spec, frozen_registry)

register_functions(client, [binding], ctx_factory=make_execution_context)
serve(app, client, [binding], ctx_factory=make_execution_context)
```

**Escape hatch:** `handler_factory` when `operation` is unset (custom handler, not a
registry op).

```python
binding = InngestFunctionBinding(
    spec=on_invoice_paid,
    handler_factory=lambda ctx: OnInvoicePaidHandler(deps=ctx.deps),
)
```

## Steps

Inside the function handler only:

```python
step = ctx.deps.provide(DurableFunctionStepDepKey)
await step.run("notify", lambda: notifier.send(...))
```

## Self-hosted alternative: durable functions on Postgres

When the deployment runs only Postgres, the same durable-function form (memoized steps + crash recovery + cron schedules) works with **no external engine**. Wire `PostgresDepsModule(durable_step=PostgresDurableStepConfig(relation=...), durable_run=PostgresDurableRunConfig(relation=...), durable_schedule=...)`, then drive it with the `forze_kits.integrations.durable` runner:

```python
from forze_kits.integrations.durable import (
    DurableFunctionRegistry,
    DurableFunctionRunner,
    durable_recovery_background_lifecycle_step,
    resolve_durable_step,
)

registry = DurableFunctionRegistry()
registry.register("fulfil-order", fulfil_order)  # async (ctx, input) -> output
runner = DurableFunctionRunner(registry=registry)
await runner.enqueue(ctx, "fulfil-order", {"order_id": str(order_id)})
```

Inside a registered function, `step = resolve_durable_step(ctx)` gives the same memoized `step.run(...)` port. Add `durable_recovery_background_lifecycle_step(runner=runner)` so crashed runs are re-claimed (`FOR UPDATE SKIP LOCKED`, multi-worker-safe) and replayed from the journal; register slow functions with `queue="llm"` and pass `queues={"llm"}` to one worker's step and `queues={"default"}` to another's so they cannot delay the rest (a run whose queue no worker serves stays pending). To start runs when they are recorded rather than on the next sweep, set `wake_channel=DURABLE_RUN_WAKE_CHANNEL` on `PostgresDurableRunConfig` and pass `wake=PostgresDurableRunWakes(dsn=...)` to the recovery step, with a DSN that is not transaction-pooled; keep the default `interval` instead of cutting it. Behind a `RoutedPostgresClient` pass `RoutedPostgresDurableRunWakes(client=routed)`, which listens on every routed database; on MongoDB (a replica set) pass `MongoDurableRunWakes(client=client, config=run_config)`. `coalesce_key=` with `coalesce_due=DurableCoalesceDue.REPLACE` and `run_in=` debounces a recompute. `DurableScheduler` + `durable_scheduler_background_lifecycle_step(scheduler=scheduler, specs=[...])` fires cron-triggered specs. Setting `admin=True` on `PostgresDurableRunConfig` also registers the `DurableRunAdminPort` (`list_runs`, cancel, requeue, `purge_finished`); add `durable_run_retention_lifecycle_step(older_than=...)` to delete finished runs past a window, or the run table grows forever. A durable body runs with no principal; `register_operation_functions(..., identity=DurableServiceIdentity(authn=..., acknowledge_unverified_identity=True))` names one for `AuthnRequired` operations; pass `api_key=SecretRef(...), authn_spec=...` instead of the acknowledgment to verify an API key on every run, so revoking it stops the runs. Step results journal as **JSON** — keep step inputs/outputs JSON-serializable and step bodies idempotent. Each attempt binds a fresh execution id with the run id as its correlation id (invocation surface `durable`), so an idempotency claim must begin and commit within one attempt — inside one step — or a recovered attempt's commit is refused with `conflict`. See [Durable execution](https://morzecrew.github.io/forze/latest/data-events/durable-execution/).

The three tables are yours to migrate, and forze writes their SQL: put the output of `forze schema sql --deps app.wire:postgres` in the first migration, and after each forze bump put the output of `forze schema diff --deps app.wire:postgres` (DSN of a read-only role in `FORZE_SCHEMA_DSN`) in the next one. Never hand-copy the DDL, and never let forze apply it. Run `forze schema diff --deps app.wire:postgres --check` in CI so a bump without its migration fails; the docs' "Upgrading forze's tables" page has the role and the Flyway setting.

## Anti-patterns

- Do not use `DurableWorkflow*` types or `forze_temporal` in Inngest-based apps for the same work — pick Temporal **or** Inngest per use case.
- Do not call `DurableFunctionStepDepKey` from ordinary HTTP handlers.
- Do not expect a workflow-style `start()` command port — Inngest runs are event- or cron-driven.

## Reference

- [Inngest integration](https://morzecrew.github.io/forze/latest/integrations/inngest/)
- [Durable execution](https://morzecrew.github.io/forze/latest/data-events/durable-execution/)
- [Durable function contracts](https://morzecrew.github.io/forze/latest/reference/contracts/durable/)
