"""Creating a passkey or an API key, and deactivating its principal, serialize on the principal.

A passkey registration and an API-key issue read the policy principal with a row lock inside
their transaction before they count or write, and a deactivation takes that row before it
closes the principal's API keys and passkeys. So whichever commits second waits for the first:
the deactivation closes the new credential, or the creation finds the principal deactivated.
Two registrations of one principal wait for each other the same way, so the second counts the
first's passkey against ``max_credentials``. Without the lock both registrations pass the count,
and a credential committed after the deactivation's scan stays active on an inactive principal.

Both deactivation orders run: without revocation states the principal's row is written first,
with them the credentials are closed first.
"""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator, Awaitable, Callable
from contextlib import asynccontextmanager
from datetime import timedelta
from typing import Any
from uuid import UUID, uuid4

import pytest
from psycopg import sql

pytest.importorskip("fido2")
pytest.importorskip("jwt")
pytest.importorskip("redis")

from forze.application.contracts.authn import (
    AuthnIdentity,
    AuthnSpec,
    MfaPolicy,
    PrincipalEpochDepKey,
    WebAuthnCeremonyDepKey,
    WebAuthnRegistrationCredentials,
)
from forze.application.contracts.document import DocumentCommandDepKey, DocumentQueryDepKey
from forze.application.contracts.inventory import SpecRegistry, SpecSource
from forze.application.contracts.transaction import TransactionManagerDepKey
from forze.application.execution import Deps, ExecutionContext
from forze.base.exceptions import CoreException, ExceptionKind
from forze.base.primitives import utcnow
from forze_identity.authn import (
    AuthnDepsModule,
    AuthnKernelConfig,
    RevocationStates,
    StateMacKeys,
)
from forze_identity.authn.adapters.mfa import MfaAdapter
from forze_identity.authn.application.specs import api_key_account_spec, webauthn_credential_spec
from forze_identity.authn.services import PasswordConfig, WebAuthnConfig
from forze_identity.authz import AuthzDepsModule, AuthzKernelConfig
from forze_postgres import PostgresDepsModule, owned_relations
from forze_postgres.adapters.store_schema import principal_epoch_shape
from forze_postgres.execution.deps import ConfigurablePostgresDocument, postgres_txmanager
from forze_postgres.execution.deps.configs import PostgresPrincipalEpochConfig
from forze_postgres.execution.deps.factories import ConfigurablePostgresPrincipalEpoch
from forze_postgres.kernel.catalog.owned import render_sql
from forze_postgres.kernel.client.client import PostgresClient
from forze_redis import RedisClient, RedisDepsModule, RedisRevocationStatesConfig
from tests.integration.test_forze_authn.test_pg_authn_integration import (
    _authn_pg_deps,
    _invocation_metadata,
)
from tests.support.authn_pg_fixtures import create_authn_tables, insert_policy_principal_row
from tests.support.execution_context import context_from_deps
from tests.support.framework_documents import document_config
from tests.support.owned_schema import UNUSED_RELATION, create_owned_table
from tests.support.second_factor_conformance import challenge_store, first_factor
from tests.support.sql_statements import split_sql
from tests.support.webauthn_conformance import ORIGIN, WEBAUTHN_SPECS, authenticator

pytestmark = [pytest.mark.integration, pytest.mark.asyncio]

ROUTE = "main"
SPEC = AuthnSpec(name=ROUTE, enabled_methods=frozenset({"token", "api_key"}))
STATES = "authn-revocations"
TX = "default"
BLOCKED_FOR = 0.3
"""How long a call must stay blocked to count as waiting on the other's lock."""

CAP = 2
CONFIG = WebAuthnConfig(
    rp_id="example.com", rp_name="Example", origins={ORIGIN}, max_credentials=CAP
)

REVOCATION = pytest.mark.parametrize("revocation", [False, True], ids=["plain", "states"])

# ----------------------- #


class _Stack:
    def __init__(self, ctx: ExecutionContext) -> None:
        self.ctx = ctx

    @property
    def passkeys(self) -> Any:
        return self.ctx.deps.resolve_configurable(
            self.ctx, WebAuthnCeremonyDepKey, SPEC, route=ROUTE
        )

    async def in_tx(self, work: Callable[[], Awaitable[Any]]) -> Any:
        with self.ctx.inv_ctx.bind(metadata=_invocation_metadata()):
            async with self.ctx.tx_ctx.scope(TX):
                return await work()

    async def held(
        self,
        work: Callable[[], Awaitable[Any]],
        entered: asyncio.Event,
        release: asyncio.Event,
    ) -> Any:
        """Run *work* in a transaction and keep it open until *release*."""

        with self.ctx.inv_ctx.bind(metadata=_invocation_metadata()):
            async with self.ctx.tx_ctx.scope(TX):
                result = await work()
                entered.set()
                await release.wait()

        return result

    async def ceremony(self, principal: UUID) -> Callable[[], Awaitable[Any]]:
        """Begin a registration for *principal*; the returned call finishes it."""

        identity = AuthnIdentity(principal_id=principal)

        with self.ctx.inv_ctx.bind(metadata=_invocation_metadata()):
            ceremony = await self.passkeys.begin_registration(identity)

        credentials = WebAuthnRegistrationCredentials(
            ceremony_id=ceremony.ceremony_id,
            credential=authenticator().create(ceremony.options),
        )

        return lambda: self.passkeys.finish_registration(identity, credentials)

    def deactivate(self, principal: UUID) -> Callable[[], Awaitable[Any]]:
        return lambda: self.ctx.authn.principal_deactivation(SPEC).deactivate(principal)

    async def active(self, credential: str, principal: UUID) -> int:
        spec = webauthn_credential_spec if credential == "passkey" else api_key_account_spec

        with self.ctx.inv_ctx.bind(metadata=_invocation_metadata()):
            page = await self.ctx.doc.query(spec).find_many(
                filters={"$values": {"principal_id": principal, "is_active": True}},
            )

        return len(page.hits)


async def _passkey_routes(pg_client: PostgresClient) -> Deps:
    """The ceremony and passkey documents, over the tables the recipe renders."""

    schema = f"passkeys_{uuid4().hex[:8]}"
    configs = {str(spec.name): document_config(schema, str(spec.name)) for spec in WEBAUTHN_SPECS}
    relations = owned_relations(
        PostgresDepsModule(client=pg_client, rw_documents=configs),
        specs=SpecRegistry()
        .register(*WEBAUTHN_SPECS, source=SpecSource.FRAMEWORK, identity=True)
        .freeze(),
    )
    await pg_client.execute(sql.SQL("CREATE SCHEMA {}").format(sql.Identifier(schema)))

    for statement in split_sql(render_sql(relations.tables, version="9.9.9")):
        await pg_client.execute(sql.SQL(statement))  # type: ignore[arg-type]

    routes = {name: ConfigurablePostgresDocument(config=config) for name, config in configs.items()}

    return Deps.routed({DocumentQueryDepKey: routes, DocumentCommandDepKey: routes})


async def _stack(
    pg_client: PostgresClient,
    redis_client: RedisClient,
    *,
    revocation: bool,
) -> tuple[_Stack, UUID]:
    """The kernel's passkeys, API keys and deactivation over Postgres, with one active principal;
    with *revocation*, the session fast path on too, which makes a deactivation close the
    credentials before it writes the principal."""

    suffix = uuid4().hex[:12]
    await create_authn_tables(pg_client, suffix=suffix)
    principal = uuid4()
    await insert_policy_principal_row(
        pg_client, table=f"authz_pri_{suffix}", principal_id=principal
    )
    states = (
        RevocationStates(
            route=STATES,
            ttl=timedelta(minutes=5),
            key_mac=StateMacKeys(active=b"m" * 32),
        )
        if revocation
        else None
    )
    deps = (
        _authn_pg_deps(pg_client, suffix=suffix)
        .merge(await _passkey_routes(pg_client))
        .merge(Deps.routed({TransactionManagerDepKey: {TX: postgres_txmanager}}))
        .merge(
            AuthnDepsModule(
                kernel=AuthnKernelConfig(
                    access_token_secret=b"k" * 32,
                    refresh_token_pepper=b"p" * 32,
                    api_key_pepper=b"a" * 32,
                    challenge_token_pepper=b"c" * 32,
                    password=PasswordConfig(time_cost=1, memory_cost=8, parallelism=1),
                    revocation_states=states,
                ),
                authn={ROUTE: SPEC.enabled_methods},
                authz_route=ROUTE,
                token_lifecycle={ROUTE},
                api_key_lifecycle={ROUTE},
                webauthn={ROUTE},
                webauthn_config=CONFIG,
                principal_deactivation={ROUTE},
            )()
        )
        .merge(AuthzDepsModule(kernel=AuthzKernelConfig(), principal_registry={ROUTE})())
    )

    if revocation:
        epochs = f"authn_epochs_{suffix}"
        await create_owned_table(
            pg_client,
            principal_epoch_shape(PostgresPrincipalEpochConfig(relation=UNUSED_RELATION)),
            "public",
            epochs,
        )
        deps = deps.merge(
            Deps.plain(
                {
                    PrincipalEpochDepKey: ConfigurablePostgresPrincipalEpoch(
                        config=PostgresPrincipalEpochConfig(relation=("public", epochs)),
                    ),
                }
            )
        ).merge(
            RedisDepsModule(
                client=redis_client,
                revocation_states={
                    STATES: RedisRevocationStatesConfig(namespace=f"it:authn:{suffix}"),
                },
            )()
        )

    return _Stack(context_from_deps(deps)), principal


async def _creation(stack: _Stack, credential: str, principal: UUID) -> Callable[[], Awaitable[Any]]:
    """The creation under test: a passkey registration begun beforehand, an API-key issue, or
    a rotation of a key issued beforehand."""

    if credential == "passkey":
        return await stack.ceremony(principal)

    identity = AuthnIdentity(principal_id=principal)
    keys = stack.ctx.authn.api_key_lifecycle(SPEC)

    if credential == "api_key":
        return lambda: keys.issue_api_key(identity)

    issued = await stack.in_tx(lambda: keys.issue_api_key(identity))

    return lambda: keys.refresh_api_key(issued.key)


CREDENTIALS = pytest.mark.parametrize("credential", ["passkey", "api_key", "api_key_rotation"])

# ----------------------- #


async def test_two_registrations_at_once_stop_at_the_cap(
    pg_client: PostgresClient,
    redis_client: RedisClient,
) -> None:
    stack, principal = await _stack(pg_client, redis_client, revocation=False)
    await stack.in_tx(await stack.ceremony(principal))
    # Both begin under the cap: one passkey of two.
    first, second = await stack.ceremony(principal), await stack.ceremony(principal)
    entered, release = asyncio.Event(), asyncio.Event()

    async with asyncio.timeout(10):
        held = asyncio.create_task(stack.held(first, entered, release))
        await entered.wait()

        racing = asyncio.create_task(stack.in_tx(second))
        await asyncio.sleep(BLOCKED_FOR)

        # The first holds the principal's row until its passkey commits.
        assert not racing.done()

        release.set()
        await held

        with pytest.raises(CoreException) as caught:
            await racing

    assert caught.value.code == "webauthn_registration_failed"
    assert await stack.active("passkey", principal) == CAP


@REVOCATION
@CREDENTIALS
async def test_a_deactivation_waits_for_a_creation_and_closes_its_credential(
    pg_client: PostgresClient,
    redis_client: RedisClient,
    credential: str,
    revocation: bool,
) -> None:
    stack, principal = await _stack(pg_client, redis_client, revocation=revocation)
    create = await _creation(stack, credential, principal)
    entered, release = asyncio.Event(), asyncio.Event()

    async with asyncio.timeout(10):
        creating = asyncio.create_task(stack.held(create, entered, release))
        await entered.wait()

        deactivating = asyncio.create_task(stack.in_tx(stack.deactivate(principal)))
        await asyncio.sleep(BLOCKED_FOR)

        # The creation holds the principal's row until its credential commits.
        assert not deactivating.done()

        release.set()
        await creating
        await deactivating

    assert await stack.active(credential, principal) == 0


@REVOCATION
@CREDENTIALS
async def test_a_creation_waits_for_a_deactivation_and_is_refused(
    pg_client: PostgresClient,
    redis_client: RedisClient,
    credential: str,
    revocation: bool,
) -> None:
    stack, principal = await _stack(pg_client, redis_client, revocation=revocation)
    create = await _creation(stack, credential, principal)
    entered, release = asyncio.Event(), asyncio.Event()

    async with asyncio.timeout(10):
        deactivating = asyncio.create_task(
            stack.held(stack.deactivate(principal), entered, release)
        )
        await entered.wait()

        creating = asyncio.create_task(stack.in_tx(create))
        await asyncio.sleep(BLOCKED_FOR)

        # The deactivation's write holds the row the creation's locking read needs.
        assert not creating.done()

        release.set()
        await deactivating

        with pytest.raises(CoreException) as caught:
            await creating

    assert caught.value.kind is ExceptionKind.AUTHENTICATION
    assert await stack.active(credential, principal) == 0


async def test_a_deactivation_waits_for_a_passkey_enrolled_at_login(
    pg_client: PostgresClient,
    redis_client: RedisClient,
) -> None:
    stack, principal = await _stack(pg_client, redis_client, revocation=False)
    mfa = MfaAdapter(
        route=ROUTE,
        policy=MfaPolicy(mode="required", factors=frozenset({"webauthn"})),
        challenges=challenge_store(stack.ctx),
        webauthn=stack.passkeys,
        acknowledge_no_lockout=True,
    )

    with stack.ctx.inv_ctx.bind(metadata=_invocation_metadata()):
        pending = await mfa.begin(first_factor(principal, utcnow()), lockout_key="k")
        assert pending is not None and pending.enrolment_required
        ceremony = await mfa.challenge(pending.ticket, "webauthn")

    credentials = WebAuthnRegistrationCredentials(
        ceremony_id=ceremony.ceremony_id,  # type: ignore[union-attr]
        credential=authenticator().create(ceremony.options),  # type: ignore[union-attr]
    )
    entered, release = asyncio.Event(), asyncio.Event()

    @asynccontextmanager
    async def held() -> AsyncIterator[None]:
        """The registration's transaction, kept open until *release*."""

        async with stack.ctx.tx_ctx.scope(TX):
            yield
            entered.set()
            await release.wait()

    async def enrol() -> Any:
        with stack.ctx.inv_ctx.bind(metadata=_invocation_metadata()):
            return await mfa.verify(pending.ticket, credentials, registration_tx=held)

    async with asyncio.timeout(10):
        enrolling = asyncio.create_task(enrol())
        await entered.wait()

        deactivating = asyncio.create_task(stack.in_tx(stack.deactivate(principal)))
        await asyncio.sleep(BLOCKED_FOR)

        # The enrolment holds the principal's row until its passkey commits.
        assert not deactivating.done()

        release.set()
        await enrolling
        await deactivating

    assert await stack.active("passkey", principal) == 0
