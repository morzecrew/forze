"""Integration tests for Postgres-backed token refresh, revoke, and reuse detection."""

from __future__ import annotations

import secrets
from datetime import UTC, datetime, timedelta
from uuid import uuid4

import pytest

pytest.importorskip("jwt")

import attrs

from forze.application.contracts.authn import (
    AccessTokenCredentials,
    AuthnContext,
    AuthnIdentity,
    PasswordFactor,
    RefreshTokenCredentials,
)
from forze.application.contracts.transaction import TransactionManagerDepKey
from forze.application.execution import Deps
from forze.application.hooks.authn import RecentAuthRequired
from forze.base.exceptions import CoreException, ExceptionKind
from forze.base.primitives import utcnow
from forze.testing import context_from_deps
from forze_identity.authn.adapters import (
    PasswordAccountKnowledgeFactor,
    ReauthenticationAdapter,
    TokenLifecycleAdapter,
)
from forze_identity.authn.application.specs import password_account_spec
from forze_identity.authn.domain.models.account import CreatePasswordAccountCmd
from forze_identity.authn.domain.models.session import CreateSessionCmd
from forze_identity.authn.services import (
    AccessTokenConfig,
    AccessTokenService,
    Hs256Signer,
    PasswordConfig,
    PasswordService,
    RefreshTokenConfig,
    RefreshTokenService,
)
from forze_postgres.execution.deps import postgres_txmanager
from forze_postgres.kernel.client.client import PostgresClient
from tests.integration.test_forze_authn.test_pg_authn_integration import (
    _authn_pg_deps,
    _authn_pg_setup,
    _eligibility,
    _invocation_metadata,
    _orchestrator,
    session_spec,
)
from tests.support.authn_pg_fixtures import create_authn_tables, insert_policy_principal_row
from tests.support.session_purge_conformance import run_session_purge_scenario

pytestmark = [pytest.mark.integration, pytest.mark.asyncio]


def _token_services(
    ctx,
    *,
    pepper: bytes,
    reuse_grace: timedelta = timedelta(0),
    audience: str = "forze",
) -> tuple[TokenLifecycleAdapter, AccessTokenService]:
    access_svc = AccessTokenService(
        signer=Hs256Signer(secret=secrets.token_bytes(32)),
        config=AccessTokenConfig(audience=audience),
    )
    refresh_svc = RefreshTokenService(
        pepper=pepper,
        config=RefreshTokenConfig(expires_in=timedelta(days=30), reuse_grace=reuse_grace),
    )
    adapter = TokenLifecycleAdapter(
        access_svc=access_svc,
        refresh_svc=refresh_svc,
        session_qry=ctx.document.query(session_spec),
        session_cmd=ctx.document.command(session_spec),
        eligibility=_eligibility(ctx),
    )
    return adapter, access_svc


async def test_refresh_tokens_rotates_session_and_bearer_auth(
    pg_client: PostgresClient,
) -> None:
    suffix = uuid4().hex[:12]
    pepper = secrets.token_bytes(32)
    ctx = await _authn_pg_setup(pg_client, suffix=suffix)
    pid = uuid4()
    await insert_policy_principal_row(
        pg_client,
        table=f"authz_pri_{suffix}",
        principal_id=pid,
    )

    adapter, access_svc = _token_services(ctx, pepper=pepper)
    identity = AuthnIdentity(principal_id=pid)

    with ctx.inv_ctx.bind(metadata=_invocation_metadata()):
        issued = await adapter.issue_tokens(identity)

    assert issued.refresh is not None
    old_refresh = issued.refresh.token
    old_access = issued.access.token

    with ctx.inv_ctx.bind(metadata=_invocation_metadata()):
        rotated = await adapter.refresh_tokens(old_refresh)

    assert rotated.refresh is not None
    assert rotated.refresh.token.token != old_refresh.token

    session_qry = ctx.document.query(session_spec)
    authn = _orchestrator(
        eligibility=_eligibility(ctx),
        access_svc=access_svc,
        session_qry=session_qry,
        methods=frozenset({"token"}),
    )
    with ctx.inv_ctx.bind(metadata=_invocation_metadata()):
        bearer = await authn.authenticate_with_token(
            AccessTokenCredentials(
                token=rotated.access.token.token,
                scheme=rotated.access.token.scheme,
            ),
        )
    assert bearer.identity.principal_id == pid

    with ctx.inv_ctx.bind(metadata=_invocation_metadata()):
        with pytest.raises(CoreException) as exc_info:
            await authn.authenticate_with_token(
                AccessTokenCredentials(
                    token=old_access.token,
                    scheme=old_access.scheme,
                ),
            )
    assert exc_info.value.code == "session_revoked"

    with ctx.inv_ctx.bind(metadata=_invocation_metadata()):
        sessions = await ctx.document.query(session_spec).find_many(
            filters={"$values": {"principal_id": pid}},
        )

    assert len(sessions.hits) == 2
    assert any(s.rotated_at is not None for s in sessions.hits)


async def test_revoke_tokens_blocks_bearer_auth(pg_client: PostgresClient) -> None:
    suffix = uuid4().hex[:12]
    pepper = secrets.token_bytes(32)
    ctx = await _authn_pg_setup(pg_client, suffix=suffix)
    pid = uuid4()
    await insert_policy_principal_row(
        pg_client,
        table=f"authz_pri_{suffix}",
        principal_id=pid,
    )

    adapter, access_svc = _token_services(ctx, pepper=pepper)
    identity = AuthnIdentity(principal_id=pid)

    with ctx.inv_ctx.bind(metadata=_invocation_metadata()):
        issued = await adapter.issue_tokens(identity)

    access_creds = issued.access.token
    authn = _orchestrator(
        eligibility=_eligibility(ctx),
        access_svc=access_svc,
        session_qry=ctx.document.query(session_spec),
        methods=frozenset({"token"}),
    )

    with ctx.inv_ctx.bind(metadata=_invocation_metadata()):
        await adapter.revoke_tokens(identity)

    with ctx.inv_ctx.bind(metadata=_invocation_metadata()):
        with pytest.raises(CoreException) as exc_info:
            await authn.authenticate_with_token(
                AccessTokenCredentials(
                    token=access_creds.token,
                    scheme=access_creds.scheme,
                ),
            )

    assert exc_info.value.kind is ExceptionKind.AUTHENTICATION
    assert exc_info.value.code == "session_revoked"


async def test_revoke_tokens_blocks_refresh(pg_client: PostgresClient) -> None:
    suffix = uuid4().hex[:12]
    pepper = secrets.token_bytes(32)
    ctx = await _authn_pg_setup(pg_client, suffix=suffix)
    pid = uuid4()
    await insert_policy_principal_row(
        pg_client,
        table=f"authz_pri_{suffix}",
        principal_id=pid,
    )

    adapter, _access_svc = _token_services(ctx, pepper=pepper)
    identity = AuthnIdentity(principal_id=pid)

    with ctx.inv_ctx.bind(metadata=_invocation_metadata()):
        issued = await adapter.issue_tokens(identity)

    assert issued.refresh is not None

    with ctx.inv_ctx.bind(metadata=_invocation_metadata()):
        await adapter.revoke_tokens(identity)

    with ctx.inv_ctx.bind(metadata=_invocation_metadata()):
        with pytest.raises(CoreException) as exc_info:
            await adapter.refresh_tokens(issued.refresh.token)

    assert exc_info.value.kind is ExceptionKind.AUTHENTICATION


async def test_refresh_reuse_revokes_token_family(pg_client: PostgresClient) -> None:
    suffix = uuid4().hex[:12]
    pepper = secrets.token_bytes(32)
    ctx = await _authn_pg_setup(pg_client, suffix=suffix)
    pid = uuid4()
    await insert_policy_principal_row(
        pg_client,
        table=f"authz_pri_{suffix}",
        principal_id=pid,
    )

    adapter, _access_svc = _token_services(ctx, pepper=pepper)
    identity = AuthnIdentity(principal_id=pid)

    with ctx.inv_ctx.bind(metadata=_invocation_metadata()):
        issued = await adapter.issue_tokens(identity)

    assert issued.refresh is not None
    stale_refresh = issued.refresh.token

    with ctx.inv_ctx.bind(metadata=_invocation_metadata()):
        await adapter.refresh_tokens(stale_refresh)

    with ctx.inv_ctx.bind(metadata=_invocation_metadata()):
        with pytest.raises(CoreException) as exc_info:
            await adapter.refresh_tokens(stale_refresh)

    assert exc_info.value.kind is ExceptionKind.AUTHENTICATION

    with ctx.inv_ctx.bind(metadata=_invocation_metadata()):
        sessions = await ctx.document.query(session_spec).find_many(
            filters={"$values": {"principal_id": pid}},
        )

    # The rotated session was already refused; the family's live one is now revoked.
    live = [s for s in sessions.hits if s.rotated_at is None]
    assert len(sessions.hits) == 2
    assert len(live) == 1
    assert live[0].revoked_at is not None


async def test_refresh_within_the_reuse_grace_is_superseded(pg_client: PostgresClient) -> None:
    suffix = uuid4().hex[:12]
    ctx = await _authn_pg_setup(pg_client, suffix=suffix)
    pid = uuid4()
    await insert_policy_principal_row(
        pg_client,
        table=f"authz_pri_{suffix}",
        principal_id=pid,
    )

    adapter, _access_svc = _token_services(
        ctx,
        pepper=secrets.token_bytes(32),
        reuse_grace=timedelta(seconds=10),
    )

    with ctx.inv_ctx.bind(metadata=_invocation_metadata()):
        issued = await adapter.issue_tokens(AuthnIdentity(principal_id=pid))
        assert issued.refresh is not None
        rotated = await adapter.refresh_tokens(issued.refresh.token)

        with pytest.raises(CoreException) as exc_info:
            await adapter.refresh_tokens(issued.refresh.token)

        sessions = await ctx.document.query(session_spec).find_many(
            filters={"$values": {"principal_id": pid}},
        )

    assert exc_info.value.code == "refresh_superseded"
    assert all(s.revoked_at is None for s in sessions.hits)
    assert rotated.refresh is not None

    with ctx.inv_ctx.bind(metadata=_invocation_metadata()):
        assert (await adapter.refresh_tokens(rotated.refresh.token)).refresh is not None


async def test_two_audiences_on_one_session_table_refresh_only_their_own(
    pg_client: PostgresClient,
) -> None:
    suffix = uuid4().hex[:12]
    pepper = secrets.token_bytes(32)
    ctx = await _authn_pg_setup(pg_client, suffix=suffix)
    pid = uuid4()
    await insert_policy_principal_row(
        pg_client,
        table=f"authz_pri_{suffix}",
        principal_id=pid,
    )

    api, api_access = _token_services(ctx, pepper=pepper, audience="api")
    admin, _admin_access = _token_services(ctx, pepper=pepper, audience="admin")
    session_qry = ctx.document.query(session_spec)

    async def refused(token: RefreshTokenCredentials) -> None:
        with pytest.raises(CoreException) as exc_info:
            await admin.refresh_tokens(token)

        assert type(exc_info.value) is CoreException
        assert exc_info.value.summary == "Invalid refresh token"

    with ctx.inv_ctx.bind(metadata=_invocation_metadata()):
        issued = await api.issue_tokens(AuthnIdentity(principal_id=pid))
        assert issued.refresh is not None
        old = issued.refresh.token

        await refused(old)
        await admin.revoke_tokens_by_refresh_token(old)

        rotated = await api.refresh_tokens(old)
        assert rotated.refresh is not None

        # A rotated token at the other audience is refused, not taken for reuse.
        await refused(old)

        sessions = await session_qry.find_many(filters={"$values": {"principal_id": pid}})
        assert all(s.revoked_at is None for s in sessions.hits)
        assert (await api_access.verify_token(rotated.access.token.token))["aud"] == "api"
        assert (await api.refresh_tokens(rotated.refresh.token)).refresh is not None

        # A row stored under the unbound digest refreshes once, into a bound successor.
        legacy = api.refresh_svc.generate_token()
        await ctx.document.command(session_spec).create(
            CreateSessionCmd(
                principal_id=pid,
                refresh_digest=api.refresh_svc.calculate_token_digest(legacy),
                expires_at=utcnow() + timedelta(days=1),
            )
        )
        successor = await admin.refresh_tokens(RefreshTokenCredentials(token=legacy))
        assert successor.refresh is not None

        with pytest.raises(CoreException) as exc_info:
            await api.refresh_tokens(successor.refresh.token)

        assert type(exc_info.value) is CoreException
        assert (await admin.refresh_tokens(successor.refresh.token)).refresh is not None


async def test_refresh_carries_the_authentication_context(pg_client: PostgresClient) -> None:
    # A Postgres app adds no column: the context rides the refresh token, under its digest.
    suffix = uuid4().hex[:12]
    ctx = await _authn_pg_setup(pg_client, suffix=suffix)
    pid = uuid4()
    await insert_policy_principal_row(
        pg_client,
        table=f"authz_pri_{suffix}",
        principal_id=pid,
    )

    adapter, access_svc = _token_services(ctx, pepper=secrets.token_bytes(32))
    login = AuthnContext(amr=frozenset({"pwd"}), auth_time=datetime(2026, 6, 1, tzinfo=UTC))
    authn = _orchestrator(
        eligibility=_eligibility(ctx),
        access_svc=access_svc,
        session_qry=ctx.document.query(session_spec),
        methods=frozenset({"token"}),
    )

    with ctx.inv_ctx.bind(metadata=_invocation_metadata()):
        issued = await adapter.issue_tokens(AuthnIdentity(principal_id=pid, context=login))

    assert issued.refresh is not None
    presented = issued.refresh.token.token
    random, segment = presented.split(".")

    for tampered in (random, f"{random}.{segment}AAAA", f"{presented}."):
        with (
            ctx.inv_ctx.bind(metadata=_invocation_metadata()),
            pytest.raises(CoreException, match="Invalid refresh token"),
        ):
            await adapter.refresh_tokens(RefreshTokenCredentials(token=tampered))

    with ctx.inv_ctx.bind(metadata=_invocation_metadata()):
        rotated = await adapter.refresh_tokens(issued.refresh.token)
        bound = await authn.authenticate_with_token(rotated.access.token)

    assert bound.identity.context is not None
    assert bound.identity.context.amr == login.amr
    assert bound.identity.context.auth_time == login.auth_time


async def test_reauthenticate_rotates_the_session_and_passes_step_up(
    pg_client: PostgresClient,
) -> None:
    # The step-up criterion on Postgres: refused stale, passed after a password re-check
    # rotated the session in a transaction; the old access token is refused, the old refresh
    # token is superseded within the grace and reuse after it.
    suffix = uuid4().hex[:12]
    await create_authn_tables(pg_client, suffix=suffix)
    ctx = context_from_deps(
        _authn_pg_deps(pg_client, suffix=suffix).merge(
            Deps.routed({TransactionManagerDepKey: {"tx": postgres_txmanager}})
        )
    )
    pid = uuid4()
    await insert_policy_principal_row(pg_client, table=f"authz_pri_{suffix}", principal_id=pid)

    secret = secrets.token_urlsafe(12)
    hasher = PasswordService(config=PasswordConfig(time_cost=1, memory_cost=8, parallelism=1))
    recheck = ReauthenticationAdapter(
        knowledge=PasswordAccountKnowledgeFactor(
            password_svc=hasher, pa_qry=ctx.document.query(password_account_spec)
        ),
        acknowledge_no_lockout=True,
    )
    adapter, access_svc = _token_services(
        ctx, pepper=secrets.token_bytes(32), reuse_grace=timedelta(seconds=10)
    )
    authn = _orchestrator(
        eligibility=_eligibility(ctx),
        access_svc=access_svc,
        session_qry=ctx.document.query(session_spec),
        methods=frozenset({"token"}),
    )
    login_at = datetime.now(tz=UTC) - timedelta(hours=1)
    guard = RecentAuthRequired(max_age=timedelta(minutes=5))

    with ctx.inv_ctx.bind(metadata=_invocation_metadata()):
        await ctx.document.command(password_account_spec).create(
            CreatePasswordAccountCmd(
                principal_id=pid, username="alice", password_hash=hasher.hash_password_sync(secret)
            )
        )
        issued = await adapter.issue_tokens(
            AuthnIdentity(
                principal_id=pid, context=AuthnContext(amr=frozenset({"pwd"}), auth_time=login_at)
            )
        )
        stale = (await authn.authenticate_with_token(issued.access.token)).identity

    with (
        ctx.inv_ctx.bind(metadata=_invocation_metadata(), authn=stale),
        pytest.raises(CoreException) as refused,
    ):
        await guard(ctx)(None)

    with ctx.inv_ctx.bind(metadata=_invocation_metadata()):
        context = await recheck.reauthenticate(stale, PasswordFactor(password=secret))

        async with ctx.tx_ctx.scope("tx"):
            reissued = await adapter.reissue_tokens(attrs.evolve(stale, context=context))

        fresh = (await authn.authenticate_with_token(reissued.access.token)).identity

        with pytest.raises(CoreException) as old_access:
            await authn.authenticate_with_token(issued.access.token)

        assert issued.refresh is not None

        with pytest.raises(CoreException) as superseded:
            await adapter.refresh_tokens(issued.refresh.token)

    with ctx.inv_ctx.bind(metadata=_invocation_metadata(), authn=fresh):
        await guard(ctx)(None)

    assert refused.value.code == "insufficient_user_authentication"
    assert old_access.value.code == "session_revoked"
    assert superseded.value.code == "refresh_superseded"
    assert fresh.context is not None and fresh.context.amr == frozenset({"pwd"})


async def test_the_session_purge_keeps_a_rotated_row_for_its_retention(
    pg_client: PostgresClient,
) -> None:
    # The mock leg is tests/unit/test_forze_identity/authn/test_session_purge_step.py.
    await run_session_purge_scenario(await _authn_pg_setup(pg_client, suffix=uuid4().hex[:12]))
