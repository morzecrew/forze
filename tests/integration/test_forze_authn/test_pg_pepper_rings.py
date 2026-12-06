"""Versioned peppers on Postgres: rows stored under each configured pepper are found.

The unit suite runs the lookups on mock documents; here the same candidate lookups run against
Postgres, where a lookup by several digests is one membership query and a session is read one
candidate at a time. Rows written by a bare ``bytes`` pepper, as earlier releases wrote them, are
found by a ring that keeps that pepper unnamed among its previous ones.
"""

from __future__ import annotations

import secrets
from datetime import timedelta
from uuid import uuid4

import pytest
from psycopg import sql

pytest.importorskip("argon2")
pytest.importorskip("jwt")

from forze.application.contracts.authn import (
    ApiKeyCredentials,
    AuthnIdentity,
    RefreshTokenCredentials,
)
from forze.base.exceptions import CoreException
from forze.base.primitives import utcnow
from forze_identity.authn import HmacApiKeyVerifier, Pepper, PepperRing
from forze_identity.authn.adapters import ApiKeyLifecycleAdapter, TokenLifecycleAdapter
from forze_identity.authn.adapters._utils import find_password_reset_by_digest
from forze_identity.authn.application.specs import (
    api_key_account_spec,
    password_reset_spec,
    session_spec,
)
from forze_identity.authn.domain.models.reset import CreatePasswordResetCmd
from forze_identity.authn.services import (
    AccessTokenService,
    ApiKeyService,
    Hs256Signer,
    RefreshTokenService,
    ResetTokenService,
)
from forze_postgres.kernel.client.client import PostgresClient
from tests.integration.test_forze_authn.test_pg_authn_integration import (
    _authn_pg_setup,
    _eligibility,
    _invocation_metadata,
)
from tests.support.authn_pg_fixtures import insert_policy_principal_row

pytestmark = [pytest.mark.integration, pytest.mark.asyncio]

# ----------------------- #

LEGACY, MIDDLE, NEW = (secrets.token_bytes(32) for _ in range(3))

ROTATING = PepperRing(
    active=Pepper(secret=NEW, id="p2"),
    previous=(Pepper(secret=MIDDLE, id="p1"), Pepper(secret=LEGACY)),
)
RETIRED = PepperRing(active=Pepper(secret=NEW, id="p2"), previous=(Pepper(secret=MIDDLE, id="p1"),))
WRITERS: tuple[bytes | PepperRing, ...] = (
    LEGACY,
    PepperRing(active=Pepper(secret=MIDDLE, id="p1")),
    PepperRing(active=Pepper(secret=NEW, id="p2")),
)
"""What wrote each row: the legacy bare pepper, then each named pepper as the active one."""

# The counts the docs give, over this suite's tables.
LIVE_SESSIONS_LIKE = (
    "SELECT count(*) FROM {table} WHERE refresh_digest LIKE %s"
    " AND revoked_at IS NULL AND expires_at > now()"
)
ACTIVE_KEYS_NOT_LIKE = (
    "SELECT count(*) FROM {table} WHERE key_hash NOT LIKE %s"
    " AND is_active AND (expires_at IS NULL OR expires_at > now())"
)


async def _count(pg_client: PostgresClient, query: str, table: str, pattern: str) -> int:
    row = await pg_client.fetch_one(
        sql.SQL(query).format(table=sql.Identifier("public", table)),
        (pattern,),
        row_factory="tuple",
    )
    assert row is not None
    return int(row[0])


async def test_pg_api_keys_under_every_configured_pepper_are_found(
    pg_client: PostgresClient,
) -> None:
    suffix = uuid4().hex[:12]
    ctx = await _authn_pg_setup(pg_client, suffix=suffix)
    pid = uuid4()
    await insert_policy_principal_row(pg_client, table=f"authz_pri_{suffix}", principal_id=pid)
    keys = []

    with ctx.inv_ctx.bind(metadata=_invocation_metadata()):
        for writer in WRITERS:
            issued = await ApiKeyLifecycleAdapter(
                api_key_svc=ApiKeyService(pepper=writer),
                ak_qry=ctx.document.query(api_key_account_spec),
                ak_cmd=ctx.document.command(api_key_account_spec),
                eligibility=_eligibility(ctx),
            ).issue_api_key(AuthnIdentity(principal_id=pid))
            keys.append(issued.key.key)

        # One key under the unnamed pepper: its digest is the only one with no colon.
        assert await _count(pg_client, ACTIVE_KEYS_NOT_LIKE, f"authn_ak_{suffix}", "%:%") == 1

        for ring, found in ((ROTATING, keys), (RETIRED, keys[1:])):
            verifier = HmacApiKeyVerifier(
                api_key_svc=ApiKeyService(pepper=ring),
                ak_qry=ctx.document.query(api_key_account_spec),
            )

            for key in found:
                verified = await verifier.verify_api_key(ApiKeyCredentials(key=key))
                assert verified.subject == str(pid)

        with pytest.raises(CoreException):
            await verifier.verify_api_key(ApiKeyCredentials(key=keys[0]))


async def test_pg_sessions_under_every_configured_pepper_refresh(
    pg_client: PostgresClient,
) -> None:
    suffix = uuid4().hex[:12]
    ctx = await _authn_pg_setup(pg_client, suffix=suffix)
    pid = uuid4()
    await insert_policy_principal_row(pg_client, table=f"authz_pri_{suffix}", principal_id=pid)
    access_svc = AccessTokenService(signer=Hs256Signer(secret=secrets.token_bytes(32)))

    def lifecycle(pepper: bytes | PepperRing) -> TokenLifecycleAdapter:
        return TokenLifecycleAdapter(
            access_svc=access_svc,
            refresh_svc=RefreshTokenService(pepper=pepper),
            session_qry=ctx.document.query(session_spec),
            session_cmd=ctx.document.command(session_spec),
            eligibility=_eligibility(ctx),
        )

    with ctx.inv_ctx.bind(metadata=_invocation_metadata()):
        tokens = []

        for writer in WRITERS:
            issued = await lifecycle(writer).issue_tokens(AuthnIdentity(principal_id=pid))
            assert issued.refresh is not None
            tokens.append(issued.refresh.token)

        legacy_again = (await lifecycle(LEGACY).issue_tokens(AuthnIdentity(principal_id=pid))).refresh
        assert legacy_again is not None
        sessions = f"authn_sess_{suffix}"
        assert await _count(pg_client, LIVE_SESSIONS_LIKE, sessions, "p1:%") == 1
        assert await _count(pg_client, LIVE_SESSIONS_LIKE, sessions, "p2:%") == 1

        for token in tokens:
            rotated = await lifecycle(ROTATING).refresh_tokens(token)
            assert rotated.refresh is not None

        with pytest.raises(CoreException) as caught:
            await lifecycle(RETIRED).refresh_tokens(
                RefreshTokenCredentials(token=legacy_again.token.token)
            )

        assert caught.value.summary == "Invalid refresh token"


async def test_pg_resets_under_every_configured_pepper_are_found(
    pg_client: PostgresClient,
) -> None:
    suffix = uuid4().hex[:12]
    ctx = await _authn_pg_setup(pg_client, suffix=suffix)
    resets = ctx.document.command(password_reset_spec)
    tokens = []

    with ctx.inv_ctx.bind(metadata=_invocation_metadata()):
        for writer in WRITERS:
            service = ResetTokenService(pepper=writer)
            token = service.generate_token()
            await resets.create(
                CreatePasswordResetCmd(
                    principal_id=uuid4(),
                    token_digest=service.calculate_token_digest(token),
                    expires_at=utcnow() + timedelta(hours=1),
                ),
                return_new=False,
            )
            tokens.append(token)

        for ring, found in ((ROTATING, tokens), (RETIRED, tokens[1:])):
            service = ResetTokenService(pepper=ring)

            for token in found:
                row = await find_password_reset_by_digest(
                    ctx.document.query(password_reset_spec), service.candidate_digests(token)
                )
                assert row is not None and service.verify_token(token, row.token_digest)

        assert (
            await find_password_reset_by_digest(
                ctx.document.query(password_reset_spec),
                ResetTokenService(pepper=RETIRED).candidate_digests(tokens[0]),
            )
            is None
        )
