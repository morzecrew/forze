"""The session purge, shared by every document store (the mock, Postgres, Mongo and SQLite)
and the mock's stand-in token lifecycle.

The scenario takes a context whose document plane serves ``session_spec``, and runs the real
token lifecycle and the purge step's tick over it; or the stand-in and a view of its sessions.
"""

from __future__ import annotations

from collections.abc import Awaitable, Callable
from datetime import timedelta
from typing import Any
from uuid import uuid4

import pytest

from forze.application.contracts.authn import (
    AuthnIdentity,
    IssuedTokens,
    RefreshTokenCredentials,
    RefreshTokenReuseError,
    TokenLifecyclePort,
)
from forze.application.execution import ExecutionContext
from forze.base.exceptions import CoreException, ExceptionKind
from forze_identity.authn.adapters import (
    AllowAllPrincipalEligibilityAdapter,
    TokenLifecycleAdapter,
)
from forze_identity.authn.application.specs import session_spec
from forze_identity.authn.execution import authn_session_purge_lifecycle_step
from forze_identity.authn.services import (
    AccessTokenService,
    Hs256Signer,
    RefreshTokenConfig,
    RefreshTokenService,
)
from tests.support.second_factor_conformance import START, frozen_clock

# ----------------------- #

LIFETIME = timedelta(days=7)
"""The refresh lifetime of the scenario's sessions."""

RETENTION = timedelta(days=2)
"""How long the scenario's purge keeps a row past its expiry."""

SessionRows = Callable[[], Awaitable[list[tuple[Any, bool]]]]
"""Each session kept: its id, and whether it is live (neither revoked nor rotated)."""


def _lifecycle(ctx: ExecutionContext) -> TokenLifecycleAdapter:
    return TokenLifecycleAdapter(
        access_svc=AccessTokenService(signer=Hs256Signer(secret=b"k" * 32)),
        refresh_svc=RefreshTokenService(
            pepper=b"p" * 32,
            config=RefreshTokenConfig(expires_in=LIFETIME),
        ),
        session_qry=ctx.doc.query(session_spec),
        session_cmd=ctx.doc.command(session_spec),
        eligibility=AllowAllPrincipalEligibilityAdapter(),
    )


def _document_rows(ctx: ExecutionContext) -> SessionRows:
    sessions = ctx.doc.query(session_spec)

    async def rows() -> list[tuple[Any, bool]]:
        return [
            (row.id, row.revoked_at is None and row.rotated_at is None)
            for row in (await sessions.find_many()).hits
        ]

    return rows


def _refresh_token(issued: IssuedTokens) -> RefreshTokenCredentials:
    if issued.refresh is None:
        raise AssertionError("no refresh token issued")

    return issued.refresh.token


async def _purge_tick(ctx: ExecutionContext) -> None:
    step = authn_session_purge_lifecycle_step(retention=RETENTION)
    await step.startup._tick(ctx)  # type: ignore[attr-defined]


# ....................... #


async def run_session_purge_scenario(
    ctx: ExecutionContext,
    *,
    lifecycle: TokenLifecyclePort | None = None,
    rows: SessionRows | None = None,
) -> None:
    """A rotated token's row outlives its expiry by the retention. Replayed inside it, after a
    purge tick, the token is still reuse and revokes its family; past it, the row is deleted
    and the token is an invalid one, not reuse.

    :param lifecycle: The lifecycle under test, with a 7-day refresh lifetime; by default the
        real one over the context's ``session_spec`` documents.
    :param rows: The sessions *lifecycle* keeps; by default those documents.
    """

    if lifecycle is None:
        lifecycle = _lifecycle(ctx)

    if rows is None:
        rows = _document_rows(ctx)

    with frozen_clock() as clock:
        first = _refresh_token(await lifecycle.issue_tokens(AuthnIdentity(principal_id=uuid4())))
        ((first_id, _),) = await rows()
        clock.instant += timedelta(hours=1)
        second = _refresh_token(await lifecycle.refresh_tokens(first))
        clock.instant += timedelta(days=6)
        await lifecycle.refresh_tokens(second)

        # The first row expired a day ago and the second 23 hours ago, both inside the
        # retention, so the tick keeps all three.
        clock.instant = START + LIFETIME + timedelta(days=1)
        await _purge_tick(ctx)

        assert len(await rows()) == 3

        with pytest.raises(RefreshTokenReuseError):
            await lifecycle.refresh_tokens(first)

        assert not any(live for _, live in await rows()), (
            "the reuse left the family's live session unrevoked"
        )

        # The retention has run out for the first row only: the tick deletes it, and its
        # token is now an unknown one, refused without revoking anything.
        clock.instant = START + LIFETIME + RETENTION
        await _purge_tick(ctx)

        # The second row, inside its retention, and the third, unexpired, are kept.
        kept = await rows()

        assert len(kept) == 2
        assert first_id not in {session_id for session_id, _ in kept}

        with pytest.raises(CoreException) as caught:
            await lifecycle.refresh_tokens(first)

        assert not isinstance(caught.value, RefreshTokenReuseError)
        assert caught.value.kind is ExceptionKind.AUTHENTICATION

        # The second row is still inside its retention, so its token is still reuse.
        with pytest.raises(RefreshTokenReuseError):
            await lifecycle.refresh_tokens(second)
