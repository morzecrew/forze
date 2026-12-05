"""Recipe: keep an app's identity on one machine, sealed in a SQLite store.

The identity documents (accounts, sessions, policy principals) live in ``state.db`` and the
login lockout counters in ``state.counters.db``, every row sealed by a keyring over a
``LockableKeyManagement``. Nothing runs beside the app: no database server, no Redis.
The store refuses with ``core.crypto.locked`` until the operator unlocks the keys, and a
session issued before a restart refreshes after it.

Run it:  uv run python -m examples.recipes.identity_on_one_machine.app   (a temp directory)
Exercised by tests/unit/test_examples/test_identity_on_one_machine.py.
"""

from __future__ import annotations

import asyncio
import tempfile
from pathlib import Path
from uuid import UUID

import structlog

from forze.application.contracts.authn import (
    AuthnSpec,
    IssuedTokens,
    PasswordCredentials,
    RefreshTokenCredentials,
)
from forze.application.contracts.counter import CounterSpec
from forze.application.contracts.crypto import KeyRef, StaticKeyDirectory
from forze.application.execution import (
    CryptoDepsModule,
    DepsRegistry,
    ExecutionContext,
    ExecutionRuntime,
    LifecyclePlan,
)
from forze.application.integrations.authn import LOCKOUT_COUNTER_ROUTE, LockoutConfig
from forze.base.exceptions import CoreException
from forze.base.logging import configure_logging
from forze.base.logging.constants import LogLevel
from forze_identity.authn import (
    AuthnDepsModule,
    AuthnKernelConfig,
    authn_session_purge_lifecycle_step,
)
from forze_identity.authn.application.specs import password_account_spec, session_spec
from forze_identity.authn.services import PasswordConfig
from forze_identity.authz.application.specs import policy_principal_spec
from forze_identity.authz.domain.models.policy_principal import CreatePolicyPrincipalCmd
from forze_kms.local import LockableKeyManagement
from forze_sqlite import (
    SqliteClient,
    SqliteDepsModule,
    sqlite_counter_purge_lifecycle_step,
    sqlite_lifecycle_step,
)

_LOGGER_NAME = "identity_on_one_machine"
log = structlog.get_logger(_LOGGER_NAME)


def _setup_logging(level: LogLevel) -> None:
    # Only when run as a script, so imports and tests leave global logging alone.
    configure_logging(level=level, logger_names=[_LOGGER_NAME, "forze"])


# --8<-- [start:wiring]
APP = AuthnSpec(name="app", enabled_methods=frozenset({"password", "token"}))
TX = "identity"

# In an app these come from a secret store, never from source.
KERNEL = AuthnKernelConfig(
    access_token_secret=b"demo-access-token-secret-32bytes",
    refresh_token_pepper=b"demo-refresh-token-pepper-32byte",
    password=PasswordConfig(),
)


def runtime(directory: Path, kms: LockableKeyManagement) -> ExecutionRuntime:
    return ExecutionRuntime(
        deps=DepsRegistry.from_modules(
            CryptoDepsModule(kms=kms, directory=StaticKeyDirectory(KeyRef(key_id="k1"))),
            SqliteDepsModule(
                client=SqliteClient(directory=directory),
                documents=[
                    password_account_spec.name,
                    session_spec.name,
                    policy_principal_spec.name,
                ],
                counters=[LOCKOUT_COUNTER_ROUTE],
                tx=[TX],
            ),
            AuthnDepsModule(
                kernel=KERNEL,
                authn={APP.name: APP.enabled_methods},
                token_lifecycle={APP.name},
                password_account_provisioning={APP.name},
                lockout=LockoutConfig(threshold=3),
            ),
        ).freeze(),
        lifecycle=LifecyclePlan.from_steps(
            sqlite_lifecycle_step(),
            # Deletes the store's lapsed counters on an interval, whether or not anyone writes.
            sqlite_counter_purge_lifecycle_step(specs=[CounterSpec(name=LOCKOUT_COUNTER_ROUTE)]),
            # Each refresh adds a session row; this deletes one a retention after it expires.
            authn_session_purge_lifecycle_step(),
        ).freeze(),
    )


# --8<-- [end:wiring]
# --8<-- [start:flows]
async def sign_up(ctx: ExecutionContext, principal: UUID, login: str, password: str) -> None:
    async with ctx.tx_ctx.scope(TX):
        await ctx.doc.command(policy_principal_spec).create(
            CreatePolicyPrincipalCmd(kind="user"), id=principal
        )
        await ctx.authn.password_account_provisioning(APP).register_with_password(
            principal, PasswordCredentials(login=login, password=password)
        )


async def log_in(ctx: ExecutionContext, login: str, password: str) -> IssuedTokens:
    result = await ctx.authn.authn(APP).authenticate_with_password(
        PasswordCredentials(login=login, password=password)
    )

    async with ctx.tx_ctx.scope(TX):
        return await ctx.authn.token_lifecycle(APP).issue_tokens(result.identity)


async def refresh(ctx: ExecutionContext, tokens: IssuedTokens) -> IssuedTokens:
    if tokens.refresh is None:
        raise ValueError("no refresh token was issued")

    async with ctx.tx_ctx.scope(TX):
        return await ctx.authn.token_lifecycle(APP).refresh_tokens(
            RefreshTokenCredentials(token=tokens.refresh.token.token)
        )


# --8<-- [end:flows]


async def main() -> None:
    kms = LockableKeyManagement()
    principal = UUID("0192f3a0-0000-7000-8000-000000000001")

    with tempfile.TemporaryDirectory() as directory:
        first = runtime(Path(directory), kms)

        async with first.scope():
            ctx = first.get_context()

            try:
                await log_in(ctx, "ada", "correct horse battery staple")

            except CoreException as locked:
                log.info("identity refuses while the keys are locked", code=locked.code)

            kms.unlock({"k1": bytes(32)})  # in an app: PassphraseKeyFile.unlock(passphrase)
            await sign_up(ctx, principal, "ada", "correct horse battery staple")
            tokens = await log_in(ctx, "ada", "correct horse battery staple")
            log.info("logged in", principal=str(principal))

        second = runtime(Path(directory), kms)  # a restart over the same files

        async with second.scope():
            await refresh(second.get_context(), tokens)
            log.info("the session issued before the restart refreshed after it")


if __name__ == "__main__":
    _setup_logging("info")
    asyncio.run(main())
