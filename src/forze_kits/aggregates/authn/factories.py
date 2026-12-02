"""Factories for authn usecase registries."""

import functools
import inspect
import types
from collections.abc import Callable, Iterable
from enum import StrEnum
from typing import Any

from forze.application.contracts.authn import (
    ApiKeyLifecycleDepKey,
    AuthnDepKey,
    AuthnSpec,
    MfaDepKey,
    MfaPort,
    PasswordLifecycleDepKey,
    PasswordResetDepKey,
    PrincipalDeactivationDepKey,
    ReauthenticationDepKey,
    RecoveryCodesDepKey,
    TokenLifecycleDepKey,
    TotpLifecycleDepKey,
    WebAuthnCeremonyDepKey,
    WebAuthnCredentialLifecycleDepKey,
)
from forze.application.contracts.execution import BeforeStep, DeclaresAuthz
from forze.application.contracts.outbox import OutboxSpec
from forze.application.execution import ExecutionContext
from forze.application.execution.operations import OperationDescriptor
from forze.application.execution.operations.registry import OperationRegistry
from forze.application.hooks.authn import AuthnRequired, RecentAuthRequired
from forze.base.exceptions import exc
from forze.base.primitives import StrKey, StrKeyNamespace

from .dto import (
    AuthnApiKeyListDTO,
    AuthnChangePasswordRequestDTO,
    AuthnIssueApiKeyRequestDTO,
    AuthnIssuedApiKeyDTO,
    AuthnLoginRequestDTO,
    AuthnLoginResponseDTO,
    AuthnMfaChallengeDTO,
    AuthnMfaChallengeRequestDTO,
    AuthnMfaVerifyRequestDTO,
    AuthnPasswordResetAckDTO,
    AuthnPrincipalRefDTO,
    AuthnReauthenticateRequestDTO,
    AuthnRecoveryCodesCountDTO,
    AuthnRecoveryCodesDTO,
    AuthnRefreshRequestDTO,
    AuthnRenameWebAuthnCredentialDTO,
    AuthnRequestPasswordResetDTO,
    AuthnResetPasswordDTO,
    AuthnRevokeApiKeyRequestDTO,
    AuthnTokenResponseDTO,
    AuthnTotpConfirmRequestDTO,
    AuthnTotpEnrolmentDTO,
    AuthnWebAuthnCeremonyDTO,
    AuthnWebAuthnCredentialDTO,
    AuthnWebAuthnCredentialListDTO,
    AuthnWebAuthnCredentialRefDTO,
    AuthnWebAuthnLoginRequestDTO,
    AuthnWebAuthnRegistrationRequestDTO,
    AuthnWebAuthnResponseDTO,
)
from .handlers import (
    AuthnChangePassword,
    AuthnCountRecoveryCodes,
    AuthnGenerateRecoveryCodes,
    AuthnIssueApiKey,
    AuthnListApiKeys,
    AuthnListPrincipalApiKeys,
    AuthnListPrincipalWebAuthnCredentials,
    AuthnListWebAuthnCredentials,
    AuthnLogout,
    AuthnLogoutByRefreshToken,
    AuthnMfaChallenge,
    AuthnMfaVerify,
    AuthnPasswordLogin,
    AuthnReauthenticate,
    AuthnReauthenticateBegin,
    AuthnRefreshTokens,
    AuthnRenameWebAuthnCredential,
    AuthnRequestPasswordReset,
    AuthnResetPassword,
    AuthnRevokeApiKey,
    AuthnRevokePrincipalApiKey,
    AuthnRevokePrincipalWebAuthnCredential,
    AuthnRevokeWebAuthnCredential,
    AuthnTotpConfirm,
    AuthnTotpDisable,
    AuthnTotpEnrol,
    AuthnTotpReset,
    AuthnWebAuthnLogin,
    AuthnWebAuthnLoginBegin,
    AuthnWebAuthnRegisterBegin,
    AuthnWebAuthnRegisterFinish,
    DeactivatePrincipalHandler,
    DeactivatePrincipalRequestDTO,
)
from .handlers._utils import tx_scope
from .operations import AuthnKernelOp

# ----------------------- #


def _declares_authorization(step: BeforeStep) -> bool:
    """Whether *step* declares the permission keys it enforces (``DeclaresAuthz``).

    Judged on the factory a ``functools.partial`` or ``__wrapped__`` wrapper stands for, so
    wrapping an ``AuthzBeforeAuthorize`` keeps what it declares.
    """

    factory: Any = inspect.unwrap(step.factory)

    while isinstance(factory, functools.partial):
        factory = inspect.unwrap(factory.func)

    if isinstance(factory, types.MethodType):
        factory = factory.__self__

    return isinstance(factory, DeclaresAuthz)


# ....................... #


def build_authn_registry(
    spec: AuthnSpec,
    *,
    ns: StrKeyNamespace | None = None,
    reset_events: OutboxSpec[Any] | None = None,
    admin_guards: Iterable[BeforeStep] = (),
    trust_admin_guards: bool = False,
    tx_route: StrKey | None = "default",
) -> OperationRegistry:
    """Build authn operation registry.

    :param reset_events: Optional outbox route for the password-reset delivery
        seam. When set, ``request_password_reset`` stages an
        ``authn.password_reset_requested`` integration event (payload:
        ``login``, ``principal_id``, raw ``token``, ``expires_at``) for the app
        to relay to its notify/e-mail pipeline. The raw token transits the
        outbox row — see :mod:`forze_kits.aggregates.authn.events` for the
        exposure trade-off. When ``None`` and no custom delivery exists,
        requesting a reset mints a token nobody receives.
    :param admin_guards: Before-steps that decide who may act on *another* principal,
        typically ``AuthnRequired`` plus an ``AuthzBeforeAuthorize``; who that is is the
        app's authorization model, so Forze ships none. At least one must declare the
        permission keys it enforces (``permission_keys()``, the ``DeclaresAuthz`` marker),
        as ``AuthzBeforeAuthorize`` does, or the build is refused (``configuration``):
        ``AuthnRequired``, ``TenantRequired`` or a logging step admit every signed-in
        principal. An app's own step that declares its keys counts, and they show in the
        catalog and MCP tool descriptions; a ``functools.partial`` or ``__wrapped__``
        wrapper keeps what it wraps declares. Given, they register the operations that act
        on another principal, ``deactivate_principal``, ``list_principal_api_keys`` and
        ``revoke_principal_api_key``, behind them; without them none is registered, so no
        generated route or tool can reach one unguarded. The list is a query, so the
        guards run read-only there: one that writes fails it. All act globally
        (credential accounts are not tenant-scoped), so do not grant them to tenant-scoped
        administrators.
    The TOTP and recovery-code operations register only for the factors ``spec.mfa`` offers.
    Disabling TOTP and generating recovery codes then also require a factor check within
    ``spec.mfa.recheck_window`` (``RecentAuthRequired``); ``totp_reset`` is an admin operation.
    None of them runs in a transaction: a failed TOTP code's lockout count must not roll back.

    :param trust_admin_guards: Skip that check, for a guard that authorizes without declaring
        its keys; the app then answers for ``admin_guards`` admitting only administrators.
    :param tx_route: Transaction route the session-issuing and revoking operations run their
        writes on: login, refresh, reauthentication, logout, password change and reset, and
        deactivation; and the API-key issue and passkey registration. Each then commits or rolls
        back whole. On Postgres, an issue's eligibility check also holds a lock on the
        principal's row until the session (or the key, or the passkey) commits, where the gate
        honors ``for_update`` as the built-in policy gate does; Mongo and the mock store take
        no such lock, and neither does ``eligibility="allow_all"``, so there a concurrent
        deactivation is not serialized against the issue. Login and reauthentication check the
        password before the transaction opens; a passkey registration checks its response
        inside it, so a refused one leaves its ceremony unspent until it expires. The deps
        module must register a transaction manager on this route; ``None`` runs the writes
        without a transaction or lock, so a failure part-way can leave a principal deactivated
        with live sessions, and a refused passkey registration spends its ceremony.

    With ``spec.mfa.reauthentication``, ``reauthenticate`` is registered too, behind
    ``AuthnRequired``: it checks the password again for the caller's own session and rotates
    the session on *tx_route*. Without it, the registry is unchanged.

    With ``spec.mfa.mode`` other than ``off``, a passed password may answer a pending login
    instead of tokens, so ``password_login`` declares ``AuthnLoginResponseDTO``, and the
    anonymous ``mfa_challenge`` and ``mfa_verify`` register to finish it; ``mfa_verify`` issues
    its tokens on *tx_route*. With ``off`` (the default) neither registers, the login declares
    ``AuthnTokenResponseDTO`` and resolves no ``MfaDepKey``.

    With ``webauthn`` enabled or offered in ``spec.mfa.factors``, the passkey operations
    register behind ``AuthnRequired``: registration, listing, renaming and revocation, both
    steps of registration and revocation also needing a factor check within
    ``spec.mfa.recheck_window``; with
    ``reauthentication``, ``reauthenticate_begin`` too. Where ``webauthn`` is enabled, the
    anonymous ``webauthn_login_begin`` and ``webauthn_login_finish`` register, the latter issuing
    its tokens on *tx_route* as ``password_login`` does. The admin listing and revocation of any
    principal's passkeys register only behind ``admin_guards``.
    """

    ns = ns or spec.default_namespace
    # A generator is truthy even when it yields nothing: count the steps, not the object.
    admin_guards = tuple(admin_guards)

    if (
        admin_guards
        and not trust_admin_guards
        and not any(_declares_authorization(step) for step in admin_guards)
    ):
        raise exc.configuration(
            "admin_guards declare no authorization: without one, every signed-in principal "
            "can act on any principal. Add a step that declares its permission keys "
            "(permission_keys()), such as AuthzBeforeAuthorize or the app's own, or pass "
            "trust_admin_guards=True if one of the guards authorizes without declaring it.",
            code="admin_guards_unauthorized",
        )

    multi_factor = spec.mfa.mode != "off"
    offers_passkeys = "webauthn" in spec.mfa.factors

    def _mfa(ctx: ExecutionContext) -> MfaPort:
        return ctx.deps.resolve_configurable(ctx, MfaDepKey, spec, route=spec.name)

    def _password_login(ctx: ExecutionContext) -> AuthnPasswordLogin:
        return AuthnPasswordLogin(
            authn=ctx.deps.resolve_configurable(ctx, AuthnDepKey, spec, route=spec.name),
            token_lifecycle=ctx.deps.resolve_configurable(
                ctx,
                TokenLifecycleDepKey,
                spec,
                route=spec.name,
            ),
            tx=tx_scope(ctx, tx_route),
            # Under ``off`` the login never enters the multi-factor path.
            mfa=_mfa(ctx) if multi_factor else None,
        )

    def _mfa_challenge(ctx: ExecutionContext) -> AuthnMfaChallenge:
        return AuthnMfaChallenge(mfa=_mfa(ctx), passkeys=offers_passkeys)

    def _mfa_verify(ctx: ExecutionContext) -> AuthnMfaVerify:
        return AuthnMfaVerify(
            mfa=_mfa(ctx),
            token_lifecycle=ctx.deps.resolve_configurable(
                ctx,
                TokenLifecycleDepKey,
                spec,
                route=spec.name,
            ),
            tx=tx_scope(ctx, tx_route),
        )

    def _refresh_tokens(ctx: ExecutionContext) -> AuthnRefreshTokens:
        return AuthnRefreshTokens(
            token_lifecycle=ctx.deps.resolve_configurable(
                ctx,
                TokenLifecycleDepKey,
                spec,
                route=spec.name,
            ),
            tx=tx_scope(ctx, tx_route),
            in_transaction=lambda: ctx.tx_ctx.depth() > 0,
        )

    def _logout(ctx: ExecutionContext) -> AuthnLogout:
        return AuthnLogout(
            resolver=ctx.inv_ctx.get_authn,
            token_lifecycle=ctx.deps.resolve_configurable(
                ctx,
                TokenLifecycleDepKey,
                spec,
                route=spec.name,
            ),
            tx=tx_scope(ctx, tx_route),
        )

    def _logout_by_refresh_token(ctx: ExecutionContext) -> AuthnLogoutByRefreshToken:
        return AuthnLogoutByRefreshToken(
            token_lifecycle=ctx.deps.resolve_configurable(
                ctx,
                TokenLifecycleDepKey,
                spec,
                route=spec.name,
            ),
            tx=tx_scope(ctx, tx_route),
        )

    def _change_password(ctx: ExecutionContext) -> AuthnChangePassword:
        return AuthnChangePassword(
            resolver=ctx.inv_ctx.get_authn,
            password_lifecycle=ctx.deps.resolve_configurable(
                ctx,
                PasswordLifecycleDepKey,
                spec,
                route=spec.name,
            ),
            tx=tx_scope(ctx, tx_route),
        )

    def _reauthenticate(ctx: ExecutionContext) -> AuthnReauthenticate:
        return AuthnReauthenticate(
            resolver=ctx.inv_ctx.get_authn,
            reauthentication=ctx.deps.resolve_configurable(
                ctx,
                ReauthenticationDepKey,
                spec,
                route=spec.name,
            ),
            token_lifecycle=ctx.deps.resolve_configurable(
                ctx,
                TokenLifecycleDepKey,
                spec,
                route=spec.name,
            ),
            tx=tx_scope(ctx, tx_route),
        )

    def _request_password_reset(ctx: ExecutionContext) -> AuthnRequestPasswordReset:
        return AuthnRequestPasswordReset(
            password_reset=ctx.deps.resolve_configurable(
                ctx,
                PasswordResetDepKey,
                spec,
                route=spec.name,
            ),
            outbox=(ctx.outbox.command(reset_events) if reset_events is not None else None),
        )

    def _reset_password(ctx: ExecutionContext) -> AuthnResetPassword:
        return AuthnResetPassword(
            password_reset=ctx.deps.resolve_configurable(
                ctx,
                PasswordResetDepKey,
                spec,
                route=spec.name,
            ),
            tx=tx_scope(ctx, tx_route),
        )

    def _deactivate_principal(ctx: ExecutionContext) -> DeactivatePrincipalHandler:
        return DeactivatePrincipalHandler(
            resolver=ctx.inv_ctx.get_authn,
            deactivation=ctx.deps.resolve_configurable(
                ctx,
                PrincipalDeactivationDepKey,
                spec,
                route=spec.name,
            ),
            tx=tx_scope(ctx, tx_route),
        )

    def _api_key_lifecycle(ctx: ExecutionContext) -> Any:
        return ctx.deps.resolve_configurable(
            ctx,
            ApiKeyLifecycleDepKey,
            spec,
            route=spec.name,
        )

    def _issue_api_key(ctx: ExecutionContext) -> AuthnIssueApiKey:
        return AuthnIssueApiKey(
            resolver=ctx.inv_ctx.get_authn,
            api_key_lifecycle=_api_key_lifecycle(ctx),
            tx=tx_scope(ctx, tx_route),
        )

    def _list_api_keys(ctx: ExecutionContext) -> AuthnListApiKeys:
        return AuthnListApiKeys(
            resolver=ctx.inv_ctx.get_authn,
            api_key_lifecycle=_api_key_lifecycle(ctx),
        )

    def _revoke_api_key(ctx: ExecutionContext) -> AuthnRevokeApiKey:
        return AuthnRevokeApiKey(
            resolver=ctx.inv_ctx.get_authn,
            api_key_lifecycle=_api_key_lifecycle(ctx),
        )

    def _list_principal_api_keys(ctx: ExecutionContext) -> AuthnListPrincipalApiKeys:
        return AuthnListPrincipalApiKeys(
            resolver=ctx.inv_ctx.get_authn,
            api_key_lifecycle=_api_key_lifecycle(ctx),
        )

    def _revoke_principal_api_key(ctx: ExecutionContext) -> AuthnRevokePrincipalApiKey:
        return AuthnRevokePrincipalApiKey(
            resolver=ctx.inv_ctx.get_authn,
            api_key_lifecycle=_api_key_lifecycle(ctx),
        )

    reg = OperationRegistry(
        handlers={
            ns.key(AuthnKernelOp.PASSWORD_LOGIN): _password_login,
            ns.key(AuthnKernelOp.REFRESH_TOKENS): _refresh_tokens,
            ns.key(AuthnKernelOp.LOGOUT): _logout,
            ns.key(AuthnKernelOp.LOGOUT_BY_REFRESH_TOKEN): _logout_by_refresh_token,
            ns.key(AuthnKernelOp.CHANGE_PASSWORD): _change_password,
            ns.key(AuthnKernelOp.REQUEST_PASSWORD_RESET): _request_password_reset,
            ns.key(AuthnKernelOp.RESET_PASSWORD): _reset_password,
            ns.key(AuthnKernelOp.ISSUE_API_KEY): _issue_api_key,
            ns.key(AuthnKernelOp.LIST_API_KEYS): _list_api_keys,
            ns.key(AuthnKernelOp.REVOKE_API_KEY): _revoke_api_key,
        },
    )

    # All authn operations mutate auth state (issue/rotate/revoke tokens) — kept COMMAND.
    reg = reg.set_descriptors(
        {
            AuthnKernelOp.PASSWORD_LOGIN: OperationDescriptor(
                input_type=AuthnLoginRequestDTO,
                output_type=AuthnLoginResponseDTO if multi_factor else AuthnTokenResponseDTO,
                description=(
                    "Authenticate with password credentials and issue a token pair, or, when "
                    "a second factor is due, a ticket for mfa_verify and no tokens."
                    if multi_factor
                    else "Authenticate with password credentials and issue a token pair."
                ),
            ),
            AuthnKernelOp.REFRESH_TOKENS: OperationDescriptor(
                input_type=AuthnRefreshRequestDTO,
                output_type=AuthnTokenResponseDTO,
                description="Rotate a refresh token into a fresh access/refresh pair.",
            ),
            AuthnKernelOp.LOGOUT: OperationDescriptor(
                description="Revoke all sessions for the authenticated identity.",
            ),
            AuthnKernelOp.LOGOUT_BY_REFRESH_TOKEN: OperationDescriptor(
                input_type=AuthnRefreshRequestDTO,
                description=(
                    "Revoke all sessions for the principal of a refresh token, as logout "
                    "does for the authenticated identity."
                ),
            ),
            AuthnKernelOp.CHANGE_PASSWORD: OperationDescriptor(
                input_type=AuthnChangePasswordRequestDTO,
                description="Change the password of the authenticated identity.",
            ),
            AuthnKernelOp.REQUEST_PASSWORD_RESET: OperationDescriptor(
                input_type=AuthnRequestPasswordResetDTO,
                output_type=AuthnPasswordResetAckDTO,
                description=(
                    "Request a self-service password reset for a login; the "
                    "response is a uniform acknowledgment regardless of "
                    "whether the login exists (no account enumeration)."
                ),
            ),
            AuthnKernelOp.RESET_PASSWORD: OperationDescriptor(
                input_type=AuthnResetPasswordDTO,
                description=(
                    "Consume a single-use reset token and set a new password; "
                    "all of the principal's sessions are revoked."
                ),
            ),
            AuthnKernelOp.ISSUE_API_KEY: OperationDescriptor(
                input_type=AuthnIssueApiKeyRequestDTO,
                output_type=AuthnIssuedApiKeyDTO,
                description=(
                    "Issue an API key for the authenticated identity; the secret "
                    "is returned once. Optionally a user→agent delegation key."
                ),
            ),
            AuthnKernelOp.LIST_API_KEYS: OperationDescriptor(
                output_type=AuthnApiKeyListDTO,
                description=(
                    "List the authenticated identity's API keys "
                    "(non-secret descriptors — never the key or its hash)."
                ),
            ),
            AuthnKernelOp.REVOKE_API_KEY: OperationDescriptor(
                input_type=AuthnRevokeApiKeyRequestDTO,
                description="Revoke one of the authenticated identity's API keys.",
            ),
        },
        namespace=ns,
    )

    # Acting on another principal is registered only behind the app's guards, so no
    # generated route, MCP tool or agent tool can reach it unguarded. The admin listing is
    # a read, classified QUERY as the self-service one is.
    if admin_guards:
        admin_handlers = {
            ns.key(AuthnKernelOp.DEACTIVATE_PRINCIPAL): _deactivate_principal,
            ns.key(AuthnKernelOp.LIST_PRINCIPAL_API_KEYS): _list_principal_api_keys,
            ns.key(AuthnKernelOp.REVOKE_PRINCIPAL_API_KEY): _revoke_principal_api_key,
        }
        admin = OperationRegistry(handlers=admin_handlers).set_descriptors(
            {
                AuthnKernelOp.DEACTIVATE_PRINCIPAL: OperationDescriptor(
                    input_type=DeactivatePrincipalRequestDTO,
                    description=(
                        "Deactivate a principal for the application (policy, sessions, credentials)."
                    ),
                ),
                AuthnKernelOp.LIST_PRINCIPAL_API_KEYS: OperationDescriptor(
                    input_type=AuthnPrincipalRefDTO,
                    output_type=AuthnApiKeyListDTO,
                    description=(
                        "List any principal's API keys (admin; non-secret descriptors, "
                        "revoked ones included)."
                    ),
                ),
                AuthnKernelOp.REVOKE_PRINCIPAL_API_KEY: OperationDescriptor(
                    input_type=AuthnRevokeApiKeyRequestDTO,
                    description="Revoke any principal's API key (admin).",
                ),
            },
            namespace=ns,
        )
        reg = OperationRegistry.merge(
            reg,
            admin.bind(*admin_handlers).bind_outer().before(*admin_guards).finish(deep=True),
        )
        reg = reg.bind(ns.key(AuthnKernelOp.LIST_PRINCIPAL_API_KEYS)).as_query().finish()

    # Step-up is opt-in on the spec, so an app that does not ask keeps its routes and schema.
    if spec.mfa.reauthentication:
        reg = OperationRegistry.merge(
            reg,
            OperationRegistry(
                handlers={ns.key(AuthnKernelOp.REAUTHENTICATE): _reauthenticate},
            ).set_descriptors(
                {
                    AuthnKernelOp.REAUTHENTICATE: OperationDescriptor(
                        input_type=AuthnReauthenticateRequestDTO,
                        output_type=AuthnTokenResponseDTO,
                        description=(
                            "Check the password, a TOTP code or a passkey again for the current "
                            "session and rotate it into a token pair whose authentication time "
                            "is now."
                        ),
                    ),
                },
                namespace=ns,
            ),
        )
    reg = _register_second_factors(spec, ns, reg, admin_guards)
    reg = _register_passkeys(spec, ns, reg, admin_guards, tx_route)

    # Anonymous like login: the ticket in the body is the credential.
    if multi_factor:
        reg = OperationRegistry.merge(
            reg,
            OperationRegistry(
                handlers={
                    ns.key(AuthnKernelOp.MFA_CHALLENGE): _mfa_challenge,
                    ns.key(AuthnKernelOp.MFA_VERIFY): _mfa_verify,
                },
            ).set_descriptors(
                {
                    AuthnKernelOp.MFA_CHALLENGE: OperationDescriptor(
                        input_type=AuthnMfaChallengeRequestDTO,
                        # The TOTP enrolment's own body, unless passkeys may answer instead.
                        output_type=(
                            AuthnMfaChallengeDTO if offers_passkeys else AuthnTotpEnrolmentDTO
                        ),
                        description=(
                            "Start what a pending login needs before its second factor: a "
                            "passkey ceremony, or on an enrolment ticket a TOTP enrolment, whose "
                            "secret is returned once, or a passkey registration."
                            if offers_passkeys
                            else "Start the TOTP enrolment an enrolment ticket needs before "
                            "its code; the secret is returned once."
                        ),
                    ),
                    AuthnKernelOp.MFA_VERIFY: OperationDescriptor(
                        input_type=AuthnMfaVerifyRequestDTO,
                        output_type=AuthnLoginResponseDTO,
                        description=(
                            "Complete a pending login with a TOTP code (or the enrolment it "
                            "confirms), a passkey (or the one it registers), the password or a "
                            "recovery code, and issue a token pair."
                        ),
                    ),
                },
                namespace=ns,
            ),
        )

    # ``list_api_keys`` is a read (no mutation) — classify it QUERY, and require a
    # bound principal (self-service: you list your own keys).
    reg = (
        reg.bind(ns.key(AuthnKernelOp.LIST_API_KEYS))
        .as_query()
        .bind_outer()
        .before(AuthnRequired().to_step())
        .finish(deep=True)
    )

    # ``logout``/``change_password``/``reauthenticate`` and the API-key issue/revoke ops act
    # on the *current* identity, so they require a bound principal. Declaring it as a hook
    # (rather than only the handler's own guard) makes the requirement
    # introspectable: the catalog flags ``requires_authn``, which the FastAPI/MCP
    # surfaces project into their auth descriptions. The 401 (``auth_required``) is
    # unchanged. Login/refresh and the reset pair authenticate via their bodies (no
    # bound principal); the admin operations exist only behind ``admin_guards``.
    own = [
        AuthnKernelOp.LOGOUT,
        AuthnKernelOp.CHANGE_PASSWORD,
        AuthnKernelOp.ISSUE_API_KEY,
        AuthnKernelOp.REVOKE_API_KEY,
    ]

    if spec.mfa.reauthentication:
        own.append(AuthnKernelOp.REAUTHENTICATE)

    return (
        reg.bind(*(ns.key(op) for op in own))
        .bind_outer()
        .before(AuthnRequired().to_step())
        .finish(deep=True)
    )


# ....................... #


def _register_second_factors(
    spec: AuthnSpec,
    ns: StrKeyNamespace,
    reg: OperationRegistry,
    admin_guards: tuple[BeforeStep, ...],
) -> OperationRegistry:
    """Add the operations of the factors ``spec.mfa`` offers, each behind its guards."""

    factors = spec.mfa.factors

    def _totp(ctx: ExecutionContext) -> Any:
        return ctx.deps.resolve_configurable(ctx, TotpLifecycleDepKey, spec, route=spec.name)

    def _codes(ctx: ExecutionContext) -> Any:
        return ctx.deps.resolve_configurable(ctx, RecoveryCodesDepKey, spec, route=spec.name)

    handlers: dict[AuthnKernelOp, Callable[[ExecutionContext], Any]] = {}
    descriptors: dict[str | StrEnum, OperationDescriptor] = {}

    if "totp" in factors:
        handlers |= {
            AuthnKernelOp.TOTP_ENROL: lambda ctx: AuthnTotpEnrol(
                resolver=ctx.inv_ctx.get_authn, totp=_totp(ctx)
            ),
            AuthnKernelOp.TOTP_CONFIRM: lambda ctx: AuthnTotpConfirm(
                resolver=ctx.inv_ctx.get_authn, totp=_totp(ctx)
            ),
            AuthnKernelOp.TOTP_DISABLE: lambda ctx: AuthnTotpDisable(
                resolver=ctx.inv_ctx.get_authn, totp=_totp(ctx)
            ),
        }
        descriptors |= {
            AuthnKernelOp.TOTP_ENROL: OperationDescriptor(
                output_type=AuthnTotpEnrolmentDTO,
                description=(
                    "Start a TOTP enrolment for the authenticated identity; the secret and its "
                    "otpauth URI are returned once."
                ),
            ),
            AuthnKernelOp.TOTP_CONFIRM: OperationDescriptor(
                input_type=AuthnTotpConfirmRequestDTO,
                description="Confirm the authenticated identity's TOTP enrolment with a code.",
            ),
            AuthnKernelOp.TOTP_DISABLE: OperationDescriptor(
                description=(
                    "Delete the authenticated identity's TOTP credential; needs a recent "
                    "factor check."
                ),
            ),
        }

    if "recovery_code" in factors:
        handlers |= {
            AuthnKernelOp.GENERATE_RECOVERY_CODES: lambda ctx: AuthnGenerateRecoveryCodes(
                resolver=ctx.inv_ctx.get_authn, recovery_codes=_codes(ctx)
            ),
            AuthnKernelOp.COUNT_RECOVERY_CODES: lambda ctx: AuthnCountRecoveryCodes(
                resolver=ctx.inv_ctx.get_authn, recovery_codes=_codes(ctx)
            ),
        }
        descriptors |= {
            AuthnKernelOp.GENERATE_RECOVERY_CODES: OperationDescriptor(
                output_type=AuthnRecoveryCodesDTO,
                description=(
                    "Replace the authenticated identity's recovery codes, returned once; the "
                    "previous set stops working. Needs a recent factor check."
                ),
            ),
            AuthnKernelOp.COUNT_RECOVERY_CODES: OperationDescriptor(
                output_type=AuthnRecoveryCodesCountDTO,
                description="Count the authenticated identity's unused recovery codes.",
            ),
        }

    if not handlers:
        return reg

    keys = {op: ns.key(op) for op in handlers}
    reg = OperationRegistry.merge(
        reg,
        OperationRegistry(
            handlers={keys[op]: factory for op, factory in handlers.items()}
        ).set_descriptors(descriptors, namespace=ns),
    )
    recent = RecentAuthRequired(max_age=spec.mfa.recheck_window).to_step()

    if AuthnKernelOp.COUNT_RECOVERY_CODES in keys:
        reg = reg.bind(keys[AuthnKernelOp.COUNT_RECOVERY_CODES]).as_query().finish()

    reg = reg.bind(*keys.values()).bind_outer().before(AuthnRequired().to_step()).finish(deep=True)
    fresh = [
        keys[op]
        for op in (AuthnKernelOp.TOTP_DISABLE, AuthnKernelOp.GENERATE_RECOVERY_CODES)
        if op in keys
    ]

    if fresh:
        reg = reg.bind(*fresh).bind_outer().before(recent).finish(deep=True)

    if "totp" in factors and admin_guards:
        reset_key = ns.key(AuthnKernelOp.TOTP_RESET)
        reset = OperationRegistry(
            handlers={
                reset_key: lambda ctx: AuthnTotpReset(
                    resolver=ctx.inv_ctx.get_authn, totp=_totp(ctx)
                )
            }
        ).set_descriptors(
            {
                AuthnKernelOp.TOTP_RESET: OperationDescriptor(
                    input_type=AuthnPrincipalRefDTO,
                    description="Delete any principal's TOTP credential (admin).",
                ),
            },
            namespace=ns,
        )
        reg = OperationRegistry.merge(
            reg, reset.bind(reset_key).bind_outer().before(*admin_guards).finish(deep=True)
        )

    return reg


# ....................... #


def _register_passkeys(
    spec: AuthnSpec,
    ns: StrKeyNamespace,
    reg: OperationRegistry,
    admin_guards: tuple[BeforeStep, ...],
    tx_route: StrKey | None,
) -> OperationRegistry:
    """Add the passkey operations: the login where ``webauthn`` is enabled, registration and
    management where it is enabled or offered, and the passkey re-check with reauthentication.
    """

    login = "webauthn" in spec.enabled_methods

    if not login and "webauthn" not in spec.mfa.factors:
        return reg

    multi_factor = spec.mfa.mode != "off"

    def _ceremonies(ctx: ExecutionContext) -> Any:
        return ctx.deps.resolve_configurable(ctx, WebAuthnCeremonyDepKey, spec, route=spec.name)

    def _lifecycle(ctx: ExecutionContext) -> Any:
        return ctx.deps.resolve_configurable(
            ctx, WebAuthnCredentialLifecycleDepKey, spec, route=spec.name
        )

    def _login(ctx: ExecutionContext) -> AuthnWebAuthnLogin:
        return AuthnWebAuthnLogin(
            authn=ctx.deps.resolve_configurable(ctx, AuthnDepKey, spec, route=spec.name),
            token_lifecycle=ctx.deps.resolve_configurable(
                ctx, TokenLifecycleDepKey, spec, route=spec.name
            ),
            tx=tx_scope(ctx, tx_route),
            mfa=(
                ctx.deps.resolve_configurable(ctx, MfaDepKey, spec, route=spec.name)
                if multi_factor
                else None
            ),
        )

    own: dict[AuthnKernelOp, Callable[[ExecutionContext], Any]] = {
        AuthnKernelOp.WEBAUTHN_REGISTER_BEGIN: lambda ctx: AuthnWebAuthnRegisterBegin(
            resolver=ctx.inv_ctx.get_authn, ceremonies=_ceremonies(ctx)
        ),
        AuthnKernelOp.WEBAUTHN_REGISTER_FINISH: lambda ctx: AuthnWebAuthnRegisterFinish(
            resolver=ctx.inv_ctx.get_authn, ceremonies=_ceremonies(ctx), tx=tx_scope(ctx, tx_route)
        ),
        AuthnKernelOp.LIST_WEBAUTHN_CREDENTIALS: lambda ctx: AuthnListWebAuthnCredentials(
            resolver=ctx.inv_ctx.get_authn, lifecycle=_lifecycle(ctx)
        ),
        AuthnKernelOp.RENAME_WEBAUTHN_CREDENTIAL: lambda ctx: AuthnRenameWebAuthnCredential(
            resolver=ctx.inv_ctx.get_authn, lifecycle=_lifecycle(ctx)
        ),
        AuthnKernelOp.REVOKE_WEBAUTHN_CREDENTIAL: lambda ctx: AuthnRevokeWebAuthnCredential(
            resolver=ctx.inv_ctx.get_authn, lifecycle=_lifecycle(ctx)
        ),
    }
    descriptors: dict[str | StrEnum, OperationDescriptor] = {
        AuthnKernelOp.WEBAUTHN_REGISTER_BEGIN: OperationDescriptor(
            input_type=AuthnWebAuthnRegistrationRequestDTO,
            output_type=AuthnWebAuthnCeremonyDTO,
            description=(
                "Start registering a passkey for the authenticated identity; needs a recent "
                "factor check, since a passkey logs in alone."
            ),
        ),
        AuthnKernelOp.WEBAUTHN_REGISTER_FINISH: OperationDescriptor(
            input_type=AuthnWebAuthnResponseDTO,
            output_type=AuthnWebAuthnCredentialDTO,
            description=(
                "Store the passkey the authenticated identity's registration created; the "
                "factor check must still be recent."
            ),
        ),
        AuthnKernelOp.LIST_WEBAUTHN_CREDENTIALS: OperationDescriptor(
            output_type=AuthnWebAuthnCredentialListDTO,
            description=(
                "List the authenticated identity's passkeys (non-secret descriptors, revoked "
                "ones included)."
            ),
        ),
        AuthnKernelOp.RENAME_WEBAUTHN_CREDENTIAL: OperationDescriptor(
            input_type=AuthnRenameWebAuthnCredentialDTO,
            description="Set the label of one of the authenticated identity's passkeys.",
        ),
        AuthnKernelOp.REVOKE_WEBAUTHN_CREDENTIAL: OperationDescriptor(
            input_type=AuthnWebAuthnCredentialRefDTO,
            description=(
                "Revoke one of the authenticated identity's passkeys; needs a recent factor check."
            ),
        ),
    }

    if spec.mfa.reauthentication:
        own[AuthnKernelOp.REAUTHENTICATE_BEGIN] = lambda ctx: AuthnReauthenticateBegin(
            resolver=ctx.inv_ctx.get_authn,
            reauthentication=ctx.deps.resolve_configurable(
                ctx, ReauthenticationDepKey, spec, route=spec.name
            ),
        )
        descriptors[AuthnKernelOp.REAUTHENTICATE_BEGIN] = OperationDescriptor(
            output_type=AuthnWebAuthnCeremonyDTO,
            description=(
                "Start a passkey check of the current session's principal, answered to "
                "reauthenticate."
            ),
        )

    keys = {op: ns.key(op) for op in own}
    reg = OperationRegistry.merge(
        reg,
        OperationRegistry(
            handlers={keys[op]: factory for op, factory in own.items()}
        ).set_descriptors(descriptors, namespace=ns),
    )
    reg = reg.bind(keys[AuthnKernelOp.LIST_WEBAUTHN_CREDENTIALS]).as_query().finish()
    reg = reg.bind(*keys.values()).bind_outer().before(AuthnRequired().to_step()).finish(deep=True)
    # A passkey logs in alone, so adding one is as sensitive as removing one. The finish is
    # checked as it starts too, so a check that lapsed after the begin stores nothing.
    reg = (
        reg.bind(
            keys[AuthnKernelOp.WEBAUTHN_REGISTER_BEGIN],
            keys[AuthnKernelOp.WEBAUTHN_REGISTER_FINISH],
            keys[AuthnKernelOp.REVOKE_WEBAUTHN_CREDENTIAL],
        )
        .bind_outer()
        .before(RecentAuthRequired(max_age=spec.mfa.recheck_window).to_step())
        .finish(deep=True)
    )

    # Anonymous like the password login: the ceremony and the assertion are the credential.
    if login:
        reg = OperationRegistry.merge(
            reg,
            OperationRegistry(
                handlers={
                    ns.key(AuthnKernelOp.WEBAUTHN_LOGIN_BEGIN): lambda ctx: AuthnWebAuthnLoginBegin(
                        ceremonies=_ceremonies(ctx)
                    ),
                    ns.key(AuthnKernelOp.WEBAUTHN_LOGIN_FINISH): _login,
                }
            ).set_descriptors(
                {
                    AuthnKernelOp.WEBAUTHN_LOGIN_BEGIN: OperationDescriptor(
                        input_type=AuthnWebAuthnLoginRequestDTO,
                        output_type=AuthnWebAuthnCeremonyDTO,
                        description=(
                            "Start a passkey login: usernameless, or for a login hint where "
                            "the route allows hints."
                        ),
                    ),
                    AuthnKernelOp.WEBAUTHN_LOGIN_FINISH: OperationDescriptor(
                        input_type=AuthnWebAuthnResponseDTO,
                        output_type=AuthnLoginResponseDTO
                        if multi_factor
                        else AuthnTokenResponseDTO,
                        description=(
                            "Authenticate with a passkey and issue a token pair, or, when a "
                            "second factor is due, a ticket for mfa_verify and no tokens."
                            if multi_factor
                            else "Authenticate with a passkey and issue a token pair."
                        ),
                    ),
                },
                namespace=ns,
            ),
        )

    if not admin_guards:
        return reg

    admin_handlers = {
        ns.key(AuthnKernelOp.LIST_PRINCIPAL_WEBAUTHN_CREDENTIALS): (
            lambda ctx: AuthnListPrincipalWebAuthnCredentials(
                resolver=ctx.inv_ctx.get_authn, lifecycle=_lifecycle(ctx)
            )
        ),
        ns.key(AuthnKernelOp.REVOKE_PRINCIPAL_WEBAUTHN_CREDENTIAL): (
            lambda ctx: AuthnRevokePrincipalWebAuthnCredential(
                resolver=ctx.inv_ctx.get_authn, lifecycle=_lifecycle(ctx)
            )
        ),
    }
    admin = OperationRegistry(handlers=admin_handlers).set_descriptors(
        {
            AuthnKernelOp.LIST_PRINCIPAL_WEBAUTHN_CREDENTIALS: OperationDescriptor(
                input_type=AuthnPrincipalRefDTO,
                output_type=AuthnWebAuthnCredentialListDTO,
                description=(
                    "List any principal's passkeys (admin; non-secret descriptors, revoked "
                    "ones included)."
                ),
            ),
            AuthnKernelOp.REVOKE_PRINCIPAL_WEBAUTHN_CREDENTIAL: OperationDescriptor(
                input_type=AuthnWebAuthnCredentialRefDTO,
                description="Revoke any principal's passkey (admin).",
            ),
        },
        namespace=ns,
    )
    reg = OperationRegistry.merge(
        reg, admin.bind(*admin_handlers).bind_outer().before(*admin_guards).finish(deep=True)
    )

    return reg.bind(ns.key(AuthnKernelOp.LIST_PRINCIPAL_WEBAUTHN_CREDENTIALS)).as_query().finish()
