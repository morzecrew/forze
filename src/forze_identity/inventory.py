"""The identity plane's spec contributions.

An application that wires ``forze_identity`` inherits **nineteen document specs it never
writes** — sessions, password and API-key accounts, invites, resets, identity mappings, the
eleven authz tables, and the two tenancy ones. They are bound into its deps module by name,
they hold the most sensitive rows in the system, and until now nothing could enumerate them.

That is the single most consequential gap in an inventory built from author declarations
alone: an export that walked only what the author wrote would omit every credential, session
and grant in the application — and the artifact would look complete.
"""

from collections.abc import Iterable, Sequence
from typing import Any, Literal

from forze.application.contracts.document import DocumentSpec
from forze.application.contracts.inventory import SpecRegistry, SpecSource
from forze.base.exceptions import exc

from .authn.application.specs import (
    api_key_account_spec,
    challenge_spec,
    identity_mapping_spec,
    password_account_spec,
    password_invite_spec,
    password_reset_spec,
    recovery_code_set_spec,
    session_spec,
    totp_credential_spec,
    webauthn_credential_spec,
)
from .authz.application.specs import (
    delegation_grant_spec,
    group_permission_binding_spec,
    group_principal_binding_spec,
    group_role_binding_spec,
    group_spec,
    permission_definition_spec,
    policy_principal_spec,
    principal_permission_binding_spec,
    principal_role_binding_spec,
    role_definition_spec,
    role_permission_binding_spec,
)
from .tenancy.application.specs import principal_tenant_binding_spec, tenant_spec

# ----------------------- #

AUTHN_SPECS = (
    password_account_spec,
    api_key_account_spec,
    password_invite_spec,
    password_reset_spec,
    session_spec,
    identity_mapping_spec,
)
"""The six authn document specs. All but ``identity_mapping_spec`` are ``sensitive``."""

SECOND_FACTOR_SPECS = (challenge_spec, totp_credential_spec, recovery_code_set_spec)
"""The three second-factor specs, all ``sensitive``: challenges, TOTP credentials and recovery
codes. Not in :data:`AUTHN_SPECS`: only an application that offers TOTP or recovery codes binds
them, and :func:`spec_contributions` catalogues them on request."""

WEBAUTHN_SPECS = (challenge_spec, webauthn_credential_spec)
"""The two passkey specs, both ``sensitive``: challenges, which hold the ceremonies, and the
credentials. Not in :data:`AUTHN_SPECS`: only an application that enables passkeys binds them, and
:func:`spec_contributions` catalogues them on request."""

AUTHZ_SPECS = (
    policy_principal_spec,
    permission_definition_spec,
    role_definition_spec,
    group_spec,
    role_permission_binding_spec,
    principal_role_binding_spec,
    principal_permission_binding_spec,
    group_principal_binding_spec,
    group_role_binding_spec,
    group_permission_binding_spec,
    delegation_grant_spec,
)
"""The eleven authz document specs."""

TENANCY_SPECS = (tenant_spec, principal_tenant_binding_spec)
"""The two tenancy document specs."""


# ....................... #
# Feature-level groups — the spec sets the dependency modules actually consume, so an
# application binding a subset chooses a named group instead of rediscovering which
# tables belong together. Each group is pinned to its consumer by a test that records
# what the dependency factory resolves.

GRANT_RESOLUTION_SPECS = (
    permission_definition_spec,
    role_definition_spec,
    group_spec,
    role_permission_binding_spec,
    principal_role_binding_spec,
    principal_permission_binding_spec,
    group_principal_binding_spec,
    group_role_binding_spec,
    group_permission_binding_spec,
)
"""The nine specs the grant resolver reads. A principal can reach a role or permission
directly or through a group, so binding any subset of these resolves *fewer grants than
the database holds*, silently — bind all nine or none."""

AUTHZ_DECISION_SPECS = (policy_principal_spec, *GRANT_RESOLUTION_SPECS)
"""What an authorization decision (and policy scoping) reads: the policy principal plus
the whole grant-resolution set."""

DELEGATION_SPECS = (policy_principal_spec, delegation_grant_spec)
"""What the delegation (on-behalf-of) ports read and write."""

PASSWORD_LIFECYCLE_SPECS = (
    password_account_spec,
    password_reset_spec,
    password_invite_spec,
    session_spec,
    policy_principal_spec,
)
"""What password lifecycle touches end to end: accounts, reset tokens, invites, the
sessions revoked on password change or reset, and the policy principal the default
eligibility gate reads on every flow (unused but harmless under any other gate)."""

TENANT_RESOLUTION_SPECS = (principal_tenant_binding_spec, tenant_spec)
"""What tenant resolution reads: the principal-tenant binding, plus the tenant row when
active-tenant verification is on."""


# ....................... #


def identity_document_names(
    specs: Iterable[DocumentSpec[Any, Any, Any, Any] | str] | str | None = None,
) -> tuple[str, ...]:
    """The validated spec names for a selection of identity documents.

    ``specs`` takes spec objects (the plane tuples or feature groups above) or bare
    names, defaulting to every identity spec but :data:`SECOND_FACTOR_SPECS` and
    :data:`WEBAUTHN_SPECS`, which a selection names when it wants them; overlapping groups deduplicate, an empty
    selection is refused, and an unknown or foreign entry fails naming the spec — so a
    renamed or misspelled spec fails a test naming the spec rather than a deploy naming
    a missing binding. Where the rows live — schema, table or collection names, the
    backend config that binds them — is the application's, keyed by these names.
    """

    default = (*AUTHN_SPECS, *AUTHZ_SPECS, *TENANCY_SPECS)
    known = {str(spec.name): spec for spec in (*default, *SECOND_FACTOR_SPECS, *WEBAUTHN_SPECS)}

    if isinstance(specs, str):
        # A bare string is one name, not an iterable of characters.
        specs = (specs,)

    names: dict[str, None] = {}

    for item in default if specs is None else specs:
        if not isinstance(item, str) and not isinstance(item, DocumentSpec):  # pyright: ignore[reportUnnecessaryIsInstance]
            raise exc.configuration(
                f"Expected an identity document spec or name, got {type(item).__name__}; "
                "unpack groups into the selection (*GROUP_A, *GROUP_B)",
            )

        name = item if isinstance(item, str) else str(item.name)

        if name not in known or (not isinstance(item, str) and item is not known[name]):
            raise exc.configuration(
                f"Unknown identity document spec {name!r}; known specs: {sorted(known)}",
            )

        names[name] = None

    if not names:
        # An empty selection binds nothing and would read as success; an emptied group
        # constant or a bad comprehension should fail here, at the seam.
        raise exc.configuration("Identity document selection is empty; pass specs or omit them")

    return tuple(names)


# ....................... #


IdentityPlane = Literal["authn", "authz", "tenancy"]
"""Which identity plane a document belongs to, for :func:`spec_contributions`.

A bare ``Literal`` rather than a ``StrEnum``: the package's three enums
(``AuthnResourceName`` and its siblings) are vocabularies of resource *names* within a
plane, so there is no plane vocabulary to reuse and inventing one for a three-member
keyword argument would add an import to every call site.
"""

_PLANE_SPECS: dict[IdentityPlane, tuple[DocumentSpec[Any, Any, Any, Any], ...]] = {
    "authn": AUTHN_SPECS,
    "authz": AUTHZ_SPECS,
    "tenancy": TENANCY_SPECS,
}


# ....................... #


def spec_contributions(
    *,
    planes: Sequence[IdentityPlane] | None = None,
    second_factors: bool = False,
    webauthn: bool = False,
) -> SpecRegistry:
    """Every document spec the named identity planes bind — all three by default.

    Merge it into the application's inventory whenever any part of ``forze_identity`` is
    wired. ``planes=None`` (the default) is all three, which is what every existing caller
    gets; narrow it only when the application genuinely wires a subset, because
    ``build_runtime(specs=…)`` refuses a spec that is catalogued and never bound, and the
    helper cataloguing twelve documents an authn-only app does not wire makes that check
    unusable for it.

    All three planes still come together *by default* deliberately: authn's dependencies
    reach across into authz (its principal-eligibility check reads
    ``authz_policy_principals``), and a per-subpackage helper would leak that coupling onto
    the app at the one call site that needs to know about it. A selection keeps the
    coupling documented here.

    It is not *enforced* here: this function never sees the ``AuthnSpec`` and so cannot
    know whether that check is on. And it is on unless the application chose another gate —
    ``eligibility="policy_principal"`` is the authn module's default — so
    ``planes=["authn"]`` belongs with any other gate that reads no authz document (a factory
    over the application's own registry, the local preset's config gate where no authz store
    is wired, or ``eligibility="allow_all"``). Narrowing past a gate that does read one, the
    live policy-principal gate or a factory over ``authz_policy_principals``, binds that
    document without cataloguing it, unless the application catalogues it itself.
    Reconciliation says so from the bound side, at resolve time for a routeless provider.

    An empty selection is refused rather than read as "nothing", exactly as
    :func:`identity_document_names` refuses one: an emptied constant or a bad
    comprehension should fail at the seam, not catalogue nothing and pass.

    ``AuthnSpec`` / ``AuthzSpec`` are **not** here, with or without a selection. They are
    policy — which credential families are enabled, how tenancy is enforced — carry no
    rows, and take a route name the *app* chooses. There is nothing to catalogue and
    nothing to export.

    :param planes: The planes to catalogue; ``None`` for all three. A literal list checks
        as it is written; a selection held in a variable wants
        ``list[IdentityPlane]``, since ``list[str]`` is not a ``Sequence[IdentityPlane]``.
    :param second_factors: Also catalogue :data:`SECOND_FACTOR_SPECS`, for an application
        whose ``AuthnDepsModule`` wires ``totp`` or ``recovery_codes`` routes. Off by default,
        since a catalogued spec nothing binds fails assembly.
    :param webauthn: Also catalogue :data:`WEBAUTHN_SPECS`, for an application that enables
        passkeys. Off by default, for the same reason.
    :raises exc.configuration: on an empty selection, or an unknown plane name.
    """

    if planes is None:
        selected = tuple(_PLANE_SPECS)

    else:
        unknown = sorted({str(plane) for plane in planes} - set(_PLANE_SPECS))

        if unknown:
            raise exc.configuration(
                f"Unknown identity plane(s) {unknown}; known planes: {sorted(_PLANE_SPECS)}",
            )

        if not planes:
            # Mirrors `identity_document_names`: two seams in one module must not disagree
            # about whether an empty selection means nothing or means everything.
            raise exc.configuration(
                "Identity plane selection is empty; pass planes or omit them",
            )

        selected = tuple(planes)

    return SpecRegistry().register(
        *(spec for plane in selected for spec in _PLANE_SPECS[plane]),
        *(SECOND_FACTOR_SPECS if second_factors else ()),
        *(WEBAUTHN_SPECS if webauthn else ()),
        source=SpecSource.FRAMEWORK,
        identity=True,
    )
