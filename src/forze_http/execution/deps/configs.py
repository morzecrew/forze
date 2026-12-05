"""HTTP service execution configs."""

import base64
from collections.abc import Callable, Mapping
from datetime import timedelta
from typing import Literal, final
from urllib.parse import urlsplit
from uuid import UUID

import attrs
from pydantic import SecretStr

from forze.application.contracts.egress import (
    HTTP_EGRESS_UNACKNOWLEDGED,
    require_egress_acknowledged,
)
from forze.application.contracts.secrets import SecretRef
from forze.application.contracts.tenancy import TenantAwareIntegrationConfig
from forze.base.exceptions import exc
from forze.base.scrubbing.policy import is_sensitive_key
from forze.base.serialization.pydantic import pydantic_secret_converter
from forze_http.execution._logger import logger
from forze_http.kernel.client.cleartext import is_cleartext_destination

# ----------------------- #


# ....................... #


@final
@attrs.define(slots=True, kw_only=True, frozen=True)
class HttpAuthConfig:
    """Static authentication applied to every request for a service route."""

    kind: Literal["bearer", "api_key", "header", "basic"] = "bearer"
    """Authentication style."""

    token: SecretStr | None = attrs.field(
        default=None,
        converter=attrs.converters.optional(pydantic_secret_converter),
        repr=False,
    )
    """Bearer token or API key value."""

    header_name: str = "Authorization"
    """Header name for ``api_key`` / ``header`` kinds."""

    prefix: str = "Bearer "
    """Value prefix for bearer tokens."""

    username: str | None = None
    """Client identifier for ``basic`` — the user half of HTTP Basic (RFC 7617).

    Cannot contain ``":"``: the decoded pair is split at the first colon, so a user-id
    carrying one moves the boundary and presents a different credential than the one
    written here."""

    password: SecretStr | None = attrs.field(
        default=None,
        converter=attrs.converters.optional(pydantic_secret_converter),
        repr=False,
    )
    """Client secret for ``basic``. Excluded from ``repr`` so a config dump cannot leak it."""

    # ....................... #

    def __attrs_post_init__(self) -> None:
        # Refused rather than silently unauthenticated: a half-declared Basic credential
        # would send no Authorization header at all, and the failure surfaces at the
        # counterparty as a rejected request rather than here as the wiring mistake it is.
        # The token-based kinds keep their existing behaviour — an absent token there has
        # always meant "no auth", and wiring depends on it.
        if self.kind != "basic":
            return

        if self.username is None or self.password is None:
            raise exc.configuration(
                "HttpAuthConfig: kind='basic' requires both username and password",
            )

        # RFC 7617 splits the decoded pair at the *first* colon, so a colon in the user-id
        # silently moves the boundary: "a:b" with password "c" decodes as user "a" with
        # password "b:c". The counterparty then rejects a credential that looks correct in
        # the config, which is the worst way for this to fail.
        if ":" in self.username:
            raise exc.configuration(
                "HttpAuthConfig: a basic user-id cannot contain ':' (RFC 7617)",
            )

    # ....................... #

    def auth_headers(self) -> dict[str, str]:
        """Headers to merge for this auth configuration."""

        if self.kind == "basic":
            # Both halves are present — the post-init refuses anything else.
            secret = self.password.get_secret_value() if self.password is not None else ""
            blob = base64.b64encode(f"{self.username}:{secret}".encode()).decode("ascii")

            return {self.header_name: f"Basic {blob}"}

        if self.token is None:
            return {}

        value = self.token.get_secret_value()

        match self.kind:
            case "bearer":
                return {self.header_name: f"{self.prefix}{value}"}

            case "api_key" | "header":
                return {self.header_name: value}

            case "basic":  # pragma: no cover - handled above, kept for exhaustiveness  # pyright: ignore[reportUnnecessaryComparison]
                return {}


# ....................... #


@final
@attrs.define(slots=True, kw_only=True, frozen=True)
class HttpServiceConfig(TenantAwareIntegrationConfig):
    """Infrastructure wiring for an :class:`~forze.application.contracts.http.HttpServiceSpec` route."""

    base_url: str | None = None
    """Static service base URL (non-tenant deployments)."""

    secret_ref_for_tenant: Callable[[UUID], SecretRef] | Mapping[UUID, SecretRef] | None = None
    """Per-tenant secret refs resolving :class:`~forze_http.kernel.client.HttpRoutingCredentials`."""

    timeout: timedelta = attrs.field(default=timedelta(seconds=30))
    """Per-request timeout override."""

    default_headers: dict[str, str] = attrs.field(factory=dict)
    """Headers merged into every request."""

    propagate_deadline: bool = attrs.field(default=True)
    """Attach the caller's remaining time budget as the
    ``X-Forze-Deadline-Budget`` header on every request when an invocation
    deadline is bound (no-op otherwise). Harmless to non-Forze receivers (an
    ignored header carrying only a duration); a Forze receiver honors it only
    behind its own opt-in (``bind_deadline_from_header``), and binding is
    tighten-only either way."""

    auth: HttpAuthConfig | None = None
    """Optional static authentication."""

    egress_sensitive: bool = False
    """This route sends business, personal or prompt data outside the trust boundary.

    A **data fact**, declared by the application: it describes what the route carries, not
    whether anyone approved it. Left ``False`` (the default) nothing changes — no gate, no
    span attribute, no behaviour difference for any existing wiring."""

    acknowledge_data_egress: bool = False
    """The operator accepts that the data named by :attr:`egress_sensitive` leaves.

    An **operator act**, separate from the declaration on purpose: a route that carries
    sensitive data but has not been acknowledged fails at wiring rather than shipping the
    data and noting it somewhere."""

    allow_cleartext_credentials: bool = False
    """Send an operation declaring ``sends_credential`` over plaintext ``http`` anyway.

    Without it such an operation is refused at a non-loopback ``http`` destination. Set it where
    a service mesh terminates TLS in a sidecar, so the hop is plaintext and the network is not.
    The opt-in warns at wiring and is reported to a production posture, which refuses it unless
    the service is exempted with a reason. On a tenant-routed service it is reported whatever
    the tenants' URLs, which are not known at wiring. Only ``True`` or ``False`` is accepted.

    Such an operation never follows a redirect, opted in or not and whatever the client's
    ``follow_redirects`` says: a ``3xx`` answer is refused like any other non-success, so the
    credential goes only to the destination that was judged."""

    # ....................... #

    def __attrs_post_init__(self) -> None:
        if self.timeout.total_seconds() <= 0:
            raise exc.configuration("Timeout must be positive")

        # A string such as "false" is truthy, so only a real bool may switch the refusal off.
        if not isinstance(self.allow_cleartext_credentials, bool):  # pyright: ignore[reportUnnecessaryIsInstance]
            raise exc.configuration(
                "HttpServiceConfig: allow_cleartext_credentials must be True or False, not "
                f"{type(self.allow_cleartext_credentials).__name__}",
            )

        self._warn_if_credentials_travel_in_cleartext()

        require_egress_acknowledged(
            subject="HttpServiceConfig",
            detail=(
                "this route is declared egress_sensitive=True, so it sends data outside "
                "the trust boundary and the operator must state that consciously."
            ),
            egress_sensitive=self.egress_sensitive,
            acknowledged=self.acknowledge_data_egress,
            code=HTTP_EGRESS_UNACKNOWLEDGED,
        )

        if self.tenant_aware:
            if self.base_url is not None:
                raise exc.configuration(
                    "HttpServiceConfig: set base_url on tenant secrets when "
                    "tenant_aware=True, not on the config",
                )

            return

        if self.base_url is None:
            raise exc.configuration(
                "HttpServiceConfig: base_url is required when tenant_aware=False",
            )

        if self.secret_ref_for_tenant is not None:
            raise exc.configuration(
                "HttpServiceConfig: secret_ref_for_tenant applies only when tenant_aware=True",
            )

    # ....................... #

    @property
    def sends_secrets_in_cleartext(self) -> bool:
        """Whether a credential or declared-sensitive data would leave over plaintext HTTP.

        Either a credential the transport sends — from :attr:`auth`, or a default header whose
        name the log scrubber treats as secret-bearing (``Authorization``, ``Cookie``, an API
        key) — or a route that has declared it carries sensitive data out. The second case is the one a credential in the *body* falls into —
        an OAuth token request posts its client secret as a form field and needs no
        :class:`HttpAuthConfig` at all, so reading :attr:`auth` alone would stay silent for
        exactly the route that carries the most. :attr:`allow_cleartext_credentials` counts
        too: it exists only to send a credential over plaintext, so on any ``http`` base,
        loopback included, it is reported. Without the opt-in, a loopback base is not
        cleartext here.

        A tenant-routed service learns each tenant's URL from its secret, so none is known
        here; for one, the opt-in alone answers, whoever builds the routed client.
        """

        if self.base_url is None:
            return self.tenant_aware and self.allow_cleartext_credentials

        # An auth config that sends no header (a token kind with no token) carries nothing.
        sends_credential = (self.auth is not None and bool(self.auth.auth_headers())) or any(
            is_sensitive_key(name) for name in self.default_headers
        )

        carries = sends_credential or self.egress_sensitive or self.allow_cleartext_credentials

        if not carries:
            return False

        # The opt-in also lets a loopback credential through an environment proxy.
        if self.allow_cleartext_credentials and urlsplit(self.base_url).scheme == "http":
            return True

        return is_cleartext_destination(self.base_url)

    # ....................... #

    def _warn_if_credentials_travel_in_cleartext(self) -> None:
        """Warn when something worth protecting would leave over plaintext HTTP.

        Two triggers, because a credential reaches a counterparty two ways. Every auth
        *kind* is affected, not just ``basic`` — a bearer token in a header is as readable
        on the wire as a base64 user-and-password — so the check reads :attr:`auth` rather
        than its kind. And a route that declares :attr:`egress_sensitive` has said it
        carries data worth protecting regardless of how it authenticates, which is the
        case a credential in the request *body* falls into.

        A warning rather than a refusal here, and the reason is a real deployment: a service
        mesh terminates TLS in a sidecar, so ``http://service.namespace.svc`` with a
        credential is both plaintext at this hop and encrypted on the network. Refusing it
        would need an opt-out flag to stay usable, which is a decision this config should
        not make on its own. The deployment makes it: :class:`HttpDepsModule` reports the same
        condition to a production posture, which refuses it unless it exempts the service
        with a reason. Loopback is exempt outright — that is a developer's own machine, and
        warning on it would train the reader to ignore the warning.
        """

        if not self.sends_secrets_in_cleartext:
            return

        logger.warning(
            "http.service.cleartext_credentials",
            base_url=self.base_url,
            auth_kind=self.auth.kind if self.auth is not None else None,
            egress_sensitive=self.egress_sensitive,
            detail=(
                "a tenant-routed HTTP service allows a credential over plaintext http to "
                "any tenant's URL, so it is readable by anything on the path wherever a "
                "tenant's URL is not https"
                if self.base_url is None
                else "an HTTP service sends a credential or declared-sensitive data over a "
                "plaintext base_url, so it is readable by anything on the path; use https, "
                "or terminate TLS closer to the caller"
            ),
        )
