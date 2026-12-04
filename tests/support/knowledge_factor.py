"""A knowledge factor and a password login of the app's own, standing in for a key file."""

from __future__ import annotations

from collections.abc import Sequence
from uuid import UUID

import attrs

from forze.application.contracts.authn import (
    KnowledgeFactorPort,
    PasswordCredentials,
    PasswordVerifierPort,
    VerifiedAssertion,
)
from forze.base.exceptions import exc

# ----------------------- #


@attrs.define(kw_only=True)
class AppKnowledge(KnowledgeFactorPort):
    """One secret for every principal it holds, the logins it names, and optionally an error
    its check raises instead of answering."""

    secret: str
    names: Sequence[str] = ()
    holds: bool = True
    error: BaseException | None = None
    checked: list[UUID] = attrs.Factory(list)
    """The principals :meth:`verify` was asked about, in order."""

    async def enrolled(self, principal_id: UUID) -> bool:
        return self.holds

    async def logins(self, principal_id: UUID) -> Sequence[str]:
        return self.names

    async def verify(self, principal_id: UUID, secret: str) -> bool:
        self.checked.append(principal_id)

        if self.error is not None:
            raise self.error

        return self.holds and secret == self.secret


@attrs.define(kw_only=True)
class AppLogin(PasswordVerifierPort):
    """The app's own password login: the logins it knows, each opened by one secret."""

    secret: str
    principals: dict[str, UUID] = attrs.Factory(dict)

    async def verify_password(self, credentials: PasswordCredentials) -> VerifiedAssertion:
        principal = self.principals.get(credentials.login)

        if principal is None or credentials.password != self.secret:
            raise exc.authentication("Invalid login or password", code="invalid_credentials")

        return VerifiedAssertion(issuer="app", subject=str(principal))
