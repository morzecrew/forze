from typing import Any, final

import attrs

from forze.application.contracts.authn import (
    ACT_CLAIM,
    ApiKeyCredentials,
    ApiKeyVerifierPort,
    VerifiedAssertion,
)
from forze.application.contracts.document import DocumentQueryPort
from forze.base.exceptions import exc
from forze.base.primitives import utcnow
from forze_identity._secure_spec import forbid_cache_and_history

from ..adapters._utils import find_api_key_account_by_key_hash
from ..domain.constants import ISSUER_FORZE_API_KEY
from ..domain.models.account import ReadApiKeyAccount
from ..services import (
    AdmittedApiKey,
    ApiKeyRevocation,
    ApiKeyService,
    remember_admitted_api_key,
)
from ..services.revocation_states import CachedApiKey

# ----------------------- #


@final
@attrs.define(slots=True, kw_only=True, frozen=True)
class HmacApiKeyVerifier(ApiKeyVerifierPort):
    """Verify API key credentials against a document-backed account using HMAC-SHA256.

    With :attr:`revocation`, the key's state is read from the revocation states store first,
    and the account row only on a miss. The principal's eligibility is read after, by the
    orchestrator, unless the state recorded the principal's current epoch where the eligibility
    skip applies (:meth:`ApiKeyRevocation.fresh`).
    """

    api_key_svc: ApiKeyService
    """API key digest/verification service."""

    ak_qry: DocumentQueryPort[ReadApiKeyAccount]
    """Query port for API key accounts."""

    revocation: ApiKeyRevocation | None = None
    """When set, check keys from cached revocation states, reading the row only on a miss."""

    # ....................... #

    def __attrs_post_init__(self) -> None:
        spec = self.ak_qry.spec

        forbid_cache_and_history(spec, label="API key account")

    # ....................... #

    async def verify_api_key(
        self,
        credentials: ApiKeyCredentials,
    ) -> VerifiedAssertion:
        digests = self.api_key_svc.candidate_digests(credentials.key)

        account: ReadApiKeyAccount | CachedApiKey | None

        if self.revocation is None:
            account = await find_api_key_account_by_key_hash(self.ak_qry, digests)

        else:
            account = await self.revocation.find(*digests)

        if account is None or not account.is_active:
            raise exc.authentication("API key account not found")

        if account.expires_at is not None and account.expires_at <= utcnow():
            raise exc.authentication("API key account not found")

        ok = self.api_key_svc.verify_key(
            key=credentials.key,
            expected_digest=account.key_hash,
        )

        if not ok:
            raise exc.authentication("Invalid API key")

        claims: dict[str, Any] = {}

        # A delegation key carries its agent as an RFC 8693 ``act`` claim; the
        # orchestrator resolves it into AuthnIdentity.actor (intrinsic, trusted).
        if account.actor_principal_id is not None:
            claims[ACT_CLAIM] = {"sub": str(account.actor_principal_id)}

        # The request now authenticates with this key, not with any token verified before; an
        # issue that follows re-reads the key's row when its state may have answered.
        remember_admitted_api_key(
            AdmittedApiKey(principal_id=account.principal_id, digest=account.key_hash)
            if self.revocation is not None
            else None,
            fresh=(
                await self.revocation.fresh(account)
                if self.revocation is not None and isinstance(account, CachedApiKey)
                else None
            ),
        )

        return VerifiedAssertion(
            issuer=ISSUER_FORZE_API_KEY,
            subject=str(account.principal_id),
            claims=claims,
        )
