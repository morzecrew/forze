"""Compositions ``forze crypto inventory --deps`` is pointed at in the CLI tests.

Every secret here is a distinctive planted value, so a test can search the printed inventory
for each of them. ``target`` is a slot a test fills with a composition of its own.
"""

from typing import Any, Final
from uuid import UUID

from pydantic import BaseModel

from forze.application.contracts.counter import CounterSpec
from forze.application.contracts.crypto import COMPATIBLE, FieldEncryption, KeyRef
from forze.application.contracts.deps import DepKey, Deps
from forze.application.contracts.document import DocumentQueryDepKey, DocumentSpec
from forze.application.contracts.inventory import SpecRegistry
from forze.application.contracts.search import SearchQueryDepKey, SearchSpec
from forze.application.contracts.storage import StorageSpec
from forze.application.contracts.tenancy import TenantIdentity
from forze.application.execution import CryptoDepsModule, DepsRegistry
from forze.base.crypto import ENVELOPE_B64_PREFIX
from forze.domain.models import ReadDocument
from forze_identity.authn import AuthnDepsModule, AuthnKernelConfig
from forze_kms.local import LocalKeyManagement

# ----------------------- #

KEY_ID: Final = "planted-kms-key-7f3a9c41"
TENANT: Final = UUID("5d9c2f7e-0a41-4c1b-9f2e-3b7a6c1d8e40")
MASTER: Final = b"planted-master-key-material-32b!"
ROOT: Final = b"planted-deterministic-root-32by!"
PEPPER: Final = b"planted-authn-pepper-secret-32b!"
SEALED: Final = f"{ENVELOPE_B64_PREFIX}dgEAAQplanted-sealed-value"
"""A stored sealed value, held by a provider of the application's own."""

PLANTED: Final[tuple[str | bytes, ...]] = (KEY_ID, str(TENANT), MASTER, ROOT, PEPPER, SEALED)

# ....................... #


class _TenantDirectory:
    """The application's own key directory, which holds a tenant id."""

    def __init__(self) -> None:
        self.keys = {TENANT: KeyRef(key_id=KEY_ID)}

    async def resolve(self, tenant: TenantIdentity | None) -> KeyRef:
        return KeyRef(key_id=KEY_ID)


class _SealedSeed:
    """A provider of the application's own that holds a sealed value and reports nothing."""

    sealed = SEALED


def _gate(ctx: Any, spec: Any) -> Any:
    raise AssertionError("not called")


class _Backend:
    """A document and search backend of the application's own, serving the specs below by name."""

    def __init__(self, document: str = "notes", search: str = "notes_search") -> None:
        self.document = document
        self.search = search

    def __call__(self) -> Deps:
        return Deps.routed(
            {
                DocumentQueryDepKey: {self.document: object()},
                SearchQueryDepKey: {self.search: object()},
            }
        )


crypto = CryptoDepsModule(
    kms=LocalKeyManagement(keys={KEY_ID: MASTER}),
    directory=_TenantDirectory(),
    deterministic_root=ROOT,
    required_crypto=COMPATIBLE,
)
authn = AuthnDepsModule(
    kernel=AuthnKernelConfig(api_key_pepper=PEPPER),
    authn={"main": frozenset({"api_key"})},
    eligibility=_gate,
)
backend = _Backend()
seed = Deps.plain({DepKey[_SealedSeed]("app.seed"): _SealedSeed()})

from_modules = DepsRegistry.from_modules(crypto, authn, backend).with_deps(seed)
"""The application wired as modules."""

from_deps = DepsRegistry.from_deps(crypto(), authn(), backend(), seed)
"""The same application wired as the ``Deps`` its modules build."""


def frozen() -> Any:
    """A zero-argument factory returning the frozen registry."""

    return from_modules.freeze()


target: Any = None
"""A composition a test sets for one run."""

specs_target: Any = None
"""A spec registry a test sets for one run."""

# ....................... #


class _Note(ReadDocument):
    title: str
    secret: str
    email: str


SEALED_FIELDS = FieldEncryption(
    encrypted=frozenset({"secret"}),
    searchable=frozenset({"email"}),
    binds_record_id=True,
)

notes = DocumentSpec(name="notes", read=_Note, encryption=SEALED_FIELDS)


class _NoteHit(BaseModel):
    title: str
    secret: str
    email: str


specs = SpecRegistry().register(
    notes,
    SearchSpec(
        name="notes_search",
        model_type=_NoteHit,
        fields=["title"],
        encryption=SEALED_FIELDS,
        sealed_by="notes",
    ),
    StorageSpec(name="attachments"),
    CounterSpec(name="visits"),
)
"""A document and a search over it sealing two fields, an object store and a counter."""
