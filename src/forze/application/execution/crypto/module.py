"""Deps module registering the envelope-encryption keyring as a singleton.

The production counterpart to the crypto wiring `forze_mock` does for tests: give
it a key backend (e.g. ``VaultTransitKeyManagement``) and a key directory
(single-key or per-tenant/BYOK), and it composes a process-wide :class:`Keyring`
and registers the whole crypto stack under its dep keys. Integrations that opt
into encryption (object storage, field codecs) resolve ``KeyringDepKey`` from here.
"""

from datetime import timedelta
from typing import TYPE_CHECKING, Any, Final, final

import attrs

from forze.application.contracts.base import EncryptionReach
from forze.application.contracts.crypto import (
    PLAINTEXT_PLANES,
    REJECT_ONLY_PLANES,
    AeadDepKey,
    AesGcmAead,
    CryptoEvidence,
    CryptoEvidenceDepKey,
    CryptoPolicy,
    CryptoPolicyDepKey,
    CryptoProperty,
    DataKeyBudget,
    DeterministicCipherDepKey,
    KeyDirectoryDepKey,
    KeyDirectoryPort,
    KeyManagementDepKey,
    KeyManagementPort,
    KeyringDepKey,
    LegacyPlaintext,
    PlaintextAcceptance,
    PlaintextAcceptanceDepKey,
    RequiredReachDepKey,
    SecurityFloorDepKey,
    key_backend_evidence,
)
from forze.application.contracts.crypto.cipher import SuiteDispatch, aead_storage_evidence
from forze.application.contracts.crypto.floor import DEFAULT_MAX_GRANT
from forze.application.contracts.crypto.plaintext import plane_of
from forze.application.contracts.deps import DepKey, Deps
from forze.application.contracts.execution import LifecycleStep
from forze.application.contracts.inventory import FrozenSpecRegistry, SpecPlane
from forze.application.integrations.crypto import (
    DeterministicFieldCipher,
    InMemoryCryptoEvidenceLedger,
    Keyring,
)
from forze.base.crypto import DEFAULT_MAX_CHUNK_SIZE, Aead
from forze.base.exceptions import exc
from forze.base.primitives import utcnow

from ..posture import WiringFinding
from .floor import ContributedSecurityFloor

if TYPE_CHECKING:
    from ..lifecycle import FrozenLifecyclePlan

# ----------------------- #

_SPEC_PLANES: Final[dict[str, tuple[SpecPlane, ...]]] = {
    "storage": (SpecPlane.STORAGE,),
    "outbox": (SpecPlane.OUTBOX,),
    "queue": (SpecPlane.QUEUE,),
    "stream": (SpecPlane.STREAM,),
    "pubsub": (SpecPlane.PUBSUB,),
    "cache": (SpecPlane.DOCUMENT,),
    "idempotency": (SpecPlane.IDEMPOTENCY,),
    "snapshot": (SpecPlane.SEARCH,),
}
"""Where a source's name is catalogued, for the planes whose sources name a spec. ``fields`` is
not here: a procedure's spec is not catalogued, so a sound allowance for it would read as
naming nothing."""

_STORE_NAMES: Final[dict[str, frozenset[str]]] = {
    "durable": frozenset({"run", "step"}),
    "rotating_credential": frozenset({"store"}),
}
"""The fixed names of the stores that have no spec: one of each per process."""


def _names_a_source(source: str, specs: FrozenSpecRegistry | None) -> bool:
    plane, _, name = source.partition(":")

    if plane not in PLAINTEXT_PLANES:
        return False

    if plane in _STORE_NAMES:
        return name in _STORE_NAMES[plane]

    if plane not in _SPEC_PLANES or specs is None:
        return True  # fields, a Temporal namespace, or no catalogue to check a name against

    # As the gate matches it: a spec name may carry surrounding whitespace, an allowance's may not.
    return any(
        entry.plane in _SPEC_PLANES[plane] and entry.name.strip() == name for entry in specs.entries
    )


def _lapsed(source: str) -> WiringFinding:
    # Not exemptable: the allowance is where its date moves.
    return WiringFinding(
        source="crypto",
        target=f"crypto:plaintext:{source}",
        rule="legacy plaintext allowance lapsed",
        exemptable=False,
    )


def _issue_reader_generation(dispatch: SuiteDispatch) -> int:
    """The highest reader generation of the configured whole and chunked issue suites.

    A policy may pair a generation-1 whole suite with a generation-2 chunked one; written
    streams then need generation 2, so the floor must record the higher of the two. A missing
    chunked issue suite counts as generation 1.
    """

    chunked = dispatch.issue_chunked

    return max(
        dispatch.issue_whole.reader_generation,
        1 if chunked is None else chunked.reader_generation,
    )


# ....................... #


@final
@attrs.define(slots=True, frozen=True, kw_only=True)
class _ReportedPlaintextAcceptance(PlaintextAcceptance):
    """The declaration as registered: in force at boot, reporting how the decoders apply it and
    checking the allowances as declared, so the module and the deps it builds report alike."""

    evidence: tuple[CryptoEvidence, ...] = attrs.field(default=(), eq=False, repr=False)

    declared: tuple[LegacyPlaintext, ...] = attrs.field(default=(), eq=False, repr=False)
    """The allowances as declared, those lapsed at registration included: :attr:`allow` holds
    only those in force."""

    def crypto_evidence(self) -> tuple[CryptoEvidence, ...]:
        """The records built at registration (see ``CryptoDepsModule._plaintext_in_force``)."""

        return self.evidence

    def posture_findings(self) -> tuple[WiringFinding, ...]:
        """A lapsed allowance, as :meth:`startup_expectations` reports it; the posture lists it
        once.

        Read when the registry freezes, so an allowance that lapsed after registration is
        reported too; the gate keeps it, as a running process keeps the allowances it booted
        with."""

        now = utcnow()

        return tuple(_lapsed(a.source) for a in self.declared if a.until <= now)

    def lifecycle_steps(
        self,
        specs: FrozenSpecRegistry | None,
        plan: "FrozenLifecyclePlan",
        framework: FrozenSpecRegistry,
    ) -> tuple[LifecycleStep, ...]:
        """None: the declaration is judged by :meth:`startup_expectations`."""

        return ()

    def startup_expectations(
        self,
        specs: FrozenSpecRegistry | None,
        plan: "FrozenLifecyclePlan",
        framework: FrozenSpecRegistry,
    ) -> tuple[WiringFinding, ...]:
        """One finding per declared allowance that cannot stand, target
        ``crypto:plaintext:<source>``, carrying no value:

        - it names a reject-only source (sealed series, sealed SQLite), which no allowance opens;
        - it names no encrypting source: an unknown plane, a store name that does not exist,
          or a spec *specs* does not catalogue on the source's plane (``fields`` names are not
          checked, since a procedure's spec is not catalogued);
        - its ``until`` has passed (``legacy plaintext allowance lapsed``). Not exemptable: the
          allowance is where its date moves.
        """

        now = utcnow()
        findings: list[WiringFinding] = []

        for allowance in self.declared:
            target = f"crypto:plaintext:{allowance.source}"

            if plane_of(allowance.source) in REJECT_ONLY_PLANES:
                rule = "legacy plaintext allowance names a reject-only source"
                findings.append(WiringFinding(source="crypto", target=target, rule=rule))

            elif not _names_a_source(allowance.source, specs):
                rule = "legacy plaintext allowance names no encrypting source"
                findings.append(WiringFinding(source="crypto", target=target, rule=rule))

            if allowance.until <= now:
                findings.append(_lapsed(allowance.source))

        return tuple(findings)


# ....................... #


@final
@attrs.define(slots=True, frozen=True, kw_only=True)
class CryptoDepsModule:
    """Register the key manager, AEAD, key directory, and composed keyring.

    :raises CoreException: ``configuration``: ``core.crypto.policy_below_floor`` when the
        policy's epoch is below :attr:`security_floor`, ``core.crypto.policy_declaration`` when
        the floor is malformed.
    """

    kms: KeyManagementPort
    """Key backend that wraps/unwraps data keys (the KEK never leaves it)."""

    directory: KeyDirectoryPort
    """Resolves a tenant to its key-encryption-key reference (single-key or per-tenant)."""

    aead: Aead = attrs.field(factory=AesGcmAead)
    """Local authenticated cipher; defaults to AES-256-GCM. Calling the module with an AEAD
    outside the suite catalogue raises ``configuration`` (``core.crypto.aead_uncatalogued``):
    wire :class:`~forze.base.crypto.AesGcmAead` or
    :class:`~forze.base.crypto.ChaCha20Poly1305Aead`."""

    budget: DataKeyBudget | None = None
    """How far the keyring may use one data key, sealing and opening apart (see
    :class:`DataKeyBudget`). ``None`` keeps the keyring's defaults: ``2**20`` seals per
    active data key and no TTL, so a KEK rotation or revocation reaches cached keys only
    at their use bound, eviction or a restart. Refused together with either alias below set
    to anything but its default."""

    max_dek_messages: int = 1 << 20
    """Alias forwarded to the keyring: sets :attr:`DataKeyBudget.encrypt_max_uses`. Its
    default is the budget's own and is not forwarded, so it stands beside a budget."""

    dek_ttl_seconds: float | None = None
    """Alias forwarded to the keyring: sets both TTLs of the budget, in seconds."""

    decrypt_cache_max: int = 1024
    """Maximum unwrapped data keys the keyring keeps on the decrypt path (LRU)."""

    enc_cache_max: int = 1024
    """Maximum active data keys / tenant→key entries the keyring keeps (LRU). Bounds
    memory in deployments with many distinct tenants/keys; eviction just re-fetches."""

    max_chunk_size: int = DEFAULT_MAX_CHUNK_SIZE
    """Largest declared chunk size the keyring reads from a chunked stream (see
    :class:`Keyring.max_chunk_size`). Raise it only to read objects written with a larger
    chunk."""

    min_reader_generation: int = 1
    """The lowest reader generation every reader of this deployment's data runs. An issue
    suite needing a higher generation, such as v2 at generation 2, is refused at wiring until
    this is raised; v1 stays the default issue suite."""

    key_namespace: str | None = None
    """Provider namespace written into v2 headers; derived from the key backend when omitted."""

    deterministic_root: bytes | None = attrs.field(default=None, repr=False)
    """Stable root secret (>= 32 bytes) enabling searchable (deterministic) fields.

    When set, a :class:`DeterministicFieldCipher` is registered under
    ``DeterministicCipherDepKey``. Long-lived: rotating it requires re-encrypting
    searchable fields. Load it from a secret store (e.g. Vault) at startup."""

    deterministic_previous_root: bytes | None = attrs.field(default=None, repr=False)
    """Prior deterministic root, set only during a rotation overlap.

    While set, new writes use :attr:`deterministic_root` but reads and equality
    queries also match values written under this previous root. Run
    ``reencrypt_documents`` to re-index every searchable value under the new root,
    then drop this. Ignored unless :attr:`deterministic_root` is also set."""

    required_reach: EncryptionReach | None = None
    """Deployment-wide minimum encryption *reach* for messaging routes (``None`` = no floor).

    When set (``at_rest`` or ``end_to_end``), every outbox and direct-transport
    (queue/stream/pub-sub) route whose declared reach is weaker is refused at resolve, so a
    payload can never travel through a store or broker more exposed than the deployment
    allows. A transport has no ``at_rest`` level, so an ``at_rest`` floor forces it to
    ``end_to_end``."""

    required_crypto: CryptoPolicy | None = None
    """The deployment's crypto policy, assessed when the deps registry freezes (``None`` = no
    policy: nothing is registered or judged, and the reported evidence is kept unjudged).

    Registered under ``CryptoPolicyDepKey``, with a runtime evidence ledger under
    ``CryptoEvidenceDepKey`` whose records expire after the policy's ``evidence_ttl``. In
    ``enforce`` mode every finding that does not pass is a wiring finding a production posture
    refuses; in ``report`` mode it is only logged. Independent of :attr:`required_reach` and of
    every route's ``required_encryption``.

    The keyring takes it too, as :attr:`Keyring.policy`: values sealed under another framework
    AEAD read beside those of :attr:`aead` once its read set permits them. The suites of
    :attr:`aead` always read; with no policy they are the only ones."""

    plaintext: PlaintextAcceptance = attrs.field(factory=PlaintextAcceptance)
    """What every encrypting decoder does with a value that is not ciphertext: ``tolerate`` (the
    default) passes and counts it, ``reject`` refuses it unless an allowance names the source.

    Registered under ``PlaintextAcceptanceDepKey`` as in force when the registry freezes: an
    allowance whose ``until`` has passed is dropped there. The registered declaration checks
    each allowance at startup, as built ``Deps`` too, and reports one that names no encrypting
    source, names a reject-only source or has lapsed. A running process keeps the allowances it
    booted with."""

    security_floor: int = 0
    """The lowest crypto policy epoch this deployment may run (``0`` = no floor, nothing is
    compared). Set it from configuration that an image rollback does not revert, such as an
    environment variable.

    Construction compares a floor above ``0`` with the ``epoch`` of :attr:`required_crypto`, or
    ``0`` when there is no policy. One below it raises ``configuration`` (``core.crypto.policy_below_floor``) in
    every environment: the refusal is raised, not a posture finding, so no ``Exempt`` lifts it.
    A floor that is not an ``int`` of at least ``0`` raises ``configuration``
    (``core.crypto.policy_declaration``)."""

    floor_record: bool = False
    """Read the persisted floor too: the ``security_epoch`` record in
    :func:`~forze.application.contracts.crypto.security_floor_spec`, which the application
    binds to a route that is not tenant-aware and catalogues as the framework's.

    A startup step reads it, refusing a policy below the higher of the two floors unless a live
    recovery grant admits it, and refusing a missing record under a declared floor above ``0``.
    The floor the process holds is registered under ``SecurityFloorDepKey``; the keyring and the
    deterministic cipher ask it before each operation, so a withdrawn suite fails closed with
    ``core.crypto.policy_denied``. Without a catalogued spec, the posture reports a finding on
    ``security_floor``."""

    max_grant: timedelta = DEFAULT_MAX_GRANT
    """The longest a recovery grant may last; a grant written for longer is ignored."""

    floor_refresh: timedelta | None = None
    """How often a running process reads the persisted floor again (``None``: at startup only).
    A raise or a new withdrawal then revokes the keyring and closes realtime connections at their
    next check. Needs :attr:`floor_record`, and a runtime that allows long-running steps."""

    # ....................... #

    def __attrs_post_init__(self) -> None:
        floor: object = self.security_floor  # often read from settings, so checked at runtime

        if isinstance(floor, bool) or not isinstance(floor, int) or floor < 0:
            raise exc.configuration(
                "CryptoDepsModule: security_floor must be an int of at least 0",
                code="core.crypto.policy_declaration",
            )

        epoch = 0 if self.required_crypto is None else self.required_crypto.epoch

        if floor and epoch < floor:
            raise exc.configuration(
                f"Crypto policy epoch {epoch} is below the security floor {floor}",
                code="core.crypto.policy_below_floor",
            )

        self._check_floor_options()

    # ....................... #

    def _check_floor_options(self) -> None:
        grant: object = self.max_grant
        refresh: object = self.floor_refresh

        if not isinstance(grant, timedelta) or grant <= timedelta(0):
            raise exc.configuration(
                "CryptoDepsModule: max_grant must be a positive timedelta",
                code="core.crypto.policy_declaration",
            )

        if refresh is not None and (
            not self.floor_record or not isinstance(refresh, timedelta) or refresh <= timedelta(0)
        ):
            raise exc.configuration(
                "CryptoDepsModule: floor_refresh must be a positive timedelta, with floor_record",
                code="core.crypto.policy_declaration",
            )

    # ....................... #

    def __call__(self) -> Deps:
        floor = (
            ContributedSecurityFloor(
                declared=self.security_floor,
                policy_epoch=0 if self.required_crypto is None else self.required_crypto.epoch,
                max_grant=self.max_grant,
                refresh=self.floor_refresh,
                min_reader_generation=self.min_reader_generation,
                issue_reader_generation=_issue_reader_generation(
                    SuiteDispatch(
                        self.aead,
                        self.required_crypto,
                        self.min_reader_generation,
                        require_chunked_issue=False,
                    )
                ),
            )
            if self.floor_record
            else None
        )
        keyring = Keyring(
            kms=self.kms,
            aead=self.aead,
            directory=self.directory,
            budget=self.budget,
            max_dek_messages=(
                None
                if self.max_dek_messages == DataKeyBudget().encrypt_max_uses
                else self.max_dek_messages
            ),
            decrypt_cache_max=self.decrypt_cache_max,
            enc_cache_max=self.enc_cache_max,
            dek_ttl_seconds=self.dek_ttl_seconds,
            max_chunk_size=self.max_chunk_size,
            policy=self.required_crypto,
            floor=floor,
            min_reader_generation=self.min_reader_generation,
            key_namespace=self.key_namespace,
        )

        deps: dict[DepKey[Any], Any] = {
            KeyManagementDepKey: self.kms,
            AeadDepKey: self.aead,
            KeyDirectoryDepKey: self.directory,
            KeyringDepKey: keyring,
            PlaintextAcceptanceDepKey: self._plaintext_in_force(),
        }

        if self.deterministic_root is not None:
            deps[DeterministicCipherDepKey] = DeterministicFieldCipher(
                root=self.deterministic_root,
                previous_root=self.deterministic_previous_root,
                floor=floor,
            )

        if floor is not None:
            deps[SecurityFloorDepKey] = floor

        if self.required_reach is not None:
            deps[RequiredReachDepKey] = self.required_reach

        if self.required_crypto is not None:
            deps[CryptoPolicyDepKey] = self.required_crypto
            deps[CryptoEvidenceDepKey] = InMemoryCryptoEvidenceLedger(
                ttl=self.required_crypto.evidence_ttl
            )

        return Deps.plain(deps)

    # ....................... #

    def _plaintext_in_force(self) -> "_ReportedPlaintextAcceptance":
        """:attr:`plaintext` as in force now, carrying the evidence of how the decoders apply it:
        ``plaintext:*`` for every source with no allowance in force, then
        ``plaintext:<source>`` for each allowance in force.

        Each is an ``aead_storage`` record naming the keyring's whole-value suite, as the
        keyring's own record does (see
        :func:`~forze.application.contracts.crypto.cipher.aead_storage_evidence`), and observes
        ``plaintext_refused`` only where a value that is not ciphertext is refused: ``*`` under
        ``reject``, never an allowance.
        """

        now = utcnow()
        acceptance = self.plaintext.in_force(now)
        backend = key_backend_evidence(self.kms)
        suites = SuiteDispatch(
            self.aead,
            self.required_crypto,
            self.min_reader_generation,
            require_chunked_issue=False,
        )
        issue = suites.issue_whole
        opener = suites.opener_for_issue(issue)
        refused = frozenset({CryptoProperty.PLAINTEXT_REFUSED})
        sources = [("*", acceptance.default == "reject")]
        sources.extend((allowance.source, False) for allowance in acceptance.allow)

        return _ReportedPlaintextAcceptance(
            default=acceptance.default,
            allow=acceptance.allow,
            declared=self.plaintext.allow,
            evidence=tuple(
                attrs.evolve(record, observed_properties=refused if rejects else frozenset())
                for source, rejects in sources
                for record in aead_storage_evidence(
                    f"plaintext:{source}",
                    opener,
                    backend,
                    chunked=False,
                    suite=issue.id,
                )
            ),
        )
