"""Signed portability manifests (RFC 0113 P1): format 3 export, import and offline verify."""

from __future__ import annotations

import base64
import gzip
import hashlib
import json
import os
import stat
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any, cast
from uuid import UUID, uuid4

import attrs
import pytest
from cryptography.hazmat.primitives.asymmetric import ed25519

from forze.application.contracts.crypto import (
    CryptoPolicy,
    CryptoPurpose,
    CryptoRequirement,
    CryptoScope,
    KeyIdentity,
)
from forze.application.contracts.crypto.signing import (
    Keyset,
    KeysetEntry,
    Signature,
    SignaturePolicy,
    SignatureRequirement,
    VerificationKey,
)
from forze.application.contracts.tenancy import TenantIdentity
from forze.application.integrations.crypto.signing import SignatureVerifier, sign_payload
from forze.base.crypto.mldsa import MlDsaParameterSet, MlDsaSigningKey
from forze.base.crypto.signatures import local_key_id
from forze.base.exceptions import CoreException, ExceptionKind
from forze_kits.integrations.portability import (
    UNTENANTED,
    ArchiveBounds,
    ArchiveImporter,
    ArchiveSealer,
    ArchiveTrust,
    ExportReport,
    FullScope,
    Manifest,
    TenantScope,
    export_archive,
    verify_archive,
)
from forze_kits.integrations.portability.manifest import (
    MANIFEST_SIGNING_DOMAIN,
    SignedManifest,
    parse_signature_file,
    serialize_signature_file,
)
from forze_mock import MockKeyManagement
from forze_mock.state import MockState
from tests.support.portability_corpus import (
    ATTACHMENTS,
    OrderRead,
    assert_orders_faithful,
    mock_runtime,
    order_corpus,
    read_orders,
    seed_attachments,
    seed_orders,
)
from tests.support.quiesce import attested_report

# ----------------------- #

ML65 = "fzsig1/ml-dsa-65"
ED = "fzsig1/ed25519"


@attrs.define(eq=False)
class _Signer:
    suite: str
    seed: int
    version: str = "v1"
    provider: str = "local"

    @property
    def _native(self) -> Any:
        if self.suite == ED:
            return ed25519.Ed25519PrivateKey.from_private_bytes(bytes([self.seed]) * 32)
        parameter_set = cast(MlDsaParameterSet, self.suite.split("/")[1])
        return MlDsaSigningKey.from_seed(parameter_set, bytes([self.seed]) * 32)

    @property
    def public_key(self) -> bytes:
        native = self._native
        if isinstance(native, ed25519.Ed25519PrivateKey):
            return native.public_key().public_bytes_raw()
        return native.verifying_key().public_bytes()

    @property
    def key(self) -> KeyIdentity:
        return KeyIdentity(
            provider=self.provider,
            key_id=local_key_id(self.suite, self.public_key),
            version=self.version,
            algorithm=self.suite.split("/")[1],
            purpose=CryptoPurpose.SIGNATURE,
            scope=None,
        )

    @property
    def verification_key(self) -> VerificationKey:
        return VerificationKey(key=self.key, suite=self.suite, public_key=self.public_key)

    @property
    def max_message_bytes(self) -> None:
        return None

    async def sign(self, message: bytes) -> Signature:
        native = self._native
        value = native.sign(message)
        return Signature(
            suite=self.suite,
            provider=self.provider,
            key_id=self.key.key_id,
            key_version=self.version,
            value=value,
        )


def _entry(signer: _Signer, status: str = "active", custody: str = "software") -> KeysetEntry:
    return KeysetEntry(key=signer.verification_key, status=status, custody=custody)  # type: ignore[arg-type]


def _keyset(
    *entries: KeysetEntry,
    families: tuple[str, ...] = ("ml-dsa",),
    distinct_custody: bool = False,
    trust_domain: str = "portability",
    epoch: int = 0,
) -> Keyset:
    suites = {"ml-dsa": frozenset({ML65}), "ed25519": frozenset({ED})}
    requirements = tuple(
        SignatureRequirement(family=family, suites=suites[family])  # type: ignore[arg-type]
        for family in families
    )
    return Keyset(
        trust_domain=trust_domain,
        policy=SignaturePolicy(requirements=requirements, distinct_custody=distinct_custody),
        entries=entries,
        epoch=epoch,
    )


def _sealer() -> ArchiveSealer:
    return ArchiveSealer(kms=MockKeyManagement(), key_ref=KeyRef_helper())


def KeyRef_helper() -> Any:
    from forze.application.contracts.crypto import KeyRef

    return KeyRef(key_id="archive-kek")


def _reader_sealer(kms: Any | None = None) -> ArchiveSealer:
    return ArchiveSealer(kms=kms if kms is not None else MockKeyManagement())


class _CountingKMS:
    """A MockKeyManagement wrapper that counts KMS calls."""

    def __init__(self) -> None:
        self.calls: list[str] = []
        self._inner = MockKeyManagement()

    async def unwrap_data_key(self, *, wrapped: bytes, key_ref: Any) -> bytes:
        self.calls.append("unwrap")
        return await self._inner.unwrap_data_key(wrapped=wrapped, key_ref=key_ref)

    async def generate_data_key(self, key_ref: Any) -> Any:
        self.calls.append("generate")
        return await self._inner.generate_data_key(key_ref=key_ref)


# ....................... #


async def _seed(
    runtime: Any, tenant: UUID | None, count: int, *, blobs: bool = False
) -> dict[UUID, OrderRead]:
    async with runtime.scope():
        ctx = runtime.get_context()
        if blobs:
            await seed_attachments(ctx, [(b"blob bytes", {"kind": "invoice"})])
        return await seed_orders(ctx, order_corpus(count), tenant=tenant)


async def _export(
    runtime: Any,
    dest: Path,
    tenant: UUID | None,
    *,
    signers: tuple[_Signer, ...] = (),
    keyset: Keyset | None = None,
    sealer: ArchiveSealer | None = None,
    policy: CryptoPolicy | None = None,
    blobs: bool = False,
) -> ExportReport:
    scope = (
        TenantScope(tenant_id=tenant)
        if tenant is not None
        else FullScope(quiesce=attested_report(), tenants=UNTENANTED)
    )
    async with runtime.scope():
        return await export_archive(
            runtime,
            dest,
            scope=scope,
            signers=signers,
            keyset=keyset,
            sealer=sealer,
            policy=policy,
            acknowledge_plaintext=True,
        )


async def _import(
    runtime: Any,
    src: Path,
    *,
    tenant: UUID | None = None,
    trust: ArchiveTrust | None = None,
    sealer: ArchiveSealer | None = None,
    policy: CryptoPolicy | None = None,
    bounds: ArchiveBounds | None = None,
) -> Any:
    async with runtime.scope():
        importer = ArchiveImporter(
            tenant=tenant,
            trust=trust,
            sealer=sealer,
            policy=policy,
            bounds=bounds if bounds is not None else ArchiveBounds(),
        )
        assert runtime.spec_registry is not None
        return await importer(runtime.get_context(), runtime.spec_registry, src)


def _archive_signers() -> tuple[tuple[_Signer, ...], Keyset]:
    signer = _Signer(ML65, 1)
    keyset = _keyset(_entry(signer))
    return (signer,), keyset


def _two_family() -> tuple[tuple[_Signer, _Signer], Keyset]:
    ml = _Signer(ML65, 2)
    ed = _Signer(ED, 3)
    keyset = _keyset(_entry(ml), _entry(ed, custody="hsm"), families=("ml-dsa", "ed25519"))
    return (ml, ed), keyset


def _manifest(archive: Path) -> SignedManifest:
    return SignedManifest.model_validate_json((archive / "manifest.json").read_text())


async def _resign(archive: Path, signers: tuple[_Signer, ...], keyset: Keyset) -> None:
    raw = (archive / "manifest.json").read_bytes()
    signatures = await sign_payload(
        list(signers), keyset=keyset, domain=MANIFEST_SIGNING_DOMAIN, payload=raw
    )
    (archive / "manifest.sig").write_bytes(serialize_signature_file(signatures))


def _edit_manifest(archive: Path, edit: Any) -> None:
    path = archive / "manifest.json"
    data = json.loads(path.read_text())
    edit(data)
    path.write_text(json.dumps(data, indent=2))


async def _edit_and_resign(
    archive: Path, edit: Any, signers: tuple[_Signer, ...], keyset: Keyset
) -> None:
    _edit_manifest(archive, edit)
    await _resign(archive, signers, keyset)


def _fresh(with_blobs: bool = False) -> Any:
    return mock_runtime(MockState(), with_blobs=with_blobs)


async def _assert_empty(runtime: Any, tenant: UUID | None, ids: list[UUID]) -> None:
    async with runtime.scope():
        with pytest.raises(CoreException, match="Documents not found"):
            await read_orders(runtime.get_context(), ids, tenant=tenant)


# ....................... #
# A1: round trip


@pytest.mark.asyncio
async def test_round_trip_ml_dsa_signer_is_verified_and_content_matches_format2(
    tmp_path: Path,
) -> None:
    tenant = uuid4()
    source = _fresh()
    seeded = await _seed(source, tenant, 2)
    signers, keyset = _archive_signers()

    signed = tmp_path / "signed"
    await _export(source, signed, tenant, signers=signers, keyset=keyset)
    assert _manifest(signed).format_version == "3"

    target = _fresh()
    report = await _import(target, signed, tenant=tenant, trust=ArchiveTrust(keyset=keyset))
    assert report.authenticity == "verified"
    assert report.export_id == _manifest(signed).export_id
    assert report.signed_by and report.signed_by[0].key_id == signers[0].key.key_id
    assert_orders_faithful(await _read(target, tenant, list(seeded)), seeded)

    plain = tmp_path / "plain"
    await _export(source, plain, tenant)
    assert Manifest.model_validate_json((plain / "manifest.json").read_text()).format_version == "2"

    from forze_kits.integrations.portability import compare_content

    signed_manifest = _manifest(signed)
    plain_manifest = Manifest.model_validate_json((plain / "manifest.json").read_text())
    assert compare_content(signed_manifest, plain_manifest).same_content


async def _read(runtime: Any, tenant: UUID | None, ids: list[UUID]) -> dict[UUID, OrderRead]:
    async with runtime.scope():
        return await read_orders(runtime.get_context(), ids, tenant=tenant)


@pytest.mark.asyncio
@pytest.mark.parametrize("sealed", [False, True], ids=["unsealed", "sealed"])
async def test_round_trip_two_family_policy(tmp_path: Path, sealed: bool) -> None:
    tenant = uuid4()
    source = _fresh()
    seeded = await _seed(source, tenant, 2)
    signers, keyset = _two_family()

    archive = tmp_path / "archive"
    sealer = _sealer() if sealed else None
    await _export(source, archive, tenant, signers=signers, keyset=keyset, sealer=sealer)

    target = _fresh()
    report = await _import(
        target,
        archive,
        tenant=tenant,
        trust=ArchiveTrust(keyset=keyset),
        sealer=_reader_sealer() if sealed else None,
    )
    assert report.authenticity == "verified"
    assert len(report.signed_by) == 2
    assert_orders_faithful(await _read(target, tenant, list(seeded)), seeded)


# ....................... #
# A2: format 2 stays default and unchanged


@pytest.mark.asyncio
async def test_without_signers_exporter_writes_format_2(tmp_path: Path) -> None:
    tenant = uuid4()
    source = _fresh()
    await _seed(source, tenant, 1)
    archive = tmp_path / "archive"
    await _export(source, archive, tenant)
    manifest = Manifest.model_validate_json((archive / "manifest.json").read_text())
    assert manifest.format_version == "2"
    assert not (archive / "manifest.sig").exists()
    assert not (archive / "blobs").exists()


# ....................... #
# A3: framing and manifest mutation


@pytest.mark.asyncio
async def test_signature_is_over_exact_manifest_bytes_under_v3_domain(tmp_path: Path) -> None:
    tenant = uuid4()
    source = _fresh()
    await _seed(source, tenant, 1)
    signers, keyset = _archive_signers()
    archive = tmp_path / "archive"
    await _export(source, archive, tenant, signers=signers, keyset=keyset)

    raw_manifest = (archive / "manifest.json").read_bytes()
    raw_sig = (archive / "manifest.sig").read_bytes()
    sigs = parse_signature_file(raw_sig, max_signatures=8)
    await SignatureVerifier(keyset=keyset).verify(
        domain=MANIFEST_SIGNING_DOMAIN, payload=raw_manifest, signatures=sigs
    )
    with pytest.raises(CoreException) as refused:
        await SignatureVerifier(keyset=keyset).verify(
            domain="forze.portability.manifest/v2", payload=raw_manifest, signatures=sigs
        )
    assert refused.value.code == "core.crypto.signature_invalid"


@pytest.mark.asyncio
async def test_one_changed_manifest_byte_is_refused_before_first_write(tmp_path: Path) -> None:
    tenant = uuid4()
    source = _fresh()
    seeded = await _seed(source, tenant, 2)
    signers, keyset = _archive_signers()
    archive = tmp_path / "archive"
    await _export(source, archive, tenant, signers=signers, keyset=keyset)

    raw = bytearray((archive / "manifest.json").read_bytes())
    raw[-2] ^= 1
    (archive / "manifest.json").write_bytes(bytes(raw))

    target = _fresh()
    with pytest.raises(CoreException) as refused:
        await _import(target, archive, tenant=tenant, trust=ArchiveTrust(keyset=keyset))
    assert refused.value.code == "core.crypto.signature_invalid"
    await _assert_empty(target, tenant, list(seeded))


# ....................... #
# A4: mutation suite


@pytest.mark.asyncio
async def test_mutation_suite_is_refused_before_first_write(tmp_path: Path) -> None:
    tenant = uuid4()
    source = _fresh(with_blobs=True)
    seeded = await _seed(source, tenant, 2, blobs=True)
    signers, keyset = _archive_signers()
    base = tmp_path / "base"
    await _export(source, base, tenant, signers=signers, keyset=keyset)

    def _copy(name: str) -> Path:
        import shutil

        dest = tmp_path / name
        shutil.copytree(base, dest)
        return dest

    # changed data file
    a = _copy("data")
    p = a / "documents" / "orders.jsonl.gz"
    p.write_bytes(p.read_bytes() + b"x")
    # changed index
    b = _copy("index")
    p = b / "blobs" / "attachments" / "index.jsonl.gz"
    p.write_bytes(p.read_bytes() + b"x")
    # changed spec shape
    c = _copy("spec")
    spec = next((c / "specs").iterdir())
    spec.write_bytes(spec.read_bytes() + b" ")
    # changed object list
    d = _copy("objlist")
    p = d / "blobs" / "attachments" / "objects.jsonl"
    p.write_bytes(p.read_bytes() + b" ")
    # changed blob
    e = _copy("blob")
    (blob,) = list((e / "blobs" / "attachments" / "objects").iterdir())
    blob.write_bytes(blob.read_bytes() + b"x")

    # changed size (re-signed)
    f = _copy("size")
    await _edit_and_resign(
        f,
        lambda m: m["files"][0].__setitem__("size", m["files"][0]["size"] + 1),
        signers,
        keyset,
    )
    # changed digest (re-signed)
    g = _copy("digest")
    await _edit_and_resign(
        g,
        lambda m: m["files"][0].__setitem__("digest", "sha384:" + "0" * 96),
        signers,
        keyset,
    )
    # changed path (re-signed)
    h = _copy("path")
    await _edit_and_resign(
        h,
        lambda m: m["files"][0].__setitem__("path", "documents/other.jsonl.gz"),
        signers,
        keyset,
    )
    # removed file entry (re-signed)
    i = _copy("removed")
    await _edit_and_resign(i, lambda m: m["files"].pop(0), signers, keyset)
    # added file entry (re-signed, sorted into place)
    j = _copy("added")
    await _edit_and_resign(
        j,
        lambda m: m["files"].append({**m["files"][0], "path": "documents/zzz.jsonl.gz"}),
        signers,
        keyset,
    )
    # reordered entries (re-signed)
    k = _copy("reordered")
    await _edit_and_resign(
        k,
        lambda m: m["files"].reverse(),
        signers,
        keyset,
    )

    for archive in (a, b, c, d, e, f, g, h, i, j, k):
        target = _fresh(with_blobs=True)
        with pytest.raises(CoreException) as refused:
            await _import(target, archive, tenant=tenant, trust=ArchiveTrust(keyset=keyset))
        assert refused.value.kind in (
            ExceptionKind.PRECONDITION,
            ExceptionKind.AUTHENTICATION,
            ExceptionKind.VALIDATION,
        )
        await _assert_empty(target, tenant, list(seeded))


@pytest.mark.asyncio
async def test_edited_scope_claim_to_another_tenant_is_refused(tmp_path: Path) -> None:
    tenant = uuid4()
    other = uuid4()
    source = _fresh()
    seeded = await _seed(source, tenant, 1)
    signers, keyset = _archive_signers()
    archive = tmp_path / "archive"
    await _export(source, archive, tenant, signers=signers, keyset=keyset)

    await _edit_and_resign(
        archive,
        lambda m: m["scope"].__setitem__("tenant_id", str(other)),
        signers,
        keyset,
    )

    target = _fresh()
    with pytest.raises(CoreException) as refused:
        await _import(target, archive, tenant=tenant, trust=ArchiveTrust(keyset=keyset))
    assert refused.value.kind is ExceptionKind.PRECONDITION
    await _assert_empty(target, tenant, list(seeded))


# ....................... #
# A5: stripping and downgrade


@pytest.mark.asyncio
async def test_deleted_signature_is_archive_signature_missing(tmp_path: Path) -> None:
    tenant = uuid4()
    source = _fresh()
    seeded = await _seed(source, tenant, 1)
    signers, keyset = _archive_signers()
    archive = tmp_path / "archive"
    await _export(source, archive, tenant, signers=signers, keyset=keyset)
    (archive / "manifest.sig").unlink()

    target = _fresh()
    with pytest.raises(CoreException) as refused:
        await _import(target, archive, tenant=tenant, trust=ArchiveTrust(keyset=keyset))
    assert refused.value.code == "archive_signature_missing"
    await _assert_empty(target, tenant, list(seeded))


@pytest.mark.asyncio
async def test_deleted_signature_on_sealed_format3_is_archive_signature_missing(
    tmp_path: Path,
) -> None:
    tenant = uuid4()
    source = _fresh()
    seeded = await _seed(source, tenant, 1)
    signers, keyset = _archive_signers()
    archive = tmp_path / "archive"
    await _export(source, archive, tenant, signers=signers, keyset=keyset, sealer=_sealer())
    (archive / "manifest.sig").unlink()

    target = _fresh()
    with pytest.raises(CoreException) as refused:
        await _import(target, archive, tenant=tenant, trust=ArchiveTrust(keyset=keyset))
    assert refused.value.code == "archive_signature_missing"
    await _assert_empty(target, tenant, list(seeded))

    verdict = await verify_archive(archive, ArchiveTrust(keyset=keyset))
    assert not verdict.ok
    assert any(f.code == "archive_signature_missing" for f in verdict.failures)


@pytest.mark.asyncio
async def test_rewritten_format2_refused_with_trust_and_legacy_with_flag(tmp_path: Path) -> None:
    tenant = uuid4()
    source = _fresh()
    seeded = await _seed(source, tenant, 1)
    plain = tmp_path / "plain"
    await _export(source, plain, tenant)
    keyset = _keyset(_entry(_Signer(ML65, 1)))

    target = _fresh()
    with pytest.raises(CoreException) as refused:
        await _import(target, plain, tenant=tenant, trust=ArchiveTrust(keyset=keyset))
    assert refused.value.code == "archive_unsigned_refused"
    await _assert_empty(target, tenant, list(seeded))

    target2 = _fresh()
    report = await _import(
        target2,
        plain,
        tenant=tenant,
        trust=ArchiveTrust(keyset=keyset, allow_legacy_unsigned=True),
    )
    assert report.authenticity == "legacy_unsigned"

    policy = CryptoPolicy(
        name="signed/1",
        requirements=(
            CryptoRequirement(
                id="signed_archives", purpose=CryptoPurpose.SIGNATURE, scope=CryptoScope.ARCHIVE
            ),
        ),
    )
    target3 = _fresh()
    with pytest.raises(CoreException) as refused3:
        await _import(
            target3,
            plain,
            tenant=tenant,
            trust=ArchiveTrust(keyset=keyset, allow_legacy_unsigned=True),
            policy=policy,
        )
    assert refused3.value.code == "core.crypto.policy_denied"
    await _assert_empty(target3, tenant, list(seeded))


@pytest.mark.asyncio
async def test_importer_archive_errors_carry_structured_check_and_path(tmp_path: Path) -> None:
    """RFC 0113 row 15: importer archive errors name check and path, never archive content."""

    tenant = uuid4()
    secret_marker = f"archive-content-{uuid4()}"
    source = _fresh()
    corpus = order_corpus(1)
    order_id, create = corpus[0]
    marked = [(order_id, create.model_copy(update={"label": secret_marker}))]
    async with source.scope():
        seeded = await seed_orders(source.get_context(), marked, tenant=tenant)

    signers, keyset = _archive_signers()
    archive = tmp_path / "signed"
    await _export(source, archive, tenant, signers=signers, keyset=keyset)
    (archive / "manifest.sig").unlink()

    target = _fresh()
    with pytest.raises(CoreException) as missing:
        await _import(target, archive, tenant=tenant, trust=ArchiveTrust(keyset=keyset))
    assert missing.value.code == "archive_signature_missing"
    assert missing.value.details == {"check": "authenticity", "path": "manifest.sig"}
    assert missing.value.summary == (
        "Format 3 manifest has no manifest.sig — the archive's signature is missing."
    )
    assert secret_marker not in missing.value.summary
    assert secret_marker not in str(missing.value.details)
    await _assert_empty(target, tenant, list(seeded))

    plain = tmp_path / "plain"
    await _export(source, plain, tenant)
    target2 = _fresh()
    with pytest.raises(CoreException) as unsigned:
        await _import(target2, plain, tenant=tenant, trust=ArchiveTrust(keyset=keyset))
    assert unsigned.value.code == "archive_unsigned_refused"
    assert unsigned.value.details == {"check": "authenticity", "path": "manifest.json"}
    assert unsigned.value.summary == (
        "Archive is unsigned (format 2); trust settings refuse it unless "
        "allow_legacy_unsigned=True."
    )
    assert secret_marker not in unsigned.value.summary
    assert secret_marker not in str(unsigned.value.details)
    await _assert_empty(target2, tenant, list(seeded))


@pytest.mark.asyncio
async def test_policy_requires_signed_export_and_trustless_import(tmp_path: Path) -> None:
    tenant = uuid4()
    source = _fresh()
    seeded = await _seed(source, tenant, 1)
    signers, keyset = _archive_signers()
    policy = CryptoPolicy(
        name="signed/1",
        requirements=(
            CryptoRequirement(
                id="signed_archives", purpose=CryptoPurpose.SIGNATURE, scope=CryptoScope.ARCHIVE
            ),
        ),
    )
    archive = tmp_path / "archive"
    with pytest.raises(CoreException) as refused:
        await _export(source, archive, tenant, policy=policy)
    assert refused.value.code == "core.crypto.policy_denied"
    assert not archive.exists()

    await _export(source, archive, tenant, signers=signers, keyset=keyset)
    target = _fresh()
    with pytest.raises(CoreException) as refused2:
        await _import(target, archive, tenant=tenant, trust=None, policy=policy)
    assert refused2.value.code == "core.crypto.policy_denied"
    await _assert_empty(target, tenant, list(seeded))


@pytest.mark.asyncio
async def test_outside_keyset_edited_policy_epoch_and_removed_signature_refused(
    tmp_path: Path,
) -> None:
    tenant = uuid4()
    source = _fresh()
    seeded = await _seed(source, tenant, 2)
    signers, keyset = _archive_signers()
    archive = tmp_path / "archive"
    await _export(source, archive, tenant, signers=signers, keyset=keyset)
    other = _Signer(ML65, 99)
    other_keyset = _keyset(_entry(other))

    target = _fresh()
    with pytest.raises(CoreException) as refused:
        await _import(target, archive, tenant=tenant, trust=ArchiveTrust(keyset=other_keyset))
    assert refused.value.code == "core.crypto.signature_invalid"
    await _assert_empty(target, tenant, list(seeded))

    # edited signature_policy after signing (not re-signed): signature invalid
    edited = tmp_path / "edited"
    import shutil

    shutil.copytree(archive, edited)
    _edit_manifest(edited, lambda m: m["signature_policy"].__setitem__("epoch", 5))
    target2 = _fresh()
    with pytest.raises(CoreException) as refused2:
        await _import(target2, edited, tenant=tenant, trust=ArchiveTrust(keyset=keyset))
    assert refused2.value.code == "core.crypto.signature_invalid"
    await _assert_empty(target2, tenant, list(seeded))

    # signed claim of an epoch above the keyset's
    above = tmp_path / "above"
    shutil.copytree(archive, above)
    await _edit_and_resign(
        above, lambda m: m["signature_policy"].__setitem__("epoch", 9), signers, keyset
    )
    target3 = _fresh()
    with pytest.raises(CoreException) as refused3:
        await _import(target3, above, tenant=tenant, trust=ArchiveTrust(keyset=keyset))
    assert refused3.value.kind is ExceptionKind.PRECONDITION
    await _assert_empty(target3, tenant, list(seeded))

    # two-family policy: remove one required signature
    two_signers, two_keyset = _two_family()
    two = tmp_path / "two"
    await _export(source, two, tenant, signers=two_signers, keyset=two_keyset)
    sigs = parse_signature_file((two / "manifest.sig").read_bytes(), max_signatures=8)
    (two / "manifest.sig").write_bytes(serialize_signature_file(sigs[:1]))
    target4 = _fresh()
    with pytest.raises(CoreException) as refused4:
        await _import(target4, two, tenant=tenant, trust=ArchiveTrust(keyset=two_keyset))
    assert refused4.value.code == "core.crypto.signature_invalid"
    await _assert_empty(target4, tenant, list(seeded))


# ....................... #
# A6: path rules


@pytest.mark.asyncio
async def test_path_rules_refuse_all_bad_shapes(tmp_path: Path) -> None:
    tenant = uuid4()
    source = _fresh()
    seeded = await _seed(source, tenant, 1)
    signers, keyset = _archive_signers()
    base = tmp_path / "base"
    await _export(source, base, tenant, signers=signers, keyset=keyset)

    import shutil

    def _copy(name: str) -> Path:
        dest = tmp_path / name
        shutil.copytree(base, dest)
        return dest

    # .., absolute, backslash, NUL (re-signed manifests)
    for index, bad in enumerate(
        [
            "documents/../x",
            "/documents/x",
            "documents\\orders.jsonl.gz",
            "documents/orders\x00.jsonl.gz",
        ]
    ):
        archive = _copy(f"path{index}")
        await _edit_and_resign(
            archive,
            lambda m, bad=bad: m["files"][0].__setitem__("path", bad),
            signers,
            keyset,
        )
        target = _fresh()
        with pytest.raises(CoreException):
            await _import(target, archive, tenant=tenant, trust=ArchiveTrust(keyset=keyset))
        await _assert_empty(target, tenant, list(seeded))

    # case-only duplicate
    archive = _copy("case")
    await _edit_and_resign(
        archive,
        lambda m: m["support_files"].append(
            {**m["support_files"][0], "path": m["support_files"][0]["path"].upper()}
        ),
        signers,
        keyset,
    )
    target = _fresh()
    with pytest.raises(CoreException):
        await _import(target, archive, tenant=tenant, trust=ArchiveTrust(keyset=keyset))
    await _assert_empty(target, tenant, list(seeded))

    # duplicate files entry
    archive = _copy("duplicate")
    await _edit_and_resign(
        archive, lambda m: m["files"].append(dict(m["files"][0])), signers, keyset
    )
    target = _fresh()
    with pytest.raises(CoreException):
        await _import(target, archive, tenant=tenant, trust=ArchiveTrust(keyset=keyset))
    await _assert_empty(target, tenant, list(seeded))

    # unlisted extra file
    archive = _copy("extra")
    (archive / "documents" / "extra.bin").write_bytes(b"extra")
    target = _fresh()
    with pytest.raises(CoreException):
        await _import(target, archive, tenant=tenant, trust=ArchiveTrust(keyset=keyset))
    await _assert_empty(target, tenant, list(seeded))

    if hasattr(os, "symlink") and os.name != "nt":
        # symlinked file
        archive = _copy("symfile")
        outside = tmp_path / "outside-orders"
        data = archive / "documents" / "orders.jsonl.gz"
        data.rename(outside)
        data.symlink_to(outside)
        target = _fresh()
        with pytest.raises(CoreException):
            await _import(target, archive, tenant=tenant, trust=ArchiveTrust(keyset=keyset))
        await _assert_empty(target, tenant, list(seeded))

        # symlinked directory component
        archive = _copy("symdir")
        outside_dir = tmp_path / "outside-docs"
        (archive / "documents").rename(outside_dir)
        (archive / "documents").symlink_to(outside_dir, target_is_directory=True)
        target = _fresh()
        with pytest.raises(CoreException):
            await _import(target, archive, tenant=tenant, trust=ArchiveTrust(keyset=keyset))
        await _assert_empty(target, tenant, list(seeded))


# ....................... #
# A7: verify-before-write ordering with counting KMS


@pytest.mark.asyncio
async def test_sealer_importer_refuses_unencrypted_format3(tmp_path: Path) -> None:
    tenant = uuid4()
    source = _fresh()
    seeded = await _seed(source, tenant, 1)
    signers, keyset = _archive_signers()
    archive = tmp_path / "archive"
    await _export(source, archive, tenant, signers=signers, keyset=keyset)

    kms = _CountingKMS()
    target = _fresh()
    with pytest.raises(CoreException) as refused:
        await _import(
            target,
            archive,
            tenant=tenant,
            trust=ArchiveTrust(keyset=keyset),
            sealer=_reader_sealer(kms),
        )
    assert refused.value.code == "archive_rejected"
    assert kms.calls == []
    await _assert_empty(target, tenant, list(seeded))


@pytest.mark.asyncio
async def test_suite_policy_refused_before_kms_and_changed_sealed_blob_before_unwrap(
    tmp_path: Path,
) -> None:
    tenant = uuid4()
    source = _fresh(with_blobs=True)
    seeded = await _seed(source, tenant, 1, blobs=True)
    signers, keyset = _archive_signers()
    archive = tmp_path / "archive"
    await _export(source, archive, tenant, signers=signers, keyset=keyset, sealer=_sealer())

    # suite outside policy refused before KMS is called
    policy = CryptoPolicy(
        name="no-aes/1",
        suites={"read": frozenset(), "issue": frozenset()},
    )
    kms = _CountingKMS()
    target = _fresh(with_blobs=True)
    with pytest.raises(CoreException) as refused:
        await _import(
            target,
            archive,
            tenant=tenant,
            trust=ArchiveTrust(keyset=keyset),
            sealer=_reader_sealer(kms),
            policy=policy,
        )
    assert refused.value.code == "core.crypto.policy_denied"
    assert kms.calls == []
    await _assert_empty(target, tenant, list(seeded))

    # changed sealed blob refused before unwrap
    import shutil

    tampered = tmp_path / "tampered"
    shutil.copytree(archive, tampered)
    (blob,) = list((tampered / "blobs" / "attachments" / "objects").iterdir())
    blob.write_bytes(blob.read_bytes() + b"x")
    kms2 = _CountingKMS()
    target2 = _fresh(with_blobs=True)
    with pytest.raises(CoreException) as refused2:
        await _import(
            target2,
            tampered,
            tenant=tenant,
            trust=ArchiveTrust(keyset=keyset),
            sealer=_reader_sealer(kms2),
        )
    assert refused2.value.code == "archive_rejected"
    assert kms2.calls == []
    await _assert_empty(target2, tenant, list(seeded))


@pytest.mark.asyncio
async def test_index_row_and_object_list_disagreement_refused_before_first_write(
    tmp_path: Path,
) -> None:
    tenant = uuid4()
    source = _fresh(with_blobs=True)
    seeded = await _seed(source, tenant, 1, blobs=True)
    signers, keyset = _archive_signers()
    base = tmp_path / "base"
    await _export(source, base, tenant, signers=signers, keyset=keyset)

    import gzip
    import hashlib
    import shutil

    def _edit_index(archive: Path, edit: Any) -> None:
        index = archive / "blobs" / "attachments" / "index.jsonl.gz"
        rows = [json.loads(line) for line in gzip.decompress(index.read_bytes()).splitlines()]
        edit(rows)
        index.write_bytes(
            gzip.compress(b"".join(json.dumps(row).encode() + b"\n" for row in rows), mtime=0)
        )

    # index row names an object outside the route's list (re-signed manifest with new size/digest)
    a = tmp_path / "outside"
    shutil.copytree(base, a)
    _edit_index(a, lambda rows: rows[0].__setitem__("sha256", "0" * 64))

    async def _update_index_entry(archive: Path) -> None:
        index = archive / "blobs" / "attachments" / "index.jsonl.gz"
        raw = index.read_bytes()

        def edit(m: Any) -> None:
            entry = next(i for i in m["files"] if i["path"] == "blobs/attachments/index.jsonl.gz")
            entry["size"] = len(raw)
            entry["digest"] = "sha384:" + hashlib.sha384(raw).hexdigest()

        await _edit_and_resign(archive, edit, signers, keyset)

    await _update_index_entry(a)
    target = _fresh(with_blobs=True)
    with pytest.raises(CoreException) as refused:
        await _import(target, a, tenant=tenant, trust=ArchiveTrust(keyset=keyset))
    assert refused.value.code == "archive_rejected"
    await _assert_empty(target, tenant, list(seeded))

    # listed object no index row names (remove the only row)
    b = tmp_path / "norow"
    shutil.copytree(base, b)
    _edit_index(b, lambda rows: rows.clear())
    await _update_index_entry(b)
    target2 = _fresh(with_blobs=True)
    with pytest.raises(CoreException) as refused2:
        await _import(target2, b, tenant=tenant, trust=ArchiveTrust(keyset=keyset))
    assert refused2.value.code == "archive_rejected"
    await _assert_empty(target2, tenant, list(seeded))


# ....................... #
# A8: trust, report, epochs, revocations, recovery keys


def test_archive_trust_pin_construction_rules() -> None:
    signer = _Signer(ML65, 1)
    current = _keyset(_entry(signer), epoch=3)
    older = _keyset(_entry(signer), epoch=1)
    other_domain = _keyset(_entry(signer), trust_domain="audit", epoch=1)
    future = _keyset(_entry(signer), epoch=9)

    ArchiveTrust(keyset=current, pinned=older)
    with pytest.raises(CoreException) as cross:
        ArchiveTrust(keyset=current, pinned=other_domain)
    assert cross.value.kind is ExceptionKind.CONFIGURATION
    with pytest.raises(CoreException) as above:
        ArchiveTrust(keyset=current, pinned=future)
    assert above.value.kind is ExceptionKind.CONFIGURATION


@pytest.mark.asyncio
async def test_verify_only_revoked_pinned_and_recovery_keys(tmp_path: Path) -> None:
    tenant = uuid4()
    source = _fresh()
    seeded = await _seed(source, tenant, 2)
    signer = _Signer(ML65, 1)
    epoch1 = _keyset(_entry(signer, status="active"), epoch=1)
    archive = tmp_path / "archive"
    await _export(source, archive, tenant, signers=(signer,), keyset=epoch1)

    # after rotation the key is verify_only: verifies under current keyset
    epoch3_verify_only = _keyset(_entry(signer, status="verify_only"), epoch=3)
    target = _fresh()
    report = await _import(
        target, archive, tenant=tenant, trust=ArchiveTrust(keyset=epoch3_verify_only)
    )
    assert report.authenticity == "verified"

    # revoked in current keyset, even under a pinned older keyset listing it active
    epoch3_revoked = _keyset(_entry(signer, status="revoked"), epoch=3)
    target2 = _fresh()
    with pytest.raises(CoreException) as refused:
        await _import(
            target2,
            archive,
            tenant=tenant,
            trust=ArchiveTrust(keyset=epoch3_revoked, pinned=epoch1),
        )
    assert refused.value.code == "core.crypto.signature_invalid"
    await _assert_empty(target2, tenant, list(seeded))

    # an archive that needs epoch 1's two-family policy verifies only with the pinned epoch-1 keyset
    two_signer, two_keyset = _two_family()
    two_archive = tmp_path / "two"
    await _export(source, two_archive, tenant, signers=two_signer, keyset=two_keyset)
    one_family_current = _keyset(
        _entry(two_signer[0], status="verify_only"), families=("ml-dsa",), epoch=3
    )
    target3 = _fresh()
    with pytest.raises(CoreException):
        await _import(
            target3, two_archive, tenant=tenant, trust=ArchiveTrust(keyset=one_family_current)
        )
    target3b = _fresh()
    report3b = await _import(
        target3b,
        two_archive,
        tenant=tenant,
        trust=ArchiveTrust(keyset=one_family_current, pinned=two_keyset),
    )
    assert report3b.authenticity == "verified"

    # recovery keyset verifies only when the importer is given it
    recovery = _Signer(ML65, 77)
    recovery_keyset = _keyset(_entry(recovery), epoch=3)
    rec_archive = tmp_path / "recovery"
    await _export(source, rec_archive, tenant, signers=(recovery,), keyset=recovery_keyset)
    target4 = _fresh()
    with pytest.raises(CoreException):
        await _import(
            target4, rec_archive, tenant=tenant, trust=ArchiveTrust(keyset=epoch3_verify_only)
        )
    target5 = _fresh()
    report5 = await _import(
        target5, rec_archive, tenant=tenant, trust=ArchiveTrust(keyset=recovery_keyset)
    )
    assert report5.authenticity == "verified"


@pytest.mark.asyncio
async def test_max_age_and_future_created_at_refused(tmp_path: Path) -> None:
    tenant = uuid4()
    source = _fresh()
    seeded = await _seed(source, tenant, 1)
    signers, keyset = _archive_signers()
    archive = tmp_path / "archive"
    await _export(source, archive, tenant, signers=signers, keyset=keyset)

    old = tmp_path / "old"
    import shutil

    shutil.copytree(archive, old)
    past = (datetime.now(UTC) - timedelta(days=10)).isoformat()
    await _edit_and_resign(old, lambda m: m.__setitem__("created_at", past), signers, keyset)
    target = _fresh()
    with pytest.raises(CoreException) as refused:
        await _import(
            target,
            old,
            tenant=tenant,
            trust=ArchiveTrust(keyset=keyset, max_age=timedelta(days=1)),
        )
    assert refused.value.code == "archive_rejected"
    await _assert_empty(target, tenant, list(seeded))

    future = tmp_path / "future"
    shutil.copytree(archive, future)
    ahead = (datetime.now(UTC) + timedelta(days=1)).isoformat()
    await _edit_and_resign(future, lambda m: m.__setitem__("created_at", ahead), signers, keyset)
    target2 = _fresh()
    with pytest.raises(CoreException) as refused2:
        await _import(target2, future, tenant=tenant, trust=ArchiveTrust(keyset=keyset))
    assert refused2.value.code == "archive_rejected"
    await _assert_empty(target2, tenant, list(seeded))


# ....................... #
# A9: offline verification


@pytest.mark.asyncio
async def test_verify_archive_offline_unknowns_and_no_kms_or_network(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    tenant = uuid4()
    source = _fresh(with_blobs=True)
    await _seed(source, tenant, 1, blobs=True)
    signers, keyset = _archive_signers()
    trust = ArchiveTrust(keyset=keyset)

    sealed3 = tmp_path / "sealed3"
    await _export(source, sealed3, tenant, signers=signers, keyset=keyset, sealer=_sealer())
    sealed2 = tmp_path / "sealed2"
    await _export(source, sealed2, tenant, sealer=_sealer())
    unsealed = tmp_path / "unsealed"
    await _export(source, unsealed, tenant, signers=signers, keyset=keyset)

    # no KMS or network calls: make both explode
    async def _boom(*args: Any, **kwargs: Any) -> Any:
        raise AssertionError("KMS/network must not be called offline")

    monkeypatch.setattr(MockKeyManagement, "unwrap_data_key", _boom)
    monkeypatch.setattr(MockKeyManagement, "generate_data_key", _boom)
    import socket

    def _no_socket(*args: Any, **kwargs: Any) -> Any:
        raise AssertionError("network must not be called offline")

    monkeypatch.setattr(socket, "socket", _no_socket)

    verdict = await verify_archive(sealed3, trust)
    assert verdict.ok, verdict.failures
    assert verdict.authenticity == "verified"
    assert verdict.target_match == "unknown"
    assert verdict.index_check == "unknown"
    assert verdict.blob_completeness == "pass"
    assert verdict.blob_count == 1
    assert verdict.export_id == _manifest(sealed3).export_id
    assert verdict.scope is not None

    # unsealed format 3: index check passes
    verdict2 = await verify_archive(unsealed, trust)
    assert verdict2.ok, verdict2.failures
    assert verdict2.index_check == "pass"
    assert verdict2.blob_completeness == "pass"

    # sealed format 2 under allow_legacy_unsigned: blob completeness unknown
    verdict3 = await verify_archive(
        sealed2, ArchiveTrust(keyset=keyset, allow_legacy_unsigned=True)
    )
    assert verdict3.ok, verdict3.failures
    assert verdict3.authenticity == "legacy_unsigned"
    assert verdict3.index_check == "unknown"
    assert verdict3.blob_completeness == "unknown"
    assert verdict3.target_match == "unknown"


@pytest.mark.asyncio
async def test_verify_archive_fails_on_tamper_and_unsigned_refusal(tmp_path: Path) -> None:
    tenant = uuid4()
    source = _fresh()
    await _seed(source, tenant, 1)
    signers, keyset = _archive_signers()
    trust = ArchiveTrust(keyset=keyset)
    archive = tmp_path / "archive"
    await _export(source, archive, tenant, signers=signers, keyset=keyset)

    (archive / "documents" / "orders.jsonl.gz").write_bytes(b"tampered")
    verdict = await verify_archive(archive, trust)
    assert not verdict.ok
    assert verdict.failures

    plain = tmp_path / "plain"
    await _export(source, plain, tenant)
    refused = await verify_archive(plain, trust)
    assert not refused.ok
    assert any(f.code == "archive_unsigned_refused" for f in refused.failures)


# ....................... #
# A10: bounds and fuzz


@pytest.mark.asyncio
async def test_bounds_refuse_oversized_manifest_signature_and_overcount(tmp_path: Path) -> None:
    tenant = uuid4()
    source = _fresh()
    await _seed(source, tenant, 1)
    signers, keyset = _archive_signers()
    archive = tmp_path / "archive"
    await _export(source, archive, tenant, signers=signers, keyset=keyset)
    trust = ArchiveTrust(keyset=keyset)

    target = _fresh()
    with pytest.raises(CoreException) as big_manifest:
        await _import(
            target,
            archive,
            tenant=tenant,
            trust=trust,
            bounds=ArchiveBounds(max_manifest_bytes=10),
        )
    assert big_manifest.value.code == "archive_rejected"

    target2 = _fresh()
    with pytest.raises(CoreException) as big_sig:
        await _import(
            target2,
            archive,
            tenant=tenant,
            trust=trust,
            bounds=ArchiveBounds(max_signature_bytes=10),
        )
    assert big_sig.value.code == "archive_rejected"

    target3 = _fresh()
    with pytest.raises(CoreException) as overcount:
        await _import(
            target3,
            archive,
            tenant=tenant,
            trust=trust,
            bounds=ArchiveBounds(max_files=1),
        )
    assert overcount.value.code == "archive_rejected"


@pytest.mark.asyncio
async def test_duplicate_members_unknown_fields_and_malformed_base64_refused(
    tmp_path: Path,
) -> None:
    tenant = uuid4()
    source = _fresh()
    await _seed(source, tenant, 1)
    signers, keyset = _archive_signers()
    trust = ArchiveTrust(keyset=keyset)
    base = tmp_path / "base"
    await _export(source, base, tenant, signers=signers, keyset=keyset)

    import shutil

    # duplicate JSON member, re-signed raw
    dup = tmp_path / "dup"
    shutil.copytree(base, dup)
    raw = (dup / "manifest.json").read_bytes()
    raw_dup = raw.replace(
        b'{\n  "format_version": "3",', b'{\n  "format_version": "3",\n  "format_version": "3",', 1
    )
    (dup / "manifest.json").write_bytes(raw_dup)
    await _resign(dup, signers, keyset)
    target = _fresh()
    with pytest.raises(CoreException) as refused:
        await _import(target, dup, tenant=tenant, trust=trust)
    assert refused.value.code == "archive_rejected"

    # unknown fields at every level (re-signed)
    def _add_unknown(path: list[Any]) -> Any:
        def edit(m: Any) -> None:
            node: Any = m
            for key in path:
                node = node[key]
            node["unexpected"] = 1

        return edit

    for name, edit in [
        ("top", _add_unknown([])),
        ("files0", _add_unknown(["files", 0])),
        ("scope", _add_unknown(["scope"])),
        ("support0", _add_unknown(["support_files", 0])),
        ("policy", _add_unknown(["signature_policy"])),
    ]:
        archive = tmp_path / name
        shutil.copytree(base, archive)
        await _edit_and_resign(archive, edit, signers, keyset)
        target_i = _fresh()
        with pytest.raises(CoreException) as refused_i:
            await _import(target_i, archive, tenant=tenant, trust=trust)
        assert refused_i.value.code == "archive_rejected"

    # unknown field at the encryption level (sealed signed archive, re-signed)
    sealed_base = tmp_path / "sealed_base"
    await _export(source, sealed_base, tenant, signers=signers, keyset=keyset, sealer=_sealer())
    enc_unknown = tmp_path / "enc_unknown"
    shutil.copytree(sealed_base, enc_unknown)
    await _edit_and_resign(
        enc_unknown,
        lambda m: m["encryption"].__setitem__("unexpected", 1),
        signers,
        keyset,
    )
    target_e = _fresh()
    with pytest.raises(CoreException) as refused_e:
        await _import(
            target_e,
            enc_unknown,
            tenant=tenant,
            trust=trust,
            sealer=_reader_sealer(),
        )
    assert refused_e.value.code == "archive_rejected"

    # malformed base64 in manifest.sig
    bad_b64 = tmp_path / "badb64"
    shutil.copytree(base, bad_b64)
    sig_path = bad_b64 / "manifest.sig"
    sig_doc = json.loads(sig_path.read_text())
    sig_doc["signatures"][0]["value"] = "***not-base64***"
    sig_path.write_text(json.dumps(sig_doc))
    target_b = _fresh()
    with pytest.raises(CoreException) as refused_b:
        await _import(target_b, bad_b64, tenant=tenant, trust=trust)
    assert refused_b.value.code == "archive_rejected"


# ....................... #
# Trusted external keyset file


@pytest.mark.asyncio
async def test_keyset_from_a_file_written_out_of_band_verifies(tmp_path: Path) -> None:
    tenant = uuid4()
    source = _fresh()
    await _seed(source, tenant, 1)
    signers, keyset = _archive_signers()
    archive = tmp_path / "archive"
    await _export(source, archive, tenant, signers=signers, keyset=keyset)

    # The verifier's keyset is provisioned from a separate file, never from the archive.
    keyset_file = tmp_path / "provisioned.json"
    keyset_file.write_text(
        json.dumps(
            {
                "trust_domain": keyset.trust_domain,
                "epoch": keyset.epoch,
                "public_key": base64.b64encode(signers[0].public_key).decode(),
            }
        )
    )
    loaded = json.loads(keyset_file.read_text())
    provisioned = VerificationKey(
        key=KeyIdentity(
            provider="local",
            key_id=local_key_id(ML65, base64.b64decode(loaded["public_key"])),
            version="v1",
            algorithm="ml-dsa-65",
            purpose=CryptoPurpose.SIGNATURE,
            scope=None,
        ),
        suite=ML65,
        public_key=base64.b64decode(loaded["public_key"]),
    )
    file_keyset = _keyset(_entry(signers[0]))
    file_keyset = Keyset(
        trust_domain=loaded["trust_domain"],
        policy=file_keyset.policy,
        entries=(KeysetEntry(key=provisioned, status="active", custody="software"),),
        epoch=loaded["epoch"],
    )

    target = _fresh()
    report = await _import(target, archive, tenant=tenant, trust=ArchiveTrust(keyset=file_keyset))
    assert report.authenticity == "verified"

    other_domain = Keyset(
        trust_domain="other",
        policy=file_keyset.policy,
        entries=file_keyset.entries,
        epoch=0,
    )
    target2 = _fresh()
    with pytest.raises(CoreException):
        await _import(target2, archive, tenant=tenant, trust=ArchiveTrust(keyset=other_domain))


@pytest.mark.asyncio
async def test_a_file_swapped_after_verification_aborts_before_write(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A file changed after all pre-write checks (step 7) is hashed again at use and refused."""

    import forze_kits.integrations.portability.import_ as import_module

    tenant = uuid4()
    source = _fresh()
    seeded = await _seed(source, tenant, 1)
    signers, keyset = _archive_signers()
    archive = tmp_path / "archive"
    await _export(source, archive, tenant, signers=signers, keyset=keyset)

    original = import_module._check_v3_indexes

    async def _swap_after_checks(*args: Any, **kwargs: Any) -> None:
        await original(*args, **kwargs)
        data_file = archive / "documents" / "orders.jsonl.gz"
        data_file.write_bytes(data_file.read_bytes() + b"swapped")

    monkeypatch.setattr(import_module, "_check_v3_indexes", _swap_after_checks)
    target = _fresh()
    with pytest.raises(CoreException) as refused:
        await _import(target, archive, tenant=tenant, trust=ArchiveTrust(keyset=keyset))
    assert refused.value.code == "archive_rejected"
    await _assert_empty(target, tenant, list(seeded))


@pytest.mark.asyncio
async def test_verify_archive_sealed_blob_failure_marks_blob_completeness_fail(
    tmp_path: Path,
) -> None:
    tenant = uuid4()
    source = _fresh(with_blobs=True)
    await _seed(source, tenant, 1, blobs=True)
    signers, keyset = _archive_signers()
    archive = tmp_path / "archive"
    await _export(source, archive, tenant, signers=signers, keyset=keyset, sealer=_sealer())

    (blob,) = list((archive / "blobs" / "attachments" / "objects").iterdir())
    blob.write_bytes(blob.read_bytes() + b"x")

    verdict = await verify_archive(archive, ArchiveTrust(keyset=keyset))
    assert not verdict.ok
    assert verdict.blob_completeness == "fail"


@pytest.mark.asyncio
async def test_verify_archive_counts_tenant_section_v2_blobs(tmp_path: Path) -> None:
    tenant = uuid4()
    source = _fresh(with_blobs=True)
    async with source.scope():
        ctx = source.get_context()
        with ctx.inv_ctx.bind_identity(tenant=TenantIdentity(tenant_id=tenant)):
            await seed_attachments(ctx, [(b"tenant blob", {"kind": "invoice"})])

    keyset = _keyset(_entry(_Signer(ML65, 1)))
    scope = FullScope(quiesce=attested_report(tenants=(tenant,)), tenants=(tenant,))

    unsealed = tmp_path / "unsealed"
    async with source.scope():
        await export_archive(source, unsealed, scope=scope, acknowledge_plaintext=True)
    verdict = await verify_archive(
        unsealed, ArchiveTrust(keyset=keyset, allow_legacy_unsigned=True)
    )
    assert verdict.ok, verdict.failures
    assert verdict.blob_count == 1

    sealed = tmp_path / "sealed"
    async with source.scope():
        await export_archive(
            source, sealed, scope=scope, sealer=_sealer(), acknowledge_plaintext=True
        )
    verdict2 = await verify_archive(sealed, ArchiveTrust(keyset=keyset, allow_legacy_unsigned=True))
    assert verdict2.ok, verdict2.failures
    assert verdict2.blob_count == 1


@pytest.mark.asyncio
async def test_verify_archive_refuses_unknown_unsigned_format_version(tmp_path: Path) -> None:
    tenant = uuid4()
    source = _fresh()
    await _seed(source, tenant, 1)
    keyset = _keyset(_entry(_Signer(ML65, 1)))
    trust = ArchiveTrust(keyset=keyset, allow_legacy_unsigned=True)

    for version in ("1", "unknown"):
        archive = tmp_path / f"v-{version}"
        async with source.scope():
            await export_archive(
                source, archive, scope=TenantScope(tenant_id=tenant), acknowledge_plaintext=True
            )
        path = archive / "manifest.json"
        data = json.loads(path.read_text())
        data["format_version"] = version
        path.write_text(json.dumps(data, indent=2))

        verdict = await verify_archive(archive, trust)
        assert not verdict.ok, verdict
        assert any(f.check == "format_version" for f in verdict.failures)


@pytest.mark.asyncio
async def test_signed_format3_extra_manifest_data_entry_refused_before_write(
    tmp_path: Path,
) -> None:
    tenant = uuid4()
    source = _fresh()
    seeded = await _seed(source, tenant, 1)
    signers, keyset = _archive_signers()
    archive = tmp_path / "archive"
    await _export(source, archive, tenant, signers=signers, keyset=keyset)

    extra_rel = "documents/zzz.jsonl.gz"
    (archive / extra_rel).write_bytes((archive / "documents" / "orders.jsonl.gz").read_bytes())

    def add_extra(manifest: dict[str, Any]) -> None:
        extra = dict(manifest["files"][0])
        extra["path"] = extra_rel
        manifest["files"].append(extra)

    await _edit_and_resign(archive, add_extra, signers, keyset)

    target = _fresh()
    with pytest.raises(CoreException) as refused:
        await _import(target, archive, tenant=tenant, trust=ArchiveTrust(keyset=keyset))
    assert refused.value.code == "archive_rejected"
    await _assert_empty(target, tenant, list(seeded))


# ----------------------- #
# Round 4 review fixes


async def _assert_no_blobs(runtime: Any) -> None:
    async with runtime.scope():
        page = await runtime.get_context().storage.query(ATTACHMENTS).list(100, 0, missing_ok=True)
        assert page.objects == []


def _rewrite_index(archive: Path, rows: list[dict[str, Any]]) -> bytes:
    index = archive / "blobs" / "attachments" / "index.jsonl.gz"
    index.write_bytes(
        gzip.compress(b"".join(json.dumps(row).encode() + b"\n" for row in rows), mtime=0)
    )
    return index.read_bytes()


def _update_index_manifest(
    manifest: dict[str, Any],
    *,
    index_bytes: bytes,
    rows: int,
    object_list_bytes: bytes | None = None,
) -> None:
    entry = next(
        item for item in manifest["files"] if item["path"] == "blobs/attachments/index.jsonl.gz"
    )
    entry["sha256"] = hashlib.sha256(index_bytes).hexdigest()
    entry["rows"] = rows
    if "size" in entry:
        entry["size"] = len(index_bytes)
    if "digest" in entry:
        entry["digest"] = "sha384:" + hashlib.sha384(index_bytes).hexdigest()

    if object_list_bytes is not None:
        for support in manifest["support_files"]:
            if support["path"].endswith("objects.jsonl"):
                support["size"] = len(object_list_bytes)
                support["digest"] = "sha384:" + hashlib.sha384(object_list_bytes).hexdigest()


@pytest.mark.asyncio
async def test_v3_index_preflight_requires_key_before_write(tmp_path: Path) -> None:
    source = _fresh(with_blobs=True)
    async with source.scope():
        await seed_attachments(
            source.get_context(), [(b"blob one", {"k": "1"}), (b"blob two", {"k": "2"})]
        )
    signers, keyset = _archive_signers()
    archive = tmp_path / "archive"
    await _export(source, archive, None, signers=signers, keyset=keyset)

    index = archive / "blobs" / "attachments" / "index.jsonl.gz"
    rows = [json.loads(line) for line in gzip.decompress(index.read_bytes()).splitlines()]
    assert len(rows) == 2
    rows[1].pop("key")
    raw = _rewrite_index(archive, rows)
    await _edit_and_resign(
        archive,
        lambda m: _update_index_manifest(m, index_bytes=raw, rows=len(rows)),
        signers,
        keyset,
    )

    target = _fresh(with_blobs=True)
    with pytest.raises(CoreException) as refused:
        await _import(target, archive, trust=ArchiveTrust(keyset=keyset))
    assert refused.value.code == "archive_rejected"
    await _assert_no_blobs(target)


@pytest.mark.asyncio
async def test_legacy_format2_import_policy_denies_encryption_suite_before_unwrap(
    tmp_path: Path,
) -> None:
    tenant = uuid4()
    source = _fresh()
    seeded = await _seed(source, tenant, 1)
    archive = tmp_path / "archive"
    await _export(source, archive, tenant, sealer=_sealer())

    policy = CryptoPolicy(name="no-aes/1", suites={"read": frozenset(), "issue": frozenset()})
    kms = _CountingKMS()
    target = _fresh()
    with pytest.raises(CoreException) as refused:
        await _import(
            target,
            archive,
            tenant=tenant,
            sealer=_reader_sealer(kms),
            policy=policy,
        )
    assert refused.value.code == "core.crypto.policy_denied"
    assert kms.calls == []
    await _assert_empty(target, tenant, list(seeded))


@pytest.mark.asyncio
async def test_verify_archive_sealed_format3_missing_object_list_fails_completeness(
    tmp_path: Path,
) -> None:
    tenant = uuid4()
    source = _fresh(with_blobs=True)
    await _seed(source, tenant, 1, blobs=True)
    signers, keyset = _archive_signers()
    archive = tmp_path / "archive"
    await _export(source, archive, tenant, signers=signers, keyset=keyset, sealer=_sealer())

    objects_dir = archive / "blobs" / "attachments" / "objects"
    for blob in objects_dir.iterdir():
        blob.unlink()
    (archive / "blobs" / "attachments" / "objects.jsonl").unlink()

    def drop_object_list(manifest: dict[str, Any]) -> None:
        manifest["support_files"] = [
            support
            for support in manifest["support_files"]
            if not support["path"].endswith("objects.jsonl")
        ]

    await _edit_and_resign(archive, drop_object_list, signers, keyset)

    verdict = await verify_archive(archive, ArchiveTrust(keyset=keyset))
    assert not verdict.ok
    assert verdict.blob_completeness == "fail"
    assert any(failure.check == "index" for failure in verdict.failures)


@pytest.mark.asyncio
async def test_strict_validation_summary_does_not_echo_values(tmp_path: Path) -> None:
    tenant = uuid4()
    source = _fresh()
    await _seed(source, tenant, 1)
    signers, keyset = _archive_signers()
    archive = tmp_path / "archive"
    await _export(source, archive, tenant, signers=signers, keyset=keyset)

    sentinel = "LEAK-SENTINEL-424242"
    await _edit_and_resign(
        archive,
        lambda m: m["files"][0].__setitem__("size", sentinel),
        signers,
        keyset,
    )

    target = _fresh()
    with pytest.raises(CoreException) as refused:
        await _import(target, archive, tenant=tenant, trust=ArchiveTrust(keyset=keyset))
    assert refused.value.code == "archive_rejected"
    assert sentinel not in refused.value.summary
    assert sentinel not in str(refused.value)

    verdict = await verify_archive(archive, ArchiveTrust(keyset=keyset))
    assert not verdict.ok
    assert all(sentinel not in failure.summary for failure in verdict.failures)


@pytest.mark.asyncio
async def test_format2_export_clears_stale_signature_on_signed_destination(
    tmp_path: Path,
) -> None:
    source = _fresh(with_blobs=True)
    await _seed(source, None, 1, blobs=True)
    signers, keyset = _archive_signers()
    archive = tmp_path / "archive"

    await _export(source, archive, None, signers=signers, keyset=keyset)
    assert (archive / "manifest.sig").exists()
    await _export(source, archive, None)

    assert not (archive / "manifest.sig").exists()
    assert not (archive / "blobs" / "attachments" / "objects.jsonl").exists()

    target = _fresh(with_blobs=True)
    report = await _import(
        target,
        archive,
        trust=ArchiveTrust(keyset=keyset, allow_legacy_unsigned=True),
    )
    assert report.authenticity == "legacy_unsigned"
    assert report.total_blobs == 1


@pytest.mark.asyncio
async def test_signed_export_rejects_incomplete_signature_set_policy(tmp_path: Path) -> None:
    tenant = uuid4()
    source = _fresh()
    await _seed(source, tenant, 1)
    signers, keyset = _two_family()
    archive = tmp_path / "archive"

    with pytest.raises(CoreException):
        await _export(source, archive, tenant, signers=signers[:1], keyset=keyset)
    assert not (archive / "manifest.json").exists()


@pytest.mark.asyncio
async def test_signed_export_creates_root_0700_under_permissive_umask(tmp_path: Path) -> None:
    tenant = uuid4()
    source = _fresh()
    await _seed(source, tenant, 1)
    signers, keyset = _archive_signers()
    archive = tmp_path / "archive"

    old = os.umask(0o002)
    try:
        await _export(source, archive, tenant, signers=signers, keyset=keyset)
    finally:
        os.umask(old)

    assert stat.S_IMODE(archive.stat().st_mode) & 0o022 == 0


@pytest.mark.asyncio
async def test_signed_sealed_rerun_same_destination_cleans_stale_blobs(tmp_path: Path) -> None:
    tenant = uuid4()
    source = _fresh(with_blobs=True)
    await _seed(source, tenant, 1, blobs=True)
    signers, keyset = _archive_signers()
    archive = tmp_path / "archive"

    await _export(source, archive, tenant, signers=signers, keyset=keyset, sealer=_sealer())
    await _export(source, archive, tenant, signers=signers, keyset=keyset, sealer=_sealer())

    verdict = await verify_archive(archive, ArchiveTrust(keyset=keyset))
    assert verdict.ok, verdict.failures
    assert verdict.blob_completeness == "pass"


@pytest.mark.asyncio
async def test_object_list_size_bound_checked_before_hashing(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import forze_kits.integrations.portability.import_ as import_module

    tenant = uuid4()
    source = _fresh(with_blobs=True)
    await _seed(source, tenant, 1, blobs=True)
    signers, keyset = _archive_signers()
    archive = tmp_path / "archive"
    await _export(source, archive, tenant, signers=signers, keyset=keyset)

    calls: list[str] = []
    original = import_module.verify_strict_file

    def spy(src: Path, relative: str, **kwargs: Any) -> None:
        calls.append(relative)
        original(src, relative, **kwargs)

    monkeypatch.setattr(import_module, "verify_strict_file", spy)

    target = _fresh(with_blobs=True)
    with pytest.raises(CoreException) as refused:
        await _import(
            target,
            archive,
            tenant=tenant,
            trust=ArchiveTrust(keyset=keyset),
            bounds=ArchiveBounds(max_object_list_bytes=10),
        )
    assert refused.value.code == "archive_rejected"
    assert "blobs/attachments/objects.jsonl" not in calls


@pytest.mark.asyncio
async def test_v3_preflight_rejects_blob_name_not_matching_bytes(tmp_path: Path) -> None:
    tenant = uuid4()
    source = _fresh(with_blobs=True)
    await _seed(source, tenant, 1, blobs=True)
    signers, keyset = _archive_signers()
    archive = tmp_path / "archive"
    await _export(source, archive, tenant, signers=signers, keyset=keyset)

    objects_dir = archive / "blobs" / "attachments" / "objects"
    (blob,) = list(objects_dir.iterdir())
    old_name = blob.name
    fake_name = "0" * 64
    blob.rename(objects_dir / fake_name)

    object_list = archive / "blobs" / "attachments" / "objects.jsonl"
    object_list.write_text(object_list.read_text().replace(old_name, fake_name))
    raw_list = object_list.read_bytes()

    index = archive / "blobs" / "attachments" / "index.jsonl.gz"
    rows = [json.loads(line) for line in gzip.decompress(index.read_bytes()).splitlines()]
    for row in rows:
        if row["sha256"] == old_name:
            row["sha256"] = fake_name
    raw_index = _rewrite_index(archive, rows)

    await _edit_and_resign(
        archive,
        lambda m: _update_index_manifest(
            m, index_bytes=raw_index, rows=len(rows), object_list_bytes=raw_list
        ),
        signers,
        keyset,
    )

    target = _fresh(with_blobs=True)
    with pytest.raises(CoreException) as refused:
        await _import(target, archive, tenant=tenant, trust=ArchiveTrust(keyset=keyset))
    assert refused.value.code == "archive_rejected"
    await _assert_no_blobs(target)


@pytest.mark.asyncio
async def test_oversized_decompressed_index_row_rejected_before_decode(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import forze_kits.integrations.portability.format as format_module

    tenant = uuid4()
    source = _fresh(with_blobs=True)
    await _seed(source, tenant, 1, blobs=True)
    signers, keyset = _archive_signers()
    archive = tmp_path / "archive"
    await _export(source, archive, tenant, signers=signers, keyset=keyset)

    index = archive / "blobs" / "attachments" / "index.jsonl.gz"
    rows = [json.loads(line) for line in gzip.decompress(index.read_bytes()).splitlines()]
    rows[0]["key"] = "k" * 5000
    raw = _rewrite_index(archive, rows)
    await _edit_and_resign(
        archive,
        lambda m: _update_index_manifest(m, index_bytes=raw, rows=len(rows)),
        signers,
        keyset,
    )

    decoded: list[int] = []
    original_loads = format_module.orjson.loads

    def spy(line: Any) -> Any:
        decoded.append(len(line))
        return original_loads(line)

    monkeypatch.setattr(format_module.orjson, "loads", spy)

    target = _fresh(with_blobs=True)
    with pytest.raises(CoreException) as refused:
        await _import(
            target,
            archive,
            tenant=tenant,
            trust=ArchiveTrust(keyset=keyset),
            bounds=ArchiveBounds(max_index_row_bytes=1024),
        )
    assert refused.value.code == "archive_rejected"
    assert decoded == []


@pytest.mark.asyncio
async def test_verify_archive_v2_blob_count_is_stored_objects_on_unsealed_path(
    tmp_path: Path,
) -> None:
    source = _fresh(with_blobs=True)
    await _seed(source, None, 1, blobs=True)
    archive = tmp_path / "archive"
    await _export(source, archive, None)

    index = archive / "blobs" / "attachments" / "index.jsonl.gz"
    rows = [json.loads(line) for line in gzip.decompress(index.read_bytes()).splitlines()]
    rows.append({**rows[0], "key": "copy-key"})
    raw = _rewrite_index(archive, rows)

    manifest_path = archive / "manifest.json"
    manifest = json.loads(manifest_path.read_text())
    _update_index_manifest(manifest, index_bytes=raw, rows=len(rows))
    manifest_path.write_text(json.dumps(manifest, indent=2))

    keyset = _keyset(_entry(_Signer(ML65, 1)))
    verdict = await verify_archive(archive, ArchiveTrust(keyset=keyset, allow_legacy_unsigned=True))
    assert verdict.ok, verdict.failures
    assert verdict.blob_count == 1


@pytest.mark.asyncio
async def test_strict_json_rejects_non_finite_constant(tmp_path: Path) -> None:
    tenant = uuid4()
    source = _fresh()
    await _seed(source, tenant, 1)
    signers, keyset = _archive_signers()
    archive = tmp_path / "archive"
    await _export(source, archive, tenant, signers=signers, keyset=keyset)

    manifest_path = archive / "manifest.json"
    manifest = json.loads(manifest_path.read_text())
    manifest["quiesce_attestation"] = {"x": float("nan")}
    manifest_path.write_text(json.dumps(manifest, indent=2))
    await _resign(archive, signers, keyset)

    target = _fresh()
    with pytest.raises(CoreException) as refused:
        await _import(target, archive, tenant=tenant, trust=ArchiveTrust(keyset=keyset))
    assert refused.value.code == "archive_rejected"

    verdict = await verify_archive(archive, ArchiveTrust(keyset=keyset))
    assert not verdict.ok


@pytest.mark.asyncio
async def test_signed_cleanup_never_deletes_through_symlinked_parent(tmp_path: Path) -> None:
    if not hasattr(os, "symlink") or os.name == "nt":
        pytest.skip("symlinks need a POSIX filesystem")

    tenant = uuid4()
    source = _fresh()
    await _seed(source, tenant, 1)
    signers, keyset = _archive_signers()

    outside = tmp_path / "outside"
    (outside / "photos" / "objects").mkdir(parents=True)
    important = outside / "photos" / "objects" / "important.bin"
    important.write_bytes(b"keep me")

    archive = tmp_path / "archive"
    archive.mkdir()
    (archive / "blobs").symlink_to(outside, target_is_directory=True)

    with pytest.raises(CoreException):
        await _export(source, archive, tenant, signers=signers, keyset=keyset)

    assert important.exists()


@pytest.mark.asyncio
async def test_signed_export_enforces_0700_on_preexisting_destination(tmp_path: Path) -> None:
    tenant = uuid4()
    source = _fresh()
    await _seed(source, tenant, 1)
    signers, keyset = _archive_signers()

    archive = tmp_path / "archive"
    archive.mkdir()
    archive.chmod(0o755)

    await _export(source, archive, tenant, signers=signers, keyset=keyset)

    assert stat.S_IMODE(archive.stat().st_mode) == 0o700


@pytest.mark.asyncio
async def test_failed_signed_replacement_preserves_prior_archive(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import forze_kits.integrations.portability.export as export_module

    source = _fresh(with_blobs=True)
    await _seed(source, None, 1, blobs=True)
    signers, keyset = _archive_signers()
    archive = tmp_path / "archive"

    await _export(source, archive, None, signers=signers, keyset=keyset)
    assert (await verify_archive(archive, ArchiveTrust(keyset=keyset))).ok

    async def boom(self: Any, *args: Any, **kwargs: Any) -> Any:
        raise RuntimeError("replacement failed")

    monkeypatch.setattr(export_module.ArchiveExporter, "_export_document", boom)

    with pytest.raises(RuntimeError):
        await _export(source, archive, None, signers=signers, keyset=keyset)

    verdict = await verify_archive(archive, ArchiveTrust(keyset=keyset))
    assert verdict.ok, verdict.failures


@pytest.mark.asyncio
async def test_index_row_bound_is_distinct_from_string_bound(tmp_path: Path) -> None:
    tenant = uuid4()
    source = _fresh(with_blobs=True)
    await _seed(source, tenant, 1, blobs=True)
    signers, keyset = _archive_signers()
    archive = tmp_path / "archive"
    await _export(source, archive, tenant, signers=signers, keyset=keyset)

    index = archive / "blobs" / "attachments" / "index.jsonl.gz"
    rows = [json.loads(line) for line in gzip.decompress(index.read_bytes()).splitlines()]
    rows[0]["key"] = "k" * 100
    raw = _rewrite_index(archive, rows)
    await _edit_and_resign(
        archive,
        lambda m: _update_index_manifest(m, index_bytes=raw, rows=len(rows)),
        signers,
        keyset,
    )

    verdict = await verify_archive(
        archive,
        ArchiveTrust(keyset=keyset),
        bounds=ArchiveBounds(max_string_bytes=128),
    )
    assert verdict.ok, verdict.failures


@pytest.mark.asyncio
async def test_v3_index_preflight_validates_metadata(tmp_path: Path) -> None:
    import shutil

    tenant = uuid4()
    source = _fresh(with_blobs=True)
    await _seed(source, tenant, 1, blobs=True)
    signers, keyset = _archive_signers()
    base = tmp_path / "base"
    await _export(source, base, tenant, signers=signers, keyset=keyset)

    for name, mutation in (
        ("tags", {"tags": ["not", "a", "mapping"]}),
        ("content-type", {"content_type": 123}),
    ):
        archive = tmp_path / name
        shutil.copytree(base, archive)

        index = archive / "blobs" / "attachments" / "index.jsonl.gz"
        rows = [json.loads(line) for line in gzip.decompress(index.read_bytes()).splitlines()]
        rows[0].update(mutation)
        raw = _rewrite_index(archive, rows)
        row_count = len(rows)
        await _edit_and_resign(
            archive,
            lambda m, raw=raw, count=row_count: _update_index_manifest(
                m, index_bytes=raw, rows=count
            ),
            signers,
            keyset,
        )

        target = _fresh(with_blobs=True)
        with pytest.raises(CoreException) as refused:
            await _import(target, archive, tenant=tenant, trust=ArchiveTrust(keyset=keyset))
        assert refused.value.code == "archive_rejected"
        await _assert_no_blobs(target)


@pytest.mark.asyncio
async def test_signed_export_refuses_destination_with_unrelated_entries(tmp_path: Path) -> None:
    tenant = uuid4()
    source = _fresh()
    await _seed(source, tenant, 1)
    signers, keyset = _archive_signers()

    archive = tmp_path / "archive"
    await _export(source, archive, tenant, signers=signers, keyset=keyset)
    sentinel = archive / "notes.txt"
    sentinel.write_text("operator notes")

    with pytest.raises(CoreException) as refused:
        await _export(source, archive, tenant, signers=signers, keyset=keyset)

    assert refused.value.code == "archive_rejected"
    assert sentinel.read_text() == "operator notes"
    assert (archive / "manifest.json").exists()

    notes_only = tmp_path / "notes-only"
    notes_only.mkdir()
    lone = notes_only / "notes.txt"
    lone.write_text("keep")

    with pytest.raises(CoreException) as refused_lone:
        await _export(source, notes_only, tenant, signers=signers, keyset=keyset)

    assert refused_lone.value.code == "archive_rejected"
    assert lone.read_text() == "keep"
