"""Plan, execute and verify for the crypto migration kit over the P1 core primitives."""

from __future__ import annotations

import asyncio
import gc
import inspect
import json
import types
from collections import Counter
from collections.abc import Awaitable, Callable, Mapping, Sequence
from datetime import date, datetime, time, timedelta, timezone
from decimal import Decimal
from enum import Enum
from ipaddress import IPv4Address, IPv4Network, IPv6Address, IPv6Network
from pathlib import PosixPath, PurePath, PurePosixPath, PureWindowsPath, WindowsPath
from typing import Any, Final, NoReturn, final
from uuid import UUID
from zoneinfo import ZoneInfo

import attrs
from pydantic import BaseModel
from pydantic_core import Url

from forze.application.contracts.crypto import (
    CryptoEvidence,
    CryptoEvidenceDepKey,
    CryptoFinding,
    CryptoPurpose,
    EvidenceLevel,
    KeyRef,
    SuiteId,
)
from forze.application.contracts.durable.function import (
    DurableRunStatus,
    current_durable_run,
)
from forze.application.contracts.resilience import (
    BackoffStrategy,
    RetryStrategy,
)
from forze.application.execution import ExecutionContext
from forze.application.execution.resilience.backoff import compute_delay, retry_after
from forze.application.integrations.crypto import (
    reencrypt_documents,
    reencrypt_objects,
    verify_documents,
    verify_evidence,
    verify_objects,
)
from forze.base.exceptions import CoreException, ExceptionKind, exc
from forze.base.primitives import current_entropy_source, utcnow
from forze_kits.domain.preview.binding import canonical_fingerprint
from forze_kits.integrations._logger import logger
from forze_kits.integrations.durable import (
    DurableFunctionRegistry,
    resolve_durable_run_admin,
    resolve_durable_run_store,
    resolve_durable_runner,
)
from forze_kits.integrations.progress import (
    build_job_progress_projector,
    build_progress_reporter,
)

from .dto import (
    CryptoMigrationEnvelopeCountDTO,
    CryptoMigrationNoPathExceptionDTO,
    CryptoMigrationPlanDTO,
    CryptoMigrationPlanRequestDTO,
    CryptoMigrationPreconditionDTO,
    CryptoMigrationStartRequestDTO,
    CryptoMigrationStatusDTO,
    CryptoMigrationStatusRequestDTO,
    CryptoMigrationSurfacePlanDTO,
    CryptoMigrationSurfaceStatusDTO,
    CryptoMigrationUnreadableDTO,
    CryptoMigrationVerifyDTO,
    CryptoMigrationVerifyRequestDTO,
    CryptoMigrationVerifySurfaceDTO,
)
from .records import (
    CryptoMigrationRecord,
    CryptoMigrationRecordCreate,
    DurableRunFence,
    MigrationRecordSpec,
    MigrationRecordStore,
    SurfaceState,
    UnreadableItemState,
)
from .surfaces import (
    CryptoMigrationSurface,
    DocumentSurface,
    ExpirySurface,
    NoPathSurface,
    ObjectSurface,
    SeriesSurface,
    SqliteSurface,
    SurfaceClass,
)

# ----------------------- #

DEFAULT_MIGRATION_FUNCTION: Final[str] = "crypto_migration.execute"
"""Durable-function name whose handler drives a migration."""

COMPROMISE_NOTICE: Final[str] = (
    "stored ciphertext now uses fresh keys; ciphertext and keys captured before the "
    "migration remain exposed."
)
"""The honest sentence every compromise result carries (row 1 / §5.8)."""

DEFAULT_THROTTLE_RETRY: Final[RetryStrategy] = RetryStrategy(
    max_attempts=8,
    backoff=BackoffStrategy(
        base=timedelta(milliseconds=50),
        max=timedelta(seconds=2),
        jitter="none",
    ),
    retry_on=frozenset({ExceptionKind.THROTTLED}),
)


# ....................... #


def _patient_retry(strategy: RetryStrategy) -> Any:
    """Wrap one call in patient backoff on ``THROTTLED``; never fall back."""

    async def retry(thunk: Callable[[], Awaitable[Any]]) -> Any:
        attempt = 0

        while True:
            try:
                return await thunk()

            except CoreException as error:
                if (
                    error.kind is not ExceptionKind.THROTTLED
                    or attempt + 1 >= strategy.max_attempts
                ):
                    raise

                attempt += 1
                delay = compute_delay(
                    strategy.backoff, attempt, 0.0, current_entropy_source().as_random()
                )
                hint = retry_after(error)

                if hint is not None:
                    delay = max(delay, hint)

                await asyncio.sleep(delay)

    return retry


def _canonical(value: Any) -> Any:
    """Render one config value as JSON-safe data, stable across processes."""

    if value is None or isinstance(value, (str, int, float, bool)):
        return value

    if isinstance(value, datetime):
        return value.isoformat()

    if isinstance(value, timedelta):
        return value.total_seconds()

    if isinstance(value, Enum):
        return value.value

    if isinstance(value, Mapping):
        return {
            str(key): _canonical(item)
            for key, item in sorted(value.items(), key=lambda pair: str(pair[0]))
        }

    if isinstance(value, (list, tuple)):
        return [_canonical(item) for item in value]

    if isinstance(value, (set, frozenset)):
        rendered = [_canonical(item) for item in value]
        return sorted(rendered, key=lambda item: json.dumps(item, sort_keys=True, default=str))

    if attrs.has(type(value)):
        return {
            field.name: _canonical(getattr(value, field.name))
            for field in attrs.fields(type(value))
        }

    dump = getattr(value, "model_dump", None)
    if callable(dump):
        return _canonical(dump())

    return f"{type(value).__module__}.{type(value).__qualname__}:{value!r}"


_ADMIN_IDENTITY_CODE: Final = "crypto_migration.admin_identity_unrenderable"
_ADMIN_IDENTITY_HOOK: Final = "crypto_migration_target_identity"
_MISSING: Final = object()
_UNSET: Final = object()
_EXACT_SCALARS: Final = (bool, int, float, str)
_STABLE_LEAF_ENCODERS: Final[dict[type[Any], tuple[str, Callable[[Any], Any]]]] = {
    datetime: ("datetime", lambda value: value.isoformat()),
    date: ("date", lambda value: value.isoformat()),
    time: ("time", lambda value: value.isoformat()),
    timedelta: ("timedelta", lambda value: [value.days, value.seconds, value.microseconds]),
    UUID: ("uuid", str),
    Decimal: ("decimal", lambda value: str(value).replace("e", "E")),
    PurePosixPath: ("path", str),
    PureWindowsPath: ("path", str),
    PosixPath: ("path", str),
    WindowsPath: ("path", str),
    IPv4Address: ("ip", str),
    IPv6Address: ("ip", str),
    IPv4Network: ("ip", str),
    IPv6Network: ("ip", str),
    Url: ("url", str),
}
_LEAF_TYPES: Final = (Enum, PurePath, *_STABLE_LEAF_ENCODERS)
_ENUM_STATE_KEYS: Final = frozenset({"_name_", "_value_", "__objclass__", "_sort_order_"})
_ENUM_MIXIN_TYPES: Final = frozenset({str, int, float})
_ADMIN_IDENTITY_MAX_DEPTH: Final = 256
_PATH_TYPE_NAMES: Final = {
    PurePosixPath: "pathlib.PurePosixPath",
    PureWindowsPath: "pathlib.PureWindowsPath",
    PosixPath: "pathlib.PosixPath",
    WindowsPath: "pathlib.WindowsPath",
}


def _safe_mro(cls: type[Any]) -> tuple[type[Any], ...]:
    return type.__dict__["__mro__"].__get__(cls, type(cls))


def _class_namespace(cls: type[Any]) -> Any:
    return type.__dict__["__dict__"].__get__(cls, type(cls))


def _heap_type(cls: type[Any]) -> bool:
    return bool(type.__dict__["__flags__"].__get__(cls, type(cls)) & 0x200)


def _is_enum_scalar_base(cls: type[Any]) -> bool:
    return cls is str or cls is int or cls is float


_ATTRS_ATTRIBUTE_NAME_DESCRIPTOR: Final = _class_namespace(attrs.Attribute).get("name", _MISSING)


def _path_type_name(value_type: type[Any]) -> str | None:
    for path_type, name in _PATH_TYPE_NAMES.items():
        if value_type is path_type:
            return name
    return None


def _stable_leaf_encoder_info(
    value_type: type[Any],
) -> tuple[str, Callable[[Any], Any]] | None:
    for leaf_type, info in _STABLE_LEAF_ENCODERS.items():
        if value_type is leaf_type:
            return info
    return None


def _stored_qualified_type_name(value_type: type[Any]) -> str | None:
    path_name = _path_type_name(value_type)
    if path_name is not None:
        return path_name
    try:
        meta_mro = _safe_mro(type(value_type))
    except Exception:
        return None
    for meta in meta_mro:
        if meta is type:
            break
        namespace = _class_namespace(meta)
        if "__getattribute__" in namespace or "__getattr__" in namespace:
            return None
        for name in ("__module__", "__qualname__"):
            if name not in namespace:
                continue
            attribute = namespace[name]
            if any("__get__" in _class_namespace(base) for base in _safe_mro(type(attribute))):
                return None
    try:
        module = type.__dict__["__module__"].__get__(value_type, type(value_type))
        qualname = type.__dict__["__qualname__"].__get__(value_type, type(value_type))
    except Exception:
        return None
    if type(module) is not str or type(qualname) is not str:
        return None
    return f"{module}.{qualname}"


def _qualified_type_name(value_type: type[Any]) -> str:
    try:
        name = _stored_qualified_type_name(value_type)
    except Exception:
        name = None
    return "<unreadable type>" if name is None else name


def _utf8_safe(text: str) -> str:
    return text.encode("utf-8", "backslashreplace").decode("utf-8")


def _admin_refuse(path: str, value: Any, reason: str) -> NoReturn:
    message = (
        f"SQLite admin identity cannot be rendered at {path}: {reason} "
        f"(type {_qualified_type_name(type(value))})"
    )
    raise exc.configuration(_utf8_safe(message), code=_ADMIN_IDENTITY_CODE)


def _validate_utf8(
    text: Any, path: str, value: Any, reason: str = "string is not encodable"
) -> str:
    if type(text) is not str:
        _admin_refuse(path, value, reason)
    try:
        text.encode("utf-8")
    except UnicodeEncodeError:
        _admin_refuse(path, value, reason)
    return text


def _validated_type_name(value_type: type[Any], path: str, value: Any) -> str:
    name = _stored_qualified_type_name(value_type)
    if name is None:
        _admin_refuse(path, value, "type name is not readable")
    return _validate_utf8(name, path, value)


def _admin_text(value: Any) -> str:
    return json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=False)


def _invoke_hook(hook_value: Any, value: Any, path: str) -> Any:
    if not callable(hook_value):
        return hook_value
    try:
        return hook_value()
    except Exception:
        _admin_refuse(path, value, "identity hook failed")


def _has_iteration_protocol(raw: Any) -> bool:
    return any(
        "__iter__" in _class_namespace(cls) or "__getitem__" in _class_namespace(cls)
        for cls in _safe_mro(type(raw))
    )


class _InvalidSlotsDeclaration(TypeError):
    pass


class _DeclaredSlotsMismatch(TypeError):
    pass


def _validated_declared_names(declared: tuple[Any, ...]) -> tuple[str, ...]:
    names: list[str] = []
    for raw_slot in declared:
        if type(raw_slot) is not str:
            raise _InvalidSlotsDeclaration("invalid __slots__")
        if not str.isidentifier(raw_slot):
            raise _InvalidSlotsDeclaration("invalid __slots__")
        names.append(raw_slot)
    return tuple(names)


def _validate_declared_storage(
    declared: tuple[str, ...],
    stored: list[tuple[str, types.MemberDescriptorType]],
    cls: type[Any],
) -> None:
    stored_names = {name for name, _descriptor in stored}
    declared_names: set[str] = set()
    for raw_slot in declared:
        if raw_slot in ("__dict__", "__weakref__"):
            continue
        if raw_slot in stored_names:
            declared_names.add(raw_slot)
            continue
        if (
            raw_slot.startswith("__")
            and not raw_slot.endswith("__")
            and any(name.endswith(raw_slot) for name in stored_names)
        ):
            declared_names.add(raw_slot)
            continue
        raise _DeclaredSlotsMismatch("invalid __slots__")
    for stored_name, descriptor in stored:
        if stored_name in declared_names:
            continue
        if any(
            raw_slot.startswith("__")
            and not raw_slot.endswith("__")
            and stored_name.endswith(raw_slot)
            for raw_slot in declared
            if raw_slot not in ("__dict__", "__weakref__")
        ):
            continue
        if any(
            stored_name in _class_namespace(base)
            and _class_namespace(base)[stored_name] is descriptor
            for base in _safe_mro(cls)[1:]
        ):
            continue
        raise _DeclaredSlotsMismatch("invalid __slots__")


def _stored_descriptors(
    value_type: type[Any],
) -> tuple[
    list[tuple[type[Any], str, types.MemberDescriptorType]],
    list[tuple[type[Any], str, types.GetSetDescriptorType]],
]:
    members: list[tuple[type[Any], str, types.MemberDescriptorType]] = []
    getsets: list[tuple[type[Any], str, types.GetSetDescriptorType]] = []
    seen: set[int] = set()
    enum_scalars = any(cls is Enum for cls in _safe_mro(value_type))
    for cls in _safe_mro(value_type):
        if cls is object:
            continue
        if enum_scalars and _is_enum_scalar_base(cls):
            continue
        namespace = _class_namespace(cls)
        for name, attribute in namespace.items():
            if name in ("__dict__", "__weakref__"):
                continue
            if isinstance(attribute, types.MemberDescriptorType):
                descriptor_id = id(attribute)
                if descriptor_id in seen:
                    continue
                seen.add(descriptor_id)
                members.append((cls, name, attribute))
            elif isinstance(attribute, types.GetSetDescriptorType):
                getsets.append((cls, name, attribute))
    return members, getsets


def _validate_builtin_declarations(value_type: type[Any]) -> None:
    for cls in _safe_mro(value_type):
        namespace = _class_namespace(cls)
        if "__slots__" not in namespace:
            continue
        raw = namespace["__slots__"]
        raw_type = type(raw)
        if (
            raw_type is str
            or raw_type is dict
            or raw_type is tuple
            or raw_type is list
            or raw_type is set
            or raw_type is frozenset
        ):
            if raw_type is str:
                declared: tuple[Any, ...] = (raw,)
            elif raw_type is dict:
                declared = tuple(raw.keys())
            else:
                declared = tuple(raw)
            declared_names = _validated_declared_names(declared)
            stored = [
                (name, descriptor)
                for name, descriptor in namespace.items()
                if name not in ("__dict__", "__weakref__")
                and isinstance(descriptor, types.MemberDescriptorType)
            ]
            _validate_declared_storage(declared_names, stored, cls)
        elif raw is None or not _has_iteration_protocol(raw):
            raise _InvalidSlotsDeclaration("invalid __slots__")


def _static_slots_gate(value: Any, path: str) -> None:
    value_type = type(value)
    if _stable_leaf_encoder_info(value_type) is not None:
        return
    try:
        _validate_builtin_declarations(value_type)
    except _DeclaredSlotsMismatch:
        _admin_refuse(_missing_attrs_field_path(value, path), value, "invalid __slots__")
    except Exception:
        _admin_refuse(path, value, "invalid __slots__")
    try:
        mro = _safe_mro(value_type)
    except Exception:
        _admin_refuse(path, value, "instance state is not readable")
    for cls in mro:
        if cls is object:
            continue
        try:
            if not _heap_type(cls):
                continue
            namespace = _class_namespace(cls)
        except Exception:
            _admin_refuse(path, value, "instance state is not readable")
        if "__slots__" in namespace:
            continue
        for name, attribute in namespace.items():
            if name in ("__dict__", "__weakref__"):
                continue
            if isinstance(attribute, (types.MemberDescriptorType, types.GetSetDescriptorType)):
                _admin_refuse(path, value, "slots declaration is absent or deleted")


def _missing_attrs_field_path(value: Any, path: str) -> str:
    try:
        names = _attrs_field_names(type(value), path, value)
    except Exception:
        return path
    if names is None:
        return path
    for name in sorted(names):
        try:
            static = inspect.getattr_static(type(value), name, _MISSING)
        except Exception:
            return f"{path}.{name}"
        if static is not _MISSING:
            continue
        try:
            instance_dict = _instance_dict(value, path)
        except Exception:
            return f"{path}.{name}"
        if instance_dict is None or name not in instance_dict:
            return f"{path}.{name}"
    return path


def _mro_slot_records(
    value_type: type[Any],
    *,
    validate_storage: bool = True,
) -> list[tuple[str, types.MemberDescriptorType]]:
    if validate_storage:
        _validate_builtin_declarations(value_type)
    members, _getsets = _stored_descriptors(value_type)
    return [(name, descriptor) for _cls, name, descriptor in members]


def _mro_slots(value_type: type[Any]) -> list[tuple[str, str]]:
    slots: list[tuple[str, str]] = []
    seen_names: set[str] = set()
    for name, _descriptor in _mro_slot_records(value_type):
        if name in seen_names:
            continue
        seen_names.add(name)
        slots.append((name, name))
    return slots


def _instance_dict(value: Any, path: str) -> dict[Any, Any] | None:
    descriptor: Any = _MISSING
    try:
        mro = _safe_mro(type(value))
    except Exception:
        _admin_refuse(path, value, "instance __dict__ is unreadable")
    for cls in mro:
        namespace = _class_namespace(cls)
        if "__dict__" in namespace:
            descriptor = namespace["__dict__"]
            break
    if descriptor is _MISSING:
        return None
    if not isinstance(descriptor, types.GetSetDescriptorType):
        _admin_refuse(path, value, "instance __dict__ is unreadable")
    try:
        instance_dict = object.__getattribute__(value, "__dict__")
    except Exception:
        _admin_refuse(path, value, "instance __dict__ is unreadable")
    if type(instance_dict) is not dict:
        _admin_refuse(path, value, "instance __dict__ is unreadable")
    return instance_dict


def _admin_hook(value: Any, path: str) -> tuple[bool, Any]:
    """Static lookup of the explicit identity hook, without __getattr__ probing."""

    value_type = type(value)
    try:
        instance_dict = _instance_dict(value, path)
    except CoreException:
        raise
    except Exception:
        _admin_refuse(path, value, "identity hook failed")
    if instance_dict is not None and _ADMIN_IDENTITY_HOOK in instance_dict:
        return True, _invoke_hook(instance_dict[_ADMIN_IDENTITY_HOOK], value, path)
    try:
        mro = _safe_mro(value_type)
    except Exception:
        _admin_refuse(path, value, "identity hook failed")
    for cls in mro:
        namespace = _class_namespace(cls)
        if _ADMIN_IDENTITY_HOOK not in namespace:
            continue
        attribute = namespace[_ADMIN_IDENTITY_HOOK]
        if isinstance(attribute, types.MemberDescriptorType):
            try:
                hook_value = attribute.__get__(value, value_type)
            except Exception:
                _admin_refuse(path, value, "identity hook failed")
            return True, _invoke_hook(hook_value, value, path)
        break

    try:
        class_attr = inspect.getattr_static(value_type, _ADMIN_IDENTITY_HOOK, _MISSING)
    except Exception:
        _admin_refuse(path, value, "identity hook failed")
    if class_attr is _MISSING:
        return False, None
    if isinstance(class_attr, property):
        try:
            return True, class_attr.__get__(value, value_type)
        except Exception:
            _admin_refuse(path, value, "identity hook failed")

    if callable(getattr(type(class_attr), "__get__", None)):
        try:
            bound = class_attr.__get__(value, value_type)
        except Exception:
            _admin_refuse(path, value, "identity hook failed")
        return True, _invoke_hook(bound, value, path)
    return True, _invoke_hook(class_attr, value, path)


def _prove_stored_state(
    value: Any,
    path: str,
    covered: frozenset[str],
    expected_values: list[Any],
    *,
    enum_mode: bool,
) -> None:
    value_type = type(value)
    try:
        mro = _safe_mro(value_type)
        members, getsets = _stored_descriptors(value_type)
    except Exception:
        _admin_refuse(path, value, "instance state is not readable")
    for index, cls in enumerate(mro):
        if cls is object:
            continue
        if enum_mode and _is_enum_scalar_base(cls):
            continue
        try:
            heap = _heap_type(cls)
            namespace = _class_namespace(cls)
        except Exception:
            _admin_refuse(path, value, "instance state is not readable")
        if not heap:
            _admin_refuse(path, value, "C-level base type is not verifiable")
        if "__slots__" in namespace:
            continue
        if isinstance(namespace.get("__dict__"), types.GetSetDescriptorType):
            continue
        has_inherited_layout = any(
            isinstance(_class_namespace(base).get("__dict__"), types.GetSetDescriptorType)
            for base in mro[index + 1 :]
            if base is not object and not (enum_mode and _is_enum_scalar_base(base))
        )
        if not has_inherited_layout:
            _admin_refuse(path, value, "instance layout is not verifiable")
    if getsets:
        _admin_refuse(path, value, "C-level state descriptor is not verifiable")
    instance_dict = _instance_dict(value, path)
    if instance_dict is not None:
        for name in instance_dict:
            if name not in covered:
                _admin_refuse(path, value, "instance state is not encoded in the identity")
    for _cls, name, descriptor in members:
        if name in covered:
            continue
        try:
            static = inspect.getattr_static(value_type, name, _MISSING)
        except Exception:
            _admin_refuse(path, value, "instance state is not readable")
        try:
            descriptor.__get__(value, value_type)
        except AttributeError:
            unset = True
        except Exception:
            _admin_refuse(path, value, "instance state is not readable")
        else:
            unset = False
        if not unset:
            _admin_refuse(path, value, "instance state is not encoded in the identity")
        if not isinstance(static, types.MemberDescriptorType):
            _admin_refuse(path, value, "instance state is shadowed")
    try:
        referents = gc.get_referents(value)
    except Exception:
        _admin_refuse(path, value, "instance state is not verifiable")
    actual: Counter[int] = Counter()
    for referent in referents:
        if instance_dict is not None and referent is instance_dict:
            for dict_value in instance_dict.values():
                actual[id(dict_value)] += 1
        else:
            actual[id(referent)] += 1
    expected: Counter[int] = Counter()
    expected[id(value_type)] += 1
    for expected_value in expected_values:
        expected[id(expected_value)] += 1
    for referent_id, count in actual.items():
        if count > expected.get(referent_id, 0):
            _admin_refuse(path, value, "instance state is not verifiable")


def _require_encoded_state(value: Any, path: str, covered: frozenset[str]) -> None:
    _static_slots_gate(value, path)
    enum_mode = any(cls is Enum for cls in _safe_mro(type(value)))
    _prove_stored_state(value, path, covered, [], enum_mode=enum_mode)


def _attrs_attribute_name(field: Any, path: str, value: Any, reason: str) -> str:
    if type(field) is not attrs.Attribute:
        _admin_refuse(path, value, reason)
    try:
        current = _class_namespace(attrs.Attribute).get("name", _MISSING)
        if (
            not isinstance(_ATTRS_ATTRIBUTE_NAME_DESCRIPTOR, types.MemberDescriptorType)
            or current is not _ATTRS_ATTRIBUTE_NAME_DESCRIPTOR
        ):
            _admin_refuse(path, value, reason)
        name = _ATTRS_ATTRIBUTE_NAME_DESCRIPTOR.__get__(field, attrs.Attribute)
    except CoreException:
        raise
    except Exception:
        _admin_refuse(path, value, reason)
    return name


def _attrs_field_names(value_type: type[Any], path: str, value: Any) -> tuple[str, ...] | None:
    for cls in _safe_mro(value_type):
        namespace = _class_namespace(cls)
        if "__attrs_attrs__" not in namespace:
            continue
        if cls is not value_type:
            _admin_refuse(path, value, "attrs subclass is not itself decorated")
        raw = namespace["__attrs_attrs__"]
        if not any(base is tuple for base in _safe_mro(type(raw))):
            _admin_refuse(path, value, "attrs metadata is unreadable")
        count = tuple.__len__(raw)
        raw_fields = [tuple.__getitem__(raw, index) for index in range(count)]
        fields: list[str] = []
        seen: set[str] = set()
        for field in raw_fields:
            if type(field) is not attrs.Attribute:
                _admin_refuse(path, value, "attrs metadata is unreadable")
            name = _attrs_attribute_name(field, path, value, "attrs metadata is unreadable")
            if type(name) is not str or not str.isidentifier(name):
                _admin_refuse(path, value, "attrs metadata is unreadable")
            _validate_utf8(name, path, value)
            if name in seen:
                _admin_refuse(path, value, "attrs metadata is unreadable")
            seen.add(name)
            fields.append(name)
        return tuple(fields)
    return None


def _encode_mapping(value: dict[Any, Any], path: str, active: set[int]) -> list[Any]:
    pairs: list[tuple[str, list[Any]]] = []
    seen_encoded: set[str] = set()

    for key, item in value.items():
        encoded_key = _encode_admin_value(key, f"{path}[map key]", active)
        encoded_item = _encode_admin_value(item, f"{path}[map value]", active)
        key_text = _admin_text(encoded_key)
        if key_text in seen_encoded:
            _admin_refuse(path, value, "two mapping keys render alike")
        seen_encoded.add(key_text)
        pairs.append((key_text, [encoded_key, encoded_item]))

    pairs.sort(key=lambda pair: pair[0])
    return ["map", [pair for _, pair in pairs]]


def _read_attrs_field(value: Any, field: Any, field_path: str) -> Any:
    if type(field) is str:
        name = field
    elif type(field) is attrs.Attribute:
        name = _attrs_attribute_name(field, field_path, value, "attrs field is unreadable")
        if type(name) is not str:
            _admin_refuse(field_path, value, "attrs field is unreadable")
    else:
        _admin_refuse(field_path, value, "attrs field is unreadable")
    return _read_attrs_field_name(value, name, field_path)


def _read_attrs_field_name(value: Any, name: str, field_path: str) -> Any:
    _static_slots_gate(value, field_path)
    value_type = type(value)
    try:
        static = inspect.getattr_static(value_type, name, _MISSING)
    except Exception:
        _admin_refuse(field_path, value, "attrs field is unreadable")
    if static is not _MISSING:
        try:
            members, _getsets = _stored_descriptors(value_type)
        except Exception:
            _admin_refuse(field_path, value, "attrs field is unreadable")
        if isinstance(static, types.MemberDescriptorType) and any(
            record_name == name and descriptor is static
            for _cls, record_name, descriptor in members
        ):
            try:
                return static.__get__(value, value_type)
            except AttributeError:
                return _UNSET
            except Exception:
                _admin_refuse(field_path, value, "attrs field is unreadable")
        _admin_refuse(field_path, value, "attrs field storage is shadowed")

    instance_dict = _instance_dict(value, field_path)
    if instance_dict is None:
        _admin_refuse(field_path, value, "attrs field is unreadable")
    if name not in instance_dict:
        return _UNSET
    return instance_dict[name]


def _encode_attrs_fields(
    value: Any, path: str, active: set[int], field_names: tuple[str, ...]
) -> tuple[dict[str, Any], list[Any]]:
    encoded: dict[str, Any] = {}
    direct_values: list[Any] = []
    for name in sorted(field_names):
        field_path = f"{path}.{name}"
        field_value = _read_attrs_field(value, name, field_path)
        if field_value is _UNSET:
            encoded[name] = ["unset"]
            continue
        direct_values.append(field_value)
        encoded[name] = _encode_admin_value(field_value, field_path, active)
    return encoded, direct_values


def _encode_tzinfo(value: Any, path: str, active: set[int]) -> Any:
    if value is None:
        return None
    value_id = id(value)
    if value_id in active:
        _admin_refuse(path, value, "reference cycle")
    active.add(value_id)
    try:
        found, hook_result = _admin_hook(value, path)
        if found:
            type_name = _validated_type_name(type(value), path, value)
            return [
                "object",
                type_name,
                {"identity": _encode_admin_value(hook_result, f"{path}.identity", active)},
            ]
        if type(value) is timezone:
            try:
                offset = value.utcoffset(None)
                tzname = value.tzname(None)
            except Exception:
                _admin_refuse(path, value, "timezone is not identity-encodable")
            if type(offset) is not timedelta:
                _admin_refuse(path, value, "timezone is not identity-encodable")
            if tzname is not None:
                _validate_utf8(tzname, path, value)
            return ["timezone", offset.days, offset.seconds, offset.microseconds, tzname]
        if type(value) is ZoneInfo:
            try:
                key = value.key
            except Exception:
                _admin_refuse(path, value, "timezone is not identity-encodable")
            _validate_utf8(key, path, value)
            return ["zoneinfo", key]
        _admin_refuse(path, value, "timezone is not identity-encodable")
    finally:
        active.discard(value_id)


def _encode_temporal(
    value: Any, tag: str, type_name: str, path: str, active: set[int]
) -> list[Any]:
    try:
        local = value.replace(tzinfo=None).isoformat()
        fold = value.fold
        value_tzinfo = value.tzinfo
    except Exception:
        _admin_refuse(path, value, "identity could not be read")
    _validate_utf8(local, path, value)
    if value_tzinfo is None and fold == 0:
        return [tag, type_name, local]
    encoded_tzinfo = _encode_tzinfo(value_tzinfo, path, active)
    return [tag, type_name, {"local": local, "fold": fold, "tzinfo": encoded_tzinfo}]


def _enum_stored_state(
    value: Any,
    name: str,
    path: str,
    records: list[tuple[type[Any], str, types.MemberDescriptorType]],
) -> Any:
    value_type = type(value)
    class_attr: Any = _MISSING
    try:
        for cls in _safe_mro(value_type):
            namespace = _class_namespace(cls)
            if name in namespace:
                class_attr = namespace[name]
                break
    except Exception:
        _admin_refuse(path, value, "enum member state is incomplete")
    try:
        inspect.getattr_static(value, name, _MISSING)
    except Exception:
        _admin_refuse(path, value, "enum member state is incomplete")
    if class_attr is not _MISSING:
        if isinstance(class_attr, types.MemberDescriptorType) and any(
            record_name == name and descriptor is class_attr
            for _cls, record_name, descriptor in records
        ):
            try:
                return class_attr.__get__(value, value_type)
            except AttributeError:
                return _MISSING
            except Exception:
                _admin_refuse(path, value, "enum member state is incomplete")
        _admin_refuse(path, value, "enum member state is not stored")
    instance_dict = _instance_dict(value, path)
    if instance_dict is not None and name in instance_dict:
        return instance_dict[name]
    return _MISSING


def _check_enum_mixin_bases(value: Any, path: str) -> None:
    for base in _safe_mro(type(value)):
        if base is object or issubclass(base, Enum):
            continue
        if not _is_enum_scalar_base(base):
            _admin_refuse(path, value, "enum mixin base is not identity-encodable")


def _check_enum_mixin_base(value: Any, member_value: Any, path: str) -> None:
    if isinstance(value, str):
        try:
            base_value = str.__str__(value)
        except Exception:
            _admin_refuse(path, value, "enum member state is incomplete")
        if type(member_value) is not str or member_value != base_value:
            _admin_refuse(path, value, "enum mixin base does not match the member value")
        return
    if isinstance(value, int):
        try:
            base_int = int.__int__(value)
        except Exception:
            _admin_refuse(path, value, "enum member state is incomplete")
        if type(member_value) is not int or member_value != base_int:
            _admin_refuse(path, value, "enum mixin base does not match the member value")
        return
    if isinstance(value, float):
        try:
            base_hex = float.__float__(value).hex()
        except Exception:
            _admin_refuse(path, value, "enum member state is incomplete")
        if type(member_value) is not float or member_value.hex() != base_hex:
            _admin_refuse(path, value, "enum mixin base does not match the member value")
        return


def _encode_enum(value: Any, type_name: str, path: str, active: set[int]) -> list[Any]:
    _check_enum_mixin_bases(value, path)
    try:
        records, _getsets = _stored_descriptors(type(value))
    except Exception:
        _admin_refuse(path, value, "enum member state is incomplete")
    member_name = _enum_stored_state(value, "_name_", path, records)
    member_value = _enum_stored_state(value, "_value_", path, records)
    sort_order = _enum_stored_state(value, "_sort_order_", path, records)
    objclass = _enum_stored_state(value, "__objclass__", path, records)
    if member_name is _MISSING or member_value is _MISSING:
        _admin_refuse(path, value, "enum member state is incomplete")
    if type(member_name) is not str or not member_name:
        _admin_refuse(path, value, "enum member has no stable name")
    _validate_utf8(member_name, path, value)

    sort_order_value: int | None = None
    expected_values: list[Any] = [member_name, member_value]
    if sort_order is not _MISSING:
        if type(sort_order) is not int:
            _admin_refuse(path, value, "enum member state is incomplete")
        sort_order_value = sort_order
        expected_values.append(sort_order)
    objclass_name = None
    if objclass is not _MISSING:
        if not isinstance(objclass, type):
            _admin_refuse(path, value, "enum member state is incomplete")
        expected_values.append(objclass)
        objclass_name = _validated_type_name(objclass, path, value)

    _prove_stored_state(
        value,
        path,
        _ENUM_STATE_KEYS,
        expected_values,
        enum_mode=True,
    )
    _check_enum_mixin_base(value, member_value, path)
    encoded_value = _encode_admin_value(member_value, path, active)
    return ["enum", type_name, member_name, encoded_value, sort_order_value, objclass_name]


def _encode_admin_value_inner(value: Any, path: str, active: set[int]) -> Any:
    value_type = type(value)
    value_id = id(value)
    if value_id in active:
        _admin_refuse(path, value, "reference cycle")
    if len(active) >= _ADMIN_IDENTITY_MAX_DEPTH:
        _admin_refuse(path, value, "identity nesting is too deep")
    active.add(value_id)
    try:
        _static_slots_gate(value, path)
        found, hook_result = _admin_hook(value, path)
        if found:
            type_name = _validated_type_name(value_type, path, value)
            return [
                "object",
                type_name,
                {"identity": _encode_admin_value(hook_result, f"{path}.identity", active)},
            ]

        if value is None or value_type is bool or value_type is int:
            return value
        if value_type is float:
            if value != value:
                _admin_refuse(path, value, "float NaN has no stable identity")
            return value
        if value_type is str:
            return _validate_utf8(value, path, value)
        if isinstance(value, Enum):
            type_name = _validated_type_name(value_type, path, value)
            return _encode_enum(value, type_name, path, active)
        if value_type is datetime or value_type is time:
            type_name = _validated_type_name(value_type, path, value)
            tag = "datetime" if value_type is datetime else "time"
            return _encode_temporal(value, tag, type_name, path, active)
        leaf_info = _stable_leaf_encoder_info(value_type)
        if leaf_info is not None:
            type_name = _validated_type_name(value_type, path, value)
            tag, render = leaf_info
            payload = render(value)
            if isinstance(payload, str):
                _validate_utf8(payload, path, value)
            return [tag, type_name, payload]
        if value_type in (list, tuple, set, frozenset, dict):
            if value_type is list:
                return [
                    "list",
                    [
                        _encode_admin_value(item, f"{path}[{index}]", active)
                        for index, item in enumerate(value)
                    ],
                ]
            if value_type is tuple:
                return [
                    "tuple",
                    [
                        _encode_admin_value(item, f"{path}[{index}]", active)
                        for index, item in enumerate(value)
                    ],
                ]
            if value_type in (set, frozenset):
                rendered = [
                    _encode_admin_value(item, f"{path}[set item]", active) for item in value
                ]
                return [
                    "set" if value_type is set else "frozenset",
                    sorted(rendered, key=_admin_text),
                ]
            return _encode_mapping(value, path, active)

        if isinstance(value, (str, int, float, bool, bytes, bytearray)):
            _admin_refuse(path, value, "scalar type has no stable identity")
        if isinstance(value, _LEAF_TYPES):
            _admin_refuse(path, value, "leaf subclass has no stable identity")
        if isinstance(value, (list, tuple, set, frozenset, dict, Mapping)):
            _admin_refuse(path, value, "container subclass has no stable identity")
        attrs_fields = _attrs_field_names(value_type, path, value)
        if attrs_fields is not None:
            type_name = _validated_type_name(value_type, path, value)
            fields, field_values = _encode_attrs_fields(value, path, active, attrs_fields)
            _prove_stored_state(
                value,
                path,
                frozenset(attrs_fields),
                field_values,
                enum_mode=False,
            )
            return [
                "object",
                type_name,
                {"fields": fields},
            ]
        _admin_refuse(
            path,
            value,
            "object is neither attrs nor declares the identity hook",
        )
    finally:
        active.discard(value_id)


def _encode_admin_value(value: Any, path: str, active: set[int]) -> Any:
    try:
        return _encode_admin_value_inner(value, path, active)
    except CoreException as error:
        if error.code == _ADMIN_IDENTITY_CODE:
            raise
        _admin_refuse(path, value, "identity could not be read")
    except Exception:
        _admin_refuse(path, value, "identity could not be read")


def _admin_identity_inner(admin: Any) -> dict[str, Any]:
    """Strict, fail-closed identity of one allowlisted SQLite admin object."""

    value_type = type(admin)
    active = {id(admin)}
    _static_slots_gate(admin, "admin")
    found, hook_result = _admin_hook(admin, "admin")
    if found:
        type_name = _validated_type_name(value_type, "admin", admin)
        return {
            "type": type_name,
            "identity": _encode_admin_value(hook_result, "admin.identity", active),
        }
    attrs_fields = _attrs_field_names(value_type, "admin", admin)
    if attrs_fields is not None:
        if isinstance(admin, (str, int, float, bool, bytes, bytearray)):
            _admin_refuse("admin", admin, "scalar type has no stable identity")
        if isinstance(admin, _LEAF_TYPES):
            _admin_refuse("admin", admin, "leaf subclass has no stable identity")
        if isinstance(admin, (list, tuple, set, frozenset, dict, Mapping)):
            _admin_refuse("admin", admin, "container subclass has no stable identity")
        type_name = _validated_type_name(value_type, "admin", admin)
        fields, field_values = _encode_attrs_fields(admin, "admin", active, attrs_fields)
        _prove_stored_state(
            admin,
            "admin",
            frozenset(attrs_fields),
            field_values,
            enum_mode=False,
        )
        return {
            "type": type_name,
            "fields": fields,
        }
    _admin_refuse("admin", admin, "admin must be attrs or declare the identity hook")


def _admin_identity(admin: Any) -> dict[str, Any]:
    try:
        return _admin_identity_inner(admin)
    except CoreException as error:
        if error.code == _ADMIN_IDENTITY_CODE:
            raise
        _admin_refuse("admin", admin, "identity could not be read")
    except Exception:
        _admin_refuse("admin", admin, "identity could not be read")


def _surface_config(surface: CryptoMigrationSurface) -> dict[str, Any]:
    """The target-relevant configuration of one surface, without runtime handles."""

    config: dict[str, Any] = {
        "name": surface.name,
        "owner": surface.owner,
        "surface_class": surface.surface_class.value,
    }

    if isinstance(surface, DocumentSurface):
        config.update(
            kind="document",
            chunk_size=surface.chunk_size,
            filters=_canonical(surface.filters),
        )
    elif isinstance(surface, ObjectSurface):
        config.update(
            kind="object",
            prefix=surface.prefix,
            page_size=surface.page_size,
        )
    elif isinstance(surface, SeriesSurface):
        config.update(kind="series", chunk_size=surface.chunk_size)
    elif isinstance(surface, SqliteSurface):
        config.update(kind="sqlite", admin=_admin_identity(surface.admin))
    elif isinstance(surface, ExpirySurface):
        config.update(
            kind="expiry",
            retention=(
                surface.retention.total_seconds() if surface.retention is not None else None
            ),
            last_value_at=_canonical(surface.last_value_at),
            old_suite_used=surface.old_suite_used,
        )
    elif isinstance(surface, NoPathSurface):
        config.update(kind="no_path", old_suite_used=surface.old_suite_used)

    return config


def _target_config(
    *,
    suites: frozenset[SuiteId],
    key: KeyRef,
    surfaces: Sequence[CryptoMigrationSurface],
) -> dict[str, Any]:
    """The full target configuration a migration's checkpoints belong to."""

    return {
        "suites": sorted(str(suite) for suite in suites),
        "key": {"key_id": key.key_id, "version": key.version},
        "surfaces": sorted(
            (_surface_config(surface) for surface in surfaces),
            key=lambda item: item["name"],
        ),
    }


class _TargetConfigPayload(BaseModel):
    config: dict[str, Any]


def _fingerprint(config: dict[str, Any]) -> str:
    return canonical_fingerprint(_TargetConfigPayload(config=config))


def _select(
    surfaces: Sequence[CryptoMigrationSurface], names: Sequence[str] | None
) -> tuple[CryptoMigrationSurface, ...]:
    if names is None:
        return tuple(surfaces)

    wanted = set(names)
    known = {surface.name for surface in surfaces}
    unknown = sorted(wanted - known)

    if unknown:
        raise exc.validation(
            f"Unknown migration surface(s): {', '.join(unknown)}",
            code="crypto_migration.surface_unknown",
        )

    return tuple(surface for surface in surfaces if surface.name in wanted)


def _initial_surfaces(
    selected: Sequence[CryptoMigrationSurface],
) -> list[SurfaceState]:
    return [
        SurfaceState(
            name=surface.name,
            surface_class=surface.surface_class.value,
            done=surface.surface_class is not SurfaceClass.REWRITE,
        )
        for surface in selected
    ]


def _status_dto(record: CryptoMigrationRecord) -> CryptoMigrationStatusDTO:
    notice = COMPROMISE_NOTICE if record.reason == "compromise" else None

    return CryptoMigrationStatusDTO(
        migration_id=record.migration_id or "",
        status=record.status,
        reason=record.reason or "rotation",
        target_suite=record.target_suite,
        target_key_id=record.target_key_id,
        compromised_key_id=record.compromised_key_id,
        surfaces=[
            CryptoMigrationSurfaceStatusDTO(
                name=state.name,
                surface_class=state.surface_class,
                done=state.done,
                checkpoint=state.checkpoint,
                rewritten=state.rewritten,
                skipped_missing=state.skipped_missing,
                contended=state.contended,
                unchanged=state.unchanged,
                superseded=state.superseded,
                unreadable_items=[
                    CryptoMigrationUnreadableDTO(id=item.id, code=item.code)
                    for item in state.unreadable_items
                ],
            )
            for state in record.surfaces
        ],
        report_text=record.report_text,
        error=record.error,
        durable_run_id=record.durable_run_id,
        redeploy_attested_at=record.redeploy_attested_at,
        notice=notice,
    )


def _summary_text(record: CryptoMigrationRecord) -> str:
    parts = [
        f"{state.name}: rewritten={state.rewritten} contended={state.contended} "
        f"unreadable={len(state.unreadable_items)} unchanged={state.unchanged} "
        f"superseded={state.superseded}"
        for state in record.surfaces
    ]
    summary = "Migration completed. " + "; ".join(parts)
    return f"{summary} {COMPROMISE_NOTICE}" if record.reason == "compromise" else summary


# ....................... #


@final
@attrs.define(slots=True, kw_only=True)
class CryptoMigrationDriver:
    """The plan / durable execute / verify engine behind the kit operations."""

    surfaces: tuple[CryptoMigrationSurface, ...]
    suites: frozenset[SuiteId]
    key: KeyRef
    record_spec: MigrationRecordSpec
    function_name: str = DEFAULT_MIGRATION_FUNCTION
    max_concurrency: int = 1
    max_conflict_retries: int = 1
    retry: RetryStrategy = attrs.field(factory=lambda: DEFAULT_THROTTLE_RETRY)
    compromised_key: KeyRef | None = None
    compromised_at: datetime | None = None
    evidence_ttl: timedelta = timedelta(hours=1)

    # ....................... #

    def register(self, registry: DurableFunctionRegistry) -> None:
        """Register the durable body that drives ``execute``."""

        registry.register(self.function_name, self.handler)

    def _store(
        self, ctx: ExecutionContext, *, fence: DurableRunFence | None = None
    ) -> MigrationRecordStore:
        return MigrationRecordStore(
            query=ctx.document.query(self.record_spec),
            command=ctx.document.command(self.record_spec),
            fence=fence,
        )

    def _fence(self, ctx: ExecutionContext) -> DurableRunFence | None:
        current = current_durable_run()
        if current is None:
            return None
        return DurableRunFence(
            store=resolve_durable_run_store(ctx),
            run_id=current.run_id,
            attempt=current.attempt,
        )

    # ....................... #

    async def plan(
        self, ctx: ExecutionContext, request: CryptoMigrationPlanRequestDTO
    ) -> CryptoMigrationPlanDTO:
        del ctx
        selected = _select(self.surfaces, request.surfaces)
        now = utcnow()
        planned: list[CryptoMigrationSurfacePlanDTO] = []

        for surface in selected:
            if isinstance(surface, DocumentSurface):
                count = await surface.query.count(surface.filters)
                planned.append(
                    CryptoMigrationSurfacePlanDTO(
                        name=surface.name,
                        surface_class=SurfaceClass.REWRITE.value,
                        owner=surface.owner,
                        count=count,
                    )
                )

            elif isinstance(surface, ObjectSurface):
                planned.append(
                    CryptoMigrationSurfacePlanDTO(
                        name=surface.name,
                        surface_class=SurfaceClass.REWRITE.value,
                        owner=surface.owner,
                        count=await self._object_count(surface),
                    )
                )

            elif isinstance(surface, (SeriesSurface, SqliteSurface)):
                planned.append(
                    CryptoMigrationSurfacePlanDTO(
                        name=surface.name,
                        surface_class=SurfaceClass.REWRITE.value,
                        owner=surface.owner,
                    )
                )

            elif isinstance(surface, ExpirySurface):
                horizon = surface.horizon(now)

                if surface.retention is None:
                    finding = self._no_path_finding(surface, surface.old_suite_used)
                    planned.append(
                        CryptoMigrationSurfacePlanDTO(
                            name=surface.name,
                            surface_class=SurfaceClass.NO_PATH.value,
                            owner=surface.owner,
                            finding_status=finding.status,
                        )
                    )
                else:
                    planned.append(
                        CryptoMigrationSurfacePlanDTO(
                            name=surface.name,
                            surface_class=SurfaceClass.EXPIRY.value,
                            owner=surface.owner,
                            horizon=horizon,
                        )
                    )

            else:
                if not isinstance(surface, NoPathSurface):
                    raise exc.internal(
                        f"Unknown migration surface type {type(surface).__name__}",
                        code="crypto_migration.surface_invalid",
                    )
                finding = self._no_path_finding(surface, surface.old_suite_used)
                planned.append(
                    CryptoMigrationSurfacePlanDTO(
                        name=surface.name,
                        surface_class=SurfaceClass.NO_PATH.value,
                        owner=surface.owner,
                        finding_status=finding.status,
                    )
                )

        plan = CryptoMigrationPlanDTO(
            target_suites=sorted(str(suite) for suite in self.suites),
            target_key_id=self.key.key_id,
            surfaces=planned,
            preconditions=self._preconditions(request.reason),
            notice=COMPROMISE_NOTICE if request.reason == "compromise" else None,
        )

        if not plan.target_suites:
            raise exc.configuration(
                "A crypto migration plan needs at least one target suite",
                code="crypto_migration.target_suite_missing",
            )

        for item in plan.surfaces:
            if item.finding_status == "fail" and not item.owner:
                raise exc.internal(
                    f"No-path surface {item.name!r} has a failing finding without an owner",
                    code="crypto_migration.no_path_owner_missing",
                )

        for precondition in plan.preconditions:
            if precondition.status == "fail":
                logger.warning(
                    "Crypto migration plan precondition failed",
                    name=precondition.name,
                    message=precondition.message,
                )

        return plan

    # ....................... #

    @staticmethod
    def _no_path_finding(
        surface: ExpirySurface | NoPathSurface, old_suite_used: bool
    ) -> CryptoFinding:
        return CryptoFinding(
            requirement="crypto_migration.surface",
            status="fail" if old_suite_used else "not_applicable",
            reason="no_component",
            component=surface.name,
        )

    async def _object_count(self, surface: ObjectSurface) -> int:
        total = 0
        offset = 0

        while True:
            page = await surface.query.list(surface.page_size, offset, prefix=surface.prefix)

            if not page.objects:
                break

            total += len(page.objects)

            if len(page.objects) < surface.page_size:
                break

            offset += len(page.objects)

        return total

    def _preconditions(self, reason: str) -> list[CryptoMigrationPreconditionDTO]:
        checks = [
            CryptoMigrationPreconditionDTO(
                name="target_configured",
                status="pass" if self.key.key_id and self.suites else "fail",
                message=None if self.key.key_id and self.suites else "target key/suite missing",
            )
        ]

        if reason == "compromise":
            configured = self.compromised_key is not None
            differs = configured and self.compromised_key != self.key  # type: ignore[comparison-overlap]
            checks.extend(
                [
                    CryptoMigrationPreconditionDTO(
                        name="compromised_key_configured",
                        status="pass" if configured else "fail",
                    ),
                    CryptoMigrationPreconditionDTO(
                        name="target_differs_from_compromised",
                        status="pass" if differs else "fail",
                        message=None if differs else "target key equals the compromised key",
                    ),
                ]
            )

        return checks

    # ....................... #

    async def verify(
        self, ctx: ExecutionContext, request: CryptoMigrationVerifyRequestDTO
    ) -> CryptoMigrationVerifyDTO:
        selected = _select(self.surfaces, request.surfaces)
        now = utcnow()
        retry = _patient_retry(self.retry)
        target_suite = next(iter(self.suites)) if len(self.suites) == 1 else None
        ledger = (
            ctx.deps.provide(CryptoEvidenceDepKey)
            if ctx.deps.exists(CryptoEvidenceDepKey)
            else None
        )
        pending_evidence: list[CryptoEvidence] = []
        results: list[CryptoMigrationVerifySurfaceDTO] = []
        exceptions = {entry.surface: entry for entry in request.no_path_exceptions}
        record = (
            await self._store(ctx).find_migration(request.migration_id)
            if request.migration_id is not None
            else None
        )
        if request.migration_id is not None and record is None:
            raise exc.not_found(
                f"Migration {request.migration_id!r} not found",
                code="crypto_migration.not_found",
            )
        if not selected:
            raise exc.precondition(
                "Verify needs at least one selected surface",
                code="crypto_migration.no_surfaces",
            )
        expires_at = now + self.evidence_ttl

        for surface in selected:
            if isinstance(surface, DocumentSurface):
                report = await verify_documents(
                    surface.query,
                    suites=self.suites,
                    key=self.key,
                    filters=surface.filters,
                    chunk_size=surface.chunk_size,
                    retry_throttled=retry,
                )
                pending_evidence.append(
                    verify_evidence(
                        surface.name,
                        report,
                        target_suite=target_suite,
                        observed_at=now,
                        expires_at=expires_at,
                    )
                )
                results.append(
                    CryptoMigrationVerifySurfaceDTO(
                        name=surface.name,
                        surface_class=SurfaceClass.REWRITE.value,
                        verifier="verify_documents",
                        passed=report.passed,
                        failures=list(report.failures),
                        envelopes=[
                            CryptoMigrationEnvelopeCountDTO(
                                suite=entry.suite,
                                key_id=entry.key_id,
                                key_version=entry.key_version,
                                count=count,
                            )
                            for entry, count in report.envelopes.items()
                        ],
                        read=report.read,
                        new=report.new,
                        gone=report.gone,
                        unread=list(report.unread),
                        unreadable_items=[
                            CryptoMigrationUnreadableDTO(id=item.id, code=item.code)
                            for item in report.unreadable_items
                        ],
                        plaintext=report.plaintext,
                        plaintext_items=[
                            CryptoMigrationUnreadableDTO(id=item.id, code=item.code)
                            for item in report.plaintext_items
                        ],
                        off_target=report.off_target,
                        unobserved=report.unobserved,
                        synthetic=report.synthetic,
                    )
                )

            elif isinstance(surface, ObjectSurface):
                report = await verify_objects(
                    surface.query,
                    suites=self.suites,
                    key=self.key,
                    prefix=surface.prefix,
                    page_size=surface.page_size,
                    retry_throttled=retry,
                )
                pending_evidence.append(
                    verify_evidence(
                        surface.name,
                        report,
                        target_suite=target_suite,
                        observed_at=now,
                        expires_at=expires_at,
                    )
                )
                results.append(
                    CryptoMigrationVerifySurfaceDTO(
                        name=surface.name,
                        surface_class=SurfaceClass.REWRITE.value,
                        verifier="verify_objects",
                        passed=report.passed,
                        failures=list(report.failures),
                        envelopes=[
                            CryptoMigrationEnvelopeCountDTO(
                                suite=entry.suite,
                                key_id=entry.key_id,
                                key_version=entry.key_version,
                                count=count,
                            )
                            for entry, count in report.envelopes.items()
                        ],
                        read=report.read,
                        new=report.new,
                        gone=report.gone,
                        unread=list(report.unread),
                        unreadable_items=[
                            CryptoMigrationUnreadableDTO(id=item.id, code=item.code)
                            for item in report.unreadable_items
                        ],
                        plaintext=report.plaintext,
                        plaintext_items=[
                            CryptoMigrationUnreadableDTO(id=item.id, code=item.code)
                            for item in report.plaintext_items
                        ],
                        off_target=report.off_target,
                        unobserved=report.unobserved,
                        synthetic=report.synthetic,
                    )
                )

            elif isinstance(surface, SeriesSurface):
                results.append(
                    CryptoMigrationVerifySurfaceDTO(
                        name=surface.name,
                        surface_class=SurfaceClass.REWRITE.value,
                        verifier="none",
                        passed=False,
                        failures=["series_verify_unavailable"],
                    )
                )
                pending_evidence.append(
                    self._surface_evidence(
                        surface.name,
                        target_suite=target_suite,
                        verification="not_run",
                        observed_at=now,
                        expires_at=expires_at,
                        limitation=True,
                    )
                )

            elif isinstance(surface, SqliteSurface):
                report = await retry(
                    lambda surface=surface: surface.admin.verify(
                        ctx, suites=self.suites, key=self.key
                    )
                )
                pending_evidence.append(
                    verify_evidence(
                        surface.name,
                        report,
                        target_suite=target_suite,
                        observed_at=now,
                        expires_at=expires_at,
                    )
                )
                results.append(
                    CryptoMigrationVerifySurfaceDTO(
                        name=surface.name,
                        surface_class=SurfaceClass.REWRITE.value,
                        verifier="verify_sqlite",
                        passed=report.passed,
                        failures=list(report.failures),
                        envelopes=[
                            CryptoMigrationEnvelopeCountDTO(
                                suite=entry.suite,
                                key_id=entry.key_id,
                                key_version=entry.key_version,
                                count=count,
                            )
                            for entry, count in report.envelopes.items()
                        ],
                        read=report.read,
                        new=report.new,
                        gone=report.gone,
                        unread=list(report.unread),
                        unreadable_items=[
                            CryptoMigrationUnreadableDTO(id=item.id, code=item.code)
                            for item in report.unreadable_items
                        ],
                        plaintext=report.plaintext,
                        plaintext_items=[
                            CryptoMigrationUnreadableDTO(id=item.id, code=item.code)
                            for item in report.plaintext_items
                        ],
                        off_target=report.off_target,
                        unobserved=report.unobserved,
                        synthetic=report.synthetic,
                    )
                )

            elif isinstance(surface, ExpirySurface):
                horizon = surface.horizon(now)

                if surface.retention is None:
                    waiver = None
                    if not surface.old_suite_used:
                        passed = True
                    else:
                        waiver = self._no_path_exception(surface.name, exceptions, now)
                        passed = waiver is not None
                    results.append(
                        CryptoMigrationVerifySurfaceDTO(
                            name=surface.name,
                            surface_class=SurfaceClass.NO_PATH.value,
                            passed=passed,
                            failures=[] if passed else ["no_path"],
                        )
                    )
                    pending_evidence.append(
                        self._surface_evidence(
                            surface.name,
                            target_suite=target_suite,
                            verification="not_run",
                            observed_at=now,
                            expires_at=(
                                min(expires_at, waiver.allowed_until)
                                if surface.old_suite_used and passed and waiver is not None
                                else expires_at
                            ),
                            limitation=True,
                        )
                    )
                else:
                    passed = (not surface.old_suite_used) or (
                        horizon is not None and horizon <= now
                    )
                    results.append(
                        CryptoMigrationVerifySurfaceDTO(
                            name=surface.name,
                            surface_class=SurfaceClass.EXPIRY.value,
                            passed=passed,
                            failures=[] if passed else ["horizon_not_reached"],
                        )
                    )
                    pending_evidence.append(
                        self._surface_evidence(
                            surface.name,
                            target_suite=target_suite,
                            verification=(
                                "passed"
                                if surface.old_suite_used and horizon is not None and horizon <= now
                                else "not_run"
                            ),
                            observed_at=now,
                            expires_at=expires_at,
                            limitation=not (
                                surface.old_suite_used and horizon is not None and horizon <= now
                            ),
                        )
                    )

            else:
                if not isinstance(surface, NoPathSurface):
                    raise exc.internal(
                        f"Unknown migration surface type {type(surface).__name__}",
                        code="crypto_migration.surface_invalid",
                    )
                waiver = None
                if not surface.old_suite_used:
                    passed = True
                else:
                    waiver = self._no_path_exception(surface.name, exceptions, now)
                    passed = waiver is not None
                results.append(
                    CryptoMigrationVerifySurfaceDTO(
                        name=surface.name,
                        surface_class=SurfaceClass.NO_PATH.value,
                        passed=passed,
                        failures=[] if passed else ["no_path"],
                    )
                )
                pending_evidence.append(
                    self._surface_evidence(
                        surface.name,
                        target_suite=target_suite,
                        verification="not_run",
                        observed_at=now,
                        expires_at=(
                            min(expires_at, waiver.allowed_until)
                            if surface.old_suite_used and passed and waiver is not None
                            else expires_at
                        ),
                        limitation=True,
                    )
                )
        # Only a complete pass records evidence: an infrastructure failure above raised
        # before this point and counted as nothing.
        if ledger is not None:
            for evidence in pending_evidence:
                ledger.record(evidence)

        compromise = request.reason == "compromise" or (
            record is not None and record.reason == "compromise"
        )

        return CryptoMigrationVerifyDTO(
            passed=all(result.passed for result in results),
            synthetic=any(result.synthetic for result in results),
            scope="selected",
            surfaces=results,
            notice=COMPROMISE_NOTICE if compromise else None,
        )

    @staticmethod
    def _surface_evidence(
        name: str,
        *,
        target_suite: SuiteId | None,
        verification: Any,
        observed_at: datetime,
        expires_at: datetime,
        limitation: bool,
    ) -> CryptoEvidence:
        return CryptoEvidence(
            component=name,
            purpose=CryptoPurpose.AEAD_STORAGE,
            implementation="forze.crypto_migration",
            level=EvidenceLevel.CONFIGURED,
            configured_suite=target_suite,
            observed_suites={},
            verification=verification,
            observed_at=observed_at,
            expires_at=expires_at,
            limitations=frozenset({"not_verified"}) if limitation else frozenset(),
            synthetic=False,
        )

    @staticmethod
    def _no_path_exception(
        surface: str,
        exceptions: dict[str, CryptoMigrationNoPathExceptionDTO],
        now: datetime,
    ) -> CryptoMigrationNoPathExceptionDTO | None:
        entry = exceptions.get(surface)
        if entry is not None and bool(entry.owner) and entry.allowed_until > now:
            return entry
        return None

    # ....................... #

    def _current_target_suite(self) -> str | None:
        return next(iter(sorted(str(suite) for suite in self.suites)), None)

    def _target_fingerprint(self) -> str:
        return _fingerprint(
            _target_config(suites=self.suites, key=self.key, surfaces=self.surfaces)
        )

    def _check_resume_target(self, row: CryptoMigrationRecord) -> None:
        current_fingerprint = self._target_fingerprint()

        if row.target_fingerprint is not None:
            if row.target_fingerprint != current_fingerprint:
                raise exc.precondition(
                    f"Migration record target does not match the configured target: "
                    f"recorded fingerprint={row.target_fingerprint!r}, "
                    f"current fingerprint={current_fingerprint!r}",
                    code="crypto_migration.resume_target_mismatch",
                )
            return

        # Legacy rows predate the fingerprint: fall back to the two fields they carry.
        legacy_mismatch = (
            row.target_suite is not None and row.target_suite != self._current_target_suite()
        ) or (row.target_key_id is not None and row.target_key_id != self.key.key_id)

        if legacy_mismatch:
            raise exc.precondition(
                f"Migration record target does not match the configured target: "
                f"recorded suite={row.target_suite!r} key={row.target_key_id!r}, "
                f"current suite={self._current_target_suite()!r} key={self.key.key_id!r}",
                code="crypto_migration.resume_target_mismatch",
            )

        logger.warning(
            "Migration record has no target fingerprint; comparing only suite and key",
            migration_id=row.migration_id,
        )

    def _validate_resume(
        self, row: CryptoMigrationRecord, request: CryptoMigrationStartRequestDTO
    ) -> None:
        if row.status == "running" and not row.error:
            raise exc.conflict(
                f"Migration {request.migration_id!r} is already running",
                code="crypto_migration.already_running",
            )

        if row.reason is not None and row.reason != request.reason:
            raise exc.precondition(
                f"Migration {request.migration_id!r} started as {row.reason!r}; "
                f"refusing to restart it as {request.reason!r}",
                code="crypto_migration.reason_mismatch",
            )

        if request.reason == "compromise":
            self._check_compromise(request)

        self._check_resume_target(row)

    def _resume_patch(
        self, row: CryptoMigrationRecord, request: CryptoMigrationStartRequestDTO
    ) -> dict[str, Any]:
        return {
            "status": "running",
            "error": None,
            "reason": request.reason,
            "target_suite": (
                row.target_suite if row.target_suite is not None else self._current_target_suite()
            ),
            "target_key_id": (
                row.target_key_id if row.target_key_id is not None else self.key.key_id
            ),
            "target_fingerprint": (
                row.target_fingerprint
                if row.target_fingerprint is not None
                else self._target_fingerprint()
            ),
            "compromised_key_id": (
                self.compromised_key.key_id
                if request.reason == "compromise" and self.compromised_key is not None
                else row.compromised_key_id
            ),
            "redeploy_attested_at": request.redeploy_attested_at,
            "updated_at": utcnow(),
        }

    async def start(
        self, ctx: ExecutionContext, request: CryptoMigrationStartRequestDTO
    ) -> CryptoMigrationStatusDTO:
        store = self._store(ctx)
        existing = await store.find_migration(request.migration_id)

        if existing is not None and existing.status == "completed":
            return _status_dto(existing)

        if existing is not None:
            self._validate_resume(existing, request)
        elif request.reason == "compromise":
            self._check_compromise(request)

        selected = _select(self.surfaces, request.surfaces)

        runner = resolve_durable_runner(ctx)
        run_input = {"migration_id": request.migration_id}
        idempotency_key = f"crypto_migration:{request.migration_id}"
        await runner.enqueue(
            ctx,
            self.function_name,
            run_input,
            idempotency_key=idempotency_key,
        )

        if existing is None:
            try:
                record = await store.create_migration(
                    CryptoMigrationRecordCreate(
                        kind="migration",
                        migration_id=request.migration_id,
                        status="running",
                        reason=request.reason,
                        target_suite=self._current_target_suite(),
                        target_key_id=self.key.key_id,
                        target_fingerprint=self._target_fingerprint(),
                        compromised_key_id=(
                            self.compromised_key.key_id
                            if request.reason == "compromise" and self.compromised_key is not None
                            else None
                        ),
                        surfaces=_initial_surfaces(selected),
                        redeploy_attested_at=request.redeploy_attested_at,
                        updated_at=utcnow(),
                    )
                )
            except CoreException as error:
                if error.kind not in (ExceptionKind.CONFLICT, ExceptionKind.CONCURRENCY):
                    raise
                raise exc.conflict(
                    f"Migration {request.migration_id!r} was started concurrently",
                    code="crypto_migration.already_running",
                ) from error
        else:

            def _resume(current: CryptoMigrationRecord) -> dict[str, Any] | None:
                if current.status == "completed":
                    return None

                self._validate_resume(current, request)

                return self._resume_patch(current, request)

            record = await store.mutate_migration(request.migration_id, _resume)

            if record.status == "completed":
                return _status_dto(record)

        del record
        run_error: str | None = None
        try:
            run = await runner.run_now(
                ctx,
                self.function_name,
                run_input,
                idempotency_key=idempotency_key,
            )
            if run.status is DurableRunStatus.FAILED:
                admin = resolve_durable_run_admin(ctx)
                await admin.requeue_failed(run_ids=[run.run_id])
                run = await runner.run_now(
                    ctx,
                    self.function_name,
                    run_input,
                    idempotency_key=idempotency_key,
                )
            if run.status not in (
                DurableRunStatus.COMPLETED,
                DurableRunStatus.PENDING,
                DurableRunStatus.RUNNING,
            ):
                run_error = run.error or f"Durable migration run {run.status.value}"
        except CoreException as error:
            run_error = str(error)

        final = await store.find_migration(request.migration_id)

        if final is None:
            if run_error is not None:
                raise exc.internal(
                    f"Migration record {request.migration_id!r} vanished after durable run "
                    f"failure: {run_error}",
                    code="crypto_migration.record_missing",
                )
            raise exc.internal(
                f"Migration record {request.migration_id!r} vanished after execution",
                code="crypto_migration.record_missing",
            )

        if final.status == "running" and run_error is not None:
            final = await store.mutate_migration(
                request.migration_id,
                lambda current: (
                    {
                        "status": "failed",
                        "error": run_error,
                        "updated_at": utcnow(),
                    }
                    if current.status == "running"
                    else None
                ),
            )

        return _status_dto(final)

    def _check_compromise(self, request: CryptoMigrationStartRequestDTO) -> None:
        if self.compromised_key is None:
            raise exc.precondition(
                "Compromise mode requires the compromised key reference to compare the target",
                code="crypto_migration.compromised_key_missing",
            )

        if self.compromised_key == self.key:
            raise exc.precondition(
                "Compromise mode refuses a target key equal to the compromised key",
                code="crypto_migration.compromised_key_target",
            )

        if request.redeploy_attested_at is None:
            raise exc.precondition(
                "Compromise mode requires a redeploy attestation after every replica's key "
                "cache was emptied",
                code="crypto_migration.cache_not_emptied",
            )

        if self.compromised_at is not None and request.redeploy_attested_at <= self.compromised_at:
            raise exc.precondition(
                "Compromise redeploy attestation must be later than the compromise declaration",
                code="crypto_migration.cache_not_emptied",
            )

    # ....................... #

    async def status(
        self, ctx: ExecutionContext, request: CryptoMigrationStatusRequestDTO
    ) -> CryptoMigrationStatusDTO:
        record = await self._store(ctx).find_migration(request.migration_id)

        if record is None:
            raise exc.not_found(
                f"Migration {request.migration_id!r} not found",
                code="crypto_migration.not_found",
            )

        return _status_dto(record)

    # ....................... #

    async def handler(self, ctx: ExecutionContext, input_json: Any) -> Any:
        payload = input_json or {}
        migration_id = payload.get("migration_id")

        if not isinstance(migration_id, str) or not migration_id:
            raise exc.validation(
                "Migration durable run input needs a migration_id",
                code="crypto_migration.migration_id_missing",
            )

        await self.execute(ctx, migration_id)

        return {"migration_id": migration_id}

    # ....................... #

    async def execute(self, ctx: ExecutionContext, migration_id: str) -> None:
        store = self._store(ctx, fence=self._fence(ctx))
        row = await store.find_migration(migration_id)

        if row is None:
            raise exc.not_found(
                f"Migration {migration_id!r} not found",
                code="crypto_migration.not_found",
            )

        if row.status == "completed":
            return

        self._check_resume_target(row)

        current = current_durable_run()
        run_id = current.run_id if current is not None else row.durable_run_id

        if run_id is not None and row.durable_run_id != run_id:
            row = await store.patch(row, {"durable_run_id": run_id, "updated_at": utcnow()})

        by_name = {surface.name: surface for surface in self.surfaces}
        missing = sorted(
            state.name
            for state in row.surfaces
            if state.surface_class == SurfaceClass.REWRITE.value
            and not state.done
            and state.name not in by_name
        )
        if missing:
            raise exc.precondition(
                f"Migration has pending surface(s) with no current descriptor: {missing}",
                code="crypto_migration.descriptor_missing",
                details={"surfaces": missing},
            )
        to_run = [
            (state.name, by_name[state.name])
            for state in row.surfaces
            if state.surface_class == SurfaceClass.REWRITE.value and not state.done
        ]

        retry = _patient_retry(self.retry)
        semaphore = asyncio.Semaphore(max(1, self.max_concurrency))
        reporter = await self._start_progress(ctx, row)
        finished = 0
        total = max(1, len(to_run))

        async def run_one(name: str, surface: CryptoMigrationSurface) -> None:
            nonlocal finished
            async with semaphore:
                await self._execute_surface(store, migration_id, name, surface, retry, ctx=ctx)
            finished += 1
            await self._safe_report(reporter, finished / total, name)

        tasks = [asyncio.create_task(run_one(name, surface)) for name, surface in to_run]

        try:
            await asyncio.gather(*tasks)
            latest = await store.find_migration(migration_id)
            if latest is None:
                raise exc.internal(
                    f"Migration {migration_id!r} disappeared during execution",
                    code="crypto_migration.record_missing",
                )
            unfinished = sorted(state.name for state in latest.surfaces if not state.done)
            if unfinished:
                raise exc.internal(
                    f"Migration surfaces did not finish: {unfinished}",
                    code="crypto_migration.surfaces_unfinished",
                )
            final = await store.mutate_migration(
                migration_id,
                lambda current_row: {
                    "status": "completed",
                    "error": None,
                    "report_text": _summary_text(current_row),
                    "updated_at": utcnow(),
                },
            )
            del final
            await self._safe_finish(reporter)

        except BaseException as error:
            for task in tasks:
                if not task.done():
                    task.cancel()

            if tasks:
                # Await sibling cancellation before failed is final: no sibling may land a
                # checkpoint or counter afterwards and race a restart.
                await asyncio.gather(*tasks, return_exceptions=True)

            if isinstance(error, Exception):
                error_text = str(error)
                latest = await store.find_migration(migration_id)

                if latest is not None and latest.status != "completed":
                    await store.mutate_migration(
                        migration_id,
                        lambda current: (
                            {
                                "status": "failed",
                                "error": error_text,
                                "updated_at": utcnow(),
                            }
                            if current.status != "completed"
                            else None
                        ),
                    )
                await self._safe_fail(reporter, error_text)

            raise

    async def _start_progress(self, ctx: ExecutionContext, row: CryptoMigrationRecord) -> Any:
        try:
            projector = build_job_progress_projector(ctx)
            reporter = build_progress_reporter(
                ctx,
                job_id=row.id,
                kind="crypto_migration",
                subject=row.migration_id,
                projector=projector,
                min_interval=0.0,
            )
            await reporter.start("crypto migration started")
            return reporter

        except CoreException as error:
            logger.warning(
                "Crypto migration job record is not wired; progress reporting skipped",
                migration_id=row.migration_id,
                error=str(error),
            )
            return None

    @staticmethod
    async def _safe_report(reporter: Any, progress: float, name: str) -> None:
        if reporter is not None:
            try:
                await reporter.report(progress, f"surface {name} done")
            except CoreException as error:
                logger.warning("Crypto migration progress report failed", error=str(error))

    @staticmethod
    async def _safe_finish(reporter: Any) -> None:
        if reporter is not None:
            try:
                await reporter.finish("crypto migration completed")
            except CoreException as error:
                logger.warning("Crypto migration progress finish failed", error=str(error))

    @staticmethod
    async def _safe_fail(reporter: Any, error: str) -> None:
        if reporter is not None:
            try:
                await reporter.fail(error)
            except CoreException as progress_error:
                logger.warning(
                    "Crypto migration progress failure report failed",
                    error=str(progress_error),
                )

    # ....................... #

    async def _execute_surface(
        self,
        store: MigrationRecordStore,
        migration_id: str,
        name: str,
        surface: CryptoMigrationSurface,
        retry: Any,
        *,
        ctx: ExecutionContext | None = None,
    ) -> None:
        row = await store.find_migration(migration_id)

        if row is None:
            raise exc.not_found(
                f"Migration {migration_id!r} not found",
                code="crypto_migration.not_found",
            )

        state = next((item for item in row.surfaces if item.name == name), None)

        if state is None:
            raise exc.internal(
                f"Surface {name!r} missing from migration record",
                code="crypto_migration.surface_missing",
            )

        base = state.model_copy(deep=True)

        async def on_batch(report: Any) -> None:
            def apply(latest: CryptoMigrationRecord) -> dict[str, Any]:
                surfaces = []

                for item in latest.surfaces:
                    if item.name != name:
                        surfaces.append(item)
                        continue

                    updated = item.model_copy(
                        update={
                            "checkpoint": report.last,
                            "rewritten": base.rewritten + report.rewritten,
                            "skipped_missing": base.skipped_missing + report.skipped_missing,
                            "contended": base.contended + report.contended,
                            "unchanged": base.unchanged + report.unchanged,
                            "superseded": base.superseded + report.superseded,
                            "unreadable_items": [
                                *base.unreadable_items,
                                *(
                                    UnreadableItemState(id=entry.id, code=entry.code)
                                    for entry in report.unreadable_items
                                ),
                            ],
                        }
                    )
                    surfaces.append(updated)

                return {"surfaces": surfaces, "updated_at": utcnow()}

            await store.mutate_migration(migration_id, apply)

        report = None
        series_report = None
        sqlite_report = None

        if isinstance(surface, DocumentSurface):
            if surface.command is None or surface.to_update is None:
                raise exc.configuration(
                    f"Document surface {name!r} needs a command and to_update to execute",
                    code="crypto_migration.surface_incomplete",
                )

            report = await reencrypt_documents(
                surface.query,
                surface.command,
                to_update=surface.to_update,
                filters=surface.filters,
                chunk_size=surface.chunk_size,
                after=state.checkpoint,
                isolate=True,
                max_conflict_retries=self.max_conflict_retries,
                read_back=True,
                on_batch=on_batch,
                retry_throttled=retry,
            )

        elif isinstance(surface, ObjectSurface):
            if surface.command is None:
                raise exc.configuration(
                    f"Object surface {name!r} needs a command to execute",
                    code="crypto_migration.surface_incomplete",
                )

            report = await reencrypt_objects(
                surface.query,
                surface.command,
                prefix=surface.prefix,
                page_size=surface.page_size,
                after_key=state.checkpoint,
                isolate=True,
                max_conflict_retries=self.max_conflict_retries,
                read_back=True,
                on_batch=on_batch,
                retry_throttled=retry,
            )

        elif isinstance(surface, SeriesSurface):

            async def _series() -> Any:
                return await surface.admin.reencrypt(chunk_size=surface.chunk_size)

            series_report = await retry(_series)

        elif isinstance(surface, SqliteSurface):
            sqlite_report = await retry(lambda: surface.admin.reseal(ctx))

        else:
            return

        if isinstance(surface, SqliteSurface):
            if sqlite_report is None:
                raise exc.internal(
                    f"SQLite surface {name!r} returned no report",
                    code="crypto_migration.sqlite_report_missing",
                )
            checkpoint = state.checkpoint
            rewritten = base.rewritten + sqlite_report.resealed
            skipped = base.skipped_missing
            contended = base.contended
            unchanged = base.unchanged
            superseded = base.superseded
            unreadable = [
                *base.unreadable_items,
                *(
                    UnreadableItemState(id=entry.ref_hex, code=entry.code)
                    for entry in sqlite_report.unreadable
                ),
            ]
        elif isinstance(surface, SeriesSurface):
            if series_report is None:
                raise exc.internal(
                    f"Series surface {name!r} returned no report",
                    code="crypto_migration.series_report_missing",
                )
            checkpoint = state.checkpoint
            rewritten = base.rewritten + series_report.rewritten
            skipped = base.skipped_missing + series_report.skipped_missing
            contended = base.contended
            unchanged = base.unchanged
            superseded = base.superseded
            unreadable = [
                *base.unreadable_items,
                *(
                    UnreadableItemState(id=None, code="series_row_quarantined")
                    for _ in range(series_report.quarantined)
                ),
            ]
        else:
            if report is None:
                raise exc.internal(
                    f"Surface {name!r} returned no report",
                    code="crypto_migration.surface_report_missing",
                )
            checkpoint = report.last
            rewritten = base.rewritten + report.rewritten
            skipped = base.skipped_missing + report.skipped_missing
            contended = base.contended + report.contended
            unchanged = base.unchanged + report.unchanged
            superseded = base.superseded + report.superseded
            unreadable = [
                *base.unreadable_items,
                *(
                    UnreadableItemState(id=entry.id, code=entry.code)
                    for entry in report.unreadable_items
                ),
            ]

        def finish(latest: CryptoMigrationRecord) -> dict[str, Any]:
            surfaces = []

            for item in latest.surfaces:
                if item.name != name:
                    surfaces.append(item)
                    continue

                surfaces.append(
                    item.model_copy(
                        update={
                            "done": True,
                            "checkpoint": checkpoint,
                            "rewritten": rewritten,
                            "skipped_missing": skipped,
                            "contended": contended,
                            "unchanged": unchanged,
                            "superseded": superseded,
                            "unreadable_items": unreadable,
                        }
                    )
                )

            return {"surfaces": surfaces, "updated_at": utcnow()}

        await store.mutate_migration(migration_id, finish)
