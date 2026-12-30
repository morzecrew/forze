"""A15: SQLite admin identity is an allowlist with exact-type leaves and hooks."""

from __future__ import annotations

import json
import os
import subprocess
import sys
import threading
from collections import defaultdict
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import UTC, date, datetime, time, timedelta
from decimal import Decimal
from enum import Enum
from ipaddress import IPv4Address
from pathlib import Path, PurePath, PurePosixPath, PureWindowsPath
from types import MappingProxyType
from typing import Any
from uuid import UUID

import attrs
import pytest
from hypothesis import example, given, settings
from hypothesis import seed as hypothesis_seed
from hypothesis import strategies as st
from pydantic import BaseModel, ConfigDict
from pydantic_core import Url

from forze.application.contracts.crypto import KeyRef
from forze.base.exceptions import CoreException
from forze_kits.aggregates.crypto_migration import (
    CryptoMigrationDriver,
    DocumentSurface,
    ExpirySurface,
    NoPathSurface,
    ObjectSurface,
    SeriesSurface,
    SqliteSurface,
    crypto_migration_record_spec,
)
from forze_kits.aggregates.crypto_migration.driver import _surface_config
from tests.support.crypto_migration_conformance import WHOLE

# ----------------------- #

RECORD_SPEC = crypto_migration_record_spec()
NEW = KeyRef(key_id="k2")
UNRENDERABLE = "crypto_migration.admin_identity_unrenderable"
UID = UUID("12345678-1234-5678-1234-567812345678")
WHEN = datetime(2026, 1, 2, 3, 4, 5, tzinfo=UTC)


class _Color(Enum):
    RED = "red"
    BLUE = "blue"


class _HookedColor(Enum):
    RED = "red"

    @property
    def crypto_migration_target_identity(self) -> dict[str, str]:
        return {"hooked": self.value}


class _MissingColor(Enum):
    RED = "red"

    @classmethod
    def _missing_(cls, value: Any) -> Any:
        if isinstance(value, str) and value.startswith("pseudo:"):
            member = object.__new__(cls)
            member._name_ = value.split(":", 1)[1]
            member._value_ = "red"
            return member
        if isinstance(value, str) and value == "nameless":
            member = object.__new__(cls)
            member._name_ = None
            member._value_ = "red"
            return member
        return None


class _StatefulColor(Enum):
    RED = "red"

    @classmethod
    def _missing_(cls, value: Any) -> Any:
        if isinstance(value, tuple) and len(value) == 2 and value[0] == "state":
            member = object.__new__(cls)
            member._name_ = "PSEUDO"
            member._value_ = "red"
            member.store = value[1]
            return member
        return None


class _HookedStatefulColor(Enum):
    RED = "red"

    def __init__(self, value: str) -> None:
        self.store = f"store-{value}"

    @classmethod
    def _missing_(cls, value: Any) -> Any:
        if isinstance(value, tuple) and len(value) == 2 and value[0] == "hooked":
            member = object.__new__(cls)
            member._name_ = "PSEUDO"
            member._value_ = "red"
            member.store = value[1]
            return member
        return None

    @property
    def crypto_migration_target_identity(self) -> dict[str, str]:
        return {"store": self.store}


class _StringSlotMixin:
    __slots__ = "store"


class _StringSlotColor(_StringSlotMixin, Enum):
    RED = "red"

    def __new__(cls, value: str) -> Any:
        member = object.__new__(cls)
        member._value_ = value
        member._name_ = "RED"
        member.store = "primary"
        return member


class _MangledSlotMixin:
    __slots__ = ("__store",)


class _MangledSlotColor(_MangledSlotMixin, Enum):
    RED = "red"

    def __new__(cls, value: str) -> Any:
        member = object.__new__(cls)
        member._value_ = value
        member._name_ = "RED"
        member._MangledSlotMixin__store = "primary"
        return member


class _UnsetSlotMixin:
    __slots__ = ("slot",)


class _UnsetSlotColor(_UnsetSlotMixin, Enum):
    RED = "red"


class _HookedSelfEnum(Enum):
    RED = "red"

    @property
    def crypto_migration_target_identity(self) -> Any:
        return self


class _StrSub(str):
    pass


class _IntSub(int):
    pass


class _FloatSub(float):
    pass


class _DecimalSub(Decimal):
    pass


class _StatefulStr(str):
    def __new__(cls, value: str, store: str) -> _StatefulStr:
        instance = super().__new__(cls, value)
        instance.store = store
        return instance


class _HookedStatefulStr(_StatefulStr):
    @property
    def crypto_migration_target_identity(self) -> dict[str, str]:
        return {"store": self.store}


class _StatefulDate(date):
    def __new__(cls, value: date, store: str) -> _StatefulDate:
        instance = super().__new__(cls, value.year, value.month, value.day)
        instance.store = store
        return instance


class _StatefulMangledStr(str):
    __slots__ = ("__store",)

    def __new__(cls, value: str, store: str) -> _StatefulMangledStr:
        instance = super().__new__(cls, value)
        instance._StatefulMangledStr__store = store
        return instance


class _HookedSelfLeaf(str):
    @property
    def crypto_migration_target_identity(self) -> Any:
        return self


class _HookedStatefulDate(_StatefulDate):
    @property
    def crypto_migration_target_identity(self) -> dict[str, str]:
        return {"store": self.store}


class _StatefulPath(Path):
    __slots__ = ("store",)

    def __init__(self, *args: Any, store: str) -> None:
        super().__init__(*args)
        self.store = store


class _ExtraSlotBase:
    __slots__ = ("extra_slot",)


@attrs.define(slots=True)
class _AttrsSlotted:
    shape: str
    payload: Any


@attrs.define(slots=True)
class _AttrsWithExtraSlot(_ExtraSlotBase):
    shape: str = "x"


@attrs.define(slots=False)
class _AttrsPlain:
    shape: str
    payload: Any


@attrs.define(slots=True)
class _NestedAttrsA:
    value: Any


@attrs.define(slots=True)
class _NestedAttrsB:
    value: Any


@attrs.define(slots=True)
class _HolderWithNestedAttrs:
    shape: str
    payload: Any


@attrs.define(slots=True)
class _NestedHook:
    value: Any

    @property
    def crypto_migration_target_identity(self) -> Any:
        return {"nested": self.value}


@attrs.define(slots=True)
class _HookedPropertyAdmin:
    shape: str
    payload: Any

    @property
    def crypto_migration_target_identity(self) -> Any:
        return {"shape": self.shape, "payload": self.payload}


class _HookedMethodAdmin:
    __slots__ = ("payload", "shape")

    def __init__(self, shape: str, payload: Any) -> None:
        self.shape = shape
        self.payload = payload

    def crypto_migration_target_identity(self) -> Any:
        return ["hook", self.shape, self.payload]


class _HookedInstanceAdmin:
    __slots__ = ("crypto_migration_target_identity", "payload", "shape")

    def __init__(self, shape: str, payload: Any) -> None:
        self.shape = shape
        self.payload = payload
        self.crypto_migration_target_identity = {"shape": shape, "payload": payload}


class _PlainDict:
    def __init__(self, shape: str, payload: Any) -> None:
        self.shape = shape
        self.payload = payload


class _OwnSlots:
    __slots__ = ("payload", "shape")

    def __init__(self, shape: str, payload: Any) -> None:
        self.shape = shape
        self.payload = payload


class _BaseSlots:
    __slots__ = ("shape",)


class _InheritedSlots(_BaseSlots):
    __slots__ = ("payload",)

    def __init__(self, shape: str, payload: Any) -> None:
        self.shape = shape
        self.payload = payload


class _DictSubclass(dict):
    pass


class _ListSubclass(list):
    pass


class _SetSubclass(set):
    pass


class _MappingBacked(Mapping):
    __slots__ = ("_data", "shape")

    def __init__(self, shape: str, payload: Any) -> None:
        self.shape = shape
        self._data = {"payload": payload}

    def __getitem__(self, key: str) -> Any:
        return self._data[key]

    def __iter__(self) -> Any:
        return iter(self._data)

    def __len__(self) -> int:
        return len(self._data)


class _PydanticAdmin(BaseModel):
    model_config = ConfigDict(arbitrary_types_allowed=True)

    shape: str
    payload: Any


class _BareCallable:
    __slots__ = ()

    def __call__(self) -> int:
        return 1


class _RuntimeWithoutHook:
    __slots__ = ("lock", "payload", "shape")

    def __init__(self, shape: str, payload: Any) -> None:
        self.lock = threading.Lock()
        self.shape = shape
        self.payload = payload


class _RuntimeWithHook:
    __slots__ = ("lock", "payload", "shape")

    def __init__(self, shape: str, payload: Any) -> None:
        self.lock = threading.Lock()
        self.shape = shape
        self.payload = payload

    @property
    def crypto_migration_target_identity(self) -> Any:
        return {"shape": self.shape, "payload": self.payload}


class _GetattrBoom:
    __slots__ = ()

    def __getattr__(self, name: str) -> Any:
        raise AssertionError(f"identity probed {name}")


class _RootHookDict(dict):
    crypto_migration_target_identity = "dict-hook"


class _HookedBadResult:
    __slots__ = ("value",)

    def __init__(self, value: Any) -> None:
        self.value = value

    @property
    def crypto_migration_target_identity(self) -> Any:
        return self.value


class _HookedSelf:
    __slots__ = ()

    @property
    def crypto_migration_target_identity(self) -> Any:
        return self


class _InstanceCallableHook:
    __slots__ = ("crypto_migration_target_identity",)

    def __init__(self) -> None:
        self.crypto_migration_target_identity = lambda: {"callable": "instance"}


class _InstanceDictHook:
    def __init__(self, value: Any) -> None:
        self.crypto_migration_target_identity = {"value": value}


class _InstanceDictCallableHook:
    def __init__(self, value: Any) -> None:
        self.crypto_migration_target_identity = lambda: {"value": value}


class _UnsetSlotHook:
    __slots__ = ("crypto_migration_target_identity",)


class _PlainValueHook:
    __slots__ = ()
    crypto_migration_target_identity = "class-value"


class _ZeroArgIdentity:
    def __call__(self) -> dict[str, str]:
        return {"hook": "callable"}


class _CallableClassValueHook:
    __slots__ = ()
    crypto_migration_target_identity = _ZeroArgIdentity()


class _StaticMethodHook:
    __slots__ = ()

    @staticmethod
    def crypto_migration_target_identity() -> dict[str, str]:
        return {"kind": "staticmethod"}


class _ClassMethodHook:
    __slots__ = ()

    @classmethod
    def crypto_migration_target_identity(cls) -> dict[str, str]:
        return {"kind": cls.__name__}


def _bare_function() -> int:
    return 1


@attrs.define(slots=True)
class _BaseAttrsAdmin:
    store: str = "state"


@attrs.define(slots=True)
class _ChildAttrsAdmin(_BaseAttrsAdmin):
    extra: str = "a"


@attrs.define(slots=True)
class _DecoratedSubclassAttrs(_BaseAttrsAdmin):
    payload: Any = None


class _NonDecoratedChildAttrs(_BaseAttrsAdmin):
    __slots__ = ("payload",)

    def __init__(self, store: str = "state", payload: Any = None) -> None:
        super().__init__(store=store)
        self.payload = payload


class _NonDecoratedChildDictAttrs(_BaseAttrsAdmin):
    def __init__(self, store: str = "state", payload: Any = None) -> None:
        super().__init__(store=store)
        self.payload = payload


class _NonDecoratedChildHookAttrs(_BaseAttrsAdmin):
    __slots__ = ("payload",)

    def __init__(self, store: str = "state", payload: Any = None) -> None:
        super().__init__(store=store)
        self.payload = payload

    @property
    def crypto_migration_target_identity(self) -> Any:
        return {"store": self.store, "payload": self.payload}


@attrs.define(slots=True)
class _UnsetFieldAdmin:
    shape: str
    payload: Any
    unset_value: Any = attrs.field(init=False)


class _RaisingDescriptor:
    def __get__(self, instance: Any, owner: type[Any] | None = None) -> Any:
        raise AttributeError("boom")


def _raise_attribute_error() -> Any:
    raise AttributeError("boom")


class _RaisingZeroArg:
    def __call__(self) -> Any:
        raise AttributeError("boom")


@attrs.define(slots=True)
class _HookedPropertyRaisesAttrs:
    store: str = "state"

    @property
    def crypto_migration_target_identity(self) -> Any:
        raise AttributeError("boom")


@attrs.define(slots=True)
class _HookedDescriptorRaisesAttrs:
    store: str = "state"
    crypto_migration_target_identity = _RaisingDescriptor()


class _HookedMethodRaises:
    __slots__ = ("store",)

    def __init__(self, store: str = "state") -> None:
        self.store = store

    def crypto_migration_target_identity(self) -> Any:
        raise AttributeError("boom")


class _HookedInstanceCallableRaises:
    __slots__ = ("crypto_migration_target_identity",)

    def __init__(self) -> None:
        self.crypto_migration_target_identity = _raise_attribute_error


class _HookedSlotCallableRaises:
    __slots__ = ("crypto_migration_target_identity",)

    def __init__(self) -> None:
        self.crypto_migration_target_identity = _raise_attribute_error


class _HookedClassCallableRaises:
    __slots__ = ()
    crypto_migration_target_identity = _RaisingZeroArg()


def _fingerprint(admin: Any, *, name: str = "store") -> str:
    driver = CryptoMigrationDriver(
        surfaces=(SqliteSurface(name=name, admin=admin),),
        suites=frozenset({WHOLE}),
        key=NEW,
        record_spec=RECORD_SPEC,
    )
    return driver._target_fingerprint()


def _surface_fingerprint(surface: Any) -> str:
    driver = CryptoMigrationDriver(
        surfaces=(surface,),
        suites=frozenset({WHOLE}),
        key=NEW,
        record_spec=RECORD_SPEC,
    )
    return driver._target_fingerprint()


def _surface_sequence_fingerprint(surfaces: list[SqliteSurface]) -> str:
    driver = CryptoMigrationDriver(
        surfaces=tuple(surfaces),
        suites=frozenset({WHOLE}),
        key=NEW,
        record_spec=RECORD_SPEC,
    )
    return driver._target_fingerprint()


def _assert_refused(admin: Any, *, path: str = "admin") -> None:
    with pytest.raises(CoreException) as refused:
        _fingerprint(admin)
    assert refused.value.code == UNRENDERABLE
    message = str(refused.value)
    assert f"at {path}:" in message
    assert "0x" not in message


# ----------------------- #

_ALLOWED_SHAPES = (
    "attrs_slotted",
    "attrs_plain",
    "attrs_unset",
    "attrs_decorated_subclass",
    "hook_property",
    "hook_method",
    "hook_instance",
    "nested_attrs_a",
    "nested_attrs_b",
    "nested_hook",
)

_EDGE_REFUSAL_KINDS = (
    "non_decorated_attrs_subclass",
    "non_decorated_attrs_subclass_dict",
    "nested_non_decorated_attrs_subclass",
    "hook_property_attribute_error",
    "hook_descriptor_attribute_error",
    "hook_method_attribute_error",
    "hook_instance_callable_attribute_error",
    "hook_slot_callable_attribute_error",
    "hook_class_callable_attribute_error",
    "nested_hook_property_attribute_error",
    "nested_hook_descriptor_attribute_error",
    "nested_stateful_leaf_subclass",
    "nested_mangled_leaf_subclass",
    "nested_dict_state_leaf_subclass",
)


@dataclass(frozen=True)
class _AdminSpec:
    shape: str
    payload: Any


_SPECIAL_LEAF_SPECS = (
    ("enum", _Color.RED),
    ("enum", _Color.BLUE),
    ("uuid", UID),
    ("datetime", WHEN),
    ("date", date(2026, 1, 2)),
    ("time", time(3, 4, 5)),
    ("timedelta", timedelta(seconds=7)),
    ("decimal", Decimal("1.5")),
    ("path", Path("alpha/beta")),
    ("pure_posix_path", PurePosixPath("alpha/beta")),
    ("pure_windows_path", PureWindowsPath("alpha\\beta")),
    ("ip", IPv4Address("127.0.0.1")),
    ("url", Url("https://example.com/a")),
    ("hooked_state_str_primary", _HookedStatefulStr("db", "primary")),
    ("hooked_state_str_archive", _HookedStatefulStr("db", "archive")),
    ("hooked_state_date_primary", _HookedStatefulDate(date(2026, 1, 2), "primary")),
    ("hooked_state_date_archive", _HookedStatefulDate(date(2026, 1, 2), "archive")),
    ("missing_enum_blue", _MissingColor("pseudo:BLUE")),
    ("missing_enum_green", _MissingColor("pseudo:GREEN")),
    ("hooked_stateful_enum_red", _HookedStatefulColor.RED),
    ("hooked_stateful_enum_primary", _HookedStatefulColor(("hooked", "store-primary"))),
    ("hooked_stateful_enum_archive", _HookedStatefulColor(("hooked", "store-archive"))),
)

_LEAF_SPECS = st.one_of(
    st.just(("none", None)),
    st.booleans().map(lambda value: ("bool", value)),
    st.integers(-10, 10).map(lambda value: ("int", value)),
    st.floats(min_value=-10, max_value=10, allow_nan=False, allow_infinity=False, width=32).map(
        lambda value: ("float", value)
    ),
    st.text("abcXYZ", max_size=4).map(lambda value: ("str", value)),
    st.sampled_from(_SPECIAL_LEAF_SPECS),
)

_SET_LEAF_SPECS = (
    ("none", None),
    ("int", -1),
    ("int", 0),
    ("int", 1),
    ("str", ""),
    ("str", "a"),
    ("str", "b"),
)


def _sorted_pairs(items: Mapping[Any, Any]) -> tuple[tuple[Any, Any], ...]:
    return tuple(
        sorted(
            items.items(),
            key=lambda pair: (type(pair[0]).__qualname__, str(pair[0])),
        )
    )


_MAP_DECIMAL_KEYS = st.sampled_from([Decimal("1.5"), Decimal("-2.25"), Decimal("0")])
_MAP_UUID_KEYS = st.sampled_from([UID, UUID("aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa")])


def _map_spec(kind: str, keys: Any, children: Any) -> Any:
    return st.dictionaries(keys, children, min_size=1, max_size=2).map(
        lambda mapping: (kind, _sorted_pairs(mapping))
    )


_PAYLOADS: Any = st.recursive(
    _LEAF_SPECS,
    lambda children: st.one_of(
        st.lists(children, max_size=3).map(lambda items: ("list", tuple(items))),
        st.lists(children, max_size=3).map(lambda items: ("tuple", tuple(items))),
        st.sets(st.sampled_from(_SET_LEAF_SPECS), max_size=3).map(
            lambda items: ("set", frozenset(items))
        ),
        st.sets(st.sampled_from(_SET_LEAF_SPECS), max_size=3).map(
            lambda items: ("frozenset", frozenset(items))
        ),
        _map_spec("map_int", st.integers(-3, 3), children),
        _map_spec("map_str", st.text("abcXYZ", max_size=3), children),
        _map_spec("map_decimal", _MAP_DECIMAL_KEYS, children),
        _map_spec("map_uuid", _MAP_UUID_KEYS, children),
        children.map(lambda child: ("nested_attrs_a", child)),
        children.map(lambda child: ("nested_attrs_b", child)),
        children.map(lambda child: ("nested_hook", child)),
    ),
    max_leaves=4,
)

_ADMIN_SPECS = st.builds(
    _AdminSpec,
    shape=st.sampled_from(_ALLOWED_SHAPES),
    payload=_PAYLOADS,
)


def _leaf_value(spec: tuple[str, Any]) -> Any:
    return spec[1]


def _payload_value(spec: Any, *, reverse: bool = False) -> Any:
    kind, content = spec
    if kind not in {
        "list",
        "tuple",
        "set",
        "frozenset",
        "map_int",
        "map_str",
        "map_decimal",
        "map_uuid",
        "nested_attrs_a",
        "nested_attrs_b",
        "nested_hook",
    }:
        return content
    if kind == "list":
        return [_payload_value(item, reverse=reverse) for item in content]
    if kind == "tuple":
        return tuple(_payload_value(item, reverse=reverse) for item in content)
    if kind in {"set", "frozenset"}:
        values = {_leaf_value(item) for item in content}
        return values if kind == "set" else frozenset(values)
    if kind in {"map_int", "map_str", "map_decimal", "map_uuid"}:
        items = [(key, _payload_value(value, reverse=reverse)) for key, value in content]
        if reverse:
            items.reverse()
        return dict(items)
    if kind == "nested_attrs_a":
        return _NestedAttrsA(_payload_value(content, reverse=reverse))
    if kind == "nested_attrs_b":
        return _NestedAttrsB(_payload_value(content, reverse=reverse))
    if kind == "nested_hook":
        return _NestedHook(_payload_value(content, reverse=reverse))
    raise AssertionError(kind)


def _make_admin(shape: str, payload: Any) -> Any:
    if shape == "attrs_slotted":
        return _AttrsSlotted(shape=shape, payload=payload)
    if shape == "attrs_plain":
        return _AttrsPlain(shape=shape, payload=payload)
    if shape == "attrs_unset":
        return _UnsetFieldAdmin(shape=shape, payload=payload)
    if shape == "attrs_decorated_subclass":
        return _DecoratedSubclassAttrs(store="state", payload=payload)
    if shape == "hook_property":
        return _HookedPropertyAdmin(shape=shape, payload=payload)
    if shape == "hook_method":
        return _HookedMethodAdmin(shape=shape, payload=payload)
    if shape == "hook_instance":
        return _HookedInstanceAdmin(shape=shape, payload=payload)
    if shape == "nested_attrs_a":
        return _HolderWithNestedAttrs(shape=shape, payload=_NestedAttrsA(payload))
    if shape == "nested_attrs_b":
        return _HolderWithNestedAttrs(shape=shape, payload=_NestedAttrsB(payload))
    if shape == "nested_hook":
        return _HolderWithNestedAttrs(shape=shape, payload=_NestedHook(payload))
    raise AssertionError(shape)


def _admin_object(spec: _AdminSpec, *, reverse: bool = False) -> Any:
    return _make_admin(spec.shape, _payload_value(spec.payload, reverse=reverse))


def _edge_refusal_admin(kind: str, payload: Any) -> Any:
    if kind == "non_decorated_attrs_subclass":
        return _NonDecoratedChildAttrs(store="state", payload=payload)
    if kind == "non_decorated_attrs_subclass_dict":
        return _NonDecoratedChildDictAttrs(store="state", payload=payload)
    if kind == "nested_non_decorated_attrs_subclass":
        return _AttrsSlotted(
            shape="x", payload=_NonDecoratedChildAttrs(store="state", payload=payload)
        )
    if kind == "hook_property_attribute_error":
        return _HookedPropertyRaisesAttrs(store="state")
    if kind == "hook_descriptor_attribute_error":
        return _HookedDescriptorRaisesAttrs(store="state")
    if kind == "hook_method_attribute_error":
        return _HookedMethodRaises(store="state")
    if kind == "hook_instance_callable_attribute_error":
        return _HookedInstanceCallableRaises()
    if kind == "hook_slot_callable_attribute_error":
        return _HookedSlotCallableRaises()
    if kind == "hook_class_callable_attribute_error":
        return _HookedClassCallableRaises()
    if kind == "nested_hook_property_attribute_error":
        return _AttrsSlotted(shape="x", payload=_HookedPropertyRaisesAttrs(store="state"))
    if kind == "nested_hook_descriptor_attribute_error":
        return _AttrsSlotted(shape="x", payload=_HookedDescriptorRaisesAttrs(store="state"))
    if kind == "nested_stateful_leaf_subclass":
        return _AttrsSlotted(shape="x", payload=_StatefulStr("db", "primary"))
    if kind == "nested_mangled_leaf_subclass":
        return _AttrsSlotted(shape="x", payload=_StatefulMangledStr("db", "primary"))
    if kind == "nested_dict_state_leaf_subclass":
        return _AttrsSlotted(shape="x", payload=_StatefulStr("db", "archive"))
    raise AssertionError(kind)


# Reviewer collision probes: each pair is distinct declared state whose naive rendering collides.
_COLLISION_PROBES = (
    (Decimal("1.5"), "1.5"),
    (WHEN, WHEN.isoformat()),
    (date(2026, 1, 2), date(2026, 1, 2).isoformat()),
    (time(3, 4, 5), time(3, 4, 5).isoformat()),
    (timedelta(seconds=7), 7.0),
    (UID, str(UID)),
    (Path("alpha/beta"), "alpha/beta"),
    (IPv4Address("127.0.0.1"), "127.0.0.1"),
    (Url("https://example.com/a"), "https://example.com/a"),
    (_Color.RED, "red"),
    (_MissingColor("pseudo:BLUE"), _MissingColor("pseudo:GREEN")),
    (_HookedStatefulStr("db", "primary"), _HookedStatefulStr("db", "archive")),
    ((1, 2), [1, 2]),
    (frozenset({1, 2}), {1, 2}),
    ({Decimal("1.5"): "x"}, {"1.5": "x"}),
    ({1: "a"}, {"1": "a"}),
)


def _attrs_with_extra(store: str) -> Any:
    admin = _AttrsPlain(shape="x", payload=1)
    admin.extra = store
    return admin


_REFUSED_PAYLOADS: Any = st.one_of(
    st.sampled_from(("primary", "archive")).map(lambda store: _StatefulStr("db", store)),
    st.sampled_from(("primary", "archive")).map(lambda store: _StatefulMangledStr("db", store)),
    st.sampled_from(("primary", "archive")).map(
        lambda store: _StatefulDate(date(2026, 1, 2), store)
    ),
    st.sampled_from(("primary", "archive")).map(lambda store: _StatefulPath("alpha", store=store)),
    st.sampled_from(("primary", "archive")).map(lambda store: _StatefulColor(("state", store))),
    st.sampled_from(("primary", "archive")).map(_attrs_with_extra),
    st.just(_MissingColor("nameless")),
    st.just(_StrSub("db")),
    st.just(_IntSub(1)),
    st.just(_FloatSub(1.5)),
    st.just(_DecimalSub("1.5")),
)

# ----------------------- #


@hypothesis_seed(20261230)
@settings(max_examples=1500, deadline=None)
@example(
    left=_AdminSpec(
        shape="attrs_slotted", payload=("missing_enum_blue", _MissingColor("pseudo:BLUE"))
    ),
    right=_AdminSpec(
        shape="attrs_slotted", payload=("missing_enum_green", _MissingColor("pseudo:GREEN"))
    ),
)
@example(
    left=_AdminSpec(
        shape="attrs_slotted",
        payload=(
            "hooked_stateful_enum_primary",
            _HookedStatefulColor(("hooked", "store-primary")),
        ),
    ),
    right=_AdminSpec(
        shape="attrs_slotted",
        payload=(
            "hooked_stateful_enum_archive",
            _HookedStatefulColor(("hooked", "store-archive")),
        ),
    ),
)
@given(left=_ADMIN_SPECS, right=_ADMIN_SPECS)
def test_admin_identity_property_distinct_supported_inputs_differ_and_are_deterministic(
    left: _AdminSpec, right: _AdminSpec
) -> None:
    left_first = _admin_object(left)
    left_second = _admin_object(left)
    left_fingerprint = _fingerprint(left_first)
    assert left_fingerprint == _fingerprint(left_second)

    right_first = _admin_object(right)
    right_second = _admin_object(right)
    right_fingerprint = _fingerprint(right_first)
    assert right_fingerprint == _fingerprint(right_second)

    if left != right:
        assert left_fingerprint != right_fingerprint


@hypothesis_seed(20261231)
@settings(max_examples=1000, deadline=None)
@example(payload=_StatefulStr("db", "primary"))
@example(payload=_StatefulMangledStr("db", "archive"))
@example(payload=_StatefulColor(("state", "primary")))
@example(payload=_attrs_with_extra("primary"))
@given(payload=_REFUSED_PAYLOADS)
def test_admin_identity_property_refuses_stateful_inputs_deterministically(
    payload: Any,
) -> None:
    refusals: list[tuple[str, str]] = []
    for _ in range(2):
        admin = _AttrsSlotted(shape="x", payload=payload)
        with pytest.raises(CoreException) as refused:
            _fingerprint(admin)
        assert refused.value.code == UNRENDERABLE
        assert "at admin" in str(refused.value)
        assert "0x" not in str(refused.value)
        refusals.append((refused.value.code, str(refused.value)))
    assert refusals[0] == refusals[1]


@settings(max_examples=2000, deadline=None)
@example(spec=_AdminSpec(shape="attrs_slotted", payload=("decimal", Decimal("1.5"))))
@example(spec=_AdminSpec(shape="hook_property", payload=("datetime", WHEN)))
@given(spec=_ADMIN_SPECS)
def test_allowlisted_admin_identity_is_stable_and_never_renders_addresses(
    spec: _AdminSpec,
) -> None:
    first = _admin_object(spec)
    second = _admin_object(spec)

    assert _fingerprint(first) == _fingerprint(second)

    config = _surface_config(SqliteSurface(name="store", admin=first))
    encoded = json.dumps(config, sort_keys=True)
    assert " at 0x" not in encoded


@settings(max_examples=2000, deadline=None)
@given(spec=_ADMIN_SPECS)
def test_admin_identity_ignores_mapping_and_set_insertion_order(spec: _AdminSpec) -> None:
    forward = _fingerprint(_admin_object(spec))
    reverse = _fingerprint(_admin_object(spec, reverse=True))
    assert forward == reverse


@settings(max_examples=2000, deadline=None)
@given(spec=_ADMIN_SPECS, other=_ADMIN_SPECS)
def test_distinct_allowlisted_admin_identity_means_distinct_fingerprint(
    spec: _AdminSpec, other: _AdminSpec
) -> None:
    if spec == other:
        return
    assert _fingerprint(_admin_object(spec)) != _fingerprint(_admin_object(other))


@settings(max_examples=2000, deadline=None)
@example(kind="non_decorated_attrs_subclass", payload=("str", "a"))
@example(kind="hook_property_attribute_error", payload=("none", None))
@example(kind="hook_descriptor_attribute_error", payload=("none", None))
@example(kind="nested_mangled_leaf_subclass", payload=("none", None))
@example(kind="nested_dict_state_leaf_subclass", payload=("none", None))
@given(
    kind=st.sampled_from(_EDGE_REFUSAL_KINDS),
    payload=_PAYLOADS,
)
def test_a14_edge_shapes_always_fail_closed(kind: str, payload: Any) -> None:
    admin = _edge_refusal_admin(kind, _payload_value(payload))
    path = "admin.payload" if kind.startswith("nested_") else "admin"
    _assert_refused(admin, path=path)


@settings(max_examples=2000, deadline=None)
@example(shape="attrs_slotted", pairs=[(Decimal("1.5"), "1.5")])
@example(shape="attrs_slotted", pairs=[(WHEN, WHEN.isoformat())])
@example(shape="hook_property", pairs=[(timedelta(seconds=7), 7.0)])
@example(shape="attrs_plain", pairs=[(_Color.RED, "red")])
@example(
    shape="attrs_slotted",
    pairs=[(_MissingColor("pseudo:BLUE"), _MissingColor("pseudo:GREEN"))],
)
@example(shape="hook_instance", pairs=[({Decimal("1.5"): "x"}, {"1.5": "x"})])
@given(
    shape=st.sampled_from(_ALLOWED_SHAPES),
    pairs=st.lists(st.sampled_from(_COLLISION_PROBES), min_size=1, max_size=4),
)
def test_adversarial_collision_pairs_never_render_identically(
    shape: str, pairs: list[tuple[Any, Any]]
) -> None:
    left = _make_admin(shape, tuple(left for left, _ in pairs))
    right = _make_admin(shape, tuple(right for _, right in pairs))

    left_fingerprint = _fingerprint(left)
    right_fingerprint = _fingerprint(right)
    assert left_fingerprint != right_fingerprint

    for admin in (left, right):
        config = json.dumps(_surface_config(SqliteSurface(name="store", admin=admin)))
        assert " at 0x" not in config


@settings(max_examples=2000, deadline=None)
@given(specs=st.lists(_ADMIN_SPECS, min_size=1, max_size=8))
def test_surface_sequences_are_stable_across_surface_list_permutations(
    specs: list[_AdminSpec],
) -> None:
    surfaces = [
        SqliteSurface(name=f"store-{index}", admin=_admin_object(spec))
        for index, spec in enumerate(specs)
    ]
    forward = _surface_sequence_fingerprint(surfaces)
    reverse = _surface_sequence_fingerprint(list(reversed(surfaces)))
    fresh = _surface_sequence_fingerprint(
        [
            SqliteSurface(name=f"store-{index}", admin=_admin_object(spec))
            for index, spec in enumerate(specs)
        ]
    )
    assert forward == reverse == fresh


def test_admin_identity_is_stable_across_processes_and_hash_seeds() -> None:
    script = """
import json
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from enum import Enum
from ipaddress import IPv4Address
from pathlib import PurePath
from uuid import UUID

import attrs
from pydantic_core import Url

from forze.application.contracts.crypto import KeyRef
from forze_kits.aggregates.crypto_migration import (
    CryptoMigrationDriver,
    SqliteSurface,
    crypto_migration_record_spec,
)
from forze_kits.aggregates.crypto_migration.driver import _surface_config
from tests.support.crypto_migration_conformance import WHOLE


class Color(Enum):
    RED = "red"


@attrs.define(slots=True)
class Nested:
    value: object


@attrs.define(slots=True)
class Admin:
    store: str
    tags: frozenset
    mapping: dict
    nested: Nested


admin = Admin(
    store="state",
    tags=frozenset({"alpha", "beta", "gamma", "delta"}),
    mapping={"z": 1, "a": 2, "m": 3},
    nested=Nested(
        {
            "when": datetime(2026, 1, 1, tzinfo=UTC),
            "delta": timedelta(seconds=5),
            "decimal": Decimal("2.5"),
            "path": PurePath("one/two"),
            "uuid": UUID("12345678-1234-5678-1234-567812345678"),
            "ip": IPv4Address("10.0.0.1"),
            "url": Url("https://example.com/a"),
            "color": Color.RED,
            "text": "x",
        }
    ),
)
driver = CryptoMigrationDriver(
    surfaces=(SqliteSurface(name="store", admin=admin),),
    suites=frozenset({WHOLE}),
    key=KeyRef(key_id="k2"),
    record_spec=crypto_migration_record_spec(),
)
print(driver._target_fingerprint())
print(json.dumps(_surface_config(driver.surfaces[0]), sort_keys=True))
"""
    root = Path(__file__).resolve().parents[5]
    outputs = []
    for seed in ("0", "1", "12345"):
        env = dict(os.environ)
        env["PYTHONHASHSEED"] = seed
        completed = subprocess.run(
            [sys.executable, "-c", script],
            cwd=root,
            env=env,
            capture_output=True,
            text=True,
            check=True,
        )
        assert " at 0x" not in completed.stdout
        outputs.append(completed.stdout)

    assert len(set(outputs)) == 1


# ----------------------- #


def test_refusal_matrix_refuses_every_non_allowlist_shape() -> None:
    refused = [
        None,
        True,
        1,
        1.5,
        "state",
        b"bytes",
        object(),
        [1],
        (1,),
        {1},
        frozenset({1}),
        {"store": "state"},
        MappingProxyType({"store": "state"}),
        _DictSubclass(store="state"),
        _ListSubclass([1]),
        _SetSubclass({1}),
        _PlainDict("state", 1),
        _OwnSlots("state", 1),
        _InheritedSlots("state", 1),
        _MappingBacked("state", 1),
        _PydanticAdmin(shape="state", payload=1),
        _BareCallable(),
        _RuntimeWithoutHook("state", 1),
        _UnsetSlotHook(),
        threading.Lock(),
        _GetattrBoom(),
        _RootHookDict(store="state"),
        _bare_function,
        lambda: 1,
    ]
    for admin in refused:
        _assert_refused(admin)


def test_refusal_matrix_refuses_unsupported_nested_values_by_field_path() -> None:
    cycle: list[Any] = []
    cycle.append(cycle)

    nested = [
        (_AttrsSlotted(shape="x", payload=_PlainDict("state", 1)), "admin.payload"),
        (
            _AttrsSlotted(shape="x", payload=_PydanticAdmin(shape="state", payload=1)),
            "admin.payload",
        ),
        (_AttrsSlotted(shape="x", payload=_DictSubclass(store="state")), "admin.payload"),
        (
            _AttrsSlotted(shape="x", payload=defaultdict(lambda: "a")),
            "admin.payload",
        ),
        (
            _AttrsSlotted(shape="x", payload=MappingProxyType({"store": "state"})),
            "admin.payload",
        ),
        (_AttrsSlotted(shape="x", payload=object()), "admin.payload"),
        (_AttrsSlotted(shape="x", payload=[object()]), "admin.payload[0]"),
        (_AttrsSlotted(shape="x", payload=cycle), "admin.payload[0]"),
        (
            _AttrsSlotted(shape="x", payload=_StatefulMangledStr("db", "primary")),
            "admin.payload",
        ),
        (_AttrsSlotted(shape="x", payload=_StatefulStr("db", "archive")), "admin.payload"),
        (_AttrsSlotted(shape="x", payload=_StrSub("x")), "admin.payload"),
    ]
    for admin, path in nested:
        _assert_refused(admin, path=path)

    for hook_bad in (
        _HookedBadResult(object()),
        _HookedSelf(),
    ):
        with pytest.raises(CoreException) as refused:
            _fingerprint(hook_bad)
        assert refused.value.code == UNRENDERABLE
        assert "at admin.identity:" in str(refused.value)


def test_type_tagged_leaves_and_typed_mapping_keys_never_collide() -> None:
    for left, right in _COLLISION_PROBES:
        left_admin = _AttrsSlotted(shape="x", payload=left)
        right_admin = _AttrsSlotted(shape="x", payload=right)
        assert _fingerprint(left_admin) != _fingerprint(right_admin)

    for refused in (
        _StrSub("abc"),
        _StatefulStr("db", "primary"),
        _StatefulMangledStr("db", "primary"),
        _StatefulColor(("state", "primary")),
        _MissingColor("nameless"),
        _MissingColor("pseudo:"),
    ):
        _assert_refused(_AttrsSlotted(shape="x", payload=refused), path="admin.payload")

    assert _fingerprint(_AttrsSlotted(shape="x", payload={(1, 2): "a"})) != _fingerprint(
        _AttrsSlotted(shape="x", payload={(1, 2): "b"})
    )
    with pytest.raises(CoreException) as duplicate_nan:
        _fingerprint(_AttrsSlotted(shape="x", payload={float("nan"): "a", float("nan"): "b"}))
    assert duplicate_nan.value.code == UNRENDERABLE
    with pytest.raises(CoreException) as duplicate_enum_key:
        _fingerprint(_AttrsSlotted(shape="x", payload={_Color.RED: "a", "red": "b"}))
    assert duplicate_enum_key.value.code == UNRENDERABLE


def test_hooks_are_static_zero_arg_and_use_the_strict_encoder() -> None:
    assert _fingerprint(_HookedInstanceAdmin("x", 1)) == _fingerprint(_HookedInstanceAdmin("x", 1))
    assert _fingerprint(_HookedInstanceAdmin("x", 1)) != _fingerprint(_HookedInstanceAdmin("x", 2))
    assert _fingerprint(_HookedMethodAdmin("x", 1)) == _fingerprint(_HookedMethodAdmin("x", 1))
    assert _fingerprint(_InstanceCallableHook()) == _fingerprint(_InstanceCallableHook())
    assert _fingerprint(_InstanceDictHook(1)) == _fingerprint(_InstanceDictHook(1))
    assert _fingerprint(_InstanceDictHook(1)) != _fingerprint(_InstanceDictHook(2))
    assert _fingerprint(_InstanceDictCallableHook(1)) == _fingerprint(_InstanceDictCallableHook(1))
    assert _fingerprint(_InstanceDictCallableHook(1)) != _fingerprint(_InstanceDictCallableHook(2))
    assert _fingerprint(_PlainValueHook()) == _fingerprint(_PlainValueHook())
    assert _fingerprint(_CallableClassValueHook()) == _fingerprint(_CallableClassValueHook())
    assert _fingerprint(_StaticMethodHook()) == _fingerprint(_StaticMethodHook())
    assert _fingerprint(_ClassMethodHook()) == _fingerprint(_ClassMethodHook())
    assert _fingerprint(_RuntimeWithHook("state", 1)) != _fingerprint(_RuntimeWithHook("state", 2))
    assert _fingerprint(_RuntimeWithHook("state", 1)) == _fingerprint(_RuntimeWithHook("state", 1))

    config = _surface_config(
        SqliteSurface(
            name="store",
            admin=_HookedPropertyAdmin(shape="x", payload=Decimal("1.5")),
        )
    )
    admin_config = config["admin"]
    assert set(admin_config) == {"type", "identity"}
    assert admin_config["type"] == (
        f"{_HookedPropertyAdmin.__module__}.{_HookedPropertyAdmin.__qualname__}"
    )

    decimal_config = _surface_config(
        SqliteSurface(
            name="store",
            admin=_HookedPropertyAdmin(shape="x", payload=Decimal("1.5")),
        )
    )
    string_config = _surface_config(
        SqliteSurface(
            name="store",
            admin=_HookedPropertyAdmin(shape="x", payload="1.5"),
        )
    )
    assert json.dumps(decimal_config, sort_keys=True) != json.dumps(string_config, sort_keys=True)


def test_allowlisted_attrs_includes_inherited_fields_and_nested_hooks() -> None:
    base_config = _surface_config(SqliteSurface(name="store", admin=_BaseAttrsAdmin()))
    child_config = _surface_config(
        SqliteSurface(name="store", admin=_ChildAttrsAdmin(store="state", extra="b"))
    )
    assert set(base_config["admin"]["fields"]) == {"store"}
    assert set(child_config["admin"]["fields"]) == {"extra", "store"}
    assert _fingerprint(_ChildAttrsAdmin(store="state", extra="a")) != _fingerprint(
        _ChildAttrsAdmin(store="state", extra="b")
    )
    assert _fingerprint(_AttrsSlotted(shape="x", payload=_NestedHook(1))) != _fingerprint(
        _AttrsSlotted(shape="x", payload=_NestedHook(2))
    )


def test_a14_non_decorated_attrs_subclass_is_refused_and_decorated_keeps_full_state() -> None:
    _assert_refused(_NonDecoratedChildAttrs(store="state", payload="a"))
    _assert_refused(_NonDecoratedChildAttrs(store="other", payload="b"))
    _assert_refused(_NonDecoratedChildDictAttrs(store="state", payload="a"))
    _assert_refused(_NonDecoratedChildDictAttrs(store="state", payload="b"))
    _assert_refused(
        _AttrsSlotted(shape="x", payload=_NonDecoratedChildAttrs(store="state", payload="a")),
        path="admin.payload",
    )

    assert _fingerprint(_ChildAttrsAdmin(store="state", extra="a")) != _fingerprint(
        _ChildAttrsAdmin(store="other", extra="a")
    )
    assert _fingerprint(_ChildAttrsAdmin(store="state", extra="a")) != _fingerprint(
        _ChildAttrsAdmin(store="state", extra="b")
    )
    assert _fingerprint(_DecoratedSubclassAttrs(store="state", payload=1)) != _fingerprint(
        _DecoratedSubclassAttrs(store="state", payload=2)
    )
    assert _fingerprint(_NonDecoratedChildHookAttrs(store="state", payload=1)) != _fingerprint(
        _NonDecoratedChildHookAttrs(store="state", payload=2)
    )


def test_a14_unset_attrs_field_encodes_sentinel_and_distinguishes_set_state() -> None:
    unset_a = _UnsetFieldAdmin(shape="u", payload=1)
    unset_b = _UnsetFieldAdmin(shape="u", payload=1)
    set_value = _UnsetFieldAdmin(shape="u", payload=1)
    set_value.unset_value = "set"
    set_none = _UnsetFieldAdmin(shape="u", payload=1)
    set_none.unset_value = None

    assert _fingerprint(unset_a) == _fingerprint(unset_b)
    assert (
        len(
            {
                _fingerprint(unset_a),
                _fingerprint(set_value),
                _fingerprint(set_none),
            }
        )
        == 3
    )

    config = _surface_config(SqliteSurface(name="store", admin=unset_a))
    assert config["admin"]["fields"]["unset_value"] == ["unset"]
    assert _fingerprint(_AttrsSlotted(shape="x", payload=unset_a)) != _fingerprint(
        _AttrsSlotted(shape="x", payload=set_value)
    )


def test_a14_hook_attribute_errors_are_refused_fail_closed() -> None:
    root_admins = [
        _HookedPropertyRaisesAttrs(store="state"),
        _HookedDescriptorRaisesAttrs(store="state"),
        _HookedMethodRaises(store="state"),
        _HookedInstanceCallableRaises(),
        _HookedSlotCallableRaises(),
        _HookedClassCallableRaises(),
    ]
    for admin in root_admins:
        _assert_refused(admin)
        with pytest.raises(CoreException) as refused:
            _fingerprint(admin)
        assert refused.value.code == UNRENDERABLE
        assert "boom" not in str(refused.value)

    nested_admins = [
        _AttrsSlotted(shape="x", payload=_HookedPropertyRaisesAttrs(store="state")),
        _AttrsSlotted(shape="x", payload=_HookedDescriptorRaisesAttrs(store="state")),
        _AttrsSlotted(shape="x", payload=_HookedMethodRaises(store="state")),
        _AttrsSlotted(shape="x", payload=_HookedInstanceCallableRaises()),
        _AttrsSlotted(shape="x", payload=_HookedSlotCallableRaises()),
        _AttrsSlotted(shape="x", payload=_HookedClassCallableRaises()),
    ]
    for admin in nested_admins:
        _assert_refused(admin, path="admin.payload")


def test_stateful_enum_members_do_not_collapse_to_value_only_identity() -> None:
    blue = _AttrsSlotted(shape="x", payload=_MissingColor("pseudo:BLUE"))
    green = _AttrsSlotted(shape="x", payload=_MissingColor("pseudo:GREEN"))
    assert _fingerprint(blue) != _fingerprint(green)
    assert _fingerprint(blue) == _fingerprint(
        _AttrsSlotted(shape="x", payload=_MissingColor("pseudo:BLUE"))
    )

    for store in ("primary", "archive"):
        _assert_refused(
            _AttrsSlotted(shape="x", payload=_StatefulColor(("state", store))),
            path="admin.payload",
        )
    _assert_refused(
        _AttrsSlotted(shape="x", payload=_MissingColor("nameless")),
        path="admin.payload",
    )
    _assert_refused(
        _AttrsSlotted(shape="x", payload=_MissingColor("pseudo:")),
        path="admin.payload",
    )
    malformed = object.__new__(_Color)
    _assert_refused(
        _AttrsSlotted(shape="x", payload=malformed),
        path="admin.payload",
    )

    hooked_primary = _AttrsSlotted(
        shape="x", payload=_HookedStatefulColor(("hooked", "store-primary"))
    )
    hooked_archive = _AttrsSlotted(
        shape="x", payload=_HookedStatefulColor(("hooked", "store-archive"))
    )
    assert _fingerprint(hooked_primary) != _fingerprint(hooked_archive)
    assert _fingerprint(hooked_primary) == _fingerprint(
        _AttrsSlotted(shape="x", payload=_HookedStatefulColor(("hooked", "store-primary")))
    )


def test_enum_and_attrs_slot_state_is_refused_and_unset_slots_are_ignored() -> None:
    for member in (_StringSlotColor.RED, _MangledSlotColor.RED):
        _assert_refused(_AttrsSlotted(shape="x", payload=member), path="admin.payload")
    _fingerprint(_AttrsSlotted(shape="x", payload=_UnsetSlotColor.RED))

    with_slot = _AttrsWithExtraSlot()
    with_slot.extra_slot = "hidden"
    _assert_refused(with_slot)
    _fingerprint(_AttrsWithExtraSlot())


def test_attrs_undeclared_instance_state_is_refused_not_dropped() -> None:
    first = _attrs_with_extra("primary")
    second = _attrs_with_extra("archive")
    _assert_refused(first)
    _assert_refused(second)
    _assert_refused(_AttrsSlotted(shape="x", payload=first), path="admin.payload")
    _assert_refused(_AttrsSlotted(shape="x", payload=second), path="admin.payload")


def test_leaf_subclass_state_and_identity_hooks_are_never_dropped() -> None:
    primary = _AttrsSlotted(shape="x", payload=_HookedStatefulStr("db", "primary"))
    archive = _AttrsSlotted(shape="x", payload=_HookedStatefulStr("db", "archive"))
    assert _fingerprint(primary) != _fingerprint(archive)

    date_primary = _AttrsSlotted(
        shape="x", payload=_HookedStatefulDate(date(2026, 1, 2), "primary")
    )
    date_archive = _AttrsSlotted(
        shape="x", payload=_HookedStatefulDate(date(2026, 1, 2), "archive")
    )
    assert _fingerprint(date_primary) != _fingerprint(date_archive)

    for payload in (
        _StatefulStr("db", "primary"),
        _StatefulStr("db", "archive"),
        _StatefulMangledStr("db", "primary"),
        _StatefulMangledStr("db", "archive"),
        _StrSub("db"),
        _StatefulDate(date(2026, 1, 2), "primary"),
        _StatefulPath("alpha", store="primary"),
        _StatefulPath("alpha", store="archive"),
    ):
        _assert_refused(_AttrsSlotted(shape="x", payload=payload), path="admin.payload")
    _assert_refused(
        _AttrsSlotted(shape="x", payload=_HookedSelfLeaf("db")),
        path="admin.payload.identity",
    )
    _assert_refused(
        _AttrsSlotted(shape="x", payload=_HookedSelfEnum.RED),
        path="admin.payload.identity",
    )


def test_a15_exact_type_leaves_and_stable_leaf_allowlist() -> None:
    accepted = (
        None,
        True,
        False,
        0,
        1,
        1.5,
        "alpha",
        Decimal("1.5"),
        WHEN,
        date(2026, 1, 2),
        time(3, 4, 5),
        timedelta(seconds=7),
        _Color.RED,
        _HookedColor.RED,
        UID,
        Path("alpha/beta"),
        PurePath("alpha/beta"),
        PurePosixPath("alpha/beta"),
        PureWindowsPath("alpha\\beta"),
        IPv4Address("127.0.0.1"),
        Url("https://example.com/a"),
    )
    for payload in accepted:
        _fingerprint(_AttrsSlotted(shape="x", payload=payload))

    assert _fingerprint(_AttrsSlotted(shape="x", payload=True)) != _fingerprint(
        _AttrsSlotted(shape="x", payload=1)
    )
    assert _fingerprint(
        _AttrsSlotted(shape="x", payload=PurePosixPath("alpha/beta"))
    ) != _fingerprint(_AttrsSlotted(shape="x", payload=PureWindowsPath("alpha\\beta")))
    assert _fingerprint(_AttrsSlotted(shape="x", payload=_HookedColor.RED)) != _fingerprint(
        _AttrsSlotted(shape="x", payload=_HookedColor.__members__["RED"].value)
    )

    for payload in (
        _StrSub("alpha"),
        _IntSub(1),
        _FloatSub(1.5),
        _DecimalSub("1.5"),
        _StatefulStr("db", "primary"),
        _StatefulMangledStr("db", "archive"),
    ):
        _assert_refused(_AttrsSlotted(shape="x", payload=payload), path="admin.payload")


# Byte-compat pins captured before replacing the A12 walker; existing surfaces are unedited.
DOCUMENT_SURFACE_PIN = "sha256-c1:98345aa06245f8fa809ae8309704be14c4c8d028062e9ee882e7fc8e586b1b48"
OBJECT_SURFACE_PIN = "sha256-c1:246516430d4ed501cb21e8ed1fc9b0689e8c311986005b1e08ff67a3db9e2a51"
SERIES_SURFACE_PIN = "sha256-c1:eddf87942d96f5e5ea6e6a84bec9eec662ef5f2719291244932bc2ab3f4d8114"
EXPIRY_SURFACE_PIN = "sha256-c1:48bb8ffec1efe2cc4dba25249adab1e86594bcb53936f8769aba9e9b46c4e3ca"
NOPATH_SURFACE_PIN = "sha256-c1:3f1d35b975b10665e51c36e7035035b6fad782681bf9cc123fbb4ffa4ce0c75c"


def test_existing_non_sqlite_surface_fingerprints_stay_byte_identical() -> None:
    cases = [
        (
            DocumentSurface(
                name="docs",
                query=object(),
                filters={
                    "when": WHEN,
                    "delta": timedelta(seconds=7),
                    "color": _Color.RED,
                    "keys": {3, 1, 2},
                },
            ),
            DOCUMENT_SURFACE_PIN,
        ),
        (
            ObjectSurface(name="objects", query=object(), prefix="a/b", page_size=50),
            OBJECT_SURFACE_PIN,
        ),
        (SeriesSurface(name="series", admin=object(), chunk_size=25), SERIES_SURFACE_PIN),
        (
            ExpirySurface(
                name="expiry",
                owner="sre",
                retention=timedelta(days=30),
                last_value_at=WHEN,
                old_suite_used=False,
            ),
            EXPIRY_SURFACE_PIN,
        ),
        (
            NoPathSurface(name="nopath", owner="sre", old_suite_used=True),
            NOPATH_SURFACE_PIN,
        ),
    ]
    for surface, pin in cases:
        assert _surface_fingerprint(surface) == pin
