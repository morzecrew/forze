"""A15: SQLite admin identity is an allowlist with exact-type leaves and hooks."""

from __future__ import annotations

import copy
import json
import os
import subprocess
import sys
import threading
from collections import defaultdict, deque
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from datetime import UTC, date, datetime, time, timedelta, timezone, tzinfo
from decimal import Decimal, localcontext
from enum import Enum, Flag, IntFlag, StrEnum
from ipaddress import IPv4Address, IPv4Network, IPv6Address, IPv6Network
from io import BytesIO
from pathlib import Path, PosixPath, PurePath, PurePosixPath, PureWindowsPath, WindowsPath
from types import MappingProxyType
from typing import Any
from uuid import UUID
from zoneinfo import ZoneInfo

import attrs
import pytest
from hypothesis import example, given, settings
from hypothesis import seed as hypothesis_seed
from hypothesis import strategies as st
from pydantic import BaseModel, ConfigDict
from pydantic_core import Url

from forze.application.contracts.crypto import KeyRef
from forze.base.exceptions import CoreException, exc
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
from forze_kits.aggregates.crypto_migration import driver as driver_module
from forze_kits.aggregates.crypto_migration.driver import _STABLE_LEAF_ENCODERS, _surface_config
from tests.support.crypto_migration_conformance import WHOLE

# ----------------------- #

RECORD_SPEC = crypto_migration_record_spec()
NEW = KeyRef(key_id="k2")
UNRENDERABLE = "crypto_migration.admin_identity_unrenderable"
UID = UUID("12345678-1234-5678-1234-567812345678")
WHEN = datetime(2026, 1, 2, 3, 4, 5, tzinfo=UTC)
_ABSENT = object()
TZ_NY = ZoneInfo("America/New_York")
TZ_LA = ZoneInfo("America/Los_Angeles")
TZ_UTC = ZoneInfo("UTC")


class _Color(Enum):
    RED = "red"
    BLUE = "blue"


class _OtherColor(Enum):
    RED = "red"


class _SurrogateNameEnum(Enum):
    RED = "red"

    @classmethod
    def _missing_(cls, value: Any) -> Any:
        if value == "surrogate":
            member = object.__new__(cls)
            member._name_ = "bad\ud800"
            member._value_ = "red"
            return member
        return None


class _MismatchStrEnum(StrEnum):
    def __new__(cls, base: str, value: str) -> Any:
        member = str.__new__(cls, base)
        member._name_ = "MISMATCH"
        member._value_ = value
        return member

    MISMATCH = ("base", "value")


class _MatchingStrEnum(StrEnum):
    def __new__(cls, base: str, value: str) -> Any:
        member = str.__new__(cls, base)
        member._name_ = "MATCH"
        member._value_ = value
        return member

    MATCH = ("same", "same")


class _MismatchIntEnum(int, Enum):
    def __new__(cls, base: int, value: int) -> Any:
        member = int.__new__(cls, base)
        member._name_ = "MISMATCH"
        member._value_ = value
        return member

    MISMATCH = (5, 6)


class _MatchingIntEnum(int, Enum):
    def __new__(cls, base: int, value: int) -> Any:
        member = int.__new__(cls, base)
        member._name_ = "MATCH"
        member._value_ = value
        return member

    MATCH = (5, 5)


class _MismatchFloatEnum(float, Enum):
    def __new__(cls, base: float, value: float) -> Any:
        member = float.__new__(cls, base)
        member._name_ = "MISMATCH"
        member._value_ = value
        return member

    MISMATCH = (1.5, 2.5)


class _MatchingFloatEnum(float, Enum):
    def __new__(cls, base: float, value: float) -> Any:
        member = float.__new__(cls, base)
        member._name_ = "MATCH"
        member._value_ = value
        return member

    MATCH = (1.5, 1.5)


class _FlagColor(Flag):
    RED = 1


class _IntFlagColor(IntFlag):
    RED = 1


class _CustomMixin:
    __slots__ = ("store",)


class _HookedDateMixinEnum(date, Enum):
    BASE = (date(2026, 1, 1), "v")

    def __new__(cls, base: date, value: str) -> Any:
        member = date.__new__(cls, base.year, base.month, base.day)
        object.__setattr__(member, "_name_", "RED")
        object.__setattr__(member, "_value_", value)
        return member

    @classmethod
    def _missing_(cls, value: Any) -> Any:
        if isinstance(value, tuple) and len(value) == 3:
            member = date.__new__(cls, *value)
            object.__setattr__(member, "_name_", "RED")
            object.__setattr__(member, "_value_", "v")
            return member
        return None

    @property
    def crypto_migration_target_identity(self) -> dict[str, str]:
        return {"iso": date.isoformat(self)}


def _init_base_member(base: type[Any], cls: type[Any], *args: Any, **kwargs: Any) -> Any:
    member = object.__new__(cls)
    base.__init__(member, *args, **kwargs)
    return member


def _path_base_member(cls: type[Any], variant: int) -> Any:
    member = object.__new__(cls)
    object.__setattr__(member, "_raw_paths", [f"alpha{variant}"])
    return member


def _bytearray_base_member(cls: type[Any], variant: int) -> Any:
    member = bytearray.__new__(cls)
    member.extend(b"a" if variant == 0 else b"b")
    return member


def _list_base_member(cls: type[Any], variant: int) -> Any:
    member = list.__new__(cls)
    member.append(variant)
    return member


def _dict_base_member(cls: type[Any], variant: int) -> Any:
    member = dict.__new__(cls)
    member[variant] = variant
    return member


def _set_base_member(cls: type[Any], variant: int) -> Any:
    member = set.__new__(cls)
    member.add(variant)
    return member


def _custom_base_member(cls: type[Any], variant: int) -> Any:
    member = object.__new__(cls)
    object.__setattr__(member, "store", f"store-{variant}")
    return member


_MIXIN_BASE_BUILDERS: dict[str, tuple[type[Any], Callable[[type[Any], int], Any]]] = {
    "date": (date, lambda cls, variant: date.__new__(cls, 2026, 1, 2 + variant)),
    "datetime": (
        datetime,
        lambda cls, variant: datetime.__new__(cls, 2026, 1, 2, 3, 4, 5 + variant),
    ),
    "time": (time, lambda cls, variant: time.__new__(cls, 3, 4, 5 + variant)),
    "timedelta": (
        timedelta,
        lambda cls, variant: timedelta.__new__(cls, days=1 + variant),
    ),
    "complex": (complex, lambda cls, variant: complex.__new__(cls, 1, 2 + variant)),
    "UUID": (
        UUID,
        lambda cls, variant: _init_base_member(UUID, cls, int=1 + variant),
    ),
    "Decimal": (
        Decimal,
        lambda cls, variant: Decimal.__new__(cls, f"{1 + variant}.5"),
    ),
    "PurePosixPath": (PurePosixPath, _path_base_member),
    "PureWindowsPath": (PureWindowsPath, _path_base_member),
    "PosixPath": (PosixPath, _path_base_member),
    "WindowsPath": (WindowsPath, _path_base_member),
    "IPv4Address": (
        IPv4Address,
        lambda cls, variant: _init_base_member(IPv4Address, cls, f"127.0.0.{1 + variant}"),
    ),
    "IPv6Address": (
        IPv6Address,
        lambda cls, variant: _init_base_member(IPv6Address, cls, "::1" if variant == 0 else "::2"),
    ),
    "IPv4Network": (
        IPv4Network,
        lambda cls, variant: _init_base_member(
            IPv4Network, cls, "10.0.0.0/24" if variant == 0 else "10.0.1.0/24"
        ),
    ),
    "IPv6Network": (
        IPv6Network,
        lambda cls, variant: _init_base_member(
            IPv6Network, cls, "2001:db8::/32" if variant == 0 else "2001:db9::/32"
        ),
    ),
    "Url": (
        Url,
        lambda cls, variant: Url.__new__(
            cls, "https://example.com/a" if variant == 0 else "https://example.com/b"
        ),
    ),
    "bytes": (
        bytes,
        lambda cls, variant: bytes.__new__(cls, b"a" if variant == 0 else b"b"),
    ),
    "bytearray": (bytearray, _bytearray_base_member),
    "tuple": (tuple, lambda cls, variant: tuple.__new__(cls, (variant,))),
    "list": (list, _list_base_member),
    "dict": (dict, _dict_base_member),
    "set": (set, _set_base_member),
    "frozenset": (frozenset, lambda cls, variant: frozenset.__new__(cls, {variant})),
    "custom": (_CustomMixin, _custom_base_member),
}

_D17_REFUSED_MIXIN_BASES = frozenset(
    {
        "date",
        "datetime",
        "time",
        "timedelta",
        "complex",
        "UUID",
        "Decimal",
        "PurePosixPath",
        "PureWindowsPath",
        "PosixPath",
        "WindowsPath",
        "IPv4Address",
        "IPv6Address",
        "IPv4Network",
        "IPv6Network",
        "Url",
        "bytes",
        "bytearray",
        "tuple",
        "list",
        "dict",
        "set",
        "frozenset",
        "custom",
    }
)


def _make_mixin_enum_members(
    name: str,
    base: type[Any],
    builder: Callable[[type[Any], int], Any],
) -> tuple[Any, Any]:
    enum_cls = Enum(f"_D17_{name}", {}, type=base)
    members: list[Any] = []
    for variant in (0, 1):
        member = builder(enum_cls, variant)
        object.__setattr__(member, "_name_", "RED")
        object.__setattr__(member, "_value_", "v")
        members.append(member)
    return members[0], members[1]


class _SlotNamesIterable:
    def __init__(self, names: tuple[str, ...]) -> None:
        self._names = names

    def __iter__(self) -> Any:
        return iter(self._names)


class _OneShotSlotsIterable:
    def __init__(self, names: tuple[str, ...]) -> None:
        self._names = names
        self._calls = 0

    def __iter__(self) -> Any:
        self._calls += 1
        if self._calls > 1:
            raise RuntimeError("boom")
        return iter(self._names)


class _RaisingKeysMapping(Mapping[str, str]):
    def __init__(self, names: tuple[str, ...]) -> None:
        self._names = names
        self._key_calls = 0

    def __getitem__(self, key: str) -> str:
        return "slot doc"

    def __iter__(self) -> Any:
        return iter(self._names)

    def __len__(self) -> int:
        return len(self._names)

    def keys(self) -> Any:
        self._key_calls += 1
        if self._key_calls > 1:
            raise RuntimeError("boom")
        return self._names


class _MutatingSlotsIterable:
    def __init__(self, names: tuple[str, ...]) -> None:
        self._names = names
        self._calls = 0

    def __iter__(self) -> Any:
        self._calls += 1
        if self._calls == 1:
            return iter(self._names)
        return iter(("mutated",))


class _MutatingKeysMapping(Mapping[str, str]):
    def __init__(self, names: tuple[str, ...]) -> None:
        self._names = names
        self._key_calls = 0

    def __getitem__(self, key: str) -> str:
        return "slot doc"

    def __iter__(self) -> Any:
        return iter(self._names)

    def __len__(self) -> int:
        return len(self._names)

    def keys(self) -> Any:
        self._key_calls += 1
        if self._key_calls == 1:
            return self._names
        return ("mutated",)


_LEGAL_SLOTS_FORMS = (
    "str",
    "dict",
    "mapping",
    "list",
    "tuple",
    "set",
    "frozenset",
    "generator",
    "iterable",
    "one_shot_iterable",
    "raising_mapping",
    "mutating_iterable",
    "mutating_mapping",
)

_SLOTS_FORM_BUILDERS: dict[str, Callable[[str], Any]] = {
    "str": lambda name: name,
    "dict": lambda name: {name: "slot doc"},
    "mapping": lambda name: MappingProxyType({name: "slot doc"}),
    "list": lambda name: [name],
    "tuple": lambda name: (name,),
    "set": lambda name: {name},
    "frozenset": lambda name: frozenset({name}),
    "generator": lambda name: (item for item in (name,)),
    "iterable": lambda name: _SlotNamesIterable((name,)),
    "one_shot_iterable": lambda name: _OneShotSlotsIterable((name,)),
    "raising_mapping": lambda name: _RaisingKeysMapping((name,)),
    "mutating_iterable": lambda name: _MutatingSlotsIterable((name,)),
    "mutating_mapping": lambda name: _MutatingKeysMapping((name,)),
}

_CLASS_NAMES = ("Bad", "Admin", "_Hidden", "_", "__", "___")


@dataclass(frozen=True)
class _SlotsAdminSpec:
    kind: str
    slots_form: str
    class_name: str


def _make_slots_hook_leaf(slots_form: str, class_name: str) -> Any:
    cls = type(
        class_name,
        (str,),
        {
            "__module__": __name__,
            "__slots__": _SLOTS_FORM_BUILDERS[slots_form]("state"),
        },
    )

    def identity(self: Any) -> Any:
        return {"state": self.state}

    cls.crypto_migration_target_identity = identity
    instance = str.__new__(cls, "db")
    instance.state = "state"
    return instance


def _make_slots_attrs_admin(class_name: str, slots_form: str) -> Any:
    field_name = "__state" if not class_name.strip("_") else "state"
    cls = attrs.make_class(
        class_name,
        {field_name: attrs.field(default="state")},
        slots=True,
    )
    cls.__module__ = __name__
    cls.__slots__ = _SLOTS_FORM_BUILDERS[slots_form](field_name)
    return cls()


def _make_slots_admin(spec: _SlotsAdminSpec) -> Any:
    if spec.kind == "hook_leaf":
        return _make_slots_hook_leaf(spec.slots_form, spec.class_name)
    if spec.kind == "attrs":
        return _make_slots_attrs_admin(spec.class_name, spec.slots_form)
    raise AssertionError(spec.kind)


class _HookedTz(tzinfo):
    def __init__(self, key: str) -> None:
        self.key = key

    @property
    def crypto_migration_target_identity(self) -> dict[str, str]:
        return {"tz": self.key}

    def utcoffset(self, dt: Any) -> timedelta:
        return timedelta(0)

    def dst(self, dt: Any) -> timedelta:
        return timedelta(0)

    def tzname(self, dt: Any) -> str:
        return self.key


class _PlainTz(tzinfo):
    def utcoffset(self, dt: Any) -> timedelta:
        return timedelta(0)

    def dst(self, dt: Any) -> timedelta:
        return timedelta(0)

    def tzname(self, dt: Any) -> str:
        return "plain"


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


class _DictSlotsMethodAdmin:
    __slots__ = {"store": "The store name."}

    def __init__(self, store: str) -> None:
        self.store = store

    def crypto_migration_target_identity(self) -> Any:
        return {"store": self.store}


class _DictSlotsStoredHookAdmin:
    __slots__ = {
        "crypto_migration_target_identity": "The identity hook.",
        "store": "The store name.",
    }

    def __init__(self, store: str) -> None:
        self.store = store
        self.crypto_migration_target_identity = lambda: {"store": store}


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
    def __init__(self, error_type: type[Exception] = AttributeError) -> None:
        self.error_type = error_type

    def __get__(self, instance: Any, owner: type[Any] | None = None) -> Any:
        raise self.error_type("boom")


class _RaisingFieldDescriptor:
    def __init__(self, error_type: type[Exception] = AttributeError) -> None:
        self.error_type = error_type
        self.invoked = False

    def __get__(self, instance: Any, owner: type[Any] | None = None) -> Any:
        self.invoked = True
        raise self.error_type("boom")


class _RaisingErrorCallable:
    def __init__(self, error_type: type[Exception]) -> None:
        self.error_type = error_type

    def __call__(self) -> Any:
        raise self.error_type("boom")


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


class _EqualHookKey(str):
    @property
    def crypto_migration_target_identity(self) -> dict[str, str]:
        return {"same": "key"}


class _RootHookList(list):
    crypto_migration_target_identity = "list-hook"


class _RootHookMapping(_MappingBacked):
    __slots__ = ()

    @property
    def crypto_migration_target_identity(self) -> dict[str, str]:
        return {"shape": self.shape}


class _HookedIgnoredValue:
    __slots__ = ("hook_value", "ignored")

    def __init__(self, hook_value: str, ignored: str = "a") -> None:
        self.hook_value = hook_value
        self.ignored = ignored

    @property
    def crypto_migration_target_identity(self) -> dict[str, str]:
        return {"value": self.hook_value}


@attrs.define(slots=False)
class _ShadowedFieldAdmin:
    payload: Any = attrs.field(init=False)


_ShadowedFieldAdmin.payload = _RaisingFieldDescriptor(AttributeError)


class _ProbeSlotMixin:
    __slots__ = ("probe",)


class _ProbeSlotEnum(_ProbeSlotMixin, Enum):
    RED = "red"


_ProbeSlotMixin.probe = _RaisingFieldDescriptor(TypeError)


class _DictPropertyRaises:
    @property
    def __dict__(self) -> Any:
        raise AttributeError("boom")


class _HookedDictPropertyRaises(_DictPropertyRaises):
    crypto_migration_target_identity = "hook"


def _make_hook_error_admin(kind: str, error_type: type[Exception]) -> Any:
    if kind == "property":

        @attrs.define(slots=True)
        class Admin:
            store: str = "state"

            @property
            def crypto_migration_target_identity(self) -> Any:
                raise error_type("boom")

        return Admin()

    if kind == "descriptor":

        @attrs.define(slots=True)
        class Admin:
            store: str = "state"
            crypto_migration_target_identity = _RaisingDescriptor(error_type)

        return Admin()

    if kind == "method":

        class Admin:
            __slots__ = ("store",)

            def __init__(self) -> None:
                self.store = "state"

            def crypto_migration_target_identity(self) -> Any:
                raise error_type("boom")

        return Admin()

    if kind == "dict_callable":

        class Admin:
            def __init__(self) -> None:
                self.crypto_migration_target_identity = _RaisingErrorCallable(error_type)

        return Admin()

    if kind == "slot_callable":

        class Admin:
            __slots__ = ("crypto_migration_target_identity",)

            def __init__(self) -> None:
                self.crypto_migration_target_identity = _RaisingErrorCallable(error_type)

        return Admin()

    if kind == "class_callable":

        class Admin:
            __slots__ = ()
            crypto_migration_target_identity = _RaisingErrorCallable(error_type)

        return Admin()

    raise AssertionError(kind)


def _pseudo_color(
    *,
    name: str = "PSEUDO",
    value: Any = "red",
    sort_order: Any = _ABSENT,
    objclass: Any = _ABSENT,
) -> _Color:
    member = object.__new__(_Color)
    member._name_ = name
    member._value_ = value
    if sort_order is not _ABSENT:
        member._sort_order_ = sort_order
    if objclass is not _ABSENT:
        member.__objclass__ = objclass
    return member


_PRE_CHANGE_PIN_ADMIN = _AttrsSlotted(
    shape="pin",
    payload={
        "scalars": (None, True, False, 0, 1, 1.5, "alpha"),
        "temporal": (
            datetime(2026, 1, 2, 3, 4, 5),
            time(3, 4, 5),
            date(2026, 1, 2),
            timedelta(seconds=7),
        ),
        "identity": (UID, Decimal("1.5")),
        "paths": (
            PurePosixPath("alpha/beta"),
            PureWindowsPath("alpha\\beta"),
        ),
        "ip": (
            IPv4Address("127.0.0.1"),
            IPv6Address("::1"),
            IPv4Network("10.0.0.0/24"),
            IPv6Network("2001:db8::/32"),
        ),
        "url": Url("https://example.com/a"),
        "containers": (
            [1, 2],
            (3, 4),
            {5, 6},
            frozenset({7, 8}),
            {"b": 2, "a": 1},
        ),
    },
)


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
    ("time_ny", time(12, 0, tzinfo=TZ_NY)),
    ("time_la", time(12, 0, tzinfo=TZ_LA)),
    ("time_utc_fold0", time(12, 0, tzinfo=UTC, fold=0)),
    ("time_utc_fold1", time(12, 0, tzinfo=UTC, fold=1)),
    ("time_zoneinfo_utc", time(12, 0, tzinfo=TZ_UTC)),
    ("time_naive_fold1", time(1, 30, fold=1)),
    ("datetime_naive_fold0", datetime(2026, 1, 2, 3, 4, 5)),
    ("datetime_naive_fold1", datetime(2026, 1, 2, 3, 4, 5, fold=1)),
    ("datetime_utc_fold1", datetime(2026, 1, 2, 3, 4, 5, tzinfo=UTC, fold=1)),
    ("datetime_zoneinfo_utc", datetime(2026, 1, 2, 3, 4, 5, tzinfo=TZ_UTC)),
    (
        "datetime_fixed_plus1",
        datetime(2026, 1, 2, 3, 4, 5, tzinfo=timezone(timedelta(hours=1), "A")),
    ),
    ("enum_sort_order_1", _pseudo_color(sort_order=1)),
    ("enum_sort_order_2", _pseudo_color(sort_order=2)),
    ("enum_objclass_color", _pseudo_color(objclass=_Color)),
    ("enum_objclass_other", _pseudo_color(objclass=_OtherColor)),
    ("str_mixin_match", _MatchingStrEnum.MATCH),
    ("int_mixin_match", _MatchingIntEnum.MATCH),
    ("float_mixin_match", _MatchingFloatEnum.MATCH),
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
    (time(12, 0, tzinfo=TZ_NY), time(12, 0, tzinfo=TZ_LA)),
    (time(12, 0, tzinfo=UTC), time(12, 0, tzinfo=TZ_UTC)),
    (time(12, 0, tzinfo=UTC, fold=0), time(12, 0, tzinfo=UTC, fold=1)),
    (time(1, 30, fold=0), time(1, 30, fold=1)),
    (WHEN, datetime(2026, 1, 2, 3, 4, 5, tzinfo=UTC, fold=1)),
    (WHEN, datetime(2026, 1, 2, 3, 4, 5, tzinfo=TZ_UTC)),
    (datetime(2026, 1, 2, 3, 4, 5), datetime(2026, 1, 2, 3, 4, 5, fold=1)),
    (timedelta(seconds=7), 7.0),
    (UID, str(UID)),
    (Path("alpha/beta"), "alpha/beta"),
    (IPv4Address("127.0.0.1"), "127.0.0.1"),
    (Url("https://example.com/a"), "https://example.com/a"),
    (_Color.RED, "red"),
    (_MissingColor("pseudo:BLUE"), _MissingColor("pseudo:GREEN")),
    (_pseudo_color(sort_order=1), _pseudo_color(sort_order=2)),
    (_pseudo_color(objclass=_Color), _pseudo_color(objclass=_OtherColor)),
    (_HookedStatefulStr("db", "primary"), _HookedStatefulStr("db", "archive")),
    (-0.0, 0.0),
    (True, 1),
    (1, 1.0),
    ((1, 2), [1, 2]),
    (frozenset({1, 2}), {1, 2}),
    ({Decimal("1.5"): "x"}, {"1.5": "x"}),
    ({_Color.RED: "x"}, {"red": "x"}),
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
    st.just(float("nan")),
    st.just("bad\ud800"),
    st.just(time(12, 0, tzinfo=_PlainTz())),
    st.just(_ShadowedFieldAdmin()),
    st.just(_ProbeSlotEnum.RED),
    st.just(_make_hook_error_admin("property", TypeError)),
    st.just(_make_hook_error_admin("slot_callable", TypeError)),
    st.just(_HookedDictPropertyRaises()),
)


_TIME_EQUAL_RENDER_PAIRS = (
    (time(12, 0, tzinfo=TZ_NY), time(12, 0, tzinfo=TZ_LA)),
    (time(12, 0, tzinfo=UTC), time(12, 0, tzinfo=TZ_UTC)),
    (
        time(12, 0, tzinfo=timezone(timedelta(hours=1), "A")),
        time(12, 0, tzinfo=timezone(timedelta(hours=1), "B")),
    ),
    (time(1, 30, tzinfo=UTC, fold=0), time(1, 30, tzinfo=UTC, fold=1)),
    (time(1, 30, fold=0), time(1, 30, fold=1)),
    (time(3, 4, 5), time(3, 4, 5).isoformat()),
)

_DATETIME_EQUAL_RENDER_PAIRS = (
    (
        datetime(2026, 1, 2, 3, 4, 5, tzinfo=UTC),
        datetime(2026, 1, 2, 3, 4, 5, tzinfo=TZ_UTC),
    ),
    (
        datetime(2026, 1, 2, 3, 4, 5, tzinfo=timezone(timedelta(hours=1), "A")),
        datetime(2026, 1, 2, 3, 4, 5, tzinfo=timezone(timedelta(hours=1), "B")),
    ),
    (
        datetime(2026, 1, 2, 3, 4, 5, tzinfo=UTC, fold=0),
        datetime(2026, 1, 2, 3, 4, 5, tzinfo=UTC, fold=1),
    ),
    (
        datetime(2026, 1, 2, 3, 4, 5),
        datetime(2026, 1, 2, 3, 4, 5, fold=1),
    ),
    (WHEN, WHEN.isoformat()),
)

_LARGE_TIMEDELTA_A = timedelta(days=999_999_999)
_LARGE_TIMEDELTA_B = timedelta(days=999_999_999, microseconds=1)
assert _LARGE_TIMEDELTA_A.total_seconds() == _LARGE_TIMEDELTA_B.total_seconds()

_ENUM_MIXIN_EQUAL_RENDER_STRATEGIES: dict[str, Any] = {
    "str": st.sampled_from([(_MatchingStrEnum.MATCH, "same")]),
    "int": st.sampled_from([(_MatchingIntEnum.MATCH, 5)]),
    "float": st.sampled_from([(_MatchingFloatEnum.MATCH, 1.5)]),
}

_EQUAL_RENDER_STRATEGIES: dict[str, Any] = {
    "none": st.just((None, "None")),
    "bool": st.sampled_from([(True, 1), (False, 0)]),
    "int": st.sampled_from([(1, 1.0), (0, -0.0)]),
    "float": st.sampled_from([(-0.0, 0.0), (True, 1.0)]),
    "str": st.sampled_from([("true", True), ("1", 1)]),
    "datetime": st.sampled_from(_DATETIME_EQUAL_RENDER_PAIRS),
    "date": st.sampled_from(
        [(date(2026, 1, 2), date(2026, 1, 2).isoformat()), (date(2026, 1, 2), datetime(2026, 1, 2))]
    ),
    "time": st.sampled_from(_TIME_EQUAL_RENDER_PAIRS),
    "timedelta": st.sampled_from(
        [
            (_LARGE_TIMEDELTA_A, _LARGE_TIMEDELTA_B),
            (timedelta(seconds=7), 7.0),
        ]
    ),
    "UUID": st.sampled_from([(UID, str(UID))]),
    "Decimal": st.sampled_from(
        [
            (Decimal("1.5"), "1.5"),
            (Decimal("1.5"), Decimal("1.50")),
            (Decimal("1E+2"), Decimal("100")),
        ]
    ),
    "PurePosixPath": st.sampled_from(
        [
            (PurePosixPath("alpha/beta"), "alpha/beta"),
            (PurePosixPath("alpha/beta"), PureWindowsPath("alpha\\beta")),
        ]
    ),
    "PureWindowsPath": st.sampled_from([(PureWindowsPath("alpha\\beta"), "alpha\\beta")]),
    "PosixPath": st.sampled_from([(Path("alpha/beta"), PurePosixPath("alpha/beta"))]),
    # WindowsPath is not instantiable on POSIX; its sibling path renderer pair covers the tag.
    "WindowsPath": st.sampled_from([(PureWindowsPath("alpha\\beta"), "alpha\\beta")]),
    "IPv4Address": st.sampled_from([(IPv4Address("127.0.0.1"), "127.0.0.1")]),
    "IPv6Address": st.sampled_from([(IPv6Address("::1"), "::1")]),
    "IPv4Network": st.sampled_from([(IPv4Network("10.0.0.0/24"), "10.0.0.0/24")]),
    "IPv6Network": st.sampled_from([(IPv6Network("2001:db8::/32"), "2001:db8::/32")]),
    "Url": st.sampled_from([(Url("https://example.com/a"), "https://example.com/a")]),
    "enum": st.sampled_from(
        [
            (_Color.RED, "red"),
            (_MissingColor("pseudo:BLUE"), _MissingColor("pseudo:GREEN")),
            (_pseudo_color(sort_order=1), _pseudo_color(sort_order=2)),
            (_pseudo_color(objclass=_Color), _pseudo_color(objclass=_OtherColor)),
            (_HookedStatefulStr("db", "primary"), _HookedStatefulStr("db", "archive")),
            (_HookedColor.RED, _Color.RED),
        ]
    ),
    "list": st.sampled_from([([1, 2], (1, 2)), (["a"], {"a": 1})]),
    "tuple": st.sampled_from([((1, 2), [1, 2]), ((1,), {1})]),
    "set": st.sampled_from([({1, 2}, frozenset({1, 2}))]),
    "frozenset": st.sampled_from([(frozenset({1, 2}), {1, 2})]),
    "dict": st.sampled_from([({"a": 1}, [["a", 1]]), ({"a": 1}, {"a": 1} | {"b": 2})]),
    "mapping": st.sampled_from(
        [
            ({Decimal("1.5"): "x"}, {"1.5": "x"}),
            ({_Color.RED: "x"}, {"red": "x"}),
            ({1: "x"}, {"1": "x"}),
        ]
    ),
    "attrs": st.sampled_from(
        [
            (_AttrsPlain(shape="x", payload=1), {"shape": "x", "payload": 1}),
            (_NestedHook(1), {"nested": 1}),
            (_AttrsSlotted(shape="x", payload=1), ["value", 1]),
            (_AttrsPlain(shape="x", payload=1), (1,)),
            (_AttrsPlain(shape="x", payload=1), {1}),
            (_AttrsPlain(shape="x", payload=1), frozenset({1})),
        ]
    ),
    **{
        f"enum_mixin_{name}": strategy
        for name, strategy in _ENUM_MIXIN_EQUAL_RENDER_STRATEGIES.items()
    },
}

_EQUAL_RENDER_PAIRS = st.one_of(*_EQUAL_RENDER_STRATEGIES.values())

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
@example(
    left=_AdminSpec(
        shape="attrs_slotted",
        payload=("time_ny", time(12, 0, tzinfo=TZ_NY)),
    ),
    right=_AdminSpec(
        shape="attrs_slotted",
        payload=("time_la", time(12, 0, tzinfo=TZ_LA)),
    ),
)
@example(
    left=_AdminSpec(
        shape="attrs_slotted",
        payload=("time_utc_fold0", time(12, 0, tzinfo=UTC, fold=0)),
    ),
    right=_AdminSpec(
        shape="attrs_slotted",
        payload=("time_utc_fold1", time(12, 0, tzinfo=UTC, fold=1)),
    ),
)
@example(
    left=_AdminSpec(
        shape="attrs_slotted",
        payload=("enum_sort_order_1", _pseudo_color(sort_order=1)),
    ),
    right=_AdminSpec(
        shape="attrs_slotted",
        payload=("enum_sort_order_2", _pseudo_color(sort_order=2)),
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
@example(payload=float("nan"))
@example(payload="bad\ud800")
@example(payload=_ShadowedFieldAdmin())
@example(payload=_make_hook_error_admin("property", TypeError))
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


@hypothesis_seed(20261232)
@settings(max_examples=2200, deadline=None)
@example(
    shape="attrs_slotted",
    pair=(time(12, 0, tzinfo=TZ_NY), time(12, 0, tzinfo=TZ_LA)),
)
@example(
    shape="attrs_slotted",
    pair=(time(12, 0, tzinfo=UTC), time(12, 0, tzinfo=TZ_UTC)),
)
@example(
    shape="attrs_slotted",
    pair=(time(1, 30, tzinfo=UTC, fold=0), time(1, 30, tzinfo=UTC, fold=1)),
)
@example(
    shape="attrs_slotted",
    pair=({Decimal("1.5"): "x"}, {"1.5": "x"}),
)
@example(
    shape="attrs_slotted",
    pair=({_Color.RED: "x"}, {"red": "x"}),
)
@example(
    shape="attrs_slotted",
    pair=(_pseudo_color(sort_order=1), _pseudo_color(sort_order=2)),
)
@given(
    shape=st.sampled_from(_ALLOWED_SHAPES),
    pair=_EQUAL_RENDER_PAIRS,
)
def test_equal_rendering_distinct_leaf_pairs_never_collide(
    shape: str, pair: tuple[Any, Any]
) -> None:
    left, right = pair
    left_admin = _make_admin(shape, left)
    right_admin = _make_admin(shape, right)
    left_fingerprint = _fingerprint(left_admin)
    right_fingerprint = _fingerprint(right_admin)
    assert left_fingerprint != right_fingerprint

    for admin in (left_admin, right_admin):
        config = json.dumps(_surface_config(SqliteSurface(name="store", admin=admin)))
        assert " at 0x" not in config


def test_equal_render_pair_generator_covers_every_allowlisted_kind() -> None:
    expected = {key.__name__ for key in _STABLE_LEAF_ENCODERS}
    expected |= {"none", "bool", "int", "float", "str", "enum"}
    expected |= {"list", "tuple", "set", "frozenset", "dict"}
    missing = expected - set(_EQUAL_RENDER_STRATEGIES)
    assert not missing, missing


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
from forze.base.exceptions import CoreException
from forze_kits.aggregates.crypto_migration import (
    CryptoMigrationDriver,
    SqliteSurface,
    crypto_migration_record_spec,
)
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


class StatefulKey(str):
    def __new__(cls, value, hidden):
        instance = str.__new__(cls, value)
        instance.hidden = hidden
        return instance


@attrs.define(slots=False)
class AliasAdmin:
    shape: str = "x"


@attrs.define(slots=False)
class KeyedAdmin:
    shape: str = "x"


def make_alias_admin():
    admin = AliasAdmin("shape")
    instance_dict = object.__getattribute__(admin, "__dict__")
    value = instance_dict.pop("shape")
    instance_dict[value] = value
    return admin


def make_key_state_admin(hidden):
    admin = KeyedAdmin("x")
    instance_dict = object.__getattribute__(admin, "__dict__")
    value = instance_dict.pop("shape")
    instance_dict[StatefulKey("shape", hidden)] = value
    return admin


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


class SlotNames:
    def __init__(self, names):
        self._names = names

    def __iter__(self):
        return iter(self._names)


@attrs.define(slots=True)
class LeafHolder:
    x: object


def make_opaque_hook_leaf():
    cls = type(
        "OpaqueHookLeaf",
        (str,),
        {"__module__": __name__, "__slots__": SlotNames(("state",))},
    )

    def identity(self):
        return {"state": self.state}

    cls.crypto_migration_target_identity = identity
    leaf = str.__new__(cls, "db")
    leaf.state = "state"
    return leaf


def make_opaque_attrs():
    cls = attrs.make_class(
        "OpaqueSlotsAdmin",
        {"store": attrs.field(default="state")},
        slots=True,
    )
    cls.__module__ = __name__
    cls.__qualname__ = "OpaqueSlotsAdmin"
    cls.__slots__ = SlotNames(("store",))
    return cls()


class DeletedSlotsEnum(Enum):
    __slots__ = ("store",)
    RED = "red"

    @classmethod
    def _missing_(cls, value):
        if isinstance(value, tuple) and len(value) == 1:
            member = object.__new__(cls)
            object.__setattr__(member, "_name_", "PSEUDO")
            object.__setattr__(member, "_value_", "red")
            member.store = value[0]
            return member
        return None


del DeletedSlotsEnum.__slots__


class PropertyEnum(Enum):
    RED = "red"


type.__setattr__(PropertyEnum, "_name_", property(lambda self: "SAME"))
type.__setattr__(PropertyEnum, "_value_", property(lambda self: "same"))


def target(admin):
    extra_driver = CryptoMigrationDriver(
        surfaces=(SqliteSurface(name="store", admin=admin),),
        suites=frozenset({WHOLE}),
        key=KeyRef(key_id="k2"),
        record_spec=crypto_migration_record_spec(),
    )
    return extra_driver._target_fingerprint()


def outcome(admin):
    try:
        return ["ok", target(admin)]
    except CoreException as refused:
        return ["refused", refused.code, str(refused)]


print(
    json.dumps(
        {
            "opaque_hook_leaf": outcome(make_opaque_hook_leaf()),
            "opaque_attrs": outcome(make_opaque_attrs()),
            "timedelta": outcome(LeafHolder(timedelta(days=1, seconds=2, microseconds=3))),
            "enum": outcome(LeafHolder(Color.RED)),
            "deleted_slots_enum": outcome(LeafHolder(DeletedSlotsEnum(("primary",)))),
            "property_enum": outcome(LeafHolder(PropertyEnum.RED)),
            "alias": outcome(make_alias_admin()),
            "key_state_primary": outcome(make_key_state_admin("primary")),
            "key_state_archive": outcome(make_key_state_admin("archive")),
        },
        sort_keys=True,
    )
)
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
    parsed_outputs = [json.loads(output) for output in outputs]
    for output in parsed_outputs:
        assert output["alias"][0] == "ok"
        assert output["key_state_primary"][0] == "refused"
        assert output["key_state_archive"][0] == "refused"
        assert output["key_state_primary"] == output["key_state_archive"]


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
        _Color.RED,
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
        nested_bad = _AttrsSlotted(shape="x", payload=hook_bad)
        with pytest.raises(CoreException) as nested_refused:
            _fingerprint(nested_bad)
        assert nested_refused.value.code == UNRENDERABLE
        assert "at admin.payload.identity:" in str(nested_refused.value)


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
    typed_enum = _AttrsSlotted(shape="x", payload={_Color.RED: "a", "red": "b"})
    reversed_enum = _AttrsSlotted(shape="x", payload={"red": "b", _Color.RED: "a"})
    assert _fingerprint(typed_enum) == _fingerprint(reversed_enum)
    typed_decimal = _AttrsSlotted(shape="x", payload={Decimal("1.5"): "a", "1.5": "b"})
    reversed_decimal = _AttrsSlotted(shape="x", payload={"1.5": "b", Decimal("1.5"): "a"})
    assert _fingerprint(typed_decimal) == _fingerprint(reversed_decimal)
    assert _fingerprint(typed_decimal) != _fingerprint(
        _AttrsSlotted(shape="x", payload={Decimal("1.5"): "a"})
    )
    with pytest.raises(CoreException) as duplicate_hook_key:
        _fingerprint(
            _AttrsSlotted(
                shape="x",
                payload={_EqualHookKey("a"): "x", _EqualHookKey("b"): "y"},
            )
        )
    assert duplicate_hook_key.value.code == UNRENDERABLE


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
    for member in (
        _StringSlotColor.RED,
        _MangledSlotColor.RED,
        _UnsetSlotColor.RED,
    ):
        _assert_refused(_AttrsSlotted(shape="x", payload=member), path="admin.payload")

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


def _admin_payload(admin: Any) -> Any:
    return _surface_config(SqliteSurface(name="store", admin=admin))["admin"]["fields"]["payload"]


def test_temporal_identity_encodes_timezone_and_fold() -> None:
    time_ny = _AttrsSlotted(shape="x", payload=time(12, 0, tzinfo=TZ_NY))
    time_la = _AttrsSlotted(shape="x", payload=time(12, 0, tzinfo=TZ_LA))
    assert _fingerprint(time_ny) != _fingerprint(time_la)
    assert time(12, 0, tzinfo=TZ_NY).isoformat() == time(12, 0, tzinfo=TZ_LA).isoformat()

    assert _fingerprint(_AttrsSlotted(shape="x", payload=time(12, 0, tzinfo=UTC))) != _fingerprint(
        _AttrsSlotted(shape="x", payload=time(12, 0, tzinfo=TZ_UTC))
    )
    assert _fingerprint(
        _AttrsSlotted(
            shape="x",
            payload=time(12, 0, tzinfo=UTC, fold=0),
        )
    ) != _fingerprint(
        _AttrsSlotted(
            shape="x",
            payload=time(12, 0, tzinfo=UTC, fold=1),
        )
    )
    assert _fingerprint(_AttrsSlotted(shape="x", payload=time(1, 30, fold=0))) != _fingerprint(
        _AttrsSlotted(shape="x", payload=time(1, 30, fold=1))
    )
    assert _fingerprint(
        _AttrsSlotted(
            shape="x",
            payload=datetime(2026, 1, 2, 3, 4, 5, tzinfo=UTC, fold=0),
        )
    ) != _fingerprint(
        _AttrsSlotted(
            shape="x",
            payload=datetime(2026, 1, 2, 3, 4, 5, tzinfo=UTC, fold=1),
        )
    )
    assert _fingerprint(
        _AttrsSlotted(shape="x", payload=datetime(2026, 1, 2, 3, 4, 5, fold=0))
    ) != _fingerprint(_AttrsSlotted(shape="x", payload=datetime(2026, 1, 2, 3, 4, 5, fold=1)))
    assert _fingerprint(
        _AttrsSlotted(
            shape="x",
            payload=datetime(2026, 1, 2, 3, 4, 5, tzinfo=UTC),
        )
    ) != _fingerprint(
        _AttrsSlotted(
            shape="x",
            payload=datetime(
                2026,
                1,
                2,
                3,
                4,
                5,
                tzinfo=timezone(timedelta(0), "+00:00"),
            ),
        )
    )

    hooked_a = _AttrsSlotted(shape="x", payload=time(12, 0, tzinfo=_HookedTz("a")))
    hooked_b = _AttrsSlotted(shape="x", payload=time(12, 0, tzinfo=_HookedTz("b")))
    assert _fingerprint(hooked_a) != _fingerprint(hooked_b)
    assert _fingerprint(hooked_a) == _fingerprint(
        _AttrsSlotted(shape="x", payload=time(12, 0, tzinfo=_HookedTz("a")))
    )
    _assert_refused(
        _AttrsSlotted(shape="x", payload=time(12, 0, tzinfo=_PlainTz())),
        path="admin.payload",
    )

    assert _admin_payload(_AttrsSlotted(shape="x", payload=datetime(2026, 1, 2, 3, 4, 5))) == [
        "datetime",
        "datetime.datetime",
        "2026-01-02T03:04:05",
    ]
    assert _admin_payload(_AttrsSlotted(shape="x", payload=time(3, 4, 5))) == [
        "time",
        "datetime.time",
        "03:04:05",
    ]

    aware = _admin_payload(_AttrsSlotted(shape="x", payload=WHEN))
    assert aware[:3] == [
        "datetime",
        "datetime.datetime",
        {
            "local": "2026-01-02T03:04:05",
            "fold": 0,
            "tzinfo": ["timezone", 0, 0, 0, "UTC"],
        },
    ]
    zoneinfo_payload = _admin_payload(
        _AttrsSlotted(shape="x", payload=datetime(2026, 1, 2, 3, 4, 5, tzinfo=TZ_UTC))
    )
    assert zoneinfo_payload[2]["tzinfo"] == ["zoneinfo", "UTC"]


def test_attrs_field_shadow_and_raising_storage_are_refused() -> None:
    for error_type in (AttributeError, TypeError, RuntimeError):
        descriptor = _RaisingFieldDescriptor(error_type)

        @attrs.define(slots=False)
        class RaisingAdmin:
            payload: Any = attrs.field(init=False)

        RaisingAdmin.payload = descriptor
        with pytest.raises(CoreException) as refused:
            _fingerprint(RaisingAdmin())
        assert refused.value.code == UNRENDERABLE
        assert "at admin.payload:" in str(refused.value)
        assert "boom" not in str(refused.value)
        assert descriptor.invoked is False

    invoked: list[int] = []

    def _raising_getter(self: Any) -> Any:
        invoked.append(1)
        raise AttributeError("boom")

    @attrs.define(slots=False)
    class PropertyAdmin:
        payload: Any = attrs.field(init=False)

    PropertyAdmin.payload = property(_raising_getter)
    with pytest.raises(CoreException) as refused_property:
        _fingerprint(PropertyAdmin())
    assert refused_property.value.code == UNRENDERABLE
    assert "at admin.payload:" in str(refused_property.value)
    assert "boom" not in str(refused_property.value)
    assert invoked == []

    @attrs.define(slots=False)
    class ShadowAdmin:
        payload: Any = attrs.field(init=False)

    ShadowAdmin.payload = "shadow"
    with pytest.raises(CoreException) as refused_shadow:
        _fingerprint(ShadowAdmin())
    assert refused_shadow.value.code == UNRENDERABLE
    assert "at admin.payload:" in str(refused_shadow.value)
    assert "boom" not in str(refused_shadow.value)

    @attrs.define(slots=False)
    class GenuineUnset:
        payload: Any = attrs.field(init=False)

    assert _surface_config(SqliteSurface(name="store", admin=GenuineUnset()))["admin"]["fields"][
        "payload"
    ] == ["unset"]


def test_instance_dict_and_slot_probe_errors_fail_closed() -> None:
    for admin in (_DictPropertyRaises(), _HookedDictPropertyRaises()):
        for target, path in (
            (admin, "admin"),
            (_AttrsSlotted(shape="x", payload=admin), "admin.payload"),
        ):
            with pytest.raises(CoreException) as refused:
                _fingerprint(target)
            assert refused.value.code == UNRENDERABLE
            assert f"at {path}:" in str(refused.value)
            assert "boom" not in str(refused.value)

    _assert_refused(
        _AttrsSlotted(shape="x", payload=_ProbeSlotEnum.RED),
        path="admin.payload",
    )


def test_hook_first_is_uniform_at_root_and_nested() -> None:
    for admin in (
        _HookedColor.RED,
        _HookedStatefulColor.RED,
        _HookedStatefulColor(("hooked", "store-primary")),
        _HookedStatefulStr("db", "primary"),
        _RootHookDict(store="state"),
        _RootHookList([1, 2]),
        _RootHookMapping("state", 1),
        _HookedIgnoredValue("same", "a"),
    ):
        _fingerprint(admin)

    for payload in (
        _RootHookDict(store="state"),
        _RootHookList([1, 2]),
        _RootHookMapping("state", 1),
    ):
        _fingerprint(_AttrsSlotted(shape="x", payload=payload))

    assert _fingerprint(_HookedIgnoredValue("same", "a")) == _fingerprint(
        _HookedIgnoredValue("same", "b")
    )
    assert _fingerprint(_HookedIgnoredValue("a", "a")) != _fingerprint(
        _HookedIgnoredValue("b", "a")
    )
    assert _fingerprint(
        _AttrsSlotted(shape="x", payload=_HookedIgnoredValue("same", "a"))
    ) == _fingerprint(_AttrsSlotted(shape="x", payload=_HookedIgnoredValue("same", "b")))

    for admin in (_Color.RED, time(3, 4, 5), [], {}):
        _assert_refused(admin)

    for admin in (
        _HookedBadResult(object()),
        _HookedSelf(),
        _HookedSelfLeaf("db"),
        _HookedSelfEnum.RED,
    ):
        with pytest.raises(CoreException) as refused:
            _fingerprint(admin)
        assert refused.value.code == UNRENDERABLE
        assert "at admin.identity:" in str(refused.value)


def test_dict_form_slots_resolve_identity_hooks_and_validate_names() -> None:
    for factory in (_DictSlotsMethodAdmin, _DictSlotsStoredHookAdmin):
        primary = _fingerprint(factory("db"))
        assert primary == _fingerprint(factory("db"))
        assert primary != _fingerprint(factory("archive"))
        assert _surface_config(SqliteSurface(name="store", admin=factory("db")))["admin"][
            "identity"
        ]

    class MalformedDictSlots:
        __slots__ = {"store": "The store name."}

        def __init__(self) -> None:
            self.store = "db"

        def crypto_migration_target_identity(self) -> Any:
            return {"store": self.store}

    MalformedDictSlots.__slots__ = {1: "bad slot name"}
    _assert_refused(MalformedDictSlots())


@pytest.mark.parametrize(
    "kind",
    ["property", "descriptor", "method", "dict_callable", "slot_callable", "class_callable"],
)
@pytest.mark.parametrize(
    "error_type",
    [AttributeError, TypeError, ValueError, RuntimeError, RecursionError],
)
def test_hook_error_types_are_refused_fail_closed(kind: str, error_type: type[Exception]) -> None:
    admin = _make_hook_error_admin(kind, error_type)
    for target, path in (
        (admin, "admin"),
        (_AttrsSlotted(shape="x", payload=admin), "admin.payload"),
    ):
        with pytest.raises(CoreException) as refused:
            _fingerprint(target)
        assert refused.value.code == UNRENDERABLE
        assert f"at {path}:" in str(refused.value)
        assert "boom" not in str(refused.value)


def test_nan_and_scalar_identity_edges() -> None:
    for admin, path in (
        (_AttrsSlotted(shape="x", payload=float("nan")), "admin.payload"),
        (_AttrsSlotted(shape="x", payload=[float("nan")]), "admin.payload[0]"),
        (_AttrsSlotted(shape="x", payload={"x": float("nan")}), "admin.payload[map value]"),
    ):
        with pytest.raises(CoreException) as refused:
            _fingerprint(admin)
        assert refused.value.code == UNRENDERABLE
        assert f"at {path}:" in str(refused.value)

    with pytest.raises(CoreException) as refused_root:
        _fingerprint(float("nan"))
    assert refused_root.value.code == UNRENDERABLE
    assert "at admin:" in str(refused_root.value)

    positive_inf = _AttrsSlotted(shape="x", payload=float("inf"))
    negative_inf = _AttrsSlotted(shape="x", payload=float("-inf"))
    assert _fingerprint(positive_inf) == _fingerprint(
        _AttrsSlotted(shape="x", payload=float("inf"))
    )
    assert _fingerprint(positive_inf) != _fingerprint(negative_inf)

    assert (
        len({_fingerprint(_AttrsSlotted(shape="x", payload=value)) for value in (-0.0, 0.0)}) == 2
    )
    assert (
        len({_fingerprint(_AttrsSlotted(shape="x", payload=value)) for value in (True, 1, 1.0)})
        == 3
    )


def test_deep_nesting_is_refused_not_recursionerror() -> None:
    nested: Any = 0
    for _ in range(3000):
        nested = [nested]
    admin = _AttrsSlotted(shape="x", payload=nested)
    with pytest.raises(CoreException) as refused:
        _fingerprint(admin)
    assert refused.value.code == UNRENDERABLE
    assert "at admin" in str(refused.value)
    assert "0x" not in str(refused.value)


def test_lone_surrogate_strings_fail_closed_without_unicode_error() -> None:
    for admin, path in (
        (_AttrsSlotted(shape="x", payload="bad\ud800"), "admin.payload"),
        (
            _AttrsSlotted(shape="x", payload=_SurrogateNameEnum("surrogate")),
            "admin.payload",
        ),
    ):
        with pytest.raises(CoreException) as refused:
            _fingerprint(admin)
        assert refused.value.code == UNRENDERABLE
        assert f"at {path}:" in str(refused.value)
        assert "UnicodeEncodeError" not in str(refused.value)


def test_enum_internal_state_is_encoded_and_validated() -> None:
    assert _fingerprint(
        _AttrsSlotted(shape="x", payload=_pseudo_color(sort_order=1))
    ) != _fingerprint(_AttrsSlotted(shape="x", payload=_pseudo_color(sort_order=2)))
    assert _fingerprint(
        _AttrsSlotted(shape="x", payload=_pseudo_color(objclass=_Color))
    ) != _fingerprint(_AttrsSlotted(shape="x", payload=_pseudo_color(objclass=_OtherColor)))
    assert _fingerprint(_AttrsSlotted(shape="x", payload=_pseudo_color())) == _fingerprint(
        _AttrsSlotted(shape="x", payload=_pseudo_color())
    )

    for bad in (
        _pseudo_color(sort_order=True),
        _pseudo_color(sort_order="1"),
        _pseudo_color(objclass="not-type"),
        _pseudo_color(objclass=None),
    ):
        _assert_refused(_AttrsSlotted(shape="x", payload=bad), path="admin.payload")


def test_enum_mixin_base_must_match_value() -> None:
    for member in (_MatchingStrEnum.MATCH, _MatchingIntEnum.MATCH, _MatchingFloatEnum.MATCH):
        admin = _AttrsSlotted(shape="x", payload=member)
        assert _fingerprint(admin) == _fingerprint(_AttrsSlotted(shape="x", payload=member))

    for member in (
        _MismatchStrEnum.MISMATCH,
        _MismatchIntEnum.MISMATCH,
        _MismatchFloatEnum.MISMATCH,
    ):
        _assert_refused(
            _AttrsSlotted(shape="x", payload=member),
            path="admin.payload",
        )


def _identity_outcome(admin: Any) -> tuple[str, str | None]:
    try:
        return ("accepted", _fingerprint(admin))
    except CoreException as refused:
        assert refused.code == UNRENDERABLE
        return ("refused", None)


def test_c_level_mixin_enum_pair_collision_fails_closed() -> None:
    base, builder = _MIXIN_BASE_BUILDERS["date"]
    left, right = _make_mixin_enum_members("date", base, builder)
    left_outcome = _identity_outcome(_AttrsSlotted(shape="x", payload=left))
    right_outcome = _identity_outcome(_AttrsSlotted(shape="x", payload=right))
    if left_outcome[0] == right_outcome[0] == "accepted":
        assert left_outcome[1] != right_outcome[1]
    assert left_outcome[0] == right_outcome[0] == "refused"


@pytest.mark.parametrize("name", tuple(_MIXIN_BASE_BUILDERS))
def test_every_non_scalar_enum_mixin_base_is_refused(name: str) -> None:
    base, builder = _MIXIN_BASE_BUILDERS[name]
    for member in _make_mixin_enum_members(name, base, builder):
        _assert_refused(
            _AttrsSlotted(shape="x", payload=member),
            path="admin.payload",
        )


def test_hook_bearing_c_level_mixin_enum_is_accepted_via_hook() -> None:
    left = _HookedDateMixinEnum((2026, 1, 2))
    right = _HookedDateMixinEnum((2026, 1, 3))
    left_admin = _AttrsSlotted(shape="x", payload=left)
    right_admin = _AttrsSlotted(shape="x", payload=right)
    assert _fingerprint(left_admin) != _fingerprint(right_admin)
    assert _fingerprint(left_admin) == _fingerprint(
        _AttrsSlotted(shape="x", payload=_HookedDateMixinEnum((2026, 1, 2)))
    )


def test_flag_intflag_strenum_and_pseudo_members_remain_supported() -> None:
    for member in (
        _FlagColor.RED,
        _IntFlagColor.RED,
        _MatchingStrEnum.MATCH,
        _MatchingIntEnum.MATCH,
        _MatchingFloatEnum.MATCH,
        _MissingColor("pseudo:BLUE"),
    ):
        _fingerprint(_AttrsSlotted(shape="x", payload=member))
    assert _fingerprint(
        _AttrsSlotted(shape="x", payload=_MissingColor("pseudo:BLUE"))
    ) != _fingerprint(_AttrsSlotted(shape="x", payload=_MissingColor("pseudo:GREEN")))


@hypothesis_seed(20261233)
@settings(max_examples=300, deadline=None)
@example(name="date")
@example(name="datetime")
@example(name="complex")
@given(name=st.sampled_from(tuple(_MIXIN_BASE_BUILDERS)))
def test_adversarial_mixin_base_collision_pairs_are_refused_or_distinct(
    name: str,
) -> None:
    base, builder = _MIXIN_BASE_BUILDERS[name]
    left, right = _make_mixin_enum_members(name, base, builder)
    outcomes = [
        _identity_outcome(_AttrsSlotted(shape="x", payload=member)) for member in (left, right)
    ]
    if outcomes[0][0] == outcomes[1][0] == "accepted":
        assert outcomes[0][1] != outcomes[1][1]


def test_enum_mixin_generator_covers_every_mixin_base() -> None:
    admitted = {base.__name__ for base in driver_module._ENUM_MIXIN_TYPES}
    assert admitted <= set(_ENUM_MIXIN_EQUAL_RENDER_STRATEGIES)
    assert set(_MIXIN_BASE_BUILDERS) == set(_D17_REFUSED_MIXIN_BASES)


@settings(max_examples=200, deadline=None)
@example(spec=_SlotsAdminSpec(kind="hook_leaf", slots_form="set", class_name="Bad"))
@example(spec=_SlotsAdminSpec(kind="hook_leaf", slots_form="mapping", class_name="_"))
@example(spec=_SlotsAdminSpec(kind="attrs", slots_form="tuple", class_name="___"))
@given(
    spec=st.builds(
        _SlotsAdminSpec,
        kind=st.sampled_from(("hook_leaf", "attrs")),
        slots_form=st.sampled_from(_LEGAL_SLOTS_FORMS),
        class_name=st.sampled_from(_CLASS_NAMES),
    )
)
def test_slots_form_and_class_name_adversarial_admins_are_accepted(
    spec: _SlotsAdminSpec,
) -> None:
    admin = _make_slots_admin(spec)
    first = _fingerprint(admin)
    assert _fingerprint(admin) == first
    fresh = _make_slots_admin(spec)
    assert _fingerprint(fresh) == first
    assert _fingerprint(fresh) == first


@pytest.mark.parametrize("slots_form", _LEGAL_SLOTS_FORMS)
@pytest.mark.parametrize("class_name", _CLASS_NAMES)
def test_every_legal_slots_form_and_class_name_admits_a_hook_leaf(
    slots_form: str, class_name: str
) -> None:
    admin = _make_slots_hook_leaf(slots_form, class_name)
    first = _fingerprint(admin)
    assert _fingerprint(admin) == first
    assert _fingerprint(_make_slots_hook_leaf(slots_form, class_name)) == first


def test_slots_form_generator_covers_every_legal_slots_form() -> None:
    assert set(_SLOTS_FORM_BUILDERS) == set(_LEGAL_SLOTS_FORMS)
    for form, build in _SLOTS_FORM_BUILDERS.items():
        cls = type(f"SlotsForm_{form}", (), {"__slots__": build("state")})
        members, _getsets = driver_module._stored_descriptors(cls)
        assert any(name == "state" for _cls, name, _descriptor in members)
    for form in _LEGAL_SLOTS_FORMS:
        for kind in ("hook_leaf", "attrs"):
            spec = _SlotsAdminSpec(kind=kind, slots_form=form, class_name="SlotsMeta")
            admin = _make_slots_admin(spec)
            first = _fingerprint(admin)
            assert _fingerprint(admin) == first
            assert _fingerprint(_make_slots_admin(spec)) == first


def test_one_shot_iterable_and_raising_mapping_slots_are_deterministic() -> None:
    for form, class_name in (
        ("one_shot_iterable", "OneShot"),
        ("raising_mapping", "MappingAdmin"),
    ):
        admin = _make_slots_hook_leaf(form, class_name)
        first = _fingerprint(admin)
        assert _fingerprint(admin) == first
        assert _fingerprint(_make_slots_hook_leaf(form, class_name)) == first


def test_mutating_attrs_slots_are_deterministic() -> None:
    for form in ("mutating_iterable", "mutating_mapping"):
        admin = _make_slots_attrs_admin("MutatingAttrsAdmin", form)
        first = _fingerprint(admin)
        assert _fingerprint(admin) == first
        assert _fingerprint(_make_slots_attrs_admin("MutatingAttrsAdmin", form)) == first


def test_inherited_duplicate_slots_are_not_dropped() -> None:
    class InheritedSlotBase:
        __slots__ = ("store",)

    class InheritedSlotMiddle(InheritedSlotBase):
        __slots__ = ("store",)

    @attrs.define(slots=True)
    class InheritedSlotAdmin(InheritedSlotMiddle):
        store: str = "visible"

    admin = InheritedSlotAdmin()
    first = _fingerprint(admin)
    assert _fingerprint(InheritedSlotAdmin()) == first

    hidden = InheritedSlotAdmin()
    InheritedSlotMiddle.store.__set__(hidden, "archive")
    _assert_refused(hidden)


def test_top_level_attrs_scalar_leaf_and_container_subclasses_are_refused() -> None:
    @attrs.define(init=False, slots=False)
    class StrAdmin(str):
        pass

    @attrs.define(init=False, slots=False)
    class DateAdmin(date):
        pass

    @attrs.define(init=False, slots=False)
    class ListAdmin(list):
        pass

    @attrs.define(init=False, slots=False)
    class DictAdmin(dict):
        pass

    list_admin = list.__new__(ListAdmin)
    list_admin.append(1)
    dict_admin = dict.__new__(DictAdmin)
    dict_admin["a"] = 1
    for admin in (
        str.__new__(StrAdmin, "store-a"),
        str.__new__(StrAdmin, "store-b"),
        date.__new__(DateAdmin, 2026, 1, 2),
        list_admin,
        dict_admin,
    ):
        _assert_refused(admin)

    @attrs.define(init=False, slots=False)
    class HookedStrAdmin(str):
        @property
        def crypto_migration_target_identity(self) -> dict[str, str]:
            return {"value": str.__str__(self)}

    left = str.__new__(HookedStrAdmin, "store-a")
    right = str.__new__(HookedStrAdmin, "store-b")
    assert _fingerprint(left) != _fingerprint(right)


def test_hostile_attrs_metadata_and_type_metadata_fail_closed_deterministically() -> None:
    @attrs.define(slots=True)
    class MetadataAdmin:
        store: str = "state"

    raw_attrs = MetadataAdmin.__dict__["__attrs_attrs__"]

    class _OneShotMetadata:
        def __init__(self, raw: Any) -> None:
            self.raw = raw
            self.calls = 0

        def __iter__(self) -> Any:
            self.calls += 1
            if self.calls > 4:
                raise RuntimeError("boom")
            return iter(self.raw)

    MetadataAdmin.__attrs_attrs__ = _OneShotMetadata(raw_attrs)
    metadata_refusals: list[str] = []
    for _ in range(2):
        with pytest.raises(CoreException) as refused_metadata:
            _fingerprint(MetadataAdmin())
        assert refused_metadata.value.code == UNRENDERABLE
        assert "at admin:" in str(refused_metadata.value)
        metadata_refusals.append(str(refused_metadata.value))
    assert metadata_refusals[0] == metadata_refusals[1]

    class RaisingModuleMeta(type):
        @property
        def __module__(cls) -> str:
            raise RuntimeError("boom")

    class RaisingModuleLeaf(str, metaclass=RaisingModuleMeta):
        __slots__ = ("state",)

        def crypto_migration_target_identity(self) -> dict[str, str]:
            return {"state": self.state}

    module_reads = {"count": 0}

    class MutatingModuleMeta(type):
        @property
        def __module__(cls) -> str:
            module_reads["count"] += 1
            return f"dynamic{module_reads['count']}"

    class MutatingModuleLeaf(str, metaclass=MutatingModuleMeta):
        __slots__ = ("state",)

        def crypto_migration_target_identity(self) -> dict[str, str]:
            return {"state": self.state}

    qualname_reads = {"count": 0}

    class MutatingQualnameMeta(type):
        def __getattribute__(cls, name: str) -> Any:
            if name == "__qualname__":
                qualname_reads["count"] += 1
                return f"Q{qualname_reads['count']}"
            return super().__getattribute__(name)

    class MutatingQualnameLeaf(str, metaclass=MutatingQualnameMeta):
        __slots__ = ("state",)

        def crypto_migration_target_identity(self) -> dict[str, str]:
            return {"state": self.state}

    leaves = []
    for cls in (RaisingModuleLeaf, MutatingModuleLeaf, MutatingQualnameLeaf):
        leaf = str.__new__(cls, "db")
        leaf.state = "state"
        leaves.append(leaf)
    for leaf in leaves:
        for _ in range(2):
            with pytest.raises(CoreException) as refused_name:
                _fingerprint(leaf)
            assert refused_name.value.code == UNRENDERABLE
            assert "at admin:" in str(refused_name.value)

    class NonStrModuleLeaf(str):
        __slots__ = ("state",)

        def crypto_migration_target_identity(self) -> dict[str, str]:
            return {"state": self.state}

    type.__setattr__(NonStrModuleLeaf, "__module__", 123)
    non_str_module_leaf = str.__new__(NonStrModuleLeaf, "db")
    non_str_module_leaf.state = "state"
    for _ in range(2):
        with pytest.raises(CoreException) as refused_non_str_name:
            _fingerprint(non_str_module_leaf)
        assert refused_non_str_name.value.code == UNRENDERABLE
        assert "at admin:" in str(refused_non_str_name.value)


def test_invalid_builtin_slots_refuse_even_with_instance_dict_hook() -> None:
    class InvalidSlotsInstanceHook:
        __slots__ = ("__dict__", "state")

        def __init__(self) -> None:
            self.state = "state"
            self.crypto_migration_target_identity = lambda: {"state": self.state}

    InvalidSlotsInstanceHook.__slots__ = 123
    _assert_refused(InvalidSlotsInstanceHook())


def test_invalid_slots_hook_probe_errors_fail_closed(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    class InvalidSlotsNoHook:
        __slots__ = ("state",)

    InvalidSlotsNoHook.__slots__ = 123
    original = driver_module.inspect.getattr_static

    def _raise_for_hook(*args: Any, **kwargs: Any) -> Any:
        if (
            len(args) > 1
            and args[0] is InvalidSlotsNoHook
            and args[1] == driver_module._ADMIN_IDENTITY_HOOK
        ):
            raise RuntimeError("boom")
        return original(*args, **kwargs)

    monkeypatch.setattr(driver_module.inspect, "getattr_static", _raise_for_hook)
    with pytest.raises(CoreException) as refused:
        _fingerprint(_AttrsSlotted(shape="x", payload=InvalidSlotsNoHook()))
    assert refused.value.code == UNRENDERABLE
    assert "at admin.payload:" in str(refused.value)
    assert "boom" not in str(refused.value)


def test_marker_and_extra_slot_descriptors_are_handled() -> None:
    class DonorSlots:
        __slots__ = ("other",)

    class ExtraSlotDescriptor:
        __slots__ = ("state",)

    type.__setattr__(ExtraSlotDescriptor, "extra", DonorSlots.__dict__["other"])
    _assert_refused(ExtraSlotDescriptor())

    class MarkerSlots:
        __slots__ = _SlotNamesIterable(("state",))

    type.__setattr__(MarkerSlots, "__weakref__", DonorSlots.__dict__["other"])
    members, _getsets = driver_module._stored_descriptors(MarkerSlots)
    assert [name for _cls, name, _descriptor in members] == ["state"]


def test_detectable_custom_slot_shadow_and_borrowed_descriptor_fail_closed() -> None:
    class CustomShadowBase:
        __slots__ = _SlotNamesIterable(("probe",))

    @attrs.define(slots=True)
    class CustomShadowAdmin(CustomShadowBase):
        shape: str = "x"

    CustomShadowAdmin.probe = _RaisingFieldDescriptor(AttributeError)
    _assert_refused(CustomShadowAdmin())

    class BorrowedSlotBase:
        __slots__ = _SlotNamesIterable(("state",))

    class BorrowedSlotDonor:
        __slots__ = ("other",)

    type.__setattr__(BorrowedSlotBase, "extra", BorrowedSlotDonor.__dict__["other"])
    borrowed = BorrowedSlotBase()
    driver_module._static_slots_gate(borrowed, "admin")
    with pytest.raises(CoreException) as refused:
        driver_module._prove_stored_state(
            borrowed,
            "admin",
            frozenset({"state"}),
            [],
            enum_mode=False,
        )
    assert refused.value.code == UNRENDERABLE
    assert "at admin:" in str(refused.value)


def test_hostile_attrs_field_metadata_and_field_helpers_fail_closed() -> None:
    @attrs.define(slots=True)
    class FieldAdmin:
        store: str = "state"

    field = FieldAdmin.__dict__["__attrs_attrs__"][0]
    deleted_name_field = copy.copy(field)
    object.__delattr__(deleted_name_field, "name")
    invalid_name_field = copy.copy(field)
    object.__setattr__(invalid_name_field, "name", "bad name")
    non_str_name_field = copy.copy(field)
    object.__setattr__(non_str_name_field, "name", 123)

    for name, raw_fields in (
        ("NonFieldMetadata", (object(),)),
        ("DeletedNameMetadata", (deleted_name_field,)),
        ("InvalidNameMetadata", (invalid_name_field,)),
        ("NonStrNameMetadata", (non_str_name_field,)),
        ("DuplicateNameMetadata", (field, field)),
    ):
        cls = type(name, (), {"__slots__": (), "__attrs_attrs__": raw_fields})
        _assert_refused(cls())

    for blocked_field in (object(), deleted_name_field, non_str_name_field):
        with pytest.raises(CoreException) as refused:
            driver_module._read_attrs_field(
                FieldAdmin(),
                blocked_field,
                "admin.store",
            )
        assert refused.value.code == UNRENDERABLE
        assert "at admin.store:" in str(refused.value)


def test_all_underscore_class_private_slot_matches_cpython_mangling() -> None:
    @attrs.define(slots=True)
    class ___:
        __state: str = "state"

    first = ___()
    second = ___("archive")
    assert _fingerprint(first) == _fingerprint(___())
    assert _fingerprint(first) != _fingerprint(second)
    config = _surface_config(SqliteSurface(name="store", admin=first))["admin"]
    assert set(config["fields"]) == {"__state"}


def test_shadowed_private_slots_are_refused_using_stored_names() -> None:
    class ShadowedPrivate:
        __slots__ = ("__state",)

    ShadowedPrivate._ShadowedPrivate__state = _RaisingFieldDescriptor(AttributeError)
    _assert_refused(
        _AttrsSlotted(shape="x", payload=ShadowedPrivate()),
        path="admin.payload",
    )

    class ___:
        __slots__ = ("__state",)

    ___.__state = _RaisingFieldDescriptor(AttributeError)
    _assert_refused(
        _AttrsSlotted(shape="x", payload=___()),
        path="admin.payload",
    )


def test_none_slots_declaration_is_refused() -> None:
    class NoneSlots:
        __slots__ = ()

    NoneSlots.__slots__ = None
    _assert_refused(
        _AttrsSlotted(shape="x", payload=NoneSlots()),
        path="admin.payload",
    )

    class InvalidNameSlots:
        __slots__ = ()

    InvalidNameSlots.__slots__ = ("not an identifier",)
    _assert_refused(
        _AttrsSlotted(shape="x", payload=InvalidNameSlots()),
        path="admin.payload",
    )


def test_refusal_messages_are_utf8_encodable_with_surrogate_type_names() -> None:
    SurrogateAdmin = type("SurrogateAdmin", (), {"__slots__": ()})
    SurrogateAdmin.__qualname__ = "Surrogate\ud800"
    for admin, path in (
        (SurrogateAdmin(), "admin"),
        (_AttrsSlotted(shape="x", payload=SurrogateAdmin()), "admin.payload"),
    ):
        with pytest.raises(CoreException) as refused:
            _fingerprint(admin)
        message = str(refused.value)
        assert refused.value.code == UNRENDERABLE
        assert f"at {path}:" in message
        assert message.encode("utf-8")
        assert "\\ud800" in message


def test_validate_utf8_rejects_non_string() -> None:
    with pytest.raises(CoreException) as refused:
        driver_module._validate_utf8(123, "admin", object())
    assert refused.value.code == UNRENDERABLE
    assert "at admin:" in str(refused.value)


def test_instance_dict_helper_rejects_borrowed_and_class_dicts() -> None:
    class Plain:
        pass

    borrowed = Plain.__dict__["__dict__"]

    class Borrowed:
        __dict__ = borrowed

    with pytest.raises(CoreException) as refused_borrowed:
        _fingerprint(_AttrsSlotted(shape="x", payload=Borrowed()))
    assert refused_borrowed.value.code == UNRENDERABLE
    assert "at admin.payload:" in str(refused_borrowed.value)
    assert "instance __dict__ is unreadable" in str(refused_borrowed.value)

    with pytest.raises(CoreException) as refused_class:
        _fingerprint(_AttrsSlotted(shape="x", payload=_Color))
    assert refused_class.value.code == UNRENDERABLE
    assert "at admin.payload:" in str(refused_class.value)
    assert "instance __dict__ is unreadable" in str(refused_class.value)


def test_malformed_and_shadowed_slots_fail_closed() -> None:
    class UnsetExtraMixin:
        __slots__ = ("probe",)

    @attrs.define(slots=True)
    class UnsetExtraAttrs(UnsetExtraMixin):
        shape: str = "x"

    _fingerprint(UnsetExtraAttrs())

    class ListSlots:
        __slots__ = ["probe"]

    _assert_refused(
        _AttrsSlotted(shape="x", payload=ListSlots()),
        path="admin.payload",
    )

    class BadSlots:
        __slots__ = ()

    BadSlots.__slots__ = 123
    _assert_refused(
        _AttrsSlotted(shape="x", payload=BadSlots()),
        path="admin.payload",
    )
    BadSlots.__slots__ = (1,)
    _assert_refused(
        _AttrsSlotted(shape="x", payload=BadSlots()),
        path="admin.payload",
    )

    class ShadowedSlotMixin:
        __slots__ = ("probe",)

    class ShadowedSlotEnum(ShadowedSlotMixin, Enum):
        RED = "red"

    ShadowedSlotMixin.probe = _RaisingFieldDescriptor(AttributeError)
    _assert_refused(
        _AttrsSlotted(shape="x", payload=ShadowedSlotEnum.RED),
        path="admin.payload",
    )

    class ShadowedAttrsMixin:
        __slots__ = ("probe",)

    @attrs.define(slots=True)
    class ShadowedAttrs(ShadowedAttrsMixin):
        shape: str = "x"

    for error_type in (AttributeError, TypeError):
        ShadowedAttrsMixin.probe = _RaisingFieldDescriptor(error_type)
        _assert_refused(ShadowedAttrs(), path="admin")


def test_attrs_storage_helper_error_paths_fail_closed(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    original = driver_module.inspect.getattr_static

    def _raise_for_payload(*args: Any, **kwargs: Any) -> Any:
        if len(args) > 1 and args[1] == "payload":
            raise RuntimeError("boom")
        return original(*args, **kwargs)

    monkeypatch.setattr(driver_module.inspect, "getattr_static", _raise_for_payload)
    with pytest.raises(CoreException) as refused_static:
        _fingerprint(_AttrsSlotted(shape="x", payload=1))
    assert refused_static.value.code == UNRENDERABLE
    assert "at admin.payload:" in str(refused_static.value)
    assert "boom" not in str(refused_static.value)
    monkeypatch.setattr(driver_module.inspect, "getattr_static", original)

    @attrs.define(slots=True)
    class MalformedSlotsAdmin:
        payload: Any = attrs.field(init=False)

    MalformedSlotsAdmin.__slots__ = 123
    malformed = MalformedSlotsAdmin()
    field = attrs.fields(type(malformed))[0]
    with pytest.raises(CoreException) as refused_field:
        driver_module._read_attrs_field(malformed, field, "admin.payload")
    assert refused_field.value.code == UNRENDERABLE
    assert "at admin.payload:" in str(refused_field.value)

    with pytest.raises(CoreException) as refused_state:
        driver_module._static_slots_gate(malformed, "admin")
    assert refused_state.value.code == UNRENDERABLE
    assert "at admin:" in str(refused_state.value)

    @attrs.define(slots=True)
    class BorrowedField:
        x: Any = attrs.field(init=False)

    @attrs.define(slots=True)
    class DonorField:
        y: Any = attrs.field(init=False)

    BorrowedField.x = DonorField.__dict__["y"]
    with pytest.raises(CoreException) as refused_borrowed_field:
        _fingerprint(BorrowedField())
    assert refused_borrowed_field.value.code == UNRENDERABLE
    assert "at admin.x:" in str(refused_borrowed_field.value)

    @attrs.define(slots=True)
    class DeletedField:
        payload: Any = attrs.field(init=False)

    del DeletedField.payload
    _assert_refused(DeletedField(), path="admin.payload")


def test_state_scan_static_error_fails_closed(monkeypatch: pytest.MonkeyPatch) -> None:
    original = driver_module.inspect.getattr_static

    def _raise_for_extra_slot(*args: Any, **kwargs: Any) -> Any:
        if len(args) > 1 and args[1] == "extra_slot":
            raise RuntimeError("boom")
        return original(*args, **kwargs)

    monkeypatch.setattr(driver_module.inspect, "getattr_static", _raise_for_extra_slot)
    with pytest.raises(CoreException) as refused:
        _fingerprint(_AttrsWithExtraSlot())
    assert refused.value.code == UNRENDERABLE
    assert "at admin:" in str(refused.value)
    assert "boom" not in str(refused.value)


def test_sse_helper_exception_paths_fail_closed(monkeypatch: pytest.MonkeyPatch) -> None:
    def _boom(*args: Any, **kwargs: Any) -> Any:
        raise RuntimeError("boom")

    class MinimalMeta(type):
        pass

    class MetaAdmin(metaclass=MinimalMeta):
        pass

    with monkeypatch.context() as patch:
        patch.setattr(driver_module, "_safe_mro", _boom)
        assert driver_module._stored_qualified_type_name(MetaAdmin) is None

    with monkeypatch.context() as patch:
        patch.setattr(driver_module, "_safe_mro", lambda _cls: (MinimalMeta,))
        assert driver_module._stored_qualified_type_name(MetaAdmin).endswith("MetaAdmin")
        assert driver_module._stored_qualified_type_name(object()) is None

    with monkeypatch.context() as patch:
        patch.setattr(driver_module, "_stored_qualified_type_name", _boom)
        assert driver_module._qualified_type_name(MetaAdmin) == "<unreadable type>"

    assert driver_module._stored_qualified_type_name(object()) is None

    admin = _AttrsSlotted(shape="x", payload=1)
    with monkeypatch.context() as patch:
        patch.setattr(driver_module, "_validate_builtin_declarations", _boom)
        with pytest.raises(CoreException) as refused:
            driver_module._static_slots_gate(admin, "admin")
        assert refused.value.code == UNRENDERABLE
    with monkeypatch.context() as patch:
        patch.setattr(driver_module, "_validate_builtin_declarations", lambda _t: None)
        patch.setattr(driver_module, "_safe_mro", _boom)
        with pytest.raises(CoreException) as refused:
            driver_module._static_slots_gate(admin, "admin")
        assert refused.value.code == UNRENDERABLE
    with monkeypatch.context() as patch:
        patch.setattr(driver_module, "_validate_builtin_declarations", lambda _t: None)
        patch.setattr(driver_module, "_heap_type", _boom)
        with pytest.raises(CoreException) as refused:
            driver_module._static_slots_gate(admin, "admin")
        assert refused.value.code == UNRENDERABLE

    with monkeypatch.context() as patch:
        patch.setattr(driver_module, "_attrs_field_names", _boom)
        assert driver_module._missing_attrs_field_path(admin, "admin") == "admin"
    with monkeypatch.context() as patch:
        patch.setattr(driver_module.inspect, "getattr_static", _boom)
        assert driver_module._missing_attrs_field_path(admin, "admin") == "admin.payload"

    @attrs.define(slots=True)
    class DeletedPathAdmin:
        payload: Any = attrs.field(init=False)

    del DeletedPathAdmin.payload
    deleted = DeletedPathAdmin()
    with monkeypatch.context() as patch:
        patch.setattr(driver_module, "_instance_dict", _boom)
        assert driver_module._missing_attrs_field_path(deleted, "admin") == "admin.payload"
    with monkeypatch.context() as patch:
        patch.setattr(driver_module, "_instance_dict", lambda _value, _path: {"payload": 1})
        assert driver_module._missing_attrs_field_path(deleted, "admin") == "admin"

    class DuplicateBase:
        __slots__ = ("store",)

    class DuplicateChild(DuplicateBase):
        __slots__ = ("store",)

    members, getsets = driver_module._stored_descriptors(DuplicateChild)
    assert [name for _cls, name, _descriptor in members] == ["store", "store"]
    assert len({descriptor for _cls, _name, descriptor in members}) == 2
    assert not getsets

    with monkeypatch.context() as patch:
        patch.setattr(driver_module, "_safe_mro", _boom)
        with pytest.raises(CoreException) as refused:
            driver_module._instance_dict(admin, "admin")
        assert refused.value.code == UNRENDERABLE
    with monkeypatch.context() as patch:
        patch.setattr(driver_module, "_instance_dict", _boom)
        with pytest.raises(CoreException) as refused:
            driver_module._admin_hook(admin, "admin")
        assert refused.value.code == UNRENDERABLE
    with monkeypatch.context() as patch:
        patch.setattr(driver_module, "_instance_dict", lambda _value, _path: None)
        patch.setattr(driver_module, "_safe_mro", _boom)
        with pytest.raises(CoreException) as refused:
            driver_module._admin_hook(admin, "admin")
        assert refused.value.code == UNRENDERABLE


def test_sse_state_and_attrs_helper_exception_paths_fail_closed(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    def _boom(*args: Any, **kwargs: Any) -> Any:
        raise RuntimeError("boom")

    admin = _AttrsSlotted(shape="x", payload=1)
    for attribute in ("_stored_descriptors", "_heap_type"):
        with monkeypatch.context() as patch:
            patch.setattr(driver_module, attribute, _boom)
            with pytest.raises(CoreException) as refused:
                driver_module._prove_stored_state(
                    admin,
                    "admin",
                    frozenset({"shape", "payload"}),
                    [1, "x"],
                    enum_mode=False,
                )
            assert refused.value.code == UNRENDERABLE

    with monkeypatch.context() as patch:
        patch.setattr(driver_module.gc, "get_referents", _boom)
        with pytest.raises(CoreException) as refused:
            _fingerprint(admin)
        assert "instance state is not verifiable" in str(refused.value)

    @attrs.define
    class FieldAdmin:
        value: int = 1

    field = attrs.fields(FieldAdmin)[0]
    real_namespace = driver_module._class_namespace

    with pytest.raises(CoreException) as refused:
        driver_module._attrs_attribute_name(
            "value", "admin", FieldAdmin(), "attrs field is unreadable"
        )
    assert refused.value.code == UNRENDERABLE

    with monkeypatch.context() as patch:
        patch.setattr(
            driver_module,
            "_class_namespace",
            lambda cls: {} if cls is attrs.Attribute else real_namespace(cls),
        )
        with pytest.raises(CoreException) as refused:
            driver_module._attrs_attribute_name(
                field, "admin", FieldAdmin(), "attrs field is unreadable"
            )
        assert refused.value.code == UNRENDERABLE

    with monkeypatch.context() as patch:

        def _raising_namespace(cls: type[Any]) -> Any:
            if cls is attrs.Attribute:
                raise exc.configuration("boom", code=UNRENDERABLE)
            return real_namespace(cls)

        patch.setattr(driver_module, "_class_namespace", _raising_namespace)
        with pytest.raises(CoreException) as refused:
            driver_module._attrs_attribute_name(
                field, "admin", FieldAdmin(), "attrs field is unreadable"
            )
        assert refused.value.code == UNRENDERABLE

    with monkeypatch.context() as patch:
        patch.setattr(driver_module, "_stored_descriptors", _boom)
        with pytest.raises(CoreException) as refused:
            driver_module._read_attrs_field_name(admin, "payload", "admin.payload")
        assert refused.value.code == UNRENDERABLE

    @attrs.define(slots=True)
    class DeletedStorageAdmin:
        payload: Any = attrs.field(init=False)

    del DeletedStorageAdmin.payload
    del DeletedStorageAdmin.__slots__
    with pytest.raises(CoreException) as refused:
        driver_module._read_attrs_field_name(
            DeletedStorageAdmin(), "payload", "admin.payload"
        )
    assert "attrs field is unreadable" in str(refused.value)

    with monkeypatch.context() as patch:
        patch.setattr(driver_module, "_safe_mro", _boom)
        with pytest.raises(CoreException) as refused:
            driver_module._enum_stored_state(_Color.RED, "_name_", "admin.payload", [])
        assert refused.value.code == UNRENDERABLE

    class SlotStateEnum(Enum):
        __slots__ = ("_name_",)
        RED = "red"

    records, _getsets = driver_module._stored_descriptors(SlotStateEnum)
    assert (
        driver_module._enum_stored_state(SlotStateEnum.RED, "_name_", "admin.payload", records)
        == "RED"
    )
    assert (
        driver_module._enum_stored_state(
            object.__new__(SlotStateEnum), "_name_", "admin.payload", records
        )
        is driver_module._MISSING
    )

    with monkeypatch.context() as patch:
        patch.setattr(driver_module, "_stored_descriptors", _boom)
        with pytest.raises(CoreException) as refused:
            driver_module._encode_enum(_Color.RED, "_Color", "admin.payload", {id(_Color.RED)})
        assert refused.value.code == UNRENDERABLE


def test_enum_optional_state_read_errors_fail_closed(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    class BadOrderEnum(Enum):
        RED = "red"

    def _raising_property(self: Any) -> Any:
        raise AttributeError("boom")

    BadOrderEnum._sort_order_ = property(_raising_property)
    member = object.__new__(BadOrderEnum)
    member._name_ = "PSEUDO"
    member._value_ = "red"
    _assert_refused(
        _AttrsSlotted(shape="x", payload=member),
        path="admin.payload",
    )

    def _raise_for_namespace(_cls: Any) -> Any:
        raise RuntimeError("boom")

    monkeypatch.setattr(driver_module, "_class_namespace", _raise_for_namespace)
    with pytest.raises(CoreException) as refused:
        driver_module._enum_stored_state(_Color.RED, "_sort_order_", "admin.payload", [])
    assert refused.value.code == UNRENDERABLE
    assert "at admin.payload:" in str(refused.value)
    assert "boom" not in str(refused.value)


def test_enum_mixin_base_error_paths_fail_closed() -> None:
    class FakeStr:
        @property
        def __class__(self) -> type[str]:
            return str

    class FakeInt:
        @property
        def __class__(self) -> type[int]:
            return int

    class FakeFloat:
        @property
        def __class__(self) -> type[float]:
            return float

    for value in (FakeStr(), FakeInt(), FakeFloat()):
        with pytest.raises(CoreException) as refused:
            driver_module._check_enum_mixin_base(value, "value", "admin.payload")
        assert refused.value.code == UNRENDERABLE
        assert "at admin.payload:" in str(refused.value)

    class BytesEnum(bytes, Enum):
        A = b"a"

    class TupleEnum(tuple, Enum):
        A = (1,)

    for member in (BytesEnum.A, TupleEnum.A):
        _assert_refused(
            _AttrsSlotted(shape="x", payload=member),
            path="admin.payload",
        )


def test_temporal_and_tzinfo_error_paths_fail_closed(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    class BadTemporal:
        def replace(self, **kwargs: Any) -> Any:
            raise RuntimeError("boom")

    with pytest.raises(CoreException) as refused_temporal:
        driver_module._encode_temporal(BadTemporal(), "datetime", "T", "admin.payload", set())
    assert refused_temporal.value.code == UNRENDERABLE
    assert "at admin.payload:" in str(refused_temporal.value)
    assert "boom" not in str(refused_temporal.value)

    class BadOffsetTz:
        def utcoffset(self, dt: Any) -> Any:
            raise RuntimeError("boom")

        def tzname(self, dt: Any) -> str:
            return "bad"

    monkeypatch.setattr(driver_module, "timezone", BadOffsetTz)
    with pytest.raises(CoreException) as refused_offset:
        driver_module._encode_tzinfo(BadOffsetTz(), "admin.payload", set())
    assert refused_offset.value.code == UNRENDERABLE
    assert "at admin.payload:" in str(refused_offset.value)

    class WrongOffsetTz:
        def utcoffset(self, dt: Any) -> Any:
            return 1

        def tzname(self, dt: Any) -> str:
            return "bad"

    monkeypatch.setattr(driver_module, "timezone", WrongOffsetTz)
    with pytest.raises(CoreException) as refused_wrong_offset:
        driver_module._encode_tzinfo(WrongOffsetTz(), "admin.payload", set())
    assert refused_wrong_offset.value.code == UNRENDERABLE
    assert "at admin.payload:" in str(refused_wrong_offset.value)

    class NoneNameTz:
        def utcoffset(self, dt: Any) -> timedelta:
            return timedelta(0)

        def tzname(self, dt: Any) -> None:
            return None

    monkeypatch.setattr(driver_module, "timezone", NoneNameTz)
    assert driver_module._encode_tzinfo(NoneNameTz(), "admin.payload", set()) == [
        "timezone",
        0,
        0,
        0,
        None,
    ]

    class RaisingKeyZoneInfo:
        @property
        def key(self) -> str:
            raise RuntimeError("boom")

    monkeypatch.setattr(driver_module, "ZoneInfo", RaisingKeyZoneInfo)
    with pytest.raises(CoreException) as refused_zone:
        driver_module._encode_tzinfo(RaisingKeyZoneInfo(), "admin.payload", set())
    assert refused_zone.value.code == UNRENDERABLE
    assert "at admin.payload:" in str(refused_zone.value)
    assert "boom" not in str(refused_zone.value)


def test_hook_static_lookup_error_fails_closed(monkeypatch: pytest.MonkeyPatch) -> None:
    original = driver_module.inspect.getattr_static

    def _raise_for_hook(*args: Any, **kwargs: Any) -> Any:
        if len(args) > 1 and args[1] == driver_module._ADMIN_IDENTITY_HOOK:
            raise RuntimeError("boom")
        return original(*args, **kwargs)

    monkeypatch.setattr(driver_module.inspect, "getattr_static", _raise_for_hook)
    with pytest.raises(CoreException) as refused:
        _fingerprint(_AttrsSlotted(shape="x", payload=1))
    assert refused.value.code == UNRENDERABLE
    assert "at admin:" in str(refused.value)
    assert "boom" not in str(refused.value)


def test_identity_wrappers_convert_unexpected_errors(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    def raise_other(*args: Any, **kwargs: Any) -> Any:
        raise exc.configuration("boom", code="other")

    def raise_unexpected(*args: Any, **kwargs: Any) -> Any:
        raise RuntimeError("boom")

    for failure in (raise_other, raise_unexpected):
        monkeypatch.setattr(driver_module, "_encode_admin_value_inner", failure)
        with pytest.raises(CoreException) as refused_value:
            driver_module._encode_admin_value("x", "admin", set())
        assert refused_value.value.code == UNRENDERABLE
        assert "at admin:" in str(refused_value.value)
        assert "boom" not in str(refused_value.value)

        monkeypatch.setattr(driver_module, "_admin_identity_inner", failure)
        with pytest.raises(CoreException) as refused_admin:
            driver_module._admin_identity(_AttrsSlotted(shape="x", payload=1))
        assert refused_admin.value.code == UNRENDERABLE
        assert "at admin:" in str(refused_admin.value)
        assert "boom" not in str(refused_admin.value)


def test_tzinfo_cycle_via_hook_is_refused() -> None:
    class SelfTz(tzinfo):
        __slots__ = ()

        def utcoffset(self, dt: Any) -> timedelta:
            return timedelta(0)

        def dst(self, dt: Any) -> None:
            return None

        def tzname(self, dt: Any) -> str:
            return "self"

        @property
        def crypto_migration_target_identity(self) -> Any:
            return time(12, tzinfo=self)

    with pytest.raises(CoreException) as refused:
        _fingerprint(SelfTz())
    assert refused.value.code == UNRENDERABLE
    assert "at admin.identity:" in str(refused.value)


def test_deleted_slots_enum_hidden_state_is_refused_not_collapsed() -> None:
    class DeletedSlotsEnum(Enum):
        __slots__ = ("store",)
        RED = "red"

        @classmethod
        def _missing_(cls, value: Any) -> Any:
            if isinstance(value, tuple) and len(value) == 1:
                member = object.__new__(cls)
                object.__setattr__(member, "_name_", "PSEUDO")
                object.__setattr__(member, "_value_", "red")
                member.store = value[0]
                return member
            return None

    @attrs.define(slots=True)
    class Admin:
        x: Any

    with_slots = (Admin(DeletedSlotsEnum(("primary",))), Admin(DeletedSlotsEnum(("archive",))))
    for admin in with_slots:
        _assert_refused(admin, path="admin.x")

    del DeletedSlotsEnum.__slots__
    refusals: list[str] = []
    for _ in range(2):
        for store in ("primary", "archive"):
            admin = Admin(DeletedSlotsEnum((store,)))
            with pytest.raises(CoreException) as refused:
                _fingerprint(admin)
            assert refused.value.code == UNRENDERABLE
            assert "at admin.x:" in str(refused.value)
            refusals.append(str(refused.value))
    assert len(set(refusals)) == 1


def test_deleted_base_slots_attrs_hidden_extra_slot_refused() -> None:
    class DeletedBase:
        __slots__ = ("probe",)

    @attrs.define(slots=True)
    class Admin(DeletedBase):
        shape: str = "x"

    hidden = Admin()
    hidden.probe = "HIDDEN"
    unset = Admin()
    del DeletedBase.__slots__
    for admin in (hidden, unset):
        _assert_refused(admin)
    for _ in range(2):
        hidden = Admin()
        hidden.probe = "HIDDEN"
        _assert_refused(hidden)
        _assert_refused(Admin())


def test_custom_opaque_slot_shadow_and_deleted_descriptor_refused() -> None:
    def make_pair(variant: str) -> tuple[Any, Any]:
        if variant == "declaration_and_descriptor":
            class Base:
                __slots__ = ("probe", "__dict__")
        else:
            class Base:
                __slots__ = _SlotNamesIterable(("probe",))

        @attrs.define(slots=True)
        class Admin(Base):
            shape: str = "x"

        hidden = Admin()
        hidden.probe = "HIDDEN"
        unset = Admin()
        if variant == "replace":
            Base.probe = _RaisingFieldDescriptor(AttributeError)
        elif variant == "delete_descriptor":
            delattr(Base, "probe")
        else:
            del Base.__slots__
            delattr(Base, "probe")
        return hidden, unset

    for variant in ("replace", "delete_descriptor", "declaration_and_descriptor"):
        hidden, unset = make_pair(variant)
        _assert_refused(hidden)
        assert _fingerprint(unset) == _fingerprint(unset)
        fresh_hidden, _ = make_pair(variant)
        _assert_refused(fresh_hidden)


def test_static_c_base_attrs_subclasses_refused_not_collapsed() -> None:
    def complex_admin(real: int, imag: int) -> Any:
        cls = attrs.make_class(
            "StaticComplexAdmin",
            {"shape": attrs.field(default="x")},
            bases=(complex,),
            slots=False,
        )
        admin = complex.__new__(cls, real, imag)
        object.__setattr__(admin, "shape", "x")
        return admin

    def exception_admin(args: tuple[Any, ...]) -> Any:
        cls = attrs.make_class(
            "StaticExceptionAdmin",
            {"shape": attrs.field(default="x")},
            bases=(Exception,),
            slots=False,
        )
        admin = Exception.__new__(cls, *args)
        object.__setattr__(admin, "shape", "x")
        return admin

    for admin in (
        complex_admin(1, 2),
        complex_admin(3, 4),
        exception_admin(("one",)),
        exception_admin(("two",)),
    ):
        _assert_refused(admin)

    timedelta_cls = attrs.make_class(
        "StaticTimedeltaAdmin",
        {"shape": attrs.field(default="x")},
        bases=(timedelta,),
        slots=False,
    )
    timedelta_admin = timedelta.__new__(timedelta_cls, days=1)
    object.__setattr__(timedelta_admin, "shape", "x")
    _assert_refused(timedelta_admin)

    @attrs.define(init=False, slots=False)
    class HookedComplexAdmin(complex):
        shape: str = "x"

        @property
        def crypto_migration_target_identity(self) -> dict[str, int]:
            return {"real": int(self.real), "imag": int(self.imag)}

    hooked = complex.__new__(HookedComplexAdmin, 1, 2)
    object.__setattr__(hooked, "shape", "x")
    assert _fingerprint(hooked) != _fingerprint(
        complex.__new__(HookedComplexAdmin, 3, 4)
    )


def test_enum_internal_state_descriptors_are_not_executed() -> None:
    class StatefulEnum(Enum):
        RED = "red"

    calls = {"name": 0, "value": 0, "sort_order": 0}

    def name_property(self: Any) -> str:
        calls["name"] += 1
        return f"NAME{calls['name']}"

    def value_property(self: Any) -> str:
        calls["value"] += 1
        return f"value{calls['value']}"

    def sort_property(self: Any) -> int:
        calls["sort_order"] += 1
        return calls["sort_order"]

    type.__setattr__(StatefulEnum, "_name_", property(name_property))
    type.__setattr__(StatefulEnum, "_value_", property(value_property))
    type.__setattr__(StatefulEnum, "_sort_order_", property(sort_property))
    admin = _AttrsSlotted(shape="x", payload=StatefulEnum.RED)
    for _ in range(2):
        with pytest.raises(CoreException) as refused:
            _fingerprint(admin)
        assert refused.value.code == UNRENDERABLE
        assert "at admin.payload:" in str(refused.value)
        assert "boom" not in str(refused.value)
    assert calls == {"name": 0, "value": 0, "sort_order": 0}


def test_borrowed_base_descriptor_under_different_name_is_refused_before_hook() -> None:
    class Base:
        __slots__ = ("state",)

    class Admin(Base):
        __slots__ = ()

        @property
        def crypto_migration_target_identity(self) -> dict[str, str]:
            return {"ok": "yes"}

    type.__setattr__(Admin, "extra", Base.__dict__["state"])
    _assert_refused(Admin())


def test_decimal_leaf_is_independent_of_decimal_context_capitals() -> None:
    admin = _AttrsSlotted(shape="x", payload=Decimal("1E+10"))
    with localcontext() as context:
        context.capitals = 0
        lowercase = _fingerprint(admin)
        assert context.capitals == 0
    with localcontext() as context:
        context.capitals = 1
        uppercase = _fingerprint(admin)
        assert context.capitals == 1
    assert lowercase == uppercase


def test_non_string_qualname_descriptor_fails_closed_without_formatting() -> None:
    class BadQualname(str):
        def __format__(self, spec: str) -> str:
            raise RuntimeError("boom")

    @attrs.define(slots=True)
    class Admin:
        store: str = "state"

    type.__setattr__(Admin, "__qualname__", BadQualname("Admin"))
    for _ in range(2):
        with pytest.raises(CoreException) as refused:
            _fingerprint(Admin())
        assert refused.value.code == UNRENDERABLE
        assert "at admin:" in str(refused.value)
        assert "boom" not in str(refused.value)


def test_unhashable_metaclass_diagnostic_never_raises_raw_type_error() -> None:
    class UnhashableMeta(type):
        __hash__ = None

    class Admin(metaclass=UnhashableMeta):
        pass

    _assert_refused(Admin())


def test_attrs_native_c_base_state_is_refused_unless_hooked() -> None:
    @attrs.define(init=False, slots=False)
    class DequeAdmin(deque):
        shape: str = "x"

    left = DequeAdmin()
    right = DequeAdmin()
    object.__setattr__(left, "shape", "x")
    object.__setattr__(right, "shape", "x")
    left.append("store-a")
    right.append("store-b")
    for admin in (left, right):
        _assert_refused(admin)
        _assert_refused(_AttrsSlotted(shape="x", payload=admin), path="admin.payload")

    @attrs.define(init=False, slots=False)
    class BytesAdmin(BytesIO):
        shape: str = "x"

    left_bytes = BytesAdmin()
    right_bytes = BytesAdmin()
    object.__setattr__(left_bytes, "shape", "x")
    object.__setattr__(right_bytes, "shape", "x")
    left_bytes.write(b"a")
    right_bytes.write(b"b")
    for admin in (left_bytes, right_bytes):
        _assert_refused(admin)
        _assert_refused(_AttrsSlotted(shape="x", payload=admin), path="admin.payload")


@attrs.define(slots=True)
class _HostileHolder:
    x: Any


@attrs.define(slots=False)
class _InstanceDictKeyAdmin:
    shape: str = "x"


@attrs.define(slots=False)
class _InstanceDictAliasAdmin:
    shape: str = "x"


class _CoveredNameKey:
    def __init__(self, name: str, hidden: str) -> None:
        self.name = name
        self.hidden = hidden
        self.eq_calls = 0
        self.hash_calls = 0

    def __hash__(self) -> int:
        self.hash_calls += 1
        return hash(self.name)

    def __eq__(self, other: object) -> bool:
        self.eq_calls += 1
        if type(other) is str:
            return other == self.name
        if type(other) is _CoveredNameKey:
            return other.hidden == self.hidden
        return False


class _CountingStrKey(str):
    def __new__(cls, value: str, hidden: str) -> Any:
        instance = str.__new__(cls, value)
        instance.hidden = hidden
        instance.eq_calls = 0
        instance.hash_calls = 0
        return instance

    def __eq__(self, other: object) -> Any:
        self.eq_calls += 1
        return str.__eq__(self, other)

    def __hash__(self) -> int:
        self.hash_calls += 1
        return str.__hash__(self)


class _RaisingEqKey(str):
    def __new__(cls, value: str, hidden: str) -> Any:
        instance = str.__new__(cls, value)
        instance.hidden = hidden
        return instance

    def __hash__(self) -> int:
        return str.__hash__(self)

    def __eq__(self, other: object) -> bool:
        raise RuntimeError("boom")


class _EnumKeyStateColor(Enum):
    RED = "red"

    @classmethod
    def _missing_(cls, value: Any) -> Any:
        if isinstance(value, tuple) and len(value) == 2 and value[0] == "key":
            member = object.__new__(cls)
            object.__setattr__(member, "_name_", "PSEUDO")
            object.__setattr__(member, "_value_", "red")
            return member
        return None


def _make_key(key_kind: str, name: str, hidden: str) -> Any:
    if key_kind == "stateful":
        return _StatefulStr(name, hidden)
    if key_kind == "custom":
        return _CoveredNameKey(name, hidden)
    if key_kind == "counting":
        return _CountingStrKey(name, hidden)
    if key_kind == "raising":
        return _RaisingEqKey(name, hidden)
    if key_kind == "stateless":
        return _StrSub(name)
    raise AssertionError(key_kind)


def _install_instance_dict_key(
    owner: Any,
    instance_dict: dict[Any, Any],
    key: Any,
    value: Any,
    key_kind: str,
) -> None:
    if key_kind == "raising":
        replacement = {
            saved_key: saved_value
            for saved_key, saved_value in instance_dict.items()
            if type(saved_key) is str
        }
        replacement[key] = value
        object.__setattr__(owner, "__dict__", replacement)
        return
    instance_dict[key] = value


def _make_dict_key_state_admin(
    hidden: str, *, key_kind: str = "stateful"
) -> tuple[Any, Any]:
    admin = _InstanceDictKeyAdmin("x")
    instance_dict = object.__getattribute__(admin, "__dict__")
    value = instance_dict.pop("shape")
    key = _make_key(key_kind, "shape", hidden)
    _install_instance_dict_key(admin, instance_dict, key, value, key_kind)
    return admin, key


def _make_enum_key_state_admin(
    hidden: str, *, key_kind: str = "stateful"
) -> tuple[Any, Any]:
    member = _EnumKeyStateColor(("key", hidden))
    instance_dict = object.__getattribute__(member, "__dict__")
    value = instance_dict.pop("_name_")
    key = _make_key(key_kind, "_name_", hidden)
    _install_instance_dict_key(member, instance_dict, key, value, key_kind)
    return _AttrsSlotted(shape="x", payload=member), key


def _make_instance_dict_alias_admin() -> Any:
    admin = _InstanceDictAliasAdmin("shape")
    instance_dict = object.__getattribute__(admin, "__dict__")
    value = instance_dict.pop("shape")
    instance_dict[value] = value
    return admin


def _attrs_c_base_admin(name: str, base: type[Any], variant: int) -> Any:
    cls = attrs.make_class(
        name,
        {"shape": attrs.field(default="x")},
        bases=(base,),
        slots=False,
    )
    type.__setattr__(cls, "__module__", __name__)
    type.__setattr__(cls, "__qualname__", name)
    if base is complex:
        admin = complex.__new__(cls, 1, 2 + variant)
    elif base is timedelta:
        admin = timedelta.__new__(cls, days=1 + variant)
    else:
        admin = base.__new__(cls, "one" if variant == 0 else "two")
    object.__setattr__(admin, "shape", "x")
    return admin


def _hostile_metadata_pair(shape: str) -> tuple[Any, Any]:
    if shape == "deleted_decl_live_descriptor_enum":

        class DeletedEnum(Enum):
            __slots__ = ("store",)
            RED = "red"

            @classmethod
            def _missing_(cls, value: Any) -> Any:
                if isinstance(value, tuple) and len(value) == 1:
                    member = object.__new__(cls)
                    object.__setattr__(member, "_name_", "PSEUDO")
                    object.__setattr__(member, "_value_", "red")
                    member.store = value[0]
                    return member
                return None

        del DeletedEnum.__slots__
        return (
            _HostileHolder(DeletedEnum(("primary",))),
            _HostileHolder(DeletedEnum(("archive",))),
        )

    if shape == "deleted_decl_live_descriptor_attrs_base":

        class DeletedBase:
            __slots__ = ("probe",)

        @attrs.define(slots=True)
        class Admin(DeletedBase):
            shape: str = "x"

        left = Admin()
        left.probe = "primary"
        right = Admin()
        right.probe = "archive"
        del DeletedBase.__slots__
        return left, right

    if shape == "deleted_decl_and_descriptor":

        class DeletedBaseWithDict:
            __slots__ = ("probe", "__dict__")

        @attrs.define(slots=True)
        class Admin(DeletedBaseWithDict):
            shape: str = "x"

        left = Admin()
        left.probe = "HIDDEN"
        right = Admin()
        del DeletedBaseWithDict.__slots__
        delattr(DeletedBaseWithDict, "probe")
        return left, right

    if shape == "mutated_builtin_invalid":

        @attrs.define(slots=True)
        class Admin:
            shape: str = "x"

        Admin.__slots__ = {1: "bad slot name"}
        return Admin("x"), Admin("y")

    if shape == "mutated_builtin_mismatch":

        @attrs.define(slots=True)
        class Admin:
            shape: str = "x"

        Admin.__slots__ = ("other",)
        return Admin("x"), Admin("y")

    if shape in (
        "mutated_opaque_iterable",
        "mutated_opaque_mapping",
        "declaration_one_shot",
        "declaration_raising",
        "declaration_mutating",
    ):
        slots_by_shape = {
            "mutated_opaque_iterable": _SlotNamesIterable,
            "mutated_opaque_mapping": _RaisingKeysMapping,
            "declaration_one_shot": _OneShotSlotsIterable,
            "declaration_raising": _RaisingKeysMapping,
            "declaration_mutating": _MutatingSlotsIterable,
        }

        @attrs.define(slots=True)
        class Admin:
            shape: str = "x"

        Admin.__slots__ = slots_by_shape[shape](("shape",))
        return Admin("x"), Admin("y")

    if shape == "shadowed_builtin_same_class":

        class BuiltinBase:
            __slots__ = ("probe",)

        @attrs.define(slots=True)
        class Admin(BuiltinBase):
            shape: str = "x"

        left = Admin()
        left.probe = "HIDDEN"
        right = Admin()
        BuiltinBase.probe = _RaisingFieldDescriptor(AttributeError)
        return left, right

    if shape == "shadowed_builtin_subclass":

        class BuiltinBase:
            __slots__ = ("probe",)

        @attrs.define(slots=True)
        class Admin(BuiltinBase):
            shape: str = "x"

        left = Admin()
        left.probe = "HIDDEN"
        right = Admin()
        Admin.probe = _RaisingFieldDescriptor(AttributeError)
        return left, right

    if shape == "shadowed_opaque_same_class":

        class OpaqueBase:
            __slots__ = _SlotNamesIterable(("probe",))

        @attrs.define(slots=True)
        class Admin(OpaqueBase):
            shape: str = "x"

        left = Admin()
        left.probe = "HIDDEN"
        right = Admin()
        OpaqueBase.probe = _RaisingFieldDescriptor(AttributeError)
        return left, right

    if shape == "shadowed_opaque_subclass":

        class OpaqueBase:
            __slots__ = _SlotNamesIterable(("probe",))

        @attrs.define(slots=True)
        class Admin(OpaqueBase):
            shape: str = "x"

        left = Admin()
        left.probe = "HIDDEN"
        right = Admin()
        Admin.probe = _RaisingFieldDescriptor(AttributeError)
        return left, right

    if shape == "deleted_descriptor_opaque":

        class OpaqueBase:
            __slots__ = _SlotNamesIterable(("probe",))

        @attrs.define(slots=True)
        class Admin(OpaqueBase):
            shape: str = "x"

        left = Admin()
        left.probe = "HIDDEN"
        right = Admin()
        delattr(OpaqueBase, "probe")
        return left, right

    if shape == "inherited_duplicate_slot":

        class DuplicateBase:
            __slots__ = ("store",)

        class DuplicateMiddle(DuplicateBase):
            __slots__ = ("store",)

        @attrs.define(slots=True)
        class Admin(DuplicateMiddle):
            store: str = "visible"

        left = Admin()
        DuplicateMiddle.store.__set__(left, "archive")
        return left, Admin()

    if shape == "static_c_base_complex":
        return (
            _attrs_c_base_admin("StaticComplexAdmin", complex, 0),
            _attrs_c_base_admin("StaticComplexAdmin", complex, 1),
        )

    if shape == "static_c_base_exception":
        return (
            _attrs_c_base_admin("StaticExceptionAdmin", Exception, 0),
            _attrs_c_base_admin("StaticExceptionAdmin", Exception, 1),
        )

    if shape == "static_c_base_timedelta":
        return (
            _attrs_c_base_admin("StaticTimedeltaAdmin", timedelta, 0),
            _attrs_c_base_admin("StaticTimedeltaAdmin", timedelta, 1),
        )

    if shape == "enum_internal_property":

        class InternalEnum(Enum):
            RED = "red"
            BLUE = "blue"

        type.__setattr__(InternalEnum, "_name_", property(lambda self: "SAME"))
        type.__setattr__(InternalEnum, "_value_", property(lambda self: "same"))
        type.__setattr__(InternalEnum, "_sort_order_", property(lambda self: 0))
        return (
            _HostileHolder(InternalEnum.RED),
            _HostileHolder(InternalEnum.BLUE),
        )

    if shape == "enum_state_slot":

        class StateSlotEnum(Enum):
            __slots__ = ("store",)
            RED = "red"

            @classmethod
            def _missing_(cls, value: Any) -> Any:
                if isinstance(value, tuple) and len(value) == 1:
                    member = object.__new__(cls)
                    object.__setattr__(member, "_name_", "PSEUDO")
                    object.__setattr__(member, "_value_", "red")
                    member.store = value[0]
                    return member
                return None

        return (
            _HostileHolder(StateSlotEnum(("primary",))),
            _HostileHolder(StateSlotEnum(("archive",))),
        )

    if shape == "attrs_metadata_one_shot":

        @attrs.define(slots=True)
        class Admin:
            shape: str = "x"

        raw = Admin.__dict__["__attrs_attrs__"]

        class OneShotMetadata:
            def __init__(self, items: Any) -> None:
                self.items = items
                self.calls = 0

            def __iter__(self) -> Any:
                self.calls += 1
                if self.calls > 1:
                    raise RuntimeError("boom")
                return iter(self.items)

        Admin.__attrs_attrs__ = OneShotMetadata(raw)
        return Admin("x"), Admin("y")

    if shape == "attrs_metadata_raising":

        @attrs.define(slots=True)
        class Admin:
            shape: str = "x"

        class RaisingMetadata:
            def __iter__(self) -> Any:
                raise RuntimeError("boom")

        Admin.__attrs_attrs__ = RaisingMetadata()
        return Admin("x"), Admin("y")

    if shape == "attrs_metadata_replaced":

        @attrs.define(slots=True)
        class Admin:
            shape: str = "x"

        Admin.__attrs_attrs__ = (object(),)
        return Admin("x"), Admin("y")

    if shape == "attrs_field_metadata_bad":

        @attrs.define(slots=True)
        class Admin:
            shape: str = "x"

        field = copy.copy(Admin.__dict__["__attrs_attrs__"][0])
        object.__setattr__(field, "name", "bad name")
        Admin.__attrs_attrs__ = (field,)
        return Admin("x"), Admin("y")

    if shape == "type_metadata_raising":

        class RaisingModuleMeta(type):
            @property
            def __module__(cls) -> str:
                raise RuntimeError("boom")

        class Admin(str, metaclass=RaisingModuleMeta):
            __slots__ = ("state",)

            def crypto_migration_target_identity(self) -> dict[str, str]:
                return {"state": self.state}

        left = str.__new__(Admin, "db")
        left.state = "primary"
        right = str.__new__(Admin, "db")
        right.state = "archive"
        return left, right

    if shape == "type_metadata_mutating":
        reads = {"count": 0}

        class MutatingQualnameMeta(type):
            def __getattribute__(cls, name: str) -> Any:
                if name == "__qualname__":
                    reads["count"] += 1
                    return f"Q{reads['count']}"
                return super().__getattribute__(name)

        class Admin(str, metaclass=MutatingQualnameMeta):
            __slots__ = ("state",)

            def crypto_migration_target_identity(self) -> dict[str, str]:
                return {"state": self.state}

        left = str.__new__(Admin, "db")
        left.state = "primary"
        right = str.__new__(Admin, "db")
        right.state = "archive"
        return left, right

    if shape == "instance_dict_borrowed":

        class Plain:
            pass

        borrowed = Plain.__dict__["__dict__"]

        class Borrowed:
            __dict__ = borrowed

        return _HostileHolder(Borrowed()), _HostileHolder(Borrowed())

    if shape == "instance_dict_property_raising":

        class DictPropertyBase:
            @property
            def __dict__(self) -> Any:
                raise AttributeError("boom")

        class Admin(DictPropertyBase):
            crypto_migration_target_identity = "hook"

        return _HostileHolder(Admin()), _HostileHolder(Admin())

    if shape == "extra_unset_slot":

        class ExtraBase:
            __slots__ = ("extra",)

        @attrs.define(slots=True)
        class Admin(ExtraBase):
            shape: str = "x"

        return Admin("left"), Admin("right")

    if shape == "c_mixin_enum":
        enum_cls = Enum("CMixinEnum", {}, type=date)
        left = date.__new__(enum_cls, 2026, 1, 2)
        object.__setattr__(left, "_name_", "RED")
        object.__setattr__(left, "_value_", "v")
        right = date.__new__(enum_cls, 2026, 1, 3)
        object.__setattr__(right, "_name_", "RED")
        object.__setattr__(right, "_value_", "v")
        return _HostileHolder(left), _HostileHolder(right)

    if shape == "undeclared_dict_state":

        @attrs.define(slots=False)
        class Admin:
            shape: str = "x"

        left = Admin("x")
        left.extra = "primary"
        right = Admin("x")
        right.extra = "archive"
        return left, right

    if shape == "undeclared_slot_state":

        class ExtraBase:
            __slots__ = ("extra",)

        @attrs.define(slots=True)
        class Admin(ExtraBase):
            shape: str = "x"

        left = Admin("x")
        left.extra = "primary"
        right = Admin("x")
        right.extra = "archive"
        return left, right

    if shape == "instance_dict_key_state_attrs":
        return (
            _make_dict_key_state_admin("primary")[0],
            _make_dict_key_state_admin("archive")[0],
        )

    if shape == "instance_dict_key_state_enum":
        return (
            _make_enum_key_state_admin("primary")[0],
            _make_enum_key_state_admin("archive")[0],
        )

    if shape == "instance_dict_custom_key_state_attrs":
        return (
            _make_dict_key_state_admin("primary", key_kind="custom")[0],
            _make_dict_key_state_admin("archive", key_kind="custom")[0],
        )

    if shape == "instance_dict_key_equality_side_effect":
        return (
            _make_dict_key_state_admin("primary", key_kind="counting")[0],
            _make_dict_key_state_admin("archive", key_kind="counting")[0],
        )

    raise AssertionError(shape)


_HOSTILE_METADATA_SHAPE_NAMES = (
    "deleted_decl_live_descriptor_enum",
    "deleted_decl_live_descriptor_attrs_base",
    "deleted_decl_and_descriptor",
    "mutated_builtin_invalid",
    "mutated_builtin_mismatch",
    "mutated_opaque_iterable",
    "mutated_opaque_mapping",
    "declaration_one_shot",
    "declaration_raising",
    "declaration_mutating",
    "shadowed_builtin_same_class",
    "shadowed_builtin_subclass",
    "shadowed_opaque_same_class",
    "shadowed_opaque_subclass",
    "deleted_descriptor_opaque",
    "inherited_duplicate_slot",
    "static_c_base_complex",
    "static_c_base_exception",
    "static_c_base_timedelta",
    "enum_internal_property",
    "enum_state_slot",
    "attrs_metadata_one_shot",
    "attrs_metadata_raising",
    "attrs_metadata_replaced",
    "attrs_field_metadata_bad",
    "type_metadata_raising",
    "type_metadata_mutating",
    "instance_dict_borrowed",
    "instance_dict_property_raising",
    "extra_unset_slot",
    "c_mixin_enum",
    "undeclared_dict_state",
    "undeclared_slot_state",
    "instance_dict_key_state_attrs",
    "instance_dict_key_state_enum",
    "instance_dict_custom_key_state_attrs",
    "instance_dict_key_equality_side_effect",
)

_KEY_REFERENT_KEY_SOURCES = {
    "instance_dict_key_state_attrs": "attrs_dict",
    "instance_dict_key_state_enum": "enum_dict",
    "instance_dict_custom_key_state_attrs": "custom_eq_key",
    "instance_dict_key_equality_side_effect": "key_eq_side_effect",
}

_HOSTILE_METADATA_SHAPES: dict[str, Callable[[], tuple[Any, Any]]] = {
    shape: (lambda shape=shape: _hostile_metadata_pair(shape))
    for shape in _HOSTILE_METADATA_SHAPE_NAMES
}

_HOSTILE_METADATA_MUST_REFUSE = (
    "deleted_decl_live_descriptor_enum",
    "deleted_decl_live_descriptor_attrs_base",
    "deleted_decl_and_descriptor",
    "mutated_builtin_invalid",
    "mutated_builtin_mismatch",
    "shadowed_builtin_same_class",
    "shadowed_builtin_subclass",
    "shadowed_opaque_same_class",
    "shadowed_opaque_subclass",
    "deleted_descriptor_opaque",
    "inherited_duplicate_slot",
    "static_c_base_complex",
    "static_c_base_exception",
    "static_c_base_timedelta",
    "enum_internal_property",
    "enum_state_slot",
    "attrs_metadata_one_shot",
    "attrs_metadata_raising",
    "attrs_metadata_replaced",
    "attrs_field_metadata_bad",
    "type_metadata_raising",
    "type_metadata_mutating",
    "instance_dict_borrowed",
    "instance_dict_property_raising",
    "c_mixin_enum",
    "undeclared_dict_state",
    "undeclared_slot_state",
    "instance_dict_key_state_attrs",
    "instance_dict_key_state_enum",
    "instance_dict_custom_key_state_attrs",
    "instance_dict_key_equality_side_effect",
)


def _hostile_outcome(admin: Any) -> tuple[str, str]:
    try:
        return ("accepted", _fingerprint(admin))
    except CoreException as refused:
        assert refused.code == UNRENDERABLE
        message = str(refused)
        assert " at 0x" not in message
        assert "boom" not in message
        return ("refused", message)


@settings(max_examples=400, deadline=None)
@example(shape="deleted_decl_live_descriptor_enum")
@example(shape="deleted_decl_live_descriptor_attrs_base")
@example(shape="shadowed_opaque_same_class")
@example(shape="deleted_descriptor_opaque")
@example(shape="deleted_decl_and_descriptor")
@example(shape="static_c_base_complex")
@example(shape="static_c_base_exception")
@example(shape="enum_internal_property")
@example(shape="instance_dict_key_state_attrs")
@example(shape="instance_dict_key_state_enum")
@example(shape="instance_dict_custom_key_state_attrs")
@example(shape="instance_dict_key_equality_side_effect")
@given(shape=st.sampled_from(sorted(_HOSTILE_METADATA_SHAPES)))
def test_hostile_metadata_never_collides_and_is_deterministic(shape: str) -> None:
    left, right = _HOSTILE_METADATA_SHAPES[shape]()
    left_outcome = _hostile_outcome(left)
    right_outcome = _hostile_outcome(right)
    assert _hostile_outcome(left) == left_outcome
    assert _hostile_outcome(right) == right_outcome
    fresh_left, fresh_right = _HOSTILE_METADATA_SHAPES[shape]()
    assert _hostile_outcome(fresh_left) == left_outcome
    assert _hostile_outcome(fresh_right) == right_outcome
    if left_outcome[0] == "accepted" and right_outcome[0] == "accepted":
        assert left_outcome[1] != right_outcome[1]


def test_hostile_metadata_generator_covers_every_shape() -> None:
    expected = set(_HOSTILE_METADATA_SHAPE_NAMES)
    assert set(_HOSTILE_METADATA_SHAPES) == expected
    assert set(_HOSTILE_METADATA_MUST_REFUSE) <= expected
    assert set(_KEY_REFERENT_KEY_SOURCES) <= expected
    assert set(_KEY_REFERENT_KEY_SOURCES) <= set(_HOSTILE_METADATA_MUST_REFUSE)
    assert set(_KEY_REFERENT_KEY_SOURCES.values()) == {
        "attrs_dict",
        "enum_dict",
        "custom_eq_key",
        "key_eq_side_effect",
    }
    for shape, builder in _HOSTILE_METADATA_SHAPES.items():
        left, right = builder()
        assert left is not right or shape in {
            "static_c_base_complex",
            "static_c_base_exception",
            "static_c_base_timedelta",
            "instance_dict_borrowed",
            "instance_dict_property_raising",
        }


def test_refusal_matrix_refuses_hostile_metadata_shapes() -> None:
    for shape in _HOSTILE_METADATA_MUST_REFUSE:
        left, _right = _HOSTILE_METADATA_SHAPES[shape]()
        with pytest.raises(CoreException) as refused:
            _fingerprint(left)
        assert refused.value.code == UNRENDERABLE
        message = str(refused.value)
        assert "at admin" in message
        assert "0x" not in message
        assert "boom" not in message
        message.encode("utf-8")
        with pytest.raises(CoreException) as again:
            _fingerprint(left)
        assert str(again.value) == message


def test_hostile_metadata_references_are_still_byte_pinned() -> None:
    assert _fingerprint(_PRE_CHANGE_PIN_ADMIN) == PRE_CHANGE_ATTRS_ADMIN_PIN
    assert _fingerprint(
        _AttrsSlotted(shape="x", payload=timedelta(days=1, seconds=2, microseconds=3))
    ) == "sha256-c1:1a35d6a4fda9502cfbb34ba42996c842d8185c34f82f61af441ff2815b79d706"
    assert _fingerprint(_make_slots_attrs_admin("OpaquePinAdmin", "iterable")) == (
        "sha256-c1:73974ed540caaac9b023fc124bec11fe4948e2721a52f28525326f25f0514408"
    )


PRE_CHANGE_ATTRS_ADMIN_PIN = (
    "sha256-c1:bcf15fa40ecd75da3780f9c864b60f9bb336c666d55293b650feb066182e7fee"
)


def test_pre_change_attrs_admin_pin_is_byte_identical() -> None:
    assert _fingerprint(_PRE_CHANGE_PIN_ADMIN) == PRE_CHANGE_ATTRS_ADMIN_PIN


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


INSTANCE_DICT_EXACT_STR_KEY_VALUE_ALIAS_PIN = (
    "sha256-c1:c3367948042720ac79e3ff1e062cc556fd6e91314550dd9b200476791b6d190c"
)


def test_instance_dict_key_state_collision_attrs_refused() -> None:
    for hidden in ("primary", "archive"):
        admin, _key = _make_dict_key_state_admin(hidden)
        _assert_refused(admin)
        _assert_refused(admin)
        fresh, _fresh_key = _make_dict_key_state_admin(hidden)
        _assert_refused(fresh)


def test_instance_dict_key_state_collision_enum_refused() -> None:
    for hidden in ("primary", "archive"):
        admin, _key = _make_enum_key_state_admin(hidden)
        _assert_refused(admin, path="admin.payload")
        _assert_refused(admin, path="admin.payload")
        fresh, _fresh_key = _make_enum_key_state_admin(hidden)
        _assert_refused(fresh, path="admin.payload")


def test_instance_dict_custom_key_state_refused() -> None:
    for hidden in ("primary", "archive"):
        admin, key = _make_dict_key_state_admin(hidden, key_kind="custom")
        _assert_refused(admin)
        _assert_refused(admin)
        assert key.hidden == hidden
        fresh, _fresh_key = _make_dict_key_state_admin(hidden, key_kind="custom")
        _assert_refused(fresh)


def test_instance_dict_non_exact_str_key_refused_stateless() -> None:
    admin, _key = _make_dict_key_state_admin("unused", key_kind="stateless")
    _assert_refused(admin)
    enum_admin, _enum_key = _make_enum_key_state_admin("unused", key_kind="stateless")
    _assert_refused(enum_admin, path="admin.payload")


def test_instance_dict_key_hash_eq_not_executed() -> None:
    for maker, path in (
        (_make_dict_key_state_admin, "admin"),
        (_make_enum_key_state_admin, "admin.payload"),
    ):
        admin, key = maker("primary", key_kind="counting")
        key.eq_calls = 0
        key.hash_calls = 0
        with pytest.raises(CoreException) as refused:
            _fingerprint(admin)
        assert refused.value.code == UNRENDERABLE
        message = str(refused.value)
        assert f"at {path}:" in message
        assert "0x" not in message
        assert "boom" not in message
        assert key.eq_calls == 0
        assert key.hash_calls == 0
        with pytest.raises(CoreException) as again:
            _fingerprint(admin)
        assert str(again.value) == message

    for maker, path in (
        (_make_dict_key_state_admin, "admin"),
        (_make_enum_key_state_admin, "admin.payload"),
    ):
        admin, _key = maker("primary", key_kind="raising")
        messages = []
        for _attempt in range(2):
            with pytest.raises(CoreException) as refused:
                _fingerprint(admin)
            assert refused.value.code == UNRENDERABLE
            message = str(refused.value)
            assert f"at {path}:" in message
            assert "0x" not in message
            assert "boom" not in message
            messages.append(message)
        assert messages[0] == messages[1]


def test_instance_dict_exact_str_key_value_alias_accepted_byte_stable() -> None:
    admin = _make_instance_dict_alias_admin()
    first = _fingerprint(admin)
    assert _fingerprint(admin) == first
    assert _fingerprint(_make_instance_dict_alias_admin()) == first
    assert first == INSTANCE_DICT_EXACT_STR_KEY_VALUE_ALIAS_PIN


def test_nested_instance_dict_key_state_is_refused() -> None:
    for hidden in ("primary", "archive"):
        inner, _key = _make_dict_key_state_admin(hidden)
        holder = _HostileHolder(inner)
        _assert_refused(holder, path="admin.x")
        fresh_inner, _fresh_key = _make_dict_key_state_admin(hidden)
        _assert_refused(_HostileHolder(fresh_inner), path="admin.x")


def test_instance_dict_non_exact_str_hook_key_is_ignored() -> None:
    class Admin:
        crypto_migration_target_identity = "class-hook"

    expected = _fingerprint(Admin())
    admin = Admin()
    instance_dict = object.__getattribute__(admin, "__dict__")
    instance_dict[_RaisingEqKey("crypto_migration_target_identity", "hidden")] = (
        "instance-hook"
    )
    assert _fingerprint(admin) == expected
