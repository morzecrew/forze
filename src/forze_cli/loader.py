"""Resolve a :class:`~forze_dst.Simulation` to drive, from what the user points at.

The CLI's "point at your code" contract is forgiving:

* ``module:attr`` imports ``module`` and reads ``attr`` — a ``Simulation``, a
  ``FrozenOperationRegistry``, or a zero-arg callable returning either;
* ``module`` alone *discovers* the single ``Simulation`` (preferred) or registry the module
  exposes.

A bare registry is wrapped into a ``Simulation`` on the fly with an auto-mocking
``MockDepsModule`` (every port stubbed) and no invariants — enough to inspect the topology /
derived scenario and smoke-run operations. For asserted bugs and custom wiring, expose a
``Simulation`` with your deps and invariants.

The current working directory is put on ``sys.path`` so import strings resolve against the
project you run ``forze`` in.
"""

from __future__ import annotations

import importlib
import os
import sys
from collections.abc import Iterator
from contextlib import contextmanager
from typing import Any, Final

import typer

from forze.application.execution.operations.registry import FrozenOperationRegistry
from forze_dst import Simulation

# ----------------------- #


class _TargetRefusal(Exception):
    """A refusal the loader raises about a reference or the object it names, worded from the
    reference alone, so it is safe to print. Private, so only the loader raises it."""


class _NoSingleTarget(_TargetRefusal, ValueError):
    """A reference or module that names no single target."""


class _NotATarget(_TargetRefusal, TypeError):
    """An object that is not what the command drives."""


def configuration_refusal(error: BaseException) -> str | None:
    """The summary of *error* when it is forze refusing a configuration, else ``None``."""

    from forze.base.exceptions import CoreException, ExceptionKind

    if isinstance(error, CoreException) and error.kind is ExceptionKind.CONFIGURATION:
        return error.summary

    return None


def _reference_names(ref: str | None) -> frozenset[str]:
    """The names a ``module:attr`` or bare-module *ref* spells: each leading run of its module
    path, and each part of its attribute path."""

    if not ref:
        return frozenset()

    module, _, attr = ref.partition(":")
    parts = module.split(".")

    return frozenset(".".join(parts[: i + 1]) for i in range(len(parts))) | frozenset(
        attr.split(".") if attr else ()
    )


def describe_load_failure(error: BaseException, ref: str | None = None) -> str:
    """What a command may print about *error*, raised while importing or building the target a
    user pointed it at: a configuration refusal's summary, the loader's own refusal, or else the
    error's type alone. A :class:`ModuleNotFoundError` or an :class:`AttributeError` adds the
    missing name only when *ref*, the reference the user gave, spells it.

    Never the message or the traceback of anything else: a validation error at import carries
    its input value, and a syntax error's traceback shows its source line, so either can echo a
    secret from the application's configuration. A missing name the application's own code
    looked up, such as ``getattr(settings, value)``, is held back for the same reason.

    :param error: What the application's code raised.
    :param ref: The reference the command was pointed at, or ``None`` to name nothing.
    """

    if (summary := configuration_refusal(error)) is not None:
        return summary

    if isinstance(error, _TargetRefusal):
        return str(error)

    what = type(error).__name__
    spelled = _reference_names(ref)

    if isinstance(error, ModuleNotFoundError) and error.name in spelled:
        return f"{what} (no module named {error.name!r})"

    if isinstance(error, AttributeError) and error.name in spelled:
        return f"{what} (no attribute {error.name!r})"

    return what


APP_FAILURES: Final = (Exception, SystemExit)
"""What the application's own code may raise while a command loads, builds or freezes its
target. An application module may ``sys.exit`` when it cannot configure itself. An interrupt is
left out, so it stays one."""


@contextmanager
def loading(what: str, code: int, *, ref: str | None = None) -> Iterator[None]:
    """Run the application's code that loads, builds or freezes a target. On any failure, print
    *what* and :func:`describe_load_failure`'s wording of the failure on stderr, and exit *code*.

    Keep the CLI's own exits out of the block: a ``typer.Exit`` is an :class:`Exception` too.

    :param ref: The reference the user gave, whose own names a failure may repeat.
    """

    try:
        yield

    except APP_FAILURES as error:
        typer.echo(f"{what}: {describe_load_failure(error, ref)}", err=True)
        raise typer.Exit(code) from None


# ....................... #


def _ensure_cwd_importable() -> None:
    cwd = os.getcwd()
    if cwd not in sys.path:
        sys.path.insert(0, cwd)


# ....................... #


def _coerce(obj: Any) -> Simulation | None:
    """A Simulation as-is, or a bare registry wrapped with an auto-mocking deps module."""

    if isinstance(obj, Simulation):
        return obj

    if isinstance(obj, FrozenOperationRegistry):
        from forze_dst.invariants import no_unexpected_error
        from forze_mock import MockDepsModule

        # Auto-mock every port + a zero-instrumentation safety net: a bare registry still
        # gets checked for operations that crash under concurrency/faults. Domain invariants
        # need a Simulation.
        return Simulation(
            operations=obj,
            deps=MockDepsModule,
            invariants=[no_unexpected_error()],
        )

    return None


# ....................... #


def load_object(ref: str) -> Any:
    """Import and return the object named by ``module:attr`` (``attr`` may be dotted)."""

    _ensure_cwd_importable()

    module_path, separator, attr_path = ref.partition(":")

    if not separator or not module_path or not attr_path:
        raise _NoSingleTarget(
            f"expected an import string of the form 'module:attribute', got {ref!r}"
        )

    obj: Any = importlib.import_module(module_path)

    for name in attr_path.split("."):
        obj = getattr(obj, name)

    return obj


# ....................... #


def bare_call_refusal(target: object, *, unknown_refused: bool = False) -> TypeError | None:
    """Why *target* cannot be called with no arguments, or ``None`` when it can.

    Asked of the signature rather than by calling and catching: a factory that raises
    ``TypeError`` on the inside is a real bug, and reporting it as "needs arguments" would hide
    the traceback that explains it.

    :param unknown_refused: Refuse a target with no signature to check, such as some builtins,
        rather than let it through: right for a caller whose valid targets are always the
        application's own functions and classes, whose signatures can be read.
    """

    import inspect

    try:
        signature = inspect.signature(target)  # type: ignore[arg-type]

    # Nothing to check — a builtin with no signature, or a callable whose ``__signature__``
    # is itself unusable. Acquiring the signature and binding it are separate steps because
    # only the second one means "this needs arguments"; failing the first says nothing about
    # the call, so it must not be reported as though it did. A ``__signature__`` is the
    # application's code, so its failure is not echoed.
    except APP_FAILURES:
        return TypeError("its signature cannot be read") if unknown_refused else None

    try:
        signature.bind()

    except TypeError as error:
        return error

    return None


# ....................... #


def _discover(module_path: str) -> Simulation:
    """Find the single Simulation (preferred) or registry a module exposes."""

    _ensure_cwd_importable()
    module = importlib.import_module(module_path)
    public = [value for name, value in vars(module).items() if not name.startswith("_")]

    simulations = [value for value in public if isinstance(value, Simulation)]

    if len(simulations) == 1:
        return simulations[0]

    if len(simulations) > 1:
        raise _NoSingleTarget(
            f"{module_path!r} exposes several Simulations — name one with 'module:attr'"
        )

    registries = [value for value in public if isinstance(value, FrozenOperationRegistry)]

    if len(registries) == 1:
        return _coerce(registries[0])  # type: ignore[return-value]  # not None for a registry

    if len(registries) > 1:
        raise _NoSingleTarget(
            f"{module_path!r} exposes several registries — name one with 'module:attr'"
        )

    raise _NoSingleTarget(
        f"{module_path!r} exposes no Simulation or FrozenOperationRegistry; "
        "expose one, or point at it with 'module:attribute'"
    )


# ....................... #


def load_simulation(ref: str) -> Simulation:
    """Resolve *ref* to a :class:`~forze_dst.Simulation` (see the module docstring)."""

    if ":" not in ref:
        return _discover(ref)

    obj = load_object(ref)

    simulation = _coerce(obj)

    if simulation is not None:
        return simulation

    if callable(obj):
        simulation = _coerce(obj())

        if simulation is not None:
            return simulation

    raise _NotATarget(
        f"{ref!r} is not a Simulation or FrozenOperationRegistry "
        "(or a zero-arg callable returning one)"
    )
