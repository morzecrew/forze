"""Guard checks shared by the kits whose operations act for an administrator."""

import functools
import inspect
import types
from typing import Any

from forze.application.contracts.execution import BeforeStep, DeclaresAuthz

# ----------------------- #


def declares_authorization(step: BeforeStep) -> bool:
    """Whether *step* declares the permission keys it enforces (``DeclaresAuthz``).

    Judged on the factory a ``functools.partial`` or ``__wrapped__`` wrapper stands for, so
    wrapping an ``AuthzBeforeAuthorize`` keeps what it declares.
    """

    factory: Any = inspect.unwrap(step.factory)

    while isinstance(factory, functools.partial):
        factory = inspect.unwrap(factory.func)

    if isinstance(factory, types.MethodType):
        factory = factory.__self__

    return isinstance(factory, DeclaresAuthz)
