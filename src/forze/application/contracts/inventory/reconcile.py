"""Cross-check the inventory against what the runtime actually binds.

The inventory is only as good as its completeness, and completeness is exactly what an author
cannot verify by eye — most of an application's specs are not written by its author.
``forze_identity`` binds nineteen document specs an app inherits without declaring; a kit
derives an outbox, a queue and an inbox for every synced search index. An export that walked a
hand-maintained list would quietly leave out every credential, session and sync route in the
system, and the artifact would look complete.

So the inventory is reconciled, in both directions, against the dependency registry's own
static frame list — the one thing that already knows every ``(key, route)`` the app bound.
"""

from collections.abc import Iterable
from typing import final

import attrs

from forze.base.exceptions import exc
from forze.base.logging import get_logger
from forze.base.validators import require_bool_flags

from ..deps import ResolutionFrame
from ..document import DocumentSpec
from ..guarantees import Reference, guarantees_of
from .planes import PLANE_DEP_KEYS, plane_of_key
from .registry import FrozenSpecRegistry
from .value_objects import SpecPlane

# ----------------------- #

logger = get_logger("forze.inventory")


def _binds(entry_name: str, plane_keys: frozenset[str], frames: Iterable[ResolutionFrame]) -> bool:
    """Whether any frame binds *entry_name* on this plane.

    A frame with **no route** is a *plain* registration — one provider serving every route of
    that key, which is what the mock backend does for essentially everything — so it satisfies
    any name. Treating it otherwise would make every mock-backed runtime fail reconciliation.
    """

    return any(
        frame.key_name in plane_keys and frame.route in (None, entry_name) for frame in frames
    )


# ....................... #


def reconcile_specs(
    registry: FrozenSpecRegistry,
    frames: Iterable[ResolutionFrame],
    *,
    allow_unregistered: bool = False,
) -> tuple[str, ...]:
    """Check the inventory against the bound dependency frames, both ways.

    Raises ``exc.configuration`` naming every mismatch:

    - **A spec is catalogued but nothing binds it.** The app declared a route it never wired,
      so the port cannot be resolved — a latent failure that would otherwise surface at the
      first request rather than at startup.
    - **A route is bound but nothing catalogues it.** *This is the one that matters.* It is
      the forgotten identity plane, the derived sync route, the spec added last month — the
      failure mode an export cannot detect and cannot recover from, because a missing plane
      and an empty one look identical in the artifact. The message names a **narrowed
      framework contribution helper** as a possible cause, because that is the one way to
      reach this failure while believing the catalogue is complete: a helper asked for a
      subset of what the application actually binds. It is a hint and not a diagnosis —
      this function cannot see which helpers a caller used, and most occurrences of this
      failure are a plain forgotten spec.
    - **The inventory is empty while inventoried planes are bound.** The degenerate case of
      the previous check, and the one *routeless* providers would otherwise hide entirely: an
      empty registry reconciles vacuously, fingerprints equal to any other empty registry, and
      an export driven by it carries nothing while reporting success.
    - **An edge points at a spec that is not in the inventory.**
    - **A document's** :class:`~forze.application.contracts.guarantees.Reference` **names a
      document spec that is not in the inventory, or fields of it that its rows cannot match
      or that are not unique on it** (see
      :meth:`~forze.application.contracts.document.DocumentSpec.reference_mismatches`).

    **The routeless-provider gap and its second half:** a *plain* (routeless) provider — one
    object serving every route of a key, the shape of the mock backend *and* of most
    production wiring (one configurable provider per key) — carries no route names, so the
    bound-but-not-catalogued check here has nothing to compare per spec. This registration-time
    reconciliation therefore only fires in aggregate there (the empty-registry check above);
    **per-route completeness is enforced at resolve time instead**, by
    :func:`inventory_route_guard`, which the runtime installs whenever an inventory is
    declared: every configurable resolution names its route (the spec's own name) regardless
    of the provider's shape, so an uncatalogued route cannot be silently served.

    Only the dependency keys in :data:`PLANE_DEP_KEYS` participate; everything else a runtime
    binds (transaction engines, resilience policies, crypto singletons, authn/authz routes) is
    outside the inventory by design and is ignored here.

    *allow_unregistered* downgrades the second check to a returned warning, for incremental
    adoption: an app can turn the inventory on, see what it is missing, and fix it without its
    runtime refusing to start. It does **not** downgrade the others — a catalogued-but-unbound
    spec is a plain wiring bug, and a dangling edge is a bug in whoever built the inventory.

    :returns: warnings (empty unless *allow_unregistered* suppressed something).
    """

    frames = tuple(frames)
    problems: list[str] = []
    warnings: list[str] = []

    if not registry.entries:
        bound_planes = sorted(
            {
                plane.value
                for plane in (plane_of_key(frame.key_name) for frame in frames)
                if plane is not None
            }
        )

        if bound_planes:
            message = (
                f"  - inventory is EMPTY while inventoried plane(s) are bound "
                f"({', '.join(bound_planes)}): an empty registry reconciles vacuously, "
                f"fingerprints equal to any other empty registry, and an export driven by it "
                f"carries nothing while reporting success — catalogue the specs, or drop the "
                f"inventory instead of passing an empty one"
            )

            if allow_unregistered:
                warnings.append(message)

            else:
                problems.append(message)

    problems.extend(
        f"  - {entry.ref.label()}: catalogued (by {entry.source.value}) but no dependency binds it — the port cannot be resolved"
        for entry in registry.entries
        if not _binds(entry.name, PLANE_DEP_KEYS[entry.plane], frames)
    )

    catalogued = {(entry.plane, entry.name) for entry in registry.entries}

    for frame in frames:
        plane = plane_of_key(frame.key_name)

        # Not an inventoried key, or a plain provider with no route to attribute to a spec.
        if plane is None or frame.route is None:
            continue

        if (plane, frame.route) in catalogued:
            continue

        message = (
            f"  - {plane.value}:{frame.route}: bound (as {frame.label()}) but missing from "
            f"the spec inventory — an export would silently omit it; if a framework "
            f"contribution helper was narrowed to a subset, this route may belong to a "
            f"part it excluded"
        )

        if allow_unregistered:
            warnings.append(message)

        else:
            problems.append(message)

    for edge in registry.edges:
        problems.extend(
            f"  - {edge.label()}: points at {end.label()}, which is not in the inventory"
            for end in (edge.source, edge.target)
            if (end.plane, end.name) not in catalogued
        )

    # A reference to a spec nothing catalogues, or to fields its rows cannot match, is a delete
    # action that can never fire.
    for entry in registry.of_plane(SpecPlane.DOCUMENT):
        for guarantee in guarantees_of(entry.spec):
            if not isinstance(guarantee, Reference):
                continue

            on = guarantee.field or guarantee.fields
            parent = registry.find(SpecPlane.DOCUMENT, guarantee.spec)

            if parent is None:
                problems.append(
                    f"  - {entry.ref.label()}: its Reference on {on!r} points at "
                    f"{SpecPlane.DOCUMENT.value}:{guarantee.spec}, which is not in the inventory"
                )

            elif isinstance(entry.spec, DocumentSpec) and isinstance(parent.spec, DocumentSpec):
                problems.extend(
                    f"  - {entry.ref.label()}: its Reference on {on!r} can match no row: {reason}"
                    for reason in entry.spec.reference_mismatches(guarantee, parent.spec)  # pyright: ignore[reportUnknownMemberType, reportUnknownArgumentType]
                )

    if problems:
        raise exc.configuration(
            f"Spec inventory does not match the wired dependencies "
            f"({len(problems)} problem(s)):\n" + "\n".join(sorted(problems))
        )

    return tuple(sorted(warnings))


# ....................... #


_GUARD_HINT = (
    "if a framework contribution helper was narrowed to a subset, this route may "
    "belong to a part it excluded"
)


@final
@attrs.define(slots=True, kw_only=True, frozen=True)
class InventoryRouteGuard:
    """The resolve-time inventory check :func:`inventory_route_guard` returns.

    Called with ``(key_name, route)`` on a configurable resolution, it refuses (or warns
    about) a route the inventory does not catalogue; :meth:`admits` answers the same question
    without raising, for a caller deciding whether a plane is wired at all.
    """

    catalogued: frozenset[tuple[SpecPlane, str]]
    allow_unregistered: bool = False
    _warned: set[tuple[SpecPlane, str]] = attrs.field(factory=set, init=False)

    # ....................... #

    def __attrs_post_init__(self) -> None:
        require_bool_flags(self, "allow_unregistered")

    # ....................... #

    def admits(self, key_name: str, route: str) -> bool:
        """Whether a resolution of *key_name* under *route* passes this guard."""

        plane = plane_of_key(key_name)

        return plane is None or (plane, route) in self.catalogued or self.allow_unregistered

    # ....................... #

    def __call__(self, key_name: str, route: str) -> None:
        plane = plane_of_key(key_name)

        if plane is None or (plane, route) in self.catalogued:
            return

        if self.allow_unregistered:
            if (plane, route) not in self._warned:
                self._warned.add((plane, route))
                logger.warning(
                    "Uncatalogued route resolved: %s:%s (via %s) is missing from the "
                    "spec inventory — an export would silently omit it; %s",
                    plane.value,
                    route,
                    key_name,
                    _GUARD_HINT,
                )

            return

        raise exc.configuration(
            f"{plane.value}:{route} resolved (via {key_name}) but missing from the spec "
            f"inventory — an export would silently omit it. Catalogue the spec, or start "
            f"with allow_unregistered=True during incremental adoption. And {_GUARD_HINT}."
        )


def inventory_route_guard(
    registry: FrozenSpecRegistry,
    *,
    allow_unregistered: bool = False,
) -> InventoryRouteGuard:
    """The resolve-time half of reconciliation — closes the routeless-provider gap.

    :func:`reconcile_specs` checks *registrations*, and a plain provider registers no
    route names, so on a plain-provider runtime an uncatalogued spec could be served,
    used, and then silently omitted by an export — the one blind spot an export cannot
    survive. This guard checks *resolutions* instead: the runtime installs it on its
    frozen deps whenever an inventory is declared, and every configurable resolution of
    an inventoried plane key must name a catalogued route or be refused at first use
    (with ``check_wiring`` at startup, that is boot time for everything an operation
    reaches). Non-inventoried keys pass untouched.

    *allow_unregistered* mirrors :func:`reconcile_specs`: the refusal downgrades to one
    warning per route, for incremental adoption.
    """

    # The hint is in both branches. The lenient path is the one an application adopting the
    # inventory actually reads — it is looking at warnings precisely because it does not yet
    # know what it is missing — so a hint only the refusal carries reaches the reader who
    # needs it least.
    return InventoryRouteGuard(
        catalogued=frozenset((entry.plane, entry.name) for entry in registry.entries),
        allow_unregistered=allow_unregistered,
    )
