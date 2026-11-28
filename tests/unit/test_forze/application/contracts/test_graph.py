"""Unit tests for :mod:`forze.application.contracts.graph`.

Covers the declarative graph specs (lookup + structural validation), the
read/write value objects and their defaults, the direction enums, and the
dependency keys/ports. The ports themselves are ``runtime_checkable``
protocols, so they are exercised via ``isinstance`` structural checks.
"""

from decimal import Decimal
from enum import StrEnum
from typing import Literal
from uuid import UUID, uuid4

import pytest
from pydantic import BaseModel

from forze.application.contracts.deps import DepKey
from forze.application.contracts.graph import (
    BaseGraphModulePort,
    EdgeRef,
    GraphCommandDepKey,
    GraphCommandPort,
    GraphDirection,
    GraphEdgeDirectionality,
    GraphEdgeEndpoint,
    GraphEdgeSpec,
    GraphModuleSpec,
    GraphNodeSpec,
    GraphQueryDepKey,
    GraphQueryPort,
    GraphRawQueryDepKey,
    GraphRawQueryPort,
    GraphWalkParams,
    GraphWalkStep,
    NeighborRow,
    ShortestPathParams,
    ShortestPathResult,
    VertexRef,
    normalize_property_filter,
    property_filter_forms,
    resolve_query_directions,
    validate_graph_module_spec,
    validate_property_filter_keys,
)
from forze.base.exceptions import CoreException

# ----------------------- #
# Test fixtures (read DTOs)


class _PersonRead(BaseModel):
    id: str
    name: str


class _TagRead(BaseModel):
    id: str
    label: str


class _KnowsRead(BaseModel):
    since: int


class _Colour(StrEnum):
    RED = "red"


class _NumericPropertyRead(BaseModel):
    id: str
    weight: int


# ....................... #


def _person_node(name: str = "person") -> GraphNodeSpec[_PersonRead]:
    return GraphNodeSpec(name=name, read=_PersonRead)


def _tag_node(name: str = "tag") -> GraphNodeSpec[_TagRead]:
    return GraphNodeSpec(name=name, read=_TagRead)


def _knows_edge(
    *,
    name: str = "knows",
    endpoints: tuple[GraphEdgeEndpoint, ...] = (
        GraphEdgeEndpoint(from_kind="person", to_kind="person"),
    ),
    directionality: GraphEdgeDirectionality = GraphEdgeDirectionality.DIRECTED,
) -> GraphEdgeSpec[_KnowsRead]:
    return GraphEdgeSpec(
        name=name,
        read=_KnowsRead,
        identity="endpoints",
        endpoints=endpoints,
        directionality=directionality,
    )


# ----------------------- #
# Enums


class TestGraphEnums:
    def test_direction_values(self) -> None:
        assert GraphDirection.OUT == "out"
        assert GraphDirection.IN == "in"
        assert GraphDirection.BOTH == "both"
        assert set(GraphDirection) == {
            GraphDirection.OUT,
            GraphDirection.IN,
            GraphDirection.BOTH,
        }

    def test_directionality_values(self) -> None:
        assert GraphEdgeDirectionality.DIRECTED == "directed"
        assert GraphEdgeDirectionality.SYMMETRIC == "symmetric"


# ----------------------- #
# Specs


class TestGraphNodeSpec:
    def test_defaults(self) -> None:
        node = _person_node()
        assert node.read is _PersonRead
        assert node.create is None
        assert node.update is None

    def test_with_create_and_update(self) -> None:
        node = GraphNodeSpec(
            name="person",
            read=_PersonRead,
            create=_PersonRead,
            update=_PersonRead,
        )
        assert node.create is _PersonRead
        assert node.update is _PersonRead


class TestGraphEdgeSpec:
    def test_defaults(self) -> None:
        edge = _knows_edge()
        assert edge.read is _KnowsRead
        assert edge.directionality is GraphEdgeDirectionality.DIRECTED
        assert edge.query_directions is None
        assert edge.endpoints[0].from_kind == "person"

    def test_query_directions_can_be_set(self) -> None:
        edge = GraphEdgeSpec(
            name="knows",
            read=_KnowsRead,
            endpoints=(GraphEdgeEndpoint(from_kind="person", to_kind="person"),),
            directionality=GraphEdgeDirectionality.SYMMETRIC,
            query_directions=frozenset({GraphDirection.BOTH}),
        )
        assert edge.query_directions == frozenset({GraphDirection.BOTH})


class TestGraphModuleSpecLookup:
    def test_node_by_kind_found_and_missing(self) -> None:
        spec = GraphModuleSpec(
            name="social",
            nodes=(_person_node(), _tag_node()),
            edges=(),
        )
        assert spec.graph_node_by_kind("person") is spec.nodes[0]
        assert spec.graph_node_by_kind("tag") is spec.nodes[1]
        assert spec.graph_node_by_kind("missing") is None

    def test_edge_by_kind_found_and_missing(self) -> None:
        spec = GraphModuleSpec(
            name="social",
            nodes=(_person_node(),),
            edges=(_knows_edge(),),
        )
        assert spec.graph_edge_by_kind("knows") is spec.edges[0]
        assert spec.graph_edge_by_kind("nope") is None

    def test_lookup_matches_str_enum_name(self) -> None:
        class Kind(StrEnum):
            PERSON = "person"

        spec = GraphModuleSpec(
            name="social",
            nodes=(GraphNodeSpec(name=Kind.PERSON, read=_PersonRead),),
            edges=(),
        )
        # Lookup uses the string value of the StrEnum name.
        assert spec.graph_node_by_kind("person") is spec.nodes[0]


# ----------------------- #
# validate_graph_module_spec


class TestValidateGraphModuleSpec:
    """A malformed graph module cannot be **constructed**.

    ``validate_graph_module_spec`` has always existed and, until now, was never *called* — it
    had zero call sites outside these tests, so every rule it states was a rule the framework
    did not have. It now runs from ``GraphModuleSpec.__attrs_post_init__``, which is why each
    case here asserts on the *construction* rather than on a separate validate call: an
    incoherent spec never becomes an object.

    Wiring it up promptly caught malformed specs the repo had been carrying — an edge whose
    ``key_field`` named a property its own read model did not declare, so the key could never
    have surfaced on a read.
    """

    def test_valid_spec_passes(self) -> None:
        spec = GraphModuleSpec(
            name="social",
            nodes=(_person_node(), _tag_node()),
            edges=(
                _knows_edge(),
                _knows_edge(
                    name="tagged",
                    endpoints=(GraphEdgeEndpoint(from_kind="person", to_kind="tag"),),
                ),
            ),
        )
        # Constructed, and the standalone validator agrees.
        validate_graph_module_spec(spec)

    def test_empty_nodes_construct_but_are_rejected_when_asked(self) -> None:
        # The one check that is an *opinion* rather than an internal contradiction: an empty
        # module does nothing, but it is not incoherent. So construction allows it and the
        # explicit call can still refuse it.
        spec = GraphModuleSpec(name="empty", nodes=(), edges=())

        validate_graph_module_spec(spec, require_non_empty_nodes=False)

        with pytest.raises(CoreException, match="must be non-empty"):
            validate_graph_module_spec(spec)

    def test_duplicate_node_kind_rejected(self) -> None:
        with pytest.raises(CoreException, match="Duplicate graph node kind"):
            GraphModuleSpec(
                name="social",
                nodes=(_person_node(), _person_node()),
                edges=(),
            )

    def test_duplicate_edge_kind_rejected(self) -> None:
        with pytest.raises(CoreException, match="Duplicate graph edge kind"):
            GraphModuleSpec(
                name="social",
                nodes=(_person_node(),),
                edges=(_knows_edge(), _knows_edge()),
            )

    def test_edge_without_endpoints_rejected(self) -> None:
        with pytest.raises(CoreException, match="at least one GraphEdgeEndpoint"):
            GraphModuleSpec(
                name="social",
                nodes=(_person_node(),),
                edges=(_knows_edge(endpoints=()),),
            )

    def test_unknown_from_kind_rejected(self) -> None:
        with pytest.raises(CoreException, match="unknown from_kind 'ghost'"):
            GraphModuleSpec(
                name="social",
                nodes=(_person_node(),),
                edges=(
                    _knows_edge(
                        endpoints=(GraphEdgeEndpoint(from_kind="ghost", to_kind="person"),),
                    ),
                ),
            )

    def test_unknown_to_kind_rejected(self) -> None:
        with pytest.raises(CoreException, match="unknown to_kind 'ghost'"):
            GraphModuleSpec(
                name="social",
                nodes=(_person_node(),),
                edges=(
                    _knows_edge(
                        endpoints=(GraphEdgeEndpoint(from_kind="person", to_kind="ghost"),),
                    ),
                ),
            )

    def test_a_keyed_edge_with_no_key_is_rejected_and_names_both_ways_out(self) -> None:
        """The shape a first edge declaration falls into — and the framework's only chance.

        ``identity`` defaults to ``"key"`` and ``key_field`` to ``None``, so the shortest edge
        anyone would write is a **keyed edge with no key**: nothing can address it, and it used
        to construct happily and fail at the first ``get_edge``.

        Which fix is right is a *modelling* question the framework cannot answer — it turns on
        whether two of these edges can ever run between the same pair — so the message must
        offer both, or it sends half the readers the wrong way. (forze's own weighted-path tests
        were on the wrong side of exactly this distinction.)
        """

        with pytest.raises(CoreException) as exc_info:
            GraphModuleSpec(
                name="social",
                nodes=(_person_node(),),
                edges=(
                    GraphEdgeSpec(
                        name="knows",
                        read=_PersonRead,
                        endpoints=(GraphEdgeEndpoint(from_kind="person", to_kind="person"),),
                        directionality=GraphEdgeDirectionality.DIRECTED,
                    ),
                ),
            )

        message = str(exc_info.value)

        assert exc_info.value.code == "graph_spec_missing_key_field"
        assert "identity='endpoints'" in message  # at most one per pair
        assert "key_field" in message  # …or they are distinct entities

    def test_a_key_field_absent_from_its_read_model_is_rejected(self) -> None:
        # ``key_field`` names the *read* field that supplies ``EdgeRef.key``, so a key the read
        # model does not carry could never surface on a read. The repo was carrying one.
        with pytest.raises(CoreException, match="is not a field of its read model"):
            GraphModuleSpec(
                name="social",
                nodes=(_person_node(),),
                edges=(
                    GraphEdgeSpec(
                        name="knows",
                        read=_PersonRead,
                        identity="key",
                        key_field="nope",
                        endpoints=(GraphEdgeEndpoint(from_kind="person", to_kind="person"),),
                        directionality=GraphEdgeDirectionality.DIRECTED,
                    ),
                ),
            )


# ----------------------- #
# Value objects


class TestRefs:
    def test_vertex_ref_frozen(self) -> None:
        ref = VertexRef(kind="person", key="p1")
        assert (ref.kind, ref.key) == ("person", "p1")
        with pytest.raises(attrs_frozen_error()):
            ref.kind = "tag"  # type: ignore[misc]

    def test_edge_ref_by_key(self) -> None:
        ref = EdgeRef.by_key("knows", "e1")
        assert (ref.kind, ref.key) == ("knows", "e1")
        assert ref.is_keyed
        assert ref.from_ref is None and ref.to_ref is None

    def test_edge_ref_by_endpoints(self) -> None:
        a = VertexRef(kind="person", key="p1")
        b = VertexRef(kind="person", key="p2")
        ref = EdgeRef.by_endpoints("knows", a, b)
        assert not ref.is_keyed
        assert ref.from_ref == a and ref.to_ref == b
        assert ref.key is None

    def test_edge_ref_requires_exactly_one_mode(self) -> None:
        with pytest.raises(CoreException, match="key or a"):
            EdgeRef(kind="knows")  # neither mode

        a = VertexRef(kind="person", key="p1")
        with pytest.raises(CoreException, match="not both"):
            EdgeRef(kind="knows", key="e1", from_ref=a, to_ref=a)  # both modes

        with pytest.raises(CoreException, match="both from_ref and to_ref"):
            EdgeRef(kind="knows", from_ref=a)  # partial endpoints

    def test_endpoint(self) -> None:
        ep = GraphEdgeEndpoint(from_kind="person", to_kind="tag")
        assert (ep.from_kind, ep.to_kind) == ("person", "tag")


class TestScopedWalkParams:
    def test_valid(self) -> None:
        from forze.application.contracts.graph import GraphPathStep, ScopedWalkParams

        params = ScopedWalkParams(
            steps=[GraphPathStep(edge_kinds=frozenset({"knows"}), min_hops=1, max_hops=3)],
            target_kind="person",
        )
        assert len(params.steps) == 1
        assert params.limit == 100

    def test_step_rejects_bad_hop_bounds(self) -> None:
        from forze.application.contracts.graph import GraphPathStep

        with pytest.raises(CoreException, match="graph_path_step_bounds"):
            GraphPathStep(min_hops=3, max_hops=1)

        with pytest.raises(CoreException, match="graph_path_step_bounds"):
            GraphPathStep(min_hops=-1, max_hops=2)

    def test_rejects_empty_steps(self) -> None:
        from forze.application.contracts.graph import ScopedWalkParams

        with pytest.raises(CoreException, match="graph_scoped_walk_steps"):
            ScopedWalkParams(steps=[], target_kind="person")

    def test_rejects_nonpositive_limit(self) -> None:
        from forze.application.contracts.graph import GraphPathStep, ScopedWalkParams

        with pytest.raises(CoreException, match="graph_scoped_walk_limit"):
            ScopedWalkParams(
                steps=[GraphPathStep()],
                target_kind="person",
                limit=0,
            )

    def test_step_rejects_non_integer_hops(self) -> None:
        from forze.application.contracts.graph import GraphPathStep

        with pytest.raises(CoreException, match="graph_path_step_bounds"):
            GraphPathStep(min_hops="1", max_hops=2)  # type: ignore[arg-type]

        with pytest.raises(CoreException, match="graph_path_step_bounds"):
            GraphPathStep(min_hops=1, max_hops="3]->() //")  # type: ignore[arg-type]

    def test_rejects_non_integer_limit(self) -> None:
        from forze.application.contracts.graph import GraphPathStep, ScopedWalkParams

        with pytest.raises(CoreException, match="graph_scoped_walk_limit"):
            ScopedWalkParams(
                steps=[GraphPathStep()],
                target_kind="person",
                limit="10",  # type: ignore[arg-type]
            )


class TestShortestPathParams:
    def test_valid(self) -> None:
        params = ShortestPathParams(max_hops=4)
        assert params.max_hops == 4
        assert params.weight_property is None

    def test_zero_max_hops_allowed(self) -> None:
        # 0 is a legitimate degenerate bound: only a zero-length path can qualify.
        assert ShortestPathParams(max_hops=0).max_hops == 0

    def test_rejects_negative_max_hops(self) -> None:
        with pytest.raises(CoreException, match="graph_shortest_path_bounds"):
            ShortestPathParams(max_hops=-3)

    def test_rejects_non_integer_max_hops(self) -> None:
        with pytest.raises(CoreException, match="graph_shortest_path_bounds"):
            ShortestPathParams(max_hops="5]->() DETACH DELETE n //")  # type: ignore[arg-type]

        with pytest.raises(CoreException, match="graph_shortest_path_bounds"):
            ShortestPathParams(max_hops=2.5)  # type: ignore[arg-type]


class TestKeyField:
    def test_node_key_field_default_and_override(self) -> None:
        assert _person_node().key_field == "id"
        assert GraphNodeSpec(name="x", read=_PersonRead, key_field="name").key_field == "name"

    def test_keyed_edge_requires_existing_key_field(self) -> None:
        # Refused at construction — the module never becomes an object.
        with pytest.raises(CoreException, match="key_field"):
            GraphModuleSpec(
                name="m",
                nodes=(_person_node(),),
                edges=(
                    GraphEdgeSpec(
                        name="knows",
                        read=_KnowsRead,
                        identity="key",
                        key_field="missing",
                        endpoints=(GraphEdgeEndpoint(from_kind="person", to_kind="person"),),
                        directionality=GraphEdgeDirectionality.DIRECTED,
                    ),
                ),
            )


class TestKeyFieldTyping:
    """A key the store keeps as a native scalar can never match the string VertexRef holds.

    Measured on Neo4j with an int key: the writes land, ``find_vertices`` returns the rows,
    and every *keyed* read comes back empty — no error, just an empty graph. The mock keys
    its store by ``str(value)`` and answers all of them correctly, so the fault appears only
    in production. Refused at construction instead.
    """

    class _NumericKeyRead(BaseModel):
        id: int
        name: str

    class _DecimalKeyRead(BaseModel):
        id: Decimal

    class _BoolKeyRead(BaseModel):
        id: bool

    class _UuidKeyRead(BaseModel):
        id: UUID

    class _StrEnumKeyRead(BaseModel):
        id: _Colour

    class _OptionalNumericKeyRead(BaseModel):
        id: int | None

    class _ListKeyRead(BaseModel):
        id: list[str]

    class _DictKeyRead(BaseModel):
        id: dict[str, str]

    class _BareListKeyRead(BaseModel):
        id: list

    class _BareDictKeyRead(BaseModel):
        id: dict

    class _LiteralIntKeyRead(BaseModel):
        id: Literal[1]

    class _MixedLiteralKeyRead(BaseModel):
        id: Literal["a", 2]

    class _LiteralStrKeyRead(BaseModel):
        id: Literal["a", "b"]

    @pytest.mark.parametrize(
        "read",
        [
            _NumericKeyRead,
            _BoolKeyRead,
            _OptionalNumericKeyRead,
            _ListKeyRead,
            _DictKeyRead,
            _BareListKeyRead,
            _BareDictKeyRead,
            _LiteralIntKeyRead,
            _MixedLiteralKeyRead,
        ],
        ids=[
            "int",
            "bool",
            "optional-int",
            # A container serializes to a JSON array or object, so it matches a string key
            # no better than an int does. Reached through get_origin: get_args(list[str])
            # is (str,), which read as "a string key" until the origin was checked first.
            "list",
            "dict",
            # Both spellings, because they take different paths and only one was covered:
            # a bare `list` is a type, so it short-circuits on the isinstance branch and
            # never reaches the origin check that catches `list[str]`.
            "bare-list",
            "bare-dict",
            # get_args of a Literal are *values*, not types, so walking them found nothing
            # that was a type and accepted a plain int key.
            "literal-int",
            "literal-mixed",
        ],
    )
    def test_a_numeric_key_field_is_refused_at_construction(
        self, read: type[BaseModel]
    ) -> None:
        with pytest.raises(CoreException) as ei:
            GraphNodeSpec(name="numeric", read=read)

        assert ei.value.code == "graph_non_string_key_field"

    def test_the_same_refusal_applies_to_a_keyed_edge(self) -> None:
        with pytest.raises(CoreException) as ei:
            GraphEdgeSpec(
                name="numeric_edge",
                read=self._NumericKeyRead,
                identity="key",
                key_field="id",
                endpoints=(GraphEdgeEndpoint(from_kind="person", to_kind="person"),),
                directionality=GraphEdgeDirectionality.DIRECTED,
            )

        assert ei.value.code == "graph_non_string_key_field"

    @pytest.mark.parametrize(
        "read",
        [_PersonRead, _UuidKeyRead, _StrEnumKeyRead, _DecimalKeyRead, _LiteralStrKeyRead],
        ids=["str", "uuid", "str-enum", "decimal", "literal-str"],
    )
    def test_anything_that_serializes_as_a_string_is_accepted(
        self, read: type[BaseModel]
    ) -> None:
        # The guard is a denylist on purpose: a UUID and a str-valued enum both reach the
        # store as text and match a VertexRef fine, and refusing them would be a false
        # positive on legitimate wiring.
        #
        # Decimal is in this list rather than the refused one because model_dump(mode="json")
        # renders it as a string: measured on Neo4j the property lands as STRING and every
        # keyed read resolves, where the same probe with an int key lands as INTEGER and
        # returns nothing. See test_decimal_key_round_trips_through_the_json_property_form.
        assert GraphNodeSpec(name="ok", read=read).key_field == "id"

    def test_decimal_key_round_trips_through_the_json_property_form(self) -> None:
        # The reason Decimal is accepted, asserted rather than assumed: the write path is
        # model_dump(mode="json"), and the key a VertexRef carries is str(value). If those
        # two ever stop agreeing, a Decimal key becomes the silent empty read the int key
        # was, so pin the agreement here — the engine legs live in the Neo4j suite.
        class _Item(BaseModel):
            id: Decimal

        for raw in ("123.45", "1E+2", "-3.75", "12345678901234567890.123456789"):
            dumped = _Item(id=Decimal(raw)).model_dump(mode="json")["id"]

            assert isinstance(dumped, str)
            assert dumped == str(Decimal(raw))

    def test_a_key_field_the_model_does_not_declare_is_left_to_the_existing_check(
        self,
    ) -> None:
        # Not this guard's job — the module-level validation already refuses an unknown
        # key_field, and duplicating it here would report the wrong cause.
        assert GraphNodeSpec(name="ok", read=_PersonRead, key_field="absent").key_field == "absent"

    def test_a_numeric_non_key_property_is_untouched(self) -> None:
        # The rule is about the KEY alone: ordinary numeric properties are the point of
        # having typed properties at all.
        assert GraphNodeSpec(name="ok", read=_NumericPropertyRead).key_field == "id"


class TestResolveQueryDirections:
    def test_directed_default(self) -> None:
        edge = _knows_edge(directionality=GraphEdgeDirectionality.DIRECTED)
        assert resolve_query_directions(edge) == frozenset({GraphDirection.OUT, GraphDirection.IN})

    def test_symmetric_default(self) -> None:
        edge = _knows_edge(directionality=GraphEdgeDirectionality.SYMMETRIC)
        assert resolve_query_directions(edge) == frozenset({GraphDirection.BOTH})

    def test_explicit_override(self) -> None:
        edge = GraphEdgeSpec(
            name="knows",
            read=_KnowsRead,
            identity="endpoints",
            endpoints=(GraphEdgeEndpoint(from_kind="person", to_kind="person"),),
            directionality=GraphEdgeDirectionality.DIRECTED,
            query_directions=frozenset({GraphDirection.OUT}),
        )
        assert resolve_query_directions(edge) == frozenset({GraphDirection.OUT})


class TestWalkValueObjects:
    def test_walk_params_defaults(self) -> None:
        params = GraphWalkParams(max_depth=3, max_results=100)
        assert params.direction is GraphDirection.BOTH
        assert params.edge_kinds == frozenset()

    def test_walk_params_overrides(self) -> None:
        params = GraphWalkParams(
            max_depth=2,
            max_results=10,
            direction=GraphDirection.OUT,
            edge_kinds=frozenset({"knows"}),
        )
        assert params.direction is GraphDirection.OUT
        assert params.edge_kinds == frozenset({"knows"})

    def test_walk_params_reject_bad_bounds(self) -> None:
        with pytest.raises(CoreException, match="graph_walk_params_bounds"):
            GraphWalkParams(max_depth=0, max_results=10)

        with pytest.raises(CoreException, match="graph_walk_params_bounds"):
            GraphWalkParams(max_depth=-1, max_results=10)

        with pytest.raises(CoreException, match="graph_walk_params_bounds"):
            GraphWalkParams(max_depth=3, max_results=0)

    def test_walk_params_reject_non_integer_bounds(self) -> None:
        with pytest.raises(CoreException, match="graph_walk_params_bounds"):
            GraphWalkParams(
                max_depth="3] MATCH (x) DETACH DELETE x //",  # type: ignore[arg-type]
                max_results=10,
            )

        with pytest.raises(CoreException, match="graph_walk_params_bounds"):
            GraphWalkParams(max_depth=True, max_results=10)

        with pytest.raises(CoreException, match="graph_walk_params_bounds"):
            GraphWalkParams(max_depth=3, max_results=2.5)  # type: ignore[arg-type]

    def test_walk_step_root(self) -> None:
        step = GraphWalkStep(
            depth=0,
            vertex=_PersonRead(id="p1", name="Ada"),
            from_parent=None,
            parent_ref=None,
        )
        assert step.depth == 0
        assert step.from_parent is None
        assert step.parent_ref is None

    def test_walk_step_child(self) -> None:
        step = GraphWalkStep(
            depth=1,
            vertex=_PersonRead(id="p2", name="Bob"),
            from_parent=_KnowsRead(since=2020),
            parent_ref=VertexRef(kind="person", key="p1"),
        )
        assert step.depth == 1
        assert step.parent_ref == VertexRef(kind="person", key="p1")

    def test_neighbor_row(self) -> None:
        row = NeighborRow(
            other=_PersonRead(id="p2", name="Bob"),
            via_edge=_KnowsRead(since=2021),
            direction=GraphDirection.OUT,
        )
        assert row.direction is GraphDirection.OUT
        assert isinstance(row.other, _PersonRead)


class TestShortestPath:
    def test_params_defaults(self) -> None:
        params = ShortestPathParams(max_hops=5)
        assert params.max_hops == 5
        assert params.edge_kinds == frozenset()
        assert not hasattr(params, "max_paths")

    def test_result_parallel_sequences(self) -> None:
        v0 = _PersonRead(id="p1", name="Ada")
        v1 = _PersonRead(id="p2", name="Bob")
        e0 = _KnowsRead(since=2019)
        result = ShortestPathResult(vertices=(v0, v1), edges=(e0,))
        assert len(result.vertices) == len(result.edges) + 1


# ----------------------- #
# Deps keys and ports


class TestGraphDeps:
    def test_dep_keys_are_named(self) -> None:
        assert isinstance(GraphQueryDepKey, DepKey)
        assert isinstance(GraphCommandDepKey, DepKey)
        assert GraphQueryDepKey.name == "graph_query"
        assert GraphCommandDepKey.name == "graph_command"

    def test_dep_keys_distinct(self) -> None:
        assert GraphQueryDepKey != GraphCommandDepKey
        assert GraphRawQueryDepKey != GraphQueryDepKey
        assert GraphRawQueryDepKey.name == "graph_raw_query"


async def _empty_stream():
    """An async generator yielding nothing — the stream methods' shape, not their behaviour."""

    return
    yield  # pragma: no cover  (makes this a generator)


class TestGraphPortProtocols:
    """``runtime_checkable`` structural checks for the port protocols."""

    def test_query_port_structural_match(self) -> None:
        spec = GraphModuleSpec(name="g", nodes=(_person_node(),), edges=())

        class _Query:
            def __init__(self) -> None:
                self.spec = spec

            async def get_vertex(self, ref):
                return None

            async def get_vertices(self, refs):
                return []

            async def get_edge(self, ref):
                return None

            async def get_edges(self, refs):
                return []

            async def vertex_exists(self, ref):
                return False

            async def edge_exists(self, ref):
                return False

            async def count_vertices(self, node_kind, *, property_filter=None):
                return 0

            async def count_edges(self, edge_kind, *, property_filter=None):
                return 0

            async def neighbors(
                self,
                origin,
                direction,
                edge_kinds,
                *,
                limit,
                to_vertex_kinds=None,
            ):
                return []

            async def incident_edges(
                self,
                origin,
                direction,
                edge_kinds,
                *,
                limit,
            ):
                return []

            async def expand(self, start, params):
                return []

            async def shortest_path(self, from_ref, to_ref, params):
                return None

            async def scoped_walk(self, anchor, params):
                return []

            async def k_shortest_paths(self, from_ref, to_ref, params, *, k):
                return []

            async def find_vertices(
                self,
                node_kind,
                *,
                property_filter=None,
                limit=100,
                offset=0,
            ):
                return []

            async def find_edges(
                self,
                edge_kind,
                *,
                property_filter=None,
                limit=100,
                offset=0,
            ):
                return []

            def find_vertices_stream(
                self,
                node_kind,
                *,
                property_filter=None,
                chunk_size=500,
            ):
                return _empty_stream()

            def find_edges_stream(
                self,
                edge_kind,
                *,
                property_filter=None,
                chunk_size=500,
            ):
                return _empty_stream()

            async def vertex_degree(self, ref, *, direction=GraphDirection.BOTH, edge_kinds=None):
                return 0

            async def count_neighbors(self, ref, *, direction=GraphDirection.BOTH, edge_kinds=None):
                return 0

        assert isinstance(_Query(), GraphQueryPort)
        assert isinstance(_Query(), BaseGraphModulePort)

    def test_incomplete_query_port_not_match(self) -> None:
        class _Partial:
            spec = None

        assert not isinstance(_Partial(), GraphQueryPort)

    def test_command_port_structural_match(self) -> None:
        spec = GraphModuleSpec(name="g", nodes=(_person_node(),), edges=())

        class _Command:
            def __init__(self) -> None:
                self.spec = spec

            async def create_vertex(self, node_kind, cmd, *, return_new=True):
                return None

            async def update_vertex(self, ref, cmd):
                return cmd

            async def delete_vertex(self, ref):
                return None

            async def create_edge(self, edge_kind, cmd, *, return_new=True):
                return None

            async def update_edge(self, ref, cmd):
                return cmd

            async def delete_edge(self, ref):
                return None

            async def create_vertices(self, items, *, return_new=True):
                return None

            async def create_edges(self, items, *, return_new=True):
                return None

            async def ensure_vertex(self, node_kind, cmd, *, return_new=True):
                return None

            async def ensure_edge(self, edge_kind, cmd, *, return_new=True):
                return None

            async def delete_vertices(self, refs):
                return None

            async def delete_edges(self, refs):
                return None

        assert isinstance(_Command(), GraphCommandPort)

    def test_raw_query_port_structural_match(self) -> None:
        spec = GraphModuleSpec(name="g", nodes=(_person_node(),), edges=())

        class _Raw:
            def __init__(self) -> None:
                self.spec = spec

            async def run(self, query, params=None):
                return []

        assert isinstance(_Raw(), GraphRawQueryPort)


# ----------------------- #
# Helpers


def attrs_frozen_error() -> type[Exception]:
    """``attrs`` raises ``FrozenInstanceError`` on assignment to frozen slots."""

    import attrs

    return attrs.exceptions.FrozenInstanceError


# ....................... #


class TestPropertyFilterHelpers:
    """The empty/absent-filter short circuits both helpers take before doing any work."""

    @pytest.mark.parametrize("empty", [None, {}])
    def test_key_validation_accepts_an_absent_filter(self, empty: dict[str, object] | None) -> None:
        """No filter is not a malformed filter — a caller passing none must not be refused."""

        validate_property_filter_keys(empty)

    @pytest.mark.parametrize("empty", [None, {}])
    def test_normalization_of_an_absent_filter_is_none(
        self, empty: dict[str, object] | None
    ) -> None:
        """``None`` rather than an empty dict, so an adapter can branch on "no filter" and
        skip building a WHERE clause at all."""

        assert normalize_property_filter(empty) is None

    def test_normalization_converts_only_the_values(self) -> None:
        """Keys are left alone (``validate_property_filter_keys`` owns those); values are
        coerced to what ``model_dump(mode="json")`` writes."""

        ref = uuid4()
        normalized = normalize_property_filter({"ref": ref, "count": 3, "name": "x"})

        assert normalized == {"ref": str(ref), "count": 3, "name": "x"}

    def test_a_decimal_filter_matches_any_text_it_may_be_stored_as(self) -> None:
        """A forze model writes ``0``, an earlier one wrote ``0.00000000``, and a plain model
        (and data written before forze did) holds ``0E-8``; a filter on the value matches
        all three."""

        forms = property_filter_forms(
            {
                "zero": Decimal("0E-8"),
                "big": Decimal("1E+3"),
                "plain": Decimal("1.5"),
                "scaled": Decimal("5.0000"),
            }
        )

        assert forms == {
            "zero": ["0", "0.00000000", "0E-8"],
            "big": ["1000", "1E+3"],
            "plain": ["1.5"],
            "scaled": ["5", "5.0000"],
        }
        assert property_filter_forms(None) is None

    def test_a_decimal_filter_carries_its_own_scale_only(self) -> None:
        """The texts are those of the value as given: a filter without the trailing zeros does
        not reach a property an earlier forze model stored with them (``"5.0000"``)."""

        assert property_filter_forms({"bare": Decimal("5")}) == {"bare": ["5"]}

    def test_the_earlier_text_is_written_out_only_up_to_an_exponent_of_100(self) -> None:
        """An earlier forze model wrote ``1.0E+101`` (exponent 100) out in full and kept
        ``1.0E+102`` (exponent 101) scientific; the filter's earlier form does the same."""

        assert property_filter_forms({"edge": Decimal("1.0E+101")}) == {
            "edge": ["1E+101", "1" + "0" * 101, "1.0E+101"]
        }
        assert property_filter_forms({"past": Decimal("1.0E+102")}) == {
            "past": ["1E+102", "1.0E+102"]
        }

    def test_a_filter_form_is_what_a_forze_model_stores(self) -> None:
        """Whatever the value's shape, one of its forms is the text a forze model's JSON
        dump writes for it — a set in its one order (mixed types included), its Decimals as
        the set encoder leaves them."""

        from forze.domain.models import BaseDTO

        class _Props(BaseDTO):
            flat: list[Decimal]
            nested: dict[str, list[Decimal]]
            tags: set[Decimal]
            mixed: set[object]

        props = _Props(
            flat=[Decimal("1E+3")],
            nested={"a": [Decimal("0E-8")]},
            tags={Decimal("1E+3"), Decimal("0E-8")},
            mixed={1, "a"},
        )
        stored = props.model_dump(mode="json")
        forms = property_filter_forms(props.model_dump(mode="python")) or {}

        for key, value in stored.items():
            assert value in forms[key], (key, value, forms[key])
