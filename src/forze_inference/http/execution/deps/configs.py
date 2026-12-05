"""Route configs for served-model inference over HTTP."""

from collections.abc import Mapping
from math import isfinite
from typing import Any, Literal, final, get_args

import attrs

from forze.application.contracts.egress import require_egress_acknowledged
from forze.application.contracts.inference import InferenceSpec
from forze.application.contracts.resolution import NamedResourceSpec
from forze.application.contracts.tenancy import TenantAwareIntegrationConfig
from forze.base.exceptions import exc

from ...protocols import (
    CHAT_REQUEST_KEYS,
    MESSAGES_REQUEST_KEYS,
    AnthropicMessagesProtocol,
    ChatTokenCapField,
    InferenceOutputMode,
    InferenceStructuredOutput,
    KserveV2Protocol,
    MlflowProtocol,
    OpenAiChatProtocol,
    PromptTemplate,
    WireProtocol,
    chat_output_schema,
    copy_extra_body,
    json_object_instruction,
    messages_output_schema,
    validate_extra_body,
    validate_flat_scalar_fields,
    validate_prompt_template,
    validate_text_output,
)

# ----------------------- #

InferenceWireProtocolName = Literal["kserve_v2", "mlflow", "openai_chat", "anthropic_messages"]
"""Supported serving dialects (JSON-record scope)."""

_GENERATION_DIALECTS = frozenset({"openai_chat", "anthropic_messages"})
"""The dialects that ask a model for a completion, and so read the generation fields below.

Named once rather than checked as one protocol at a time: a pairing check keyed on a single
dialect passes a prompt through unread the moment a second one arrives, which is the failure
the check exists to prevent."""

_PROTOCOL_NAMES = frozenset(get_args(InferenceWireProtocolName))
_OUTPUT_MODES = frozenset(get_args(InferenceOutputMode))
_STRUCTURED_OUTPUTS = frozenset(get_args(InferenceStructuredOutput))
_TOKEN_CAP_FIELDS = frozenset(get_args(ChatTokenCapField))
"""The closed sets behind the literal annotations, read off the aliases so they cannot
drift. `attrs` does not enforce a `Literal` at runtime, and none of these values would fail
loudly on its own if let through: an unknown protocol would reach `wire_protocol()` as an
internal error, and an unknown output mode would make the encoder send no constraint while
the decoder still expects JSON."""

_TEMPERATURE_CEILINGS: dict[str, float] = {"openai_chat": 2.0, "anthropic_messages": 1.0}
"""The highest temperature each generation endpoint accepts.

A route names its dialect, so which ceiling applies is known at wiring — and a value above
it is rejected by the provider on every request, which is a boot error wearing a runtime
error's clothes."""

_REQUEST_KEYS: dict[str, frozenset[str]] = {
    "openai_chat": CHAT_REQUEST_KEYS,
    "anthropic_messages": MESSAGES_REQUEST_KEYS,
}
"""The keys each generation dialect writes itself, which ``extra_body`` may not name."""

_GENERATION_FIELDS = (
    "prompt",
    "output_mode",
    "structured_output",
    "temperature",
    "max_output_tokens",
    "max_output_tokens_field",
    "extra_body",
)
"""Fields only a generation dialect reads. Refused on the others rather than ignored: a
prompt on a KServe route is a wiring mistake, and silently dropping it would send the model
a request the operator believes was shaped by it."""

# ....................... #


def _in_closed_set(value: object, names: frozenset[str]) -> bool:
    """Whether *value* is one of *names*, without hashing a non-string first."""

    return isinstance(value, str) and value in names


# ....................... #


@final
@attrs.define(slots=True, kw_only=True, frozen=True)
class HttpInferenceConfig(TenantAwareIntegrationConfig):
    """Wiring config for one served-model inference route.

    Features cross the process (and usually the network) boundary **in plaintext** — the
    model needs real values, so field encryption cannot apply. The operator must state
    that consciously via :attr:`acknowledge_data_egress`; wiring fails closed until then.
    """

    protocol: InferenceWireProtocolName
    """Which wire dialect the endpoint speaks. ``kserve_v2`` covers KServe, mlserver,
    Seldon and Triton's HTTP frontend; ``mlflow`` is the legacy ``/invocations`` scoring
    protocol; ``openai_chat`` covers anything speaking ``/v1/chat/completions``;
    ``anthropic_messages`` speaks Anthropic's native ``/v1/messages``, where a schema
    constraint is honoured and the compatibility endpoint's is not."""

    model_name: NamedResourceSpec
    """Server-side model id — a static name or a ``(tenant_id) -> name`` resolver for
    per-tenant models (namespace-tier isolation)."""

    acknowledge_data_egress: bool = False
    """Must be ``True``: an explicit statement that this route sends feature values in
    plaintext to an external endpoint."""

    max_batch_size: int | None = None
    """Hard per-call instance cap the endpoint imposes, or ``None`` for unbounded.
    ``predict_many`` refuses an oversized batch whole; ``predict_stream`` sub-batches
    its wire calls to the cap."""

    deterministic: bool = False
    """Declare that the served model returns the same output for the same input
    (advertised via capabilities; the adapter cannot verify it)."""

    prompt: PromptTemplate | None = None
    """The generation prompt, required by a generation dialect and refused by the scoring
    ones.

    Prompt-shaped configuration lives here rather than in handler code for the reason the
    procedure plane keeps its SQL in wiring: what the model is asked is a reviewed
    deployment fact, and a handler that passes a typed instance cannot drift from it."""

    output_mode: InferenceOutputMode | None = None
    """Generation dialects only; defaults to ``structured``.

    ``structured`` constrains the completion to the output model's JSON schema, so the
    route answers with a validated ``Out``. ``text`` takes completion prose into a
    one-field ``str`` output model."""

    structured_output: InferenceStructuredOutput | None = None
    """How ``output_mode='structured'`` asks ``openai_chat`` for its output; refused anywhere
    else. Defaults to ``json_schema``.

    ``json_schema`` sends the output model's schema as a strict constraint. ``json_object``
    serves a host that refuses that format (DeepSeek): the schema goes in the system
    message, the host guarantees only valid JSON, and the shape is enforced by validating
    the reply — so the strict constraint's wiring refusals do not apply."""

    temperature: float | None = None
    """Generation dialects only: sampling temperature, omitted when unset.

    Sampling is configuration, never a per-call option — a route's behaviour is a reviewed
    wiring fact, the same stance the port takes on which model answers."""

    max_output_tokens: int | None = None
    """Generation dialects only: completion-length ceiling.

    Omitted when unset on ``openai_chat``, where the endpoint has its own default;
    **required** on ``anthropic_messages``, whose endpoint requires ``max_tokens`` on every
    request, so a route without one could not make a single valid call."""

    max_output_tokens_field: ChatTokenCapField | None = None
    """``openai_chat`` only: the request field that carries ``max_output_tokens``.
    Defaults to ``max_completion_tokens``, OpenAI's current name; a host that documents only
    ``max_tokens`` (DeepSeek) takes that one. Refused without ``max_output_tokens``, since
    it would name a field nothing fills."""

    # Out of the hash: a read-only mapping has none, and equal configs still hash alike.
    extra_body: Mapping[str, Any] | None = attrs.field(
        default=None, converter=copy_extra_body, hash=False
    )
    """Generation dialects only: fields merged into every request, for a host's own switches,
    such as DeepSeek's ``{"thinking": {"type": "disabled"}}``.

    Config, as sampling is, and refused at wiring when it names a key the dialect writes
    itself, so an extra cannot replace the prompt, the constraint or the cap, or when it
    names ``stream`` or ``n``, which change the reply's shape. The route keeps a copy taken
    at wiring."""

    # ....................... #

    def __attrs_post_init__(self) -> None:
        super().__attrs_post_init__()

        self._validate_vocabulary()
        self._validate_limits()

        if self.extra_body is not None and self.protocol in _REQUEST_KEYS:
            validate_extra_body(
                self.extra_body,
                dialect=self.protocol,
                written=_REQUEST_KEYS[self.protocol],
            )

        # Sensitivity is not a choice here: a served model needs real values, so a route
        # always carries them out. The shared gate is called with that fixed, which is why
        # this config exposes no `egress_sensitive` knob to turn it off.
        require_egress_acknowledged(
            subject="HttpInferenceConfig",
            detail=(
                "this route sends feature values in plaintext to an external endpoint, "
                "and the operator must state that consciously."
            ),
            egress_sensitive=True,
            acknowledged=self.acknowledge_data_egress,
        )

        self._validate_dialect_pairing()

    # ....................... #

    def _validate_vocabulary(self) -> None:
        """The closed sets `attrs` does not enforce at runtime.

        A value is checked as a string first: membership in a frozenset hashes it, so an
        unhashable value such as a list would raise `TypeError` instead of the refusal.
        """

        if not _in_closed_set(self.protocol, _PROTOCOL_NAMES):
            raise exc.configuration(
                f"HttpInferenceConfig.protocol={self.protocol!r} is not a wire dialect this "
                f"plane speaks; choose one of {', '.join(sorted(_PROTOCOL_NAMES))}."
            )

        if self.output_mode is not None and not _in_closed_set(self.output_mode, _OUTPUT_MODES):
            raise exc.configuration(
                f"HttpInferenceConfig.output_mode={self.output_mode!r} is not a generation "
                f"mode; choose one of {', '.join(sorted(_OUTPUT_MODES))}."
            )

        if self.structured_output is not None and not _in_closed_set(
            self.structured_output, _STRUCTURED_OUTPUTS
        ):
            raise exc.configuration(
                f"HttpInferenceConfig.structured_output={self.structured_output!r} is not a "
                f"structured-output strategy; choose one of "
                f"{', '.join(sorted(_STRUCTURED_OUTPUTS))}."
            )

        if self.max_output_tokens_field is not None and not _in_closed_set(
            self.max_output_tokens_field, _TOKEN_CAP_FIELDS
        ):
            raise exc.configuration(
                f"HttpInferenceConfig.max_output_tokens_field="
                f"{self.max_output_tokens_field!r} is not a token-cap field; choose one of "
                f"{', '.join(sorted(_TOKEN_CAP_FIELDS))}."
            )

    # ....................... #

    def _validate_limits(self) -> None:
        """Numeric types and bounds, each refused at wiring rather than by the endpoint."""

        # The annotations are not enforced at runtime, and every one of these values is
        # then acted on somewhere it cannot be: a string reaches a comparison, `True`
        # passes as a number (it is an int), and a fractional cap reaches
        # `itertools.batched`, which takes integers only.
        if self.temperature is not None and (
            isinstance(self.temperature, bool) or not isinstance(self.temperature, (int, float))  # pyright: ignore[reportUnnecessaryIsInstance]
        ):
            raise exc.configuration(
                f"HttpInferenceConfig.temperature must be a number, got "
                f"{type(self.temperature).__name__}."
            )

        for field in ("max_output_tokens", "max_batch_size"):
            count = getattr(self, field)

            if count is not None and (isinstance(count, bool) or not isinstance(count, int)):
                raise exc.configuration(
                    f"HttpInferenceConfig.{field} must be a whole number of instances, got "
                    f"{type(count).__name__}."
                )

        # NaN and the infinities pass every comparison below (`nan < 1` is False), and
        # JSON cannot carry them — the request fails to serialize at the client, before the
        # endpoint, which is a wiring mistake surfacing as a runtime error. Floats only: an
        # int is finite by definition, and `isfinite` converts to float first, so a large
        # one (10**400) would raise `OverflowError` here instead of being refused by name.
        for field in ("temperature", "max_output_tokens"):
            value = getattr(self, field)

            if isinstance(value, float) and not isfinite(value):
                raise exc.configuration(
                    f"HttpInferenceConfig.{field}={value} is not a finite number, and a "
                    "request carrying it cannot be serialized."
                )

            # The same requirement for an integer, which has its own way of being
            # unserializable: past the interpreter's decimal-conversion limit, JSON refuses
            # it with a bare ValueError at the client. Expressed as the conversion that
            # fails, because computing the digit count needs that conversion.
            if isinstance(value, int):
                try:
                    str(value)

                except ValueError as e:
                    raise exc.configuration(
                        f"HttpInferenceConfig.{field} has more digits than a request can "
                        f"carry ({e}); a generation limit is a small whole number."
                    ) from e

        # Both are sent to the provider verbatim, and both have a value the endpoint
        # rejects: a rejection then reaches the caller as a wire mismatch, after the
        # request was made. Refused at wiring, the way the batch cap is.
        if self.max_output_tokens is not None and self.max_output_tokens < 1:
            raise exc.configuration(
                f"HttpInferenceConfig.max_output_tokens={self.max_output_tokens} must be at "
                "least 1; omit it to leave the ceiling to the endpoint."
            )

        if self.temperature is not None and self.temperature < 0:
            raise exc.configuration(
                f"HttpInferenceConfig.temperature={self.temperature} must not be negative."
            )

        ceiling = _TEMPERATURE_CEILINGS.get(self.protocol)

        if self.temperature is not None and ceiling is not None and self.temperature > ceiling:
            raise exc.configuration(
                f"HttpInferenceConfig.temperature={self.temperature} is above the "
                f"{self.protocol} endpoint's ceiling of {ceiling}; it would be rejected on "
                "every request."
            )

        # Caught here rather than at the first stream call: a cap below 1 makes
        # predict_many refuse everything and predict_stream have no servable sub-batch,
        # so it is a wiring mistake and should cost a boot, not a request.
        if self.max_batch_size is not None and self.max_batch_size < 1:
            raise exc.configuration(
                f"HttpInferenceConfig.max_batch_size={self.max_batch_size} must be at "
                "least 1; omit it (None) for an endpoint with no batch limit."
            )

    # ....................... #

    def _validate_dialect_pairing(self) -> None:
        # Fail-closed in both directions. A generation route with no prompt has nothing to
        # ask the model; a prompt on a scoring route is a field nothing reads, and an
        # ignored field is indistinguishable from an applied one from the outside.
        if self.protocol in _GENERATION_DIALECTS:
            if self.prompt is None:
                raise exc.configuration(
                    f"HttpInferenceConfig(protocol={self.protocol!r}) requires prompt=..., "
                    "the template the route sends for every instance."
                )

            # The endpoint requires `max_tokens` on every request, so a route wired the way
            # an openai_chat route may be wired cannot make one valid call. Refused here
            # rather than defaulted: the plane refuses a truncated completion as an output
            # mismatch, and a default would pick that truncation point for an operator who
            # never saw it.
            if self.protocol == "anthropic_messages" and self.max_output_tokens is None:
                raise exc.configuration(
                    "HttpInferenceConfig(protocol='anthropic_messages') requires "
                    "max_output_tokens=..., which the endpoint requires on every request."
                )

            # A strategy nothing reads is refused like any other unread field: the Messages
            # API honours its constraint natively, and a text route sends none.
            if self.structured_output is not None and (
                self.protocol != "openai_chat" or self._output_mode != "structured"
            ):
                raise exc.configuration(
                    f"HttpInferenceConfig(protocol={self.protocol!r}, "
                    f"output_mode={self._output_mode!r}) does not read structured_output; it "
                    "is read by the openai_chat dialect in output_mode='structured' only."
                )

            if self.max_output_tokens_field is not None and (
                self.protocol != "openai_chat" or self.max_output_tokens is None
            ):
                raise exc.configuration(
                    f"HttpInferenceConfig(protocol={self.protocol!r}) does not read "
                    "max_output_tokens_field; it names the openai_chat request field that "
                    "carries max_output_tokens, so it needs both."
                )

        else:
            offending = [field for field in _GENERATION_FIELDS if getattr(self, field) is not None]

            if offending:
                raise exc.configuration(
                    f"HttpInferenceConfig(protocol={self.protocol!r}) does not read "
                    f"{', '.join(offending)}; {'that field is' if len(offending) == 1 else 'those fields are'} "
                    "read by a generation dialect only."
                )

    # ....................... #

    def validate_against_spec(self, spec: InferenceSpec[Any, Any]) -> None:
        """Fail-closed spec↔config check, run by the factory at resolve time."""

        if self.protocol == "kserve_v2":
            validate_flat_scalar_fields(spec)

        if self.protocol in _GENERATION_DIALECTS and self.prompt is not None:
            validate_prompt_template(spec, self.prompt)

            if self._output_mode == "text":
                validate_text_output(spec)

            elif self.protocol == "openai_chat":
                # Derived here for its refusals only — the encoder derives it again per
                # request from the same spec. A schema the constraint cannot express costs
                # a resolve, not a production request that answers with unconstrained prose.
                # `json_object` sends no constraint, so validating the reply enforces what the
                # model declares; built here for its refusals, and cached for every request.
                if self._structured_output == "json_schema":
                    chat_output_schema(spec)

                else:
                    json_object_instruction(spec)

            else:
                # The same check against the other dialect's own vocabulary, which is wider:
                # a model refused above can be servable here, and one refused here is
                # refused for its own reasons.
                messages_output_schema(spec)

    # ....................... #

    @property
    def _output_mode(self) -> InferenceOutputMode:
        return self.output_mode if self.output_mode is not None else "structured"

    @property
    def _structured_output(self) -> InferenceStructuredOutput:
        return self.structured_output if self.structured_output is not None else "json_schema"

    # ....................... #

    def wire_protocol(self) -> WireProtocol:
        if self.protocol == "kserve_v2":
            return KserveV2Protocol()

        if self.protocol == "mlflow":
            return MlflowProtocol()

        if self.prompt is None:  # pragma: no cover - refused in __attrs_post_init__
            raise exc.internal(
                f"HttpInferenceConfig(protocol={self.protocol!r}) reached wire_protocol() "
                "without a prompt."
            )

        if self.protocol == "openai_chat":
            return OpenAiChatProtocol(
                prompt=self.prompt,
                output_mode=self._output_mode,
                structured_output=self._structured_output,
                temperature=self.temperature,
                max_output_tokens=self.max_output_tokens,
                max_output_tokens_field=self.max_output_tokens_field or "max_completion_tokens",
                extra_body=self.extra_body,
            )

        if self.max_output_tokens is None:  # pragma: no cover - refused in __attrs_post_init__
            raise exc.internal(
                "HttpInferenceConfig(protocol='anthropic_messages') reached wire_protocol() "
                "without max_output_tokens."
            )

        return AnthropicMessagesProtocol(
            prompt=self.prompt,
            max_output_tokens=self.max_output_tokens,
            output_mode=self._output_mode,
            temperature=self.temperature,
            extra_body=self.extra_body,
        )
