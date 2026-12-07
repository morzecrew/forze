"""Unit tests for forze.base.scrubbing."""

import time
from collections.abc import Iterator
from typing import Literal

import pytest
from hypothesis import given, settings
from hypothesis import strategies as st
from pydantic import (
    BaseModel,
    EmailStr,
    Field,
    SecretStr,
    ValidationError,
    field_validator,
)

from forze.base.scrubbing import (
    SECRET_PLACEHOLDER,
    dump_bound_args_for_errors,
    dump_for_error_context,
    register_sensitive_patterns,
    sanitize,
    sanitize_pydantic_errors,
)
from forze.base.scrubbing import policy as _scrub_policy
from forze.base.scrubbing.policy import is_sensitive_key, scrub_log_string
from tests.support.hypothesis_strategies import integration_hypothesis_settings

# ----------------------- #


class _SecretModel(BaseModel):
    password: str
    api_key: SecretStr


class TestSanitizeEgress:
    def test_secret_str_masked(self) -> None:
        assert sanitize(SecretStr("fixture-7chr"), context="egress") == SECRET_PLACEHOLDER

    def test_nested_mapping_sensitive_key(self) -> None:
        data = {"user": {"password": "fixture-7chr"}, "id": "1"}
        assert sanitize(data, context="egress") == {
            "user": {"password": SECRET_PLACEHOLDER},
            "id": "1",
        }

    def test_egress_does_not_scrub_email_in_note(self) -> None:
        data = {"note": "contact alice@example.com"}
        assert sanitize(data, context="egress") == data


class TestSanitizeLog:
    def test_masks_sensitive_keys(self) -> None:
        data = {"password": "fixture-7chr", "id": "1"}
        assert sanitize(data, context="log") == {
            "password": SECRET_PLACEHOLDER,
            "id": "1",
        }

    def test_scrubs_email_in_string_when_text_scrub_enabled(self) -> None:
        data = {"note": "contact alice@example.com"}
        result = sanitize(data, context="log", text_scrub=True)
        assert "alice@example.com" not in str(result["note"])
        assert SECRET_PLACEHOLDER in result["note"]

    def test_scrubs_bearer_in_note(self) -> None:
        data = {"note": "Authorization: Bearer eyJhbGciOiJIUzI1NiJ9"}
        result = sanitize(data, context="log", text_scrub=True)
        assert "eyJ" not in result["note"]
        assert SECRET_PLACEHOLDER in result["note"]

    def test_scrubs_password_substring_in_note(self) -> None:
        data = {"note": "failed: password=fixture-7chr"}
        result = sanitize(data, context="log", text_scrub=True)
        assert "fixture-7chr" not in result["note"]
        assert SECRET_PLACEHOLDER in result["note"]

    def test_session_in_key_masks_whole_value(self) -> None:
        data = {"session_id": "abc"}
        assert sanitize(data, context="log") == {"session_id": SECRET_PLACEHOLDER}

    def test_text_scrub_can_be_disabled(self) -> None:
        data = {"note": "contact alice@example.com"}
        assert sanitize(data, context="log", text_scrub=False) == data

    def test_scrubs_postgresql_dsn_in_string(self) -> None:
        text = "connect failed: postgresql://user:secret@db.example.com:5432/app"
        result = scrub_log_string(text)
        assert "postgresql://" not in result
        assert SECRET_PLACEHOLDER in result

    def test_scrubs_inline_private_key_json_fragment(self) -> None:
        text = 'config {"private_key": "-----BEGIN PRIVATE KEY-----\\nabc"}'
        result = scrub_log_string(text)
        assert "-----BEGIN PRIVATE KEY-----" not in result
        assert SECRET_PLACEHOLDER in result

    def test_does_not_corrupt_endpoint_paths(self) -> None:
        # a bare sensitive word as a path segment is NOT a secret value — keep it
        for path in ("/v1/authn/login", "/oauth/callback", "/storage/credentials/list"):
            assert scrub_log_string(path) == path
            assert SECRET_PLACEHOLDER not in scrub_log_string(f"GET {path}")

    def test_still_masks_secret_query_parameter_value(self) -> None:
        # the value-bearing shape (key=value) is what carries the secret
        result = scrub_log_string("GET /v1/authn/login?session=abc123&token=xyz")
        assert "abc123" not in result
        assert "xyz" not in result
        assert "/v1/authn/login" in result  # the path is left intact


class TestSeparatorlessNaming:
    """A credential must mask under camelCase / PascalCase, not only snake_case.

    Both the key heuristic and the value rule were written around separators: the short
    terms anchored on ``\\b``/``_`` (which camelCase has neither of), and the compound
    suffix required a separator to start each segment. So ``db_pwd`` masked while
    ``dbPwd`` leaked, and ``secret_key=`` masked while ``secretKey=`` leaked — the same
    credential, unmasked purely because of the caller's naming convention. JSON bodies and
    wire DTOs are overwhelmingly camelCase, so this was the common shape, not the exotic one.
    """

    @pytest.mark.parametrize(
        "snake,camel,pascal",
        [
            ("db_pwd", "dbPwd", "DbPwd"),
            ("mysql_pwd", "mysqlPwd", "MysqlPwd"),
            ("user_ssn", "userSsn", "UserSsn"),
            ("csrf_value", "csrfValue", "CsrfValue"),
            ("xsrf_value", "xsrfValue", "XsrfValue"),
            ("jwt_value", "jwtValue", "JwtValue"),
            # Longer terms already spanned the hump (optional separator + IGNORECASE);
            # pinned so a future rewrite of the anchors cannot regress them.
            ("api_key", "apiKey", "ApiKey"),
            ("private_key", "privateKey", "PrivateKey"),
        ],
    )
    def test_key_heuristic_masks_every_convention(
        self, snake: str, camel: str, pascal: str
    ) -> None:
        from forze.base.scrubbing.policy import is_sensitive_key

        assert is_sensitive_key(snake)
        assert is_sensitive_key(camel)
        assert is_sensitive_key(pascal)

    def test_key_heuristic_masks_an_acronym_led_segment(self) -> None:
        # ``DBPwd``: the hump is acronym→word, not lower→upper, and needs its own rule.
        from forze.base.scrubbing.policy import is_sensitive_key

        assert is_sensitive_key("DBPwd")
        assert is_sensitive_key("dbPWD")

    @pytest.mark.parametrize(
        "text,secret",
        [
            ("dbPwd=fixture-7chr", "fixture-7chr"),
            ("secretKey=abc123", "abc123"),
            ("tokenValue=xyz789", "xyz789"),
            ("csrfValue=deadbeef", "deadbeef"),
            ("awsSecretAccessKey=AKIAWEAKKEY123", "AKIAWEAKKEY123"),
            ('{"apiKeyValue":"sk_live_leak"}', "sk_live_leak"),
            ('{"userSsn":"123-45-6789"}', "123-45-6789"),
        ],
    )
    def test_value_rule_masks_every_convention(self, text: str, secret: str) -> None:
        result = scrub_log_string(text)

        assert SECRET_PLACEHOLDER in result
        assert secret not in result

    @pytest.mark.parametrize(
        "text",
        [
            # The guards the case-hump rules must not weaken: a term buried mid-token, or
            # continuing in lowercase, is ordinary text — not a credential.
            "backupwd=notasecret",
            "Backupwd=notasecret",
            "secretary=fine",
            "tokenizer=fine",
            "authors=me",
            "the lesson was long",
            "HELPWDESK ticket 42",  # all-caps run must not split mid-acronym
        ],
    )
    def test_ordinary_text_is_still_left_alone(self, text: str) -> None:
        assert scrub_log_string(text) == text

    @pytest.mark.parametrize("name", ["backupwd", "Backupwd", "helpwdesk", "HELPWDESK"])
    def test_mid_token_runs_are_still_not_sensitive_keys(self, name: str) -> None:
        from forze.base.scrubbing.policy import is_sensitive_key

        assert not is_sensitive_key(name)


# ....................... #


class TestScrubAssignmentSuffixLeak:
    """Compound sensitive names (term + suffix before ``=``/``:``) must be masked."""

    @pytest.mark.parametrize(
        "text",
        [
            "using secret_key=abc123",
            "env aws_secret_access_key=AKIAWEAKKEY123",
            "with token_value=xyz789",
            "cfg client_secret=shhh",  # already covered pre-fix; must stay covered
            "hdr api_key_id=leakme",
            "sess session_token=deadbeef",
        ],
    )
    def test_masks_compound_assignment(self, text: str) -> None:
        result = scrub_log_string(text)
        assert SECRET_PLACEHOLDER in result
        # The value after the separator must be gone.
        for leaked in (
            "abc123",
            "AKIAWEAKKEY123",
            "xyz789",
            "shhh",
            "leakme",
            "deadbeef",
        ):
            if leaked in text:
                assert leaked not in result

    def test_masks_authorization_header_any_scheme(self) -> None:
        result = scrub_log_string("Authorization: Basic dXNlcjpwYXNz")
        assert "dXNlcjpwYXNz" not in result
        assert SECRET_PLACEHOLDER in result

    @pytest.mark.parametrize(
        ("text", "secret"),
        [
            ("olap clickhouse://user:fixture-7chr@ch:9000/db", "fixture-7chr"),
            ("store mongodb://admin:s3cr3t@mongo:27017/app", "s3cr3t"),
            ("fetch https://alice:topsecret@api.example.com/v1", "topsecret"),
            ("srv mongodb+srv://u:p4ss@cluster0.mongodb.net", "p4ss"),
        ],
    )
    def test_masks_scheme_agnostic_userinfo(self, text: str, secret: str) -> None:
        result = scrub_log_string(text)
        assert secret not in result
        assert SECRET_PLACEHOLDER in result

    def test_oversized_userinfo_still_masks_whole(self) -> None:
        # An oversized field cannot fall back to a partial mask (the scheme anchor
        # never re-slides into the userinfo run), so the bounds must comfortably
        # cover real credentials: a long SRV username and a multi-KB token-as-password
        # both mask completely.
        long_user = "u" * 300
        long_pass = "p" * 2000

        for text, secret in (
            (f"dsn clickhouse://{long_user}:pw@ch:9000/db", "pw"),
            (f"dsn mongodb://svc:{long_pass}@mongo/app", long_pass),
        ):
            result = scrub_log_string(text)
            assert secret not in result
            assert long_user not in result
            assert SECRET_PLACEHOLDER in result

    @pytest.mark.parametrize(
        "text",
        [
            "GET /v1/orders/42 completed",
            "the session expired after 30 minutes",
            "visit https://example.com/docs for details",  # no userinfo, no secret
            "user authorized the request",  # 'authorization' not followed by ':'
            "order 12345 fulfilled for customer 9876",
            # A bare word continuation of a sensitive term must NOT be swallowed: the suffix
            # only extends across separator-led segments, so these stay ordinary text.
            "secretary=Jane started today",
            "the tokenizer=bpe finished",
            "sessionization=on in the config",
        ],
    )
    def test_leaves_non_secret_strings_untouched(self, text: str) -> None:
        assert scrub_log_string(text) == text


class TestScrubCompoundSuffixLinearTime:
    """The compound-suffix rule must not backtrack: scrub cost stays flat on hostile text.

    ``\\w`` covers ``_`` and uppercase runs, which the separator-led and hump branches can
    also start, so before the suffix was made atomic a sensitive literal followed by
    attacker text that never reaches ``=``/``:`` explored every partition of the tail
    across up to six segments — roughly 2.6× per four characters, minute-scale at a couple
    hundred — on the path every logged string value takes (a remotely triggerable
    event-loop stall). Atomicity cannot change what matches (the required separator or
    closing quote can never begin with a segment character), so the semantic pins live in
    the classes above; this class pins the cost.
    """

    @pytest.mark.parametrize(
        "tail",
        [
            "_ab",  # snake segments: separator branch vs `\\w+` swallowing the separator
            ".ab",  # dot segments
            "-ab",  # dash segments
            "Aa",  # camel humps: hump branch vs `\\w+` swallowing the hump
            "_Ab",  # mixed: every branch applicable at every boundary
        ],
    )
    def test_adversarial_suffix_completes_fast(self, tail: str) -> None:
        # ~420 chars with no `=`/`:` ever arriving: pre-fix this ran for minutes,
        # post-fix it is ~1 ms — the 1 s bound discriminates even on slow CI.
        attack = "secret" + tail * (420 // len(tail))

        started = time.perf_counter()
        result = scrub_log_string(attack)
        elapsed = time.perf_counter() - started

        assert result == attack  # no assignment shape → nothing masked
        assert elapsed < 1.0


class TestScrubExtrasLinearTime:
    """The email and userinfo-DSN extras must not go quadratic on hostile text.

    Their prefilter literals (``@``, ``://``) are one attacker character away, and an
    unbounded character run before a required literal cost O(run) at *every* start
    position the sub scan tried — quadratic overall, ~5 s of CPU at 30 KB. The RFC
    length bounds + possessive quantifiers cap per-position work; these pins keep the
    cost flat (~40 ms at 40 KB post-fix vs ~10 s pre-fix, so the 2 s bound
    discriminates even on slow CI). Matching semantics are pinned by the value tests
    above (``alice@example.com``, ``clickhouse://user:pass@…``).
    """

    @pytest.mark.parametrize(
        "attack",
        [
            "a" * 40_000 + "@",  # long local-part run, the @ never completes an email
            "a" * 40_000 + "://",  # long run before ://, never a valid scheme match
            "x://u:" + "a" * 40_000,  # userinfo password run with no terminating @
        ],
    )
    def test_adversarial_runs_complete_fast(self, attack: str) -> None:
        started = time.perf_counter()
        result = scrub_log_string(attack)
        elapsed = time.perf_counter() - started

        assert result == attack  # nothing to mask in any of these
        assert elapsed < 2.0


class TestCredentialFragmentCoverage:
    """Credential terms must be caught on every scrub path (keys, messages, exceptions)."""

    @pytest.mark.parametrize(
        ("text", "secret"),
        [
            ("loading private_key=abc for signing", "abc"),
            ("login with pwd=zzz failed", "zzz"),
            ("db_pwd=fixture-7chr in env", "fixture-7chr"),
            ("stored pwd_hash=deadbeef for audit", "deadbeef"),
            ("wallet passphrase=correcthorse rejected", "correcthorse"),
            ("wallet passphrase: correcthorse rejected", "correcthorse"),
            ("kms private-key=abc rotated", "abc"),
            ("card credit_card=cc-test-value-1 declined", "cc-test-value-1"),
            ("payload social_security=078-05-1120 stripped", "078-05-1120"),
            ("auth=abc123 attached to request", "abc123"),
            ("connect dsn=Server=db;Uid=sa;Pwd=x1 failed", "Pwd=x1"),
        ],
    )
    def test_masks_assignment_form_in_message(self, text: str, secret: str) -> None:
        result = scrub_log_string(text)
        assert secret not in result
        assert SECRET_PLACEHOLDER in result

    @pytest.mark.parametrize(
        "key",
        [
            "pwd",
            "db_pwd",
            "pwd_hash",
            "mysql pwd",
            "passphrase",
            "wallet_passphrase",
            "private_key",
        ],
    )
    def test_masks_structured_key(self, key: str) -> None:
        assert sanitize({key: "leak"}, context="log") == {key: SECRET_PLACEHOLDER}

    @pytest.mark.parametrize(
        "key",
        [
            "pwdx",  # 'pwd' not underscore/word-boundary delimited on the right
            "backupwd",  # 'pwd' mid-token, not delimited on the left
            "crowd",
        ],
    )
    def test_short_fragment_key_anchoring_has_no_false_positives(self, key: str) -> None:
        assert sanitize({key: "v"}, context="log") == {key: "v"}

    @pytest.mark.parametrize(
        "text",
        [
            "the pwd command prints the working directory",  # no ``=``/``:`` + value shape
            "passphrases are long by design",
            "security=high for this tenant",  # 'uri' inside 'security' must not trigger
            "user authorized the request",
            "the author: Jane Doe",  # 'auth' lookahead excludes author/authors
            "backupwd=main is the branch",  # 'pwd' mid-token: left-bounded like the key path
        ],
    )
    def test_assignment_form_has_no_false_positives(self, text: str) -> None:
        assert scrub_log_string(text) == text

    def test_masks_exception_message_and_stack_path(self) -> None:
        from forze.base.logging.constants import ERR_MESSAGE_KEY, ERR_STACK_KEY
        from forze.base.logging.processors import ExceptionFieldsSanitizer

        event_dict = {
            ERR_MESSAGE_KEY: "connect failed: private_key=abc pwd=zzz",
            ERR_STACK_KEY: "  File x, line 1\n    conn(db_pwd=fixture-7chr)",
        }
        result = ExceptionFieldsSanitizer()(None, "", event_dict)

        for leaked in ("abc", "zzz", "fixture-7chr"):
            assert leaked not in result[ERR_MESSAGE_KEY] + result[ERR_STACK_KEY]

    def test_masks_rendered_event_message_path(self) -> None:
        from forze.base.logging.processors import EventDictSanitizer

        event_dict = {
            "event": "retry with pwd=zzz and private_key=abc",
            "passphrase": "correcthorse",
            "level": "info",
        }
        result = EventDictSanitizer()(None, "", event_dict)

        assert "zzz" not in result["event"]
        assert "abc" not in result["event"]
        assert result["passphrase"] == SECRET_PLACEHOLDER


class TestScrubSerializedBodyLeak:
    """A credential inside a logged JSON / dict-repr body must be masked, not just ``k=v``.

    In a serialized body the key's closing quote sits between the name and the separator
    (``"api_key":"sk_live_…"``), which the bare assignment shape cannot see — so a logged
    request/response/webhook body would otherwise go out with live credentials.
    """

    @pytest.mark.parametrize(
        ("text", "secret"),
        [
            ('{"api_key":"sk_live_abc123"}', "sk_live_abc123"),
            ('{"secret": "shh"}', "shh"),
            ('{"password": "fixture-7chr"}', "fixture-7chr"),
            ('{"client_secret":"cs_abc"}', "cs_abc"),
            ('{"session_token":"deadbeef"}', "deadbeef"),
            ('{"private_key":"-----BEGIN PRIVATE KEY-----"}', "BEGIN PRIVATE KEY"),
            ('{"authorization":"Basic dXNlcjpwYXNz"}', "dXNlcjpwYXNz"),
            # Python dict repr — the other serialized form logs carry.
            ("{'api_key': 'sk_live_abc'}", "sk_live_abc"),
            # Unquoted (numeric) JSON value.
            ('{"session_id":12345}', "12345"),
            # An escaped quote inside the value must not end the match early.
            ('{"secret":"a\\"b"}', 'a\\"b'),
        ],
    )
    def test_masks_quoted_key_value(self, text: str, secret: str) -> None:
        result = scrub_log_string(text)
        assert secret not in result
        assert SECRET_PLACEHOLDER in result

    def test_every_secret_term_is_covered_not_just_private_key(self) -> None:
        # The whole point: the quoted-key rule is the *vocabulary's* projection, not one
        # hand-written case. A body carrying several credentials loses all of them.
        body = '{"api_key":"sk_live_1","secret":"s2","password":"p3","private_key":"pk4"}'
        result = scrub_log_string(body)

        for leaked in ("sk_live_1", "s2", "p3", "pk4"):
            assert leaked not in result

    def test_masking_is_bounded_to_the_value(self) -> None:
        # Over-masking a whole log line is its own failure; the neighbours survive.
        result = scrub_log_string('{"order_id":"A1","api_key":"sk_live_1","total":5}')

        assert "sk_live_1" not in result
        assert '"order_id":"A1"' in result
        assert '"total":5' in result

    @pytest.mark.parametrize(
        "text",
        [
            '{"order_id":"A1","total":5}',
            '{"secretary":"Jane"}',  # bare-word continuation, as in the assignment form
            '{"description":"the session expired"}',
        ],
    )
    def test_leaves_non_secret_bodies_untouched(self, text: str) -> None:
        assert scrub_log_string(text) == text


def _vocabulary_seeds() -> frozenset[str]:
    """Bare term seeds derived from the *key* vocabulary fragments.

    Regex noise (anchors, lookaheads, optional separators) is stripped via the
    policy's own constants, so widening ``_SEG`` cannot desync this derivation.
    A compound term contributes both its flattened and snake_case spelling
    (``apikey`` and ``api_key``). Deriving from the policy — not a hand copy —
    is what makes the property total: a newly added term is property-checked the
    moment it lands.
    """

    from forze.base.scrubbing import policy

    seeds: set[str] = set()

    for fragment in (*policy._LOGFIRE_SENSITIVE_FRAGMENTS, *policy._FORZE_KEY_EXTRAS):
        # A term anchored at either end of a segment is one term, spelled twice.
        term = fragment.lower().replace(policy._URI.lower(), "uri")

        for regex_noise in (policy._SEG.lower(), r"(?:\b|_)", r"(?!ors?\b)"):
            term = term.replace(regex_noise, "")

        assert term.replace(r"[._ -]?", "").replace("_", "").isalnum(), (
            f"fragment {fragment!r} uses a regex construct _vocabulary_seeds does not"
            f" normalize; teach it the construct so the property stays total"
        )

        seeds.add(term.replace(r"[._ -]?", ""))
        seeds.add(term.replace(r"[._ -]?", "_"))

    return frozenset(seeds)


def _key_shapes(term: str) -> frozenset[str]:
    """Every naming shape a codebase spells *term* in: compounds under snake_case
    and camelCase, plural, digit-suffixed, and separator-dropped."""

    camel = term[0].upper() + term[1:]

    return frozenset(
        {
            term,
            f"db_{term}",  # snake compound, term-final
            f"{term}_value",  # snake compound, term-initial
            f"db{camel}",  # camelCase compound (hump-led)
            f"{term}Value",
            f"{term}s",  # plural
            f"{term}s_value",
            f"{term}2",  # digit-suffixed
            f"{term}_2",
            f"db{term}",  # flattened compound (mid-token for anchored short terms)
            f"db{term}_value",  # flattened compound, then a snake suffix
            f"db{term}s",  # flattened compound, plural
            f"db{term}2",  # flattened compound, digit-suffixed
        }
    )


class TestVocabularyBehavioralProperty:
    """THE property the term lists exist to uphold, checked behaviorally.

    For every vocabulary term × generated key shape: whenever the key heuristic
    treats the shape as sensitive (``is_sensitive_key``), the value forms — an
    assignment in a message string and a quoted key in a serialized body — must
    mask its value too. One credential vocabulary, two projections; this retires
    the textual list-parity test, which could only catch a term missing from a
    list, not a shape the value rules fail to cover (pluralized names leaked for
    exactly that reason).

    The implication is one-way by design: the key heuristic deliberately
    over-matches (``secretary`` is a masked *key*), while the value rules must
    not corrupt ordinary text — a free lowercase continuation is not a generated
    shape, so the deliberate divergence stays out of scope.
    """

    def test_sensitive_key_shapes_mask_in_every_value_form(self) -> None:
        secret = "S3KRIT-VALUE"
        leaks: list[str] = []

        for term in sorted(_vocabulary_seeds()):
            for shape in sorted(_key_shapes(term)):
                if not is_sensitive_key(shape):
                    continue  # the implication's guard, not a failure

                for text in (
                    f"call failed {shape}={secret} retrying",
                    f"call failed {shape}: {secret} retrying",
                    f'{{"{shape}": "{secret}"}}',
                ):
                    if secret in scrub_log_string(text):
                        leaks.append(text)

        assert not leaks, (
            "key-sensitive shapes whose value form leaks — extend the assignment/"
            f"quoted-key rules or the full-line extras: {leaks}"
        )

    def test_every_shape_generator_produces_sensitive_hits(self) -> None:
        # Guard against the property going vacuous: every generated *shape slot*
        # (compound, camel, plural, digit, flattened) must be exercised by at
        # least one term the key heuristic accepts.
        seeds = _vocabulary_seeds()

        for shape_of in (
            lambda t: t,
            lambda t: f"db_{t}",
            lambda t: f"{t}_value",
            lambda t: f"db{t[0].upper()}{t[1:]}",
            lambda t: f"{t}Value",
            lambda t: f"{t}s",
            lambda t: f"{t}2",
            lambda t: f"db{t}",
            lambda t: f"db{t}_value",
            lambda t: f"db{t}s",
            lambda t: f"db{t}2",
        ):
            assert any(is_sensitive_key(shape_of(term)) for term in seeds)

    def test_value_vocabulary_terms_are_sensitive_keys(self) -> None:
        # The mirror direction, behaviorally: a term the value rules mask must
        # also be masked when it appears as an event-dict key — otherwise the
        # vocabularies have drifted in the other direction.
        from forze.base.scrubbing import policy

        for fragment in policy._LOG_QUOTED_KEY_TERM_FRAGMENTS:
            # A term anchored at either end of a segment is one term, spelled twice.
            term = fragment.lower().replace(policy._URI.lower(), "uri")
            for regex_noise in (policy._SEG.lower(), r"(?:\b|_)", r"(?!ors?\b)"):
                term = term.replace(regex_noise, "")
            term = term.replace(r"[._ -]?", "_")

            assert term.replace("_", "").isalnum(), (
                f"value-form fragment {fragment!r} uses a regex construct this test does not"
                " normalize; teach it the construct so it tests the term, not punctuation"
            )
            assert is_sensitive_key(term), (
                f"value-form term {term!r} is not a sensitive key — add its key"
                " heuristic or drop it from the value vocabulary"
            )

    def test_authorization_value_forms_masked_whole(self) -> None:
        # ``authorization`` is assignment-vocabulary-exempt (a term match would
        # stop at the scheme word and leak the credential after it); the
        # full-line rule owns both separators, and the quoted-key rule the body
        # form. This is the behavioral pin that keeps that exemption honest.
        for text in (
            "Authorization: Basic dXNlcjpwYXNz",
            "authorization=Basic dXNlcjpwYXNz",
            '{"authorization": "Basic dXNlcjpwYXNz"}',
        ):
            result = scrub_log_string(text)
            assert "dXNlcjpwYXNz" not in result
            assert "Basic" not in result


class TestSanitizeNonStrKey:
    """A non-str mapping key must never crash the scrubber (Bug 3)."""

    def test_int_key_does_not_raise(self) -> None:
        data = {"stats": {1: 2, 3: 4}}
        result = sanitize(data, context="log")
        assert result == {"stats": {1: 2, 3: 4}}

    def test_mixed_keys_with_sensitive(self) -> None:
        data = {1: "a", "password": "fixture-7chr", (2, 3): "b"}
        result = sanitize(data, context="log")
        assert result[1] == "a"
        assert result["password"] == SECRET_PLACEHOLDER
        assert result[(2, 3)] == "b"

    def test_non_str_key_named_like_secret_is_masked(self) -> None:
        # str(key) is inspected: an object whose repr matches the heuristic masks.
        class _Token:
            def __str__(self) -> str:
                return "token"

        key = _Token()
        result = sanitize({key: "leak"}, context="log")
        assert result[key] == SECRET_PLACEHOLDER


class TestSanitizePydanticErrors:
    def test_strips_input_and_ctx(self) -> None:
        class M(BaseModel):
            email: EmailStr

        with pytest.raises(ValidationError) as exc_info:
            M.model_validate({"email": "not-an-email"})

        sanitized = sanitize_pydantic_errors(exc_info.value.errors())
        assert sanitized
        assert "input" not in sanitized[0]
        assert "ctx" not in sanitized[0]
        assert "loc" in sanitized[0]
        assert "msg" in sanitized[0]

    def test_replaces_an_application_authored_message(self) -> None:
        # Dropping the structured `input` is not enough on its own: a validator that raises
        # ``ValueError`` writes its own message, and writing the rejected value into it is
        # the ordinary way to do that — which puts caller data straight back into a
        # client-visible error.
        secret = "sk-live-51244"

        class M(BaseModel):
            api_key: str

            @field_validator("api_key")
            @classmethod
            def _reject(cls, value: str) -> str:
                raise ValueError(f"rejected credential {value!r}")

        with pytest.raises(ValidationError) as exc_info:
            M.model_validate({"api_key": secret})

        [sanitized] = sanitize_pydantic_errors(exc_info.value.errors())

        assert secret not in str(sanitized)
        assert sanitized["type"] == "value_error"  # still says which rule broke
        assert sanitized["loc"] == ("api_key",)  # ...and which field

    def test_replaces_a_bare_assert_message(self) -> None:
        secret = "sk-live-51244"

        class M(BaseModel):
            api_key: str

            @field_validator("api_key")
            @classmethod
            def _reject(cls, value: str) -> str:
                raise AssertionError(f"rejected credential {value!r}")

        with pytest.raises(ValidationError) as exc_info:
            M.model_validate({"api_key": secret})

        [sanitized] = sanitize_pydantic_errors(exc_info.value.errors())

        assert secret not in str(sanitized)
        assert sanitized["type"] == "assertion_error"

    def test_replaces_a_discriminator_message(self) -> None:
        # Not every Pydantic-authored message is schema-derived: `union_tag_invalid`
        # interpolates the caller's own tag ("Input tag '…' found using …"), so a client
        # sending a secret where a discriminator belongs would read it straight back.
        secret = "sk-live-51244"

        class Cat(BaseModel):
            kind: Literal["cat"]

        class Dog(BaseModel):
            kind: Literal["dog"]

        class M(BaseModel):
            pet: Cat | Dog = Field(discriminator="kind")

        with pytest.raises(ValidationError) as exc_info:
            M.model_validate({"pet": {"kind": secret}})

        [sanitized] = sanitize_pydantic_errors(exc_info.value.errors())

        assert secret not in str(sanitized)
        assert sanitized["type"] == "union_tag_invalid"  # still says which rule broke

    def test_keeps_pydantics_own_message(self) -> None:
        # Built-in messages are derived from the *schema*, so they say what was expected
        # without repeating what arrived — keeping them is what leaves the error actionable.
        class M(BaseModel):
            n: int

        with pytest.raises(ValidationError) as exc_info:
            M.model_validate({"n": "sk-live-51244"})

        [sanitized] = sanitize_pydantic_errors(exc_info.value.errors())

        assert "sk-live-51244" not in str(sanitized)
        assert "valid integer" in sanitized["msg"]


class TestDumpForErrorContext:
    def test_masks_secret_str_and_plain_password_field(self) -> None:
        model = _SecretModel(password="plain-secret", api_key=SecretStr("key-secret"))
        dumped = dump_for_error_context(model)
        assert dumped["password"] == SECRET_PLACEHOLDER
        assert dumped["api_key"] == SECRET_PLACEHOLDER


class TestDumpBoundArgsForErrors:
    def test_dumps_base_model_args(self) -> None:
        model = _SecretModel(password="x", api_key=SecretStr("y"))
        ctx = dump_bound_args_for_errors({"dto": model, "limit": 10})
        assert ctx["limit"] == 10
        assert ctx["dto"]["password"] == SECRET_PLACEHOLDER


@integration_hypothesis_settings
@given(
    key=st.text(min_size=1, max_size=12, alphabet=st.characters(blacklist_categories=("Cs",))),
    value=st.text(min_size=0, max_size=24),
)
def test_sanitize_log_masks_nested_sensitive_keys(key: str, value: str) -> None:
    sensitive_key = f"user_{key}_password"
    data = {"outer": {sensitive_key: value, "safe": "ok"}}
    result = sanitize(data, context="log")
    assert result["outer"]["safe"] == "ok"
    assert result["outer"][sensitive_key] == SECRET_PLACEHOLDER


class TestRegisterSensitivePatterns:
    @pytest.fixture(autouse=True)
    def _restore_policy(self) -> Iterator[None]:
        from forze.base.scrubbing import policy

        keys = list(policy._EXTRA_SENSITIVE_KEY_PATTERNS)
        logs = list(policy._EXTRA_LOG_STRING_PATTERNS)

        try:
            yield

        finally:
            policy._EXTRA_SENSITIVE_KEY_PATTERNS[:] = keys
            policy._EXTRA_LOG_STRING_PATTERNS[:] = logs
            # Rebuild through the chokepoint so the key memo and the
            # prefilter literals are regenerated, not just the regexes.
            policy._rebuild_matchers()

    def test_custom_key_pattern_masks_value(self) -> None:
        field = "acme_widget_handle"

        assert sanitize({field: "v"}, context="log") == {field: "v"}

        register_sensitive_patterns(keys=[r"widget[._ -]?handle"])

        assert sanitize({field: "v"}, context="log") == {field: SECRET_PLACEHOLDER}

    def test_custom_log_string_pattern_is_scrubbed(self) -> None:
        text = "issued ACME-TOKEN-abc123"

        assert scrub_log_string(text) == text

        register_sensitive_patterns(log_strings=[r"ACME-TOKEN-\S+"])
        result = scrub_log_string(text)

        assert "abc123" not in result
        assert SECRET_PLACEHOLDER in result

    def test_empty_patterns_are_ignored(self) -> None:
        register_sensitive_patterns(keys=[""], log_strings=[""])

        # An empty fragment would otherwise match everything; it must be dropped.
        assert sanitize({"plain_field": "v"}, context="log") == {"plain_field": "v"}
        assert scrub_log_string("nothing sensitive here") == "nothing sensitive here"

    def test_key_cache_invalidated_on_register(self) -> None:
        from forze.base.scrubbing.policy import is_sensitive_key

        field = "acme_widget_handle"

        # Prime the memo with a negative answer, twice (second call is a cache hit).
        assert is_sensitive_key(field) is False
        assert is_sensitive_key(field) is False

        register_sensitive_patterns(keys=[r"widget[._ -]?handle"])

        # The mutator must clear the memo, or the stale False would leak secrets.
        assert is_sensitive_key(field) is True

    def test_pattern_without_literal_disables_prefilter_but_scrubs(self) -> None:
        from forze.base.scrubbing import policy

        # Built-in patterns all contribute literals: prefilter starts active.
        assert policy._log_string_prefilter is not None

        # A raw digit-run pattern has no required literal substring.
        register_sensitive_patterns(log_strings=[r"\d{16}"])

        assert policy._log_string_prefilter is None  # prefilter disabled for safety
        result = scrub_log_string("card 1234567812345678 charged")
        assert "1234567812345678" not in result
        assert SECRET_PLACEHOLDER in result
        # No-match strings still pass through unchanged (just slower).
        assert scrub_log_string("plain order message") == "plain order message"

    def test_custom_literal_pattern_keeps_prefilter_active(self) -> None:
        from forze.base.scrubbing import policy

        register_sensitive_patterns(log_strings=[r"ACME-TOKEN-\S+"])

        prefilter = policy._log_string_prefilter
        assert prefilter is not None
        assert any(lit in "acme-token-" for lit in prefilter[0])
        assert SECRET_PLACEHOLDER in scrub_log_string("issued ACME-TOKEN-abc123")

    def test_log_pipeline_applies_patterns_registered_after_first_use(self) -> None:
        from forze.base.logging.processors import EventDictSanitizer

        sanitizer = EventDictSanitizer()
        event = {"event": "issued ACME-TOKEN-abc123", "acme_widget_handle": "v"}

        # Prime the processor (its scrubbing imports, the dispatch caches) first.
        assert sanitizer(None, "info", dict(event)) == event

        register_sensitive_patterns(keys=[r"widget[._ -]?handle"], log_strings=[r"ACME-TOKEN-\S+"])

        assert sanitizer(None, "info", dict(event)) == {
            "event": f"issued {SECRET_PLACEHOLDER}",
            "acme_widget_handle": SECRET_PLACEHOLDER,
        }


# ----------------------- #
# Prefilter supersetness proof
# ----------------------- #

# One matching sample per built-in log-string fragment. The exhaustiveness test
# below fails when a fragment is added without a sample here.
_FRAGMENT_SAMPLES: dict[str, str] = {
    # Both value-form fragments are assembled from the shared term vocabulary;
    # per-term coverage lives in TestCredentialFragmentCoverage and the parity
    # guard, so one representative sample each suffices here.
    _scrub_policy._LOG_ASSIGNMENT_FRAGMENTS[0]: "retry with api key=abc123",
    _scrub_policy._LOG_ASSIGNMENT_FRAGMENTS[1]: 'body {"api_key": "abc123"}',
    r"[a-zA-Z0-9._%+-]{1,64}+@(?:[a-zA-Z0-9-]{1,63}+\.){1,8}+[a-zA-Z]{2,63}": (
        "mail sent to alice@example.com today"
    ),
    r"Bearer\s+\S+": "header was Bearer eyJhbGci.x.y",
    (
        "authorization"
        + _scrub_policy._TERM_AFFIX
        + _scrub_policy._COMPOUND_SUFFIX
        + r"\s*[=:]\s*[^\r\n]+"
    ): "Authorization: Basic dXNlcjpwYXNz",
    r"postgresql(?:\+[a-z]+)?://\S+": "dsn postgresql+asyncpg://u:p@db:5432/app",
    r"mysql(?:\+[a-z]+)?://\S+": "dsn mysql://u:p@db:3306/app",
    r"redis(?:\+[a-z]+)?://\S+": "cache at redis://cache:6379/0",
    r"amqps?://\S+": "broker amqps://guest:guest@mq:5671/",
    r"\w[\w+.-]{0,31}+://[^\s/@:]{1,512}+:[^\s@]{1,4096}+@": (
        "olap clickhouse://user:pass@ch:9000/db"
    ),
}


class TestPrefilterExtractorNodes:
    """The parse-tree walker understands the constructs the built-in patterns use.

    The hardened email/userinfo fragments introduced possessive repeats, and the
    compound suffix an atomic group — the extractor must keep deriving required
    literals through both, or one such fragment with no top-level literal would
    silently disable the whole prefilter.
    """

    def test_atomic_group_contributes_its_literals(self) -> None:
        assert _scrub_policy._fragment_required_literals(r"(?>abc)") == frozenset({"abc"})

    def test_possessive_repeat_contributes_when_required(self) -> None:
        assert _scrub_policy._fragment_required_literals(r"(?:abc){1,3}+") == frozenset({"abc"})
        # min=0: nothing is required — no literal may be claimed.
        assert _scrub_policy._fragment_required_literals(r"(?:abc){0,3}+x") == frozenset({"x"})


class TestPrefilterSupersetness:
    """The literal prefilter must never skip a string the combined regex scrubs."""

    def test_every_builtin_fragment_has_a_sample(self) -> None:
        from forze.base.scrubbing import policy

        # The value regex uses assignment + extras only — the bare Logfire
        # key-name fragments are for is_sensitive_key, not value scrubbing.
        builtin = {
            *policy._LOG_ASSIGNMENT_FRAGMENTS,
            *policy._LOG_STRING_EXTRAS,
        }
        assert builtin == set(_FRAGMENT_SAMPLES)

    def test_prefilter_is_active_by_default(self) -> None:
        from forze.base.scrubbing import policy

        assert policy._log_string_prefilter is not None

    @pytest.mark.parametrize(
        ("fragment", "sample"),
        sorted(_FRAGMENT_SAMPLES.items()),
        ids=lambda v: repr(v)[:40],
    )
    def test_prefilter_passes_every_matching_sample(self, fragment: str, sample: str) -> None:
        import re

        from forze.base.scrubbing import policy

        # The sample really matches this individual fragment...
        assert re.compile(fragment, policy._SCRUB_FLAGS).search(sample), fragment

        # ...the prefilter does not reject it (a literal is present)...
        prefilter = policy._log_string_prefilter
        assert prefilter is not None
        lowered = sample.lower()
        assert any(lit in lowered for lit in prefilter[0]), (fragment, sample)

        # ...and end-to-end scrubbing through the prefilter masks it.
        result = scrub_log_string(sample)
        assert result != sample
        assert SECRET_PLACEHOLDER in result


class TestScrubPrefilterBehaviorIdentical:
    """Prefiltered scrub_log_string is byte-identical to the raw combined regex."""

    _CORPUS = (
        "order 12345 fulfilled for customer 9876 in region eu-west-1",
        "call back at +1 (555) 010-2030 tomorrow",  # phone: no pattern, untouched
        "Authorization: Bearer eyJhbGciOiJIUzI1NiJ9.payload.sig",
        "connect failed: postgresql://user:fixture-7chr@db.example.com:5432/app",
        "cache: redis://:p4ss@cache.internal:6379/2",
        "broker amqp://guest:guest@mq:5672/vhost",
        "notify alice@example.com and bob.smith+tag@sub.example.org",
        "login failed: password=fixture-7chr attempt=3",
        'loaded {"private_key": "-----BEGIN PRIVATE KEY-----"}',
        "the jwt expired; csrf token mismatch",
        "plain message with no sensitive content at all",
        "",
    )

    @pytest.mark.parametrize("text", _CORPUS, ids=lambda t: t[:32] or "<empty>")
    def test_matches_raw_regex_substitution(self, text: str) -> None:
        from forze.base.scrubbing import policy

        assert scrub_log_string(text) == policy._log_string_re.sub(SECRET_PLACEHOLDER, text)

    def test_no_match_strings_returned_unchanged(self) -> None:
        msg = "order 12345 fulfilled for customer 9876"
        assert scrub_log_string(msg) == msg


# IGNORECASE matches each of these to the ASCII letter beside it.
_ASCII_TWINS: dict[str, tuple[str, ...]] = {
    "i": ("\u0130", "\u0131"),
    "k": ("\u212a",),
    "s": ("\u017f",),
}


class TestPrefilterFoldsIgnorecaseTwins:
    """A letter the regex reads as ASCII must not let its string skip the prefilter."""

    def test_the_twins_are_the_folded_ones(self) -> None:
        import re
        import sys

        everything = "".join(map(chr, range(0x80, sys.maxunicode + 1)))
        twins = {
            letter: tuple(sorted(re.findall(letter, everything, re.IGNORECASE)))
            for letter in "abcdefghijklmnopqrstuvwxyz"
        }

        # The prefilter folds exactly these; a new twin would let a match skip it.
        assert {k: v for k, v in twins.items() if v} == _ASCII_TWINS

    @pytest.mark.parametrize(
        "text",
        [
            "pa\u017f\u017fword=fixture-7chr",
            "sess\u0130on=fixture-7chr",
            "credent\u0131al: fixture-7chr",
            '{"to\u212aen": "fixture-7chr"}',
        ],
    )
    def test_twin_spelled_secret_is_masked(self, text: str) -> None:
        assert "fixture-7chr" not in scrub_log_string(text)
        assert scrub_log_string(text) == _scrub_policy._log_string_re.sub(SECRET_PLACEHOLDER, text)


# ----------------------- #
# Per-alternative dispatch: differential against the combined regex
# ----------------------- #


def _reference_scrub(text: str) -> str:
    """The combined regex on every string: what any prefilter must reproduce."""

    return _scrub_policy._log_string_re.sub(SECRET_PLACEHOLDER, text)


def _secret_pieces() -> list[str]:
    """Secret-bearing shapes for every value-form term, plus the extras' shapes."""

    pieces = [*_FRAGMENT_SAMPLES.values(), *TestScrubPrefilterBehaviorIdentical._CORPUS]

    for term in sorted(_vocabulary_seeds()):
        for shape in sorted(_key_shapes(term)):
            pieces += (f"{shape}=fixture-7chr", f'"{shape}": "fixture-7chr"', f"{shape}: x y")

    return pieces


_SECRET_PIECES = _secret_pieces()

# Words that contain a prefilter literal without carrying a secret, and separators.
_NOISE = (
    "during",
    "security",
    "Missouri",
    "/v1/authn/login",
    "sessions",
    "tokenizer=",
    "secretary:",
    "api",
    "@",
    "://",
    " ",
    "\n",
    "=",
    ":",
    '"',
    ",",
    "}",
    "_",
    "Order updated",
)


@st.composite
def _log_texts(draw: st.DrawFn) -> str:
    parts = draw(
        st.lists(
            st.one_of(
                st.sampled_from(_SECRET_PIECES),
                st.sampled_from(_NOISE),
                st.text(max_size=12),
            ),
            max_size=8,
        )
    )
    text = "".join(parts)

    # Spell some letters with their non-ASCII IGNORECASE twins.
    for letter, twins in _ASCII_TWINS.items():
        if draw(st.booleans()):
            text = text.replace(letter, draw(st.sampled_from(twins)))

    return text


class TestScrubDispatchMatchesCombinedRegex:
    """Running only the alternatives whose literals a string contains is the combined regex."""

    @pytest.fixture
    def _restore_policy(self) -> Iterator[None]:
        keys = list(_scrub_policy._EXTRA_SENSITIVE_KEY_PATTERNS)
        logs = list(_scrub_policy._EXTRA_LOG_STRING_PATTERNS)

        try:
            yield

        finally:
            _scrub_policy._EXTRA_SENSITIVE_KEY_PATTERNS[:] = keys
            _scrub_policy._EXTRA_LOG_STRING_PATTERNS[:] = logs
            _scrub_policy._rebuild_matchers()

    def test_alternatives_join_into_the_combined_regex(self) -> None:
        # The split vocabulary fragments rejoin into the fragments the regex is built from.
        alternatives = _scrub_policy._log_string_alternatives()
        terms = len(_scrub_policy._LOG_ASSIGNMENT_TERM_FRAGMENTS)
        quoted = len(_scrub_policy._LOG_QUOTED_KEY_TERM_FRAGMENTS)

        assert alternatives[terms + quoted :] == _scrub_policy._LOG_STRING_EXTRAS
        assert all(a.endswith(_scrub_policy._ASSIGNMENT_TAIL) for a in alternatives[:terms])
        assert all(
            a.endswith(_scrub_policy._QUOTED_KEY_TAIL) for a in alternatives[terms : terms + quoted]
        )

    def test_every_secret_piece_alone(self) -> None:
        for piece in _SECRET_PIECES:
            assert scrub_log_string(piece) == _reference_scrub(piece), piece

    @pytest.mark.parametrize(
        "text",
        [
            "Order updated for ada@example.com",  # one alternative
            "Authorization: Bearer eyJhbGciOiJIUzI1NiJ9.payload.sig",  # overlapping matches
            "headers: {'authorization': 'Bearer eyJ.x.y', 'cookie': 'sid=abc'}",
            (  # combined regex: more candidates than the split takes
                "cfg password=a passwd=b secret=c token=d api_key=e private_key=f auth=g "
                "credential=h session=i cookie=j csrf=k jwt=l redis://x amqp://y bob@x.io"
            ),
            "x" * 300 + " token=abc " + "y" * 300,
        ],
        ids=lambda t: t[:24],
    )
    def test_dense_and_overlapping_strings(self, text: str) -> None:
        assert scrub_log_string(text) == _reference_scrub(text)

    @settings(max_examples=400, deadline=None)
    @given(text=_log_texts())
    def test_random_log_text(self, text: str) -> None:
        assert scrub_log_string(text) == _reference_scrub(text)

    @pytest.mark.usefixtures("_restore_policy")
    def test_random_log_text_with_registered_patterns(self) -> None:
        # Overlapping the built-ins on purpose: ``pass\w*`` ties with the password
        # assignment at the same start, ``ord`` and ``example\.com`` sit inside them.
        register_sensitive_patterns(
            log_strings=[
                r"ACME-TOKEN-\S+",
                r"(?:sk|pk)_live_\w+",
                r"pass\w*",
                "ord",
                r"example\.com",
            ]
        )
        assert _scrub_policy._log_string_prefilter is not None

        @settings(max_examples=300, deadline=None)
        @given(text=_log_texts())
        def check(text: str) -> None:
            for extra in (text, f"{text} ACME-TOKEN-x1 sk_live_abc example.com {text}"):
                assert scrub_log_string(extra) == _reference_scrub(extra)

        check()

    @pytest.mark.usefixtures("_restore_policy")
    def test_backreference_keeps_the_combined_numbering(self) -> None:
        register_sensitive_patterns(log_strings=[r"(tok\w+)=\1"])

        prefilter = _scrub_policy._log_string_prefilter
        assert prefilter is not None
        # One alternative, the combined regex, so ``\1`` still means the combined group 1.
        assert {e for entries in prefilter[1].values() for e in entries} == {
            (0, _scrub_policy._log_string_re.pattern)
        }

        for text in ("tokab=tokab and ada@example.com", "tokab=other", "password=x"):
            assert scrub_log_string(text) == _reference_scrub(text)

    def test_compiled_alternatives_are_keyed_by_source(self) -> None:
        source = _scrub_policy._LOG_STRING_EXTRAS[1]
        pattern = _scrub_policy._compile_alternative(source)

        assert _scrub_policy._compile_alternative(source) is pattern
        assert pattern.pattern == source
        assert pattern.flags & _scrub_policy._SCRUB_FLAGS == _scrub_policy._SCRUB_FLAGS
        assert (
            _scrub_policy._compile_alternative(_scrub_policy._LOG_STRING_EXTRAS[2]) is not pattern
        )


# ....................... #


class _Str(str):
    """A str the walk cannot take the exact-type fast path for."""


class _Int(int):
    pass


class _Float(float):
    pass


def _without_fast_path(value: object) -> object:
    """*value* with every str/int/float leaf swapped for a subclass twin."""

    if isinstance(value, dict):
        return {k: _without_fast_path(v) for k, v in value.items()}  # pyright: ignore[reportUnknownVariableType]

    if isinstance(value, list):
        return [_without_fast_path(v) for v in value]  # pyright: ignore[reportUnknownVariableType]

    if isinstance(value, bool) or value is None:
        return value

    if isinstance(value, str):
        return _Str(value)

    if isinstance(value, int):
        return _Int(value)

    if isinstance(value, float):
        return _Float(value)

    return value


_trees = st.recursive(
    st.one_of(
        st.none(),
        st.booleans(),
        st.integers(),
        st.floats(allow_nan=False),
        st.sampled_from(_SECRET_PIECES),
        st.text(max_size=16),
    ),
    lambda children: st.one_of(
        st.lists(children, max_size=4),
        st.dictionaries(
            st.one_of(
                st.sampled_from(("password", "note", "token", "id", "dbPwd", "x")),
                st.text(max_size=8),
            ),
            children,
            max_size=4,
        ),
    ),
    max_leaves=12,
)


class TestWalkFastPathMatchesGenericPath:
    """Exact builtin leaves skip the isinstance chain with the result it gives."""

    @settings(max_examples=300, deadline=None)
    @given(
        tree=_trees,
        context=st.sampled_from(("log", "egress")),
        max_depth=st.integers(min_value=0, max_value=4),
    )
    def test_sanitize_equals_subclass_twin(
        self, tree: object, context: Literal["log", "egress"], max_depth: int
    ) -> None:
        fast = sanitize(tree, context=context, max_depth=max_depth)
        generic = sanitize(_without_fast_path(tree), context=context, max_depth=max_depth)

        assert fast == generic


# ....................... #


class TestWalkBranches:
    """Direct coverage of the recursive scrub walk's value/mapping branches."""

    def _walk(self):
        from forze.base.scrubbing._walk import walk_mapping, walk_value

        return walk_value, walk_mapping

    def test_walk_value_max_depth_returns_sentinel(self) -> None:
        from forze.base.scrubbing.policy import MAX_DEPTH_SENTINEL

        walk_value, _ = self._walk()
        assert walk_value({"a": 1}, text_scrub=False, depth=5, max_depth=4) == MAX_DEPTH_SENTINEL

    def test_walk_mapping_max_depth_returns_sentinel(self) -> None:
        from forze.base.scrubbing.policy import MAX_DEPTH_SENTINEL

        _, walk_mapping = self._walk()
        assert walk_mapping({"a": 1}, text_scrub=False, depth=5, max_depth=4) == {
            MAX_DEPTH_SENTINEL: True
        }

    def test_walk_value_basemodel_is_dumped_and_key_masked(self) -> None:
        class _M(BaseModel):
            secret: str = "x"
            name: str = "ok"

        walk_value, _ = self._walk()
        out = walk_value(_M(), text_scrub=False, depth=0, max_depth=8)
        assert out["secret"] == SECRET_PLACEHOLDER  # sensitive key name masked
        assert out["name"] == "ok"

    def test_walk_value_bytes_pass_through_untouched(self) -> None:
        walk_value, _ = self._walk()
        raw = b"binary-blob"
        assert walk_value(raw, text_scrub=True, depth=0, max_depth=8) is raw

    def test_walk_value_sequence_recurses_into_items(self) -> None:
        walk_value, _ = self._walk()
        out = walk_value(["plain", {"secret": "s"}], text_scrub=False, depth=0, max_depth=8)
        assert out[0] == "plain"
        assert out[1]["secret"] == SECRET_PLACEHOLDER

    def test_walk_mapping_masks_key_whose_str_raises(self) -> None:
        class _BadKey:
            __hash__ = object.__hash__

            def __str__(self) -> str:
                raise RuntimeError("boom")

        _, walk_mapping = self._walk()
        bad = _BadKey()
        out = walk_mapping({bad: "value"}, text_scrub=False, depth=0, max_depth=8)
        # A key that cannot be stringified is masked, never propagated.
        assert out[bad] == SECRET_PLACEHOLDER


class TestShortTermsAreAnchored:
    """``uri`` sits at one end of a segment, not in the middle of an ordinary word.

    Unanchored, it matched ``security``, ``during`` and ``manufacturing``: an audit spec
    refused such metadata names as secrets. Anchored only at the start, it lost every
    separator-less compound (``dburi``, ``MONGOURI``) and leaked their values. It matches
    at either end of a segment, so a word that merely ends in "uri" (``Missouri``) is masked
    too: over-masking an ordinary word is the cheaper failure.
    """

    @pytest.mark.parametrize(
        "key",
        ["manufacturing", "security", "SECURITY", "during", "maturity", "curious", "purity"],
    )
    def test_an_ordinary_word_is_not_a_secret_key(self, key: str) -> None:
        from forze.base.scrubbing.policy import is_sensitive_key

        assert not is_sensitive_key(key)

    @pytest.mark.parametrize(
        "key",
        [
            "uri",
            "URI",
            "uri2",
            "uris",
            "db_uri",
            "DB_URI",
            "DATABASE_URI",
            "dbUri",
            "redisUri",
            "mongoURI",
            "uri_template",
            "uriTemplate",
            "databaseUri",
            "dburi",
            "DBURI",
            "mongouri",
            "MONGOURI",
            "databaseuri",
            "connectionuri",
            "JDBCURI",
            "baseuri",
            "kmskeyuri",
            "redirect_uri",
            "dburis",
            "dburi2",
            "dburis2",
            "MONGOURIS",
            "mongouri1",
            "connectionuris",
            "dburi_value",
            "mongouri_primary",
            # Term-initial, flattened: only the start arm sees these.
            "uritemplate",
            "URIPREFIX",
            "urilist",
        ],
    )
    def test_a_uri_key_is_still_a_secret_key(self, key: str) -> None:
        from forze.base.scrubbing.policy import is_sensitive_key

        assert is_sensitive_key(key)

    @pytest.mark.parametrize("key", ["dburi", "MONGOURI", "connectionuri", "db_uri"])
    def test_a_uri_keyed_value_is_masked(self, key: str) -> None:
        from forze.base.scrubbing import sanitize

        out = sanitize({key: "mongodb://admin:fixture-7chr@db.internal/app"}, text_scrub=False)

        assert out == {key: SECRET_PLACEHOLDER}

    @pytest.mark.parametrize("text", ["during=the night", "security: high", "purity: 99"])
    def test_an_ordinary_word_keeps_its_value(self, text: str) -> None:
        assert scrub_log_string(text) == text

    @pytest.mark.parametrize(
        "text,secret",
        [
            # Opaque values: a user:password@ value is masked by the DSN rule whatever its
            # key, so only a value with no userinfo shows the term doing the work.
            ("db_uri=sig-0f9a8b7c", "sig-0f9a8b7c"),
            ("dbUri=sig-0f9a8b7c", "sig-0f9a8b7c"),
            ("dburi=sig-0f9a8b7c", "sig-0f9a8b7c"),
            ("baseuri=sig-0f9a8b7c", "sig-0f9a8b7c"),
            ('{"mongoURI":"sig-0f9a8b7c"}', "sig-0f9a8b7c"),
            ('{"MONGOURI": "sig-0f9a8b7c"}', "sig-0f9a8b7c"),
            ('{"db_uri": "sig-0f9a8b7c"}', "sig-0f9a8b7c"),
            # A suffix after a flattened compound: the suffix rule must still see it.
            ("dburi_value=sig-0f9a8b7c", "sig-0f9a8b7c"),
            ("mongouri_primary=sig-0f9a8b7c", "sig-0f9a8b7c"),
            ("connectionuri_string: sig-0f9a8b7c", "sig-0f9a8b7c"),
            ('{"dburi_value": "sig-0f9a8b7c"}', "sig-0f9a8b7c"),
            (
                "webhookuri_prod=https://hooks.slack.com/services/T0/B0/fixture-7chrSECRET",
                "fixture-7chrSECRET",
            ),
            ("dburis=sig-0f9a8b7c", "sig-0f9a8b7c"),
            ("dburi2=sig-0f9a8b7c", "sig-0f9a8b7c"),
            ("dburis2=sig-0f9a8b7c", "sig-0f9a8b7c"),
            ('{"MONGOURIS": "sig-0f9a8b7c"}', "sig-0f9a8b7c"),
        ],
    )
    def test_a_uri_value_is_still_masked(self, text: str, secret: str) -> None:
        result = scrub_log_string(text)

        assert SECRET_PLACEHOLDER in result
        assert secret not in result


# ....................... #


class TestCryptoFindingTargets:
    """A crypto finding's target, ``crypto:<requirement>:<component>[:<route>]``, reads whole,
    and the text around it is scrubbed as before."""

    @pytest.mark.parametrize(
        "text",
        [
            "Crypto finding crypto:bearer:authn.api_key:main is unknown (no_suite)",
            "Crypto finding crypto:token_floor:authn.refresh_token is pass",
            "crypto:bearer:authn.api_key: fail: below the floor",
            "crypto:bearer:authn.access_token.verify:primary-eu is unknown (unobservable)",
            "refused: crypto:synthetic:crypto.kms.mock, crypto:key_wrap:crypto.kms.vault",
        ],
    )
    def test_a_target_is_kept_whole(self, text: str) -> None:
        assert scrub_log_string(text) == text

    @pytest.mark.parametrize(
        ("text", "secret"),
        [
            ("crypto:bearer:authn.api_key:main api_key=sig-0f9a8b7c", "sig-0f9a8b7c"),
            ("token: sig-0f9a8b7c, crypto:token_floor:authn.refresh_token", "sig-0f9a8b7c"),
            # Not a target: an uppercase route, a colon past the route, a longer word, the case.
            ("crypto:bearer:authn.api_key:Sig0F9A8B7C", "Sig0F9A8B7C"),
            ("crypto:bearer:authn.api_key:sig:0f9a8b7c", "0f9a8b7c"),
            ("xcrypto:bearer:authn.api_key:sig-0f9a8b7c", "sig-0f9a8b7c"),
            ("CRYPTO:bearer:authn.api_key:sig-0f9a8b7c", "sig-0f9a8b7c"),
            # A rule whose match runs over the target still masks all it covers.
            ("Authorization: Basic crypto:a:b.c dXNlcjpwYXNz", "dXNlcjpwYXNz"),
            ("password=crypto:bearer:authn.api_key:main", "crypto:bearer"),
        ],
    )
    def test_the_text_around_a_target_is_still_scrubbed(self, text: str, secret: str) -> None:
        result = scrub_log_string(text)

        assert SECRET_PLACEHOLDER in result
        assert secret not in result

    def test_a_text_carrying_the_hold_mark_is_scrubbed_as_before(self) -> None:
        from forze.base.scrubbing import policy

        text = "\x1e0\x1e crypto:bearer:authn.api_key:main token=sig-0f9a8b7c"

        assert scrub_log_string(text) == policy._log_string_re.sub(SECRET_PLACEHOLDER, text)
