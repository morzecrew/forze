"""The passkey configuration refuses at startup what a browser could never accept."""

from __future__ import annotations

import subprocess
import sys
from datetime import timedelta
from typing import Any
from uuid import uuid4

import pytest

pytest.importorskip("fido2")

from forze.base.exceptions import CoreException
from forze_identity.authn.adapters.webauthn import check_algorithms
from forze_identity.authn.services import WebAuthnConfig, WebAuthnRelyingParty
from forze_identity.authn.services.webauthn import (
    b64url_decode,
    hinted_credential_ids,
    user_handle,
)

pytestmark = pytest.mark.unit

# ----------------------- #

_GOOD: dict[str, Any] = {
    "rp_id": "example.com",
    "rp_name": "Example",
    "origins": {"https://example.com", "https://app.example.com:8443"},
}


def _refused(**changes: Any) -> CoreException:
    with pytest.raises(CoreException) as caught:
        WebAuthnConfig(**{**_GOOD, **changes})

    assert caught.value.code == "webauthn_config_invalid"

    return caught.value


# ....................... #


def test_a_good_configuration_and_its_defaults() -> None:
    config = WebAuthnConfig(**_GOOD)

    assert (config.user_verification, config.attestation, config.resident_key) == (
        "required",
        "none",
        "preferred",
    )
    assert config.algorithms == (-7, -8, -257)
    assert (config.timeout, config.challenge_ttl) == (timedelta(minutes=5), timedelta(minutes=5))
    assert (config.max_credentials, config.login_hints) == (10, False)
    assert config.decoy_id_lengths == (16, 32, 48, 64)


def test_localhost_over_http_is_allowed() -> None:
    WebAuthnConfig(rp_id="localhost", rp_name="Dev", origins={"http://localhost:8000"})


@pytest.mark.parametrize(
    ("rp_id", "reason"),
    [
        ("127.0.0.1", "IP address"),
        ("::1", "IP address"),
        # Spellings a browser reads as IPv4 although Python's parser does not.
        ("127.1", "IP address"),
        ("0x7f.1", "IP address"),
        ("app.example.123", "IP address"),
        ("intranet", "no dot"),
        ("", "no dot"),
        ("пример.рф", "punycode"),
        ("Example.com", "lowercase host name"),
        ("exa_mple.com", "lowercase host name"),
        ("-a.com", "lowercase host name"),
    ],
)
def test_an_rp_id_a_browser_refuses_is_refused(rp_id: str, reason: str) -> None:
    error = _refused(rp_id=rp_id, origins={f"https://{rp_id}"})

    assert "WebAuthnConfig.rp_id" in error.summary and reason in error.summary


@pytest.mark.parametrize(
    "origin",
    [
        "https://example.com/",
        "https://example.com/login",
        "https://example.com?x=1",
        "https://user@example.com",
        "https://Example.com",
        "https://example.com:443",
        "https://example.com:0",
        "https://example.com:99999",
        "http://example.com",
        "http://localhost.example.com",
        "ftp://example.com",
        "https://example.org",
        "https://notexample.com",
        "https://example.com.evil.org",
        "example.com",
        # Spellings the browser rewrites before it reports them.
        "https://%61pp.example.com",
        "https://äpp.example.com",
        "https://app..example.com",
    ],
)
def test_an_origin_other_than_an_exact_allowed_one_is_refused(origin: str) -> None:
    _refused(origins={origin})


def test_origins_must_be_a_collection_and_not_empty() -> None:
    _refused(origins="https://example.com")
    _refused(origins=set())


@pytest.mark.parametrize(
    "changes",
    [
        {"rp_name": ""},
        {"user_verification": "always"},
        {"resident_key": "maybe"},
        {"attestation": "direct"},
        {"algorithms": ()},
        {"algorithms": ("ES256",)},
        {"timeout": timedelta(0)},
        {"timeout": timedelta(minutes=16)},
        {"challenge_ttl": -timedelta(seconds=1)},
        {"challenge_ttl": timedelta(minutes=15, seconds=1)},
        {"max_credentials": 0},
        {"max_credentials": 2.5},
        {"max_credentials": True},
        {"timeout": 300},
        {"challenge_ttl": 300.0},
        {"decoy_id_lengths": ()},
        {"decoy_id_lengths": (16.5,)},
        {"decoy_id_lengths": (True,)},
        {"decoy_id_lengths": (15,)},
        {"decoy_id_lengths": (16, 1024)},
    ],
)
def test_a_setting_out_of_range_is_refused(changes: dict[str, Any]) -> None:
    _refused(**changes)


def test_an_algorithm_the_verifier_cannot_check_is_refused() -> None:
    check_algorithms((-7, -8, -257))

    with pytest.raises(CoreException) as caught:
        check_algorithms((-7, -65535))

    assert caught.value.code == "webauthn_config_invalid"


# ....................... #


def test_base64url_refuses_every_spelling_but_the_canonical_one() -> None:
    assert b64url_decode("AAE") == b"\x00\x01"

    for value in ("AAE=", "AAF", "AA E", "AA+E", "ÄAE", 7):
        with pytest.raises(ValueError):
            b64url_decode(value)  # type: ignore[arg-type]


def test_decoys_are_the_same_in_another_process() -> None:
    here = hinted_credential_ids(b"p" * 32, "alice", ["AAAA"], count=10, lengths=(16, 32))
    script = (
        "from forze_identity.authn.services.webauthn import hinted_credential_ids;"
        "print(hinted_credential_ids(b'p' * 32, 'alice', ['AAAA'], count=10, lengths=(16, 32)))"
    )

    for seed in ("0", "1"):
        there = subprocess.run(
            [sys.executable, "-c", script],
            capture_output=True,
            text=True,
            check=True,
            env={"PYTHONHASHSEED": seed, "PATH": ""},
        ).stdout.strip()

        assert there == repr(here)

    assert len(here) == 10 and "AAAA" in here


def test_a_hinted_answer_past_the_cap_still_lists_exactly_the_cap() -> None:
    real = [f"{i:02d}" + "A" * 20 for i in range(12)]

    listed = hinted_credential_ids(b"p" * 32, "alice", real, count=10, lengths=(16,))

    # The oldest ten, no decoy: the same length as any other login's answer.
    assert sorted(listed) == real[:10]


def test_a_derived_handle_differs_by_relying_party() -> None:
    principal = uuid4()

    assert user_handle(b"p" * 32, "a.example", principal) != user_handle(
        b"p" * 32, "b.example", principal
    )


# ....................... #

_LOCAL = WebAuthnRelyingParty(rp_id="localhost", origins={"http://localhost:8400"})


def test_a_configuration_with_no_extra_relying_party_serves_the_primary_alone() -> None:
    config = WebAuthnConfig(**_GOOD)

    assert config.extra_relying_parties == ()
    assert config.relying_parties == (config.primary,)
    assert config.primary == WebAuthnRelyingParty(
        rp_id="example.com", origins=_GOOD["origins"], rp_name="Example"
    )

    # The origin is not read: every one, or none, picks the primary.
    for origin in (None, "", "null", "https://example.com", "https://elsewhere.example.org"):
        assert config.relying_party(origin) == config.primary


def test_with_extra_relying_parties_the_origin_picks_one_exactly() -> None:
    config = WebAuthnConfig(**_GOOD, extra_relying_parties=[_LOCAL])

    assert config.relying_parties == (config.primary, _LOCAL)
    assert config.relying_party("https://example.com") == config.primary
    assert config.relying_party("https://app.example.com:8443") == config.primary
    assert config.relying_party("http://localhost:8400") == _LOCAL
    assert (config.by_id("localhost"), config.by_id("example.com")) == (_LOCAL, config.primary)
    assert config.by_id("app.example.com") is None


@pytest.mark.parametrize(
    ("origin", "code"),
    [
        (None, "webauthn_origin_required"),
        ("", "webauthn_origin_required"),
        ("null", "webauthn_origin_required"),
        ("http://localhost:8401", "webauthn_origin_unknown"),
        ("http://localhost:8400/", "webauthn_origin_unknown"),
        ("https://EXAMPLE.com", "webauthn_origin_unknown"),
    ],
)
def test_with_extra_relying_parties_no_origin_or_an_unknown_one_is_refused(
    origin: str | None, code: str
) -> None:
    config = WebAuthnConfig(**_GOOD, extra_relying_parties=(_LOCAL,))

    with pytest.raises(CoreException) as caught:
        config.relying_party(origin)

    assert (caught.value.kind.value, caught.value.code) == ("validation", code)


def test_nested_relying_party_ids_are_allowed_with_disjoint_origins() -> None:
    app = WebAuthnRelyingParty(rp_id="app.example.com", origins={"https://app.example.com"})
    config = WebAuthnConfig(
        rp_id="example.com",
        rp_name="Example",
        origins={"https://example.com"},
        extra_relying_parties=(app,),
    )

    assert config.relying_party("https://app.example.com") == app


@pytest.mark.parametrize(
    "extra",
    [
        # An id twice, the primary's included.
        (WebAuthnRelyingParty(rp_id="example.com", origins={"https://www.example.com"}),),
        (_LOCAL, WebAuthnRelyingParty(rp_id="localhost", origins={"http://localhost:9000"})),
        # An origin under two relying parties: the start could not tell which one it means.
        (WebAuthnRelyingParty(rp_id="app.example.com", origins={"https://app.example.com:8443"}),),
        (
            WebAuthnRelyingParty(rp_id="sub.example.com", origins={"https://x.sub.example.com"}),
            WebAuthnRelyingParty(rp_id="x.sub.example.com", origins={"https://x.sub.example.com"}),
        ),
        # Not a relying party at all.
        ({"rp_id": "localhost", "origins": {"http://localhost:8400"}},),
    ],
)
def test_a_relying_party_named_twice_or_an_origin_listed_twice_is_refused(extra: Any) -> None:
    _refused(extra_relying_parties=extra)


@pytest.mark.parametrize(
    "fields",
    [
        {"rp_id": "localhost", "origins": set()},
        {"rp_id": "localhost", "origins": "http://localhost:8400"},
        {"rp_id": "127.0.0.1", "origins": {"https://127.0.0.1"}},
        {"rp_id": "intranet", "origins": {"https://intranet"}},
        {"rp_id": "localhost", "origins": {"https://example.com"}},
        {"rp_id": "localhost", "origins": {"http://localhost:80"}},
        {"rp_id": "example.org", "origins": {"http://example.org"}},
        {"rp_id": "localhost", "origins": {"http://localhost:8400"}, "rp_name": ""},
    ],
)
def test_an_extra_relying_party_is_checked_as_the_primary_is(fields: dict[str, Any]) -> None:
    with pytest.raises(CoreException) as caught:
        WebAuthnRelyingParty(**fields)

    assert caught.value.code == "webauthn_config_invalid"


def test_the_primarys_decoys_are_the_ones_derived_before_relying_parties_were_told_apart() -> None:
    real = "A" * 22

    # Computed by the derivation as it stood before extra relying parties existed: an answer
    # that changed at the upgrade would show which ids stayed, the real ones.
    assert hinted_credential_ids(b"p" * 32, "alice", [real], count=4, lengths=(16, 32)) == [
        "LqjfpJhYq2DNr8bsBVaBoq42OkTVj35IccDF4nZZBwk",
        real,
        "oYMye6l_IxZrROFhJFMXwjHxDqtg9cEFvpuRbeOH8w8",
        "Fcw4Tfid1x6o_UDHVesE3iKQGbq3cFBHRXfHq6ZR11Y",
    ]


def test_an_extra_relying_partys_decoys_share_nothing_with_the_primarys() -> None:
    def decoys(rp_id: str | None) -> list[str]:
        return hinted_credential_ids(
            b"p" * 32, "alice", [], count=10, lengths=(16, 32), rp_id=rp_id
        )

    primary, local, other = decoys(None), decoys("localhost"), decoys("app.example.com")

    assert len({*primary, *local, *other}) == 30

    # The order is keyed by the relying party too.
    real = [f"{i:02d}" + "A" * 20 for i in range(8)]

    def ordered(rp_id: str | None) -> list[str]:
        return hinted_credential_ids(b"p" * 32, "alice", real, count=8, lengths=(16,), rp_id=rp_id)

    assert sorted(ordered(None)) == sorted(ordered("localhost")) == real
    assert ordered(None) != ordered("localhost")
