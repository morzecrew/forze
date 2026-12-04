"""The software authenticator behaves as a browser and an authenticator would where tests rely on
it: canonical CBOR, the ids it is told to use, and the refusals a browser makes."""

from __future__ import annotations

import base64
from typing import Any

import pytest

from forze_identity.authn.testing import SoftwareAuthenticator, cbor_encode

pytestmark = pytest.mark.unit

# ----------------------- #

_ORIGIN = "https://app.example.com"


def _options(**changes: Any) -> dict[str, Any]:
    return {
        "rp": {"id": "example.com", "name": "Example"},
        "user": {"id": "AAAA", "name": "alice", "displayName": "alice"},
        "challenge": "AAAA",
        **changes,
    }


def test_map_keys_sort_by_major_type_before_length() -> None:
    # 24 takes two bytes and -1 one, but an unsigned integer's major type sorts first.
    assert cbor_encode({-1: None, 24: None}) == bytes.fromhex("a2 1818 f6 20 f6")


def test_an_empty_credential_id_is_used_as_given() -> None:
    device = SoftwareAuthenticator(origin=_ORIGIN, credential_id=b"")

    response = device.create(_options())

    assert response["rawId"] == "" and list(device.credentials) == [b""]


def test_a_credential_the_options_exclude_is_not_created_again() -> None:
    device = SoftwareAuthenticator(origin=_ORIGIN, credential_id=b"\x01" * 16)
    held = device.create(_options())["rawId"]

    with pytest.raises(ValueError, match="InvalidStateError"):
        device.create(_options(excludeCredentials=[{"type": "public-key", "id": held}]))

    assert len(device.credentials) == 1


def test_a_discoverable_credential_replaces_the_accounts_earlier_one() -> None:
    device = SoftwareAuthenticator(origin=_ORIGIN)
    discoverable = {"residentKey": "required"}
    bob = {"id": "BBBB", "name": "bob", "displayName": "bob"}
    device.create(_options(authenticatorSelection=discoverable))
    kept = device.create(_options(user=bob, authenticatorSelection=discoverable))["rawId"]
    later = device.create(_options(authenticatorSelection=discoverable))["rawId"]

    # One discoverable credential per account at the relying party: alice's latest, and bob's.
    held = {base64.urlsafe_b64encode(cid).rstrip(b"=").decode() for cid in device.credentials}
    assert held == {kept, later}


def test_a_device_without_discoverable_credentials_refuses_options_requiring_one() -> None:
    device = SoftwareAuthenticator(origin=_ORIGIN, discoverable=False)

    with pytest.raises(ValueError, match="NotAllowedError"):
        device.create(_options(authenticatorSelection={"residentKey": "required"}))

    device.create(_options(authenticatorSelection={"residentKey": "preferred"}))

    with pytest.raises(LookupError):
        device.get({"rpId": "example.com", "challenge": "AAAA", "allowCredentials": []})


def test_the_encoder_covers_the_types_a_response_holds() -> None:
    assert cbor_encode([False, True, None, "a", b"b", -25]) == bytes.fromhex("86 f4 f5 f6 6161 4162 3818")

    with pytest.raises(TypeError):
        cbor_encode(1.5)

    with pytest.raises(ValueError, match="out of range"):
        cbor_encode(1 << 64)


@pytest.mark.parametrize(
    "selection",
    [{"requireResidentKey": True}, {"residentKey": "required", "requireResidentKey": False}],
)
def test_either_resident_key_field_can_require_a_discoverable_credential(
    selection: dict[str, Any],
) -> None:
    device = SoftwareAuthenticator(origin=_ORIGIN, discoverable=False)

    with pytest.raises(ValueError, match="NotAllowedError"):
        device.create(_options(authenticatorSelection=selection))


def test_options_naming_no_resident_key_create_a_non_discoverable_credential() -> None:
    device = SoftwareAuthenticator(origin=_ORIGIN)
    device.create(_options())

    with pytest.raises(LookupError):
        device.get({"rpId": "example.com", "challenge": "AAAA", "allowCredentials": []})


@pytest.mark.parametrize("rp_id", ["app.example.com", "example.com"])
def test_an_origin_uses_its_own_host_or_a_parent_of_it(rp_id: str) -> None:
    device = SoftwareAuthenticator(origin=_ORIGIN)
    created = device.create(_options(rp={"id": rp_id, "name": "Example"}))
    allowed = [{"type": "public-key", "id": created["rawId"]}]

    assert device.get({"rpId": rp_id, "challenge": "AAAA", "allowCredentials": allowed})


@pytest.mark.parametrize("rp_id", ["other.example.com", "ample.com", "example.co", "localhost"])
def test_an_rp_id_the_origin_cannot_use_is_refused_as_a_browser_refuses_it(rp_id: str) -> None:
    device = SoftwareAuthenticator(origin=_ORIGIN)

    with pytest.raises(ValueError, match="SecurityError"):
        device.create(_options(rp={"id": rp_id, "name": "Example"}))

    # A credential held for that RP id, as one created from another page would be.
    device.origin = f"https://{rp_id}"
    created = device.create(_options(rp={"id": rp_id, "name": "Example"}))
    allowed = [{"type": "public-key", "id": created["rawId"]}]
    device.origin = _ORIGIN

    with pytest.raises(ValueError, match="SecurityError"):
        device.get({"rpId": rp_id, "challenge": "AAAA", "allowCredentials": allowed})
