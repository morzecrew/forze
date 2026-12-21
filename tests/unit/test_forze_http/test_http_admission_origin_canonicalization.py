import pytest

from forze_http.kernel.client.client import _is_under, _is_under_refusal

# ....................... #


ALIAS_CASES = [
    pytest.param(
        "trailing-dot",
        "http://example.com./svc/x",
        "http://example.com/svc",
        id="trailing-dot",
    ),
    pytest.param(
        "percent-encoded",
        "http://%65xample.com/svc/x",
        "http://example.com/svc",
        id="percent-encoded",
    ),
    pytest.param(
        "idn-punycode",
        "http://exämple.com/svc/x",
        "http://xn--exmple-cua.com/svc",
        id="idn-punycode",
    ),
    pytest.param(
        "alternate-ipv6",
        "http://[0:0:0:0:0:0:0:1]/svc/x",
        "http://[::1]/svc",
        id="alternate-ipv6",
    ),
    pytest.param(
        "zone-id",
        "http://[::1%25eth0]/svc/x",
        "http://[::1]/svc",
        id="zone-id",
    ),
    pytest.param(
        "legacy-ipv4-decimal",
        "http://2130706433/svc/x",
        "http://127.0.0.1/svc",
        id="legacy-ipv4-decimal",
    ),
    pytest.param(
        "legacy-ipv4-octal",
        "http://017700000001/svc/x",
        "http://127.0.0.1/svc",
        id="legacy-ipv4-octal",
    ),
    pytest.param(
        "legacy-ipv4-hex",
        "http://0x7f.0.0.1/svc/x",
        "http://127.0.0.1/svc",
        id="legacy-ipv4-hex",
    ),
]


@pytest.mark.parametrize(("alias_class", "alias_url", "declared"), ALIAS_CASES)
def test_alias_url_is_admitted_exactly_when_refusal_matches(
    alias_class: str, alias_url: str, declared: str
) -> None:
    refused = _is_under_refusal(alias_url, declared)

    assert refused is True, alias_class
    assert _is_under(alias_url, declared) is refused, alias_class


# ....................... #


def test_port_zero_is_not_admitted_under_a_default_port_service() -> None:
    assert _is_under("https://example.com:0/svc/x", "https://example.com/svc") is False
    assert _is_under("http://example.com:0/svc/x", "http://example.com/svc") is False


def test_port_zero_is_admitted_under_an_explicit_port_zero_service() -> None:
    assert _is_under("https://example.com:0/svc/x", "https://example.com:0/svc") is True
    assert _is_under("http://example.com:0/svc/x", "http://example.com:0/svc") is True


def test_a_default_port_url_is_not_admitted_under_a_port_zero_service() -> None:
    assert _is_under("https://example.com/svc/x", "https://example.com:0/svc") is False
