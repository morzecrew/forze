"""TOTP (RFC 6238) over HOTP (RFC 4226), in the standard library."""

import base64
import hmac
from datetime import datetime, timedelta
from typing import Final, get_args
from urllib.parse import quote, urlencode

import attrs

from forze.base.exceptions import exc
from forze.base.primitives import secure_random_bytes
from forze.base.validators import require_bool_flags

from ..domain.models.factors import TotpAlgorithm

# ----------------------- #

TOTP_PERIOD: Final = 30
"""Seconds per time step."""

_SECRET_BYTES: Final[dict[TotpAlgorithm, int]] = {"SHA1": 20, "SHA256": 32, "SHA512": 64}
"""Secret length per hash: the hash's output size, so never under 160 bits."""

# ....................... #


@attrs.define(slots=True, kw_only=True, frozen=True)
class TotpConfig:
    """TOTP parameters and the two acknowledgements that relax its wiring.

    The defaults (SHA-1, 6 digits, 30 s) are the ones every authenticator app supports.
    """

    issuer: str
    """Name the authenticator app shows for the account, such as the application's name."""

    algorithm: TotpAlgorithm = "SHA1"
    """HMAC hash of new credentials."""

    digits: int = 6
    """Code length of new credentials, 6 to 8."""

    window: int = 1
    """Steps accepted either side of the current one, 0 to 2, for clock drift."""

    enrolment_ttl: timedelta = timedelta(minutes=10)
    """How long a started enrolment can be confirmed."""

    acknowledge_plaintext: bool = False
    """Allow TOTP without a keyring, storing secrets in the clear."""

    acknowledge_no_lockout: bool = False
    """Allow TOTP without a lockout guard, leaving code guesses unthrottled."""

    # ....................... #

    def __attrs_post_init__(self) -> None:
        require_bool_flags(self, "acknowledge_plaintext", "acknowledge_no_lockout")

        if not isinstance(self.issuer, str) or not self.issuer.strip():
            raise exc.configuration("TotpConfig.issuer must not be empty")

        if self.algorithm not in get_args(TotpAlgorithm):
            raise exc.configuration(
                f"TotpConfig.algorithm must be one of {get_args(TotpAlgorithm)}"
            )

        if not 6 <= self.digits <= 8:
            raise exc.configuration("TotpConfig.digits must be between 6 and 8")

        if not 0 <= self.window <= 2:
            raise exc.configuration("TotpConfig.window must be between 0 and 2")

        if self.enrolment_ttl <= timedelta(0):
            raise exc.configuration("TotpConfig.enrolment_ttl must be positive")


# ....................... #


def hotp(key: bytes, counter: int, *, digits: int, algorithm: TotpAlgorithm) -> str:
    """The HOTP value of *counter*, with RFC 4226 dynamic truncation, zero-padded."""

    mac = hmac.new(key, counter.to_bytes(8, "big"), algorithm.lower()).digest()
    offset = mac[-1] & 0x0F
    value = int.from_bytes(mac[offset : offset + 4], "big") & 0x7FFFFFFF

    return str(value % 10**digits).zfill(digits)


def totp_step(now: datetime, period: int = TOTP_PERIOD) -> int:
    """The time step *now* falls in."""

    return int(now.timestamp()) // period


def match_step(
    key: bytes,
    code: str,
    *,
    step: int,
    window: int,
    digits: int,
    algorithm: TotpAlgorithm,
) -> int | None:
    """The latest step within *window* of *step* whose code is *code*, or ``None``.

    Every candidate is compared in constant time, with no early exit. The latest match is
    taken, so a code valid at two steps is spent for both.
    """

    matched: int | None = None

    # No step precedes the epoch: HOTP counters are unsigned.
    for candidate in range(max(0, step - window), step + window + 1):
        if hmac.compare_digest(hotp(key, candidate, digits=digits, algorithm=algorithm), code):
            matched = candidate

    return matched


def normalize_totp_code(code: str, digits: int) -> str | None:
    """*code* without spaces when it is exactly *digits* ASCII digits, else ``None``."""

    code = code.replace(" ", "")

    return code if len(code) == digits and code.isascii() and code.isdigit() else None


def generate_totp_secret(algorithm: TotpAlgorithm) -> bytes:
    """A fresh secret as long as *algorithm*'s output."""

    return secure_random_bytes(_SECRET_BYTES[algorithm])


def b32_secret(secret: bytes) -> str:
    """*secret* in base32 without padding, as authenticator apps take it."""

    return base64.b32encode(secret).decode("ascii").rstrip("=")


def otpauth_uri(
    secret: bytes,
    *,
    issuer: str,
    account: str,
    algorithm: TotpAlgorithm,
    digits: int,
    period: int = TOTP_PERIOD,
) -> str:
    """The ``otpauth://totp/`` URI of a credential, label and parameters percent-encoded."""

    label = f"{quote(issuer, safe='')}:{quote(account, safe='')}"
    query = urlencode(
        {
            "secret": b32_secret(secret),
            "issuer": issuer,
            "algorithm": algorithm,
            "digits": digits,
            "period": period,
        },
        quote_via=quote,
    )

    return f"otpauth://totp/{label}?{query}"
