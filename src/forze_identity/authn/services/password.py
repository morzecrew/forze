import asyncio
from concurrent.futures import ThreadPoolExecutor
from typing import Final

import attrs
from argon2 import PasswordHasher
from argon2.exceptions import InvalidHash, VerificationError, VerifyMismatchError

from forze.base.exceptions import exc

# Sentinel for constant-time verification when no account exists (not user-facing).
_TIMING_DUMMY_PASSWORD = "__forze_timing_mitigation__"  # nosec B105 # skipcq: SCT-A000 — non-user sentinel for timing-safe verify

_MIN_HASH_AND_SALT_BYTES: Final = 16
"""Forze's floor for :attr:`PasswordConfig.hash_length` and :attr:`PasswordConfig.salt_length`;
Argon2's own minimums are lower."""

# ----------------------- #


def _require_at_least(name: str, value: object, floor: int) -> None:
    if isinstance(value, bool) or not isinstance(value, int) or value < floor:
        raise exc.configuration(f"PasswordConfig.{name} must be an integer of at least {floor}")


# ....................... #


@attrs.define(slots=True, kw_only=True, frozen=True)
class PasswordConfig:
    """Argon2id hasher configuration.

    Every value is checked at construction and refused with ``configuration``. Benchmark the
    costs on the host that hashes with ``python -m argon2 -t 2 -m 102400 -p 8``. With
    ``AuthnDepsModule(password_rehash_on_login=True)``, a login whose stored hash was made with
    other costs rehashes it with these.
    """

    time_cost: int = 2
    """Passes over the memory; at least 1."""

    memory_cost: int = 102_400  # 100 MiB
    """Working memory per hash, in KiB; at least 8 per lane of :attr:`parallelism`."""

    parallelism: int = 8
    """Lanes; at least 1."""

    hash_length: int = 32
    """Bytes of hash; at least 16."""

    salt_length: int = 16
    """Bytes of salt; at least 16."""

    hashing_concurrency: int = 4
    """Maximum Argon2 operations running at once across the service; at least 1.

    A hash holds ``memory_cost`` KiB of working memory, and a verify holds the
    ``memory_cost`` its stored hash was made with. With every stored hash at the current
    costs, peak hashing memory is ``hashing_concurrency * memory_cost`` (~400 MiB with the
    defaults); hashes made with higher costs raise it until they are rehashed. Excess logins
    queue instead of allocating — this is what keeps an unauthenticated login flood from
    becoming a memory blowup. Raise it to trade memory for login throughput.
    """

    # ....................... #

    def __attrs_post_init__(self) -> None:
        _require_at_least("time_cost", self.time_cost, 1)
        _require_at_least("parallelism", self.parallelism, 1)
        # Argon2 needs 8 KiB per lane.
        _require_at_least("memory_cost", self.memory_cost, 8 * self.parallelism)
        _require_at_least("hash_length", self.hash_length, _MIN_HASH_AND_SALT_BYTES)
        _require_at_least("salt_length", self.salt_length, _MIN_HASH_AND_SALT_BYTES)
        _require_at_least("hashing_concurrency", self.hashing_concurrency, 1)


# ....................... #


@attrs.define(slots=True, kw_only=True)
class PasswordService:
    """Password hasher service.

    Argon2 is deliberately expensive (tens of milliseconds of CPU plus
    ``memory_cost`` of working memory per call), so the async methods run it on
    a dedicated bounded thread pool: inline execution would stall the event
    loop for every request, and offloading to the shared default executor would
    let a burst of login attempts allocate unbounded hashing memory. argon2-cffi
    releases the GIL during hashing, so offloaded calls run genuinely in
    parallel up to :attr:`PasswordConfig.hashing_concurrency`.

    Request paths use the async methods; the ``*_sync`` variants block the
    calling thread and exist for seeding scripts, CLIs, and tests.
    """

    config: PasswordConfig = attrs.field(factory=PasswordConfig)

    # Non initable fields
    __hasher: PasswordHasher | None = attrs.field(default=None, init=False)
    __executor: ThreadPoolExecutor | None = attrs.field(default=None, init=False)
    __timing_dummy_hash: str | None = attrs.field(default=None, init=False)

    # ....................... #

    def _require_hasher(self) -> PasswordHasher:
        if self.__hasher is not None:
            return self.__hasher

        self.__hasher = PasswordHasher(
            time_cost=self.config.time_cost,
            memory_cost=self.config.memory_cost,
            parallelism=self.config.parallelism,
            hash_len=self.config.hash_length,
            salt_len=self.config.salt_length,
        )

        return self.__hasher

    # ....................... #

    def _require_executor(self) -> ThreadPoolExecutor:
        # Lazy and unguarded: callers sit on one event loop, and there is no
        # await between the check and the assignment.
        if self.__executor is None:
            self.__executor = ThreadPoolExecutor(
                max_workers=self.config.hashing_concurrency,
                thread_name_prefix="forze-argon2",
            )

        return self.__executor

    # ....................... #

    def hash_password_sync(self, password: str) -> str:
        """Blocking Argon2 hash; for seeding scripts, CLIs, and tests."""

        ph = self._require_hasher()

        return ph.hash(password)

    # ....................... #

    async def hash_password(self, password: str) -> str:
        loop = asyncio.get_running_loop()

        return await loop.run_in_executor(
            self._require_executor(),
            self.hash_password_sync,
            password,
        )

    # ....................... #

    async def timing_dummy_hash(self) -> str:
        """Argon2 hash used for verify work when no matching account exists."""

        if self.__timing_dummy_hash is None:
            # Concurrent first calls may compute this twice; both results are
            # valid dummies and the cached value is stable afterwards.
            self.__timing_dummy_hash = await self.hash_password(
                _TIMING_DUMMY_PASSWORD,
            )

        return self.__timing_dummy_hash

    # ....................... #

    def verify_password_sync(self, password_hash: str, password: str) -> bool:
        """Blocking Argon2 verify; for seeding scripts, CLIs, and tests."""

        try:
            ph = self._require_hasher()

            return ph.verify(password_hash, password)

        except (InvalidHash, VerificationError, VerifyMismatchError):
            return False

    # ....................... #

    async def verify_password(self, password_hash: str, password: str) -> bool:
        loop = asyncio.get_running_loop()

        return await loop.run_in_executor(
            self._require_executor(),
            self.verify_password_sync,
            password_hash,
            password,
        )

    # ....................... #

    def password_needs_rehash(self, password_hash: str) -> bool:
        """Whether ``password_hash`` was produced with outdated Argon2 parameters.

        Stays synchronous: this only parses the hash's parameter header, it
        performs no hashing.
        """

        try:
            ph = self._require_hasher()

            return ph.check_needs_rehash(password_hash)

        except InvalidHash:
            return True
