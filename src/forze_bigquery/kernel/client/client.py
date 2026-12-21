from forze_bigquery._compat import require_bigquery

require_bigquery()

# ....................... #

import asyncio
import math
import os
from collections.abc import AsyncGenerator, Awaitable, Callable, Sequence
from datetime import timedelta
from ipaddress import ip_address
from typing import Any, Final, TypeVar, final
from urllib.parse import urlsplit, urlunsplit

import attrs
from gcloud.aio.bigquery import Job, Table, query_response_to_dict
from pydantic import BaseModel

from forze.application.contracts.transport import (
    DEFAULT_TRANSPORT_GUARD,
    TransportGuard,
    TransportLeg,
)
from forze.application.execution import WiringFinding
from forze.application.execution.resilience.read_retry import retry_read
from forze.base.exceptions import exc
from forze.base.primitives import JsonDict
from forze.base.primitives.owned_temp_path import OwnedTempPath
from forze.base.validators import require_bool_flags

from .. import transport
from .._logger import logger
from .errors import exc_interceptor
from .port import BigQueryClientPort
from .query import build_sync_query_request, params_to_query_parameters
from .value_objects import (
    BigQueryConfig,
    BigQueryInsertResult,
    BigQueryQueryResult,
)

# ----------------------- #

T = TypeVar("T")

_MAX_INSERT_ERRORS = 50

_API_ROOT = transport.DEFAULT_API_ROOT
"""The service's own API root, passed explicitly when no emulator is set: left to the
library, ``BIGQUERY_EMULATOR_HOST`` would be read again for every job and table."""

# ....................... #


def _emulator_is_dev(api_root: str, *, allow_insecure: bool, warn: bool = True) -> bool:
    """Whether the emulator at *api_root* is reached without credentials.

    A loopback host always is, and another host only when *allow_insecure* names it an
    emulator. Otherwise an ``https`` host keeps credentials, and a plaintext one is
    refused: credentials cannot travel to it, and without them it is an emulator nobody
    named.

    :raises CoreException: ``configuration`` for a plaintext host that is not loopback, or
        one that does not parse.
    """

    try:
        parts = urlsplit(api_root if "://" in api_root else f"http://{api_root}")

    except ValueError:
        # The parser's own message quotes the address, credentials and all.
        raise exc.configuration(
            "BIGQUERY_EMULATOR_HOST is not a valid URL.", code="bigquery_emulator_invalid_url"
        ) from None

    host = parts.hostname or ""
    # What a log line or an error may show: scheme and address, no credentials, path or query.
    shown = urlunsplit((parts.scheme, parts.netloc.rpartition("@")[2], "", "", ""))

    try:
        loopback = host == "localhost" or ip_address(host).is_loopback

    except ValueError:
        loopback = False

    if loopback:
        return True

    if allow_insecure:
        if not warn:
            return True

        logger.warning(
            "bigquery.insecure_emulator",
            api_root=shown,
            detail=(
                "allow_insecure_emulator is set: BIGQUERY_EMULATOR_HOST is reached without "
                "credentials; never set it for a real service"
            ),
        )

        return True

    if parts.scheme == "https":
        return False

    raise exc.configuration(
        f"BIGQUERY_EMULATOR_HOST names {shown!r}, a plaintext address on another host. "
        "Use https, or construct BigQueryClient(allow_insecure_emulator=True) to reach it as "
        "an emulator, without credentials.",
        code="bigquery_emulator_cleartext",
        details={"api_root": shown},
    )


def emulator_root(*, allow_insecure: bool, warn: bool = True) -> tuple[str | None, bool]:
    """The API root ``BIGQUERY_EMULATOR_HOST`` names, and whether it is reached as an emulator;
    ``(None, False)`` where it is not set.

    :param warn: Whether a non-loopback emulator reached through *allow_insecure* is logged.
    :raises CoreException: ``configuration`` for a plaintext host that is not loopback and not
        named by *allow_insecure*, or one that does not parse.
    """

    if not (host := os.environ.get("BIGQUERY_EMULATOR_HOST")):
        return None, False

    api_root = host.rstrip("/")

    return api_root, _emulator_is_dev(api_root, allow_insecure=allow_insecure, warn=warn)


INSECURE_EMULATOR_FINDING: Final = WiringFinding(
    source="forze_bigquery",
    target="bigquery_client",
    rule="reaches an emulator on another host without TLS or credentials",
)
"""What a client constructed with ``allow_insecure_emulator=True`` reports, so a production
posture refuses it unless an ``Exempt`` names ``bigquery_client``."""

# ....................... #


@final
@attrs.define(slots=True)
class BigQueryClient(BigQueryClientPort):
    """Async BigQuery client backed by :mod:`gcloud.aio.bigquery`."""

    allow_insecure_emulator: bool = attrs.field(
        default=False, kw_only=True, on_setattr=attrs.setters.frozen
    )
    """Reach a non-loopback ``BIGQUERY_EMULATOR_HOST`` as an emulator, without credentials,
    with a warning at startup and a finding a production posture refuses
    (:meth:`posture_findings`). A loopback host is always reached that way. Without this,
    another ``https`` host keeps credentials, and another ``http`` host is refused. Meant
    for an emulator on another host, such as a compose service."""

    __project_id: str | None = attrs.field(default=None, init=False)
    __config: BigQueryConfig | None = attrs.field(default=None, init=False)
    __credential_path: OwnedTempPath = attrs.field(
        factory=OwnedTempPath.empty,
        init=False,
    )
    __guard: TransportGuard = attrs.field(default=DEFAULT_TRANSPORT_GUARD, init=False)
    """The guard holding the open client's admitted leg."""
    __api_root: str | None = attrs.field(default=None, init=False)
    __api_is_dev: bool = attrs.field(default=False, init=False)
    __session: Any = attrs.field(default=None, init=False)
    __leg: TransportLeg | None = attrs.field(default=None, init=False)
    """The leg admitted when the client opened; a guard a later call brings judges it again."""
    __ca_file: str | None = attrs.field(default=None, init=False)
    """The policy CA file the open session's context was built with, if any."""
    __init_lock: asyncio.Lock = attrs.field(factory=asyncio.Lock, init=False)

    # ....................... #

    def __attrs_post_init__(self) -> None:
        require_bool_flags(self, "allow_insecure_emulator")

    # ....................... #

    async def initialize(
        self,
        project_id: str,
        *,
        service_file: str | None = None,
        service_file_owned: bool = False,
        config: BigQueryConfig | None = None,
        transport_guard: TransportGuard | None = None,
        transport_target: str = "forze_bigquery:BigQueryClient",
    ) -> None:
        """Configure project, credentials, and shared HTTP session.

        ``BIGQUERY_EMULATOR_HOST``, when set, replaces the API root. A loopback host is
        reached as an emulator, without credentials; another host only with
        :attr:`allow_insecure_emulator`. Otherwise an ``https`` host keeps
        credentials, and a plaintext one is refused. An ``https`` root is verified either way.

        The leg is admitted before the session is built. Where the policy asks for a CA file or a
        TLS 1.3 floor, an ``https`` leg runs on the policy's context, token requests included.

        :param transport_guard: The guard the leg is admitted with; ``None`` reports and never
            refuses. On an open client it judges the leg the client opened, and the call raises
            where it refuses that leg.
        :param transport_target: The target the leg is judged under.
        :raises CoreException: ``configuration`` for a plaintext emulator host that is
            not loopback and not named by :attr:`allow_insecure_emulator`; or, code
            ``core.transport.refused``, when the guard refuses the leg.
        """

        async with self.__init_lock:
            # Guard on the last-assigned field so a partial failure (e.g. session
            # creation) doesn't make later calls early-return on a broken client.
            if self.__session is not None:
                # Opened by an earlier call: a guard this one brings judges the open leg too.
                if transport_guard is not None and self.__leg is not None:
                    # A probe under this guard trusts its policy's CA file, not the one the open
                    # session's context was built with, so it measures that session only where
                    # the two agree.
                    anchored = transport_guard.policy.ca_file == self.__ca_file
                    leg = attrs.evolve(
                        self.__leg,
                        target=transport_target,
                        accepts_context=self.__leg.accepts_context and anchored,
                    )
                    previous = self.__guard

                    with previous.changing(transport_guard):
                        transport_guard.check(leg)

                        if transport_guard is not previous:
                            previous.forget(id(self))

                        transport_guard.admit(leg, owner=id(self))
                    self.__guard = transport_guard

                return

            cfg = config or BigQueryConfig()
            api_root, api_is_dev = emulator_root(allow_insecure=self.allow_insecure_emulator)
            guard = transport_guard or DEFAULT_TRANSPORT_GUARD
            leg = transport.leg(api_root, target=transport_target, policy=guard.policy)

            try:
                guard.admit(leg, owner=id(self))
                self.__leg, self.__ca_file, self.__guard = leg, guard.policy.ca_file, guard
                session = transport.session(leg, guard.policy)

                self.__project_id = project_id
                self.__config = cfg
                self.__credential_path = OwnedTempPath(
                    path=service_file,
                    owned=service_file_owned,
                )

            except BaseException:
                guard.forget(id(self))
                raise

            self.__api_root = api_root
            self.__api_is_dev = api_is_dev
            self.__session = session
            logger.trace("BigQuery client connected", project_id=project_id)

    # ....................... #

    def posture_findings(self) -> tuple[WiringFinding, ...]:
        """:data:`INSECURE_EMULATOR_FINDING` when :attr:`allow_insecure_emulator` is set.

        The flag lives on the client rather than its startup config so a production posture
        sees it when the deps freeze, before anything starts.
        """

        return (INSECURE_EMULATOR_FINDING,) if self.allow_insecure_emulator else ()

    # ....................... #

    async def close(self) -> None:
        async with self.__init_lock:
            session_error: Exception | None = None
            cred_error: Exception | None = None

            try:
                try:
                    session = self.__session

                    if session is not None:
                        await session.close()

                except Exception as exc:
                    session_error = exc

                finally:
                    self.__session = None

                try:
                    self.__credential_path.release()

                except Exception as exc:
                    cred_error = exc

                finally:
                    self.__credential_path = OwnedTempPath.empty()
                    self.__project_id = None
                    self.__config = None
                    self.__api_root = None
                    self.__api_is_dev = False

            finally:
                self.__guard.forget(id(self))

            errors = [e for e in (session_error, cred_error) if e is not None]

            if len(errors) == 1:
                raise errors[0]

            if len(errors) > 1:
                raise ExceptionGroup("BigQuery client close failed", errors) from errors[0]

            logger.trace("BigQuery client closed")

    # ....................... #

    def __require_config(self) -> BigQueryConfig:
        return self.__config or BigQueryConfig()

    # ....................... #

    def __timeout(self, override: timedelta | None) -> int:
        if override is not None:
            return max(1, int(override.total_seconds()))

        return max(1, int(self.__require_config().timeout.total_seconds()))

    # ....................... #

    def __use_legacy_sql(self) -> bool:
        return self.__require_config().use_legacy_sql

    # ....................... #

    def __default_max_bytes(self) -> int | None:
        return self.__require_config().maximum_bytes_billed

    # ....................... #

    def __require_project_id(self) -> str:
        if self.__project_id is None:
            raise exc.internal("BigQuery client is not initialized")

        return self.__project_id

    # ....................... #

    def __require_session(self) -> Any:
        if self.__session is None:
            raise exc.internal("BigQuery client is not initialized")

        return self.__session

    # ....................... #

    async def __maybe_read_retry(
        self,
        fn: Callable[[], Awaitable[T]],
    ) -> T:
        cfg = self.__require_config()

        return await retry_read(
            fn,
            attempts=cfg.read_retry_attempts,
            base_delay=cfg.read_retry_base_delay.total_seconds(),
            on_retry=lambda n: logger.debug("Retrying BigQuery read", attempt=n),
        )

    # ....................... #

    @property
    def project_id(self) -> str:
        """Configured GCP project id."""

        return self.__require_project_id()

    # ....................... #

    @property
    def session(self) -> Any:
        """Shared aiohttp session for ``Job`` / ``Table`` constructors."""

        return self.__require_session()

    # ....................... #

    @property
    def api_root(self) -> str | None:
        """API root when ``BIGQUERY_EMULATOR_HOST`` is set in the environment."""

        return self.__api_root

    # ....................... #

    def job(self, job_id: str | None = None) -> Job:
        return Job(
            job_id=job_id,
            project=self.__require_project_id(),
            service_file=self.__credential_path.path,
            session=self.__require_session(),
            api_root=self.__api_root or _API_ROOT,
            api_is_dev=self.__api_is_dev,
        )

    # ....................... #

    def table(self, dataset: str, table: str) -> Table:
        return Table(
            dataset_name=dataset,
            table_name=table,
            project=self.__require_project_id(),
            service_file=self.__credential_path.path,
            session=self.__require_session(),
            api_root=self.__api_root or _API_ROOT,
            api_is_dev=self.__api_is_dev,
        )

    # ....................... #

    async def health(self) -> tuple[str, bool]:
        """Check BigQuery connectivity with a lightweight dry-run query."""

        try:

            async def _probe() -> None:
                await self.run_query("SELECT 1", dry_run=True, timeout=None)

            await self.__maybe_read_retry(_probe)
            return "ok", True

        except Exception as e:
            logger.debug("BigQuery health check failed", exc_info=True)
            return str(e), False

    # ....................... #

    def __parse_rows(self, response: JsonDict) -> BigQueryQueryResult:
        rows: list[JsonDict] = []

        if "schema" in response and response.get("rows") is not None:
            rows = query_response_to_dict(response)

        total_raw = response.get("totalRows")
        total_rows = int(total_raw) if total_raw is not None else None

        job_ref: JsonDict = response.get("jobReference") or {}
        job_id: str | None = job_ref.get("jobId")

        bytes_raw = response.get("totalBytesProcessed")
        total_bytes = int(bytes_raw) if bytes_raw is not None else None

        return BigQueryQueryResult(
            rows=rows,
            total_rows=total_rows,
            page_token=response.get("pageToken"),
            job_id=job_id,
            total_bytes_processed=total_bytes,
        )

    # ....................... #

    async def __poll_job_done(self, job_id: str, *, deadline: float) -> None:
        """Poll *job_id* until it is done or the loop's clock passes *deadline*.

        Wall time, not a poll count: each poll is an RPC that takes time of its own.
        """

        poll_interval = max(0.05, self.__require_config().poll_interval.total_seconds())
        job = self.job(job_id)

        try:
            async with asyncio.timeout_at(deadline):
                while True:
                    status = await job.get_job(timeout=_remaining_sec(deadline))
                    status_dict: JsonDict = status.get("status") or {}
                    state: str | None = status_dict.get("state")

                    if state == "DONE":
                        errors = status.get("status", {}).get("errors")

                        if errors:
                            raise exc.internal(f"BigQuery job failed: {errors!r}")

                        return

                    if state in {"FAILED", "CANCELLED"}:
                        raise exc.internal(f"BigQuery job ended with state {state!r}")

                    await asyncio.sleep(poll_interval)

        except TimeoutError:
            raise exc.internal("BigQuery job polling timed out.") from None

    # ....................... #

    @exc_interceptor.coroutine("bigquery.run_query")  # type: ignore[untyped-decorator]
    async def run_query(
        self,
        sql: str,
        params: BaseModel | JsonDict | None = None,
        *,
        dry_run: bool = False,
        maximum_bytes_billed: int | None = None,
        max_results: int | None = None,
        start_index: int | None = None,
        page_token: str | None = None,
        timeout: timedelta | None = None,
        default_dataset: str | None = None,
    ) -> BigQueryQueryResult:
        # One clock for the whole wait, retries included: the query call, the polling and the
        # results all draw on it, and the bound below cuts whichever is running when it ends.
        deadline = asyncio.get_running_loop().time() + self.__timeout(timeout)

        async def _run() -> BigQueryQueryResult:
            query_parameters = params_to_query_parameters(params) if params is not None else None
            max_billed = (
                maximum_bytes_billed
                if maximum_bytes_billed is not None
                else self.__default_max_bytes()
            )
            body = build_sync_query_request(
                sql,
                query_parameters=query_parameters,
                dry_run=dry_run,
                use_legacy_sql=self.__use_legacy_sql(),
                maximum_bytes_billed=max_billed,
                max_results=max_results,
                start_index=start_index,
                page_token=page_token,
                default_dataset=default_dataset,
            )

            job = self.job()
            response = await job.query(body, timeout=_remaining_sec(deadline))

            if dry_run:
                parsed = self.__parse_rows(response)
                return BigQueryQueryResult(
                    rows=[],
                    total_rows=0,
                    page_token=None,
                    total_bytes_processed=parsed.total_bytes_processed,
                )

            if response.get("jobComplete", True) and (
                "schema" in response or not response.get("errors")
            ):
                return self.__parse_rows(response)

            job_ref: JsonDict = response.get("jobReference") or {}
            job_id: str | None = job_ref.get("jobId")

            if not job_id:
                raise exc.internal("BigQuery query did not return a job id.")

            await self.__poll_job_done(job_id, deadline=deadline)

            results = await self.job(job_id).get_query_results(
                timeout=_remaining_sec(deadline),
                params={"maxResults": max_results} if max_results else None,
            )

            return self.__parse_rows(results)

        return await _bounded(deadline, lambda: self.__maybe_read_retry(_run))

    # ....................... #

    @exc_interceptor.coroutine("bigquery.run_query_all_pages")  # type: ignore[untyped-decorator]
    async def run_query_all_pages(
        self,
        sql: str,
        params: BaseModel | JsonDict | None = None,
        *,
        maximum_bytes_billed: int | None = None,
        max_rows: int | None = None,
        timeout: timedelta | None = None,
        fetch_batch_size: int = 2000,
        default_dataset: str | None = None,
    ) -> list[JsonDict]:
        if fetch_batch_size < 1:
            raise exc.internal("fetch_batch_size must be >= 1")

        async def _run() -> list[JsonDict]:
            all_rows: list[JsonDict] = []
            page_token: str | None = None

            while True:
                result = await self.run_query(
                    sql,
                    params,
                    maximum_bytes_billed=maximum_bytes_billed,
                    max_results=fetch_batch_size,
                    page_token=page_token,
                    timeout=timeout,
                    default_dataset=default_dataset,
                )
                all_rows.extend(result.rows)

                if max_rows is not None and len(all_rows) >= max_rows:
                    return all_rows[:max_rows]

                page_token = result.page_token
                if not page_token:
                    break

            return all_rows

        deadline = asyncio.get_running_loop().time() + self.__timeout(timeout)

        return await _bounded(deadline, lambda: self.__maybe_read_retry(_run))

    # ....................... #

    async def run_query_streamed(
        self,
        sql: str,
        params: BaseModel | JsonDict | None = None,
        *,
        maximum_bytes_billed: int | None = None,
        max_rows: int | None = None,
        timeout: timedelta | None = None,
        fetch_batch_size: int = 2000,
        default_dataset: str | None = None,
    ) -> AsyncGenerator[Sequence[JsonDict]]:
        """Yield result rows one BigQuery result page at a time.

        Bounded-memory counterpart of :meth:`run_query_all_pages`: each page
        (sized by ``fetch_batch_size``) is yielded to the caller instead of
        accumulated, so peak memory is one page rather than the full table. Each
        underlying page fetch still retries independently via :meth:`run_query`,
        so per-page resilience is preserved.

        *timeout* bounds each page fetch, not the whole stream: the time between pages is
        the caller's own pace, which a stream-wide deadline would count. Unlike
        :meth:`run_query_all_pages`, which holds every page to one deadline.
        """

        if fetch_batch_size < 1:
            raise exc.internal("fetch_batch_size must be >= 1")

        yielded = 0
        page_token: str | None = None

        while True:
            result = await self.run_query(
                sql,
                params,
                maximum_bytes_billed=maximum_bytes_billed,
                max_results=fetch_batch_size,
                page_token=page_token,
                timeout=timeout,
                default_dataset=default_dataset,
            )
            rows = result.rows

            if max_rows is not None and yielded + len(rows) >= max_rows:
                if remaining := rows[: max_rows - yielded]:
                    yield remaining

                return

            yielded += len(rows)

            if rows:
                yield rows

            page_token = result.page_token

            if not page_token:
                break

    # ....................... #

    @exc_interceptor.coroutine("bigquery.insert_rows")  # type: ignore[untyped-decorator]
    async def insert_rows(
        self,
        dataset: str,
        table: str,
        rows: list[JsonDict],
        *,
        insert_id_field: str | None = None,
        timeout: timedelta | None = None,
    ) -> BigQueryInsertResult:
        if not rows:
            return BigQueryInsertResult(accepted=0)

        cfg = self.__require_config()
        batch_size = max(1, cfg.insert_batch_size)
        accepted_total = 0
        rejected_total = 0
        all_errors: list[JsonDict] = []

        if insert_id_field is not None:

            def insert_id_fn(row: JsonDict, *, field: str = insert_id_field) -> str:
                val = row.get(field)
                return (
                    str(val) if val is not None else Table._mk_unique_insert_id(row)  # type: ignore[reportPrivateUsage]
                )

        else:
            insert_id_fn = None  # type: ignore[assignment]

        bq_table = self.table(dataset, table)
        timeout_sec = self.__timeout(timeout)

        for start in range(0, len(rows), batch_size):
            batch = rows[start : start + batch_size]
            response = await bq_table.insert(
                batch,
                timeout=timeout_sec,
                insert_id_fn=insert_id_fn,
            )
            insert_errors: list[JsonDict] = response.get("insertErrors") or []
            accepted = len(batch) - len(insert_errors)
            accepted_total += accepted
            rejected_total += len(insert_errors)

            if insert_errors:
                remaining = _MAX_INSERT_ERRORS - len(all_errors)
                if remaining > 0:
                    all_errors.extend(insert_errors[:remaining])

        if all_errors and accepted_total == 0:
            raise exc.internal(f"BigQuery insert failed: {all_errors!r}")

        return BigQueryInsertResult(
            accepted=accepted_total,
            rejected=rejected_total,
            errors=tuple(all_errors),
        )


# ....................... #


async def _bounded[T](deadline: float, run: Callable[[], Awaitable[T]]) -> T:
    """*run*, cut at *deadline* on the running loop's clock, whatever it is waiting on then."""

    try:
        async with asyncio.timeout_at(deadline):
            return await run()

    except TimeoutError:
        raise exc.internal("BigQuery query timed out.") from None


def _remaining_sec(deadline: float) -> int:
    """Whole seconds left until *deadline* on the running loop's clock, at least one."""

    return max(1, math.ceil(deadline - asyncio.get_running_loop().time()))
