"""End-to-end lake / lakehouse reads through the DuckDB lifecycle hook.

* Parquet on S3 (RustFS) with credentials resolved from the secrets backend via a
  :class:`~forze.application.contracts.secrets.SecretRef` — the adapter-preferred path.
* Hive-partitioned Parquet written through the ``forze_s3`` storage port, read back with
  ``hive_partitioning`` and partition pruning.
* Delta Lake table read from a local directory — the lakehouse path (gated on ``deltalake``).

Both drive a real DuckDB engine with ``httpfs`` / ``delta`` auto-loaded from the typed
sources and credentials, so the extension-derivation wiring is exercised, not faked.
"""

from __future__ import annotations

import json
from collections.abc import AsyncIterator
from pathlib import Path
from typing import Any, cast
from uuid import uuid4

import duckdb
import pytest
from pydantic import SecretStr

from forze.application.contracts.secrets import SecretRef, SecretsDepKey
from forze.application.contracts.storage import StorageSpec
from forze.application.execution import ExecutionContext
from forze.testing import context_from_deps
from forze_duckdb import (
    DeltaSource,
    DuckDbClient,
    IcebergSource,
    ParquetSource,
    S3Credentials,
    S3SecretPayload,
)
from forze_duckdb.execution.deps import DuckDbClientDepKey
from forze_duckdb.execution.lifecycle.pool import DuckDbStartupHook
from forze_kits.adapters.secrets import MappingSecrets
from forze_s3.execution.deps import S3DepsModule, S3StorageConfig
from forze_s3.kernel.client import S3Client, S3Config
from tests.integration.test_forze_duckdb.conftest import (
    S3_ACCESS_KEY,
    S3_SECRET_KEY,
)

# ----------------------- #


class _FakeDeps:
    def __init__(self, mapping: dict[Any, Any]) -> None:
        self._mapping = mapping

    def provide(self, key: Any) -> Any:
        return self._mapping[key]

    def exists(self, key: Any) -> bool:
        return key in self._mapping


class _FakeCtx:
    def __init__(self, mapping: dict[Any, Any]) -> None:
        self.deps = _FakeDeps(mapping)


def _ctx(mapping: dict[Any, Any]) -> ExecutionContext:
    return cast(ExecutionContext, _FakeCtx(mapping))


def _write_events_parquet(path: Path) -> None:
    duckdb.connect().execute(
        "COPY (SELECT * FROM (VALUES ('a', 10), ('b', 20), ('c', 30), ('d', 40)) "
        f"t(day, total)) TO '{path}' (FORMAT parquet)"
    )


# ----------------------- #


async def test_parquet_on_s3_via_secret_ref(
    s3_container: tuple[Any, str],
    tmp_path: Path,
) -> None:
    container, endpoint = s3_container
    bucket = f"forze-duckdb-{uuid4().hex[:12]}"

    client = container.get_client()
    client.make_bucket(bucket)

    local = tmp_path / "events.parquet"
    _write_events_parquet(local)
    client.fput_object(bucket, "events.parquet", str(local))

    secrets = MappingSecrets(
        data={
            "lake/s3": json.dumps(
                {
                    "access_key_id": S3_ACCESS_KEY,
                    "secret_access_key": S3_SECRET_KEY,
                    "endpoint": endpoint,
                    "url_style": "path",
                    "use_ssl": False,
                }
            ),
        },
    )
    cred = S3Credentials(name="lake", secret_ref=SecretRef(path="lake/s3"))

    client = DuckDbClient()
    hook = DuckDbStartupHook(
        database=":memory:",
        extensions=(),  # httpfs is auto-derived from the S3 source + credential
        object_stores=(cred,),
        sources={"events": ParquetSource(f"s3://{bucket}/events.parquet")},
    )

    try:
        await hook(_ctx({DuckDbClientDepKey: client, SecretsDepKey: secrets}))
        result = await client.run_query(
            "SELECT day, total FROM events WHERE total >= 20 ORDER BY day"
        )
        assert [(r["day"], r["total"]) for r in result.rows] == [
            ("b", 20),
            ("c", 30),
            ("d", 40),
        ]

    finally:
        await client.close()


# ....................... #


async def _one_chunk(data: bytes) -> AsyncIterator[bytes]:
    yield data


async def test_hive_partitions_written_through_the_storage_port(
    s3_container: tuple[Any, str],
    tmp_path: Path,
) -> None:
    """A lake ``ctx.storage`` writes is the lake ``hive_partitioning`` reads and prunes."""

    container, endpoint = s3_container
    bucket = f"forze-duckdb-{uuid4().hex[:12]}"
    container.get_client().make_bucket(bucket)

    s3 = S3Client()
    await s3.initialize(
        endpoint=f"http://{endpoint}",
        access_key_id=S3_ACCESS_KEY,
        secret_access_key=S3_SECRET_KEY,
        config=S3Config(s3={"addressing_style": "path"}),
    )
    ctx = context_from_deps(
        S3DepsModule(client=s3, storages={"lake": S3StorageConfig(bucket=bucket)})()
    )
    storage = ctx.storage.command(StorageSpec(name="lake"))

    local = tmp_path / "btc.parquet"
    _write_events_parquet(local)

    try:
        await storage.overwrite_stream(
            "bars/symbol=BTCUSDT/data.parquet",
            _one_chunk(local.read_bytes()),
            content_type="application/octet-stream",
        )
        # Not Parquet: the query below fails unless the filter prunes this partition unread.
        await storage.overwrite_stream(
            "bars/symbol=ETHUSDT/data.parquet",
            _one_chunk(b"not parquet"),
            content_type="application/octet-stream",
        )

    finally:
        await s3.close()

    cred = S3Credentials(
        name="lake",
        inline=S3SecretPayload(
            access_key_id=S3_ACCESS_KEY,
            secret_access_key=SecretStr(S3_SECRET_KEY),
            endpoint=endpoint,
            url_style="path",
            use_ssl=False,
        ),
    )
    client = DuckDbClient()
    hook = DuckDbStartupHook(
        database=":memory:",
        object_stores=(cred,),
        sources={
            "bars": ParquetSource(f"s3://{bucket}/bars/*/*.parquet", hive_partitioning=True),
        },
    )

    try:
        await hook(_ctx({DuckDbClientDepKey: client}))
        result = await client.run_query(
            "SELECT symbol, day, total FROM bars WHERE symbol = 'BTCUSDT' AND total >= 30 "
            "ORDER BY day"
        )
        assert [(r["symbol"], r["day"], r["total"]) for r in result.rows] == [
            ("BTCUSDT", "c", 30),
            ("BTCUSDT", "d", 40),
        ]

    finally:
        await client.close()


# ....................... #


async def test_local_delta_table_read(tmp_path: Path) -> None:
    deltalake = pytest.importorskip("deltalake")
    pa = pytest.importorskip("pyarrow")

    table_dir = tmp_path / "events_delta"
    deltalake.write_deltalake(
        str(table_dir),
        pa.table({"day": ["a", "b", "c"], "total": [10, 20, 30]}),
    )

    client = DuckDbClient()
    hook = DuckDbStartupHook(
        database=":memory:",
        extensions=(),  # delta is auto-derived from DeltaSource
        sources={"events": DeltaSource(str(table_dir))},
    )

    try:
        await hook(_ctx({DuckDbClientDepKey: client}))
        result = await client.run_query("SELECT day, total FROM events ORDER BY day")
        assert [(r["day"], r["total"]) for r in result.rows] == [
            ("a", 10),
            ("b", 20),
            ("c", 30),
        ]

    finally:
        await client.close()


# ....................... #


async def test_local_iceberg_table_read(tmp_path: Path) -> None:
    pytest.importorskip("pyiceberg")
    pa = pytest.importorskip("pyarrow")
    from pyiceberg.catalog.sql import SqlCatalog

    warehouse = tmp_path / "warehouse"
    warehouse.mkdir()
    catalog = SqlCatalog(
        "default",
        uri=f"sqlite:///{tmp_path}/catalog.db",
        warehouse=f"file://{warehouse}",
    )
    catalog.create_namespace("ns")
    data = pa.table({"day": ["a", "b", "c"], "total": pa.array([10, 20, 30], type=pa.int64())})
    table = catalog.create_table("ns.events", schema=data.schema)
    table.append(data)

    # DuckDB's iceberg extension reads a pyiceberg-written table when pointed at the
    # current metadata.json with allow_moved_paths disabled (the stored manifest paths
    # are already absolute; allow_moved_paths re-roots them and breaks resolution).
    metadata_path = table.metadata_location.removeprefix("file://")

    client = DuckDbClient()
    hook = DuckDbStartupHook(
        database=":memory:",
        extensions=(),  # iceberg is auto-derived from IcebergSource
        sources={"events": IcebergSource(metadata_path, allow_moved_paths=False)},
    )

    try:
        await hook(_ctx({DuckDbClientDepKey: client}))
        result = await client.run_query("SELECT day, total FROM events ORDER BY day")
        assert [(r["day"], r["total"]) for r in result.rows] == [
            ("a", 10),
            ("b", 20),
            ("c", 30),
        ]

    finally:
        await client.close()
        # Dispose the catalog's SQLAlchemy engine; its pooled sqlite connections
        # otherwise leak and surface as ResourceWarnings in unrelated tests.
        catalog.close()
