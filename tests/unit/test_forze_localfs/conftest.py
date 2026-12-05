"""Shared fixtures: a client over a fresh root, and storage ports wired through the module."""

from __future__ import annotations

from pathlib import Path
from typing import Any

import pytest

from forze.application.contracts.storage import StorageSpec
from forze.testing import context_from_deps
from forze_localfs import LocalFsClient, LocalFsDepsModule, LocalFsStorageConfig

# ----------------------- #


def ports(client: LocalFsClient, bucket: str) -> tuple[Any, Any]:
    """``(query, command)`` over *bucket*, wired the way an application wires them."""

    ctx = context_from_deps(
        LocalFsDepsModule(client=client, storages={bucket: LocalFsStorageConfig(bucket=bucket)})()
    )
    spec = StorageSpec(name=bucket)

    return ctx.storage.query(spec), ctx.storage.command(spec)


@pytest.fixture
def root(tmp_path: Path) -> Path:
    path = tmp_path / "store"
    path.mkdir()

    return path


@pytest.fixture
def client(root: Path) -> LocalFsClient:
    return LocalFsClient(root=root)
