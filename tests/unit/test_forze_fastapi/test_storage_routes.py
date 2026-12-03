"""Tests for generated storage routes (forze_fastapi.routes.attach_storage_routes)."""

from __future__ import annotations

import asyncio
import inspect
import io
import tempfile
from collections.abc import Iterator
from typing import Any
from urllib.parse import quote

import pytest

pytest.importorskip("fastapi")

import starlette.datastructures
import starlette.formparsers
from fastapi import APIRouter, Depends, FastAPI, Request, Response, UploadFile
from fastapi.routing import APIRoute
from fastapi.testclient import TestClient

from forze.application.contracts.storage import (
    StorageCommandDepKey,
    StorageSpec,
    StorageUploadSessionDepKey,
)
from forze.application.execution.operations import OperationRegistry, run_operation
from forze.base.exceptions import CoreException, ExceptionKind, exc
from forze_fastapi.exceptions import ERROR_CODE_HEADER, register_exception_handlers
from forze_fastapi.routes import (
    DEFAULT_MAX_UPLOAD_SIZE,
    attach_storage_routes,
    read_upload_capped,
)
from forze_fastapi.routes._attach import _over_router_class
from forze_fastapi.routes.storage import _CappedReceive, _CappedUploadRoute
from forze_kits.aggregates.storage import (
    PresignDownloadRequestDTO,
    PresignedUrlDTO,
    StorageKernelOp,
    build_storage_registry,
)
from forze_mock import MockDepsModule, MockState
from forze_mock.adapters import MockStorageAdapter
from tests.support.execution_context import context_from_modules
from tests.support.logging import reset_forze_stdlib_loggers

# ----------------------- #


@pytest.fixture(autouse=True)
def _reset_logging() -> Iterator[None]:
    yield
    # A test here calls configure_logging; left in force, its level and handlers
    # leak into later tests (a debug record never reaches capture_logs).
    reset_forze_stdlib_loggers("fastapi.access")


_UNSET: Any = object()


def _partial_registry(spec: StorageSpec, ops):
    """A registry holding only *ops* (to exercise capability-aware skip).

    Built from the full kit registry, narrowed to the requested operation keys —
    so the bindings for the omitted ops have no registered operation and are
    skipped (not errored) by the capability-aware attacher.
    """

    full = build_storage_registry(spec)
    ns = spec.default_namespace
    wanted = {ns.key(op) for op in ops}

    handlers = {key: fac for key, fac in full._handlers.items() if key in wanted}
    descriptors = {
        key: desc for key, desc in full.get_descriptors().items() if key in wanted
    }

    return OperationRegistry(handlers=handlers, descriptors=descriptors)


def _build_app(
    style="rest",
    *,
    state: MockState | None = None,
    include=None,
    registry_ops=None,
    max_upload_size: int | None = _UNSET,
    stream: bool = _UNSET,
    max_range_bytes: int = _UNSET,
    exclude_none: bool = _UNSET,
    ctx_dep=None,
    route_class: type[APIRoute] = APIRoute,
) -> FastAPI:
    spec = StorageSpec(name="files")
    state = state or MockState()

    kwargs = {} if max_upload_size is _UNSET else {"max_upload_size": max_upload_size}
    if stream is not _UNSET:
        kwargs["stream"] = stream
    if max_range_bytes is not _UNSET:
        kwargs["max_range_bytes"] = max_range_bytes
    if exclude_none is not _UNSET:
        kwargs["exclude_none"] = exclude_none

    if registry_ops is None:
        registry = build_storage_registry(spec).freeze()
    else:
        registry = _partial_registry(spec, registry_ops).freeze()

    if ctx_dep is None:

        def ctx_dep():
            return context_from_modules(MockDepsModule(state=state))

    router = APIRouter(prefix="/files", route_class=route_class)
    attach_storage_routes(
        router,
        registry=registry,
        ns=spec.default_namespace,
        ctx_dep=ctx_dep,
        style=style,
        include=include,
        **kwargs,
    )

    app = FastAPI()
    app.include_router(router)
    register_exception_handlers(app)

    return app


def _operation_ids(app: FastAPI) -> set[str]:
    return {
        operation["operationId"]
        for methods in app.openapi()["paths"].values()
        for operation in methods.values()
    }


# ....................... #


class TestStorageRoutes:
    def test_object_lifecycle_round_trip(self) -> None:
        client = TestClient(_build_app("rest"))

        uploaded = client.post(
            "/files",
            files={"file": ("hello.txt", b"hello world", "text/plain")},
            data={"description": "greeting", "prefix": "docs"},
        )
        assert uploaded.status_code == 201
        stored = uploaded.json()
        assert stored["filename"] == "hello.txt"
        assert stored["description"] == "greeting"

        listed = client.post("/files/list", json={})
        assert listed.status_code == 200
        assert [hit["key"] for hit in listed.json()["hits"]] == [stored["key"]]

        downloaded = client.get(f"/files/{stored['key']}")
        assert downloaded.status_code == 200
        assert downloaded.content == b"hello world"
        assert "hello.txt" in downloaded.headers["content-disposition"]

        deleted = client.delete(f"/files/{stored['key']}")
        assert deleted.status_code == 204

        assert client.post("/files/list", json={}).json()["hits"] == []

    def test_rpc_object_lifecycle_round_trip(self) -> None:
        client = TestClient(_build_app("rpc"))

        uploaded = client.post(
            "/files/upload",
            files={"file": ("hello.txt", b"hello world", "text/plain")},
        )
        assert uploaded.status_code == 200
        stored = uploaded.json()

        listed = client.post("/files/list", json={})
        assert [hit["key"] for hit in listed.json()["hits"]] == [stored["key"]]

        downloaded = client.get(f"/files/download/{stored['key']}")
        assert downloaded.status_code == 200
        assert downloaded.content == b"hello world"

        deleted = client.delete(f"/files/delete/{stored['key']}")
        assert deleted.status_code == 204

        assert client.post("/files/list", json={}).json()["hits"] == []

    def test_download_filename_is_header_safe(self) -> None:
        client = TestClient(_build_app("rest"))

        stored = client.post(
            "/files",
            files={"file": ('evil"\r\nX-Injected: 1.txt', b"x", "text/plain")},
        ).json()

        downloaded = client.get(f"/files/{stored['key']}")

        assert downloaded.status_code == 200
        assert "X-Injected" not in downloaded.headers
        disposition = downloaded.headers["content-disposition"]
        assert "\r" not in disposition and "\n" not in disposition
        assert disposition.startswith("attachment; filename*=utf-8''")

    def test_keys_may_contain_slashes(self) -> None:
        client = TestClient(_build_app("rest"))

        stored = client.post(
            "/files",
            files={"file": ("a.txt", b"x", "text/plain")},
            data={"prefix": "nested/folder"},
        ).json()
        assert "/" in stored["key"]

        assert client.get(f"/files/{stored['key']}").status_code == 200
        assert client.delete(f"/files/{stored['key']}").status_code == 204

    def test_keys_may_hold_hive_partition_segments(self) -> None:
        client = TestClient(_build_app("rest"))

        stored = client.post(
            "/files",
            files={"file": ("data.parquet", b"btc", "application/octet-stream")},
            data={"prefix": "lake/bars/symbol=BTCUSDT"},
        ).json()
        key = stored["key"]
        assert key.startswith("lake/bars/symbol=BTCUSDT/")

        # Literal and percent-encoded ``=`` name the same object.
        assert client.get(f"/files/{key}").content == b"btc"
        assert client.get(f"/files/{quote(key)}").content == b"btc"
        assert client.delete(f"/files/{quote(key, safe='')}").status_code == 204
        assert client.post("/files/list", json={}).json()["hits"] == []

    def test_rpc_paths_are_operation_named(self) -> None:
        paths = _build_app("rpc").openapi()["paths"]

        assert set(paths) == {
            "/files/upload",
            "/files/list",
            "/files/download/{key}",
            "/files/delete/{key}",
            "/files/presign_upload",
            "/files/begin_upload",
            "/files/presign_part",
            "/files/list_parts",
            "/files/complete_upload",
            "/files/abort_upload",
        }
        assert set(paths["/files/upload"]) == {"post"}
        # HEAD mirrors the GET download resource on the same path.
        assert set(paths["/files/download/{key}"]) == {"get", "head"}
        assert set(paths["/files/delete/{key}"]) == {"delete"}
        assert set(paths["/files/begin_upload"]) == {"post"}
        assert set(paths["/files/presign_upload"]) == {"post"}

    @pytest.mark.parametrize("style", ["rest", "rpc"])
    def test_operation_ids_are_registry_keys_verbatim(self, style: str) -> None:
        # download_stream / download_range have no standalone route — they are consumed internally
        # by the streaming download endpoint — so they carry no route operation_id. head does get
        # its own HTTP HEAD route. presign_download is sensitive, so no generated route serves it.
        internal = {
            StorageKernelOp.DOWNLOAD_STREAM,
            StorageKernelOp.DOWNLOAD_RANGE,
            StorageKernelOp.PRESIGN_DOWNLOAD,
        }
        expected = {
            f"files.{op.value}" for op in StorageKernelOp if op not in internal
        }

        assert _operation_ids(_build_app(style)) == expected

    @pytest.mark.parametrize("style", ["rest", "rpc"])
    def test_the_key_is_described(self, style: str) -> None:
        params = [
            param
            for methods in _build_app(style).openapi()["paths"].values()
            for operation in methods.values()
            for param in operation.get("parameters", [])
        ]

        assert {(p["name"], p["in"], p["description"]) for p in params} == {
            (
                "key",
                "path",
                "The object's key, as the upload or listing returned it; it may contain slashes.",
            )
        }

    def test_include_narrows_to_subset(self) -> None:
        app = _build_app("rest", include={StorageKernelOp.LIST})

        assert _operation_ids(app) == {"files.list"}

    def test_include_of_unknown_operation_raises(self) -> None:
        with pytest.raises(CoreException, match="Unknown operations"):
            _build_app("rest", include={"nope"})

    def test_rest_presign_and_multipart_paths(self) -> None:
        paths = _build_app("rest").openapi()["paths"]

        for path, verb in {
            "/files/presign/upload": "post",
            "/files/uploads": "post",
            "/files/uploads/parts/url": "post",
            "/files/uploads/parts": "post",
            "/files/uploads/complete": "post",
            "/files/uploads/abort": "post",
        }.items():
            assert path in paths, path
            assert verb in paths[path], (path, verb)

    def test_capability_aware_skip_partial_registry(self) -> None:
        # A registry holding only LIST: only its route attaches; the presign /
        # multipart routes are skipped (not registered), not errored.
        app = _build_app("rest", include=None, registry_ops={StorageKernelOp.LIST})

        assert _operation_ids(app) == {"files.list"}


# ....................... #


class TestBufferedDownloadOptOut:
    """The stream=False (fully-buffered) download route still honors Range / conditional / 416."""

    @staticmethod
    def _upload(client: TestClient) -> str:
        return client.post(
            "/files", files={"file": ("b.bin", b"0123456789", "application/octet-stream")}
        ).json()["key"]

    def test_buffered_range_206(self) -> None:
        client = TestClient(_build_app("rest", stream=False))
        key = self._upload(client)
        resp = client.get(f"/files/{key}", headers={"Range": "bytes=2-5"})
        assert resp.status_code == 206
        assert resp.content == b"2345"
        assert resp.headers["content-range"] == "bytes 2-5/10"

    def test_buffered_unsatisfiable_range_416(self) -> None:
        client = TestClient(_build_app("rest", stream=False))
        key = self._upload(client)
        resp = client.get(f"/files/{key}", headers={"Range": "bytes=100-"})
        assert resp.status_code == 416
        assert resp.headers["content-range"] == "bytes */10"

    def test_buffered_conditional_304(self) -> None:
        client = TestClient(_build_app("rest", stream=False))
        key = self._upload(client)
        etag = client.get(f"/files/{key}").headers["etag"]
        resp = client.get(f"/files/{key}", headers={"If-None-Match": etag})
        assert resp.status_code == 304

    def test_buffered_malformed_range_serves_full_body(self) -> None:
        client = TestClient(_build_app("rest", stream=False))
        key = self._upload(client)
        resp = client.get(f"/files/{key}", headers={"Range": "items=0-4"})
        assert resp.status_code == 200
        assert resp.content == b"0123456789"


class TestStorageDownloadRangeAndConditional:
    """Range / conditional support on the generated download route (edge-only)."""

    def _upload(self, client: TestClient) -> dict:
        return client.post(
            "/files",
            files={"file": ("big.bin", b"0123456789", "application/octet-stream")},
        ).json()

    def test_plain_download_is_unchanged_200(self) -> None:
        client = TestClient(_build_app("rest"))
        stored = self._upload(client)

        resp = client.get(f"/files/{stored['key']}")

        assert resp.status_code == 200
        assert resp.content == b"0123456789"
        assert "content-range" not in resp.headers
        # ETag/Accept-Ranges are additive, not a behavior change.
        assert resp.headers["accept-ranges"] == "bytes"
        assert resp.headers["etag"]

    def test_range_request_returns_206_partial(self) -> None:
        client = TestClient(_build_app("rest"))
        stored = self._upload(client)

        resp = client.get(f"/files/{stored['key']}", headers={"Range": "bytes=2-5"})

        assert resp.status_code == 206
        assert resp.content == b"2345"
        assert resp.headers["content-range"] == "bytes 2-5/10"

    def test_open_ended_range(self) -> None:
        client = TestClient(_build_app("rest"))
        stored = self._upload(client)

        resp = client.get(f"/files/{stored['key']}", headers={"Range": "bytes=7-"})

        assert resp.status_code == 206
        assert resp.content == b"789"
        assert resp.headers["content-range"] == "bytes 7-9/10"

    def test_suffix_range(self) -> None:
        client = TestClient(_build_app("rest"))
        stored = self._upload(client)

        resp = client.get(f"/files/{stored['key']}", headers={"Range": "bytes=-3"})

        assert resp.status_code == 206
        assert resp.content == b"789"
        assert resp.headers["content-range"] == "bytes 7-9/10"

    def test_unsatisfiable_range_returns_416(self) -> None:
        client = TestClient(_build_app("rest"))
        stored = self._upload(client)

        resp = client.get(f"/files/{stored['key']}", headers={"Range": "bytes=99-"})

        assert resp.status_code == 416
        assert resp.headers["content-range"] == "bytes */10"

    def test_malformed_range_is_ignored_and_serves_full_body(self) -> None:
        client = TestClient(_build_app("rest"))
        stored = self._upload(client)

        # Digits ``str.isdigit`` accepts but ``int`` refuses.
        for bad in (
            "bytes=abc-5",
            "items=0-3",
            "bytes=0-2,5-7",
            "garbage",
            "bytes=\u00b2-5".encode("latin-1"),
            "bytes=0-\u00b2".encode("latin-1"),
            "bytes=-\u00b2".encode("latin-1"),
        ):
            resp = client.get(f"/files/{stored['key']}", headers={"Range": bad})

            assert resp.status_code == 200, bad
            assert resp.content == b"0123456789"
            assert "content-range" not in resp.headers

    def test_a_position_past_19_digits_still_resolves(self) -> None:
        # Past the interpreter's conversion limit too: larger than any object, not malformed.
        client = TestClient(_build_app("rest"))
        stored = self._upload(client)
        huge = "9" * 5000

        start = client.get(f"/files/{stored['key']}", headers={"Range": f"bytes={huge}-"})
        end = client.get(f"/files/{stored['key']}", headers={"Range": f"bytes=7-{huge}"})
        suffix = client.get(f"/files/{stored['key']}", headers={"Range": f"bytes=-{huge}"})

        assert start.status_code == 416
        assert (end.status_code, end.content) == (206, b"789")
        assert (suffix.status_code, suffix.content) == (206, b"0123456789")

    def test_a_zero_padded_position_keeps_its_value(self) -> None:
        client = TestClient(_build_app("rest"))
        stored = self._upload(client)
        pad = "0" * 30

        start = client.get(f"/files/{stored['key']}", headers={"Range": f"bytes={pad}-1"})
        end = client.get(f"/files/{stored['key']}", headers={"Range": f"bytes=2-{pad}5"})

        assert (start.status_code, start.content) == (206, b"01")
        assert (end.status_code, end.content) == (206, b"2345")

    def test_suffix_range_on_empty_body_returns_416(self) -> None:
        client = TestClient(_build_app("rest"))
        stored = client.post(
            "/files",
            files={"file": ("empty.bin", b"", "application/octet-stream")},
        ).json()

        resp = client.get(f"/files/{stored['key']}", headers={"Range": "bytes=-5"})

        # No bytes to serve: 416 with a valid ``*/0`` header, never ``0--1/0``.
        assert resp.status_code == 416
        assert resp.headers["content-range"] == "bytes */0"

    def test_if_none_match_matching_etag_returns_304(self) -> None:
        client = TestClient(_build_app("rest"))
        stored = self._upload(client)

        full = client.get(f"/files/{stored['key']}")
        etag = full.headers["etag"]

        resp = client.get(f"/files/{stored['key']}", headers={"If-None-Match": etag})

        assert resp.status_code == 304
        assert resp.content == b""
        assert resp.headers["etag"] == etag

    def test_if_none_match_stale_etag_returns_200(self) -> None:
        client = TestClient(_build_app("rest"))
        stored = self._upload(client)

        resp = client.get(
            f"/files/{stored['key']}", headers={"If-None-Match": '"stale"'}
        )

        assert resp.status_code == 200
        assert resp.content == b"0123456789"

    def test_if_none_match_list_with_comma_containing_tag_still_matches(self) -> None:
        # An opaque-tag may contain a comma; a naive split would shred the list
        # and could lose the matching etag. The real etag (a later list element)
        # must still 304, and a weak validator must too.
        client = TestClient(_build_app("rest"))
        stored = self._upload(client)
        etag = client.get(f"/files/{stored['key']}").headers["etag"]

        matched = client.get(
            f"/files/{stored['key']}",
            headers={"If-None-Match": f'"a,b,c", W/{etag}'},
        )
        assert matched.status_code == 304

    def test_if_none_match_star_returns_304(self) -> None:
        client = TestClient(_build_app("rest"))
        stored = self._upload(client)

        resp = client.get(
            f"/files/{stored['key']}", headers={"If-None-Match": "*"}
        )
        assert resp.status_code == 304

    def test_if_none_match_only_comma_tag_non_matching_returns_200(self) -> None:
        client = TestClient(_build_app("rest"))
        stored = self._upload(client)

        resp = client.get(
            f"/files/{stored['key']}", headers={"If-None-Match": '"x,y", "z"'}
        )
        assert resp.status_code == 200
        assert resp.content == b"0123456789"

    def test_if_none_match_weak_prefix_only_strips_leading_w_slash(self) -> None:
        # ``removeprefix("W/")`` strips a single literal ``W/`` (weak validator)
        # but must NOT over-strip a ``WW/`` prefix the way ``lstrip("W/")`` did
        # (that stripped every leading W/'/' char). A ``WW/"etag"`` validator is
        # not the object's strong etag, so it does not 304.
        client = TestClient(_build_app("rest"))
        stored = self._upload(client)

        full = client.get(f"/files/{stored['key']}")
        etag = full.headers["etag"]

        # A genuine weak validator (single W/) over the strong etag still 304s.
        weak = client.get(
            f"/files/{stored['key']}", headers={"If-None-Match": f"W/{etag}"}
        )
        assert weak.status_code == 304

        # Double-W must not be stripped down to the bare etag → no 304.
        double = client.get(
            f"/files/{stored['key']}", headers={"If-None-Match": f"WW/{etag}"}
        )
        assert double.status_code == 200
        assert double.content == b"0123456789"


class TestStorageUploadCap:
    def test_default_cap_is_64_mib(self) -> None:
        assert DEFAULT_MAX_UPLOAD_SIZE == 64 * 1024 * 1024

        parameters = inspect.signature(attach_storage_routes).parameters
        assert parameters["max_upload_size"].default is DEFAULT_MAX_UPLOAD_SIZE

    def test_upload_below_cap_succeeds(self) -> None:
        client = TestClient(_build_app("rest", max_upload_size=1024))

        uploaded = client.post(
            "/files",
            files={"file": ("small.txt", b"hello", "text/plain")},
        )

        assert uploaded.status_code == 201
        assert uploaded.json()["filename"] == "small.txt"

    def test_upload_above_cap_is_rejected_with_standard_payload(self) -> None:
        state = MockState()
        client = TestClient(_build_app("rest", state=state, max_upload_size=10))

        uploaded = client.post(
            "/files",
            files={"file": ("big.bin", b"x" * 1000, "application/octet-stream")},
        )

        assert uploaded.status_code == 422
        assert "maximum allowed size" in uploaded.json()["detail"]
        assert uploaded.headers[ERROR_CODE_HEADER] == "upload_too_large"

        # The operation pipeline (and storage port) was never invoked.
        assert client.post("/files/list", json={}).json()["hits"] == []

    def test_content_length_short_circuits_before_reading(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        client = TestClient(_build_app("rest", max_upload_size=10))

        reads: list[int] = []
        original = starlette.datastructures.UploadFile.read

        async def tracked(self: Any, *args: Any, **kwargs: Any) -> bytes:
            reads.append(1)
            return await original(self, *args, **kwargs)

        monkeypatch.setattr(starlette.datastructures.UploadFile, "read", tracked)

        rejected = client.post(
            "/files",
            files={"file": ("big.bin", b"x" * 1000, "application/octet-stream")},
        )

        assert rejected.status_code == 422
        assert rejected.headers[ERROR_CODE_HEADER] == "upload_too_large"
        assert reads == []

    def test_none_disables_the_cap(self) -> None:
        client = TestClient(_build_app("rest", max_upload_size=None))

        # Larger than the 64 MiB default — only ``None`` lets it through.
        data = b"x" * (DEFAULT_MAX_UPLOAD_SIZE + 1)
        uploaded = client.post(
            "/files",
            files={"file": ("huge.bin", data, "application/octet-stream")},
        )

        assert uploaded.status_code == 201

    def test_streaming_cap_applies_without_content_length(self) -> None:
        # A chunked transfer carries no Content-Length, so only the streamed
        # read loop can enforce the cap.
        app = _build_app("rest", max_upload_size=10)
        client = TestClient(app)

        boundary = "capboundary"
        body = (
            (
                f"--{boundary}\r\n"
                'Content-Disposition: form-data; name="file"; filename="big.bin"\r\n'
                "Content-Type: application/octet-stream\r\n\r\n"
            ).encode()
            + b"x" * 1000
            + f"\r\n--{boundary}--\r\n".encode()
        )

        rejected = client.post(
            "/files",
            content=iter([body]),
            headers={"Content-Type": f"multipart/form-data; boundary={boundary}"},
        )

        assert rejected.status_code == 422
        assert rejected.headers[ERROR_CODE_HEADER] == "upload_too_large"


    def test_a_streamed_body_over_the_cap_is_not_read_to_its_end(self) -> None:
        status, code, delivered, total = _drive_upload(
            _build_app("rest", max_upload_size=1000), declare_length=False
        )

        assert (status, code) == (422, "upload_too_large")
        assert delivered <= 1000 + _CHUNK < total

    def test_a_declared_length_over_the_cap_reads_no_body(self) -> None:
        status, code, delivered, _ = _drive_upload(
            _build_app("rest", max_upload_size=1000), declare_length=True
        )

        assert (status, code) == (422, "upload_too_large")
        assert delivered == 0


    @pytest.mark.parametrize("cap", [1024, None], ids=["capped", "uncapped"])
    def test_the_routers_route_class_still_wraps_an_upload(self, cap: int | None) -> None:
        client = TestClient(_build_app("rest", max_upload_size=cap, route_class=_TaggingRoute))

        uploaded = client.post("/files", files={"file": ("a.txt", b"hello", "text/plain")})

        assert (uploaded.status_code, uploaded.headers.get("x-tagged")) == (201, "1")

    def test_the_cap_runs_outside_the_routers_route_class(self) -> None:
        status, code, delivered, total = _drive_upload(
            _build_app("rest", max_upload_size=1000, route_class=_TaggingRoute),
            declare_length=False,
        )

        assert (status, code) == (422, "upload_too_large")
        assert delivered <= 1000 + _CHUNK < total

    def test_an_aborted_upload_closes_the_parts_it_spooled(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        spooled: list[Any] = []

        class Tracked(tempfile.SpooledTemporaryFile):  # type: ignore[type-arg]
            def __init__(self, *args: Any, **kwargs: Any) -> None:
                super().__init__(*args, **kwargs)
                spooled.append(self)

        monkeypatch.setattr(starlette.formparsers, "SpooledTemporaryFile", Tracked)

        status, code, _, _ = _drive_upload(
            _build_app("rest", max_upload_size=1000), declare_length=False
        )

        assert (status, code) == (422, "upload_too_large")
        assert spooled and all(part.closed for part in spooled)


    def test_a_malformed_body_under_the_cap_keeps_its_own_error(self) -> None:
        client = TestClient(_build_app("rest", max_upload_size=1000))

        refused = client.post(
            "/files",
            content=b"--b\r\nnot a part",
            headers={"Content-Type": "multipart/form-data; boundary=b"},
        )

        assert refused.status_code == 400
        assert refused.headers.get(ERROR_CODE_HEADER) != "upload_too_large"

    async def test_a_disconnect_passes_through_the_capped_receive(self) -> None:
        async def receive() -> dict[str, Any]:
            return {"type": "http.disconnect"}

        capped = _CappedReceive(receive, 10)

        assert (await capped(), capped.passed) == ({"type": "http.disconnect"}, False)

    @pytest.mark.parametrize(
        ("router_class", "expected"),
        [
            pytest.param("plain", "binding", id="plain-router"),
            pytest.param("binding", "binding", id="router-already-capped"),
            pytest.param("tagging", "composed", id="router-with-its-own"),
        ],
    )
    def test_a_binding_route_class_sits_over_the_routers(
        self, router_class: str, expected: str
    ) -> None:
        base = {"plain": APIRoute, "binding": _CappedUploadRoute, "tagging": _TaggingRoute}
        composed = _over_router_class(_CappedUploadRoute, base[router_class])

        if expected == "binding":
            assert composed is _CappedUploadRoute
        else:
            assert composed.__mro__[1:3] == (_CappedUploadRoute, _TaggingRoute)


class _TaggingRoute(APIRoute):
    """A router's own route class: tags every response and reads the body it is handed."""

    def get_route_handler(self) -> Any:
        handler = super().get_route_handler()

        async def tagged(request: Request) -> Response:
            response = await handler(Request(request.scope, request.receive))
            response.headers["x-tagged"] = "1"
            return response

        return tagged


_CHUNK = 100


def _drive_upload(app: FastAPI, *, declare_length: bool) -> tuple[int, str, int, int]:
    """Send a 10 KB multipart upload to ``/files`` in 100-byte messages.

    Returns the status, the error code, the bytes the app pulled and the body's size.
    """

    boundary = "capboundary"
    head = (
        f"--{boundary}\r\n"
        'Content-Disposition: form-data; name="file"; filename="big.bin"\r\n'
        "Content-Type: application/octet-stream\r\n\r\n"
    ).encode()
    chunks = [head, *([b"x" * _CHUNK] * 100), f"\r\n--{boundary}--\r\n".encode()]
    total = sum(map(len, chunks))

    headers = [(b"content-type", f"multipart/form-data; boundary={boundary}".encode())]
    if declare_length:
        headers.append((b"content-length", str(total).encode()))

    pending = list(chunks)
    delivered = 0
    sent: list[dict[str, Any]] = []

    async def receive() -> dict[str, Any]:
        nonlocal delivered
        if not pending:
            return {"type": "http.disconnect"}
        chunk = pending.pop(0)
        delivered += len(chunk)
        return {"type": "http.request", "body": chunk, "more_body": bool(pending)}

    async def send(message: dict[str, Any]) -> None:
        sent.append(message)

    scope = {
        "type": "http",
        "asgi": {"version": "3.0"},
        "http_version": "1.1",
        "method": "POST",
        "scheme": "http",
        "path": "/files",
        "raw_path": b"/files",
        "query_string": b"",
        "root_path": "",
        "headers": headers,
        "client": ("testclient", 1),
        "server": ("testserver", 80),
    }
    asyncio.run(app(scope, receive, send))

    start = sent[0]
    code = dict(start["headers"]).get(ERROR_CODE_HEADER.lower().encode(), b"").decode()

    return start["status"], code, delivered, total


# ....................... #

_MIB = 1024 * 1024


class TestReadUploadCapped:
    """The public reader a hand-written multipart route shares with the generated one."""

    @pytest.mark.parametrize(
        ("size", "cap"),
        [
            (0, 0),
            (0, 10),
            (5, 10),
            (10, 10),
            (2 * _MIB, 2 * _MIB),  # exactly at the cap, on a chunk boundary
            (_MIB + 1, 2 * _MIB),  # crosses a chunk boundary, under the cap
        ],
    )
    async def test_reads_a_file_within_the_cap(self, size: int, cap: int) -> None:
        data = b"x" * size

        assert await read_upload_capped(UploadFile(io.BytesIO(data)), cap) == data

    @pytest.mark.parametrize(
        ("size", "cap"),
        [(1, 0), (11, 10), (_MIB + 1, _MIB), (2 * _MIB + 1, 2 * _MIB), (8 * _MIB, 10)],
    )
    async def test_refuses_one_byte_over_without_reading_the_rest(
        self, size: int, cap: int
    ) -> None:
        upload = UploadFile(io.BytesIO(b"x" * size), size=1)  # the declared size is a lie

        with pytest.raises(CoreException) as ei:
            await read_upload_capped(upload, cap)

        assert (ei.value.kind, ei.value.code) == (ExceptionKind.VALIDATION, "upload_too_large")
        assert ei.value.details == {"max_upload_size": cap}
        assert upload.file.tell() <= cap + _MIB

    async def test_negative_cap_is_refused(self) -> None:
        with pytest.raises(CoreException, match="max_size") as ei:
            await read_upload_capped(UploadFile(io.BytesIO(b"")), -1)

        assert ei.value.kind == ExceptionKind.CONFIGURATION

    def test_negative_route_cap_rejected_at_wiring(self) -> None:
        with pytest.raises(CoreException, match="max_upload_size"):
            _build_app("rest", max_upload_size=-1)

    async def test_none_reads_the_whole_file(self) -> None:
        data = b"x" * (3 * _MIB + 7)

        assert await read_upload_capped(UploadFile(io.BytesIO(data)), None) == data

    def test_hand_written_route_refuses_like_the_generated_one(self) -> None:
        router = APIRouter()

        @router.post("/records/{record_id}/attachments")
        async def attach(record_id: str, file: UploadFile) -> int:
            return len(await read_upload_capped(file, 10))

        app = FastAPI()
        app.include_router(router)
        register_exception_handlers(app)

        files = {"file": ("big.bin", b"x" * 11, "application/octet-stream")}
        hand = TestClient(app).post("/records/r1/attachments", files=files)
        generated = TestClient(_build_app("rest", max_upload_size=10)).post(
            "/files", files=files
        )

        assert hand.status_code == generated.status_code == 422
        assert hand.headers[ERROR_CODE_HEADER] == generated.headers[ERROR_CODE_HEADER]
        assert hand.json() == generated.json()


# ....................... #


class TestStoragePresignRoutes:
    """Presigned-URL endpoints: the url rides the response body, never the log."""

    @pytest.mark.parametrize("style", ["rest", "rpc"])
    def test_presign_download_gets_no_generated_route(self, style: str) -> None:
        # Its result is a bearer credential, so it is sensitive: an app serves it itself.
        paths = _build_app(style).openapi()["paths"]

        assert not [path for path in paths if "presign/download" in path]
        assert "/files/presign_download" not in paths

    def test_including_presign_download_is_refused(self) -> None:
        with pytest.raises(CoreException, match="presign_download"):
            _build_app("rest", include={StorageKernelOp.PRESIGN_DOWNLOAD})

    @staticmethod
    def _presign_download(registry: OperationRegistry) -> Any:
        # The route the docs show in place of the generated one.
        frozen = registry.freeze()

        def ctx_dep():
            return context_from_modules(MockDepsModule(state=MockState()))

        router = APIRouter(prefix="/files")

        @router.post("/presign/download")
        async def presign_download(
            body: PresignDownloadRequestDTO, ctx=Depends(ctx_dep)
        ) -> PresignedUrlDTO:
            return await run_operation(frozen, "files.presign_download", body, ctx)

        app = FastAPI()
        app.include_router(router)
        register_exception_handlers(app)

        return TestClient(app).post(
            "/files/presign/download",
            json={"key": "docs/report.pdf", "expires_in": 300},
        )

    def test_hand_written_presign_download_route(self) -> None:
        resp = self._presign_download(build_storage_registry(StorageSpec(name="files")))

        assert resp.status_code == 200
        assert resp.json()["method"] == "GET"
        assert "docs/report.pdf" in resp.json()["url"]

    def test_hand_written_presign_download_route_runs_the_registry_guard(self) -> None:
        # The guard the docs bind on the operation, not on the route.
        from forze.application.hooks.authn import AuthnRequired

        spec = StorageSpec(name="files")
        registry = (
            build_storage_registry(spec)
            .bind(spec.default_namespace.key(StorageKernelOp.PRESIGN_DOWNLOAD))
            .bind_outer()
            .before(AuthnRequired().to_step())
            .finish(deep=True)
        )

        resp = self._presign_download(registry)

        assert resp.status_code == 401
        assert "url" not in resp.json()

    def test_presign_upload_returns_put_url_and_headers(self) -> None:
        client = TestClient(_build_app("rest"))

        resp = client.post(
            "/files/presign/upload",
            json={
                "key": "docs/new.pdf",
                "expires_in": 300,
                "content_type": "application/pdf",
            },
        )

        assert resp.status_code == 200
        body = resp.json()
        assert body["method"] == "PUT"
        assert body["url"]
        assert body["headers"]["Content-Type"] == "application/pdf"

    def test_presigned_url_is_not_written_to_the_access_log(self) -> None:
        import io
        import json

        from forze.base.logging import configure_logging
        from forze_fastapi.middlewares.logging import LoggingMiddleware

        buf = io.StringIO()
        configure_logging(
            level="info",
            logger_names=["fastapi.access"],
            stream=buf,
            render_mode="json",
        )

        app = _build_app("rest")
        app.add_middleware(LoggingMiddleware)
        client = TestClient(app)

        resp = client.post(
            "/files/presign/upload",
            json={"key": "docs/secret.pdf", "expires_in": 300},
        )

        url = resp.json()["url"]
        assert url

        records = [
            json.loads(line)
            for line in buf.getvalue().strip().split("\n")
            if line.strip().startswith("{")
        ]
        # The access log logged the request (path/status/duration) but never the
        # response body — so the presigned URL appears in no log line.
        assert records, "expected an access-log record"
        assert all(url not in json.dumps(rec) for rec in records)
        # Sanity: the request path was logged (so we know logging ran) — the URL
        # is carried under the ``http`` extra, never the response body.
        assert any("/files/presign/upload" in json.dumps(rec) for rec in records)


# ....................... #


class TestStorageMultipartRoutes:
    """The resumable multipart flow driven over HTTP (parts deposited out-of-band)."""

    def test_multipart_flow_over_http(self) -> None:
        state = MockState()
        client = TestClient(_build_app("rest", state=state))

        # begin -> session handle (201)
        begun = client.post(
            "/files/uploads",
            json={"key": "big/blob.bin", "content_type": "application/octet-stream"},
        )
        assert begun.status_code == 201
        session = begun.json()
        assert session["key"] == "big/blob.bin"
        assert session["upload_id"]

        # request a presigned URL per part
        for n in (1, 2, 3):
            part_url = client.post(
                "/files/uploads/parts/url",
                json={"session": session, "part_number": n, "expires_in": 300},
            )
            assert part_url.status_code == 200
            assert part_url.json()["method"] == "PUT"

        # the client PUTs the part bytes directly to the presigned URLs; here we
        # deposit them out-of-band through the mock seam against the shared state.
        adapter = MockStorageAdapter(state=state, bucket="files")
        from forze.application.contracts.storage import UploadSession

        sess = UploadSession(
            key=session["key"],
            upload_id=session["upload_id"],
            bucket=session.get("bucket"),
            content_type=session.get("content_type"),
        )
        for n, data in {1: b"aaaa", 2: b"bbbb", 3: b"cccc"}.items():
            adapter.deposit_part(sess, n, data)

        # list_parts over HTTP (resume primitive)
        listed = client.post("/files/uploads/parts", json={"session": session})
        assert listed.status_code == 200
        parts = listed.json()["parts"]
        assert [p["part_number"] for p in parts] == [1, 2, 3]

        # complete over HTTP -> 200 ObjectHead
        completed = client.post(
            "/files/uploads/complete",
            json={"session": session, "parts": parts},
        )
        assert completed.status_code == 200
        head = completed.json()
        assert head["size"] == len(b"aaaabbbbcccc")
        assert head["etag"]

        # the assembled object is now downloadable through the byte route
        downloaded = client.get(f"/files/{session['key']}")
        assert downloaded.status_code == 200
        assert downloaded.content == b"aaaabbbbcccc"

    def test_abort_returns_204(self) -> None:
        client = TestClient(_build_app("rest"))

        session = client.post("/files/uploads", json={"key": "big/blob.bin"}).json()

        aborted = client.post("/files/uploads/abort", json={"session": session})
        assert aborted.status_code == 204


# ....................... #


class _RefusingStoragePort:
    """A storage port that refuses presign/multipart like a client-side-encrypting
    adapter does (the app never sees the bytes, so it cannot encrypt them)."""

    async def presign_upload(self, key, *, expires_in, content_type=None):
        raise exc.precondition(
            "Presigned URLs are unavailable when client-side encryption is enabled.",
        )

    async def begin_upload(self, key, *, content_type=None):
        raise exc.configuration(
            "Multipart upload sessions are unavailable when client-side "
            "encryption is enabled.",
        )

    # Unused on the refusing paths, present for protocol completeness.
    async def upload(self, obj):  # pragma: no cover
        raise NotImplementedError

    async def delete(self, key):  # pragma: no cover
        raise NotImplementedError


def _encrypting_ctx_dep():
    """A ctx whose command + uploads ports refuse, mirroring the encrypting route."""

    def _refuse(_ctx, _spec):
        return _RefusingStoragePort()

    base = MockDepsModule(state=MockState())()
    plain = dict(base.plain_deps)
    plain[StorageCommandDepKey] = _refuse
    plain[StorageUploadSessionDepKey] = _refuse

    from forze.application.execution import Deps
    from tests.support.execution_context import context_from_deps

    deps = Deps.plain(plain)

    def _ctx_dep():
        return context_from_deps(deps)

    return _ctx_dep


class TestStorageEncryptingRouteRefusal:
    """A presign/multipart op on a client-side-encrypting route surfaces an error."""

    def test_presign_upload_refused_propagates_error_status(self) -> None:
        client = TestClient(
            _build_app("rest", ctx_dep=_encrypting_ctx_dep()),
            raise_server_exceptions=False,
        )

        resp = client.post(
            "/files/presign/upload",
            json={"key": "docs/x.pdf", "expires_in": 300},
        )

        # exc.precondition maps to 400 — a clean client error, not a crash.
        assert resp.status_code == 400

    def test_begin_upload_refused_propagates_error_status(self) -> None:
        client = TestClient(
            _build_app("rest", ctx_dep=_encrypting_ctx_dep()),
            raise_server_exceptions=False,
        )

        resp = client.post("/files/uploads", json={"key": "big/blob.bin"})

        # exc.configuration maps to the default 500 (a server-side misconfig); the
        # error propagates cleanly through run_operation to a proper status — no
        # leaked stack, standard JSON body.
        assert resp.status_code == 500
        assert resp.json()["detail"] == "Internal server error"


class TestStreamingDownload:
    """The default (stream=True) download route: bounded-memory body, backend Range, conditional."""

    @staticmethod
    def _upload(client: TestClient, data: bytes, filename: str = "blob.bin") -> str:
        return client.post(
            "/files",
            files={"file": (filename, data, "application/octet-stream")},
        ).json()["key"]

    def test_full_download_streams_the_body(self) -> None:
        client = TestClient(_build_app("rest"))
        key = self._upload(client, b"0123456789")

        resp = client.get(f"/files/{key}")

        assert resp.status_code == 200
        assert resp.content == b"0123456789"
        assert resp.headers["accept-ranges"] == "bytes"
        assert resp.headers["content-length"] == "10"
        # Cache validators ride along on the single-op streamed result (no separate head).
        assert "etag" in resp.headers
        assert "last-modified" in resp.headers
        assert "blob.bin" in resp.headers["content-disposition"]

    def test_range_returns_206_backend_partial(self) -> None:
        client = TestClient(_build_app("rest"))
        # A filename distinct from the (UUID) key so the 206 Content-Disposition can't accidentally
        # match by using the raw key basename.
        key = self._upload(client, b"0123456789", filename="report final.pdf")

        resp = client.get(f"/files/{key}", headers={"Range": "bytes=2-5"})

        assert resp.status_code == 206
        assert resp.content == b"2345"  # end inclusive
        assert resp.headers["content-range"] == "bytes 2-5/10"
        # Same filename source as the full download (not the key basename).
        assert "report%20final.pdf" in resp.headers["content-disposition"]
        assert (
            resp.headers["content-disposition"]
            == client.get(f"/files/{key}").headers["content-disposition"]
        )

    def test_unsatisfiable_range_returns_416(self) -> None:
        client = TestClient(_build_app("rest"))
        key = self._upload(client, b"0123456789")

        resp = client.get(f"/files/{key}", headers={"Range": "bytes=100-"})

        assert resp.status_code == 416
        assert resp.headers["content-range"] == "bytes */10"

    def test_conditional_if_none_match_returns_304(self) -> None:
        client = TestClient(_build_app("rest"))
        key = self._upload(client, b"0123456789")

        etag = client.get(f"/files/{key}").headers["etag"]
        resp = client.get(f"/files/{key}", headers={"If-None-Match": etag})

        assert resp.status_code == 304
        assert resp.content == b""

    def test_range_window_is_capped(self) -> None:
        # A window wider than the cap is served truncated (a valid partial the client re-requests).
        client = TestClient(_build_app("rest", max_range_bytes=4))
        key = self._upload(client, b"0123456789")

        resp = client.get(f"/files/{key}", headers={"Range": "bytes=0-9"})

        assert resp.status_code == 206
        assert resp.content == b"0123"  # capped to 4 bytes
        assert resp.headers["content-range"] == "bytes 0-3/10"

    def test_min_cap_does_not_reverse_a_single_byte_range(self) -> None:
        # A cap of 1 must still serve a valid 1-byte partial (no start>end reversal).
        client = TestClient(_build_app("rest", max_range_bytes=1))
        key = self._upload(client, b"0123456789")

        resp = client.get(f"/files/{key}", headers={"Range": "bytes=5-5"})

        assert resp.status_code == 206
        assert resp.content == b"5"
        assert resp.headers["content-range"] == "bytes 5-5/10"

    @pytest.mark.parametrize("bad", [0, -1])
    def test_non_positive_range_cap_rejected_at_wiring(self, bad: int) -> None:
        # A cap < 1 would reverse the window; reject it at attach time, not per request.
        with pytest.raises(CoreException, match="max_range_bytes"):
            _build_app("rest", max_range_bytes=bad)

    def test_malformed_range_serves_full_body(self) -> None:
        client = TestClient(_build_app("rest"))
        key = self._upload(client, b"0123456789")

        resp = client.get(f"/files/{key}", headers={"Range": "items=0-4"})

        assert resp.status_code == 200
        assert resp.content == b"0123456789"

    def test_buffered_opt_out_still_serves_the_body(self) -> None:
        # stream=False keeps the fully-buffered download route.
        client = TestClient(_build_app("rest", stream=False))
        key = self._upload(client, b"0123456789")

        resp = client.get(f"/files/{key}")

        assert resp.status_code == 200
        assert resp.content == b"0123456789"

    def test_head_returns_metadata_headers_no_body(self) -> None:
        client = TestClient(_build_app("rest"))
        key = self._upload(client, b"0123456789")

        resp = client.head(f"/files/{key}")

        assert resp.status_code == 200
        assert resp.content == b""
        assert resp.headers["content-length"] == "10"
        assert resp.headers["accept-ranges"] == "bytes"
        assert "etag" in resp.headers


class TestExcludeNoneResponses:
    """Generated JSON responses drop null fields by default (smaller wire), opt-out keeps them."""

    def test_null_fields_dropped_by_default(self) -> None:
        client = TestClient(_build_app("rest"))

        # Upload with no description → StoredObjectDTO.description / tags are None.
        body = client.post(
            "/files", files={"file": ("a.txt", b"x", "text/plain")}
        ).json()

        assert "description" not in body
        assert "tags" not in body
        assert body["filename"] == "a.txt"  # non-null fields still present

    def test_exclude_none_false_keeps_explicit_nulls(self) -> None:
        client = TestClient(_build_app("rest", exclude_none=False))

        body = client.post(
            "/files", files={"file": ("a.txt", b"x", "text/plain")}
        ).json()

        assert body["description"] is None
        assert "tags" in body


class TestConditionalAndHelpers:
    """Cover the conditional (If-Modified-Since) path and the streaming header helpers directly."""

    @staticmethod
    def _upload(client: TestClient, data: bytes = b"0123456789") -> str:
        return client.post(
            "/files", files={"file": ("blob.bin", data, "application/octet-stream")}
        ).json()["key"]

    def test_if_modified_since_304_when_not_modified(self) -> None:
        client = TestClient(_build_app("rest"))
        key = self._upload(client)
        last_modified = client.get(f"/files/{key}").headers["last-modified"]

        resp = client.get(f"/files/{key}", headers={"If-Modified-Since": last_modified})

        assert resp.status_code == 304

    def test_if_modified_since_serves_body_when_modified(self) -> None:
        client = TestClient(_build_app("rest"))
        key = self._upload(client)

        resp = client.get(
            f"/files/{key}",
            headers={"If-Modified-Since": "Mon, 01 Jan 1990 00:00:00 GMT"},
        )

        assert resp.status_code == 200
        assert resp.content == b"0123456789"

    def test_malformed_if_modified_since_serves_body(self) -> None:
        client = TestClient(_build_app("rest"))
        key = self._upload(client)

        resp = client.get(f"/files/{key}", headers={"If-Modified-Since": "not a date"})

        assert resp.status_code == 200

    def test_streaming_falls_back_to_buffered_when_ops_absent(self) -> None:
        # An older registry without head/download_stream/download_range keeps the buffered route.
        app = _build_app("rest", registry_ops=[StorageKernelOp.UPLOAD, StorageKernelOp.DOWNLOAD])
        client = TestClient(app)
        key = self._upload(client)

        resp = client.get(f"/files/{key}")

        assert resp.status_code == 200
        assert resp.content == b"0123456789"


class TestStreamingHeaderHelpers:
    """Direct coverage of the header helpers for the branches the mock can't produce."""

    @staticmethod
    async def _chunks():
        yield b"payload"

    def test_streamed_download_response_encrypted_omits_length_and_validators(self) -> None:
        from forze.application.contracts.storage import StreamedDownload
        from forze_fastapi.routes import storage as mod

        streamed = StreamedDownload(
            content_type="application/octet-stream",
            filename="f.bin",
            chunks=self._chunks(),
            size=None,  # encrypted → unknown plaintext size
            etag="",  # backend surfaced none
            last_modified=None,
        )

        resp = mod.streamed_download_response(streamed)

        lower = {k.lower() for k in resp.headers}
        assert "content-length" not in lower
        assert "etag" not in lower
        assert "last-modified" not in lower
        assert resp.headers["content-disposition"]

    @pytest.mark.parametrize(
        ("filename", "disposition"),
        [
            # RFC 5987 attr-char excludes "/": it must be encoded along with the rest.
            ("q3/rëport final.txt", "attachment; filename*=utf-8''q3%2Fr%C3%ABport%20final.txt"),
            ("a/b.txt", "attachment; filename*=utf-8''a%2Fb.txt"),
            ("r&d_v1.2~#!.txt", 'attachment; filename="r&d_v1.2~#!.txt"'),
        ],
        ids=["slash-non-ascii-space", "slash-only", "attr-chars-stay-plain"],
    )
    def test_content_disposition_encodes_outside_attr_char(
        self, filename: str, disposition: str
    ) -> None:
        from forze.application.contracts.storage import StreamedDownload
        from forze_fastapi.routes import storage as mod

        streamed = StreamedDownload(
            content_type="text/plain",
            filename=filename,
            chunks=self._chunks(),
            size=None,
            etag="",
            last_modified=None,
        )

        assert mod.streamed_download_response(streamed).headers["content-disposition"] == (
            disposition
        )

    async def test_head_endpoint_omits_absent_validators(self) -> None:
        from forze_fastapi.routes import storage as mod
        from forze_kits.aggregates.storage import ObjectHeadDTO

        async def runner(_key: str) -> ObjectHeadDTO:
            return ObjectHeadDTO(
                content_type="text/plain", size=5, etag="", last_modified=None
            )

        endpoint = mod._head_endpoint(runner, None, "op")  # pyright: ignore[reportPrivateUsage]
        resp = await endpoint("k")

        assert resp.status_code == 200
        assert resp.headers["content-length"] == "5"
        lower = {k.lower() for k in resp.headers}
        assert "etag" not in lower and "last-modified" not in lower

    async def test_range_response_falls_back_on_whole_payload_encrypted(self) -> None:
        from forze.application.contracts.storage import (
            RANGE_WHOLE_PAYLOAD_UNSUPPORTED_CODE,
        )
        from forze.base.exceptions import exc
        from forze_fastapi.routes import storage as mod

        async def reader(_start: int, _end: int) -> object:
            raise exc.precondition(
                "cannot slice", code=RANGE_WHOLE_PAYLOAD_UNSUPPORTED_CODE
            )

        out = await mod._range_response(  # pyright: ignore[reportPrivateUsage]
            range_header="bytes=0-10",
            base_headers={},
            read_range=reader,
            fallback_filename="k",
            max_range_bytes=16 * 1024 * 1024,
        )

        assert out is None  # → caller streams the full body instead

    async def test_range_response_reraises_other_core_exception(self) -> None:
        from forze.base.exceptions import CoreException, exc
        from forze_fastapi.routes import storage as mod

        async def reader(_start: int, _end: int) -> object:
            raise exc.internal("boom")

        with pytest.raises(CoreException):
            await mod._range_response(  # pyright: ignore[reportPrivateUsage]
                range_header="bytes=0-10",
                base_headers={},
                read_range=reader,
                fallback_filename="k",
                max_range_bytes=16 * 1024 * 1024,
            )


class TestIfNoneMatchWildcard:
    """``If-None-Match: *`` matches any current representation (RFC 9110 §13.1.2)."""

    @staticmethod
    def _request(**headers: str) -> Any:
        from starlette.requests import Request

        raw = [(k.replace("_", "-").encode(), v.encode()) for k, v in headers.items()]
        return Request({"type": "http", "method": "GET", "path": "/", "headers": raw})

    async def test_a_wildcard_answers_304_for_an_object_without_an_etag(self) -> None:
        from forze_fastapi.routes import storage as mod
        from forze_kits.aggregates.storage import ObjectHeadDTO

        async def head(_key: str) -> ObjectHeadDTO:
            return ObjectHeadDTO(size=5, content_type="text/plain", etag="")

        async def unreachable(_args: object) -> object:
            raise AssertionError("a 304 needs no body")

        endpoint = mod._streaming_download_endpoint(  # pyright: ignore[reportPrivateUsage]
            head_runner=head,
            stream_runner=unreachable,
            range_runner=unreachable,
            max_range_bytes=16,
        )

        resp = await endpoint("k", self._request(if_none_match="*"))

        assert resp.status_code == 304

    async def test_the_shared_helper_answers_304_without_an_etag(self) -> None:
        from forze_fastapi.routes import storage as mod

        async def reader(_start: int, _end: int) -> object:
            raise AssertionError("a 304 reads nothing")

        resp = await mod._validated_response(  # pyright: ignore[reportPrivateUsage]
            self._request(if_none_match="*"),
            etag="",
            last_modified=None,
            read_range=reader,  # type: ignore[arg-type]
            fallback_filename="k",
            max_range_bytes=16,
        )

        assert resp is not None
        assert resp.status_code == 304

    def test_a_wildcard_answers_304_on_the_streaming_route(self) -> None:
        client = TestClient(_build_app("rest"))
        key = client.post(
            "/files", files={"file": ("blob.bin", b"0123456789", "application/octet-stream")}
        ).json()["key"]

        resp = client.get(f"/files/{key}", headers={"If-None-Match": "*"})

        assert resp.status_code == 304
