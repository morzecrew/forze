"""The kits catalogue the document specs forze ships as the framework's (RFC 0080 row 28).

Forze ships these specs' models, so the application cannot change their tables, and
``forze schema --specs`` prints them. ``KIT`` would not do: a kit registers the application's
own spec as ``KIT``, and that table stays the application's.
"""

import pytest

from forze.application.contracts.inventory import (
    SpecPlane,
    SpecRegistry,
    SpecSource,
)
from forze.application.execution import DepsRegistry, build_runtime
from forze.base.exceptions import CoreException
from forze_kits.aggregates.stored_file import StoredFileDepsModule
from forze_kits.domain.stored_file import StoredFileKitSpec
from forze_kits.integrations.audit import audit_record_spec, audit_spec_contributions
from forze_kits.integrations.progress import (
    ProgressDepsModule,
    job_record_spec,
    progress_outbox_spec,
)
from forze_kits.integrations.realtime import (
    RealtimeDocumentsDepsModule,
    realtime_cursor_spec,
    realtime_document_contributions,
    realtime_mailbox_spec,
)

pytestmark = pytest.mark.unit

# ----------------------- #


def _documents(registry: SpecRegistry) -> list[tuple[str, SpecSource]]:
    return [(entry.name, entry.source) for entry in registry.freeze().of_plane(SpecPlane.DOCUMENT)]


def test_the_audit_collection_is_the_framework_s() -> None:
    assert _documents(audit_spec_contributions(audit_record_spec("trail"))) == [
        ("trail", SpecSource.FRAMEWORK)
    ]


def test_the_realtime_collections_are_the_framework_s() -> None:
    registry = realtime_document_contributions(
        mailbox=realtime_mailbox_spec("chat"), cursor=realtime_cursor_spec("chat")
    )

    assert sorted(_documents(registry)) == [
        ("chat-cursors", SpecSource.FRAMEWORK),
        ("chat-mailbox", SpecSource.FRAMEWORK),
    ]
    assert _documents(realtime_document_contributions(cursor=realtime_cursor_spec())) == [
        ("realtime-cursors", SpecSource.FRAMEWORK)
    ]


def test_a_realtime_contribution_of_nothing_is_refused() -> None:
    with pytest.raises(CoreException) as caught:
        realtime_document_contributions()

    assert caught.value.code == "realtime_document_contributions_empty"


def test_the_stored_file_collection_is_the_framework_s() -> None:
    kit = StoredFileKitSpec(name="files", search=StoredFileKitSpec.default_search("files"))
    registry = kit.document_contributions().freeze()

    # The search spec is the application's to register.
    assert [(entry.plane, entry.name, entry.source) for entry in registry.entries] == [
        (SpecPlane.DOCUMENT, "files", SpecSource.FRAMEWORK)
    ]


@pytest.mark.parametrize("framework_first", [True, False])
def test_the_framework_source_holds_whichever_registration_comes_first(
    framework_first: bool,
) -> None:
    # An application that also registers a spec forze ships keeps it forze's, so its table
    # is printed either way.
    kit = StoredFileKitSpec(name="files")
    own = SpecRegistry().register(kit.document)
    registry = (
        kit.document_contributions().merge(own)
        if framework_first
        else own.merge(kit.document_contributions())
    )

    assert _documents(registry) == [("files", SpecSource.FRAMEWORK)]


def test_the_three_deps_modules_merge_into_the_catalogue() -> None:
    job = job_record_spec("jobs_custom")
    outbox = progress_outbox_spec("progress_custom")
    mailbox = realtime_mailbox_spec("chat")
    cursor = realtime_cursor_spec("chat")
    kit = StoredFileKitSpec(name="files")

    frozen = DepsRegistry.from_modules(
        ProgressDepsModule(spec=job, outbox_spec=outbox),
        RealtimeDocumentsDepsModule(mailbox=mailbox, cursor=cursor),
        StoredFileDepsModule(kit=kit),
    ).freeze()

    assert [
        (entry.plane, entry.name, entry.source) for entry in frozen.framework_specs.entries
    ] == [
        (SpecPlane.DOCUMENT, "chat-cursors", SpecSource.FRAMEWORK),
        (SpecPlane.DOCUMENT, "chat-mailbox", SpecSource.FRAMEWORK),
        (SpecPlane.DOCUMENT, "files", SpecSource.FRAMEWORK),
        (SpecPlane.DOCUMENT, "jobs_custom", SpecSource.FRAMEWORK),
        (SpecPlane.OUTBOX, "progress_custom", SpecSource.FRAMEWORK),
    ]


def test_a_boot_with_the_three_modules_checks_their_bound_tables() -> None:
    from unittest.mock import MagicMock

    from forze.application.contracts.execution import LifecycleStep
    from forze_postgres.execution.deps import PostgresDepsModule
    from forze_postgres.execution.deps.configs import PostgresDocumentConfig
    from forze_postgres.execution.lifecycle import POSTGRES_CLIENT_CAPABILITY
    from forze_postgres.execution.lifecycle.document_schema import (
        FRAMEWORK_DOCUMENT_SCHEMA_STEP,
    )

    job = job_record_spec("jobs_custom")
    mailbox = realtime_mailbox_spec("chat")
    cursor = realtime_cursor_spec("chat")
    kit = StoredFileKitSpec(name="files")
    routes = {
        str(spec.name): PostgresDocumentConfig(
            read=("public", str(spec.name)),
            write=("public", str(spec.name)),
            bookkeeping_strategy="application",
        )
        for spec in (job, mailbox, cursor, kit.document)
    }
    deps = PostgresDepsModule(client=MagicMock(), rw_documents=routes)
    pool = LifecycleStep(id="pool", provides=(POSTGRES_CLIENT_CAPABILITY,))

    runtime = build_runtime(
        (
            deps,
            ProgressDepsModule(spec=job),
            RealtimeDocumentsDepsModule(mailbox=mailbox, cursor=cursor),
            StoredFileDepsModule(kit=kit),
        ),
        lifecycle_steps=[pool],
    )

    assert runtime.lifecycle.graph.steps[FRAMEWORK_DOCUMENT_SCHEMA_STEP].covers == {
        f"postgres_document:{route}" for route in routes
    }
    assert {entry.name for entry in runtime.deps.framework_specs.entries} >= set(routes)
    # The catalogue stays out of the inventory route guard (row 1).
    assert runtime.spec_registry is None
    assert runtime.scope_deps.inventory_guard is None
