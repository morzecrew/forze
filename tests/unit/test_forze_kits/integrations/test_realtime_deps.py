"""The realtime documents deps module names the framework specs its package helper catalogues."""

import pytest

from forze.application.contracts.inventory import SpecPlane, SpecSource
from forze.application.execution import DepsRegistry
from forze.base.exceptions import CoreException
from forze_kits.integrations.realtime import (
    RealtimeDocumentsDepsModule,
    realtime_cursor_spec,
    realtime_document_contributions,
    realtime_mailbox_spec,
)

pytestmark = pytest.mark.unit

# ----------------------- #


def test_framework_specs_matches_the_package_helper() -> None:
    mailbox = realtime_mailbox_spec("chat")
    cursor = realtime_cursor_spec("chat")
    module = RealtimeDocumentsDepsModule(mailbox=mailbox, cursor=cursor)

    assert module.framework_specs().freeze() == (
        realtime_document_contributions(mailbox=mailbox, cursor=cursor).freeze()
    )
    assert sorted(
        (entry.plane, entry.name, entry.source)
        for entry in module.framework_specs().freeze().entries
    ) == [
        (SpecPlane.DOCUMENT, "chat-cursors", SpecSource.FRAMEWORK),
        (SpecPlane.DOCUMENT, "chat-mailbox", SpecSource.FRAMEWORK),
    ]


@pytest.mark.parametrize("half", ["mailbox", "cursor"])
def test_one_wired_collection_contributes_just_that_one(half: str) -> None:
    kwargs = {
        "mailbox": realtime_mailbox_spec("chat") if half == "mailbox" else None,
        "cursor": realtime_cursor_spec("chat") if half == "cursor" else None,
    }
    module = RealtimeDocumentsDepsModule(**kwargs)

    assert module.framework_specs().freeze() == realtime_document_contributions(**kwargs).freeze()


def test_no_wired_collection_is_refused_like_the_helper() -> None:
    with pytest.raises(CoreException) as caught:
        RealtimeDocumentsDepsModule().framework_specs()

    assert caught.value.code == "realtime_document_contributions_empty"


def test_the_frozen_registry_collects_the_module() -> None:
    mailbox = realtime_mailbox_spec("chat")
    module = RealtimeDocumentsDepsModule(mailbox=mailbox)

    frozen = DepsRegistry.from_modules(module).freeze()

    assert frozen.framework_specs == realtime_document_contributions(mailbox=mailbox).freeze()
