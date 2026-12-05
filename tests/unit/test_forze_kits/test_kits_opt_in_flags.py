"""Flags that control a guarantee accept only ``True`` or ``False``."""

from typing import Any
from unittest.mock import MagicMock

import pytest

from forze.application.contracts.dlock.specs import DistributedLockSpec
from forze.base.exceptions import CoreException
from forze.base.primitives import StrKeyNamespace
from forze_kits.aggregates.durable_admin.factories import build_durable_admin_registry
from forze_kits.aggregates.durable_admin.handlers import ListDurableRuns
from forze_kits.aggregates.search.outbox_sync import OutboxSearchSync
from forze_kits.domain.stored_file.spec import StoredFileKitSpec
from forze_kits.integrations.consumer.commit_stream_runner import CommitStreamGroupConsumer
from forze_kits.integrations.consumer.runner import QueueConsumer
from forze_kits.integrations.portability.export import ArchiveExporter
from forze_kits.integrations.portability.migrate import ArchiveMigrator
from forze_kits.lifecycle.leadership import LeadershipSpec
from tests.support.opt_in_flags import assert_flag_takes_only_a_bool, flag_case

pytestmark = pytest.mark.unit

# ----------------------- #


@pytest.mark.parametrize(
    ("cls", "flag", "required", "optional"),
    [
        flag_case(ArchiveExporter, "allow_fuzzy"),
        flag_case(ArchiveExporter, "include_identity"),
        flag_case(ArchiveExporter, "acknowledge_plaintext"),
        flag_case(ArchiveMigrator, "allow_fuzzy"),
        flag_case(ArchiveMigrator, "include_identity"),
        flag_case(
            CommitStreamGroupConsumer,
            "bind_tenant_from_headers",
            topics=("t",),
            group="g",
            consumer="c",
            stream_spec=MagicMock(),
            handler=MagicMock(),
            inbox_spec=MagicMock(),
            tx_route="mock",
        ),
        flag_case(
            QueueConsumer,
            "bind_tenant_from_headers",
            queue="q",
            queue_spec=MagicMock(),
            handler=MagicMock(),
            inbox_spec=MagicMock(),
            tx_route="mock",
        ),
        flag_case(ListDurableRuns, "tenant_required", admin=MagicMock(), tenant=MagicMock()),
        flag_case(OutboxSearchSync, "bind_tenant_from_headers"),
        flag_case(StoredFileKitSpec, "presign_downloads", name="files"),
        flag_case(StoredFileKitSpec, "direct_uploads", name="files"),
        flag_case(LeadershipSpec, "verify", lock=DistributedLockSpec(name="leader"), key="leader"),
    ],
)
def test_flag_takes_only_a_bool(
    cls: Any, flag: str, required: dict[str, Any], optional: bool
) -> None:
    assert_flag_takes_only_a_bool(cls, flag, required, optional)


@pytest.mark.parametrize("flag", ["tenant_required", "trust_guards"])
@pytest.mark.parametrize("value", [1, "false", None], ids=repr)
def test_durable_admin_builder_takes_only_bool_flags(flag: str, value: object) -> None:
    flags: dict[str, object] = {"trust_guards": True, flag: value}

    with pytest.raises(
        CoreException, match=f"{flag} must be True or False, not {type(value).__name__}"
    ):
        build_durable_admin_registry(StrKeyNamespace(prefix="durable"), guards=(), **flags)
