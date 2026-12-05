"""Opt-in flags that relax a guarantee accept only ``True`` or ``False``."""

from typing import Any
from unittest.mock import MagicMock

import pytest

from forze_kits.aggregates.durable_admin.handlers import ListDurableRuns
from forze_kits.aggregates.search.outbox_sync import OutboxSearchSync
from forze_kits.integrations.consumer.commit_stream_runner import CommitStreamGroupConsumer
from forze_kits.integrations.consumer.runner import QueueConsumer
from forze_kits.integrations.portability.export import ArchiveExporter
from forze_kits.integrations.portability.migrate import ArchiveMigrator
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
    ],
)
def test_flag_takes_only_a_bool(
    cls: Any, flag: str, required: dict[str, Any], optional: bool
) -> None:
    assert_flag_takes_only_a_bool(cls, flag, required, optional)
