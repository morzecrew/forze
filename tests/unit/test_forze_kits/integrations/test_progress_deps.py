"""The progress deps module names the framework specs its package helper catalogues."""

import pytest

from forze.application.contracts.inventory import SpecPlane, SpecSource
from forze.application.execution import DepsRegistry
from forze.base.exceptions import CoreException
from forze_kits.integrations.progress import (
    ProgressDepsModule,
    job_record_spec,
    progress_outbox_spec,
    progress_spec_contributions,
)

pytestmark = pytest.mark.unit

# ----------------------- #


def test_framework_specs_matches_the_package_helper() -> None:
    spec = job_record_spec("jobs_custom")
    outbox_spec = progress_outbox_spec("progress_custom")
    module = ProgressDepsModule(spec=spec, outbox_spec=outbox_spec)

    assert module.framework_specs().freeze() == (
        progress_spec_contributions(spec=spec, outbox_spec=outbox_spec).freeze()
    )
    assert [
        (entry.plane, entry.name, entry.source)
        for entry in module.framework_specs().freeze().entries
    ] == [
        (SpecPlane.DOCUMENT, "jobs_custom", SpecSource.FRAMEWORK),
        (SpecPlane.OUTBOX, "progress_custom", SpecSource.FRAMEWORK),
    ]


@pytest.mark.parametrize("half", ["spec", "outbox_spec"])
def test_one_wired_half_contributes_just_that_half(half: str) -> None:
    kwargs = {
        "spec": job_record_spec("jobs_custom") if half == "spec" else None,
        "outbox_spec": progress_outbox_spec("progress_custom") if half == "outbox_spec" else None,
    }
    module = ProgressDepsModule(**kwargs)

    assert module.framework_specs().freeze() == progress_spec_contributions(**kwargs).freeze()


def test_no_wired_half_is_refused_like_the_helper() -> None:
    with pytest.raises(CoreException) as caught:
        ProgressDepsModule().framework_specs()

    assert caught.value.code == "progress_spec_contributions_empty"


def test_the_frozen_registry_collects_the_module() -> None:
    spec = job_record_spec("jobs_custom")
    module = ProgressDepsModule(spec=spec)

    frozen = DepsRegistry.from_modules(module).freeze()

    assert frozen.framework_specs == progress_spec_contributions(spec=spec).freeze()
