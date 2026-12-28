"""Which cluster a DirectCallConfig task is sent to, by default and when the caller picks one."""

import asyncio
from types import SimpleNamespace

import pytest

from blockx import (
    DirectCallConfig,
    NormalTableWriteHandler,
    ReturnValueHandler,
    TaskBuilder,
    TimeTableWriteHandler,
)
from blockx import _task

HANDLERS = [
    ReturnValueHandler(),
    NormalTableWriteHandler(target="demo.rows"),
    TimeTableWriteHandler(target="demo.px"),
]


@pytest.fixture
def sent_to(monkeypatch):
    """Clusters the client was asked for, in order; nothing leaves the process."""
    clusters = []
    response = SimpleNamespace(result=SimpleNamespace(success=True, execute_result=None))

    def submit_and_wait(dto, **kwargs):
        clusters.append(kwargs["cluster"])
        return response

    async def submit_and_wait_async(dto, **kwargs):
        clusters.append(kwargs["cluster"])
        return response

    monkeypatch.setattr(_task, "_client", SimpleNamespace(
        submit_and_wait=submit_and_wait, submit_and_wait_async=submit_and_wait_async))
    return clusters


def _task_with(handler):
    return TaskBuilder.build(DirectCallConfig(func_id="demo.f", args_list=[[1]]), handler)


@pytest.mark.parametrize("handler", HANDLERS)
def test_defaults_to_block_whatever_the_handler(sent_to, handler):
    """Live table writers rely on this default, so it must not follow the handler."""
    _task_with(handler).submit()
    asyncio.run(_task_with(handler).submit_async())
    assert sent_to == ["block", "block"]


@pytest.mark.parametrize("handler", HANDLERS[1:])
def test_a_table_write_can_be_sent_to_bundle(sent_to, handler):
    _task_with(handler).submit(cluster="bundle")
    asyncio.run(_task_with(handler).submit_async(cluster="bundle"))
    assert sent_to == ["bundle", "bundle"]


@pytest.mark.parametrize("documented", [
    DirectCallConfig, _task.Task.submit, _task.Task.submit_async,
])
def test_the_docstrings_tell_batch_jobs_to_pick_bundle(documented):
    """Editors and coding assistants read these, and nothing at run time points it out."""
    text = " ".join(documented.__doc__.split())
    assert "scheduled or full-table job" in text.lower()
    assert "bundle" in text
