"""block 粒度并发回填 runner —— Pipeline.update 的 catch-up 用（见 docs/pipeline-plan.md §3）。

与 _backfill.py（bundle 粒度、读 trigger 表的 S3 副本）平行，但这里：
  - 每个高度提交一个 `BlockTableCallConfig` task，源数据由 worker 在该高度**在线读**
    blockdb（慢，但不依赖 S3 副本，用来"续尾巴 / 没人回填时自己从 0 跑"）；
  - 并发默认 1 = **串行**（写死；10 → 4 → 1 一路压低：逐块路径并发高了会出问题）、
    单块失败重试 `retry` 次；成批提交和 bundle 回填共用一个协程引擎（_async_engine），
    但这里默认并发 1，所以实际就是一块跑完再跑下一块；
  - **fail-fast**：某块重试后仍失败 → 停止、抛 `BlockBackfillError`（update 不跳过、报错停）。

调用方（update）按 BATCH（默认 300）分小批喂进来，所以一次 run_blocks 处理的是一个有界
小批；本 runner 不再自己分片。
"""

import asyncio
from contextlib import closing

from blockx._async_engine import map_submit
from blockx._backfill import _written_rows
from blockx._call_config import BlockTableCallConfig
from blockx._task import TaskBuilder

DEFAULT_BLOCK_CONCURRENCY = 1
DEFAULT_BLOCK_RETRY = 3


class BlockBackfillError(RuntimeError):
    """某个高度的 block task 重试后仍失败（update 语义：不跳过，直接停）。"""

    def __init__(self, height, code, message):
        self.height = height
        self.code = code
        self.message = message
        super().__init__(
            f"block {height} 回填失败（重试后仍失败）: {code} {message}")


def _build_task(triple, trigger_sources, make_handler):
    """每次尝试都重建 Task（拿新 task_id），避免重试复用同一 id。

    集群由 Task.submit* 按 config 类型自动判定（BlockTableCallConfig → block 集群）。
    """
    config = BlockTableCallConfig(block=triple, triggerSources=trigger_sources)
    return TaskBuilder.build(call_config=config, handler=make_handler(triple))


def _judge(result):
    """task 结果 → (ok, code, msg, written)。"""
    if bool(result.task_result.success):
        return (True, None, "", _written_rows(result))
    code = getattr(result.task_result, "failure_code", "") or "UNKNOWN"
    msg = (getattr(result.task_result, "failure_message", "")
           or getattr(result.task_result, "message", "")
           or "")
    return (False, code, msg, 0)


# 同步版给实时逐块用（run_one_block），异步版给成批的 run_blocks 用。两份只差 await：
# 实时那条是 update 的主干、一次只跑一块，没有并发可言，就别把它也搬到事件循环上去了。
def _run_one_block(triple, trigger_sources, make_handler, retry, timeout):
    """提交单个高度的 block task，失败重试至多 retry 次。返回 (height, ok, code, msg, written)。"""
    height = triple.get("height")
    last_code, last_msg = "UNKNOWN", ""
    for _ in range(retry + 1):
        try:
            task = _build_task(triple, trigger_sources, make_handler)
            ok, code, msg, written = _judge(task.submit(timeout=timeout))
            if ok:
                return (height, True, None, "", written)
            last_code, last_msg = code, msg
        except Exception as e:  # noqa: BLE001 —— 任意异常都计入失败，继续重试
            last_code = f"EXC:{type(e).__name__}"
            last_msg = str(e)
    return (height, False, last_code, last_msg, 0)


async def _run_one_block_async(triple, trigger_sources, make_handler, retry, timeout, gate):
    """_run_one_block 的异步版（成批提交走这条，一块一个协程）。"""
    height = triple.get("height")
    last_code, last_msg = "UNKNOWN", ""
    for _ in range(retry + 1):
        try:
            task = _build_task(triple, trigger_sources, make_handler)
            ok, code, msg, written = _judge(
                await task.submit_async(timeout=timeout, gate=gate))
            if ok:
                return (height, True, None, "", written)
            last_code, last_msg = code, msg
        except asyncio.CancelledError:   # 整段中止时别当成"这块失败了"去重试
            raise
        except Exception as e:  # noqa: BLE001 —— 任意异常都计入失败，继续重试
            last_code = f"EXC:{type(e).__name__}"
            last_msg = str(e)
    return (height, False, last_code, last_msg, 0)


def run_blocks(triples, trigger_sources, make_handler, *,
               concurrency=DEFAULT_BLOCK_CONCURRENCY, retry=DEFAULT_BLOCK_RETRY,
               timeout=None, fail_fast=True, abort_if_first_fails=False):
    """并发提交一小批 block task。

    Args:
        triples:         list[{id, height, timestamp}]，一块一个 task（应为有界小批，见模块注释）。
        trigger_sources: 一批 task 共用的 triggerSources（Pipeline._trigger_sources() 产出）。
        make_handler:    make_handler(triple) -> ResultHandler；按 target L2/L1 给不同 handler，
                         L2 handler 需带该块的 block（写入锚定高度）。
        concurrency:     在飞上限（默认 1 = 串行）。
        retry:           单块重试次数（默认 3）。
        fail_fast:       True（update）= 任一块重试后仍失败即取消其余、抛 BlockBackfillError；
                         False（backfill 尾巴）= 不中断，收集失败继续，全部跑完返回。

    Returns:
        (done, failures, written)：done = 成功块数；failures = [(height, code, msg), ...]
        （fail_fast=True 时恒为空，因为一失败就抛）；written = 实际落库总行数。

    Raises:
        BlockBackfillError: fail_fast=True 且任一块重试后仍失败。
    """
    if not triples:
        return (0, [], 0)
    done = 0
    failures = []
    written_total = 0
    first_height = triples[0].get("height")

    async def _one(t, gate):
        # 第一块是"试跑"：挂了就整段中止（abort_if_first_fails），不能被一次瞬时抖动误判成
        # 配置错误 —— 哪怕调用方传了 retry=0（失败留到最后统一重试），它也照旧当场重试。
        r = (max(retry, DEFAULT_BLOCK_RETRY)
             if (abort_if_first_fails and t.get("height") == first_height) else retry)
        return await _run_one_block_async(t, trigger_sources, make_handler, r, timeout, gate)

    # 默认 concurrency=1 → 一块一块来（block 集群就该慢慢来，见模块注释）；
    # closing 保证 fail_fast 抛出时取消掉还没跑完的（见 _async_engine.map_submit）
    runs = map_submit(triples, _one, concurrency=concurrency, label="block")
    with closing(runs):
        for height, ok, code, msg, written in runs:
            if not ok and abort_if_first_fails and done == 0 and not failures and len(triples) > 1:
                # 第一块就挂 = 多半是配置问题，后面成百上千块只会撞同一堵墙（还每块都重试）。
                # map_submit 先把第一件活儿单独跑完，所以此刻其余的还没提交。
                raise BlockBackfillError(height, code, msg)
            if ok:
                done += 1
                written_total += written
            elif fail_fast:
                raise BlockBackfillError(height, code, msg)
            else:
                failures.append((height, code, msg))
    return (done, failures, written_total)


def run_one_block(triple, trigger_sources, make_handler, *,
                  retry=DEFAULT_BLOCK_RETRY, timeout=None):
    """提交单个高度的 block task（实时逐块用）；重试后仍失败 → 抛 BlockBackfillError。

    与 run_blocks 同语义的单块版：update 不跳过，失败即停。返回该块高度。
    """
    height, ok, code, msg, _written = _run_one_block(
        triple, trigger_sources, make_handler, retry, timeout)
    if not ok:
        raise BlockBackfillError(height, code, msg)
    return height
