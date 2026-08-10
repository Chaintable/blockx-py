"""批量提交引擎：一个在飞 task 占一个**协程**，不占线程。

替代原来的线程池（`_map_concurrent`）。原来的模型是"一个在飞 task 一个线程"，于是并发被
运行环境的线程/pid 额度顶住（小 notebook 容器约 150-200 个，再起就 `RuntimeError: can't
start new thread`），这个数跟后端能给多少 slot 毫无关系，纯属客户端自己的墙。协程没有这
个额度，墙就没了。

**并发由谁决定：** 抢不到 slot 时 coordinator 返回 `RESOURCE_EXHAUSTED`（或空 slot_id），
SDK 一直退避重试（见 task_async.reserve_slot）。所以在飞数量 = 后端此刻给得出的 slot 数，
自动随后端扩缩容涨落，客户端不需要、也不该再填一个并发数。

**为什么还要 SlotGate：** 没了线程上限，成千上万个协程会同时去 reserve —— 每个 0.1s 一次
退避重试，几千个就是几万 QPS 砸 coordinator，等于自己 DDoS 自己（以前是线程上限顺手把这
个也挡住了）。所以给**抢 slot 这一个动作**加闸：最多 N 个协程同时在抢，抢到就放行。抢到
之后的等待不占闸门 —— 那只是挂着，不消耗任何东西。

**线程用量是常数**：一个事件循环线程（本模块，进程内复用）+ grpc.aio 自己的少量内部线程，
跟回填多大、并发多高都无关。
"""

import asyncio
import os
import queue
import threading
from concurrent.futures import ThreadPoolExecutor

# 同时抢 slot 的协程数上限。这不是并发上限（抢到之后就放行了），只是别让退避重试的请求
# 打爆 coordinator。8 个 × 每 0.1s 重试 = 80 QPS，够小；而 slot 富余时抢一个只要一个 RTT
# （UDS 上 ~ms 级），8 路并行铺到上千在飞也就一秒出头。
RESERVE_GATE = max(1, int(os.environ.get("BLOCKX_RESERVE_GATE", "8")))

# 同时**存在**的协程数上限（不是在飞上限）——纯内存保护：几万个 bundle 一次性全铺开，光协程
# 对象就要几百 MB。绝大多数协程只是停在闸门前排队，一个约 1-2KB。默认值远大于后端 slot
# 总数，所以不会成为并发瓶颈；显式传 concurrency 时以它为准（见 map_submit）。
SPAWN_WINDOW = max(1, int(os.environ.get("BLOCKX_SPAWN_WINDOW", "4096")))

STALL_WARN_S = 300       # 多久没有新完成就报一次各阶段人数（卡住时不能一声不吭）

# 跑同步阻塞代码的小线程池（见 run_blocking）。固定几个线程，跟并发多高无关。
BLOCKING_THREADS = max(1, int(os.environ.get("BLOCKX_BLOCKING_THREADS", "4")))


class _Reserving:
    """闸门的「抢 slot」段：占名额，且只在这一段内。"""

    def __init__(self, gate):
        self._gate = gate

    async def __aenter__(self):
        self._gate.n_waiting += 1
        try:
            await self._gate.semaphore().acquire()
        finally:
            self._gate.n_waiting -= 1
        self._gate.n_reserving += 1
        return self

    async def __aexit__(self, *exc):
        self._gate.n_reserving -= 1
        self._gate.semaphore().release()
        return False


class _Running:
    """闸门的「已提交、等结果」段：只记数，不占名额。"""

    def __init__(self, gate):
        self._gate = gate

    async def __aenter__(self):
        self._gate.n_running += 1
        return self

    async def __aexit__(self, *exc):
        self._gate.n_running -= 1
        return False


class SlotGate:
    """限制同时抢 slot 的协程数，顺带记录各阶段有多少人（卡住时报数用）。

    传给 Task.submit_async(gate=...)：`reserving()` 包住抢 slot，`running()` 包住提交后的
    等待。三个计数加起来就是当前活着的协程数。
    """

    def __init__(self, size: int = RESERVE_GATE):
        self._size = max(1, int(size))
        self._sem = None          # 延迟到事件循环里建：3.10 以前 Semaphore 构造时就绑 loop
        self.n_waiting = 0        # 排队等着抢 slot
        self.n_reserving = 0      # 正在抢 slot（后端没 slot 时就停在这儿退避）
        self.n_running = 0        # 已提交，等 worker 出结果

    def semaphore(self):
        if self._sem is None:
            self._sem = asyncio.Semaphore(self._size)
        return self._sem

    def reserving(self):
        return _Reserving(self)

    def running(self):
        return _Running(self)

    def describe(self) -> str:
        return (f"等着抢 slot {self.n_waiting} 个、正在抢 {self.n_reserving} 个、"
                f"已提交在跑 {self.n_running} 个")


class _LoopThread:
    """进程内唯一的事件循环线程（daemon，跑满进程生命周期）。

    这样对外的接口全是普通同步函数：`pipe.backfill(...)` 不用 await，用户 notebook 里也不
    用改任何写法，异步只活在 SDK 内部。循环常驻还有个好处：aio channel 绑在它上面，多次
    回填之间连接可以复用。
    """

    _instance = None
    _lock = threading.Lock()

    def __init__(self):
        self.loop = asyncio.new_event_loop()
        self.executor = ThreadPoolExecutor(
            max_workers=BLOCKING_THREADS, thread_name_prefix="blockx-blocking")
        self.loop.set_default_executor(self.executor)
        self.thread = threading.Thread(
            target=self._run, name="blockx-aio", daemon=True)
        self.thread.start()

    def _run(self):
        asyncio.set_event_loop(self.loop)
        self.loop.run_forever()

    @classmethod
    def get(cls) -> "_LoopThread":
        with cls._lock:
            if cls._instance is None:
                cls._instance = cls()
            return cls._instance

    def run(self, coro):
        """在循环里跑一个协程，阻塞当前线程直到出结果。"""
        return asyncio.run_coroutine_threadsafe(coro, self.loop).result()

    def spawn(self, coro):
        """在循环里跑一个协程，返回 concurrent.futures.Future（可 cancel）。"""
        return asyncio.run_coroutine_threadsafe(coro, self.loop)


async def run_blocking(fn, *args):
    """把一段同步阻塞代码丢进小线程池跑，别把事件循环卡住。

    回填里唯一会阻塞的就是解析 bundle 文件：预解析命中时是查字典（快），没命中就要现连
    Glue 解析（~1.5s）。后者要是直接在协程里跑，**整个循环**都停在那儿，所有在飞 task 一起
    挨着 —— 所以一律走线程池（命中时多一次线程往返，~0.1ms，相对 task 本身可以忽略）。
    """
    loop = asyncio.get_running_loop()
    return await loop.run_in_executor(None, fn, *args)


async def _drive(items, run_one, gate, out, window):
    """铺开协程、把结果按完成顺序丢进 out 队列（跑在事件循环线程里）。"""
    pending = set()

    def _done(task):
        pending.discard(task)
        if task.cancelled():
            return
        exc = task.exception()
        out.put(("err", exc) if exc is not None else ("ok", task.result()))

    try:
        for item in items:
            while len(pending) >= window:   # 只挡"同时存在的协程数"，见 SPAWN_WINDOW
                await asyncio.wait(pending, return_when=asyncio.FIRST_COMPLETED)
            task = asyncio.ensure_future(run_one(item, gate))
            pending.add(task)
            task.add_done_callback(_done)
        while pending:
            await asyncio.wait(pending, return_when=asyncio.FIRST_COMPLETED)
    finally:
        # 调用方提前 break / 出错 → 取消还没跑完的（协程能真取消，线程做不到这点）
        for task in list(pending):
            task.cancel()


def map_submit(items, run_one, *, concurrency=None, label="task",
               reserve_gate=RESERVE_GATE):
    """并发跑 `run_one(item, gate)`（协程函数），按【完成顺序】yield 结果。

    普通同步生成器：内部把活儿交给常驻的事件循环线程，结果经队列传回**调用线程**，所以
    进度打印、失败打印、summary 累加全都还在调用线程里单点执行，跟以前的线程版一样，不用
    考虑并发安全。

    Args:
        items:       待处理项。
        run_one:     `async def run_one(item, gate) -> result`；自己兜住业务异常，抛出来的
                     异常会在调用线程重新抛出（整段中止）。
        concurrency: 同时存在的协程数上限。None = 用 SPAWN_WINDOW（纯内存保护，不是并发
                     上限）；真正的并发由后端 slot 决定，见模块注释。
        reserve_gate: 同时抢 slot 的协程数，见 RESERVE_GATE。

    调用方 break / 抛异常时请用 contextlib.closing 包住本生成器，确保走到清理逻辑
    （取消所有在飞协程）。
    """
    items = list(items)
    if not items:
        return

    engine = _LoopThread.get()
    gate = SlotGate(reserve_gate)
    window = max(1, int(concurrency)) if concurrency else SPAWN_WINDOW

    # 第一件活儿先单独跑完再铺开其余的：调用方拿它当"试跑"（配置错就整段中止，见
    # abort_if_first_fails），此刻其余的还没提交，停下来代价最小。
    yield engine.run(run_one(items[0], gate))
    rest = items[1:]
    if not rest:
        return

    out = queue.Queue()
    future = engine.spawn(_drive(rest, run_one, gate, out, window))
    try:
        done = 0
        while done < len(rest):
            try:   # 带超时地等：卡住时报各阶段人数，而不是无声无息地挂着
                kind, payload = out.get(timeout=STALL_WARN_S)
            except queue.Empty:
                print(f"[{label}] ⚠ 已 {STALL_WARN_S // 60} 分钟没有新的完成"
                      f"（已完成 {done}/{len(rest)}）。当前：{gate.describe()}",
                      flush=True)
                continue
            if kind == "err":
                raise payload
            done += 1
            yield payload
    finally:
        future.cancel()
