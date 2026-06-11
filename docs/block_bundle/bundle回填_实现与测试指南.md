# Block Bundle 回填 —— 实现与测试指南（内部）

> 给自己看的一篇「全景图」。目标：看完能搞懂 bundle 回填这套东西**整体怎么跑起来的**、
> 代码每块干嘛、**Spark / iceberg 这层到底发生了什么**（组长那个连接报错就出在这）、
> 怎么测、**怎么自己去 AWS 排查**、踩过哪些坑。不是给外人看的,够用就行。
>
> 对应分支 `feat/block-bundle-backfill`,最新 commit `48ad8fa`。

---

## 0. 一句话总览

**用户写三样东西**（业务函数 + config + handler）→ 调一个函数 `backfill_block_bundles(起, 止, config, handler)`
→ SDK 帮他把 [起,止] 这段 bundle 区间**逐个 bundle** 解析出 S3 上的源数据文件、提交给 blockx 后端跑、
后端按 bundle 整批写回目标表 → 返回一份成败汇总 `BackfillSummary`。

"逐个 bundle" 里每个 bundle = 连续 1000 个区块。

---

## 名词扫盲（完全不懂 AWS / 大数据的先看这段）

下面这些词整篇都在用。先用大白话 + 类比过一遍,知道每个在**我们这套里扮演什么角色**就够了。

### 存数据的

- **AWS**：亚马逊的云。我们用的一堆东西都是 AWS 上的服务,下面这些都是。
- **S3**：云上的**网盘 / 文件仓库**。所有原始数据、产物、日志最后都是 S3 上的文件。
  路径长这样：`s3://桶名/一层层/文件名`,桶名（bucket）就是顶层命名空间,我们主要用
  `chaintable-emr` 这个桶。**记住：S3 里存的就是一个个文件,它本身不懂"表""行""列"。**
- **parquet（.parquet 文件）**：一种**数据文件格式**,列式存储,比 CSV 高效得多。
  我们的区块数据在 S3 上就是一堆 `.parquet` 文件。一个文件里装很多行数据。
- **Glue / Glue Data Catalog**：AWS 的**"表目录 / 元数据库"**。S3 上只是一堆裸文件,
  Glue 负责记账：**有哪些表、每张表的 schema（列名列类型）、表的数据文件在 S3 哪个目录**。
  类比：S3 是仓库货架（放货）,Glue 是仓库的**台账本**（记录"X 号货架放的是什么货"）。
  查表时先问 Glue「这张表的数据在哪」,再去 S3 取文件。
- **iceberg（Apache Iceberg）**：一种**"表格式"**。光有「一堆 parquet 文件」+「Glue 台账」还不够,
  因为文件会增删改、会有旧文件残留。iceberg 在这堆文件**之上再加一层元数据**
  （`metadata.json` / **snapshot 快照** / manifest 清单）,让这堆散文件"像一张真正的数据库表"——
  能查、能改、能保证一致性、能看历史版本。
  - **snapshot（快照）**：iceberg 的**版本**。每次表变更产生一个新 snapshot,它记录"**这个版本下,
    哪些文件是有效（live）的**"。所以同一个目录里就算物理上躺着 5 个文件,当前 snapshot 可能只认其中 1 个,
    另外 4 个是旧版本残留（孤儿文件）。**我们解析 bundle 文件,就是问 iceberg「当前 snapshot 下这个 bundle
    命中哪个 live 文件」**,而不是直接 `ls` 目录（会把孤儿文件也列出来）。
  - 一句话：**iceberg = 让 S3 上一堆 parquet 文件能当一张事务表来用的那层魔法。**

### 算数据的

- **Spark（Apache Spark）**：**分布式计算引擎**。数据几亿行,一台机器算不动,Spark 把活拆开、
  分给很多机器**并行**跑。我们用它来：读 iceberg 表 → 过滤/去重 → 把结果重新写成 parquet 文件。
  - **`spark.sql("SELECT ...")`**：在 Spark 里用 SQL 查数据,跟在数据库里写 SQL 差不多,
    只不过底层是分布式跑的。
  - **driver / executor**：一个 Spark 任务 = **1 个 driver（指挥官,安排活）** + **多个 executor
    （干活的工人,真正算数据）**。它们都是一个个进程/容器。
- **EMR（Elastic MapReduce）**：AWS 托管的**"大数据处理服务"**。自己从零搭 Spark 集群很麻烦,
  EMR 帮你把 Spark 跑起来、管起来。我们**提交一个 Spark 任务给 EMR**,EMR 负责把它跑完。
- **EKS（Elastic Kubernetes Service）**：AWS 托管的 **Kubernetes（k8s）**。
  - **Kubernetes / k8s**：**容器编排系统**。把程序打包成**容器（在 k8s 里跑起来的容器实例叫 Pod）**,
    k8s 负责把这些 pod **调度到一堆机器上**跑、挂了重启、扩缩容。
  - **node / nodegroup（节点 / 节点组）**：k8s 底下真正的物理机器（其实是 EC2 虚拟机）叫 node;
    一组同类机器叫 nodegroup（节点组）。pod 最终是落在某个 node 上跑的。
- **EMR-on-EKS**：把上面两个拼起来 —— **EMR 把 Spark 任务作为容器 pod,丢到 EKS（k8s）集群里跑**。
  所以我们这套 Spark 不是传统"一排 EC2 组成的 Hadoop 集群",而是「Spark 的 driver/executor 都是
  跑在 EKS 上的 pod」。三层结构（虚拟集群 / EKS / 节点组）详见 §6.1。

### 我们自己的（跟 AWS 无关,别混了）

- **blockx 后端的 Coordinator / Worker**：这是 **blockx 自己的任务调度系统**,跟 Spark 的
  driver/executor **完全是两码事**。我们 `task.submit()` 时：先找 Coordinator 要一个 Worker 槽位,
  再把 task 发给那个 Worker,Worker 去下载数据、跑用户函数、写库。
- **blockdb**：底层的区块数据库（`UpsertBlockBundle` 就是它提供的）。
- **duckdb-go**：blockx 后端在 **Phase 1（不走 Spark）** 时用来做轻量过滤的引擎（后端的事,我们不碰）。

> 把这一套串起来：**数据**（parquet）躺在 **S3**,**Glue + iceberg** 让它像张表;
> 回填要预过滤时,用 **Spark**（跑在 **EMR-on-EKS** 上）读这张表、算一遍、把结果写回 S3;
> 然后 **blockx 后端**（Coordinator/Worker）把每个 bundle 的文件下载下来跑用户函数、写进 **blockdb**。

---

## 1. 背景：bundle 是什么,为什么要它

### 1.1 bundle ↔ 高度

一个 **bundle = 连续 1000 个 block 打包**。编号和区块高度的换算（代码在 `blockx/bundle.py`）：

| bundle 号 N | 覆盖的区块高度（闭区间） |
|---|---|
| 0 | 高度 0（创世块,单独成一个 bundle） |
| 1 | 1 .. 1000 |
| 2 | 1001 .. 2000 |
| N | (N-1)\*1000 + 1 .. N\*1000 |
| 25240 | 25239001 .. 25240000 |

公式：`bundle_height_range(N)` → `N==0` 返回 `(0,0)`,否则 `((N-1)*1000+1, N*1000)`。

### 1.2 为什么要 bundle

历史区块回填,逐 block 写太慢。blockdb 新增了 `UpsertBlockBundle`：**一次更新整个 bundle 的
hash + 共识高度区间**,比逐 block 快约 100×。bundle 回填就是配套这个的批处理链路。

### 1.3 分工（谁做什么）

| 模块 | 谁 | 干啥 |
|---|---|---|
| `blockdb-py` 的 `upsert_block_bundle` | 周灿那边 | 数据库侧按 bundle 整批写 + 算 bundle hash |
| blockx 后端 plugin（`BlockBundleCallConfig` / `BlockBundleWriteResultHandler`） | 后端（郑锋 zhengfeng 那边） | worker 收到 task,下载 bundleBucket 指的 parquet,跑用户函数,把结果交给 handler 按 bundle 写表 |
| **`blockx-py` SDK（本仓库,我）** | 我 | 上面那两个 wire 配置类 + 模板、`bundleBucket` 解析、`backfill_block_bundles` 编排、Phase 2 的 spark 预过滤 |

**注意分工边界**：后端跑函数 / 写库出问题,不归我们排查;我们只负责把「发出去的 payload」准备对、
把「返回的结果」收对。后端报错时,把 SENT / RETURNED 抓出来给后端那边即可。

---

## 2. 用户视角：一段能直接跑的代码

最简单的形态（摘自 `test/e2e_block_bundle_backfill_real.py`）：

```python
from blockx import (
    BlockBundleCallConfigTemplate,
    BlockBundleWriteResultHandlerTemplate,
    backfill_block_bundles,
)

TRIGGER = "chaintable.block.eth"          # 源表（trigger 表）
TARGET  = "chaintabledev.zichao_bundle_bf_test"  # 目标表

def passthrough(record):                  # 用户的业务函数：每行源数据 → 一行结果
    return {
        "id": record["block_id"],
        "name": "demo",
        "value": 0.0,
        "block_height": int(record["block_height"]),
        "block_id": record["block_id"],
    }

config = BlockBundleCallConfigTemplate(
    triggerSources=[
        {"table": TRIGGER, "func": passthrough, "params": [f"${{{TRIGGER}}}"]},
    ],
)
handler = BlockBundleWriteResultHandlerTemplate(targetTable=TARGET)

summary = backfill_block_bundles(25240, 25240, config, handler, timeout=600)
print(summary)
```

三件套：

- **`config`（`BlockBundleCallConfigTemplate`）**：声明源表 + 业务函数 + 参数。
  - `table`：源表名。
  - `func`：业务函数（Python callable,SDK 会把它源码抠出来发给后端;入口函数后端约定叫 `_`,
    SDK 自动补一行 `_ = passthrough` 别名）。也可以传 `functionId`（已注册的函数）或 `code`（源码字符串）。
  - `params`：调函数的参数。`"${chaintable.block.eth}"` 这种 `${表名}` 是**占位符**,后端运行时
    替换成「该 bundle 这一批源数据行」。
  - `operator`（可选）：过滤 / 去重条件,见 §5.5。
- **`handler`（`BlockBundleWriteResultHandlerTemplate`）**：声明结果写到哪张目标表（按 bundle upsert）。
- **`backfill_block_bundles(start, end, config, handler, ...)`**：编排器,闭区间 `[start, end]`。

> 注意 config / handler 是**模板**(Template,不带具体 bundle 号)。编排器内部对每个 bundle N
> 调 `config.for_bundle(N)` / `handler.for_bundle(N)` 实例化出带号的真正配置。用户不用管 bundle 号。

`backfill_block_bundles` 的可调参数：

| 参数 | 默认 | 含义 |
|---|---|---|
| `concurrency` | 10 | 同时在飞的 task 数（线程池滑动窗口） |
| `retry` | 2 | 单 bundle 失败重试次数（最多尝试 3 次）。瞬时 flake 靠它吸收 |
| `timeout` | None | 单个 task submit 的超时（秒） |
| `resolver` | None | 自定义「bundle → 源文件路径」解析器;默认连 Glue iceberg 解析 |
| `spark_threshold` | 1000 | bundle 数 ≥ 此值 **且** 带 operator 时,走 Spark 预过滤（Phase 2）。测试时设小值强制走 spark |
| `spark_runner` | None | 注入自定义 spark 提交器（测试用）;默认 `blockx.spark_submit.run_spark_filter` |

返回 `BackfillSummary`：`total / succeeded / failed / failed_bundles / failure_codes / wall_seconds`,
`print(summary)` 有现成的报告格式。

---

## 3. 整体数据流

```
backfill_block_bundles(start, end, config, handler)
        │
        ├─ 决策：bundle 数 >= spark_threshold 且 config 带 operator?
        │      ├─ 否 → Phase 1（直连,后端 duckdb-go 处理）
        │      └─ 是 → Phase 2：先跑 Spark 预过滤
        │              run_spark_filter()：起 EMR 任务,读 iceberg→过滤/去重→
        │              按 bundle 重切成「每 bundle 一个 parquet」写到 staging,
        │              换出一个新 resolver（指向 spark 产物）+ 剥掉 operator 的 config
        │
        ├─ ThreadPoolExecutor(max_workers=concurrency) 滑动并发,逐 bundle：
        │      for N in [start..end]:
        │          cfg = config.for_bundle(N, resolver)   # resolver 把源表解析成该 bundle 的文件路径
        │          h   = handler.for_bundle(N)
        │          task = TaskBuilder.build(cfg, h)        # 每次新 task_id
        │          result = task.submit(timeout)           # ↓ 见下
        │          失败 → 重试至多 retry 次,记 failure_code
        │
        └─ finally: 若走了 Phase 2 → resolver.cleanup() 删 spark staging 目录
                    返回 BackfillSummary

task.submit() 内部（blockx/task.py + _grpc_client）：
   Coordinator.ReserveWorkerSlot(task_id) → {worker_addr, slot_id}
   Worker.SubmitTask(TaskInput) at worker_addr
   Worker.WatchTasks([task_id]) 直到终态
   ⇒ 后端 worker 下载 bundleBucket 指的 parquet → 跑用户 func → handler 按 bundle upsert 写目标表
```

**关键点**：`bundleBucket` 是后端真正去下载的东西 —— 一个**完整的 parquet 文件 S3 路径**。
SDK 的核心活就是「把 bundle 号翻译成这个文件路径」（§5.1 / §5.2）。

---

## 4. 代码地图（每个文件干嘛）

目录分两层:**顶层 = 用户会用到的公开 API**;**`blockx/_internal/` = 用户永不 import 的内部管道**
（和已有的私有包 `blockx/_grpc_client/` 同一套约定——下划线开头 = 内部）。

### 公开（顶层 `blockx/`，用户 `from blockx import ...`）

| 文件 | 职责 |
|---|---|
| `blockx/__init__.py` | 唯一对外入口;`__all__` 就是公开面 |
| `blockx/call_config.py` | `BlockBundleCallConfig` + `...Template`：序列化成后端要的 wire JSON（`bundleBucket / function / param / operator`）;`for_bundle(N, resolver)` 注入解析好的 bundleBucket |
| `blockx/handler.py` | `BlockBundleWriteResultHandler` + `...Template`：序列化成 `{targetTable, blockBundle:{number}}` |
| `blockx/backfill.py` | **编排器** `backfill_block_bundles`：Phase 1/2 决策、滑动并发、重试、汇总、cleanup |
| `blockx/task.py` | `TaskBuilder.build` → `Task.submit`：拼 TaskInput,走 Coordinator→Worker→Watch,解析返回 |
| `blockx/function.py` | `Function`（用户函数封装） |
| `blockx/bundle.py` | bundle↔高度换算（`bundle_height_range`、`BUNDLE_SIZE`）;空 bundle 哨兵 `NO_BUNDLE_FILE`。只有 `bundle_height_range` 对用户有用,已在 `__all__` |

### 内部（`blockx/_internal/`，用户**不要** import）

| 文件 | 职责 |
|---|---|
| `blockx/_internal/iceberg.py` | **核心解析**：`resolve_bundle_file(table, N)` —— 连 Glue iceberg,按高度区间找到该 bundle 当前 snapshot 的那个 parquet 文件路径 |
| `blockx/_internal/operator_sql.py` | operator AST → Spark 用：`operator_to_where`（filter→SQL WHERE）、`operator_dedup_keys`（deduplicate→去重列名） |
| `blockx/_internal/spark_query.py` | 拼 Phase 2 的过滤 SQL（读 iceberg + 高度区间 + filter + 打 bundle 计算列） |
| `blockx/_internal/spark_submit.py` | **Phase 2 提交器** `run_spark_filter`：上传 runner + SQL 到 S3,起 EMR-on-EKS 任务,等完成,把产物映射成新 resolver |
| `blockx/_internal/spark_runner.py` | 跑在 EMR 上的 Spark 脚本（**不被 SDK import**,而是被读成文件上传到 S3 执行）：读 SQL → `spark.sql()` → 可选 `dropDuplicates` → 按 bundle 分区写 parquet |
| `blockx/_grpc_client/` | （已存在）gRPC 连接 / mode |

> 判断公私的唯一标准:**在 `blockx/__init__.py` 的 `__all__` 里 = 公开;在 `_internal/` 里 = 内部,不保证稳定。**
> 内部模块之间互相 import 用全路径 `from blockx._internal.xxx import ...`;公开模块里的私有 helper
> 已经用 `_` 前缀（`_resolve_func`、`_run_one` 等），私有靠「模块在 `_internal` 包里」这一层兜住就够,
> 函数名不必再层层下划线。

---

## 5. 核心概念详解

### 5.1 `bundleBucket` = 完整文件路径（option C）

后端 `BlockBundleCallConfig.triggerSources[i].bundleBucket` 要的**不是目录前缀**,而是
**该 bundle 当前 snapshot 那一个 parquet 文件的完整 S3 路径**,例如：

```
s3://chaintable-emr/warehouse/chaintable_dev/chaintable.block.eth/data/bundle=25240/bundle-data-<uuid>.parquet
```

后端拿到这个路径直接下载、读取这一批源数据。

### 5.2 为什么走 iceberg 解析,而不是自己拼 S3 路径

源表是 **Glue 上的 iceberg 表**。看着像按 `bundle=N/` 分区,其实：

- 表是 **unpartitioned** 的（没有 `bundle` 这个分区列,`bundle=N/` 只是物理目录布局）,
  所以**不能按分区过滤**。
- 同一个 `bundle=N/` 目录下**可能有多个文件**（覆盖写会留下旧文件/孤儿文件）。
- iceberg 有 **snapshot（快照）** 概念：当前 snapshot 只引用「活的」文件,旧文件虽然物理还在,
  但不在当前 snapshot 里。

所以解析方式是：**连 iceberg,按 `block_height` 区间过滤**（区间来自 `bundle_height_range`）,
iceberg 用每个文件的 min/max 统计裁剪,正好命中该 bundle 的那一个 live 文件。这样天然排掉孤儿旧文件。

`resolve_bundle_file` 的三种结果：
- 命中正好 1 个文件 → 返回该路径（正常）。
- 0 个文件 → 返回 `NO_BUNDLE_FILE`（空 bundle,见 §5.3）。
- \>1 个文件 → 抛错（单 snapshot 内一个 bundle 不该有多文件,异常）。⚠️ 见 §9 trace 大表的坑。

连接配置（都有默认 / 可 env 覆盖）：
- catalog 别名：`BLOCKX_ICEBERG_CATALOG`,默认 `lakehouse`（在 Glue 下只是本地别名,随便起）
- region：`BLOCKX_ICEBERG_REGION` / `AWS_DEFAULT_REGION`,默认 `ap-northeast-1`
- namespace：`BLOCKX_ICEBERG_NAMESPACE`,或从 `BLOCKX_BUNDLE_BUCKET` 末段推导
  （`s3://chaintable-emr/warehouse/chaintable_dev` → namespace = `chaintable_dev`）

依赖 `pyiceberg[glue]` + `s3fs`（懒导入,没装会给清晰报错）。

### 5.3 `NO_BUNDLE_FILE`：空 bundle 不报错（组长定调）

某个 bundle 在源表当前 snapshot **没有 data 文件** → 当作「空数据」,`bundleBucket` 填哨兵
`"NO_BUNDLE_FILE"`,后端按空 bundle 空写（只写 hash + 共识高度区间）,**不报错**。

> 组长原话定调：「没文件,就当做没数据,不用报错,离线计算一般都是这个行为。」
> 真正回填「不存在的 block」（比如未来还没产生的高度,算不出 hash）由 **blockdb 写入时自己提前报错**,
> SDK 这边不预判。

### 5.4 Phase 1 vs Phase 2：什么时候动用 Spark

```
if config 带 operator 且 bundle 数 >= spark_threshold(默认1000):
    → Phase 2：先用 Spark 把源表过滤/去重,产物按 bundle 重切,再走提交
else:
    → Phase 1：直接 iceberg 解析出原始源文件,operator（如有）原样透传给后端 duckdb-go 处理
```

直白说：**小规模回填走 Phase 1**（后端自己用 duckdb-go 过滤,便宜）;**大规模 + 有过滤条件才
值得起 Spark**（Phase 2,预过滤减少后端要处理的数据量）。测试时把 `spark_threshold` 设成很小
（比如 3）就能强制走 Spark 路径验证。

### 5.5 operator：filter 和 deduplicate 两种

operator 来自 `blockdb.operator`（链式 AST,`filter()` / `deduplicate()`），`.to_dict()` 是
substrait 子集。在 Phase 2 里映射到 Spark 的两种机制：

- **filter** → `operator_to_where()` 翻成 SQL `WHERE`,塞进读表 SQL。支持 `= <> < <= > >=`、
  `AND/OR/NOT`、各类字面量、`IS [NOT] NULL`。
- **deduplicate** → `operator_dedup_keys()` 抽出 key 列名,runner 用
  `df.dropDuplicates(["bundle"] + keys)`。语义 = Spark 的 `drop_duplicates`：**按 key 任意保留一条**。
  - 业务场景：比如一个交易有 100 条 log,每个 xxid 只算一次。
  - **bundle 内去重**：`bundle` 进了去重 subset → 跨 bundle 的同 key 不算重复（对齐后端逐 bundle 处理的语义）。
    用户要 block 粒度去重的话,自己在 subset 里加列。
  - 后端 spark 现在也是这个逻辑。
  - 所以 `operator_to_where` 见到 deduplicate **直接跳过**,交给 runner 的 dropDuplicates。

---

## 6. Spark（Phase 2）这层到底发生了什么 —— 重点

（写给没怎么碰过 Spark 的我自己。）

### 6.1 我们的"集群"是什么：EMR-on-EKS 三层结构

不是传统那种「一台台 EC2 组成的 Hadoop 集群」,而是 **EMR-on-EKS**：EMR 把 Spark 任务作为
**Pod 跑在 Kubernetes（EKS）集群里**。一套东西从上到下三层（**就一套,没有第二个集群**）：

| 层 | 名字 | 作用 |
|---|---|---|
| EMR 虚拟集群 | `chaintable-spark`,id `h9nhipv4kga01bgjj8lv5dgi2` | 我们 `start_job_run` 提交任务的目标（`VirtualClusterId`） |
| 底层 EKS 集群 | `chaintables`,namespace `aws-emr` | 虚拟集群挂在这个 EKS 上,Spark 的 driver/executor pod 跑在这里 |
| 节点组（spot 池） | `aws-emr-test-spot-8xlarge-*`（后缀版本会轮转,如 `-1-33`） | pod 调度落的物理节点池 |

> 「征锋之前那个」和「emr-eks」是**同一套**的不同层。`aws-emr-test-spot-8xlarge-*` 是
> EKS 里的一个 spot 节点组,**不是另一个集群**。

提交相关的常量（在 `blockx/_internal/spark_submit.py` 顶部,都可 env 覆盖）：

```
虚拟集群     h9nhipv4kga01bgjj8lv5dgi2          (BLOCKX_EMR_VIRTUAL_CLUSTER)
执行角色     arn:aws:iam::294354037686:role/ChainTableEMRJobExecutionRole
镜像         294354037686.dkr.ecr.ap-northeast-1.amazonaws.com/tispark-emr:3.2.3-6.11.0
release      emr-6.11.0-latest
iceberg jar  --packages org.apache.iceberg:iceberg-spark-runtime-3.3_2.12:1.4.3,
                        org.apache.iceberg:iceberg-aws-bundle:1.4.3
日志         s3://chaintable-emr/log/
staging      s3://chaintable-emr/spark_staging      (BLOCKX_SPARK_STAGING)
```

### 6.2 一个 Spark job 的全过程（`run_spark_filter`）

1. 整个回填区间生成**一条过滤 SQL**（`blockx/_internal/spark_query.py`），上传到
   `s3://.../spark_staging/<task-id>/_query/<表名>.sql`。
2. 把通用 runner（`blockx/_internal/spark_runner.py`）也上传到 `<task-id>/runner.py`（随任务上传,免版本漂移）。
3. 每个带 operator 的源表起一个 EMR job：runner 读 SQL → `spark.sql()` 读 iceberg →（可选）
   `dropDuplicates` → `repartition("bundle")` + `partitionBy("bundle")` 写到
   `<task-id>/<表名>/bundle=N/`（**每个 bundle 正好一个 part 文件** —— 因为 repartition by bundle）。
4. 轮询 job 到终态;`FAILED/CANCELLED` → 抛 `RuntimeError` 整批 abort（不进 per-bundle 重试）。
5. 列一次产物目录,建 `bundle 号 → spark 产物文件` 的映射,封成一个新 `resolver`。
   过滤后 0 行的 bundle 不会建空目录 → resolver 命不中 → 返回 `NO_BUNDLE_FILE`。
6. 回填全部 task 完成后 `resolver.cleanup()` 删整个 `<task-id>/` 目录。
   S3 lifecycle（`spark_staging/` 前缀 1 天过期,**需要有人加这条规则**）作进程崩溃时的兜底。

输出路径**故意**让 `bundle=` 的上一级目录正好是表名 —— 后端按「`bundle=` 前一段」解析源表名,
和 warehouse 路径语义对齐。

### 6.3 ⭐ 完整的 Spark / iceberg 连接配置（组长那个连接报错就出在这）

runner（`blockx/_internal/spark_runner.py`）里建 SparkSession 的完整配置,**这套是真在 EMR-on-EKS 上跑通过的**：

```python
spark = (
    SparkSession.builder.appName("bundle-filter")
    .config("spark.sql.extensions",
            "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
    .config("spark.sql.catalog.glue_catalog",
            "org.apache.iceberg.spark.SparkCatalog")
    .config("spark.sql.catalog.glue_catalog.catalog-impl",
            "org.apache.iceberg.aws.glue.GlueCatalog")
    .config("spark.sql.catalog.glue_catalog.warehouse",
            "s3://chaintable-emr/warehouse/")
    .config("spark.sql.catalog.glue_catalog.io-impl",
            "org.apache.iceberg.aws.s3.S3FileIO")
    .config("spark.sql.catalog.glue_catalog.glue.skip-name-validation", "true")  # ★关键
    .config("spark.sql.catalog.glue_catalog.aws.region", "ap-northeast-1")
    .config("spark.sql.iceberg.handle-timestamp-without-timezone", "true")
    .config("spark.sql.parquet.outputTimestampType", "TIMESTAMP_MILLIS")  # 时间戳坑,见 §9
    .getOrCreate()
)
```

每行干嘛：

- `spark.sql.extensions` = Iceberg 会话扩展。**只能在建会话时设,运行时 `SET` 设不了**。
- `spark.sql.catalog.<别名>` = `SparkCatalog`：注册一个名为 `<别名>` 的 V2 catalog。**别名是自己起的**
  （这里用 `glue_catalog`,组长用的是 `lakehouse`,都行,只要 SQL 里用同一个别名）。
  **没注册这个别名 → Spark 把别名当成默认 catalog 下的库去找 → `table or view not found`。**
- `.catalog-impl` = `GlueCatalog`：这个 catalog 的元数据走 AWS Glue。
- `.warehouse`：仓库根路径。
- `.io-impl` = `S3FileIO`：用 iceberg 的 S3 IO。
- `.glue.skip-name-validation = true`：**★最容易漏的一条。** 我们的表名带点（`chaintable.block.eth`、
  `chaintabledev.zc_state_perf_test.eth._archive`），Glue 默认要做名字合法性校验,这种名字过不了,
  GlueCatalog 直接 load 不出来,**报成 `table or view not found`（看着像表不存在,其实是被名校验拦了）**。
- `.aws.region`：保险,避免 Glue/S3 region 解析到别处。

**SQL 里表名怎么写**（带点的表名必须整体反引号包成一个标识符）：

```
glue_catalog.chaintable_dev.`chaintable.block.eth`
└─catalog别名─┘└─namespace──┘ └────带点的表名(一对反引号包成一段)────┘
```

catalog、namespace 是普通段,带不带反引号都行;**点号表名必须用一对反引号包成「一个」段**,
否则 Spark 会按点拆成「库.表」。`blockx/_internal/spark_query.py` 的 `spark_table_identifier` 就是干这个。

> 组长当时的报错根因：他用一个空的 `SparkSession.builder.getOrCreate()`,catalog 配置在 EMR job 的
> `ConfigurationOverrides` 里注册了 `lakehouse`,但**漏了 `glue.skip-name-validation=true`**,
> 带点的表名过不了 Glue 名校验 → `table or view not found`。补这一行即可。

### 6.4 runner 干的最后一步（为什么能保证每 bundle 一个文件）

```python
df = spark.sql(sql)                       # 读 iceberg + filter + 打 bundle 计算列
if dedup_keys:
    df = df.dropDuplicates(["bundle"] + dedup_keys)   # bundle 内去重
(df.repartition("bundle")                 # 同一 bundle 的行汇到同一个 task
   .write.mode("overwrite")
   .partitionBy("bundle")                 # 按 bundle 落目录;partitionBy 会把 bundle 列从文件里剥掉
   .parquet(output_uri))
```

`repartition("bundle")` 让同一 bundle 的行落同一个 task → 每个 `bundle=N/` 目录正好 1 个 part 文件
（满足 bundleBucket「单文件」契约）。`partitionBy` 会把 bundle 列从文件内容里剥掉,所以输出 parquet
的 schema 和源表一致。

---

## 7. 怎么测试

### 7.1 单元测试（mock,不连网,最常跑）

```bash
cd blockx-py
PYTHONPATH=../blockdb-py:. \
  BLOCKX_BUNDLE_BUCKET=s3://chaintable-emr/warehouse/chaintable_dev \
  pytest test/test_block_bundle_backfill.py test/test_block_bundle_phase2.py -q
```

- `test/test_block_bundle_backfill.py`：bundle↔高度换算、序列化 round-trip（对齐 doc 的 wire JSON）、
  编排（monkeypatch `Task.submit` 造成功/失败/重试,断言 `BackfillSummary` 计数、并发不超 concurrency）。
- `test/test_block_bundle_phase2.py`：operator→SQL（filter）、dedup key 抽取、`NO_BUNDLE_FILE` 哨兵、
  `operator_to_where` 跳过 deduplicate 等。
- 部分 iceberg 用例用 `pytest.importorskip("pyiceberg")` + monkeypatch `_load_table`,没装 pyiceberg 会跳过。

### 7.2 e2e（连真 dev,会真发 task / 真写 dev 表）

公共环境变量：

```bash
export BLOCKDB_CLIENT_MODE=real
export AWS_DEFAULT_REGION=ap-northeast-1
export BLOCKX_BUNDLE_BUCKET=s3://chaintable-emr/warehouse/chaintable_dev   # 末段=namespace
PYTHONPATH=../blockdb-py:.   # 跑的时候带上
```

| 脚本 | 测什么 |
|---|---|
| `test/e2e_block_bundle_backfill_real.py` | Phase 1 单 bundle 冒烟（passthrough,不过滤） |
| `test/e2e_block_bundle_phase2_real.py` | Phase 2 spark 过滤（filter）端到端 |
| `test/e2e_block_bundle_dedup_real.py` | Phase 2 纯 dedup（`dropDuplicates`）。验证：目标表逐 bundle 行数 == 源表该 bundle 的 distinct(key) 数 |
| `test/e2e_bundle_trace_to_contract.py` | 真实业务 trace→contract（用户视角的干净写法）。⚠️ dev 的 trace 表是空的,见 §9 |
| `test/e2e_no_bundle_file_probe.py` | 空 bundle → `NO_BUNDLE_FILE` 行为 |

跑法示例：

```bash
cd blockx-py
PYTHONPATH=../blockdb-py:. python3 -u test/e2e_block_bundle_dedup_real.py
```

> e2e 协议：**不通过就停下来,把 SENT/RETURNED 给后端,不要硬往下跑;通过才继续。**
> dedup e2e 里设了 `retry=0` 把瞬时 flake 暴露出来;生产默认 `retry=2` 会吸收掉。

### 7.3 dry-run / debug 脚本（排查用,不在 CI 里）

- `test/block_bundle_dryrun.py`：对某 bundle 区间**只打印生成的 task JSON**,人工核对
  `bundleBucket` / `number` / `function` / `param`。不发网络。
- `test/debug_block_bundle_one.py` / `debug_block_bundle_icebergpath.py`：单 bundle / iceberg 路径解析排查。
- `test/debug_dedup_builder_failed.py` / `debug_phase2_*`：跑一次 spark（**不清 staging**）,逐 bundle
  打印 bundleBucket + SENT functionCallConfig + RETURNED `result.raw` + spark 产物行数（pyarrow 读 parquet）。
  后端报错时抓证据用这个。

---

## 8. 怎么自己去 AWS 看（排查手册）

dev 机的 instance role 自带 Glue / S3 / EMR 读权限,下面命令直接能跑。

### 8.1 Glue —— 表存不存在 / 是不是 iceberg / metadata 指针

```bash
# 表在不在 + location + 类型
aws glue get-table --database-name chaintable_dev \
  --name "chaintable.block.eth" --region ap-northeast-1 \
  --query 'Table.{Name:Name,Db:DatabaseName,Loc:StorageDescriptor.Location,Type:TableType}'

# 是不是 iceberg 表 + 当前 metadata.json 指针
aws glue get-table --database-name chaintable_dev \
  --name "chaintable.block.eth" --region ap-northeast-1 \
  --query 'Table.Parameters'      # 看 table_type=ICEBERG + metadata_location

# 列某 namespace 下的表
aws glue get-tables --database-name chaintable_dev --region ap-northeast-1 \
  --query 'TableList[].Name'
```

> 组长那个「table not found」,我就是先 `get-table` 确认**表确实存在且是健康 iceberg 表**,
> 从而判定是连接/配置问题,不是表的问题。

### 8.2 S3 —— bundle 文件 / staging 产物 / 行数

```bash
# 某 bundle 的物理目录有哪些文件（可能有孤儿旧文件,iceberg 才知道哪个是 live）
aws s3 ls s3://chaintable-emr/warehouse/chaintable_dev/chaintable.block.eth/data/bundle=25240/ \
  --region ap-northeast-1

# iceberg metadata（看 snapshot）
aws s3 ls s3://chaintable-emr/warehouse/chaintable_dev/chaintable.block.eth/metadata/ \
  --region ap-northeast-1

# spark staging 产物
aws s3 ls s3://chaintable-emr/spark_staging/ --region ap-northeast-1
```

读某个 parquet 的行数（验证 spark 产物对不对）：

```python
import io, boto3, pyarrow.parquet as pq
b = boto3.client("s3","ap-northeast-1").get_object(
    Bucket="chaintable-emr", Key="warehouse/.../bundle=25240/xxx.parquet")["Body"].read()
print(pq.read_table(io.BytesIO(b)).num_rows)
```

用 pyiceberg 看「当前 snapshot 下某 bundle 命中几个 live 文件」（这才是后端实际会拿到的）：

```python
from pyiceberg.catalog import load_catalog
from pyiceberg.expressions import And, GreaterThanOrEqual, LessThanOrEqual
cat = load_catalog("lakehouse", **{"type":"glue","glue.region":"ap-northeast-1"})
tbl = cat.load_table(("chaintable_dev", "chaintable.block.eth"))
expr = And(GreaterThanOrEqual("block_height",25239001), LessThanOrEqual("block_height",25240000))
print([t.file.file_path for t in tbl.scan(row_filter=expr).plan_files()])
print(tbl.current_snapshot())
```

### 8.3 EMR-on-EKS —— 看 Spark 任务状态 / 失败原因

```bash
# 集群列表（确认就一套）
aws emr-containers list-virtual-clusters --region ap-northeast-1 \
  --query 'virtualClusters[?state==`RUNNING`].{Id:id,Name:name}'

# 最近的 job
aws emr-containers list-job-runs --virtual-cluster-id h9nhipv4kga01bgjj8lv5dgi2 \
  --region ap-northeast-1 --max-results 10 \
  --query 'jobRuns[].{Id:id,Name:name,State:state}'

# 单个 job 详情（FAILED 看 failureReason / stateDetails）
aws emr-containers describe-job-run --virtual-cluster-id h9nhipv4kga01bgjj8lv5dgi2 \
  --id <JOB_ID> --region ap-northeast-1 \
  --query 'jobRun.{State:state,Reason:failureReason,Detail:stateDetails}'
```

### 8.4 Spark 日志（看 driver/executor 真正报了啥）

日志在 `s3://chaintable-emr/log/<虚拟集群id>/jobs/<job-id>/containers/...`。driver 的 stdout/stderr
在 `.../spark-<...>-driver/stdout.gz` `stderr.gz`。runner 里 `print("BUNDLE_FILTER ...")` 都会进 stdout。

```bash
aws s3 ls s3://chaintable-emr/log/h9nhipv4kga01bgjj8lv5dgi2/jobs/<JOB_ID>/ \
  --recursive --region ap-northeast-1 | grep -E 'driver/(stdout|stderr)'
```

---

## 9. 坑 / 注意事项

1. **`glue.skip-name-validation=true` 必须有**（表名带点）。漏了 → `table or view not found`（误导性极强）。见 §6.3。
2. **带点表名在 SQL 里要整体反引号**：`glue_catalog.chaintable_dev.\`chaintable.block.eth\``。
3. **`spark.sql.extensions` 只能建会话时设**,运行时 `SET` 设不了。catalog 属性可以 `SET`,但要在第一次
   引用表之前、且 `skip-name-validation` 也要 SET 上。
4. **executor pod template 别钉死 spot 池**：之前的 pod template 把 executor 钉在 `aws-emr-test` spot 池,
   常常没节点可调度、job 卡住。我们的提交**故意不带 executor pod template**,让它落到 EKS 其它可用节点。
5. **时间戳要 `TIMESTAMP_MILLIS`**：Spark 默认写微秒 int64,blockx 侧读不了 → runner 里强制
   `spark.sql.parquet.outputTimestampType=TIMESTAMP_MILLIS`。
6. **bundle 边界 off-by-one（大表归档的真实坑）**：我们的 bundle N = 高度 `(N-1)*1000+1 .. N*1000`;
   但普通归档表（如 trace）按天分区、文件按 `h//1000` 切（`data_25234000_25234999`、
   `data_25235000_25235999`）。两套边界**差一位** → 一个 bundle 的高度区间**横跨两个归档文件**。
7. **大表「多文件/bundle」打破单文件假设（当前未解决）**：`bundleBucket` 单文件契约,只对**特制成
   `bundle=N/` 每 bundle 一个文件**的表成立（dev 的 block 表就是为这个特制的）。trace 这种普通归档表
   一个 bundle 对应多个/错位文件,`resolve_bundle_file` 会撞上 `>1 文件` 守卫报错。
   → 解决方向：要么让数据侧把 trace 按 bundle 边界重切成单文件同步进 dev（**正在找同事同步,见下**）;
   要么这类表一律强制走 Phase 2 spark 重切;要么后端 bundleBucket 接受多文件/目录。
8. **dev 的 trace 表是空的**：`chaintable.trace.eth` 在 dev `chaintable_dev` 没有 live 文件（0 snapshot），
   所以 trace→contract 在 dev 跑是空跑（3/3 成功但 0 contract）。要测必须先同步 trace 进 dev。
9. **`wall_seconds` 不含 spark 时间**：编排器的计时 `t0` 在 spark 预过滤**之后**才起,所以汇总的墙钟
   不包含 spark job 跑的时间（spark 是一次性预处理,不是 per-bundle 的）。
10. **瞬时 flake 用 retry 吸收**：联调时见过 `BUILDER_FAILED` 偶发,重跑就好。默认 `retry=2` 能吸收;
    debug 脚本里设 `retry=0` 是为了把问题暴露出来抓证据。
11. **开放项：duckdb-go 是否实现 deduplicate**（Phase 1 小 bundle 路径）。若后端 duckdb-go 没实现
    `deduplicate` relation,小规模 dedup 会**静默 no-op**。需跟后端确认。
12. **S3 lifecycle 兜底未落地**：`spark_staging/` 前缀的「1 天过期」规则需要有 `s3:PutLifecycleConfiguration`
    权限的人去加。正常路径靠 `resolver.cleanup()` 删,这只是崩溃兜底。

---

## 10. 当前状态 & 待办

**已完成**：
- Phase 1 全链路（iceberg 解析 + 提交编排 + 重试 + 汇总）。
- Phase 2 spark 预过滤（operator→SQL filter + EMR 提交 + 按 bundle 重切）。
- deduplicate 支持（runner `dropDuplicates`,bundle 内去重）。
- 空 bundle 不报错（`NO_BUNDLE_FILE`）。
- dedup e2e 验证过：目标行数 == distinct(key),完全对得上。

**待办 / 阻塞**：
- trace→contract 真实跑通：dev trace 空 → **正在找同事同步 trace 进 dev**,需按 blockdb bundle 边界
  重切（每 bundle 一个对齐文件,不能照搬归档原始分片,否则撞 §9.6/9.7 的坑）。建议同步区间见下。
- 跟后端确认 duckdb-go 的 deduplicate（§9.11）。
- S3 `spark_staging/` 1 天 lifecycle（§9.12）。

**同步 trace 进 dev 的 bundle 区间**（发给同事用）：建议 `bundle 25235–25244`,**严格按 blockdb bundle
边界 `N → 高度 (N-1)*1000+1 .. N*1000` 重切,每 bundle 一个文件落到
`chaintable.trace.eth/data/bundle=N/`**,并让 block 表也同步到同一区间。

---

## 附：术语速查

| 词 | 意思 |
|---|---|
| bundle | 连续 1000 个 block 打成一包,bundle 回填的最小单位 |
| bundleBucket | 后端要的「该 bundle 源数据 parquet 的完整 S3 路径」 |
| trigger 表 / 源表 | 业务函数的输入数据表 |
| target 表 / 目标表 | 结果写回的表 |
| operator | filter / deduplicate 的过滤条件（substrait AST） |
| Phase 1 | 不走 spark,后端 duckdb-go 处理 |
| Phase 2 | 起 spark 预过滤再提交 |
| snapshot | iceberg 的「当前有效文件集」快照,排掉孤儿旧文件 |
| NO_BUNDLE_FILE | 空 bundle 哨兵,后端空写,不报错 |
| EMR-on-EKS | Spark 任务作为 Pod 跑在 EKS k8s 上的 EMR 形态 |
| 虚拟集群 | `chaintable-spark` / `h9nhipv4kga01bgjj8lv5dgi2`,提交 spark 任务的目标 |
