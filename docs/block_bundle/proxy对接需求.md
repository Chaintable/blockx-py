# bundle 回填 —— Proxy 对接需求

> 目的：blockx-py 的 bundle 回填功能要发布到 notebook 平台。发布后，**发布代码进程里所有对外 IO 都得走 proxy（UDS）**，不能再直连外部网络 / 直接拿 AWS 凭证。
> blockdb-py 已经把 blockdb 的 gRPC 连接接到 proxy 了（`PROXY_SOCKET_PATH` → `unix:<sock>`），对接同学有背景。本文列出 bundle 这边还有哪些 IO、哪些照搬 blockdb 即可、哪些是新情况需要一起定。

---

## 结论更新（最终方案，2026-06-15）—— 以本节为准

讨论后定调：**按内网处理，全部 IO 都走 proxy**（不再「S3/Glue/EMR 直连 AWS」）。对接同学会用 **Go** 把我这边每个 IO 操作重写成最小服务（读 S3 / 写临时目录 / iceberg 解析 / EMR 提交…），发布代码经 **UDS** 调它。下面第一~五节是当初的 IO 盘点与方案对比，作背景保留。

为此 blockx-py 已重构：把所有 boto3 / pyiceberg / EMR 调用收拢到一层 **`blockx/_internal/io.py`（`BundleIO`）**，业务模块只调 `current_io().<op>(...)`，不再直接碰 boto3/pyiceberg。将来切 proxy 只换一个 `BundleIO` 实现（`_ProxyIO`，已留占位），业务代码零改动。

**Go 服务要实现的最小契约 = `BundleIO` 的 7 个操作**（语义/签名见 `blockx/_internal/io.py` 顶部 docstring）：

| 操作 | 入参 → 出参 | 语义 | 现 LocalIO 实现 |
|---|---|---|---|
| `resolve_data_file` | `(table, lo_height, hi_height) -> str` | 返回该表当前 iceberg snapshot 里 `block_height` 落在闭区间 [lo,hi] 的那个 data 文件路径；0 文件→哨兵 `NO_BUNDLE_FILE`，>1→报错 | pyiceberg + Glue（含其内部 S3 metadata 读） |
| `put_object` | `(uri, bytes) -> None` | 写一个对象（runner.py / query.sql 到 staging） | boto3 s3 put_object |
| `list_objects` | `(prefix_uri) -> list[str]` | 列前缀下所有对象，**只需返回路径**（`s3://` uri 或裸 key），不需要 size/mtime/etag 等字段 | boto3 s3 list_objects_v2 分页 |
| `delete_prefix` | `(prefix_uri) -> None` | 删整个前缀（清理 staging） | boto3 s3 list+delete 批量 |
| `submit_spark_job` | `(name, entry_uri, args) -> job_id` | 提交一个 spark 过滤 job | emr-containers start_job_run |
| `describe_job` | `(job_id) -> {state, reason}` | 查 job 状态（轮询用） | emr-containers describe_job_run |
| `cancel_job` | `(job_id) -> None` | 取消 job（超时兜底） | emr-containers cancel_job_run |

> **`resolve_data_file` 只收高度区间、不收 bundle 号**（2026-06 解耦，commit 62310f8）：bundle 号 →
> 高度区间的换算（`bundle N → [(N-1)*1000+1, N*1000]`，bundle 0 → [0,0]）是 SDK 本地纯算术，在
> 边界**之上**由 `io.resolve_bundle_file(table, bundle_number)` 完成后再调本操作。**proxy 无需懂
> bundle 语义、也不会隐式回调 blockx。**
>
> **`list_objects` 只用路径**：SDK 拿到列表后只做「挑 `.parquet` 结尾 + 正则抠 `bundle=N`」，
> 不读 size/LastModified/ETag/StorageClass。Go 侧返回 `[]string` 即可，不必封装结构体。
> （未来若加「输出超 100GB 提前终止」的成本控制会用到 size，现无，可暂不带。）

**还要一起定的几点**：
1. **socket / 协议**：bundle 这层是「操作级」RPC（不是 blockdb 那种 gRPC 方法转发）。复用同一个 UDS、还是单独 socket？协议用 gRPC 还是别的？SDK 侧切换 env 暂定 `BLOCKX_BUNDLE_IO_PROXY`（故意和 blockdb 的 `PROXY_SOCKET_PATH` 分开，避免设了就误切到未实现的 ProxyIO），最终名以约定为准。
2. **部署/环境配置全归 proxy（已定）**：原则——SDK→proxy 的调用只带「每次调用的数据」（`s3://` URI、表名+高度、job 名/args、job id）；所有部署配置由 **Go proxy 侧持有**，不上 wire。
   - **bucket**：不单独传，藏在 SDK 拼好的 `s3://bucket/key` URI 里（staging 桶 = SDK env `BLOCKX_SPARK_STAGING`，默认 `s3://chaintable-emr/spark_staging`）；proxy 从 URI 取 bucket。
   - **EMR infra（image / executionRole / virtualClusterId / releaseLabel / logUri）**：proxy 自己配，`submit_spark_job` 只收 `(name, entry_uri, args)`，不带这些。
   - **spark executor sizing（instances / memory / cores / driver.cores）**：**也归 proxy 默认值**，不在 `submit_spark_job` 参数里；proxy 设一套合理的（建议比 SDK 的 dev 值大）默认即可，将来可按高度区间大小自动调。SDK 的 `io.py::_spark_submit_params` 那套（现 4 instances×8G×4 cores，env 可覆盖）只用于 LocalIO dev 直连，不约束 proxy。
   - **iceberg catalog/namespace/region + AWS region/凭证**：proxy 持有（当前 catalog=`lakehouse`、namespace=`chaintable_dev`、region=`ap-northeast-1`）；`resolve_data_file(table, lo, hi)` 不带 namespace。
3. **`NO_BUNDLE_FILE` 哨兵**：`resolve_data_file` 在高度区间内命中 0 文件时返回字符串 `"NO_BUNDLE_FILE"`（不是报错），Go 侧要保持同样语义。
4. **凭证**：Go 服务侧持有 AWS 凭证（S3/Glue/EMR），发布代码无凭证。
5. **超时/轮询策略留在 SDK**：`describe_job` 只回状态，轮询间隔/超时/超时即 cancel 的逻辑在 SDK（`spark_submit._wait_job`），Go 侧不用管。
6. **spark_runner.py 不在内**：它跑在 EMR 集群上、不在发布进程，归 EMR 自身出网。

---

## 一、IO 清单（发布代码进程里实际发生的对外调用）

| # | IO | 代码位置 | 现在怎么连 | 协议 | 类别 |
|---|----|---------|-----------|------|------|
| 1 | blockx 后端：coordinator / worker / sync-invoker | `blockx/_grpc_client/connection.py` | `grpc.insecure_channel(<dev k8s ELB>:80)` | **gRPC** | A |
| 2 | 读 iceberg data 文件 + spark staging 读/写/删 | `blockx/_internal/spark_submit.py`、pyiceberg 内部 | `boto3.client("s3")` / s3fs，用 dev 机 instance role | **AWS HTTPS (S3)** | B |
| 3 | 解析 bundle 文件路径（Glue 表 metadata） | `blockx/_internal/iceberg.py` | `pyiceberg.load_catalog(type=glue)` | **AWS HTTPS (Glue)** | B |
| 4 | 提交 / 轮询 / 取消 spark 过滤 job | `blockx/_internal/spark_submit.py` | `boto3.client("emr-containers")` | **AWS HTTPS (EMR-on-EKS)** | B |

**不在范围内**：`blockx/_internal/spark_runner.py` 里的 S3 读取是跑在 **EMR 集群上**的（不是发布代码进程），用的是 EMR execution role，归 SRE/EMR 自己的出网，不走我们这个 proxy。

> 注：#2 #3 #4 只在「数据量大到要 spark 预过滤」的路径才会触发（Phase 2/3）。最常见的小区间回填（Phase 1）只有 **#1 一条 IO**。

---

## 二、两类 IO 的对接策略

### 类别 A —— gRPC 到 blockx 后端（#1）：和 blockdb 完全同构，照搬即可

blockdb-py 的做法（`blockdb/_grpc_client/connection.py`）：

- 读到 env `PROXY_SOCKET_PATH` 时，gRPC target 从 `<host>:80` 换成 `unix:<sock>`；
- proxy 按 gRPC method path（`/<package>.<Service>/<Method>`）转发到对应后端；
- 一个 socket 承载所有 service。

blockx 这边照抄到 `connection.py` 即可，覆盖 coordinator / worker / sync-invoker 三个 channel。**这块基本零讨论**，对接同学只需在 proxy 里加上 blockx 后端这几个 service 的转发目标。

→ **要确认的**：proxy 是否已知道 blockx 后端（coordinator / worker / sync-invoker）的真实地址 + service/method path 前缀；要不要我把这几个 ELB 地址和 proto service 名给你。

### 类别 B —— AWS HTTPS API（#2 #3 #4）：blockdb 没碰过，这是主要讨论点

这三个不是 gRPC，是 boto3 / pyiceberg 发的 **AWS SDK HTTPS 请求**（S3、Glue、EMR-containers），blockdb 那套「gRPC over UDS」不直接适用。需要一起定怎么走。可选方案：

1. **HTTP forward proxy**：proxy 暴露一个 HTTP(S) 转发口，发布代码设 `HTTPS_PROXY`（boto3/pyiceberg 都认）指过去，proxy 转发到真实 AWS endpoint。改动最小（环境变量 + botocore Config 一处），但 proxy 要支持 AWS endpoint 的 HTTPS 转发。
2. **本地 endpoint 代理**：proxy 暴露 S3/Glue/EMR 的本地 `endpoint_url`，发布代码把 boto3/pyiceberg 的 endpoint 指到 proxy，proxy 做白名单 + 鉴权后转发。
3. **AWS 操作挪出发布代码**：bundle 路径解析（Glue/iceberg）和 EMR 提交都改由平台/后端代做，发布代码只发 task。最干净、最符合「发布代码零外网零凭证」，但改动最大、要后端配合。

→ **核心待定问题**：发布环境**允不允许发布代码直接发 AWS API**？多半不允许（这正是 proxy 的初衷）。不允许 → 类别 B 必须走 1 / 2 / 3 其中之一，请对接同学给倾向。

---

## 三、凭证问题（独立于"怎么连"，必须一起定）

现在 #2 #3 #4 全靠 **dev 机 instance role** 自带的 Glue + S3 + EMR 权限。发布到平台后，发布代码进程**大概率没有、也不该有**这些 IAM 权限。

→ **要确认的**：类别 B 的 AWS 凭证由谁持有？
- 平台给发布代码注入临时 role（发布代码仍直接签名请求）？还是
- 凭证只在 proxy 侧、发布代码完全无凭证（对应方案 2/3）？

这个答案基本决定类别 B 走哪个方案。

---

## 四、我这边要改的（blockx-py）

1. **`connection.py` 加 UDS 分支**（照搬 blockdb）：读 `PROXY_SOCKET_PATH` 时 coordinator/worker/sync-invoker 三个 channel 改走 `unix:<sock>`。— 类别 A，低成本，可以先做。
2. **收敛 AWS client 创建**：现在 `boto3.client(...)` 散在 `iceberg.py` / `spark_submit.py` 各处，先抽成一个工厂（统一 region / endpoint / Config / 凭证入口），这样无论类别 B 最后选哪个方案，只改一处就能接 proxy。
3. region / endpoint / 凭证全部改成可由 env 注入，去掉对 dev 机 instance role 的隐式依赖。

第 1 项不依赖讨论结果，可以先落。第 2/3 项做成"可注入"的形态后，等类别 B 方案定了再接具体 proxy 配置。

---

## 五、和对接同学要对齐的清单（TL;DR）

1. 类别 A（gRPC）：我照 blockdb 那套接 `PROXY_SOCKET_PATH` 即可，你那边给 blockx 后端的转发目标 —— 对吗？需要我给 ELB 地址 + service 名吗？
2. 类别 B（S3/Glue/EMR）：发布代码到底**能不能直发 AWS API**？不能的话走方案 1（HTTP proxy）/ 2（本地 endpoint）/ 3（挪到后端）哪个？
3. 凭证：类别 B 的 AWS 凭证谁持有 —— 平台注入临时 role，还是只在 proxy 侧、发布代码无凭证？
4. 边界确认：EMR job 内部（spark_runner，跑在集群上）的出网不归这个 proxy，对吗？
