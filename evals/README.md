# AI 写 SDK 代码评测

出题让 AI 写 Chaintable 代码，自动判断对错，用来衡量 skill（`skills/chaintable-sdk/SKILL.md`）和文档对 AI 有没有用。

共 15 道题（`tasks.py`）：6 道 Function 题，9 道 Notebook 题。每题都针对一个 AI 常犯的错，例如在 Function 里写表、读数据时不带区块、`call_many` 一次超过 10 个、Bundle 编号算错、表类型用错、用已删除的旧名字。

## 怎么判分

- **静态检查（所有题）**：代码能解析；Function 里没有用 Function 不能用的接口。
- **Function 题**：把代码提交到 Function 调试引擎，用真实链上数据（`fixtures/` 里的 `chain.event.eth` 行）跑一次，返回值必须和标准答案一致。调试引擎不保存、不写任何数据。
- **Notebook 题**：在本地沙箱（`sandbox.py`）里运行。所有会访问服务端的 SDK 调用都被替换成记录器：先按真实 SDK 的函数签名检查参数，再记下来，返回假数据。网络连接被禁用。运行完后，按题目检查记下的调用，例如 Pipeline 的 `requires`、`backfill` 的区间、`submit` 的集群。

## 准备

```bash
python3.12 -m venv .venv
.venv/bin/pip install -e . \
  "blockdb-py @ git+https://github.com/Chaintable/blockdb-py.git@main" \
  "leafage-py @ git+https://github.com/Chaintable/leafage-py.git@main" \
  "chaintable-py @ git+https://github.com/Chaintable/chaintable-py.git@main"
```

还需要：

- `chaintable` 命令行已登录，Function 题靠它调用调试引擎。
- 答题用的 AI 编码命令行已登录，路径放在环境变量 `EVAL_AGENT` 里。它要支持 `-p` 非交互模式，以及 `run.py` 里用到的参数（`--tools`、`--output-format stream-json` 等）。

## 运行

```bash
# 检查 skill 里的示例代码：Notebook 示例在沙箱里跑，Function 示例做静态检查
.venv/bin/python evals/run.py --check-skill

# 只给参考答案判分，检查评测本身没坏，不调用 AI；--offline 不调用调试引擎
.venv/bin/python evals/run.py --reference

# 让 AI 答题：默认全部题目，对比"只有文档"和"文档 + skill"两种条件
.venv/bin/python evals/run.py --model sonnet

# 指定题目和条件
.venv/bin/python evals/run.py --tasks fn_token_amount,nb_call_many_chunked --variants none,docs,skill

# 改了判分以后，给上次的答案重新判分，不再调用 AI
.venv/bin/python evals/run.py --regrade evals/results/<时间>
```

三种条件：

| 条件 | AI 能看到什么 |
| --- | --- |
| `none` | 只有题目 |
| `docs` | 题目 + 线上文档全文（`docs.chaintable.com/llms-full.txt`） |
| `skill` | 题目 + 线上文档全文 + 本仓库的 `chaintable-sdk` skill |

每次答题都在仓库外的临时目录里进行，AI 只有文件读写工具，不能执行命令、不能上网。结果写到 `evals/results/<时间>/`：`summary.md` 是总表，每道题一个目录，里面有题目、AI 的答案、对话记录和判分详情。

用 sonnet 答一题约 0.1 美元，跑完两种条件约 4 美元。

CI（`.github/workflows/evals.yml`）在每个 PR、合并到 main 和每周一跑 `--check-skill` 和 `--reference --offline`，SDK 改了接口导致 skill 示例或参考答案跑不通时会报错。

## 加题

1. 在 `tasks.py` 的 `TASKS` 里加一条：Function 题写 `inputs` 和 `expected`；Notebook 题写一个检查函数 `check`。
2. 在 `reference/` 里放参考答案，文件名为题目 id。
3. 跑 `evals/run.py --reference`，确认参考答案通过。

题目里只用 `chaintabledev` 下的 ID。评测不写任何表：Function 题跑在调试引擎上，Notebook 题跑在沙箱里。

`fixtures/` 里的事件行取自线上 `chain.event.eth`。线上只保留最近一段时间的区块，所以以后重新取数据时，要选最近的区块。
