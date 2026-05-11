# 给 blockx：operator task 联调失败 repro

## 现状

- **早上**（约 1 小时前）这两份 task（`filter` / `deduplicate`）都跑通了，target 行数和预期完全一致：
  - `filter(value > 0)`：source 5 行 → target 3 行（恰好 value>0 的子集）
  - `deduplicate(block_id)`：source 5 行（block_id 全相同）→ target 1 行
- **现在**用**完全相同的 SDK 代码 / 完全相同的 task JSON**，blockx 直接返回：

  ```
  state: "FAILED"
  result.execute_result.failure_code: "BUILDER_FAILED"
  ```

  - `dt ≈ 0.01s`，秒回，几乎没经过任何执行
  - `plugin_results = []`（没到任何 plugin 阶段就挂了）
  - 没有 error message / detail 字段返回
- **关键**：去掉 `operator` 字段、只发原本就跑通过的 baseline 也是 `BUILDER_FAILED`，所以不一定是 operator 问题，可能是 BlockTableCallConfig / ResultHandler 解析阶段挂的。请帮忙到服务端 log 里捞一下这个 task_id 对应的具体错误。

dev2 环境信息：
- coordinator: `172.24.163.216:8080`
- blockdb host: `172.24.163.216`
- 源表 `chaintable.trace.eth`：5 行，schema 没动（`id/_updated_at/type/tx_id/to_addr/block_timestamp/from_addr/block_height/block_id/value`）
- 目标表 `token.token_transfer.eth`：schema 没动（`id/block_height/block_timestamp/block_id/token_id/from_addr/to_addr/value/tx_id`）

---

## 关于 base_schema.names 顺序

之前你给的示例 JSON 里 `base_schema.names = ["tx_id","name","from_addr","value"]`，
我 SDK 现在生成的是**链上首次出现顺序**（filter 表达式里的列先出现 → 然后 dedup keys
顺序）。比如同样这段代码：

```python
operator = (
    filter(
        (Column('value') > 0) &
        ((Column('name') == 'Transfer') | (Column('name') == 'Deposit'))
    )
    .deduplicate(Column('tx_id'), Column('from_addr'))
)
```

我会生成 `base_schema.names = ["value","name","tx_id","from_addr"]`，相应所有
`selection.struct_field.field` 下标都按这个 names 数组重新算。**和你示例语义完全等价**
（每个 field 指向的列相同），只是 names 数组排列不同。

⚠️ **请确认你们解释器是按 `base_schema.names` 数组动态映射列名的**（任何顺序都行），
**不是按你示例里的固定顺序硬编码**。早上跑通的事实说明你们应该是动态映射的，但既然
现在又挂了，确认一下这点。

---

## CASE A — operator = filter(Column('value') > 0)

完整 task JSON（SDK 现在发给 worker.SubmitTask 的内容，逐字节就是这个）：

```json
{
  "task_id": "14da83f722234d6d8ac8003fd2456c59",
  "functionCallConfig": {
    "type": "BlockTableCallConfig",
    "config": {
      "block": {
        "id": "0x66beb7daf7d9897c228a58e3b50f8da62a22adca06f7805ba9728c0eec036dff",
        "height": 24977906,
        "timestamp": 1704067204
      },
      "triggerSources": [
        {
          "table": "chaintable.trace.eth",
          "functionId": "",
          "code": {
            "sourceCode": "def trace_to_token_transfer(record, chain_id):\n    addr_eeee = \"0x000000000000000000000000000000000000EEEE\"\n    raw_v = record.get('value')\n    try:\n        v = float(raw_v) if raw_v not in (None, \"\") else 0.0\n    except (TypeError, ValueError):\n        v = 0.0\n    return dict(\n        id=record['id'],\n        token_id=addr_eeee,\n        from_addr=record.get('from_addr'),\n        to_addr=record.get('to_addr'),\n        value=v,\n        tx_id=record.get('tx_id') or '0x',\n    )\n\n_ = trace_to_token_transfer\n"
          },
          "params": ["${chaintable.trace.eth}", "eth"],
          "operator": {
            "relations": [
              {
                "read": {
                  "common": {"direct": {}},
                  "base_schema": {"names": ["value"]},
                  "named_table": {"names": ["source_table"]}
                }
              },
              {
                "filter": {
                  "common": {"direct": {}},
                  "input": {"relation_id": 0},
                  "condition": {
                    "scalar_function": {
                      "function_reference": "gt",
                      "arguments": [
                        {"selection": {"direct_reference": {"struct_field": {"field": 0}}}},
                        {"literal": {"i32": 0}}
                      ]
                    }
                  }
                }
              }
            ]
          }
        }
      ]
    }
  },
  "resultHandler": {
    "type": "BlockWriteResultHandler",
    "config": {
      "targetTable": "token.token_transfer.eth",
      "block": {
        "id": "0x66beb7daf7d9897c228a58e3b50f8da62a22adca06f7805ba9728c0eec036dff",
        "height": 24977906,
        "timestamp": 1704067204
      }
    }
  }
}
```

期望行为：source 5 行 → operator filter 留下 3 行 → 进 function → 写 3 行到 target。
早上跑就是这样，现在 `BUILDER_FAILED`。

---

## CASE B — operator = deduplicate(Column('block_id'))

完整 task JSON：

```json
{
  "task_id": "6da605a65ca84403831fc64a3e3922b4",
  "functionCallConfig": {
    "type": "BlockTableCallConfig",
    "config": {
      "block": {
        "id": "0x66beb7daf7d9897c228a58e3b50f8da62a22adca06f7805ba9728c0eec036dff",
        "height": 24977906,
        "timestamp": 1704067204
      },
      "triggerSources": [
        {
          "table": "chaintable.trace.eth",
          "functionId": "",
          "code": {
            "sourceCode": "def trace_to_token_transfer(record, chain_id):\n    addr_eeee = \"0x000000000000000000000000000000000000EEEE\"\n    raw_v = record.get('value')\n    try:\n        v = float(raw_v) if raw_v not in (None, \"\") else 0.0\n    except (TypeError, ValueError):\n        v = 0.0\n    return dict(\n        id=record['id'],\n        token_id=addr_eeee,\n        from_addr=record.get('from_addr'),\n        to_addr=record.get('to_addr'),\n        value=v,\n        tx_id=record.get('tx_id') or '0x',\n    )\n\n_ = trace_to_token_transfer\n"
          },
          "params": ["${chaintable.trace.eth}", "eth"],
          "operator": {
            "relations": [
              {
                "read": {
                  "common": {"direct": {}},
                  "base_schema": {"names": ["block_id"]},
                  "named_table": {"names": ["source_table"]}
                }
              },
              {
                "deduplicate": {
                  "common": {"direct": {}},
                  "input": {"relation_id": 0},
                  "keys": [
                    {"selection": {"direct_reference": {"struct_field": {"field": 0}}}}
                  ]
                }
              }
            ]
          }
        }
      ]
    }
  },
  "resultHandler": {
    "type": "BlockWriteResultHandler",
    "config": {
      "targetTable": "token.token_transfer.eth",
      "block": {
        "id": "0x66beb7daf7d9897c228a58e3b50f8da62a22adca06f7805ba9728c0eec036dff",
        "height": 24977906,
        "timestamp": 1704067204
      }
    }
  }
}
```

期望行为：source 5 行（block_id 全相同）→ dedup → 1 行 → 进 function → 写 1 行。
早上跑就是这样，现在 `BUILDER_FAILED`。

---

## 想从你们那边拿到的

1. 这两个 task_id（`14da83f722234d6d8ac8003fd2456c59` / `6da605a65ca84403831fc64a3e3922b4`）在服务端 log 里 **BUILDER_FAILED 的具体错误信息**，前端只看到 enum，定位不到原因。
2. 确认 `base_schema.names` 是按数组动态映射列名（任何顺序都行），还是按你给的示例固定顺序硬编码。
3. 如果是有什么字段约定改了（functionCallConfig.type 串、handler.type 串、operator 嵌套位置等），同步一下。
