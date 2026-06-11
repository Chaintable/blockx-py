"""operator AST → Spark SQL（Phase 2 spark 过滤用）。

`blockdb.operator` 的 `to_dict()` 是 substrait 子集：
    {"relations": [
        {"read":   {"base_schema": {"names": [...]}, ...}},
        {"filter": {"condition": <scalar_function 树>}},
        {"deduplicate": {"keys": [<selection>, ...]}},
    ]}

两个 operator step 映射到 spark 的不同机制：
- filter → `operator_to_where` 翻成 SQL WHERE（多个 filter 用 AND 串），进 SELECT。
- deduplicate → `operator_dedup_keys` 抽出 key 列名，runner 用 `df.dropDuplicates(keys)`
  应用（语义 = spark drop_duplicates：按 key 任意保留一条；后端 spark 也是这逻辑）。
  所以 `operator_to_where` 见到 deduplicate **直接跳过**（不翻 SQL，由 runner 处理）。

约定 / 限制：
- selection.struct_field.field 是 read.base_schema.names 的下标 → 列名（反引号引用）。
- 比较算子 equal/not_equal/lt/lte/gt/gte，逻辑 and/or/not。
- 字面量 i32/i64/fp64/string/boolean/binary/null；string 单引号转义防注入。
- 与 None 比较（null 字面量）翻成 IS NULL / IS NOT NULL。
"""

_CMP_SQL = {
    "equal": "=",
    "not_equal": "<>",
    "lt": "<",
    "lte": "<=",
    "gt": ">",
    "gte": ">=",
}
_LOGICAL_SQL = {"and": "AND", "or": "OR"}


def _as_dict(operator):
    """operator 可能是 Operator 对象（有 .to_dict()）或已经是 substrait dict。"""
    return operator.to_dict() if hasattr(operator, "to_dict") else operator


def _quote_col(name) -> str:
    if not isinstance(name, str) or "`" in name:
        raise ValueError(f"非法列名: {name!r}")
    return f"`{name}`"


def _literal_sql(lit: dict) -> str:
    if "i32" in lit:
        return str(int(lit["i32"]))
    if "i64" in lit:
        return str(int(lit["i64"]))
    if "fp64" in lit:
        return repr(float(lit["fp64"]))
    if "boolean" in lit:
        return "TRUE" if lit["boolean"] else "FALSE"
    if "string" in lit:
        return "'" + str(lit["string"]).replace("'", "''") + "'"
    if "binary" in lit:
        return "X'" + str(lit["binary"]) + "'"
    if "null" in lit:
        return "NULL"
    raise ValueError(f"不支持的字面量: {lit}")


def _is_null_literal(node) -> bool:
    return isinstance(node, dict) and "null" in node.get("literal", {})


def _node_to_sql(node: dict, names: list) -> str:
    if "literal" in node:
        return _literal_sql(node["literal"])
    if "selection" in node:
        field = node["selection"]["direct_reference"]["struct_field"].get("field")
        if not isinstance(field, int) or field < 0 or field >= len(names):
            raise ValueError(f"selection field 下标越界: {field}（names={names}）")
        return _quote_col(names[field])
    if "scalar_function" in node:
        sf = node["scalar_function"]
        ref = sf.get("function_reference")
        args = sf.get("arguments", [])
        if ref in _CMP_SQL:
            if len(args) != 2:
                raise ValueError(f"{ref} 需要 2 个参数，得到 {len(args)}")
            # 与 NULL 比较 → IS [NOT] NULL（col = NULL 在 SQL 里恒为 NULL，是 bug）
            if ref in ("equal", "not_equal") and _is_null_literal(args[1]):
                col = _node_to_sql(args[0], names)
                return f"({col} IS {'NOT ' if ref == 'not_equal' else ''}NULL)"
            left = _node_to_sql(args[0], names)
            right = _node_to_sql(args[1], names)
            return f"({left} {_CMP_SQL[ref]} {right})"
        if ref in _LOGICAL_SQL:
            if len(args) != 2:
                raise ValueError(f"{ref} 需要 2 个参数，得到 {len(args)}")
            left = _node_to_sql(args[0], names)
            right = _node_to_sql(args[1], names)
            return f"({left} {_LOGICAL_SQL[ref]} {right})"
        if ref == "not":
            if len(args) != 1:
                raise ValueError(f"not 需要 1 个参数，得到 {len(args)}")
            return f"(NOT {_node_to_sql(args[0], names)})"
        raise ValueError(f"不支持的 function_reference: {ref}")
    raise ValueError(f"不支持的 condition 节点: {node}")


def _read_names(relations) -> list:
    for rel in relations:
        if "read" in rel:
            return rel["read"].get("base_schema", {}).get("names", []) or []
    return []


def operator_to_where(operator) -> str:
    """operator(Operator 或 substrait dict) → SQL WHERE 子句（不含 WHERE 关键字）。

    只翻 filter step；无 filter 返回 ""（调用方据此不加过滤）。deduplicate step 跳过，
    由 `operator_dedup_keys` + runner 的 dropDuplicates 处理。
    """
    d = _as_dict(operator)
    relations = d.get("relations", []) if isinstance(d, dict) else []
    names = _read_names(relations)

    conditions = []
    for rel in relations:
        if "filter" in rel:
            cond = rel["filter"].get("condition")
            if cond:
                conditions.append(_node_to_sql(cond, names))
        # deduplicate / read 等其它 relation 在这里跳过

    if not conditions:
        return ""
    if len(conditions) == 1:
        return conditions[0]
    return " AND ".join(conditions)


def operator_dedup_keys(operator) -> list:
    """operator → deduplicate 的 key 列名列表（无 deduplicate step 返回 []）。

    runner 用这些列名 `df.dropDuplicates(["bundle"] + keys)` 做 bundle 内去重。
    多个 deduplicate step 暂不支持（语义会叠加，业务也用不到）→ 抛 NotImplementedError。
    """
    d = _as_dict(operator)
    relations = d.get("relations", []) if isinstance(d, dict) else []
    names = _read_names(relations)

    dedups = [rel["deduplicate"] for rel in relations if "deduplicate" in rel]
    if not dedups:
        return []
    if len(dedups) > 1:
        raise NotImplementedError("多个 deduplicate step 暂不支持，请合并成一个")

    keys = []
    for k in dedups[0].get("keys", []):
        field = k.get("selection", {}).get("direct_reference", {}).get(
            "struct_field", {}
        ).get("field")
        if not isinstance(field, int) or field < 0 or field >= len(names):
            raise ValueError(f"deduplicate key field 下标越界: {field}（names={names}）")
        keys.append(names[field])
    if not keys:
        raise ValueError("deduplicate step 没有 key 列")
    return keys
