# -*- coding: utf-8 -*-
"""Vega-Lite 轻量 spec 校验与数据注入。

模型输出开放的声明式 Vega-Lite spec（mark/encoding/layer/facet），不含 data、
不含业务数据值（布局数字如 width/maxbins 合法）。本模块做两层校验：
1. 轻量结构校验：mark 合法取值、有 encoding 或含 layer/facet 结构；
2. field 存在性：递归遍历 spec 中所有 encoding.field，必须存在于 result.columns
   （这是『编字段名』的主要失败模式，也是唯一保留的封闭约束——只约束数据，不约束图型）。

校验通过后做行转对象注入（rows 是二维数组，Vega-Lite data.values 要求对象数组）：
    values = [dict(zip(result["columns"], r)) for r in result["rows"]]
    spec["data"] = {"values": values}

失败返回 None，前端走原 renderChart 兜底。
"""
from __future__ import annotations

import logging

logger = logging.getLogger("agent.chart")

# Vega-Lite 常用 mark 取值（开放集合的常见子集，用于结构校验；未列出的 mark 不拒绝，
# 交给渲染器报错回退——图型不枚举是本设计的核心）
_KNOWN_MARKS = {
    "bar", "line", "point", "circle", "square", "tick", "area", "rect",
    "arc", "rule", "text", "trail", "geoshape",
}


def _collect_fields(node, fields: list) -> None:
    """递归收集 spec 中所有 encoding.field 值（含 layer/facet/spec 嵌套）。"""
    if isinstance(node, dict):
        enc = node.get("encoding")
        if isinstance(enc, dict):
            for v in enc.values():
                if isinstance(v, dict) and isinstance(v.get("field"), str):
                    fields.append(v["field"])
                elif isinstance(v, list):
                    for item in v:
                        if isinstance(item, dict) and isinstance(item.get("field"), str):
                            fields.append(item["field"])
        for key in ("layer", "facet", "spec", "concat", "vconcat", "hconcat", "repeat"):
            child = node.get(key)
            if isinstance(child, dict):
                _collect_fields(child, fields)
            elif isinstance(child, list):
                for c in child:
                    _collect_fields(c, fields)
    elif isinstance(node, list):
        for c in node:
            _collect_fields(c, fields)


def _validate_structure(spec: dict) -> str | None:
    """轻量结构校验，返回错误信息或 None。"""
    if not isinstance(spec, dict):
        return "spec 必须是 JSON 对象"
    if "data" in spec:
        return "spec 不得包含 data 字段（数据由系统注入）"
    has_mark = isinstance(spec.get("mark"), (str, dict))
    has_layer = isinstance(spec.get("layer"), list) and spec["layer"]
    has_facet = isinstance(spec.get("facet"), dict)
    has_concat = any(isinstance(spec.get(k), list) and spec.get(k) for k in ("concat", "vconcat", "hconcat"))
    if not (has_mark or has_layer or has_facet or has_concat):
        return "spec 必须含 mark、layer、facet 或 concat 之一"
    if has_mark and isinstance(spec.get("mark"), str) and spec["mark"] not in _KNOWN_MARKS:
        # 未知 mark 不硬拒（图型开放），仅记录日志交渲染器裁决
        logger.info("vega spec 使用非常见 mark=%s，交渲染器裁决", spec.get("mark"))
    if has_layer:
        for i, sub in enumerate(spec["layer"]):
            if not isinstance(sub, dict) or not ("mark" in sub or "layer" in sub):
                return f"layer[{i}] 必须是含 mark 或嵌套 layer 的对象"
    return None


def validate_inject(spec: dict, result: dict) -> dict | None:
    """校验 Vega-Lite spec 并注入数据。

    Args:
        spec: 模型产出的 Vega-Lite spec（不含 data）
        result: 查询结果 {columns: [...], rows: [[...], ...]}

    Returns:
        校验通过：返回注入 data.values 后的完整 spec（行已转对象）
        校验失败：返回 None（前端走原 renderChart 兜底）
    """
    if not result or not result.get("columns") or not result.get("rows"):
        logger.warning("validate_inject: result 为空（columns=%s rows=%s），无法注入数据",
                       bool(result and result.get("columns")), bool(result and result.get("rows")))
        return None
    err = _validate_structure(spec)
    if err:
        logger.warning("validate_inject: 结构校验失败: %s", err)
        return None
    columns = set(result["columns"])
    fields: list = []
    _collect_fields(spec, fields)
    if not fields:
        logger.warning("validate_inject: spec 中未找到任何 encoding.field")
        return None
    missing = [f for f in fields if f not in columns]
    if missing:
        logger.warning("validate_inject: field 不存在于结果列 %s: %s", sorted(columns), missing)
        return None
    # 行转对象注入（rows 是二维数组，Vega-Lite 要求对象数组）
    values = [dict(zip(result["columns"], r)) for r in result["rows"]]
    out = dict(spec)
    out["data"] = {"values": values}
    logger.info("validate_inject: 校验通过，注入 %d 行数据，fields=%s", len(values), fields)
    return out
