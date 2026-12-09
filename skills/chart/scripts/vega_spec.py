# -*- coding: utf-8 -*-
"""Vega-Lite 轻量 spec 校验与数据注入。

模型输出开放的声明式 Vega-Lite spec（mark/encoding/layer/facet），不含 data、
不含业务数据值（布局数字如 width/maxbins 合法）。本模块做两层校验：
1. 轻量结构校验：mark 合法取值、有 encoding 或含 layer/facet 结构；
2. field 存在性：递归遍历 spec 中所有 encoding.field，必须存在于 result.columns
   （这是『编字段名』的主要失败模式，也是唯一保留的封闭约束——只约束数据，不约束图型）。

校验通过后：
- 行转对象注入 spec["data"] = {"values": values}
- 注入自适应宽度（width="container"）、默认高度与统一现代配色主题

失败返回 None，前端走 ECharts renderChart 自动兜底。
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

# 默认现代主题配置（不覆盖模型显式声明的 config）
_DEFAULT_CONFIG = {
    "view": {"stroke": None},
    "range": {
        "category": [
            "#4a6cf7", "#10b981", "#f59e0b", "#ef4444",
            "#8b5cf6", "#06b6d4", "#ec4899", "#64748b",
        ]
    },
    "axis": {
        "gridColor": "#eef0f5",
        "domainColor": "#d8dae2",
        "tickColor": "#d8dae2",
        "labelFontSize": 11,
        "titleFontSize": 12,
        "labelLimit": 140,
    },
    "legend": {
        "orient": "top",
        "labelFontSize": 11,
        "titleFontSize": 12,
    },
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



_CN_TITLES = {
    "value": "指标数值",
    "sales_amount": "销售额",
    "sales_orders": "订单数",
    "sales_qty": "销售数量",
    "purchase_amount": "采购额",
    "purchase_orders": "采购订单数",
    "inventory_qty": "库存量",
    "customer_region": "客户区域",
    "supplier_region": "供应商区域",
    "material": "物料",
    "material_code": "物料编码",
    "customer": "客户",
    "supplier": "供应商",
    "order_date": "日期",
    "order_week": "周",
    "order_month": "月份",
    "warehouse": "仓库",
    "channel": "销售渠道",
}


_LABELS_CACHE: dict = {"labels": {}, "ts": 0.0}


def _get_cn_titles() -> dict[str, str]:
    """通过 datasvc HTTP API（/q/semantic/labels）动态读取中文名并缓存 60s，兜底 _CN_TITLES，彻底不 import nlsql。"""
    import json
    import os
    import time
    import urllib.request

    merged = dict(_CN_TITLES)
    now = time.time()
    if now - _LABELS_CACHE["ts"] < 60.0 and _LABELS_CACHE["ts"] > 0:
        merged.update(_LABELS_CACHE["labels"])
        return merged
    durl = os.environ.get("DATASVC_URL", "http://127.0.0.1:8005").rstrip("/")
    try:
        with urllib.request.urlopen(f"{durl}/q/semantic/labels", timeout=2.0) as resp:
            data = json.loads(resp.read().decode("utf-8")) or {}
            lbls = data.get("labels") or {}
            if isinstance(lbls, dict):
                _LABELS_CACHE["labels"] = lbls
                merged.update(lbls)
    except Exception:  # noqa: BLE001
        merged.update(_LABELS_CACHE["labels"])
    finally:
        _LABELS_CACHE["ts"] = now
    return merged


def _apply_cn_titles(node, titles: dict[str, str] | None = None) -> None:
    """递归为缺少显式 title 的已知英文字段补全中文坐标轴/图例标题。"""
    if titles is None:
        titles = _get_cn_titles()
    if isinstance(node, dict):
        enc = node.get("encoding")
        if isinstance(enc, dict):
            for ch, spec_ch in enc.items():
                if isinstance(spec_ch, dict):
                    f = spec_ch.get("field")
                    if isinstance(f, str) and f in titles and "title" not in spec_ch:
                        spec_ch["title"] = titles[f]
                elif isinstance(spec_ch, list):
                    for item in spec_ch:
                        if isinstance(item, dict):
                            f = item.get("field")
                            if isinstance(f, str) and f in titles and "title" not in item:
                                item["title"] = titles[f]
        for key in ("layer", "facet", "spec", "concat", "vconcat", "hconcat", "repeat"):
            child = node.get(key)
            if isinstance(child, dict):
                _apply_cn_titles(child, titles)
            elif isinstance(child, list):
                for c in child:
                    _apply_cn_titles(c, titles)
    elif isinstance(node, list):
        for c in node:
            _apply_cn_titles(c, titles)




def _apply_quant_formats(node) -> None:
    """为定量坐标轴自动补全千分位数字格式化，提升可读性。"""
    if isinstance(node, dict):
        enc = node.get("encoding")
        if isinstance(enc, dict):
            for ch in ("x", "y"):
                spec_ch = enc.get(ch)
                if isinstance(spec_ch, dict) and spec_ch.get("type") == "quantitative":
                    ax = dict(spec_ch.get("axis") or {})
                    ax.setdefault("format", ",.2~f")
                    spec_ch["axis"] = ax
            tt = enc.get("tooltip")
            if isinstance(tt, list):
                for item in tt:
                    if isinstance(item, dict) and item.get("type") == "quantitative":
                        item.setdefault("format", ",.2~f")
        for key in ("layer", "facet", "spec", "concat", "vconcat", "hconcat", "repeat"):
            child = node.get(key)
            if isinstance(child, dict):
                _apply_quant_formats(child)
            elif isinstance(child, list):
                for c in child:
                    _apply_quant_formats(c)
    elif isinstance(node, list):
        for c in node:
            _apply_quant_formats(c)


def _ensure_tooltips(node) -> None:
    """递归为每个 mark 开启 tooltip（并给无 point 的 line 补 point），确保双轴/单图悬停必有数值提示。"""
    if isinstance(node, dict):
        mk = node.get("mark")
        if isinstance(mk, str):
            mobj: dict = {"type": mk, "tooltip": True}
            if mk in ("line", "area"):
                mobj["point"] = True
            node["mark"] = mobj
        elif isinstance(mk, dict):
            mk = dict(mk)
            mk.setdefault("tooltip", True)
            if mk.get("type") in ("line", "area") and "point" not in mk:
                mk["point"] = True
            node["mark"] = mk
        for key in ("layer", "facet", "spec", "concat", "vconcat", "hconcat", "repeat"):
            child = node.get(key)
            if isinstance(child, dict):
                _ensure_tooltips(child)
            elif isinstance(child, list):
                for c in child:
                    _ensure_tooltips(c)
    elif isinstance(node, list):
        for c in node:
            _ensure_tooltips(c)


def _apply_defaults(out: dict) -> None:
    """注入自适应宽度、默认高度与统一配色主题（保留模型显式配置）。"""
    is_compound = any(k in out for k in ("facet", "concat", "hconcat", "vconcat", "repeat"))
    if not is_compound:
        out.setdefault("width", "container")
        out.setdefault("height", 260)
        out.setdefault("autosize", {"type": "fit", "contains": "padding"})

    cfg = dict(out.get("config") or {})
    for k, v in _DEFAULT_CONFIG.items():
        if k not in cfg:
            cfg[k] = v
        elif isinstance(v, dict) and isinstance(cfg[k], dict):
            merged = dict(v)
            merged.update(cfg[k])
            cfg[k] = merged
    out["config"] = cfg
    _apply_cn_titles(out)
    _ensure_tooltips(out)
    _apply_quant_formats(out)


def validate_inject_detail(spec: dict, result: dict) -> tuple[dict | None, str]:
    """校验 Vega-Lite spec 并注入数据，返回 (injected_spec_or_None, error_message)。"""
    if not result or not result.get("columns") or not result.get("rows"):
        msg = "查询结果为空（无 columns 或 rows），无法注入图表数据"
        logger.warning("validate_inject: %s", msg)
        return None, msg
    err = _validate_structure(spec)
    if err:
        logger.warning("validate_inject: 结构校验失败: %s", err)
        return None, err
    columns = set(result["columns"])
    fields: list = []
    _collect_fields(spec, fields)
    if not fields:
        msg = "spec 中未找到任何 encoding.field，请指定要绑定的结果列名"
        logger.warning("validate_inject: %s", msg)
        return None, msg
    missing = [f for f in fields if f not in columns]
    if missing:
        msg = f"field 不存在于结果列 {sorted(columns)}: {missing}"
        logger.warning("validate_inject: %s", msg)
        return None, msg
    values = [dict(zip(result["columns"], r)) for r in result["rows"]]
    out = dict(spec)
    out["data"] = {"values": values}
    _apply_defaults(out)
    logger.info("validate_inject: 校验通过，注入 %d 行数据，fields=%s", len(values), fields)
    return out, ""


def validate_inject(spec: dict, result: dict) -> dict | None:
    """校验 Vega-Lite spec 并注入数据（兼容返回 dict | None）。"""
    injected, _ = validate_inject_detail(spec, result)
    return injected
