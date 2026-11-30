"""data-analysis 技能实现：基于 artifact_ref 的确定性分布诊断、异常检测与双期归因拆解。"""

from __future__ import annotations

import math
import os
import statistics
import sys


def _load_artifact(ref: str, ctx: dict | None) -> dict:
    ref = (ref or "").strip()
    if not ref:
        return {"ok": False, "error": "artifact_ref 不能为空"}
    cached = ((ctx or {}).get("artifact_results") or {}).get(ref)
    if cached is not None:
        return cached
    sys.path.insert(0, os.path.join(
        os.path.dirname(os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))),
        "skills", "data-query", "scripts",
    ))
    from data_query import _get
    try:
        return _get(f"/q/artifact/{ref}", {})
    except Exception as e:  # noqa: BLE001
        return {"ok": False, "error": f"读取 artifact 失败: {e}"}


def _pick_cols(cols: list[str], rows: list[list], dim_col: str, value_col: str) -> tuple[int, int, str]:
    if not cols or not rows:
        return -1, -1, "结果集为空"
    num_idxs = []
    dim_idxs = []
    for i, _ in enumerate(cols):
        sample = [r[i] for r in rows[:10] if i < len(r) and r[i] is not None and r[i] != ""]
        if sample and all(isinstance(v, (int, float)) and not isinstance(v, bool) for v in sample):
            num_idxs.append(i)
        else:
            dim_idxs.append(i)
    if value_col:
        if value_col not in cols:
            return -1, -1, f"数值列 {value_col} 不存在，可选: {cols}"
        vi = cols.index(value_col)
    else:
        if not num_idxs:
            return -1, -1, "结果集中未找到数值列"
        vi = num_idxs[0]
    if dim_col:
        if dim_col not in cols:
            return -1, -1, f"维度列 {dim_col} 不存在，可选: {cols}"
        di = cols.index(dim_col)
    else:
        di = dim_idxs[0] if dim_idxs else -1
    return di, vi, ""


def analyze_distribution(artifact_ref: str, value_col: str = "", dim_col: str = "",
                         top_n: int = 5, _ctx: dict | None = None) -> dict:
    """分析单份查询结果的分布特征：总量/均值/中位数/标准差、帕累托集中度与 IQR/Z-score 异常点。"""
    data = _load_artifact(artifact_ref, _ctx)
    if not isinstance(data, dict) or data.get("ok") is False:
        return {"ok": False, "error": (data or {}).get("error", f"artifact 不存在: {artifact_ref}")}
    cols = list(data.get("columns") or [])
    rows = list(data.get("rows") or [])
    di, vi, err = _pick_cols(cols, rows, dim_col, value_col)
    if err:
        return {"ok": False, "error": err}

    items: list[tuple[str, float]] = []
    for idx, r in enumerate(rows):
        v = r[vi] if vi < len(r) else None
        if not isinstance(v, (int, float)) or isinstance(v, bool):
            continue
        lbl = str(r[di]) if (di >= 0 and di < len(r)) else f"row_{idx + 1}"
        items.append((lbl, float(v)))
    if not items:
        return {"ok": False, "error": "无有效数值行"}

    vals = [v for _, v in items]
    total = sum(vals)
    mean_v = statistics.mean(vals)
    med_v = statistics.median(vals)
    std_v = statistics.pstdev(vals) if len(vals) > 1 else 0.0

    sorted_desc = sorted(items, key=lambda x: x[1], reverse=True)
    n = len(sorted_desc)
    top_n = max(1, min(int(top_n or 5), 20))

    def _pct(part: float) -> float | None:
        return round(part / total * 100, 2) if total else None

    top20_cnt = max(1, math.ceil(n * 0.2))
    pareto = {
        "item_count": n,
        "top3_pct": _pct(sum(v for _, v in sorted_desc[:3])),
        "top5_pct": _pct(sum(v for _, v in sorted_desc[:5])),
        "top20pct_count": top20_cnt,
        "top20pct_share": _pct(sum(v for _, v in sorted_desc[:top20_cnt])),
    }

    # IQR + Z-score 异常检测
    anomalies = []
    if n >= 4:
        qs = statistics.quantiles(vals, n=4)
        q1, q3 = qs[0], qs[2]
        iqr = q3 - q1
        lo_bound = q1 - 1.5 * iqr
        hi_bound = q3 + 1.5 * iqr
        for lbl, v in items:
            z = round((v - mean_v) / std_v, 2) if std_v > 0 else 0.0
            if (iqr > 0 and (v < lo_bound or v > hi_bound)) or abs(z) >= 2.0:
                anomalies.append({
                    "label": lbl,
                    "value": round(v, 2),
                    "z_score": z,
                    "direction": "偏高" if v > mean_v else "偏低",
                })
        anomalies.sort(key=lambda x: abs(x["z_score"]), reverse=True)

    return {
        "ok": True,
        "artifact_ref": artifact_ref,
        "dim_col": cols[di] if di >= 0 else None,
        "value_col": cols[vi],
        "row_count": n,
        "total": round(total, 2),
        "mean": round(mean_v, 2),
        "median": round(med_v, 2),
        "std": round(std_v, 2),
        "pareto": pareto,
        "top_items": [{"label": k, "value": round(v, 2), "share_pct": _pct(v)} for k, v in sorted_desc[:top_n]],
        "bottom_items": [{"label": k, "value": round(v, 2), "share_pct": _pct(v)} for k, v in sorted_desc[-top_n:][::-1]],
        "anomalies": anomalies[:10],
    }


def analyze_variance(current_ref: str, previous_ref: str, dim_col: str = "",
                     value_col: str = "", top_n: int = 5, _ctx: dict | None = None) -> dict:
    """双期归因拆解：按维度对齐两份查询结果，计算各维度的绝对变化与对总变化量的贡献占比。"""
    cur = _load_artifact(current_ref, _ctx)
    prev = _load_artifact(previous_ref, _ctx)
    if not isinstance(cur, dict) or cur.get("ok") is False:
        return {"ok": False, "error": f"本期数据无效: {(cur or {}).get('error', current_ref)}"}
    if not isinstance(prev, dict) or prev.get("ok") is False:
        return {"ok": False, "error": f"对比期数据无效: {(prev or {}).get('error', previous_ref)}"}

    c_di, c_vi, c_err = _pick_cols(cur.get("columns") or [], cur.get("rows") or [], dim_col, value_col)
    if c_err:
        return {"ok": False, "error": f"本期列识别失败: {c_err}"}
    p_di, p_vi, p_err = _pick_cols(prev.get("columns") or [], prev.get("rows") or [], dim_col, value_col)
    if p_err:
        return {"ok": False, "error": f"对比期列识别失败: {p_err}"}
    if c_di < 0 or p_di < 0:
        return {"ok": False, "error": "双期归因拆解需要至少一个维度列"}

    cur_map: dict[str, float] = {}
    for r in cur.get("rows") or []:
        k = str(r[c_di])
        v = float(r[c_vi]) if isinstance(r[c_vi], (int, float)) else 0.0
        cur_map[k] = cur_map.get(k, 0.0) + v

    prev_map: dict[str, float] = {}
    for r in prev.get("rows") or []:
        k = str(r[p_di])
        v = float(r[p_vi]) if isinstance(r[p_vi], (int, float)) else 0.0
        prev_map[k] = prev_map.get(k, 0.0) + v

    cur_total = sum(cur_map.values())
    prev_total = sum(prev_map.values())
    total_delta = cur_total - prev_total
    total_growth = round(total_delta / prev_total * 100, 2) if prev_total else None

    rows = []
    for k in dict.fromkeys(list(cur_map) + list(prev_map)):
        cv = cur_map.get(k, 0.0)
        pv = prev_map.get(k, 0.0)
        delta = cv - pv
        growth = round(delta / pv * 100, 2) if pv else None
        contrib = round(delta / total_delta * 100, 2) if total_delta else None
        rows.append({
            "label": k,
            "current": round(cv, 2),
            "previous": round(pv, 2),
            "delta": round(delta, 2),
            "growth_pct": growth,
            "contribution_pct": contrib,
        })

    top_n = max(1, min(int(top_n or 5), 20))
    pos = sorted([r for r in rows if r["delta"] > 0], key=lambda x: x["delta"], reverse=True)[:top_n]
    neg = sorted([r for r in rows if r["delta"] < 0], key=lambda x: x["delta"])[:top_n]

    return {
        "ok": True,
        "dim_col": (cur.get("columns") or [])[c_di],
        "value_col": (cur.get("columns") or [])[c_vi],
        "current_total": round(cur_total, 2),
        "previous_total": round(prev_total, 2),
        "total_delta": round(total_delta, 2),
        "total_growth_pct": total_growth,
        "top_positive_drivers": pos,
        "top_negative_drags": neg,
    }


def analyze_price_volume(current_amount: float, current_qty: float,
                         previous_amount: float, previous_qty: float) -> dict:
    """量价双因素拆分（金额 = 数量 × 均价，100% 闭合拆解）：
    - 量变影响（Volume Effect） = (Q1 - Q0) × P0
    - 价变影响（Price Effect）  = (P1 - P0) × Q1
    满足：量变影响 + 价变影响 == 本期金额 - 上期金额。
    """
    try:
        a1, q1 = float(current_amount), float(current_qty)
        a0, q0 = float(previous_amount), float(previous_qty)
    except (TypeError, ValueError):
        return {"ok": False, "error": "金额与数量必须为数值"}
    if q1 <= 0 or q0 <= 0:
        return {"ok": False, "error": "两期数量必须大于 0 才能进行量价拆分"}

    p1 = a1 / q1
    p0 = a0 / q0
    delta_a = a1 - a0
    vol_eff = (q1 - q0) * p0
    price_eff = (p1 - p0) * q1

    def _pct(num: float, den: float) -> float | None:
        return round(num / den * 100, 2) if den else None

    return {
        "ok": True,
        "current_amount": round(a1, 2),
        "previous_amount": round(a0, 2),
        "amount_delta": round(delta_a, 2),
        "amount_growth_pct": _pct(delta_a, a0),
        "current_qty": round(q1, 2),
        "previous_qty": round(q0, 2),
        "qty_growth_pct": _pct(q1 - q0, q0),
        "current_avg_price": round(p1, 2),
        "previous_avg_price": round(p0, 2),
        "avg_price_growth_pct": _pct(p1 - p0, p0),
        "volume_effect": round(vol_eff, 2),
        "volume_contrib_pct": _pct(vol_eff, delta_a),
        "price_effect": round(price_eff, 2),
        "price_contrib_pct": _pct(price_eff, delta_a),
        "driver": "销量驱动为主" if abs(vol_eff) >= abs(price_eff) else "均价驱动为主",
        "formula": "量变影响=(Q1-Q0)×P0，价变影响=(P1-P0)×Q1，两者之和严格等于总金额变化",
    }
