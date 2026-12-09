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
    only_in_current: list[dict] = []
    only_in_previous: list[dict] = []
    for k in dict.fromkeys(list(cur_map) + list(prev_map)):
        in_cur = k in cur_map
        in_prev = k in prev_map
        if in_cur and in_prev:
            cv = cur_map[k]
            pv = prev_map[k]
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
        elif in_cur:
            only_in_current.append({"label": k, "current": round(cur_map[k], 2), "previous": None, "note": "上期结果中缺失（可能未入 Top-N 或上期无数据），不按 0 估算增幅"})
        else:
            only_in_previous.append({"label": k, "current": None, "previous": round(prev_map[k], 2), "note": "本期结果中缺失（可能未入 Top-N 或本期无数据），不按下降 100% 误判"})

    top_n = max(1, min(int(top_n or 5), 20))
    pos = sorted([r for r in rows if r["delta"] > 0], key=lambda x: x["delta"], reverse=True)[:top_n]
    neg = sorted([r for r in rows if r["delta"] < 0], key=lambda x: x["delta"])[:top_n]

    out = {
        "ok": True,
        "dim_col": (cur.get("columns") or [])[c_di],
        "value_col": (cur.get("columns") or [])[c_vi],
        "current_total": round(cur_total, 2),
        "previous_total": round(prev_total, 2),
        "total_delta": round(total_delta, 2),
        "total_growth_pct": total_growth,
        "matched_count": len(rows),
        "top_positive_drivers": pos,
        "top_negative_drags": neg,
        "only_in_current": only_in_current[:top_n],
        "only_in_previous": only_in_previous[:top_n],
    }
    if only_in_current or only_in_previous:
        out["warning"] = (
            f"两期维度集合未完全对齐（仅本期 {len(only_in_current)} 项、仅上期 {len(only_in_previous)} 项），"
            "缺失项未按 0 处理，避免出现“下降 100%”假象；如需全量归因请勿对两期分别加 Top-N limit。"
        )
    return out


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


def analyze_trend_correlation(artifact_ref: str, x_col: str = "", y_col: str = "",
                              y2_col: str = "", forecast_periods: int = 3,
                              _ctx: dict | None = None) -> dict:
    """时间趋势线性回归外推预测 + 双指标 Pearson 相关系数分析。"""
    data = _load_artifact(artifact_ref, _ctx)
    if not isinstance(data, dict) or data.get("ok") is False:
        return {"ok": False, "error": (data or {}).get("error", f"artifact 不存在: {artifact_ref}")}
    cols = list(data.get("columns") or [])
    rows = list(data.get("rows") or [])
    if len(rows) < 2:
        return {"ok": False, "error": "至少需要 2 行数据才能进行趋势或相关性分析"}

    num_cols = []
    dim_cols = []
    for i, c in enumerate(cols):
        sample = [r[i] for r in rows[:10] if i < len(r) and r[i] is not None and r[i] != ""]
        if sample and all(isinstance(v, (int, float)) and not isinstance(v, bool) for v in sample):
            num_cols.append(c)
        else:
            dim_cols.append(c)

    yc = y_col or (num_cols[0] if num_cols else "")
    if not yc or yc not in cols:
        return {"ok": False, "error": f"无效数值列 y_col={yc}，可选: {cols}"}
    yi = cols.index(yc)

    xc = x_col or (dim_cols[0] if dim_cols else "")
    xi = cols.index(xc) if (xc and xc in cols) else -1

    y_vals = []
    x_labels = []
    for idx, r in enumerate(rows):
        yv = r[yi] if yi < len(r) else None
        if isinstance(yv, (int, float)) and not isinstance(yv, bool):
            y_vals.append(float(yv))
            x_labels.append(str(r[xi]) if (xi >= 0 and xi < len(r)) else str(idx + 1))

    n = len(y_vals)
    if n < 2:
        return {"ok": False, "error": "有效数值点不足 2 个"}

    # 线性回归 y = a + b*t (t = 0..n-1)
    xs = list(range(n))
    mx = sum(xs) / n
    my = sum(y_vals) / n
    sxx = sum((x - mx) ** 2 for x in xs)
    sxy = sum((x - mx) * (y - my) for x, y in zip(xs, y_vals))
    slope = (sxy / sxx) if sxx > 0 else 0.0
    intercept = my - slope * mx
    ss_tot = sum((y - my) ** 2 for y in y_vals)
    ss_res = sum((y - (intercept + slope * x)) ** 2 for x, y in zip(xs, y_vals))
    r2 = round(1 - ss_res / ss_tot, 4) if ss_tot > 0 else 1.0

    fp = max(1, min(int(forecast_periods or 3), 12))
    forecasts = [
        {"period_offset": f"+{k}", "predicted": round(intercept + slope * (n - 1 + k), 2)}
        for k in range(1, fp + 1)
    ]

    rel_slope = abs(slope) / abs(my) if my else 0.0
    if rel_slope < 0.01:
        trend_dir = "整体平稳"
    elif slope > 0:
        trend_dir = "呈上升趋势"
    else:
        trend_dir = "呈下降趋势"

    out: dict = {
        "ok": True,
        "artifact_ref": artifact_ref,
        "x_col": xc or "index",
        "y_col": yc,
        "points": n,
        "trend": {
            "direction": trend_dir,
            "slope_per_period": round(slope, 2),
            "r_squared": r2,
            "start_value": round(y_vals[0], 2),
            "end_value": round(y_vals[-1], 2),
            "forecasts": forecasts,
        },
    }

    # 双指标 Pearson 相关性分析
    y2c = y2_col or (num_cols[1] if len(num_cols) >= 2 and num_cols[1] != yc else "")
    if y2c and y2c in cols:
        y2i = cols.index(y2c)
        pairs = [
            (float(r[yi]), float(r[y2i]))
            for r in rows
            if yi < len(r) and y2i < len(r)
            and isinstance(r[yi], (int, float)) and not isinstance(r[yi], bool)
            and isinstance(r[y2i], (int, float)) and not isinstance(r[y2i], bool)
        ]
        if len(pairs) >= 3:
            a_v = [p[0] for p in pairs]
            b_v = [p[1] for p in pairs]
            ma, mb = sum(a_v) / len(a_v), sum(b_v) / len(b_v)
            num = sum((a - ma) * (b - mb) for a, b in pairs)
            den = math.sqrt(sum((a - ma) ** 2 for a in a_v) * sum((b - mb) ** 2 for b in b_v))
            pearson = round(num / den, 4) if den > 0 else 0.0
            abs_r = abs(pearson)
            strength = "强" if abs_r >= 0.7 else ("中等" if abs_r >= 0.4 else "弱")
            sign = "正相关" if pearson >= 0 else "负相关"
            out["correlation"] = {
                "col_a": yc,
                "col_b": y2c,
                "pearson_r": pearson,
                "interpretation": f"{strength}{sign}",
            }
    return out


def analyze_mix_shift(current_ref: str, previous_ref: str, dim_col: str = "",
                      value_col: str = "", _ctx: dict | None = None) -> dict:
    """两期结构占比变化分析（Mix Shift）：定位份额扩张与萎缩最明显的维度项。"""
    cur = _load_artifact(current_ref, _ctx)
    prev = _load_artifact(previous_ref, _ctx)
    if not isinstance(cur, dict) or cur.get("ok") is False:
        return {"ok": False, "error": f"本期数据无效: {(cur or {}).get('error', current_ref)}"}
    if not isinstance(prev, dict) or prev.get("ok") is False:
        return {"ok": False, "error": f"对比期数据无效: {(prev or {}).get('error', previous_ref)}"}

    c_di, c_vi, c_err = _pick_cols(cur.get("columns") or [], cur.get("rows") or [], dim_col, value_col)
    if c_err or c_di < 0:
        return {"ok": False, "error": c_err or "需要至少一个维度列"}
    p_di, p_vi, p_err = _pick_cols(prev.get("columns") or [], prev.get("rows") or [], dim_col, value_col)
    if p_err or p_di < 0:
        return {"ok": False, "error": p_err or "需要至少一个维度列"}

    cur_map: dict[str, float] = {}
    for r in cur.get("rows") or []:
        k = str(r[c_di])
        cur_map[k] = cur_map.get(k, 0.0) + (float(r[c_vi]) if isinstance(r[c_vi], (int, float)) else 0.0)
    prev_map: dict[str, float] = {}
    for r in prev.get("rows") or []:
        k = str(r[p_di])
        prev_map[k] = prev_map.get(k, 0.0) + (float(r[p_vi]) if isinstance(r[p_vi], (int, float)) else 0.0)

    c_tot = sum(cur_map.values())
    p_tot = sum(prev_map.values())
    items = []
    for k in dict.fromkeys(list(cur_map) + list(prev_map)):
        c_sh = round(cur_map.get(k, 0.0) / c_tot * 100, 2) if c_tot else 0.0
        p_sh = round(prev_map.get(k, 0.0) / p_tot * 100, 2) if p_tot else 0.0
        items.append({
            "label": k,
            "current_share_pct": c_sh,
            "previous_share_pct": p_sh,
            "share_diff_pp": round(c_sh - p_sh, 2),
        })
    items.sort(key=lambda x: x["share_diff_pp"], reverse=True)
    return {
        "ok": True,
        "dim_col": (cur.get("columns") or [])[c_di],
        "value_col": (cur.get("columns") or [])[c_vi],
        "top_gainers": [x for x in items if x["share_diff_pp"] > 0][:5],
        "top_losers": sorted([x for x in items if x["share_diff_pp"] < 0], key=lambda x: x["share_diff_pp"])[:5],
        "items": items[:20],
    }


def join_compare(
    actual_ref: str,
    target_ref: str,
    join_key: str = "",
    actual_col: str = "",
    target_col: str = "",
    _ctx: dict | None = None,
) -> dict:
    """跨源按维度关联对比（如：业务库实际销售额/库存 × 上传 Excel 目标表/安全库存表）。

    自动识别关联键与数值列，聚合后计算每项实际值、目标值、差额、达成率（%）与状态（达标/接近/落后），
    并返回可直接用于画图或 CSV 导出的 columns + rows。
    """
    act_data = _load_artifact(actual_ref, _ctx)
    tgt_data = _load_artifact(target_ref, _ctx)
    if not act_data.get("ok"):
        return {"ok": False, "error": f"实际数据读取失败: {act_data.get('error', actual_ref)}"}
    if not tgt_data.get("ok"):
        return {"ok": False, "error": f"目标数据读取失败: {tgt_data.get('error', target_ref)}"}

    act_cols = act_data.get("columns") or []
    act_rows = act_data.get("rows") or []
    tgt_cols = tgt_data.get("columns") or []
    tgt_rows = tgt_data.get("rows") or []
    if not act_rows or not tgt_rows:
        return {"ok": False, "error": "参与对比的数据为空，无法关联计算"}

    # 自动识别实际表与目标表的维度列和数值列
    a_dim_name = join_key if join_key in act_cols else ""
    t_dim_name = join_key if join_key in tgt_cols else ""
    a_dim_i, a_val_i, a_err = _pick_cols(act_cols, act_rows, a_dim_name, actual_col)
    if a_err:
        return {"ok": False, "error": f"实际表列识别失败: {a_err}"}
    t_dim_i, t_val_i, t_err = _pick_cols(tgt_cols, tgt_rows, t_dim_name, target_col)
    if t_err:
        return {"ok": False, "error": f"目标表列识别失败: {t_err}"}

    def _agg(rows_in, di, vi):
        out: dict[str, float] = {}
        for r in rows_in:
            if di >= len(r) or vi >= len(r):
                continue
            k = str(r[di] if r[di] is not None else "").strip()
            if not k:
                continue
            try:
                v = float(r[vi])
            except (TypeError, ValueError):
                continue
            out[k] = out.get(k, 0.0) + v
        return out

    act_map = _agg(act_rows, a_dim_i, a_val_i)
    tgt_map = _agg(tgt_rows, t_dim_i, t_val_i)
    common_keys = [k for k in tgt_map if k in act_map]
    all_keys = list(dict.fromkeys(list(tgt_map.keys()) + list(act_map.keys())))
    if not all_keys:
        return {"ok": False, "error": "未提取到有效的关联维度值"}

    items = []
    total_actual = 0.0
    total_target = 0.0
    for k in all_keys:
        av = round(act_map.get(k, 0.0), 2)
        tv = round(tgt_map.get(k, 0.0), 2)
        total_actual += av
        total_target += tv
        delta = round(av - tv, 2)
        ach_pct = round((av / tv) * 100.0, 2) if tv > 0 else None
        if ach_pct is None:
            status = "无目标"
        elif ach_pct >= 100.0:
            status = "达标"
        elif ach_pct >= 85.0:
            status = "接近"
        else:
            status = "落后"
        items.append({
            "key": k,
            "actual": av,
            "target": tv,
            "delta": delta,
            "achievement_pct": ach_pct,
            "status": status,
        })

    # 按达成率从高到低排序（无目标排末尾）
    items.sort(key=lambda x: (-1e9 if x["achievement_pct"] is None else x["achievement_pct"]), reverse=True)
    overall_pct = round((total_actual / total_target) * 100.0, 2) if total_target > 0 else None
    laggards = [x for x in items if x["status"] == "落后"]
    achievers = [x for x in items if x["status"] == "达标"]

    dim_label = act_cols[a_dim_i]
    return {
        "ok": True,
        "join_key": dim_label,
        "actual_col": act_cols[a_val_i],
        "target_col": tgt_cols[t_val_i],
        "matched_count": len(common_keys),
        "total_items": len(items),
        "total_actual": round(total_actual, 2),
        "total_target": round(total_target, 2),
        "total_delta": round(total_actual - total_target, 2),
        "overall_achievement_pct": overall_pct,
        "achieved_count": len(achievers),
        "laggard_count": len(laggards),
        "top_achievers": achievers[:3],
        "laggards": laggards[:5],
        "items": items[:30],
        "columns": [dim_label, "实际值", "目标值", "达成率(%)"],
        "rows": [[x["key"], x["actual"], x["target"], x["achievement_pct"] if x["achievement_pct"] is not None else 0] for x in items[:30]],
        "row_count": min(len(items), 30),
    }
