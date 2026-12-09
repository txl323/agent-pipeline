"""data-quality 技能实现：基于 artifact_ref 的确定性数据质量体检（空值、重复、异常值、日期断层）。"""
from __future__ import annotations

import datetime as _dt
import os
import re
import sys
from collections import Counter

_ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__)))))
_DATE_RE = re.compile(r"^\d{4}-\d{2}-\d{2}")


def _load_artifact(ref: str, ctx: dict | None) -> dict:
    ref = (ref or "").strip()
    if not ref:
        return {"ok": False, "error": "artifact_ref 不能为空"}
    cached = ((ctx or {}).get("artifact_results") or {}).get(ref)
    if cached is not None:
        return cached
    dq_dir = os.path.join(_ROOT, "skills", "data-query", "scripts")
    if dq_dir not in sys.path:
        sys.path.insert(0, dq_dir)
    from data_query import _get  # noqa: WPS433
    try:
        return _get(f"/q/artifact/{ref}", {})
    except Exception as e:  # noqa: BLE001
        return {"ok": False, "error": f"读取 artifact 失败: {e}"}


def _percentile(sorted_vals: list[float], p: float) -> float:
    if not sorted_vals:
        return 0.0
    k = (len(sorted_vals) - 1) * p
    f = int(k)
    c = min(f + 1, len(sorted_vals) - 1)
    if f == c:
        return sorted_vals[f]
    return sorted_vals[f] + (sorted_vals[c] - sorted_vals[f]) * (k - f)


def _parse_date(val) -> _dt.date | None:
    if isinstance(val, _dt.datetime):
        return val.date()
    if isinstance(val, _dt.date):
        return val
    if isinstance(val, str):
        s = val.strip()
        if _DATE_RE.match(s):
            try:
                return _dt.date.fromisoformat(s[:10])
            except ValueError:
                return None
    return None


def audit_data_quality(
    artifact_ref: str,
    key_cols: str = "",
    date_col: str = "",
    check_outliers: bool = True,
    _ctx: dict | None = None,
) -> dict:
    """对数据集执行完整度、唯一性、数值异常与日期连续性体检，输出 0-100 质量评分。
    - artifact_ref: 待体检的查询结果或上传文件 artifact_ref
    - key_cols: 可选，业务主键列名（多列用英文逗号分隔）
    - date_col: 可选，日期列名（留空自动识别 YYYY-MM-DD 列）
    - check_outliers: 是否执行 IQR 异常值检测（默认 True）
    """
    data = _load_artifact(artifact_ref, _ctx)
    if not isinstance(data, dict) or data.get("ok") is False:
        return {"ok": False, "error": (data or {}).get("error", f"artifact 不存在: {artifact_ref}")}

    cols = list(data.get("columns") or [])
    rows = list(data.get("rows") or [])
    if not cols or not rows:
        return {"ok": False, "error": "结果集为空，无法执行质量体检"}

    n_rows = len(rows)
    issues: list[dict] = []
    profiles: list[dict] = []
    penalty = 0.0

    # 1. 逐列完整度 & 数值异常
    detected_date_col = ""
    for ci, col in enumerate(cols):
        vals = [r[ci] if ci < len(r) else None for r in rows]
        null_cnt = sum(1 for v in vals if v is None or (isinstance(v, str) and not v.strip()))
        null_rate = round(null_cnt / n_rows * 100.0, 2)
        non_null = [v for v in vals if v is not None and not (isinstance(v, str) and not v.strip())]
        distinct_cnt = len({str(v) for v in non_null})

        num_vals = [float(v) for v in non_null if isinstance(v, (int, float)) and not isinstance(v, bool)]
        is_numeric = bool(non_null) and (len(num_vals) / len(non_null) >= 0.8)

        prof = {
            "column": col,
            "null_count": null_cnt,
            "null_rate_pct": null_rate,
            "distinct_count": distinct_cnt,
            "type": "numeric" if is_numeric else "text",
        }

        if null_rate >= 20.0:
            issues.append({"severity": "high", "category": "completeness", "column": col,
                           "detail": f"列 {col} 缺失率高达 {null_rate}%（{null_cnt}/{n_rows} 行）"})
            penalty += 12.0
        elif null_rate >= 5.0:
            issues.append({"severity": "medium", "category": "completeness", "column": col,
                           "detail": f"列 {col} 存在 {null_rate}% 空值（{null_cnt}/{n_rows} 行）"})
            penalty += 5.0

        if is_numeric and num_vals:
            sv = sorted(num_vals)
            neg_cnt = sum(1 for x in sv if x < 0)
            zero_cnt = sum(1 for x in sv if x == 0)
            prof["min"] = round(sv[0], 4)
            prof["max"] = round(sv[-1], 4)
            prof["negative_count"] = neg_cnt
            prof["zero_count"] = zero_cnt

            if neg_cnt > 0:
                issues.append({"severity": "medium", "category": "numeric_sign", "column": col,
                               "detail": f"列 {col} 存在 {neg_cnt} 条负值（最小值 {prof['min']}）"})
                penalty += 4.0

            if check_outliers and len(sv) >= 4:
                q1 = _percentile(sv, 0.25)
                q3 = _percentile(sv, 0.75)
                iqr = q3 - q1
                if iqr > 0:
                    lo, hi = q1 - 1.5 * iqr, q3 + 1.5 * iqr
                    outs = [x for x in sv if x < lo or x > hi]
                    if outs:
                        prof["outlier_count"] = len(outs)
                        prof["outlier_samples"] = [round(x, 4) for x in outs[:5]]
                        issues.append({
                            "severity": "medium" if len(outs) / len(sv) >= 0.05 else "low",
                            "category": "outlier",
                            "column": col,
                            "detail": f"列 {col} 检出 {len(outs)} 个 IQR 离群点（正常区间 [{round(lo, 2)}, {round(hi, 2)}]）",
                        })
                        penalty += min(8.0, 2.0 + len(outs) / len(sv) * 20.0)
        elif not detected_date_col and non_null:
            date_hits = sum(1 for v in non_null[:20] if _parse_date(v) is not None)
            if date_hits >= max(2, int(len(non_null[:20]) * 0.8)):
                detected_date_col = col
                prof["type"] = "date"

        profiles.append(prof)

    # 2. 整行重复 & 主键重复
    row_tuples = [tuple(str(r[i]) if i < len(r) else "" for i in range(len(cols))) for r in rows]
    full_dup_cnt = n_rows - len(set(row_tuples))
    if full_dup_cnt > 0:
        issues.append({"severity": "high", "category": "duplicate_row", "column": "*",
                       "detail": f"存在 {full_dup_cnt} 条完全重复行"})
        penalty += min(15.0, 5.0 + full_dup_cnt / n_rows * 30.0)

    key_dup_info = None
    kcols = [c.strip() for c in (key_cols or "").split(",") if c.strip()]
    if kcols:
        missing_k = [c for c in kcols if c not in cols]
        if missing_k:
            return {"ok": False, "error": f"指定的 key_cols 不存在: {missing_k}（可选: {cols}）"}
        k_idxs = [cols.index(c) for c in kcols]
        k_counter = Counter(tuple(str(r[i]) if i < len(r) else "" for i in k_idxs) for r in rows)
        dup_keys = {k: cnt for k, cnt in k_counter.items() if cnt > 1}
        key_dup_rows = sum(cnt - 1 for cnt in dup_keys.values())
        key_dup_info = {
            "key_cols": kcols,
            "duplicate_key_groups": len(dup_keys),
            "duplicate_rows": key_dup_rows,
            "samples": [{"key": list(k), "count": cnt} for k, cnt in list(dup_keys.items())[:5]],
        }
        if key_dup_rows > 0:
            issues.append({
                "severity": "high",
                "category": "duplicate_key",
                "column": ",".join(kcols),
                "detail": f"主键 ({', '.join(kcols)}) 存在 {len(dup_keys)} 组重复，共多余 {key_dup_rows} 行",
            })
            penalty += min(20.0, 8.0 + key_dup_rows / n_rows * 35.0)

    # 3. 日期连续性检查
    target_date_col = (date_col or "").strip() or detected_date_col
    date_continuity = None
    if target_date_col and target_date_col in cols:
        di = cols.index(target_date_col)
        parsed_dates = sorted({d for r in rows if di < len(r) for d in [_parse_date(r[di])] if d is not None})
        if len(parsed_dates) >= 2:
            d_min, d_max = parsed_dates[0], parsed_dates[-1]
            span = (d_max - d_min).days + 1
            if span <= 3660:  # 防极端跨度占内存
                present = set(parsed_dates)
                missing_days = [
                    (d_min + _dt.timedelta(days=offset)).isoformat()
                    for offset in range(span)
                    if (d_min + _dt.timedelta(days=offset)) not in present
                ]
                date_continuity = {
                    "date_col": target_date_col,
                    "min_date": d_min.isoformat(),
                    "max_date": d_max.isoformat(),
                    "span_days": span,
                    "present_days": len(parsed_dates),
                    "missing_day_count": len(missing_days),
                    "missing_samples": missing_days[:20],
                }
                if missing_days:
                    miss_ratio = len(missing_days) / span
                    issues.append({
                        "severity": "medium" if miss_ratio >= 0.1 else "low",
                        "category": "date_gap",
                        "column": target_date_col,
                        "detail": f"日期列 {target_date_col} 在 {d_min}~{d_max} 间缺失 {len(missing_days)} 天",
                    })
                    penalty += min(10.0, miss_ratio * 20.0)

    score = max(0, min(100, round(100.0 - penalty)))
    grade = "A" if score >= 90 else ("B" if score >= 75 else ("C" if score >= 60 else "D"))
    sev_order = {"high": 0, "medium": 1, "low": 2}
    issues.sort(key=lambda x: sev_order.get(x.get("severity", "low"), 3))

    return {
        "ok": True,
        "artifact_ref": artifact_ref,
        "row_count": n_rows,
        "col_count": len(cols),
        "quality_score": score,
        "grade": grade,
        "full_duplicate_rows": full_dup_cnt,
        "key_duplicate": key_dup_info,
        "date_continuity": date_continuity,
        "issue_count": len(issues),
        "issues": issues,
        "column_profile": profiles,
    }
