"""report-summary 技能实现：校验并产出结构化分析报告，点亮前端 buildReportBox 卡片。"""

from __future__ import annotations


def _norm_list(items) -> list[str]:
    if not items:
        return []
    if isinstance(items, str):
        return [s.strip() for s in items.splitlines() if s.strip()]
    if isinstance(items, list):
        return [str(x).strip() for x in items if str(x).strip()]
    return []


def publish_report(conclusion: str, findings: list[str], evidence: list[str],
                   risks: list[str] | None = None,
                   suggestions: list[str] | None = None) -> dict:
    """校验并生成前端 report 事件载荷：{conclusion, findings, evidence, risks, suggestions}。"""
    concl = (conclusion or "").strip()
    if not concl:
        return {"ok": False, "error": "conclusion 核心结论不能为空"}
    f_list = _norm_list(findings)
    e_list = _norm_list(evidence)
    if not f_list:
        return {"ok": False, "error": "findings 关键发现至少需要 1 条"}
    if not e_list:
        return {"ok": False, "error": "evidence 数据证据至少需要 1 条"}
    report = {
        "conclusion": concl,
        "findings": f_list[:8],
        "evidence": e_list[:8],
        "risks": _norm_list(risks)[:6],
        "suggestions": _norm_list(suggestions)[:6],
    }
    return {"ok": True, "report": report}
