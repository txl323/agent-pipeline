# -*- coding: utf-8 -*-
"""结构化 Agent Eval & Replay Harness（支持离线回放与在线端到端评分卡）。

用法：
  1. 离线回放评测（零 API 费用、CI 友好，验证全量 Skill + LoopGuard + DeterministicVerifier + TokenTracker）：
     python3 eval_harness.py --offline
  2. 在线端到端评测（需 .env 配置模型与数据库，datasvc 已启动）：
     python3 eval_harness.py --live --cases tests/eval_cases.json --output eval_report.json
"""
from __future__ import annotations

import argparse
import asyncio
import json
import sys
import time
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from harness import DeterministicVerifier, HarnessContext  # noqa: E402


def _import_skill_runtime():
    """在无 pymysql/dotenv 的轻量 CI 环境中也允许离线加载 skill_runtime 校验 SKILL.md。"""
    import types
    if "pymysql" not in sys.modules:
        try:
            import pymysql  # noqa: F401
        except ModuleNotFoundError:
            stub = types.ModuleType("pymysql")
            stub.cursors = types.SimpleNamespace(DictCursor=object)
            sys.modules["pymysql"] = stub
            sys.modules["pymysql.cursors"] = stub.cursors
    if "dotenv" not in sys.modules:
        try:
            import dotenv  # noqa: F401
        except ModuleNotFoundError:
            dstub = types.ModuleType("dotenv")
            dstub.load_dotenv = lambda *a, **kw: None
            sys.modules["dotenv"] = dstub
    import skill_runtime as _sr
    return _sr

VALID_DIMS = {
    "customer_region", "material", "material_code", "customer",
    "order_date", "order_month", "supplier", "supplier_region", "warehouse",
}


def grade_trajectory(
    case: dict[str, Any],
    final: dict[str, Any],
    events: list[tuple[str, dict]],
    elapsed_ms: int = 0,
) -> dict[str, Any]:
    """对单条运行轨迹执行多维确定性打分（不抛异常，返回结构化评分项）。"""
    checks: list[dict[str, Any]] = []
    reply = str((final or {}).get("reply") or "")
    tools_used = [d.get("tool") for n, d in events if n == "tool_start" and d.get("tool")]
    tools_set = set(tools_used)

    # 1. 回复非空
    checks.append({"name": "reply_non_empty", "ok": bool(reply.strip()), "detail": f"len={len(reply)}"})

    # 2. 期望工具命中
    for t in case.get("expect_tools") or []:
        checks.append({
            "name": f"expect_tool:{t}",
            "ok": t in tools_set,
            "detail": f"used={sorted(tools_set)}",
        })

    # 3. 禁止工具未触发
    for t in case.get("forbid_tools") or []:
        checks.append({
            "name": f"forbid_tool:{t}",
            "ok": t not in tools_set,
            "detail": f"used={sorted(tools_set)}",
        })

    # 4. 语义层维度白名单检查
    plans = []
    for n, d in events:
        if n == "tool_start" and d.get("tool") == "query_data":
            try:
                plans.append(json.loads((d.get("args") or {}).get("plan_json") or "{}"))
            except Exception:  # noqa: BLE001
                plans.append({})
    if plans:
        illegal_all = []
        for p in plans:
            illegal_all.extend([dim for dim in (p.get("dimensions") or []) if dim not in VALID_DIMS])
        checks.append({
            "name": "dimension_whitelist",
            "ok": not illegal_all,
            "detail": f"illegal={illegal_all}" if illegal_all else "ok",
        })
        exp_dims = case.get("expect_dimensions_any") or []
        if exp_dims:
            hit_fields = set()
            for p in plans:
                hit_fields.update(p.get("dimensions") or [])
                hit_fields.update(f.get("field") for f in (p.get("filters") or []) if isinstance(f, dict))
            hit_ok = any(d in hit_fields for d in exp_dims)
            checks.append({
                "name": "expect_dimensions_any",
                "ok": hit_ok,
                "detail": f"want_any={exp_dims} got={sorted(x for x in hit_fields if x)}",
            })

    # 5. 图表契约
    if "expect_chart" in case:
        charts = [d for n, d in events if n == "chart"]
        want = bool(case["expect_chart"])
        ok_chart = (len(charts) >= 1) if want else (len(charts) == 0)
        checks.append({
            "name": "chart_contract",
            "ok": ok_chart,
            "detail": f"want={want} got={len(charts)}",
        })

    # 6. 期望事件（如 report）
    if case.get("expect_event"):
        ev_name = case["expect_event"]
        found = any(n == ev_name for n, _ in events)
        checks.append({"name": f"expect_event:{ev_name}", "ok": found, "detail": f"found={found}"})

    # 7. 回复关键内容
    for sub in case.get("expect_reply_contains") or []:
        checks.append({
            "name": f"reply_contains:{sub}",
            "ok": sub in reply,
            "detail": "matched" if sub in reply else f"missing '{sub}'",
        })

    passed = all(c["ok"] for c in checks)
    failed_items = [c for c in checks if not c["ok"]]
    usage = (final or {}).get("usage") or {}
    return {
        "id": case.get("id", "unnamed"),
        "category": case.get("category", "general"),
        "passed": passed,
        "score": round(sum(1 for c in checks if c["ok"]) / max(1, len(checks)) * 100.0, 1),
        "elapsed_ms": int(elapsed_ms),
        "steps": int((final or {}).get("steps") or 0),
        "tokens": int(usage.get("total_tokens") or 0),
        "tools_used": tools_used,
        "failed_checks": failed_items,
        "checks": checks,
    }


def run_offline_replay() -> dict[str, Any]:
    """零 API 费用离线回放评测：验证 Harness 全部核心护栏与技能注册契约。"""
    t0 = time.time()
    results: list[dict[str, Any]] = []

    # Case 1: 技能注册与自动 Schema 完整性
    sr = _import_skill_runtime()
    skills = sr.load_skills()
    c1_ok = (len(skills) >= 10 and not sr.SKILL_ERRORS)
    results.append({
        "id": "offline_skill_registry",
        "category": "runtime",
        "passed": c1_ok,
        "score": 100.0 if c1_ok else 0.0,
        "elapsed_ms": 0,
        "tokens": 0,
        "failed_checks": [] if c1_ok else [{"name": "skills", "detail": f"count={len(skills)} errors={sr.SKILL_ERRORS}"}],
    })

    # Case 2: LoopGuard 重复调用拦截与连续失败熔断
    hc = HarnessContext.from_env()
    hc.loop_guard.max_identical_calls = 1
    hc.loop_guard.max_consecutive_errors = 2
    ok1, _ = hc.loop_guard.check_call("query_data", {"plan_json": '{"metric":"sales_amount"}'})
    hc.loop_guard.record_result("query_data", {"plan_json": '{"metric":"sales_amount"}'}, ok=True)
    ok_dup, reason_dup = hc.loop_guard.check_call("query_data", {"plan_json": '{"metric":"sales_amount"}'})
    hc.loop_guard.record_result("free_query", {"sql": "SELECT 1"}, ok=False, error="syntax error")
    hc.loop_guard.record_result("free_query", {"sql": "SELECT 2"}, ok=False, error="table missing")
    ok_cb, reason_cb = hc.loop_guard.check_call("free_query", {"sql": "SELECT 3"})
    c2_ok = ok1 and (not ok_dup and "重复调用" in reason_dup) and (not ok_cb and "熔断" in reason_cb)
    results.append({
        "id": "offline_loop_guard",
        "category": "harness",
        "passed": c2_ok,
        "score": 100.0 if c2_ok else 0.0,
        "elapsed_ms": 0,
        "tokens": 0,
        "failed_checks": [] if c2_ok else [{"name": "loop_guard", "detail": f"dup={reason_dup} cb={reason_cb}"}],
    })

    # Case 3: DeterministicVerifier 漏链接 / 误报无数据 / BOM 缺料漏报检测
    v_link = DeterministicVerifier.check(
        "已为您导出完成。",
        tool_outputs=[("export_excel", {"ok": True, "download_url": "/api/exports/report_x.xlsx"})],
    )
    v_empty = DeterministicVerifier.check(
        "抱歉，未查到任何数据。",
        artifact_results={"a1": {"ok": True, "rows": [["华东", 1000]]}},
    )
    v_bom = DeterministicVerifier.check(
        "工业控制器 BOM 展开正常。",
        tool_outputs=[("check_bom_shortage", {"ok": True, "is_ready": False, "shortage_material_count": 2, "max_buildable_qty": 15})],
    )
    v_clean = DeterministicVerifier.check(
        "华东销售额 1000 元，已导出：[下载](/api/exports/report_x.xlsx)",
        artifact_results={"a1": {"ok": True, "rows": [["华东", 1000]]}},
        tool_outputs=[("export_excel", {"ok": True, "download_url": "/api/exports/report_x.xlsx"})],
    )
    c3_ok = bool(v_link) and bool(v_empty) and bool(v_bom) and (not v_clean)
    results.append({
        "id": "offline_deterministic_verifier",
        "category": "harness",
        "passed": c3_ok,
        "score": 100.0 if c3_ok else 0.0,
        "elapsed_ms": 0,
        "tokens": 0,
        "failed_checks": [] if c3_ok else [{"name": "verifier", "detail": f"link={v_link} empty={v_empty} bom={v_bom} clean={v_clean}"}],
    })

    # Case 4: TokenTracker 累计与预算超限拦截
    hc.token_tracker.max_tokens = 1000
    hc.token_tracker.add(600, 450)
    over, over_msg = hc.token_tracker.budget_exceeded()
    c4_ok = over and hc.token_tracker.total_tokens == 1050 and "上限 1000" in over_msg
    results.append({
        "id": "offline_token_budget",
        "category": "harness",
        "passed": c4_ok,
        "score": 100.0 if c4_ok else 0.0,
        "elapsed_ms": 0,
        "tokens": hc.token_tracker.total_tokens,
        "failed_checks": [] if c4_ok else [{"name": "token_budget", "detail": str(hc.token_tracker.to_dict())}],
    })

    # Case 5: 模拟轨迹打分器验证
    sim_case = {
        "id": "offline_grader_smoke",
        "category": "grader",
        "expect_tools": ["load_skill", "query_data", "export_excel"],
        "forbid_tools": ["free_query"],
        "expect_dimensions_any": ["customer_region"],
        "expect_chart": True,
        "expect_reply_contains": ["/api/exports/sales.xlsx"],
    }
    sim_events = [
        ("tool_start", {"tool": "load_skill", "args": {"skill_name": "data-query"}}),
        ("tool_start", {"tool": "query_data", "args": {"plan_json": '{"metric":"sales_amount","dimensions":["customer_region"]}'}}),
        ("chart", {"rows": [["华东", 1200]]}),
        ("tool_start", {"tool": "export_excel", "args": {"artifact_refs": "ref1"}}),
    ]
    sim_final = {
        "reply": "华东销售额 1200 元，点击下载：/api/exports/sales.xlsx",
        "steps": 3,
        "usage": {"prompt_tokens": 500, "completion_tokens": 120, "total_tokens": 620},
    }
    results.append(grade_trajectory(sim_case, sim_final, sim_events, elapsed_ms=120))

    passed_cnt = sum(1 for r in results if r["passed"])
    return {
        "mode": "offline",
        "total": len(results),
        "passed": passed_cnt,
        "pass_rate": round(passed_cnt / max(1, len(results)) * 100.0, 1),
        "elapsed_ms": int((time.time() - t0) * 1000),
        "results": results,
    }


async def run_live_evals(cases_path: Path) -> dict[str, Any]:
    """在线端到端批量评测：跑完所有用例并汇总评分卡（不因首条失败中断）。"""
    from dotenv import load_dotenv
    load_dotenv(ROOT / ".env")
    from agent_lg import run_agent_stream

    cases = json.loads(cases_path.read_text(encoding="utf-8"))
    results: list[dict[str, Any]] = []
    t_all = time.time()

    for case in cases:
        t0 = time.time()
        events: list[tuple[str, dict]] = []
        final: dict[str, Any] = {}
        sid = f"eval-{case.get('id', 'case')}-{int(time.time())}"
        try:
            async for ev, data in run_agent_stream([{"role": "user", "content": case["question"]}], sid=sid):
                if ev == "final":
                    final = data or {}
                else:
                    events.append((ev, data if isinstance(data, dict) else {"value": data}))
        except Exception as e:  # noqa: BLE001
            final = {"reply": "", "error": str(e)}
        ms = int((time.time() - t0) * 1000)
        results.append(grade_trajectory(case, final, events, elapsed_ms=ms))

    passed_cnt = sum(1 for r in results if r["passed"])
    total_tokens = sum(r.get("tokens", 0) for r in results)
    avg_ms = round(sum(r.get("elapsed_ms", 0) for r in results) / max(1, len(results)))
    return {
        "mode": "live",
        "total": len(results),
        "passed": passed_cnt,
        "pass_rate": round(passed_cnt / max(1, len(results)) * 100.0, 1),
        "avg_latency_ms": avg_ms,
        "total_tokens": total_tokens,
        "elapsed_ms": int((time.time() - t_all) * 1000),
        "results": results,
    }


def format_markdown_report(report: dict[str, Any]) -> str:
    lines = [
        f"# Agent Eval Scorecard ({report['mode']})",
        f"- Pass Rate: **{report['passed']}/{report['total']} ({report['pass_rate']}%)**",
        f"- Total Elapsed: {report.get('elapsed_ms', 0)} ms",
    ]
    if "total_tokens" in report:
        lines.append(f"- Total Tokens: {report['total_tokens']} | Avg Latency: {report.get('avg_latency_ms', 0)} ms")
    lines.append("")
    lines.append("| Case ID | Category | Result | Score | Latency(ms) | Tokens | Details |")
    lines.append("|---|---|---|---|---:|---:|---|")
    for r in report.get("results") or []:
        status = "PASS" if r["passed"] else "FAIL"
        detail = "; ".join(f"{c['name']}({c.get('detail', '')})" for c in (r.get("failed_checks") or [])) or "ok"
        lines.append(
            f"| {r['id']} | {r.get('category', '')} | {status} | {r.get('score', 0)} | "
            f"{r.get('elapsed_ms', 0)} | {r.get('tokens', 0)} | {detail[:80]} |"
        )
    return "\n".join(lines)


def main() -> int:
    ap = argparse.ArgumentParser(description="Agent Pipeline Eval & Replay Harness")
    ap.add_argument("--offline", action="store_true", help="运行零 API 费用离线回放评测")
    ap.add_argument("--live", action="store_true", help="运行在线端到端评测（需启动 datasvc 与配置 .env）")
    ap.add_argument("--cases", default=str(ROOT / "tests" / "eval_cases.json"), help="评测用例 JSON 路径")
    ap.add_argument("--output", default="", help="可选：保存 JSON 评分卡路径")
    ap.add_argument("--min-pass-rate", type=float, default=100.0, help="最低通过率门禁（默认 100%）")
    args = ap.parse_args()

    if args.live:
        report = asyncio.run(run_live_evals(Path(args.cases)))
    else:
        report = run_offline_replay()

    print(format_markdown_report(report))
    if args.output:
        Path(args.output).write_text(json.dumps(report, ensure_ascii=False, indent=2), encoding="utf-8")
        print(f"\nSaved JSON report -> {args.output}")
    return 0 if report["pass_rate"] >= args.min_pass_rate else 1


if __name__ == "__main__":
    raise SystemExit(main())
