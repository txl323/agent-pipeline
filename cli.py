# -*- coding: utf-8 -*-
"""Agent Pipeline 交互式命令行（REPL + 单轮执行 + 确认门 + 终端表格 + 检查点回放）。

用法示例:
  python cli.py                                  # 进入多轮交互模式
  python cli.py "各区域销售额对比"               # 单轮执行
  python cli.py --regions 华东,华南 --mode deep  # 模拟区域权限 + 深度思考
  python cli.py --sid abc123 --history           # 回放指定会话的 LangGraph 检查点
"""
from __future__ import annotations

import argparse
import asyncio
import json
import sys
import time
import uuid
from typing import Any

from dotenv import load_dotenv

load_dotenv()

try:
    from rich.console import Console
    from rich.markdown import Markdown
    from rich.panel import Panel
    from rich.table import Table
    _HAS_RICH = True
    _CONSOLE = Console()
except ImportError:
    _HAS_RICH = False
    _CONSOLE = None


def _fmt_num(v: Any) -> str:
    if isinstance(v, bool) or v is None:
        return "" if v is None else str(v)
    if isinstance(v, int):
        return f"{v:,}"
    if isinstance(v, float):
        return f"{int(v):,}" if v.is_integer() else f"{v:,.2f}"
    return str(v)


def _print_info(msg: str) -> None:
    if _HAS_RICH:
        _CONSOLE.print(f"[dim]{msg}[/dim]")
    else:
        print(msg)


def _print_warn(msg: str) -> None:
    if _HAS_RICH:
        _CONSOLE.print(f"[yellow]{msg}[/yellow]")
    else:
        print(f"[!] {msg}")


def _print_table(title: str, columns: list[str], rows: list[list[Any]], sql: str = "", limit: int = 30) -> None:
    if not columns or not rows:
        return
    shown = rows[:limit]
    if _HAS_RICH:
        tbl = Table(title=title, show_lines=False, header_style="bold cyan")
        for ci, c in enumerate(columns):
            is_num = any(isinstance(r[ci], (int, float)) and not isinstance(r[ci], bool) for r in shown if ci < len(r))
            tbl.add_column(str(c), justify="right" if is_num else "left")
        for r in shown:
            tbl.add_row(*[_fmt_num(v) for v in r])
        _CONSOLE.print(tbl)
        if len(rows) > limit:
            _CONSOLE.print(f"[dim]… 共 {len(rows)} 行，已展示前 {limit} 行[/dim]")
        if sql:
            _CONSOLE.print(f"[dim]SQL: {sql}[/dim]")
        return

    # Plain-text aligned fallback
    str_rows = [[_fmt_num(v) for v in r] for r in shown]
    widths = [max([len(str(c))] + [len(sr[i]) for sr in str_rows if i < len(sr)]) for i, c in enumerate(columns)]
    sep = "+-" + "-+-".join("-" * w for w in widths) + "-+"
    print(f"\n[{title}]")
    print(sep)
    print("| " + " | ".join(str(c).ljust(widths[i]) for i, c in enumerate(columns)) + " |")
    print(sep)
    for sr in str_rows:
        print("| " + " | ".join((sr[i] if i < len(sr) else "").ljust(widths[i]) for i in range(len(columns))) + " |")
    print(sep)
    if len(rows) > limit:
        print(f"… 共 {len(rows)} 行，已展示前 {limit} 行")
    if sql:
        print(f"SQL: {sql}")


def _print_kpi(payload: dict) -> None:
    cols = payload.get("columns") or []
    rows = payload.get("rows") or []
    if not cols or not rows:
        return
    row = rows[0]
    parts = []
    for i, c in enumerate(cols):
        val = row[i] if i < len(row) else None
        parts.append(f"{'指标值' if c == 'value' else c}: {_fmt_num(val)}")
    cmp_info = payload.get("compare") or {}
    if isinstance(cmp_info, dict) and not cmp_info.get("error") and cmp_info.get("rows"):
        cr = cmp_info["rows"][0]
        prev, g = cr[-2], cr[-1]
        if g is not None:
            arrow = "▲ +" if g >= 0 else "▼ "
            parts.append(f"对比: {_fmt_num(prev)} ({arrow}{g}%)")
    text = " | ".join(parts)
    if _HAS_RICH:
        _CONSOLE.print(Panel(text, title="核心指标", border_style="blue"))
    else:
        print(f"\n[核心指标] {text}")
    if payload.get("sql"):
        _print_info(f"SQL: {payload['sql']}")


async def _print_history(sid: str) -> None:
    from agent_lg import list_state_history
    items = await list_state_history(sid)
    if not items:
        _print_info(f"会话 {sid} 暂无 LangGraph 检查点记录。")
        return
    cols = ["step", "steps", "trace_rounds", "pending_tools", "ts", "reply_preview"]
    rows = [[
        it.get("step"),
        it.get("steps"),
        it.get("trace_rounds"),
        ", ".join(it.get("pending_tools") or []) or "-",
        str(it.get("ts") or "")[:19],
        (it.get("reply_preview") or "").replace("\n", " ")[:50],
    ] for it in items]
    _print_table(f"检查点回放 (thread_id={sid})", cols, rows)


async def _interactive_confirm(payload: dict, auto_approve: bool) -> bool:
    tool = payload.get("tool", "")
    reason = payload.get("reason", "")
    args = payload.get("args") or {}
    detail = args.get("sql") or args.get("plan_json") or json.dumps(args, ensure_ascii=False)
    if auto_approve:
        _print_info(f"[确认门-自动放行] {tool}: {reason}")
        return True
    print()
    _print_warn(f"⚠ 触发确认门（{tool}）：{reason}")
    print(f"  内容: {detail}")
    ans = await asyncio.to_thread(input, "  是否允许执行？[y/N]: ")
    return ans.strip().lower() in ("y", "yes", "是")


async def _run_turn(messages: list[dict], mode: str, sid: str,
                    user_regions: list[str] | None, auto_approve: bool,
                    show_thinking: bool) -> str:
    from agent_lg import run_agent_stream
    t0 = time.time()
    reply_buf = ""
    streaming_started = False

    async def _confirm(payload: dict) -> bool:
        return await _interactive_confirm(payload, auto_approve)

    async for ev, data in run_agent_stream(
        messages, mode=mode, sid=sid, user_regions=user_regions,
        thread_id=sid, confirm_handler=_confirm,
    ):
        if ev == "thinking" and show_thinking:
            sys.stdout.write(data.get("text", ""))
            sys.stdout.flush()
        elif ev == "status" and show_thinking:
            _print_info(f"· {data.get('text', '').strip()}")
        elif ev == "skill_loaded":
            _print_info(f"  [skill] 加载 {data.get('skill')} (v{data.get('version')})")
        elif ev == "tool_start":
            if streaming_started:
                print()
                streaming_started = False
            reply_buf = ""
            _print_info(f"  [tool] {data.get('tool')} {json.dumps(data.get('args', {}), ensure_ascii=False)[:120]}")
        elif ev == "tool_end":
            pv = str(data.get("preview", "")).replace("\n", " ")[:100]
            _print_info(f"    ↳ {pv}")
        elif ev == "replan":
            _print_warn(f"  [replan] {data.get('reason', '')}")
        elif ev == "report":
            lines = [f"核心结论: {data.get('conclusion', '')}"]
            for title, key in (("关键发现", "findings"), ("数据证据", "evidence"), ("风险与局限", "risks"), ("建议", "suggestions")):
                items = data.get(key) or []
                if items:
                    lines.append(f"\n{title}:")
                    lines.extend(f"  - {it}" for it in items)
            if _HAS_RICH:
                _CONSOLE.print(Panel("\n".join(lines), title="分析报告", border_style="green"))
            else:
                print("\n[分析报告]\n" + "\n".join(lines))
        elif ev == "kpi":
            _print_kpi(data)
        elif ev == "chart":
            _print_table(
                f"数据报表（{data.get('row_count', len(data.get('rows', [])))} 行 · 语义层 v{data.get('sem_ver', '')}）",
                data.get("columns", []),
                data.get("rows", []),
                sql=data.get("sql", ""),
            )
        elif ev == "reply":
            chunk = data.get("text", "")
            reply_buf += chunk
            if not _HAS_RICH:
                if not streaming_started:
                    print("\nAI> ", end="", flush=True)
                    streaming_started = True
                print(chunk, end="", flush=True)
        elif ev == "final":
            final_reply = data.get("reply") or reply_buf
            if _HAS_RICH and final_reply:
                _CONSOLE.print()
                _CONSOLE.print(Markdown(final_reply))
            elif streaming_started:
                print()
            elif final_reply:
                print(f"\nAI> {final_reply}")
            elapsed = time.time() - t0
            _print_info(f"--- 完成 · steps={data.get('steps', 0)} · {elapsed:.2f}s ---")
            evs = data.get("evidences") or []
            if evs:
                _print_info("来源: " + ", ".join(e.get("url", "") for e in evs[:5] if e.get("url")))
            return final_reply
    return reply_buf


def _print_help() -> None:
    print("""
可用斜杠命令：
  /help                   显示帮助
  /mode <off|standard|deep> 切换推理模式
  /regions <r1,r2|all>    设置区域权限（all 表示不限制）
  /auto <on|off>          切换确认门自动放行
  /thinking <on|off>      切换思考与工具过程显示
  /history                回放当前会话 LangGraph 检查点
  /new                    开启新会话
  /exit                   退出
""".strip())


async def _repl(args: argparse.Namespace) -> None:
    sid = args.sid or f"cli-{uuid.uuid4().hex[:8]}"
    mode = args.mode
    user_regions = [r.strip() for r in args.regions.split(",") if r.strip()] if args.regions else None
    auto_approve = args.auto_approve
    show_thinking = args.show_thinking

    if args.history:
        await _print_history(sid)
        return

    if args.query:
        await _run_turn([{"role": "user", "content": args.query}], mode, sid, user_regions, auto_approve, show_thinking)
        return

    messages: list[dict] = []
    _print_info(f"Agent Pipeline CLI 已启动 | sid={sid} | mode={mode} | regions={user_regions or 'ALL'} | 输入 /help 查看命令")
    while True:
        try:
            line = await asyncio.to_thread(input, "\nYou> ")
        except (EOFError, KeyboardInterrupt):
            print("\n再见。")
            break
        q = line.strip()
        if not q:
            continue
        if q.startswith("/"):
            parts = q.split(maxsplit=1)
            cmd = parts[0].lower()
            arg = parts[1].strip() if len(parts) > 1 else ""
            if cmd in ("/exit", "/quit"):
                print("再见。")
                break
            if cmd == "/help":
                _print_help()
            elif cmd == "/mode" and arg in ("off", "standard", "deep"):
                mode = arg
                _print_info(f"模式已切换为: {mode}")
            elif cmd == "/regions":
                user_regions = None if arg in ("", "all", "ALL") else [r.strip() for r in arg.split(",") if r.strip()]
                _print_info(f"区域权限已设置为: {user_regions or 'ALL'}")
            elif cmd == "/auto":
                auto_approve = arg.lower() in ("on", "true", "1", "yes")
                _print_info(f"确认门自动放行: {'开' if auto_approve else '关'}")
            elif cmd == "/thinking":
                show_thinking = arg.lower() in ("on", "true", "1", "yes")
                _print_info(f"过程思考显示: {'开' if show_thinking else '关'}")
            elif cmd == "/history":
                await _print_history(sid)
            elif cmd == "/new":
                sid = f"cli-{uuid.uuid4().hex[:8]}"
                messages.clear()
                _print_info(f"已开启新会话: sid={sid}")
            else:
                _print_warn(f"未知或参数无效的命令: {q}（输入 /help 查看说明）")
            continue

        messages.append({"role": "user", "content": q})
        reply = await _run_turn(messages, mode, sid, user_regions, auto_approve, show_thinking)
        if reply:
            messages.append({"role": "assistant", "content": reply})


def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(description="Agent Pipeline 交互式 CLI")
    p.add_argument("query", nargs="?", default="", help="单轮查询问题（省略则进入多轮 REPL）")
    p.add_argument("--mode", choices=["off", "standard", "deep"], default="standard", help="推理模式")
    p.add_argument("--regions", default="", help="模拟区域权限，逗号分隔（如 华东,华南）")
    p.add_argument("--sid", default="", help="指定会话/线程 ID")
    p.add_argument("--auto-approve", action="store_true", help="自动放行确认门")
    p.add_argument("--show-thinking", action="store_true", help="显示思考与工具调用过程")
    p.add_argument("--history", action="store_true", help="回放指定会话的 LangGraph 检查点")
    return p


def main() -> None:
    parser = build_parser()
    args = parser.parse_args()
    asyncio.run(_repl(args))


if __name__ == "__main__":
    main()
