"""Agent Harness 核心运行护栏模块（零重型外部依赖，4C4G 友好）。

统一封装 Agent 执行期的 3 类核心护栏，与 agent_lg.py 解耦、可独立单测与离线回放：
1. LoopGuard：检测重复相同参数调用与连续失败死循环，提前熔断避免烧光步数与 Token；
2. TokenTracker：从 LLM 流式 chunk / 响应采集真实 prompt/completion/total Token 消耗，并支持单轮成本预算上限；
3. DeterministicVerifier：零 Token 确定性硬校验（导出链接遗漏、非空结果误报无数据、BOM 缺料/质量低分关键结论遗漏）。
"""
from __future__ import annotations

import hashlib
import json
import os
import re
from dataclasses import dataclass, field
from typing import Any


def _env_int(name: str, default: int) -> int:
    try:
        return int(os.environ.get(name, str(default)).strip())
    except (TypeError, ValueError):
        return default


# ---------------- 1. 死循环与连续失败熔断 ----------------
class LoopGuard:
    """防止模型反复调用相同工具参数或陷入连续报错死循环。"""

    def __init__(
        self,
        max_identical_calls: int | None = None,
        max_consecutive_errors: int | None = None,
    ) -> None:
        self.max_identical_calls = max(
            1,
            _env_int("MAX_IDENTICAL_TOOL_CALLS", 1) if max_identical_calls is None else int(max_identical_calls),
        )
        self.max_consecutive_errors = max(
            2,
            _env_int("MAX_CONSECUTIVE_TOOL_ERRORS", 3) if max_consecutive_errors is None else int(max_consecutive_errors),
        )
        self.seen_calls: dict[str, int] = {}
        self.consecutive_errors: int = 0
        self.total_errors: int = 0
        self.blocked_calls: int = 0
        self.last_error_tool: str = ""

    @staticmethod
    def canonical_call_key(fname: str, args: dict | None) -> str:
        """将工具名与参数归一化为稳定哈希键（忽略 key 顺序）。"""
        try:
            payload = json.dumps(args or {}, ensure_ascii=False, sort_keys=True, default=str)
        except Exception:  # noqa: BLE001
            payload = str(args or "")
        digest = hashlib.sha256(f"{fname}:{payload}".encode("utf-8", "replace")).hexdigest()[:16]
        return f"{fname}:{digest}"

    def check_call(self, fname: str, args: dict | None) -> tuple[bool, str]:
        """执行前检查：返回 (是否放行, 拦截原因)。"""
        # load_skill / load_skill_resource 属轻读取且允许重读，不计入死循环拦截
        if fname in ("load_skill", "load_skill_resource"):
            return True, ""

        if self.consecutive_errors >= self.max_consecutive_errors:
            self.blocked_calls += 1
            return (
                False,
                f"工具已连续失败 {self.consecutive_errors} 次（最近失败：{self.last_error_tool or fname}），"
                "已触发熔断：请勿继续盲目重试同类工具，请切换查询维度/备选工具，或如实向用户说明阻塞原因。",
            )

        key = self.canonical_call_key(fname, args)
        cnt = self.seen_calls.get(key, 0)
        if cnt >= self.max_identical_calls:
            self.blocked_calls += 1
            return (
                False,
                f"重复调用拦截：工具 {fname} 已使用完全相同的参数执行过 {cnt} 次。"
                "请直接复用已有结果或修改查询条件后再调用。",
            )
        return True, ""

    def record_result(self, fname: str, args: dict | None, ok: bool, error: str = "") -> str:
        """执行后记账：返回可选的策略切换提示（仅在达到连续错误阈值时非空）。"""
        if fname not in ("load_skill", "load_skill_resource"):
            key = self.canonical_call_key(fname, args)
            self.seen_calls[key] = self.seen_calls.get(key, 0) + 1

        if ok:
            self.consecutive_errors = 0
            return ""

        self.consecutive_errors += 1
        self.total_errors += 1
        self.last_error_tool = fname
        if self.consecutive_errors >= self.max_consecutive_errors:
            return (
                f"连续 {self.consecutive_errors} 次工具执行失败（最近：{fname} -> {error[:80]}），"
                "建议停止重复试错并改用备选方案或直接说明口径限制。"
            )
        return ""

    def snapshot(self) -> dict[str, int]:
        return {
            "unique_calls": len(self.seen_calls),
            "total_errors": self.total_errors,
            "consecutive_errors": self.consecutive_errors,
            "blocked_calls": self.blocked_calls,
        }


# ---------------- 2. 真实 Token 计量与成本预算 ----------------
class TokenTracker:
    """采集 LLM 流式/非流式真实 Token 消耗并校验单轮预算上限。"""

    def __init__(self, max_tokens: int | None = None) -> None:
        self.max_tokens = (
            max(0, _env_int("MAX_TOKENS_PER_RUN", 0))
            if max_tokens is None
            else max(0, int(max_tokens))
        )
        self.prompt_tokens: int = 0
        self.completion_tokens: int = 0
        self.total_tokens: int = 0
        self._seen_turn_totals: int = 0

    @staticmethod
    def extract_usage(obj: Any) -> tuple[int, int, int]:
        """兼容 LangChain usage_metadata / response_metadata.token_usage / 原始 dict。"""
        if obj is None:
            return 0, 0, 0
        um = getattr(obj, "usage_metadata", None)
        if not um and isinstance(obj, dict):
            um = obj.get("usage_metadata") or obj.get("token_usage") or obj
        if not um:
            rm = getattr(obj, "response_metadata", None)
            if isinstance(rm, dict):
                um = rm.get("token_usage") or rm.get("usage")
        if not isinstance(um, dict):
            return 0, 0, 0
        pt = int(um.get("input_tokens") or um.get("prompt_tokens") or 0)
        ct = int(um.get("output_tokens") or um.get("completion_tokens") or 0)
        tt = int(um.get("total_tokens") or (pt + ct))
        return max(0, pt), max(0, ct), max(0, tt)

    def add(self, prompt_tokens: int, completion_tokens: int, total_tokens: int = 0) -> None:
        pt = max(0, int(prompt_tokens or 0))
        ct = max(0, int(completion_tokens or 0))
        tt = max(0, int(total_tokens or (pt + ct)))
        if pt == 0 and ct == 0 and tt == 0:
            return
        self.prompt_tokens += pt
        self.completion_tokens += ct
        self.total_tokens += tt if tt >= (pt + ct) else (pt + ct)

    def add_from_message(self, msg: Any) -> None:
        pt, ct, tt = self.extract_usage(msg)
        self.add(pt, ct, tt)

    def budget_exceeded(self) -> tuple[bool, str]:
        if self.max_tokens > 0 and self.total_tokens >= self.max_tokens:
            return (
                True,
                f"本轮已消耗 {self.total_tokens} tokens（达到上限 {self.max_tokens}），"
                "请立即停止调用工具并基于已有数据给出最终答复。",
            )
        return False, ""

    def to_dict(self) -> dict[str, int]:
        return {
            "prompt_tokens": self.prompt_tokens,
            "completion_tokens": self.completion_tokens,
            "total_tokens": self.total_tokens,
        }


# ---------------- 3. 零 Token 确定性硬校验 ----------------
_FALSE_EMPTY_RE = re.compile(
    r"(未查到任何数据|没有查询到任何数据|查询结果为空|库中无相关记录|未能查到任何记录)"
)


class DeterministicVerifier:
    """在 verify_llm 之前执行的零 Token 确定性契约核验。"""

    @staticmethod
    def check(
        final_reply: str,
        trace: list[dict] | None = None,
        artifact_results: dict[str, dict] | None = None,
        tool_outputs: list[tuple[str, Any]] | None = None,
    ) -> list[str]:
        violations: list[str] = []
        reply = (final_reply or "").strip()
        if not reply:
            violations.append("最终回复为空，请基于已查到的数据给出清晰结论。")
            return violations

        outputs = list(tool_outputs or [])

        # 规则 1：导出工具成功时，回复必须包含下载链接或文件名
        for fname, res in outputs:
            if fname in ("export_csv", "export_excel") and isinstance(res, dict) and res.get("ok"):
                url = str(res.get("download_url") or "").strip()
                fname_only = os.path.basename(url) if url else ""
                if url and (url not in reply and (not fname_only or fname_only not in reply)):
                    violations.append(
                        f"已通过 {fname} 成功导出文件（{url}），但最终回复漏贴下载链接，请补充可点击的 Markdown 链接。"
                    )

        # 规则 2：已查出非空数据行，严禁回复“未查到任何数据/查询结果为空”
        has_non_empty_rows = False
        for _, art in (artifact_results or {}).items():
            if isinstance(art, dict) and art.get("ok") is not False and len(art.get("rows") or []) > 0:
                has_non_empty_rows = True
                break
        if not has_non_empty_rows:
            for fname, res in outputs:
                if fname in ("query_data", "free_query", "explode_bom", "check_bom_shortage") and isinstance(res, dict) and res.get("ok"):
                    if len(res.get("rows") or []) > 0 or int(res.get("row_count") or 0) > 0:
                        has_non_empty_rows = True
                        break
        if has_non_empty_rows and _FALSE_EMPTY_RE.search(reply):
            violations.append(
                "本轮查询已返回非空数据结果，但回复却声称未查到数据；请依据实际返回的数据行如实总结。"
            )

        # 规则 3：BOM 缺料预警 / 数据质量低分的关键结论不得遗漏
        for fname, res in outputs:
            if fname == "check_bom_shortage" and isinstance(res, dict) and res.get("ok"):
                if res.get("is_ready") is False and int(res.get("shortage_material_count") or 0) > 0:
                    if ("缺料" not in reply) and ("缺口" not in reply) and ("不足" not in reply):
                        violations.append(
                            f"BOM 齐套检查发现 {res.get('shortage_material_count')} 种物料缺料"
                            f"（最大可生产 {res.get('max_buildable_qty')} 套），但回复未明确指出缺料风险，请补充。"
                        )
            elif fname == "audit_data_quality" and isinstance(res, dict) and res.get("ok"):
                score = res.get("quality_score")
                if isinstance(score, (int, float)) and score < 80:
                    if str(int(score)) not in reply and ("问题" not in reply and "异常" not in reply):
                        violations.append(
                            f"数据质量体检评分为 {score}（{res.get('grade', '')} 级），请明确列出评分与主要数据质量问题。"
                        )

        return violations

    @staticmethod
    def format_nudge(violations: list[str]) -> str:
        if not violations:
            return ""
        items = "\n".join(f"- {v}" for v in violations)
        return f"（确定性核验未通过，请修正以下问题后重新给出完整答复：\n{items}\n）"


# ---------------- 4. 单次运行的 Harness 上下文 ----------------
@dataclass
class HarnessContext:
    loop_guard: LoopGuard = field(default_factory=LoopGuard)
    token_tracker: TokenTracker = field(default_factory=TokenTracker)
    verifier: DeterministicVerifier = field(default_factory=DeterministicVerifier)
    tool_outputs: list[tuple[str, Any]] = field(default_factory=list)
    deterministic_blocks: int = 0

    @classmethod
    def from_env(cls) -> "HarnessContext":
        return cls(
            loop_guard=LoopGuard(),
            token_tracker=TokenTracker(),
            verifier=DeterministicVerifier(),
        )

    def record_tool_output(self, fname: str, result: Any) -> None:
        self.tool_outputs.append((fname, result))

    def summary(self) -> dict[str, Any]:
        return {
            "loop_guard": self.loop_guard.snapshot(),
            "usage": self.token_tracker.to_dict(),
            "deterministic_blocks": self.deterministic_blocks,
        }
