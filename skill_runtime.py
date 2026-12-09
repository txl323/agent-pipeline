"""Agent Skills 规范运行时（v2）。
- 加载：启动时扫描 skills/ 目录，只解析 SKILL.md 的 YAML frontmatter（name/description），不读取正文
- 渐进式披露：第一层只暴露 name+description；第二层 load_skill_body 按需读取正文；
  第三层 load_skill_resource 按需读取 references/ 资源；脚本 load_scripts 懒加载且缓存
- 校验：name 必填、description 必填、name 格式合法、目录名与 name 一致、重复 name 报错、
  frontmatter 非法时明确记录（SKILL_ERRORS，不中断启动）
- 记忆：只保留写入（remember_skill），系统提示注入暂时关闭（memory_context 返回空），
  避免全局跨会话失败记录污染当前请求
"""
from __future__ import annotations
import importlib.util
import inspect
import os
import re
import pymysql
import db_pool
from dotenv import load_dotenv

load_dotenv()

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
SKILLS_DIR = os.path.join(BASE_DIR, "skills")

# name 合法格式：小写字母/数字/连字符，1-64 字符，字母或数字开头
_NAME_RE = re.compile(r"^[a-z0-9][a-z0-9-]{0,63}$")
# description 长度上限（第一层披露注入系统提示词，需控制 token）
_DESC_MAX = 1024

# 启动校验问题记录（供诊断，不中断启动）
SKILL_ERRORS: list[str] = []

# ---------------- frontmatter 解析 ----------------
_FM_RE = re.compile(r"^---\s*\n(.*?)\n---\s*\n", re.S)


def _parse_frontmatter(text: str) -> dict:
    """解析 SKILL.md 的 YAML frontmatter（轻量实现，仅支持扁平 key: value）。"""
    m = _FM_RE.match(text)
    if not m:
        return {}
    out: dict = {}
    for line in m.group(1).splitlines():
        if ":" not in line:
            continue
        k, _, v = line.partition(":")
        out[k.strip()] = v.strip()
    return out


# ---------------- 技能注册表 ----------------
class Skill:
    def __init__(self, name: str, description: str, path: str, version: str = "unknown"):
        self.name = name
        self.description = description
        self.version = version        # 技能版本（frontmatter 可选字段）
        self.path = path                # 技能目录
        self._body: str | None = None    # 第二层：正文，按需读取
        self._funcs: dict | None = None  # 第三层：脚本函数表，懒加载缓存

    # ---- 第二层披露：正文 ----
    def body(self) -> str:
        """按需读取 SKILL.md 正文（剥离 frontmatter），缓存。"""
        if self._body is None:
            md = os.path.join(self.path, "SKILL.md")
            with open(md, encoding="utf-8") as f:
                text = f.read()
            m = _FM_RE.match(text)
            self._body = text[m.end():].strip() if m else text.strip()
        return self._body

    # ---- 第三层披露：资源 ----
    def resource(self, rel_path: str) -> str:
        """按需读取技能目录内资源（如 references/plan_schema.md），防目录穿越。"""
        base = os.path.realpath(self.path)
        target = os.path.realpath(os.path.join(base, rel_path))
        if not (target == base or target.startswith(base + os.sep)):
            raise ValueError(f"非法资源路径（目录穿越）：{rel_path}")
        if not os.path.isfile(target):
            raise FileNotFoundError(f"技能 {self.name} 无资源：{rel_path}")
        with open(target, encoding="utf-8") as f:
            return f.read()

    # ---- 第三层披露：脚本 ----
    def load_scripts(self) -> dict:
        """加载技能脚本，返回函数表。懒加载且只加载一次（缓存）。"""
        if self._funcs is not None:
            return self._funcs
        funcs: dict = {}
        scripts_dir = os.path.join(self.path, "scripts")
        if os.path.isdir(scripts_dir):
            for fn in sorted(os.listdir(scripts_dir)):
                if not fn.endswith(".py"):
                    continue
                mod_name = f"skill_{self.name}_{fn[:-3]}"
                spec = importlib.util.spec_from_file_location(mod_name, os.path.join(scripts_dir, fn))
                mod = importlib.util.module_from_spec(spec)
                spec.loader.exec_module(mod)
                for attr in dir(mod):
                    obj = getattr(mod, attr)
                    if callable(obj) and not attr.startswith("_") and getattr(obj, "__module__", "") == mod_name:
                        funcs[attr] = obj
        self._funcs = funcs
        return funcs


def load_skills() -> dict[str, Skill]:
    """第一层披露：扫描 skills/ 目录，只解析 frontmatter（不读正文），返回 name -> Skill。
    校验失败的技术能跳过并记录到 SKILL_ERRORS，不中断启动。"""
    skills: dict[str, Skill] = {}
    SKILL_ERRORS.clear()
    if not os.path.isdir(SKILLS_DIR):
        return skills
    for entry in sorted(os.listdir(SKILLS_DIR)):
        dpath = os.path.join(SKILLS_DIR, entry)
        md = os.path.join(dpath, "SKILL.md")
        if not os.path.isdir(dpath) or not os.path.isfile(md):
            continue
        try:
            with open(md, encoding="utf-8") as f:
                text = f.read()
        except OSError as e:
            SKILL_ERRORS.append(f"{entry}: SKILL.md 读取失败 {e}")
            continue
        fm = _parse_frontmatter(text)
        if not fm:
            SKILL_ERRORS.append(f"{entry}: SKILL.md 缺少合法 frontmatter（--- name/description ---）")
            continue
        name = fm.get("name", "").strip()
        desc = fm.get("description", "").strip()
        if not name:
            SKILL_ERRORS.append(f"{entry}: frontmatter 缺少 name")
            continue
        if not _NAME_RE.match(name):
            SKILL_ERRORS.append(f"{entry}: name 非法（{name}），须为小写字母/数字/连字符，1-64 字符")
            continue
        if not desc:
            SKILL_ERRORS.append(f"{entry}: frontmatter 缺少 description")
            continue
        if len(desc) > _DESC_MAX:
            SKILL_ERRORS.append(f"{entry}: description 超长（{len(desc)}>{_DESC_MAX}），已截断")
            desc = desc[:_DESC_MAX]
        if name != entry:
            SKILL_ERRORS.append(f"{entry}: 目录名与 name（{name}）不一致，已跳过")
            continue
        if name in skills:
            SKILL_ERRORS.append(f"{name}: 重复技能名，后出现的目录 {entry} 已跳过")
            continue
        skills[name] = Skill(name, desc, dpath, fm.get("version", "unknown").strip() or "unknown")
    return skills


# ---------------- 按需加载接口（供 load_skill 工具调用） ----------------
def load_skill_body(name: str) -> str:
    """第二层披露：按需读取技能正文。技能不存在时抛 KeyError。"""
    skills = load_skills()
    if name not in skills:
        raise KeyError(f"技能不存在：{name}（可用：{', '.join(sorted(skills))}）")
    return skills[name].body()


def load_skill_resource(name: str, rel_path: str) -> str:
    """第三层披露：按需读取技能资源（防目录穿越）。"""
    skills = load_skills()
    if name not in skills:
        raise KeyError(f"技能不存在：{name}")
    return skills[name].resource(rel_path)



def list_skill_resources(name: str) -> list[str]:
    """列出技能 references/ 目录下的相对资源路径清单。"""
    skills = load_skills()
    sk = skills.get(name)
    if not sk:
        return []
    ref_dir = os.path.join(sk.path, "references")
    if not os.path.isdir(ref_dir):
        return []
    out: list[str] = []
    for root, _, files in os.walk(ref_dir):
        for fn in sorted(files):
            rel = os.path.relpath(os.path.join(root, fn), sk.path).replace(os.sep, "/")
            out.append(rel)
    return out


def get_skill(name: str) -> Skill | None:
    """获取技能对象（含脚本函数表）。"""
    skills = load_skills()
    return skills.get(name)


# ---------------- 技能记忆（MySQL 持久化，只写不注入） ----------------
def _db():
    """连接 Agent 独立状态库（优先 AGENT_DB_*，向后兼容回退 DB_*），经连接池复用。"""
    return db_pool.connect(
        host=os.environ.get("AGENT_DB_HOST") or os.environ["DB_HOST"],
        port=int(os.environ.get("AGENT_DB_PORT") or os.environ.get("DB_PORT", "3306")),
        user=os.environ.get("AGENT_DB_USER") or os.environ["DB_USER"],
        password=os.environ.get("AGENT_DB_PASSWORD") or os.environ["DB_PASSWORD"],
        database=os.environ.get("AGENT_DB_NAME") or os.environ.get("DB_NAME", "agent_pipeline"),
        charset="utf8mb4",
        autocommit=True,
    )


def init_memory() -> None:
    """初始化技能记忆表。"""
    with _db() as c, c.cursor() as cur:
        cur.execute(
            "CREATE TABLE IF NOT EXISTS skill_memory ("
            "id INT AUTO_INCREMENT PRIMARY KEY,"
            "skill VARCHAR(64) NOT NULL, func VARCHAR(64) NOT NULL,"
            "sid VARCHAR(64), ok TINYINT(1), summary VARCHAR(500),"
            "created_at DATETIME DEFAULT CURRENT_TIMESTAMP,"
            "INDEX idx_skill (skill), INDEX idx_sid (sid))"
        )


def remember_skill(skill: str, func: str, sid: str, ok: bool, summary: str) -> None:
    """记录一次技能使用（记忆写入，保留）。"""
    try:
        with _db() as c, c.cursor() as cur:
            cur.execute(
                "INSERT INTO skill_memory (skill, func, sid, ok, summary) VALUES (%s,%s,%s,%s,%s)",
                (skill, func, sid, 1 if ok else 0, summary[:500]),
            )
    except Exception:  # noqa: BLE001
        pass


def recall_skills(limit: int = 8) -> list[dict]:
    """跨会话回忆：最近使用的技能记录（诊断用，不注入系统提示词）。"""
    try:
        with _db() as c, c.cursor(pymysql.cursors.DictCursor) as cur:
            cur.execute(
                "SELECT skill, func, ok, summary, created_at FROM skill_memory "
                "ORDER BY id DESC LIMIT %s", (limit,))
            return [dict(r) for r in cur.fetchall()]
    except Exception:  # noqa: BLE001
        return []


def format_memory_rows(rows: list[dict], max_chars: int = 800) -> str:
    """将高频成功记录格式化为系统提示参考片段（过滤失败记录，控制 token 上限）。"""
    if not rows:
        return ""
    lines = ["（仅列举高频成功的工具调用摘要，供口径与参数参考；严禁直接复用历史数字：）"]
    total = len(lines[0])
    for r in rows:
        skill = r.get("skill", "")
        func = r.get("func", "")
        cnt = r.get("cnt", 1)
        summary = str(r.get("summary") or "").replace("\n", " ").strip()[:140]
        if not summary:
            continue
        line = f"- [{skill}/{func} ×{cnt}] {summary}"
        if total + len(line) + 1 > max_chars:
            break
        lines.append(line)
        total += len(line) + 1
    return "\n".join(lines) if len(lines) > 1 else ""


def memory_context(limit: int = 5) -> str:
    """正反馈记忆检索：只查询 ok=1 的高频成功记录（过滤失败噪音），按频次与近期度排序。"""
    try:
        with _db() as c, c.cursor(pymysql.cursors.DictCursor) as cur:
            cur.execute(
                "SELECT skill, func, summary, COUNT(*) AS cnt, MAX(id) AS last_id "
                "FROM skill_memory WHERE ok = 1 AND func IN ('query_data', 'validate_inject') "
                "GROUP BY skill, func, summary "
                "ORDER BY cnt DESC, last_id DESC LIMIT %s",
                (limit,),
            )
            rows = [dict(r) for r in cur.fetchall()]
        return format_memory_rows(rows)
    except Exception:  # noqa: BLE001
        return ""


# ---------------- 工具 Schema 自动推导 ----------------
_PARAM_DOC_RE = re.compile(r"^\s*(?:[-*]\s+)?([a-zA-Z_][a-zA-Z0-9_]*)\s*[:：]\s*(.+)$")


def _annotation_to_json_schema(ann, default=inspect.Parameter.empty) -> dict:
    """将 Python 类型标注（含字符串前向引用/Union）转为 OpenAI Function Calling JSON Schema。"""
    if ann is inspect.Parameter.empty or ann is None:
        if isinstance(default, bool):
            return {"type": "boolean"}
        if isinstance(default, int):
            return {"type": "integer"}
        if isinstance(default, float):
            return {"type": "number"}
        if isinstance(default, list):
            return {"type": "array", "items": {"type": "string"}}
        if isinstance(default, dict):
            return {"type": "object"}
        return {"type": "string"}

    raw = ann if isinstance(ann, str) else getattr(ann, "__name__", str(ann))
    raw_l = raw.lower().strip()
    # 处理 Optional / Union（如 "str | list[str]" 或 "int | None"）：优先取首个非 None 类型
    parts = [p.strip() for p in re.split(r"\|", raw_l) if p.strip() and p.strip() != "none"]
    primary = parts[0] if parts else raw_l
    if primary.startswith("optional[") and primary.endswith("]"):
        primary = primary[9:-1].strip()
    if primary in ("bool", "boolean"):
        return {"type": "boolean"}
    if primary in ("int", "integer"):
        return {"type": "integer"}
    if primary in ("float", "number", "decimal"):
        return {"type": "number"}
    if primary.startswith("list") or primary.startswith("tuple") or primary.startswith("sequence"):
        return {"type": "array", "items": {"type": "string"}}
    if primary.startswith("dict") or primary.startswith("mapping"):
        return {"type": "object"}
    return {"type": "string"}


def infer_tool_schema(fn, skill_name: str, skill_desc: str = "") -> dict:
    """基于函数签名、类型标注与 docstring 自动推导 OpenAI Function Calling 工具 Schema。"""
    doc = inspect.getdoc(fn) or ""
    doc_lines = [ln.strip() for ln in doc.splitlines() if ln.strip()]
    first_line = doc_lines[0] if doc_lines else (skill_desc[:180] if skill_desc else fn.__name__)

    param_docs: dict[str, str] = {}
    for ln in doc_lines[1:]:
        m = _PARAM_DOC_RE.match(ln)
        if m:
            param_docs[m.group(1)] = m.group(2).strip()[:200]

    sig = inspect.signature(fn)
    props: dict[str, dict] = {}
    required: list[str] = []
    for pname, param in sig.parameters.items():
        if pname.startswith("_") or param.kind in (inspect.Parameter.VAR_POSITIONAL, inspect.Parameter.VAR_KEYWORD):
            continue
        p_schema = _annotation_to_json_schema(param.annotation, param.default)
        if pname in param_docs:
            p_schema["description"] = param_docs[pname]
        props[pname] = p_schema
        if param.default is inspect.Parameter.empty:
            required.append(pname)

    return {
        "type": "function",
        "function": {
            "name": fn.__name__,
            "description": f"[{skill_name}] {first_line[:200]}",
            "parameters": {
                "type": "object",
                "properties": props,
                "required": required,
            },
        },
    }


def skill_usage_stats(days: int = 7, limit: int = 20) -> list[dict]:
    """统计近 N 天各技能及工具的调用频次与成功率（供管理后台可视化）。"""
    days = max(1, min(90, int(days)))
    limit = max(1, min(50, int(limit)))
    try:
        with _db() as c, c.cursor(pymysql.cursors.DictCursor) as cur:
            cur.execute(
                "SELECT skill, func, COUNT(*) AS calls, SUM(ok) AS ok_count, "
                "MAX(created_at) AS last_used "
                "FROM skill_memory WHERE created_at >= NOW() - INTERVAL %s DAY "
                "GROUP BY skill, func ORDER BY calls DESC LIMIT %s",
                (days, limit),
            )
            rows = []
            for r in cur.fetchall() or []:
                calls = int(r.get("calls") or 0)
                ok_cnt = int(r.get("ok_count") or 0)
                lu = r.get("last_used")
                rows.append({
                    "skill": r.get("skill") or "",
                    "func": r.get("func") or "",
                    "calls": calls,
                    "ok_count": ok_cnt,
                    "success_rate": round(ok_cnt / calls * 100.0, 1) if calls else 0.0,
                    "last_used": lu.isoformat() if hasattr(lu, "isoformat") else (str(lu) if lu else ""),
                })
            return rows
    except Exception:  # noqa: BLE001
        return []
