"""file-analysis 技能实现：解析上传的表格（CSV/XLSX）与文档（PDF/DOCX/TXT/MD/JSON），并提供分段阅读与轻量关键词检索。"""

from __future__ import annotations

import csv
import io
import json
import math
import os
import re
import uuid
import xml.etree.ElementTree as ET
import zipfile
from pathlib import Path

BASE_DIR = Path(__file__).resolve().parent.parent.parent.parent
UPLOAD_DIR = BASE_DIR / "uploads"
MAX_UPLOAD_BYTES = 10 * 1024 * 1024  # 10 MB

TABLE_EXTS = {".csv", ".xlsx"}
DOC_EXTS = {".pdf", ".docx", ".txt", ".md", ".json", ".log"}
ALLOWED_EXTS = TABLE_EXTS | DOC_EXTS


def _chunk_text(text: str, chunk_size: int = 1000, overlap: int = 120) -> list[dict]:
    """按段落优先切分为带编号的文本块，避免生硬截断句子。"""
    cleaned = re.sub(r"\r\n?", "\n", text or "").strip()
    if not cleaned:
        return []
    paras = [p.strip() for p in re.split(r"\n{2,}", cleaned) if p.strip()]
    chunks: list[dict] = []
    buf = ""
    idx = 0
    for p in paras:
        if len(p) > chunk_size:
            if buf:
                chunks.append({"idx": idx, "text": buf})
                idx += 1
                buf = ""
            step = max(200, chunk_size - overlap)
            for pos in range(0, len(p), step):
                chunks.append({"idx": idx, "text": p[pos:pos + chunk_size]})
                idx += 1
            continue
        if len(buf) + len(p) + 2 <= chunk_size:
            buf = (buf + "\n\n" + p) if buf else p
        else:
            chunks.append({"idx": idx, "text": buf})
            idx += 1
            buf = p
    if buf:
        chunks.append({"idx": idx, "text": buf})
    return chunks


def _parse_docx_bytes(raw: bytes) -> str:
    """零外部依赖解析 .docx 正文与表格文本。"""
    with zipfile.ZipFile(io.BytesIO(raw)) as zf:
        if "word/document.xml" not in zf.namelist():
            return ""
        xml_bytes = zf.read("word/document.xml")
    root = ET.fromstring(xml_bytes)
    ns = {"w": "http://schemas.openxmlformats.org/wordprocessingml/2006/main"}
    paras: list[str] = []
    for p in root.findall(".//w:p", ns):
        texts = [t.text for t in p.findall(".//w:t", ns) if t.text]
        if texts:
            paras.append("".join(texts))
    return "\n\n".join(paras)


def _parse_pdf_bytes(raw: bytes) -> str:
    """优先用 pypdf/fitz 提取 PDF 文本，未安装时提示依赖。"""
    try:
        import pypdf
        reader = pypdf.PdfReader(io.BytesIO(raw))
        pages = []
        for i, page in enumerate(reader.pages):
            txt = (page.extract_text() or "").strip()
            if txt:
                pages.append(f"[第 {i + 1} 页]\n{txt}")
        return "\n\n".join(pages)
    except ImportError:
        try:
            import fitz  # PyMuPDF
            doc = fitz.open(stream=raw, filetype="pdf")
            pages = []
            for i, page in enumerate(doc):
                txt = (page.get_text() or "").strip()
                if txt:
                    pages.append(f"[第 {i + 1} 页]\n{txt}")
            return "\n\n".join(pages)
        except ImportError as e:
            raise RuntimeError("服务端未安装 pypdf（请运行 pip install pypdf 后重试）") from e


def _parse_csv_bytes(raw: bytes) -> tuple[list[str], list[list]]:
    text = None
    for enc in ("utf-8-sig", "utf-8", "gb18030", "gbk"):
        try:
            text = raw.decode(enc)
            break
        except UnicodeDecodeError:
            continue
    if text is None:
        text = raw.decode("utf-8", errors="replace")
    reader = csv.reader(io.StringIO(text))
    all_rows = [r for r in reader if any(str(c).strip() for c in r)]
    if not all_rows:
        return [], []
    cols = [str(c).strip() or f"col_{i + 1}" for i, c in enumerate(all_rows[0])]
    rows = [_coerce_row(r, len(cols)) for r in all_rows[1:5001]]
    return cols, rows


def _parse_xlsx_bytes(raw: bytes) -> tuple[list[str], list[list]]:
    try:
        import openpyxl
        wb = openpyxl.load_workbook(io.BytesIO(raw), read_only=True, data_only=True)
        ws = wb.active
        it = ws.iter_rows(values_only=True)
        header = next(it, None)
        if not header:
            return [], []
        cols = [str(c).strip() if c is not None else f"col_{i + 1}" for i, c in enumerate(header)]
        rows = []
        for idx, r in enumerate(it):
            if idx >= 5000:
                break
            if any(v is not None and str(v).strip() != "" for v in r):
                rows.append(_coerce_row(list(r), len(cols)))
        return cols, rows
    except ImportError as e:
        raise RuntimeError("服务端未安装 openpyxl（请运行 pip install openpyxl 后重试）") from e


def _coerce_row(row: list, width: int) -> list:
    out = []
    for i in range(width):
        v = row[i] if i < len(row) else None
        if isinstance(v, (int, float)) and not isinstance(v, bool):
            out.append(v)
        elif v is None:
            out.append(None)
        else:
            s = str(v).strip()
            if re.fullmatch(r"-?\d+", s):
                out.append(int(s))
            elif re.fullmatch(r"-?\d+\.\d+", s):
                out.append(float(s))
            else:
                out.append(s)
    return out


def process_upload(filename: str, raw: bytes, sid: str = "") -> dict:
    """解析上传文件并落盘缓存（表格生成 artifact_ref，文档切分 chunks）。"""
    safe_name = os.path.basename(filename or "").strip()
    ext = Path(safe_name).suffix.lower()
    if ext not in ALLOWED_EXTS:
        return {"ok": False, "error": f"不支持的文件格式: {ext or '未知'}（支持 {', '.join(sorted(ALLOWED_EXTS))}）"}
    if len(raw) > MAX_UPLOAD_BYTES:
        return {"ok": False, "error": f"文件过大（上限 {MAX_UPLOAD_BYTES // (1024 * 1024)} MB）"}
    if not raw:
        return {"ok": False, "error": "文件内容为空"}

    UPLOAD_DIR.mkdir(parents=True, exist_ok=True)
    file_id = f"f_{uuid.uuid4().hex[:12]}"

    if ext in TABLE_EXTS:
        try:
            cols, rows = _parse_csv_bytes(raw) if ext == ".csv" else _parse_xlsx_bytes(raw)
        except Exception as e:  # noqa: BLE001
            return {"ok": False, "error": str(e)}
        if not cols or not rows:
            return {"ok": False, "error": "表格无有效数据行"}
        aref = f"upload:{file_id}"
        table_payload = {
            "ok": True,
            "file_id": file_id,
            "filename": safe_name,
            "kind": "table",
            "artifact_ref": aref,
            "columns": cols,
            "rows": rows,
            "row_count": len(rows),
            "sql": f"-- 上传文件: {safe_name} ({len(rows)} 行)",
        }
        (UPLOAD_DIR / f"{file_id}.json").write_text(
            json.dumps(table_payload, ensure_ascii=False), encoding="utf-8"
        )
        return {
            "ok": True,
            "file_id": file_id,
            "filename": safe_name,
            "kind": "table",
            "artifact_ref": aref,
            "columns": cols,
            "row_count": len(rows),
            "preview": rows[:3],
        }

    # 文档解析
    try:
        if ext == ".docx":
            text = _parse_docx_bytes(raw)
        elif ext == ".pdf":
            text = _parse_pdf_bytes(raw)
        elif ext == ".json":
            obj = json.loads(raw.decode("utf-8", errors="replace"))
            text = json.dumps(obj, ensure_ascii=False, indent=2)
        else:
            text = raw.decode("utf-8", errors="replace")
    except Exception as e:  # noqa: BLE001
        return {"ok": False, "error": f"文档解析失败: {e}"}

    chunks = _chunk_text(text)
    if not chunks:
        return {"ok": False, "error": "未能从文档中提取到有效文本内容"}

    doc_payload = {
        "ok": True,
        "file_id": file_id,
        "filename": safe_name,
        "kind": "document",
        "sid": sid,
        "total_chars": len(text),
        "chunk_count": len(chunks),
        "chunks": chunks,
    }
    (UPLOAD_DIR / f"{file_id}.json").write_text(
        json.dumps(doc_payload, ensure_ascii=False), encoding="utf-8"
    )
    return {
        "ok": True,
        "file_id": file_id,
        "filename": safe_name,
        "kind": "document",
        "total_chars": len(text),
        "chunk_count": len(chunks),
        "preview": chunks[0]["text"][:200],
    }


def load_uploaded_artifact(file_id: str) -> dict | None:
    fid = os.path.basename((file_id or "").strip())
    p = UPLOAD_DIR / f"{fid}.json"
    if not p.is_file():
        return None
    try:
        return json.loads(p.read_text(encoding="utf-8"))
    except Exception:  # noqa: BLE001
        return None


def read_document(file_id: str, start_chunk: int = 0, limit: int = 5) -> dict:
    """顺序读取已上传文档的正文段落。"""
    doc = load_uploaded_artifact(file_id)
    if not doc:
        return {"ok": False, "error": f"未找到上传文件: {file_id}"}
    if doc.get("kind") != "document":
        return {"ok": False, "error": f"该文件为表格类型（artifact_ref={doc.get('artifact_ref')}），请使用 inspect_result 或 data-analysis 分析"}
    chunks = doc.get("chunks") or []
    start = max(0, int(start_chunk or 0))
    lim = max(1, min(int(limit or 5), 10))
    return {
        "ok": True,
        "file_id": doc["file_id"],
        "filename": doc["filename"],
        "total_chunks": len(chunks),
        "start_chunk": start,
        "chunks": chunks[start:start + lim],
    }


def _tokenize_mixed(text: str) -> list[str]:
    """中英文混合分词（英文按词，中文按单字+双字滑窗，零外部依赖）。"""
    t = (text or "").lower()
    en = re.findall(r"[a-z0-9_]+", t)
    zh_chars = re.findall(r"[\u4e00-\u9fff]", t)
    zh_bi = [zh_chars[i] + zh_chars[i + 1] for i in range(len(zh_chars) - 1)]
    return en + zh_chars + zh_bi


def search_document(file_id: str, query: str, top_k: int = 4) -> dict:
    """轻量 BM25/词频关键词检索，定位长文档中最相关段落（无需向量数据库）。"""
    doc = load_uploaded_artifact(file_id)
    if not doc:
        return {"ok": False, "error": f"未找到上传文件: {file_id}"}
    if doc.get("kind") != "document":
        return {"ok": False, "error": f"该文件为表格类型（artifact_ref={doc.get('artifact_ref')}），请使用 inspect_result 按列筛选"}
    chunks = doc.get("chunks") or []
    q_toks = set(_tokenize_mixed(query))
    if not q_toks or not chunks:
        return {"ok": True, "file_id": doc["file_id"], "filename": doc["filename"], "matches": chunks[:3]}

    n_docs = len(chunks)
    doc_toks = [_tokenize_mixed(c.get("text", "")) for c in chunks]
    df: dict[str, int] = {}
    for toks in doc_toks:
        for w in set(toks):
            if w in q_toks:
                df[w] = df.get(w, 0) + 1

    avg_len = sum(len(t) for t in doc_toks) / max(n_docs, 1)
    scored: list[tuple[float, dict]] = []
    for c, toks in zip(chunks, doc_toks):
        if not toks:
            continue
        tf_map: dict[str, int] = {}
        for w in toks:
            if w in q_toks:
                tf_map[w] = tf_map.get(w, 0) + 1
        score = 0.0
        dl = len(toks)
        for w, tf in tf_map.items():
            idf = math.log(1 + (n_docs - df.get(w, 0) + 0.5) / (df.get(w, 0) + 0.5))
            denom = tf + 1.5 * (1 - 0.75 + 0.75 * dl / max(avg_len, 1.0))
            score += idf * (tf * 2.5) / max(denom, 1e-6)
        if score > 0:
            scored.append((round(score, 3), c))

    scored.sort(key=lambda x: x[0], reverse=True)
    top_k = max(1, min(int(top_k or 4), 8))
    matches = [{"idx": c["idx"], "score": sc, "text": c["text"]} for sc, c in scored[:top_k]]
    return {
        "ok": True,
        "file_id": doc["file_id"],
        "filename": doc["filename"],
        "query": query,
        "matches": matches if matches else [{"idx": c["idx"], "score": 0.0, "text": c["text"]} for c in chunks[:2]],
    }
