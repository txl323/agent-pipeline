"""web-search 技能实现：网页搜索（API 优先 + Bing 降级）与带 SSRF 护栏的页面抓取。"""

from __future__ import annotations

import ipaddress
import os
import re
import socket
from urllib.parse import urlparse

_MAX_FETCH_BYTES = 1_048_576  # 1 MB 响应体上限，防止大文件 OOM
_BLOCKED_HOSTS = {"localhost", "localhost.localdomain", "metadata.google.internal"}


def _is_forbidden_ip(ip_str: str) -> bool:
    try:
        ip = ipaddress.ip_address(ip_str)
    except ValueError:
        return True
    return (
        ip.is_private
        or ip.is_loopback
        or ip.is_link_local
        or ip.is_multicast
        or ip.is_reserved
        or ip.is_unspecified
    )


def validate_public_url(url: str) -> tuple[bool, str]:
    """SSRF 护栏：仅允许公网 http/https URL，拦截回环、内网、链路本地与云元数据地址。"""
    u = (url or "").strip()
    if not u:
        return False, "URL 不能为空"
    parsed = urlparse(u)
    if parsed.scheme not in ("http", "https"):
        return False, f"仅允许 http/https 协议，拒绝: {parsed.scheme or '空'}"
    host = (parsed.hostname or "").strip().lower()
    if not host:
        return False, "URL 缺少合法主机名"
    if host in _BLOCKED_HOSTS or host.endswith(".local") or host.endswith(".internal"):
        return False, f"禁止访问内网或本地主机: {host}"
    # 若本身是 IP 字面量直接判定
    try:
        ipaddress.ip_address(host)
        if _is_forbidden_ip(host):
            return False, f"禁止访问非公网 IP: {host}"
        return True, ""
    except ValueError:
        pass
    # 域名解析校验全部解析出的 IP
    try:
        infos = socket.getaddrinfo(host, parsed.port or (443 if parsed.scheme == "https" else 80), type=socket.SOCK_STREAM)
    except OSError as e:
        return False, f"域名解析失败: {e}"
    if not infos:
        return False, f"域名无解析记录: {host}"
    for info in infos:
        ip_str = info[4][0]
        if _is_forbidden_ip(ip_str):
            return False, f"域名 {host} 解析到内网/受限 IP ({ip_str})，已拦截"
    return True, ""


def _search_tavily(query: str, max_results: int, api_key: str) -> list[dict] | None:
    import httpx
    resp = httpx.post(
        "https://api.tavily.com/search",
        json={"api_key": api_key, "query": query, "max_results": max_results},
        timeout=15,
    )
    resp.raise_for_status()
    items = resp.json().get("results") or []
    return [
        {
            "title": str(it.get("title") or "")[:120],
            "url": str(it.get("url") or ""),
            "snippet": str(it.get("content") or "")[:300],
        }
        for it in items[:max_results]
        if it.get("url")
    ]


def _search_serper(query: str, max_results: int, api_key: str) -> list[dict] | None:
    import httpx
    resp = httpx.post(
        "https://google.serper.dev/search",
        headers={"X-API-KEY": api_key, "Content-Type": "application/json"},
        json={"q": query, "num": max_results},
        timeout=15,
    )
    resp.raise_for_status()
    items = resp.json().get("organic") or []
    return [
        {
            "title": str(it.get("title") or "")[:120],
            "url": str(it.get("link") or ""),
            "snippet": str(it.get("snippet") or "")[:300],
        }
        for it in items[:max_results]
        if it.get("link")
    ]


def web_search(query: str, max_results: int = 5) -> list[dict] | dict:
    """网页搜索：优先使用 TAVILY_API_KEY / SERPER_API_KEY，未配置时降级 cn.bing.com。"""
    import html as html_mod
    max_results = max(1, min(int(max_results or 5), 10))
    tavily_key = os.environ.get("TAVILY_API_KEY", "").strip()
    serper_key = os.environ.get("SERPER_API_KEY", "").strip()

    if tavily_key:
        try:
            res = _search_tavily(query, max_results, tavily_key)
            if res:
                return res
        except Exception:  # noqa: BLE001
            pass
    if serper_key:
        try:
            res = _search_serper(query, max_results, serper_key)
            if res:
                return res
        except Exception:  # noqa: BLE001
            pass

    try:
        import httpx
        resp = httpx.get(
            "https://cn.bing.com/search",
            params={"q": query, "count": max_results},
            timeout=15,
            headers={"User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
                                 "AppleWebKit/537.36 (KHTML, like Gecko) "
                                 "Chrome/124.0 Safari/537.36",
                     "Accept-Language": "zh-CN,zh;q=0.9"},
            follow_redirects=True,
        )
        resp.raise_for_status()
        page = resp.text
        results: list[dict] = []
        # 通用提取顶部精选/答案卡片（b_ans：覆盖天气、汇率、百科、计算等各类直出卡片）
        for ans in re.findall(r'<li class="b_ans[^"]*"[\s\S]*?</li>', page)[:2]:
            clean_ans = re.sub(r"<(script|style)[\s\S]*?</\1>", " ", ans, flags=re.I)
            clean_ans = re.sub(r"<[^>]+>", " ", clean_ans)
            clean_ans = re.sub(r"\s+", " ", html_mod.unescape(clean_ans)).strip()
            if len(clean_ans) >= 12:
                results.append({
                    "title": "搜索引擎精选摘要卡片",
                    "url": f"https://cn.bing.com/search?q={query}",
                    "snippet": clean_ans[:300],
                })
        for block in re.findall(r'<li class="b_algo"[\s\S]*?</li>', page)[:max_results]:
            m = re.search(r'<h2><a[^>]*href="([^"]+)"[^>]*>([\s\S]*?)</a></h2>', block)
            if not m:
                continue
            url, title = m.group(1), re.sub(r"<[^>]+>", "", m.group(2)).strip()
            sm = re.search(r"<p[\s\S]*?>([\s\S]*?)</p>", block)
            snippet = re.sub(r"<[^>]+>", "", sm.group(1)).strip() if sm else ""
            results.append({"title": html_mod.unescape(title),
                            "url": url,
                            "snippet": html_mod.unescape(snippet)[:300]})
        return results or {"error": "搜索无结果，建议换关键词"}
    except Exception as e:  # noqa: BLE001
        return {"error": f"搜索失败: {e}"}


def fetch_url(url: str) -> str:
    """抓取公网网页并提取正文文本（带 SSRF 校验与 1MB 体积上限，输出截断 8000 字）。"""
    ok, err = validate_public_url(url)
    if not ok:
        return f"抓取拦截（安全策略）: {err}"
    try:
        import httpx
        chunks: list[bytes] = []
        total = 0
        with httpx.stream(
            "GET", url, timeout=20, follow_redirects=True,
            headers={"User-Agent": "Mozilla/5.0 (compatible; agent-pipeline/0.2)"},
        ) as resp:
            # 重定向后的最终目标再次过 SSRF 校验
            ok_final, err_final = validate_public_url(str(resp.url))
            if not ok_final:
                return f"抓取拦截（重定向目标不安全）: {err_final}"
            resp.raise_for_status()
            for chunk in resp.iter_bytes():
                chunks.append(chunk)
                total += len(chunk)
                if total >= _MAX_FETCH_BYTES:
                    break
            encoding = resp.encoding or "utf-8"
        text = b"".join(chunks).decode(encoding, errors="replace")
        text = re.sub(r"<(script|style|nav|footer|header|noscript)[\s\S]*?</\1>", " ", text, flags=re.I)
        text = re.sub(r"<[^>]+>", " ", text)
        text = re.sub(r"\s+", " ", text).strip()
        return text[:8000]
    except Exception as e:  # noqa: BLE001
        return f"抓取失败: {e}"
