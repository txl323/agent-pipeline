"""web-search 技能实现：网页搜索（API 优先 + Bing 降级）与带 SSRF 护栏的页面抓取。"""

from __future__ import annotations

import ipaddress
import os
import re
import socket
from urllib.parse import urlparse

_MAX_FETCH_BYTES = 1_048_576  # 1 MB 响应体上限，防止大文件 OOM
_BLOCKED_HOSTS = {"localhost", "localhost.localdomain", "metadata.google.internal"}


_PRIVATE_V4_NETS = (
    ipaddress.ip_network("10.0.0.0/8"),
    ipaddress.ip_network("172.16.0.0/12"),
    ipaddress.ip_network("192.168.0.0/16"),
    ipaddress.ip_network("127.0.0.0/8"),
    ipaddress.ip_network("169.254.0.0/16"),
    ipaddress.ip_network("100.64.0.0/10"),
    ipaddress.ip_network("0.0.0.0/8"),
)


def _is_forbidden_ip(ip_str: str) -> bool:
    try:
        ip = ipaddress.ip_address(ip_str)
    except ValueError:
        return True
    if ip.version == 4:
        return any(ip in net for net in _PRIVATE_V4_NETS) or ip.is_multicast
    # IPv6：仅拦截 ::1、fc00::/7 (ULA)、fe80::/10 (链路本地)、:: (未指定) 及 IPv4 映射私网地址
    if ip.ipv4_mapped:
        return _is_forbidden_ip(str(ip.ipv4_mapped))
    return ip.is_loopback or ip.is_link_local or ip.is_unspecified or ip.is_multicast or (ip in ipaddress.ip_network("fc00::/7"))


def validate_public_url(url: str) -> tuple[bool, str]:
    """SSRF 护栏：仅允许公网 http/https URL，精准拦截私网/回环/元数据地址（避免误杀 IPv6 公网记录）。"""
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
    try:
        ipaddress.ip_address(host)
        if _is_forbidden_ip(host):
            return False, f"禁止访问非公网 IP: {host}"
        return True, ""
    except ValueError:
        pass
    try:
        infos = socket.getaddrinfo(host, parsed.port or (443 if parsed.scheme == "https" else 80), type=socket.SOCK_STREAM)
    except OSError as e:
        return False, f"域名解析失败: {e}"
    if not infos:
        return False, f"域名无解析记录: {host}"
    ips = [info[4][0] for info in infos]
    # 若有任何私网 IPv4 直接拦截；否则只要存在合法公网 IPv4/IPv6 即放行（避免污染 IPv6 误杀）
    v4_ips = [x for x in ips if ":" not in x]
    if any(_is_forbidden_ip(x) for x in v4_ips):
        return False, f"域名 {host} 解析到内网 IPv4，已拦截"
    if any(not _is_forbidden_ip(x) for x in ips):
        return True, ""
    return False, f"域名 {host} 解析结果均为受限 IP ({ips[0]})，已拦截"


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
                    "url": "",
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


_BOT_BLOCK_RE = re.compile(
    r"(Trip\.com-Verification|complete the verification test|verify you are human|Just a moment\.\.\.|Access Denied|请完成安全验证|安全验证|访问过于频繁|Enable JavaScript and cookies)",
    re.I,
)


def _is_bot_blocked(text: str) -> bool:
    return bool(text and len(text) < 1200 and _BOT_BLOCK_RE.search(text))


def fetch_url(url: str) -> str:
    """抓取公网网页并提取正文文本（带浏览器请求头、SSRF 校验、人机验证识别与 1MB 上限）。"""
    ok, err = validate_public_url(url)
    if not ok:
        return f"抓取拦截（安全策略）: {err}"
    headers = {
        "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36",
        "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
        "Accept-Language": "zh-CN,zh;q=0.9,en;q=0.8",
        "Cache-Control": "no-cache",
    }
    try:
        from urllib.parse import urljoin
        import httpx
        chunks: list[bytes] = []
        total = 0
        encoding = "utf-8"
        cur_url = url
        with httpx.Client(timeout=15, follow_redirects=False, headers=headers) as client:
            for _hop in range(4):
                with client.stream("GET", cur_url) as resp:
                    if resp.status_code in (301, 302, 303, 307, 308):
                        loc = resp.headers.get("location", "").strip()
                        if not loc:
                            return "抓取失败: 重定向缺少 Location 头"
                        next_url = urljoin(str(resp.url), loc)
                        ok_hop, err_hop = validate_public_url(next_url)
                        if not ok_hop:
                            return f"抓取拦截（重定向目标不安全）: {err_hop}"
                        cur_url = next_url
                        continue
                    resp.raise_for_status()
                    for chunk in resp.iter_bytes():
                        chunks.append(chunk)
                        total += len(chunk)
                        if total >= _MAX_FETCH_BYTES:
                            break
                    encoding = resp.encoding or "utf-8"
                    break
            else:
                return "抓取失败: 重定向次数过多（超过 3 次）"
        text = b"".join(chunks).decode(encoding, errors="replace")
        text = re.sub(r"<(script|style|nav|footer|header|noscript)[\s\S]*?</\1>", " ", text, flags=re.I)
        text = re.sub(r"<[^>]+>", " ", text)
        text = re.sub(r"\s+", " ", text).strip()
        if _is_bot_blocked(text):
            return f"抓取受阻（目标站点触发人机验证或反爬）: {text[:160]}"
        return text[:8000]
    except Exception as e:  # noqa: BLE001
        return f"抓取失败: {e}"
