"""supply-chain-bom 技能实现：多级 BOM 展开、物料反查（Where-Used）与库存齐套缺料测算。"""
from __future__ import annotations

import math
import os
import sys
from collections import defaultdict
from typing import Callable

import pymysql
import pymysql.cursors

_ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__)))))
if _ROOT not in sys.path:
    sys.path.insert(0, _ROOT)

import db_pool  # noqa: E402


def _run_query(sql: str, params: tuple = (), _query_fn: Callable | None = None) -> list[dict]:
    """执行只读参数化 SQL；支持单测注入 _query_fn。"""
    if _query_fn is not None:
        return list(_query_fn(sql, params))
    conn = db_pool.connect(
        host=os.environ.get("DB_HOST", "127.0.0.1"),
        port=int(os.environ.get("DB_PORT", "3306")),
        user=os.environ.get("DB_USER", ""),
        password=os.environ.get("DB_PASSWORD", ""),
        charset="utf8mb4",
        cursorclass=pymysql.cursors.DictCursor,
    )
    try:
        with conn.cursor() as cur:
            cur.execute(sql, params)
            rows = cur.fetchall()
            out = []
            for row in rows:
                d = dict(row)
                for k, v in d.items():
                    if hasattr(v, "isoformat"):
                        d[k] = v.isoformat()
                    elif isinstance(v, (bytes, bytearray)):
                        d[k] = v.decode("utf-8", "replace")
                out.append(d)
            return out
    except Exception:
        conn.mark_broken()
        raise
    finally:
        conn.close()


def _resolve_bom_header(product_or_bom: str, _query_fn: Callable | None = None) -> dict | None:
    key = (product_or_bom or "").strip()
    if not key:
        return None
    rows = _run_query(
        "SELECT bom_code, product_code, product_name, version, status "
        "FROM bom_system.bom_headers "
        "WHERE bom_code = %s OR product_code = %s "
        "ORDER BY version DESC LIMIT 1",
        (key, key),
        _query_fn=_query_fn,
    )
    if rows:
        return rows[0]
    like = f"%{key}%"
    rows = _run_query(
        "SELECT bom_code, product_code, product_name, version, status "
        "FROM bom_system.bom_headers "
        "WHERE product_name LIKE %s OR bom_code LIKE %s OR product_code LIKE %s "
        "ORDER BY version DESC LIMIT 1",
        (like, like, like),
        _query_fn=_query_fn,
    )
    return rows[0] if rows else None


def _to_float(val, default: float = 0.0) -> float:
    try:
        return float(val)
    except (TypeError, ValueError):
        return default


def explode_bom(
    product_or_bom: str,
    build_qty: float = 1.0,
    max_depth: int = 5,
    _ctx: dict | None = None,
) -> dict:
    """多级展开产品 BOM 清单并按损耗率核算物料毛需求。
    - product_or_bom: BOM 编码、成品物料编码或成品名称关键字
    - build_qty: 计划生产数量（默认 1.0）
    - max_depth: 最大递归展开层级（默认 5，防循环依赖）
    """
    _query_fn = (_ctx or {}).get("_query_fn")
    qty = _to_float(build_qty, 1.0)
    if qty <= 0:
        return {"ok": False, "error": "build_qty 必须大于 0"}
    max_depth = max(1, min(10, int(max_depth or 5)))

    try:
        header = _resolve_bom_header(product_or_bom, _query_fn=_query_fn)
    except Exception as e:  # noqa: BLE001
        return {"ok": False, "error": f"查询 BOM 头表失败: {e}"}
    if not header:
        return {"ok": False, "error": f"未找到匹配的 BOM：{product_or_bom}"}

    # 预拉取全部 BOM 头与行，避免 N+1 查库（适合中小规模 BOM，4C4G 友好）
    try:
        all_headers = _run_query(
            "SELECT bom_code, product_code, product_name, version, status "
            "FROM bom_system.bom_headers",
            (),
            _query_fn=_query_fn,
        )
        all_items = _run_query(
            "SELECT bom_code, item_no, material_code, material_name, quantity, unit, scrap_rate "
            "FROM bom_system.bom_items ORDER BY bom_code, item_no",
            (),
            _query_fn=_query_fn,
        )
    except Exception as e:  # noqa: BLE001
        return {"ok": False, "error": f"读取 BOM 明细失败: {e}"}

    header_by_product: dict[str, dict] = {}
    for h in all_headers:
        pc = str(h.get("product_code") or "")
        if pc and pc not in header_by_product:
            header_by_product[pc] = h

    items_by_bom: dict[str, list[dict]] = defaultdict(list)
    for it in all_items:
        items_by_bom[str(it.get("bom_code") or "")].append(it)

    aggregated: dict[str, dict] = {}
    tree: list[dict] = []
    cycles: list[str] = []

    def _walk(bom_code: str, parent_qty: float, depth: int, path: set[str]) -> list[dict]:
        nodes: list[dict] = []
        for it in items_by_bom.get(bom_code, []):
            mcode = str(it.get("material_code") or "")
            mname = str(it.get("material_name") or mcode)
            unit = str(it.get("unit") or "")
            base_q = _to_float(it.get("quantity"), 0.0)
            scrap = _to_float(it.get("scrap_rate"), 0.0)
            # 兼容损耗率按 0.05（小数）或 5（百分数）存储：若 > 1 则按百分数折算
            scrap_ratio = scrap / 100.0 if scrap > 1.0 else max(0.0, scrap)
            net_qty = parent_qty * base_q
            gross_qty = net_qty * (1.0 + scrap_ratio)

            sub_header = header_by_product.get(mcode)
            node = {
                "level": depth,
                "material_code": mcode,
                "material_name": mname,
                "unit": unit,
                "qty_per_parent": round(base_q, 4),
                "scrap_rate": round(scrap_ratio, 4),
                "net_qty": round(net_qty, 4),
                "gross_qty": round(gross_qty, 4),
                "is_subassembly": bool(sub_header),
            }
            if sub_header and depth < max_depth:
                sub_bom = str(sub_header.get("bom_code") or "")
                if sub_bom in path:
                    cycles.append(f"{bom_code} -> {sub_bom} ({mcode})")
                    node["cycle_detected"] = True
                else:
                    node["sub_bom_code"] = sub_bom
                    node["children"] = _walk(sub_bom, gross_qty, depth + 1, path | {sub_bom})
                    nodes.append(node)
                    continue

            # 叶子物料（或达到 max_depth 的节点）计入最终采购/领料汇总
            agg = aggregated.setdefault(mcode, {
                "material_code": mcode,
                "material_name": mname,
                "unit": unit,
                "net_qty": 0.0,
                "gross_qty": 0.0,
                "levels": set(),
            })
            agg["net_qty"] += net_qty
            agg["gross_qty"] += gross_qty
            agg["levels"].add(depth)
            nodes.append(node)
        return nodes

    root_bom = str(header["bom_code"])
    tree = _walk(root_bom, qty, 1, {root_bom})

    flat_materials = []
    for rec in sorted(aggregated.values(), key=lambda x: (-x["gross_qty"], x["material_code"])):
        flat_materials.append({
            "material_code": rec["material_code"],
            "material_name": rec["material_name"],
            "unit": rec["unit"],
            "net_qty": round(rec["net_qty"], 4),
            "gross_qty": round(rec["gross_qty"], 4),
            "levels": sorted(rec["levels"]),
        })

    return {
        "ok": True,
        "bom_code": root_bom,
        "product_code": header.get("product_code"),
        "product_name": header.get("product_name"),
        "version": header.get("version"),
        "build_qty": qty,
        "distinct_materials": len(flat_materials),
        "cycle_detected": bool(cycles),
        "cycles": cycles,
        "materials": flat_materials,
        "tree": tree,
        "columns": ["material_code", "material_name", "unit", "net_qty", "gross_qty"],
        "rows": [[m["material_code"], m["material_name"], m["unit"], m["net_qty"], m["gross_qty"]] for m in flat_materials],
    }


def where_used(
    material_code: str,
    max_depth: int = 5,
    _ctx: dict | None = None,
) -> dict:
    """反查某原材料或子件被哪些上级 BOM 与成品引用，并评估关联销售影响。
    - material_code: 原材料或半成品编码（也支持物料名称关键字）
    - max_depth: 向上递归反查最大层级（默认 5）
    """
    _query_fn = (_ctx or {}).get("_query_fn")
    key = (material_code or "").strip()
    if not key:
        return {"ok": False, "error": "material_code 不能为空"}
    max_depth = max(1, min(10, int(max_depth or 5)))

    try:
        all_headers = _run_query(
            "SELECT bom_code, product_code, product_name, version, status FROM bom_system.bom_headers",
            (),
            _query_fn=_query_fn,
        )
        all_items = _run_query(
            "SELECT bom_code, item_no, material_code, material_name, quantity, unit, scrap_rate "
            "FROM bom_system.bom_items",
            (),
            _query_fn=_query_fn,
        )
    except Exception as e:  # noqa: BLE001
        return {"ok": False, "error": f"查询 BOM 表失败: {e}"}

    header_by_bom = {str(h.get("bom_code") or ""): h for h in all_headers}
    parents_of_mat: dict[str, list[dict]] = defaultdict(list)
    matched_codes: set[str] = set()
    for it in all_items:
        mc = str(it.get("material_code") or "")
        mn = str(it.get("material_name") or "")
        parents_of_mat[mc].append(it)
        if mc.lower() == key.lower() or key.lower() in mn.lower():
            matched_codes.add(mc)

    if not matched_codes:
        return {"ok": True, "material_query": key, "affected_count": 0, "used_in": [], "sales_impact": []}

    used_in: list[dict] = []
    seen_edges: set[tuple[str, str, int]] = set()
    frontier = [(c, 1) for c in sorted(matched_codes)]
    affected_products: set[str] = set()

    while frontier:
        cur_code, depth = frontier.pop(0)
        if depth > max_depth:
            continue
        for it in parents_of_mat.get(cur_code, []):
            bcode = str(it.get("bom_code") or "")
            hdr = header_by_bom.get(bcode)
            if not hdr:
                continue
            pcode = str(hdr.get("product_code") or "")
            edge = (cur_code, bcode, depth)
            if edge in seen_edges:
                continue
            seen_edges.add(edge)
            used_in.append({
                "level": depth,
                "child_material_code": cur_code,
                "bom_code": bcode,
                "product_code": pcode,
                "product_name": hdr.get("product_name"),
                "version": hdr.get("version"),
                "qty_per_unit": _to_float(it.get("quantity"), 0.0),
                "unit": it.get("unit") or "",
            })
            if pcode:
                affected_products.add(pcode)
                if depth < max_depth and pcode in parents_of_mat:
                    frontier.append((pcode, depth + 1))

    sales_impact: list[dict] = []
    if affected_products:
        try:
            placeholders = ",".join(["%s"] * len(affected_products))
            sales_impact = _run_query(
                f"SELECT material_code, material_name, COUNT(*) AS order_count, "
                f"SUM(quantity) AS total_qty, SUM(amount) AS total_amount "
                f"FROM sap_mock.sap_sales_orders "
                f"WHERE material_code IN ({placeholders}) "
                f"GROUP BY material_code, material_name ORDER BY total_amount DESC",
                tuple(sorted(affected_products)),
                _query_fn=_query_fn,
            )
        except Exception:  # noqa: BLE001
            sales_impact = []

    return {
        "ok": True,
        "material_query": key,
        "matched_material_codes": sorted(matched_codes),
        "affected_count": len(used_in),
        "affected_products": sorted(affected_products),
        "used_in": used_in,
        "sales_impact": sales_impact,
        "columns": ["level", "bom_code", "product_code", "product_name", "qty_per_unit", "unit"],
        "rows": [[u["level"], u["bom_code"], u["product_code"], u["product_name"], u["qty_per_unit"], u["unit"]] for u in used_in],
    }


def check_bom_shortage(
    product_or_bom: str,
    build_qty: float = 100.0,
    warehouse: str = "",
    _ctx: dict | None = None,
) -> dict:
    """结合实时库存核算生产指定套数产品时的物料齐套情况、缺口量与瓶颈最大可生产套数。
    - product_or_bom: BOM 编码、成品物料编码或成品名称关键字
    - build_qty: 计划生产套数（默认 100.0）
    - warehouse: 可选，指定仓库名称；留空则汇总所有仓库库存
    """
    _query_fn = (_ctx or {}).get("_query_fn")
    exp = explode_bom(product_or_bom, build_qty=build_qty, max_depth=5, _ctx=_ctx)
    if not exp.get("ok"):
        return exp
    materials = exp.get("materials") or []
    if not materials:
        return {"ok": False, "error": "该 BOM 下无可用子物料明细"}

    mcodes = [m["material_code"] for m in materials]
    placeholders = ",".join(["%s"] * len(mcodes))
    wh = (warehouse or "").strip()
    try:
        if wh:
            inv_rows = _run_query(
                f"SELECT material_code, SUM(quantity) AS stock_qty "
                f"FROM sap_mock.sap_inventory "
                f"WHERE material_code IN ({placeholders}) AND warehouse = %s "
                f"GROUP BY material_code",
                tuple(mcodes) + (wh,),
                _query_fn=_query_fn,
            )
        else:
            inv_rows = _run_query(
                f"SELECT material_code, SUM(quantity) AS stock_qty "
                f"FROM sap_mock.sap_inventory "
                f"WHERE material_code IN ({placeholders}) "
                f"GROUP BY material_code",
                tuple(mcodes),
                _query_fn=_query_fn,
            )
    except Exception as e:  # noqa: BLE001
        return {"ok": False, "error": f"查询实时库存失败: {e}"}

    stock_map = {str(r.get("material_code") or ""): _to_float(r.get("stock_qty"), 0.0) for r in inv_rows}
    qty = float(exp["build_qty"])
    details: list[dict] = []
    shortages: list[dict] = []
    max_buildable = math.inf

    for m in materials:
        mc = m["material_code"]
        req_qty = float(m["gross_qty"])
        per_unit_req = req_qty / qty if qty > 0 else 0.0
        avail = stock_map.get(mc, 0.0)
        shortage = max(0.0, req_qty - avail)
        coverage_pct = round((avail / req_qty * 100.0), 1) if req_qty > 0 else 100.0
        buildable_by_mat = math.floor(avail / per_unit_req) if per_unit_req > 0 else qty
        if buildable_by_mat < max_buildable:
            max_buildable = buildable_by_mat
        status = "缺料" if shortage > 1e-9 else "齐套"
        item = {
            "material_code": mc,
            "material_name": m["material_name"],
            "unit": m["unit"],
            "required_qty": round(req_qty, 4),
            "available_qty": round(avail, 4),
            "shortage_qty": round(shortage, 4),
            "coverage_pct": coverage_pct,
            "max_buildable_sets": int(buildable_by_mat),
            "status": status,
        }
        details.append(item)
        if shortage > 1e-9:
            shortages.append(item)

    details.sort(key=lambda x: (x["coverage_pct"], -x["shortage_qty"]))
    shortages.sort(key=lambda x: (x["coverage_pct"], -x["shortage_qty"]))
    max_buildable_final = 0 if max_buildable == math.inf else int(max_buildable)

    return {
        "ok": True,
        "bom_code": exp["bom_code"],
        "product_code": exp["product_code"],
        "product_name": exp["product_name"],
        "warehouse": wh or "全部仓库",
        "target_build_qty": qty,
        "is_ready": len(shortages) == 0,
        "max_buildable_qty": max_buildable_final,
        "shortage_material_count": len(shortages),
        "total_material_count": len(details),
        "top_bottlenecks": details[:5],
        "shortages": shortages,
        "details": details,
        "columns": ["material_code", "material_name", "required_qty", "available_qty", "shortage_qty", "coverage_pct", "status"],
        "rows": [[d["material_code"], d["material_name"], d["required_qty"], d["available_qty"], d["shortage_qty"], d["coverage_pct"], d["status"]] for d in details],
    }
