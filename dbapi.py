"""dbapi：演示数据库浏览器后端（/db/ 页面数据源）。
提供 web/dbviewer.html 所需的只读查询接口：
- /api/bom/boms、/api/bom/boms/{bom_code}、/api/bom/where-used
- /api/mdm/materials、/api/mdm/suppliers、/api/mdm/customers
- /api/sap/purchase-orders、/api/sap/sales-orders、/api/sap/inventory
- /api/sap/sales/daily、/api/sap/sales/by-material、/api/sap/purchase/by-supplier
"""
from __future__ import annotations
import hmac
import logging
import os
import uuid
from dotenv import load_dotenv
from fastapi import FastAPI, Query, Request
import pymysql
import pymysql.cursors
import db_pool

load_dotenv()
_log = logging.getLogger("dbapi")
app = FastAPI(title="Demo DB Viewer API")


@app.middleware("http")
async def _request_id_middleware(request: Request, call_next):
    from fastapi.responses import JSONResponse
    rid = (request.headers.get("X-Request-ID") or "").strip() or uuid.uuid4().hex[:12]
    request.state.request_id = rid
    expected_tok = os.environ.get("INTERNAL_API_TOKEN", "").strip()
    if expected_tok and request.url.path != "/healthz":
        got = (request.headers.get("X-Internal-Token") or "").strip()
        if not hmac.compare_digest(got, expected_tok):
            return JSONResponse({"ok": False, "error": "forbidden: invalid internal token"}, status_code=403, headers={"X-Request-ID": rid})
    response = await call_next(request)
    response.headers["X-Request-ID"] = rid
    return response

_DB = dict(
    host=os.environ.get("DB_HOST", "127.0.0.1"),
    port=int(os.environ.get("DB_PORT", "3306")),
    user=os.environ.get("DB_USER", ""),
    password=os.environ.get("DB_PASSWORD", ""),
)


def _query(sql: str, params: tuple = ()) -> list[dict]:
    conn = db_pool.connect(**_DB, cursorclass=pymysql.cursors.DictCursor)
    try:
        with conn.cursor() as cur:
            cur.execute(sql, params)
            rows = cur.fetchall()
            for row in rows:
                for k, v in row.items():
                    if hasattr(v, "isoformat"):
                        row[k] = v.isoformat()
                    elif isinstance(v, (bytes, bytearray)):
                        row[k] = v.decode("utf-8", "replace")
                    elif v is not None and not isinstance(v, (int, float, str)):
                        row[k] = str(v)
            return rows
    except Exception:
        conn.mark_broken()
        raise
    finally:
        conn.close()


# ---------------- BOM 系统 ----------------
@app.get("/api/bom/boms")
def bom_list():
    return {"boms": _query(
        "SELECT bom_code, product_code, product_name, version, status, created_at "
        "FROM bom_system.bom_headers ORDER BY bom_code")}


@app.get("/api/bom/boms/{bom_code}")
def bom_items(bom_code: str):
    return {"items": _query(
        "SELECT item_no, material_code, material_name, quantity, unit, scrap_rate "
        "FROM bom_system.bom_items WHERE bom_code=%s ORDER BY item_no", (bom_code,))}


@app.get("/api/bom/where-used")
def bom_where_used(material_code: str = Query(default="")):
    return {"used_in": _query(
        "SELECT i.bom_code, h.product_code, h.product_name, h.version, "
        "i.item_no, i.quantity, i.unit "
        "FROM bom_system.bom_items i "
        "JOIN bom_system.bom_headers h ON h.bom_code = i.bom_code "
        "WHERE i.material_code = %s ORDER BY i.bom_code", (material_code,))}


# ---------------- 主数据平台 ----------------
@app.get("/api/mdm/materials")
def mdm_materials(keyword: str = Query(default="")):
    if keyword:
        like = f"%{keyword}%"
        return {"materials": _query(
            "SELECT material_code, material_name, category, spec, unit, status, created_at "
            "FROM mdm_platform.md_materials "
            "WHERE material_code LIKE %s OR material_name LIKE %s "
            "ORDER BY material_code LIMIT 200", (like, like))}
    return {"materials": _query(
        "SELECT material_code, material_name, category, spec, unit, status, created_at "
        "FROM mdm_platform.md_materials ORDER BY material_code LIMIT 200")}


@app.get("/api/mdm/suppliers")
def mdm_suppliers(keyword: str = Query(default="")):
    if keyword:
        like = f"%{keyword}%"
        return {"suppliers": _query(
            "SELECT supplier_code, supplier_name, contact, phone, region, created_at "
            "FROM mdm_platform.md_suppliers "
            "WHERE supplier_code LIKE %s OR supplier_name LIKE %s "
            "ORDER BY supplier_code LIMIT 200", (like, like))}
    return {"suppliers": _query(
        "SELECT supplier_code, supplier_name, contact, phone, region, created_at "
        "FROM mdm_platform.md_suppliers ORDER BY supplier_code LIMIT 200")}


@app.get("/api/mdm/customers")
def mdm_customers(keyword: str = Query(default="")):
    if keyword:
        like = f"%{keyword}%"
        return {"customers": _query(
            "SELECT customer_code, customer_name, region, city, level, created_at "
            "FROM mdm_platform.md_customers "
            "WHERE customer_code LIKE %s OR customer_name LIKE %s "
            "ORDER BY customer_code LIMIT 200", (like, like))}
    return {"customers": _query(
        "SELECT customer_code, customer_name, region, city, level, created_at "
        "FROM mdm_platform.md_customers ORDER BY customer_code LIMIT 200")}


# ---------------- SAP 模拟 ----------------
_DATE_RANGE = "order_date BETWEEN %s AND %s"


@app.get("/api/sap/purchase-orders")
def sap_purchase_orders(start_date: str = "2026-10-24", end_date: str = "2026-11-23",
                        limit: int = 500):
    return {"purchase_orders": _query(
        "SELECT po_number, supplier_code, supplier_name, material_code, material_name, "
        "quantity, unit, unit_price, amount, order_date, status "
        "FROM sap_mock.sap_purchase_orders WHERE " + _DATE_RANGE +
        " ORDER BY order_date DESC, po_number LIMIT %s",
        (start_date, end_date, min(limit, 1000)))}


@app.get("/api/sap/sales-orders")
def sap_sales_orders(start_date: str = "2026-10-24", end_date: str = "2026-11-23",
                     limit: int = 500):
    return {"sales_orders": _query(
        "SELECT so_number, customer_code, customer_name, material_code, material_name, "
        "quantity, unit, unit_price, amount, order_date, status, channel "
        "FROM sap_mock.sap_sales_orders WHERE " + _DATE_RANGE +
        " ORDER BY order_date DESC, so_number LIMIT %s",
        (start_date, end_date, min(limit, 1000)))}


@app.get("/api/sap/inventory")
def sap_inventory():
    return {"inventory": _query(
        "SELECT material_code, material_name, warehouse, quantity, updated_at "
        "FROM sap_mock.sap_inventory ORDER BY material_code, warehouse")}


@app.get("/api/sap/sales/daily")
def sap_sales_daily(start_date: str = "2026-10-24", end_date: str = "2026-11-23"):
    return {"daily": _query(
        "SELECT order_date, COUNT(*) AS order_cnt, SUM(quantity) AS qty, "
        "SUM(amount) AS amount "
        "FROM sap_mock.sap_sales_orders WHERE " + _DATE_RANGE +
        " GROUP BY order_date ORDER BY order_date", (start_date, end_date))}


@app.get("/api/sap/sales/by-material")
def sap_sales_by_material(start_date: str = "2026-10-24", end_date: str = "2026-11-23"):
    return {"by_material": _query(
        "SELECT material_code, material_name, SUM(quantity) AS qty, "
        "SUM(amount) AS amount "
        "FROM sap_mock.sap_sales_orders WHERE " + _DATE_RANGE +
        " GROUP BY material_code, material_name ORDER BY amount DESC",
        (start_date, end_date))}


@app.get("/api/sap/purchase/by-supplier")
def sap_purchase_by_supplier(start_date: str = "2026-10-24", end_date: str = "2026-11-23"):
    return {"by_supplier": _query(
        "SELECT supplier_code, supplier_name, SUM(quantity) AS qty, "
        "SUM(amount) AS amount "
        "FROM sap_mock.sap_purchase_orders WHERE " + _DATE_RANGE +
        " GROUP BY supplier_code, supplier_name ORDER BY amount DESC",
        (start_date, end_date))}


@app.get("/")
def index():
    from fastapi.responses import FileResponse
    return FileResponse(os.path.join(os.path.dirname(os.path.abspath(__file__)),
                                     "web", "dbviewer.html"))


if __name__ == "__main__":
    import logging_setup
    import uvicorn
    logging_setup.setup_logging("dbapi")
    uvicorn.run(app, host="127.0.0.1", port=8004)
