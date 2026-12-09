"""轻量级零依赖 MySQL 连接池（基于标准库 queue.LifoQueue）。

设计目标（适配 4C4G 单机、10 人左右并发场景）：
- 零第三方依赖（无需 DBUtils / SQLAlchemy），直接替换 pymysql.connect
- 按 (host, port, user, database, cursorclass, autocommit, read_timeout, write_timeout) 隔离连接池
- 取出前自动 ping(reconnect=True) 探活，失效连接自动丢弃重建
- 归还时若发生异常或连接已损坏，直接销毁不回池，防止脏连接污染后续请求
- 通过环境变量 DB_POOL_SIZE 控制单池上限（默认 8），超出上限的连接用完即关
"""
from __future__ import annotations

import logging
import os
import queue
import threading
from typing import Any

import pymysql

_log = logging.getLogger("db_pool")


def _pool_size() -> int:
    try:
        return max(1, min(64, int(os.environ.get("DB_POOL_SIZE", "8"))))
    except ValueError:
        return 8


class _PooledConnection:
    """pymysql Connection 的轻量代理：close() / __exit__ 自动归还连接池。"""

    def __init__(self, raw_conn: Any, pool: queue.LifoQueue, pool_key: tuple):
        self._conn = raw_conn
        self._pool = pool
        self._pool_key = pool_key
        self._closed = False
        self._broken = False

    def mark_broken(self) -> None:
        """标记底层连接已损坏，关闭时直接销毁而不归还连接池。"""
        self._broken = True

    def close(self) -> None:
        if self._closed:
            return
        self._closed = True
        raw = self._conn
        self._conn = None
        if raw is None:
            return

        is_open = getattr(raw, "open", True)
        if self._broken or not is_open:
            _safe_close(raw)
            return

        try:
            self._pool.put_nowait(raw)
        except queue.Full:
            _safe_close(raw)

    def __enter__(self) -> "_PooledConnection":
        return self

    def __exit__(self, exc_type, exc_val, exc_tb) -> None:
        if exc_type is not None:
            self._broken = True
        self.close()

    def __getattr__(self, name: str) -> Any:
        if self._conn is None:
            raise pymysql.err.InterfaceError("Connection already returned to pool")
        return getattr(self._conn, name)


def _safe_close(raw: Any) -> None:
    try:
        raw.close()
    except Exception:  # noqa: BLE001
        pass


def _is_alive(raw: Any) -> bool:
    """探活空闲连接；兼容离线单测中的 stub 连接对象。"""
    if not getattr(raw, "open", True):
        return False
    ping_fn = getattr(raw, "ping", None)
    if callable(ping_fn):
        try:
            ping_fn(reconnect=True)
            return True
        except Exception:  # noqa: BLE001
            return False
    return True


_POOLS_LOCK = threading.Lock()
_POOLS: dict[tuple, queue.LifoQueue] = {}


def _make_key(kwargs: dict[str, Any]) -> tuple:
    cc = kwargs.get("cursorclass")
    cc_name = f"{cc.__module__}.{cc.__qualname__}" if hasattr(cc, "__qualname__") else str(cc)
    return (
        kwargs.get("host", "127.0.0.1"),
        int(kwargs.get("port", 3306)),
        kwargs.get("user", ""),
        kwargs.get("database", ""),
        cc_name,
        bool(kwargs.get("autocommit", False)),
        kwargs.get("read_timeout"),
        kwargs.get("write_timeout"),
    )


def _get_pool(key: tuple) -> queue.LifoQueue:
    with _POOLS_LOCK:
        pool = _POOLS.get(key)
        if pool is None:
            pool = queue.LifoQueue(maxsize=_pool_size())
            _POOLS[key] = pool
        return pool


def connect(**kwargs: Any) -> _PooledConnection:
    """从连接池借出一条可用 MySQL 连接（无空闲连接时按需新建）。"""
    kwargs.setdefault("connect_timeout", 5)
    key = _make_key(kwargs)
    pool = _get_pool(key)

    while True:
        try:
            raw = pool.get_nowait()
        except queue.Empty:
            break
        if _is_alive(raw):
            return _PooledConnection(raw, pool, key)
        _safe_close(raw)

    raw = pymysql.connect(**kwargs)
    return _PooledConnection(raw, pool, key)


def pool_stats() -> dict[str, Any]:
    """返回当前各连接池的空闲连接数与容量上限（供诊断/监控使用）。"""
    with _POOLS_LOCK:
        return {
            "max_size_per_key": _pool_size(),
            "pools": {
                f"{k[0]}:{k[1]}/{k[3]}": {"idle": p.qsize(), "maxsize": p.maxsize}
                for k, p in _POOLS.items()
            },
        }


def close_all_pools() -> None:
    """优雅停机或测试清理时关闭所有池内空闲连接。"""
    with _POOLS_LOCK:
        for pool in _POOLS.values():
            while True:
                try:
                    raw = pool.get_nowait()
                except queue.Empty:
                    break
                _safe_close(raw)
        _POOLS.clear()
