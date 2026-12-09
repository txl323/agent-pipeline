"""统一日志初始化与轮转配置（零第三方依赖，基于标准库 RotatingFileHandler）。

特性：
- 同时输出到控制台与 logs/<service>.log
- 单文件默认上限 20 MB（LOG_MAX_MB），默认保留 5 份（LOG_BACKUP_COUNT），防止 4C4G 云盘被日志打满
- 统一格式包含时间、级别、服务名，便于配合 X-Request-ID 排查并发问题
"""
from __future__ import annotations

import logging
import os
from logging.handlers import RotatingFileHandler


def setup_logging(service_name: str, log_dir: str | None = None) -> logging.Logger:
    """配置根日志与服务日志器（幂等，重复调用不会叠加重复 Handler）。"""
    level_name = os.environ.get("LOG_LEVEL", "INFO").strip().upper()
    level = getattr(logging, level_name, logging.INFO)
    max_mb = max(1, int(os.environ.get("LOG_MAX_MB", "20")))
    backup_count = max(1, int(os.environ.get("LOG_BACKUP_COUNT", "5")))

    base_dir = os.path.dirname(os.path.abspath(__file__))
    target_dir = log_dir or os.path.join(base_dir, "logs")
    os.makedirs(target_dir, exist_ok=True)
    log_path = os.path.join(target_dir, f"{service_name}.log")

    fmt = logging.Formatter(
        "%(asctime)s [%(levelname)s] %(name)s: %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S",
    )

    root = logging.getLogger()
    root.setLevel(level)

    marker = f"_rotating_{service_name}"
    if not getattr(root, marker, False):
        file_handler = RotatingFileHandler(
            log_path,
            maxBytes=max_mb * 1024 * 1024,
            backupCount=backup_count,
            encoding="utf-8",
        )
        file_handler.setFormatter(fmt)
        file_handler.setLevel(level)
        root.addHandler(file_handler)

        if not any(isinstance(h, logging.StreamHandler) and not isinstance(h, RotatingFileHandler) for h in root.handlers):
            stream_handler = logging.StreamHandler()
            stream_handler.setFormatter(fmt)
            stream_handler.setLevel(level)
            root.addHandler(stream_handler)

        setattr(root, marker, True)

    return logging.getLogger(service_name)
