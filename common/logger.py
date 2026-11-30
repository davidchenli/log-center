import logging
import sys

import structlog
from structlog.stdlib import LoggerFactory

from domain.enums import LogLevel


def setup_logging(log_level: LogLevel) -> None:
    processors = [
        structlog.contextvars.merge_contextvars,
        structlog.processors.add_log_level,
        structlog.processors.StackInfoRenderer(),
        structlog.dev.set_exc_info,
        structlog.processors.TimeStamper(fmt="iso"),
    ]

    processors.extend([
        structlog.processors.dict_tracebacks,  # 把錯誤堆疊轉成 JSON 結構
        structlog.processors.JSONRenderer()  # 輸出成 JSON 字串
    ])

    logging.basicConfig(
        format="%(message)s",
        stream=sys.stdout,
        level=getattr(logging, log_level.value.upper()),
    )

    structlog.configure(
        processors=processors,
        wrapper_class=structlog.make_filtering_bound_logger(
            getattr(logging, log_level.value.upper())
        ),
        context_class=dict,
        logger_factory=LoggerFactory(),
    )
