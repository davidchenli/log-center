import asyncio
import os
import threading
from contextlib import asynccontextmanager

import structlog
import uvicorn
from fastapi import FastAPI, Response, status
from fastapi.responses import JSONResponse

from common.config import Settings
from common.logger import setup_logging
from repositories.message_sources import PubSubMessageSource
from repositories.publish_resource.asyc_pubsub import AsyncPubSubPublisher
from repositories.router_telemetry import RouterStats, start_heartbeat_loop
from services.process import ProcessMessage

logger = structlog.get_logger()


def create_use_case(stats: RouterStats) -> tuple[ProcessMessage, Settings]:
    settings = Settings()
    setup_logging(settings.log_level)

    logger.info(
        "Starting application",
        env=settings.env,
        log_level=settings.log_level,
    )

    pubsub_adapter = PubSubMessageSource(
        project_id=settings.project_id,
        subscription_id=settings.main_subscription,
        max_messages=settings.pubsub_max_messages,
    )
    publisher_adapter = AsyncPubSubPublisher(settings.project_id)
    use_case = ProcessMessage(
        message_source=pubsub_adapter,
        publisher=publisher_adapter,
        stats=stats,
    )

    logger.info("Application initialized successfully")
    return use_case, settings


def create_app() -> FastAPI:
    stats = RouterStats()
    health_state = {"ready": False, "stopping": False}

    @asynccontextmanager
    async def lifespan(app: FastAPI):
        heartbeat_stop_event = threading.Event()
        heartbeat_thread = start_heartbeat_loop(
            stats=stats,
            stop_event=heartbeat_stop_event,
            interval_sec=60,
        )
        use_case: ProcessMessage | None = None

        try:
            use_case, settings = await asyncio.to_thread(create_use_case, stats)
            app.state.settings = settings
            app.state.use_case = use_case
            app.state.stats = stats

            # 若 app.run() 為阻塞式呼叫，改用 to_thread 避免卡住 ASGI event loop
            await asyncio.to_thread(use_case.run)
            health_state["ready"] = True
            logger.info("Application is ready")
            yield
        except Exception as e:
            health_state["ready"] = False
            logger.exception("Fatal error during application runtime", error=str(e))
            raise
        finally:
            logger.info("Initiating graceful shutdown...")
            health_state["stopping"] = True
            health_state["ready"] = False

            heartbeat_stop_event.set()
            if use_case is not None:
                await asyncio.to_thread(use_case.stop)

            await asyncio.to_thread(heartbeat_thread.join, 5)
            logger.info("Shutdown complete.")

    app = FastAPI(title="PubSub Worker Service", lifespan=lifespan)

    @app.get("/health", include_in_schema=False)
    async def healthcheck() -> Response:
        is_healthy = bool(health_state["ready"]) and not bool(health_state["stopping"])
        payload = {
            "status": "ok" if is_healthy else "unhealthy",
            "ready": bool(health_state["ready"]),
            "stopping": bool(health_state["stopping"]),
        }
        http_status = status.HTTP_200_OK if is_healthy else status.HTTP_503_SERVICE_UNAVAILABLE
        return JSONResponse(content=payload, status_code=http_status)

    return app


app = create_app()


def main() -> None:
    port = int(os.environ.get("PORT", "8080"))
    log_level = os.environ.get("LOG_LEVEL", "info").lower()
    uvicorn.run(
        "main:app",
        host="0.0.0.0",
        port=port,
        log_level=log_level,
        access_log=False,  # 避免每次 healthcheck 洗版 log
    )


if __name__ == "__main__":
    main()