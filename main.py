import json
import os
import signal
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import structlog

from common.config import Settings
from common.logger import setup_logging
from repositories.message_sources import PubSubMessageSource
from repositories.publish_resource.asyc_pubsub import AsyncPubSubPublisher
from repositories.router_telemetry import RouterStats, start_heartbeat_loop
from services.process import ProcessMessage

logger = structlog.get_logger()


def start_health_server(
    health_state: dict,
    port: int = 8080,
) -> tuple[ThreadingHTTPServer, threading.Thread]:
    class HealthHandler(BaseHTTPRequestHandler):
        def do_GET(self) -> None:
            if self.path in ("/healthz", "/health"):
                is_healthy = bool(health_state.get("ready", False)) and not bool(
                    health_state.get("stopping", False)
                )
                status_code = 200 if is_healthy else 503
                body = json.dumps(
                    {
                        "status": "ok" if is_healthy else "unhealthy",
                        "ready": bool(health_state.get("ready", False)),
                        "stopping": bool(health_state.get("stopping", False)),
                    }
                ).encode("utf-8")
                self.send_response(status_code)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)
                return

            self.send_response(404)
            self.end_headers()

        def log_message(self, format: str, *args) -> None:  # noqa: A002
            # 避免每次 healthcheck 都洗版 stdout
            return

    server = ThreadingHTTPServer(("0.0.0.0", port), HealthHandler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    return server, thread


def create_app(stats: RouterStats) -> tuple[ProcessMessage, Settings]:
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
        stats=stats,  # 傳入 ProcessMessage 進行計數與錯誤紀錄
    )

    logger.info("Application initialized successfully")

    return use_case, settings


def main() -> None:
    stats = RouterStats()
    app, settings = create_app(stats)

    port = int(os.environ.get("PORT", "8080"))
    health_state = {"ready": False, "stopping": False}
    health_server, health_thread = start_health_server(health_state=health_state, port=port)
    logger.info("Healthcheck server started", port=port, path="/healthz")

    shutdown_event = threading.Event()
    heartbeat_stop_event = threading.Event()
    heartbeat_thread = start_heartbeat_loop(
        stats=stats,
        stop_event=heartbeat_stop_event,
        interval_sec=60,
    )

    def _signal_handler(*_):
        logger.info("Shutdown signal received. Stopping application...")
        health_state["stopping"] = True
        shutdown_event.set()

    signal.signal(signal.SIGINT, _signal_handler)
    signal.signal(signal.SIGTERM, _signal_handler)

    try:
        app.run()
        health_state["ready"] = True
        shutdown_event.wait()
    except Exception as e:
        health_state["ready"] = False
        logger.exception("Fatal error during application runtime", error=str(e))
    finally:
        logger.info("Initiating graceful shutdown...")
        health_state["stopping"] = True
        health_state["ready"] = False
        heartbeat_stop_event.set()
        app.stop()
        heartbeat_thread.join(timeout=5)
        health_server.shutdown()
        health_server.server_close()
        health_thread.join(timeout=5)
        logger.info("Shutdown complete.")


if __name__ == "__main__":
    main()