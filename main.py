import signal
import threading

import structlog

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


def main() -> None:
    stats = RouterStats()
    stop_event = threading.Event()
    heartbeat_stop_event = threading.Event()
    heartbeat_thread = start_heartbeat_loop(
        stats=stats,
        stop_event=heartbeat_stop_event,
        interval_sec=60,
    )

    use_case: ProcessMessage | None = None
    worker_thread: threading.Thread | None = None

    def request_shutdown(reason: str, signum: int | None = None) -> None:
        if stop_event.is_set():
            return
        logger.info("Initiating shutdown...", reason=reason, signal=signum)
        stop_event.set()
        # 即使 use_case.run() 在底層為阻塞式呼叫，收到訊號時也立即觸發 stop() 解除阻塞
        if use_case is not None:
            use_case.stop()

    def handle_signal(signum: int, _frame) -> None:
        request_shutdown(reason="signal", signum=signum)

    signal.signal(signal.SIGTERM, handle_signal)
    signal.signal(signal.SIGINT, handle_signal)

    try:
        use_case, _settings = create_use_case(stats)

        def run_worker() -> None:
            try:
                use_case.run()
            except Exception as exc:
                logger.exception("Worker loop exited with error", error=str(exc))
                request_shutdown(reason="worker_error")

        worker_thread = threading.Thread(target=run_worker, name="pubsub-worker", daemon=False)
        worker_thread.start()
        logger.info("Application is running")

        # 主執行緒等待停止訊號或 worker 提前結束
        while not stop_event.is_set():
            if worker_thread is not None and not worker_thread.is_alive():
                request_shutdown(reason="worker_exited")
                break
            stop_event.wait(timeout=1.0)

    except Exception as exc:
        logger.exception("Fatal error during application runtime", error=str(exc))
        request_shutdown(reason="fatal_exception")
        raise
    finally:
        stop_event.set()
        heartbeat_stop_event.set()

        if use_case is not None:
            try:
                use_case.stop()
            except Exception as exc:
                logger.error("Error while stopping use_case", error=str(exc))

        if worker_thread is not None and worker_thread.is_alive():
            worker_thread.join(timeout=15)
            if worker_thread.is_alive():
                logger.warning("Worker thread did not exit within timeout")

        heartbeat_thread.join(timeout=5)
        logger.info("Shutdown complete.")


if __name__ == "__main__":
    main()