from __future__ import annotations

import logging
import signal
import threading

from .api import NotificationServer
from .config import Config
from .dispatcher import HttpDispatcher, WorkerPool
from .store import Store


def main() -> None:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(threadName)s %(name)s %(message)s",
    )
    config = Config.from_env()
    config.validate()
    if config.api_token is None:
        logging.getLogger(__name__).warning("NOTIFICATION_API_TOKEN is unset; API authentication is disabled")

    store = Store(config.db_path)
    store.initialize()
    workers = WorkerPool(store, HttpDispatcher(config), config)
    server = NotificationServer((config.host, config.port), store, workers, config)

    def shutdown(_signum: int, _frame: object) -> None:
        threading.Thread(target=server.shutdown, name="shutdown", daemon=True).start()

    signal.signal(signal.SIGTERM, shutdown)
    signal.signal(signal.SIGINT, shutdown)
    workers.start()
    logging.getLogger(__name__).info("notification service listening on %s:%d", config.host, config.port)
    try:
        server.serve_forever(poll_interval=0.2)
    finally:
        server.server_close()
        workers.stop()


if __name__ == "__main__":
    main()
