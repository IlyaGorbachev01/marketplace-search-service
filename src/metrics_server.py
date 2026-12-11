"""HTTP-сервер метрик для Search consumer."""

import logging
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from threading import Thread

from src.metrics import SearchMetrics

logger = logging.getLogger(__name__)

CONTENT_TYPE = "text/plain; version=0.0.4; charset=utf-8"


def start_metrics_server(
    metrics: SearchMetrics,
    port: int,
    *,
    enabled: bool = True,
) -> None:
    if not enabled:
        logger.info("metrics server is disabled")
        return

    class Handler(BaseHTTPRequestHandler):
        def do_GET(self) -> None:  # noqa: N802 - API BaseHTTPRequestHandler
            if self.path.split("?", 1)[0] not in ("/metrics", "/"):
                self.send_error(404)
                return
            body = metrics.registry.render().encode("utf-8")
            self.send_response(200)
            self.send_header("Content-Type", CONTENT_TYPE)
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, format: str, *args: object) -> None:
            logger.debug("metrics request: " + format, *args)

    try:
        server = ThreadingHTTPServer(("0.0.0.0", port), Handler)
    except OSError:
        logger.exception("failed to start metrics server on port %s", port)
        return
    Thread(target=server.serve_forever, daemon=True).start()
    logger.info("metrics server listening on port %s", port)
