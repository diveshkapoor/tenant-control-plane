"""``python -m controlplane`` -- run the HTTP service."""

from __future__ import annotations

import uvicorn

from controlplane.config import load_settings


def main() -> None:
    settings = load_settings()
    uvicorn.run(
        "controlplane.main:app",
        factory=True,
        host=settings.http_host,
        port=settings.http_port,
        # Logging is configured by the app itself so library and application
        # output share one renderer; uvicorn's own config would fight it.
        log_config=None,
        access_log=True,
    )


if __name__ == "__main__":
    main()
