#!/usr/bin/env python3
"""Single-file launcher: starts the Plopp read-only recorder and opens the web dashboard."""

from __future__ import annotations

import argparse
import asyncio
import os
import subprocess
import sys
import threading
import time
import urllib.request
import webbrowser
from pathlib import Path

ROOT_DIR = Path(__file__).resolve().parent


def _ensure_venv() -> None:
    """Re-exec with local .venv interpreter if launched from global Python."""
    if os.environ.get("PLOPP_VENV_BOOTSTRAPPED") == "1":
        return

    candidates = [
        ROOT_DIR / ".venv" / "Scripts" / "python.exe",
        ROOT_DIR / ".venv" / "bin" / "python",
    ]
    venv_python = next((p for p in candidates if p.is_file()), None)
    if venv_python is None:
        return

    try:
        current_exe = Path(sys.executable).resolve()
        venv_root = (ROOT_DIR / ".venv").resolve()
        in_venv = current_exe == venv_python.resolve() or venv_root in current_exe.parents
    except OSError:
        in_venv = False

    if not in_venv:
        env = os.environ.copy()
        env["PLOPP_VENV_BOOTSTRAPPED"] = "1"
        rc = subprocess.call([str(venv_python), str(Path(__file__).resolve()), *sys.argv[1:]], env=env)
        raise SystemExit(rc)


def _open_browser_when_ready(url: str, health_url: str, stop_flag: threading.Event) -> None:
    deadline = time.monotonic() + 15.0
    while not stop_flag.is_set() and time.monotonic() < deadline:
        try:
            with urllib.request.urlopen(health_url, timeout=1.5) as resp:
                if resp.status == 200:
                    webbrowser.open(url)
                    return
        except Exception:
            pass
        stop_flag.wait(0.35)


def main() -> None:
    _ensure_venv()

    # Ensure src/ is importable even if package wasn't editable-installed
    src_dir = ROOT_DIR / "src"
    if str(src_dir) not in sys.path:
        sys.path.insert(0, str(src_dir))

    from plopp.config import load_config
    from plopp.recorder import RecorderOrchestrator
    from plopp.telemetry.logging import configure_logging

    parser = argparse.ArgumentParser(
        description="Start the Plopp read-only recorder and launch the live dashboard."
    )
    parser.add_argument("-c", "--config", type=Path, default=None, help="Path to YAML config file.")
    parser.add_argument("-d", "--duration", type=float, default=None, help="Optional duration in seconds.")
    parser.add_argument("--no-browser", action="store_true", help="Do not auto-open browser tab.")
    args = parser.parse_args()

    os.chdir(ROOT_DIR)
    cfg = load_config(args.config)
    configure_logging(cfg.log_level, cfg.log_format)

    host = "127.0.0.1" if cfg.telemetry.dashboard_host == "0.0.0.0" else cfg.telemetry.dashboard_host
    port = cfg.telemetry.dashboard_port
    dash_url = f"http://{host}:{port}"
    health_url = f"{dash_url}/health"

    print(f"Starting Plopp read-only recorder...")
    print(f"Dashboard URL: {dash_url}")
    print("Press Ctrl+C to stop cleanly.\n", flush=True)

    stop_browser = threading.Event()
    if not args.no_browser:
        threading.Thread(
            target=_open_browser_when_ready,
            args=(dash_url, health_url, stop_browser),
            daemon=True,
        ).start()

    orch = RecorderOrchestrator(cfg, duration_seconds=args.duration, enable_dashboard=True)
    try:
        asyncio.run(orch.run())
    except KeyboardInterrupt:
        pass
    finally:
        stop_browser.set()


if __name__ == "__main__":
    main()
