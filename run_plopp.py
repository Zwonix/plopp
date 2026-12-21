#!/usr/bin/env python3
"""Single-file launcher: starts the Plopp read-only recorder and opens the web dashboard."""

from __future__ import annotations

import argparse
import asyncio
import math
import os
import subprocess
import sys
import threading
import time
import urllib.error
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
        try:
            rc = subprocess.call(
                [str(venv_python), str(Path(__file__).resolve()), *sys.argv[1:]],
                env=env,
            )
        except KeyboardInterrupt:
            rc = 130
        raise SystemExit(rc)


def _open_browser_when_ready(url: str, health_url: str, stop_flag: threading.Event) -> None:
    deadline = time.monotonic() + 15.0
    while not stop_flag.is_set() and time.monotonic() < deadline:
        try:
            with urllib.request.urlopen(health_url, timeout=1.5) as resp:
                if resp.status == 200:
                    webbrowser.open(url)
                    return
        except (urllib.error.URLError, OSError, TimeoutError):
            stop_flag.wait(0.35)
            continue
        stop_flag.wait(0.35)


def build_dashboard_subprocess_cmd(
    *,
    python_exe: str,
    config_path: Path | None,
    host: str,
    port: int,
) -> list[str]:
    """Build command to run the dashboard in an isolated OS process."""
    cmd = [python_exe, "-m", "plopp.cli", "dashboard", "--host", host, "--port", str(port)]
    if config_path is not None:
        cmd.extend(["--config", str(config_path)])
    return cmd


def main() -> None:
    _ensure_venv()

    src_dir = ROOT_DIR / "src"
    if str(src_dir) not in sys.path:
        sys.path.insert(0, str(src_dir))

    from plopp.config import load_config
    from plopp.recorder import RecorderAlreadyRunningError, RecorderOrchestrator
    from plopp.telemetry.logging import configure_logging

    parser = argparse.ArgumentParser(
        description="Start the Plopp read-only recorder and launch the dashboard."
    )
    parser.add_argument("-c", "--config", type=Path, default=None, help="Path to YAML config file.")
    parser.add_argument("-d", "--duration", type=float, default=None, help="Optional duration in seconds.")
    parser.add_argument("--no-browser", action="store_true", help="Do not auto-open browser tab.")
    dash_mode = parser.add_mutually_exclusive_group()
    dash_mode.add_argument(
        "--separate-dashboard",
        action="store_true",
        help="Run dashboard in an isolated OS subprocess (default).",
    )
    dash_mode.add_argument(
        "--embedded-dashboard",
        action="store_true",
        help="Run dashboard inside the recorder event loop.",
    )
    dash_mode.add_argument("--no-dashboard", action="store_true", help="Do not start the dashboard.")
    args = parser.parse_args()

    if args.duration is not None and (not math.isfinite(args.duration) or args.duration <= 0.0):
        parser.error(f"--duration must be finite and > 0 (got {args.duration!r})")

    resolved_config = args.config.resolve() if args.config is not None else None
    os.chdir(ROOT_DIR)
    try:
        cfg = load_config(resolved_config)
    except (FileNotFoundError, TypeError, ValueError) as exc:
        print(f"Configuration error: {exc}", file=sys.stderr)
        raise SystemExit(1) from exc

    configure_logging(cfg.log_level, cfg.log_format)

    bind_host = cfg.telemetry.dashboard_host
    browser_host = "127.0.0.1" if bind_host in ("0.0.0.0", "::", "") else bind_host
    port = cfg.telemetry.dashboard_port
    dash_url = f"http://{browser_host}:{port}"
    health_url = f"{dash_url}/health"

    use_embedded = bool(args.embedded_dashboard)
    use_subprocess = not args.no_dashboard and not use_embedded

    print("Starting Plopp read-only recorder...")
    if not args.no_dashboard:
        mode_lbl = "embedded" if use_embedded else "isolated subprocess"
        print(f"Dashboard URL ({mode_lbl}): {dash_url}")
    print("Press Ctrl+C to stop cleanly.\n", flush=True)

    dash_proc: subprocess.Popen[bytes] | None = None
    stop_browser = threading.Event()
    try:
        if use_subprocess:
            cmd = build_dashboard_subprocess_cmd(
                python_exe=sys.executable,
                config_path=resolved_config,
                host=bind_host,
                port=port,
            )
            env = os.environ.copy()
            env["PYTHONPATH"] = f"{src_dir}{os.pathsep}{env.get('PYTHONPATH', '')}".rstrip(
                os.pathsep
            )
            try:
                dash_proc = subprocess.Popen(cmd, cwd=str(ROOT_DIR), env=env)
            except OSError as exc:
                print(
                    f"Warning: failed to launch isolated dashboard subprocess: {exc}",
                    file=sys.stderr,
                )

        if not args.no_browser and not args.no_dashboard:
            threading.Thread(
                target=_open_browser_when_ready,
                args=(dash_url, health_url, stop_browser),
                daemon=True,
            ).start()

        orch = RecorderOrchestrator(
            cfg,
            duration_seconds=args.duration,
            enable_dashboard=use_embedded,
        )
        asyncio.run(orch.run())
    except RecorderAlreadyRunningError as exc:
        print(f"Error: {exc}", file=sys.stderr)
        raise SystemExit(1) from exc
    except KeyboardInterrupt:
        pass
    finally:
        stop_browser.set()
        if dash_proc is not None and dash_proc.poll() is None:
            dash_proc.terminate()
            try:
                dash_proc.wait(timeout=5)
            except subprocess.TimeoutExpired:
                dash_proc.kill()
                try:
                    dash_proc.wait(timeout=2)
                except subprocess.TimeoutExpired:
                    pass


if __name__ == "__main__":
    main()
