"""Guardrail tests verifying strict read-only invariant (no trading/signing/wallets)."""

from __future__ import annotations

import ast
from pathlib import Path

_FORBIDDEN_PACKAGES = (
    "py-clob-client",
    "py_clob_client",
    "eth-account",
    "eth_account",
    "eth-keys",
    "eth_keys",
    "web3",
    "ccxt",
    "ccxt.pro",
    "solana",
    "solders",
    "bip-utils",
    "bip_utils",
    "mnemonic",
)

_FORBIDDEN_SOURCE_TOKENS = (
    "private_key",
    "mnemonic",
    "seed_phrase",
    "wallet_address",
    "wallet_key",
    "sign_order",
    "post_order",
    "postorder",
    "create_order",
    "place_order",
    "cancel_order",
    "cancel_all",
    "clob.polymarket.com/order",
    "clob.polymarket.com/orders",
    "api.binance.com/api/v3/order",
    "fapi.binance.com/fapi/v1/order",
    "poly_api_key",
    "poly_api_secret",
    "poly_passphrase",
    "binance_api_key",
    "binance_api_secret",
    "eip712",
    "eth_signtypeddata",
)

_FORBIDDEN_IMPORT_ROOTS = frozenset(
    {
        "py_clob_client",
        "eth_account",
        "eth_keys",
        "web3",
        "ccxt",
        "solana",
        "solders",
        "bip_utils",
        "mnemonic",
    }
)


def test_no_trading_or_wallet_dependencies() -> None:
    """Core dependencies & Docker recorder lockfile must stay 100% free of trading/wallet libs."""
    root = Path(__file__).resolve().parents[1]
    lock_text = (root / "requirements-lock.txt").read_text(encoding="utf-8").lower()
    for pkg in _FORBIDDEN_PACKAGES:
        assert pkg not in lock_text, f"Forbidden trading/wallet package in requirements-lock.txt: {pkg}"

    import tomllib

    pyproject = tomllib.loads((root / "pyproject.toml").read_text(encoding="utf-8"))
    core_deps = "\n".join(str(d).lower() for d in pyproject.get("project", {}).get("dependencies", []))
    for pkg in _FORBIDDEN_PACKAGES:
        assert pkg not in core_deps, f"Forbidden trading/wallet package in core dependencies: {pkg}"


def test_no_private_key_or_order_signing_in_source() -> None:
    """All core read-only packages (recorder, feeds, storage, research, dashboard) remain strictly read-only."""
    root = Path(__file__).resolve().parents[1]
    live_root = (root / "src" / "plopp" / "live").resolve()
    py_files = [
        p
        for p in (sorted((root / "src").rglob("*.py")) + [root / "run_plopp.py"])
        if not p.resolve().is_relative_to(live_root)
    ]
    assert py_files, "Expected Python source files under src/"

    for py_file in py_files:
        raw = py_file.read_text(encoding="utf-8")
        text = raw.lower()
        for tok in _FORBIDDEN_SOURCE_TOKENS:
            assert tok not in text, f"Forbidden token {tok!r} found in {py_file}"

        tree = ast.parse(raw, filename=str(py_file))
        for node in ast.walk(tree):
            if isinstance(node, ast.Import):
                for alias in node.names:
                    top = alias.name.split(".", 1)[0].lower()
                    assert top not in _FORBIDDEN_IMPORT_ROOTS, (
                        f"Forbidden trading/wallet import {alias.name!r} in {py_file}"
                    )
                    assert not alias.name.lower().startswith("plopp.live"), (
                        f"Core module must never import plopp.live directly: {py_file}"
                    )
            elif isinstance(node, ast.ImportFrom) and node.module:
                mod_lower = node.module.lower()
                top = mod_lower.split(".", 1)[0]
                assert top not in _FORBIDDEN_IMPORT_ROOTS, (
                    f"Forbidden trading/wallet import {node.module!r} in {py_file}"
                )
                # Only cli.py may lazily import plopp.live inside explicit `live` commands
                is_cli_lazy = py_file.name == "cli.py"
                if mod_lower.startswith("plopp.live") and not is_cli_lazy:
                    raise AssertionError(f"Core module must never import {node.module!r}: {py_file}")


def test_no_trading_credentials_in_config_or_env_template() -> None:
    """YAML config must contain zero trading settings; .env.example must contain zero populated secrets."""
    root = Path(__file__).resolve().parents[1]
    yaml_text = (root / "config" / "default.yaml").read_text(encoding="utf-8").lower()
    for tok in _FORBIDDEN_SOURCE_TOKENS:
        assert tok not in yaml_text, f"Forbidden token {tok!r} found in config/default.yaml"

    env_lines = (root / ".env.example").read_text(encoding="utf-8").splitlines()
    for line in env_lines:
        stripped = line.strip()
        if not stripped or stripped.startswith("#"):
            continue
        k, _, v = stripped.partition("=")
        if "live_" in k.lower() or any(tok in k.lower() for tok in ("private_key", "api_secret", "passphrase", "funder")):
            assert v.strip() == "", f".env.example must leave live secret field blank: {k}"
