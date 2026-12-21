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
    root = Path(__file__).resolve().parents[1]
    for dep_file in (root / "pyproject.toml", root / "requirements-lock.txt"):
        text = dep_file.read_text(encoding="utf-8").lower()
        for pkg in _FORBIDDEN_PACKAGES:
            assert pkg not in text, f"Forbidden trading/wallet package in {dep_file.name}: {pkg}"


def test_no_private_key_or_order_signing_in_source() -> None:
    root = Path(__file__).resolve().parents[1]
    py_files = sorted((root / "src").rglob("*.py")) + [root / "run_plopp.py"]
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
            elif isinstance(node, ast.ImportFrom) and node.module:
                top = node.module.split(".", 1)[0].lower()
                assert top not in _FORBIDDEN_IMPORT_ROOTS, (
                    f"Forbidden trading/wallet import {node.module!r} in {py_file}"
                )


def test_no_trading_credentials_in_config_or_env_template() -> None:
    root = Path(__file__).resolve().parents[1]
    for cfg_file in (root / "config" / "default.yaml", root / ".env.example"):
        text = cfg_file.read_text(encoding="utf-8").lower()
        for tok in _FORBIDDEN_SOURCE_TOKENS:
            assert tok not in text, f"Forbidden token {tok!r} found in {cfg_file.name}"
