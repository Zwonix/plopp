"""Guardrail tests verifying strict read-only invariant (no trading/signing/wallets)."""

from pathlib import Path


def test_no_trading_or_wallet_dependencies():
    root = Path(__file__).resolve().parents[1]
    pyproject = (root / "pyproject.toml").read_text(encoding="utf-8").lower()
    forbidden_pkgs = ["py-clob-client", "py_clob_client", "eth-account", "eth_account", "web3", "ccxt.pro"]
    for pkg in forbidden_pkgs:
        assert pkg not in pyproject, f"Forbidden trading/wallet package in pyproject.toml: {pkg}"


def test_no_private_key_or_order_signing_in_source():
    root = Path(__file__).resolve().parents[1] / "src" / "plopp"
    forbidden_tokens = ["private_key", "mnemonic", "sign_order", "post_order", "create_order", "place_order"]
    for py_file in root.rglob("*.py"):
        text = py_file.read_text(encoding="utf-8").lower()
        for tok in forbidden_tokens:
            assert tok not in text, f"Forbidden token {tok!r} found in {py_file}"
