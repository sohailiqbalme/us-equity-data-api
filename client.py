"""Deprecated compatibility shim; use ``python -m us_equity_data_api.client`` or the
``us_equity_data_api`` package instead. Removed in a future major.
"""
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent / "src"))
from us_equity_data_api.client import *  # noqa: F401,F403
from us_equity_data_api.client import DataClient  # noqa: F401

if __name__ == "__main__":
    raise SystemExit(DataClient())
