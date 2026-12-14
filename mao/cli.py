"""Minimal runnable CLI skeleton (replaced during core integration)."""

from __future__ import annotations

import argparse
import json
import sys
from typing import Sequence

from mao import __version__


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        prog="mao",
        description="Orca-aligned headless SSH-first orchestration CLI for local agents.",
    )
    parser.add_argument("--version", action="store_true", help="Print mao version and exit.")
    parser.add_argument("--json", action="store_true", help="Output structured JSON.")
    args = parser.parse_args(argv)
    if args.version:
        if args.json:
            print(json.dumps({"version": __version__}))
        else:
            print(f"mao {__version__}")
        return 0
    parser.print_help()
    return 0
