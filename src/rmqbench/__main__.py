"""Entrypoint for python -m rmqbench."""

from __future__ import annotations

import sys
from rmqbench.cli import app

if __name__ == "__main__":
    app()
