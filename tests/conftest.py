"""Pytest configuration and shared fixtures for rabbitmq-eval test suites."""

from __future__ import annotations

import sys
from pathlib import Path
import pytest

# Ensure src/ and repo root are on the Python path
REPO_ROOT = Path(__file__).resolve().parent.parent
SRC_DIR = REPO_ROOT / "src"
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))
if str(SRC_DIR) not in sys.path:
    sys.path.insert(0, str(SRC_DIR))

from tests.fixtures.synthetic_run_builder import SyntheticRunBuilder, build_synthetic_run


def pytest_configure(config: pytest.Config) -> None:
    """Register custom markers."""
    config.addinivalue_line(
        "markers",
        "integration: mark test as requiring a live broker or container environment",
    )
    config.addinivalue_line(
        "markers",
        "e2e: mark test as end-to-end scenario test",
    )


@pytest.fixture
def run_builder() -> SyntheticRunBuilder:
    """Fixture providing a fresh SyntheticRunBuilder."""
    return SyntheticRunBuilder()


@pytest.fixture
def perftest_sample_text() -> str:
    """Fixture providing the raw text of the pinned PerfTest sample capture."""
    sample_path = REPO_ROOT / "tests" / "fixtures" / "perftest_2.26.0_sample.txt"
    assert sample_path.exists(), f"PerfTest fixture missing at {sample_path}"
    return sample_path.read_text(encoding="utf-8")
