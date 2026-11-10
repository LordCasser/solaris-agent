"""Shared test configuration."""
import sys
from pathlib import Path

# The HTTP delivery layer moved out of the package into examples/ as a reference
# implementation; tests exercise it through the example module directly.
sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "examples"))
