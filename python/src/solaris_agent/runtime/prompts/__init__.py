"""Packaged Markdown prompt asset loader for Layers 1–5."""

from functools import lru_cache
from pathlib import Path

_ROOT = Path(__file__).resolve().parent


@lru_cache(maxsize=None)
def load_prompt(relative_path: str) -> str:
    """Read one packaged Markdown prompt asset and strip trailing whitespace."""
    return (_ROOT / relative_path).read_text(encoding="utf-8").strip()


def baseline_prompt() -> str:
    return load_prompt("foundation/baseline.md")


def guard_prompt() -> str:
    return load_prompt("foundation/guard.md")


def submit_output_prompt() -> str:
    return load_prompt("runtime/submit-output.md")


def delegation_prompt() -> str:
    return load_prompt("runtime/delegation.md")


def ask_user_prompt() -> str:
    return load_prompt("interaction/ask-user.md")


def scheduling_base_prompt(limit: int) -> str:
    return load_prompt("scheduling/base.md").replace("{{limit}}", str(limit))


def selective_compaction_prompt() -> str:
    return load_prompt("compaction/selective-plan.md")


def task_board_prompt() -> str:
    return load_prompt("runtime/task-board.md")


__all__ = [
    "ask_user_prompt",
    "baseline_prompt",
    "delegation_prompt",
    "guard_prompt",
    "load_prompt",
    "scheduling_base_prompt",
    "selective_compaction_prompt",
    "submit_output_prompt",
    "task_board_prompt",
]
