"""Model input assembly: generation fence and interactive conversation history."""

from pathlib import Path

from ...util.json_copy import clone

_FOUNDATION = Path(__file__).resolve().parent.parent / "prompts" / "foundation"


def load_fence() -> str:
    """Return the no-tool L0 fence text read from the packaged prompt asset."""
    return (_FOUNDATION / "baseline.md").read_text(encoding="utf-8").strip()


def init_message(instructions: str) -> str:
    """Assemble the persistent prefix text: guard fence plus declared instructions."""
    system = load_fence()
    if instructions:
        system = system + "\n\n" + instructions
    return system


def build_generation_messages(instructions: str, content: str) -> list[dict]:
    """Assemble the frozen message list for one generation request."""
    return [
        {"role": "system", "content": init_message(instructions)},
        {"role": "user", "content": content},
    ]


def build_interactive_messages(history: list[dict]) -> list[dict]:
    """Project the committed main-conversation history into the model payload.

    `history` physically starts with the prefix system message; the payload
    keeps that prefix exactly once and appends the committed turn messages in
    order, so no caller re-prepends the prefix. Message bodies are never
    rewritten: turns append, they do not modify earlier entries.
    """
    return clone(history)
