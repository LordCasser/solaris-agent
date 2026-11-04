"""Single-shot model wire protocol: Chat Completions adapter."""

from .chat_completions import ChatCompletions, estimate_input_tokens

__all__ = ["ChatCompletions", "estimate_input_tokens"]
