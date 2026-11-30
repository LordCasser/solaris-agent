//! Embedded Markdown prompt assets for Layers 1–5 (compiled into the crate via `include_str!`).

pub(crate) fn baseline_prompt() -> &'static str {
    include_str!("prompts/foundation/baseline.md").trim()
}

pub(crate) fn guard_prompt() -> &'static str {
    include_str!("prompts/foundation/guard.md").trim()
}

pub(crate) fn submit_output_prompt() -> &'static str {
    include_str!("prompts/runtime/submit-output.md").trim()
}

pub(crate) fn delegation_prompt() -> &'static str {
    include_str!("prompts/runtime/delegation.md").trim()
}

pub(crate) fn ask_user_prompt() -> &'static str {
    include_str!("prompts/interaction/ask-user.md").trim()
}

pub(crate) fn task_board_prompt() -> &'static str {
    include_str!("prompts/runtime/task-board.md").trim()
}

pub(crate) fn scheduling_base_prompt(limit: u64) -> String {
    include_str!("prompts/scheduling/base.md")
        .trim()
        .replace("{{limit}}", &limit.to_string())
}

pub(crate) fn selective_compaction_prompt() -> &'static str {
    include_str!("prompts/compaction/selective-plan.md").trim()
}
