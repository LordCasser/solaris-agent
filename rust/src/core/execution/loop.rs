//! loop 执行:把每一个定时轮交给 workflow 执行链,自己只保留"一轮"的边界。
//!
//! 职责见 [arch_example](../../../../arch_example/core/execution/loop/README.md)
//! 与 [本目录 README](loop/README.md);行为合同见根 openspec。因 `loop` 是 Rust
//! 关键字,父模块以 `mod r#loop;` 声明,文件名仍是 `loop.rs`。

mod run;

pub(crate) use run::run_loop;
