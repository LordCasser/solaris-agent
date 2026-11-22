# `scripts/` — Rust Crate 打包产物与独立消费检查

本目录存放发布前的 `.crate` 产物自检脚本，用于在**脱离仓库源码树的独立临时目录**中解压并消费 `cargo package` 生成的实际分发归档，验证 `solaris-agent` Rust crate 的文件白名单、Cargo 元数据完整性与外部编译运行闭环。本目录脚本不随 crate 分发（`Cargo.toml` 的 `include` 白名单不包含 `scripts/`）。

## 验证链路

```text
rust/src/ + rust/tests/              仓库源码与测试
  ↓ cargo package --locked --allow-dirty（独立临时 CARGO_TARGET_DIR）
solaris-agent-<version>.crate        实际 Rust 分发归档
  ↓ 解压并核对文件白名单 + cargo metadata --offline
独立临时目录中的解包 crate
  ↓ 新建外部 consumer crate 并运行 cargo test
验证公开 API 编译、生成闭环、冷重开幂等与 Cargo.lock 本地绑定
```

## 运行方式

需确保 `cargo` 与 `python3`（>= 3.9，仅使用标准库）在 `PATH` 中可用：

```sh
python3 rust/scripts/check-package.py
```

脚本全程在 `tempfile.mkdtemp()` 创建的临时目录中工作，不污染仓库内的 `rust/target/` 或 `Cargo.lock`，并在退出前自动清理临时构建产物。

## 文件说明

- [check-package.py](check-package.py)：一次性执行以下四步校验（任一步骤失败均输出具体原因并以非零状态码退出）：
  1. **构建 `.crate` 归档**：在临时 `CARGO_TARGET_DIR` 中执行 `cargo package --locked --allow-dirty`，定位生成的 `solaris-agent-<version>.crate`。
  2. **归档条目白名单核验**：解压 `.crate`，断言其中仅包含 `Cargo.toml` `include` 白名单允许的路径（`src/**`、`tests/**`、`README.md`、`Cargo.toml`、`Cargo.lock`、`LICENSE` 及 Cargo 自动生成的 `Cargo.toml.orig`、`.cargo_vcs_info.json`），严禁混入 `target/`、`examples/`、`scripts/`、仓库根 `docs/`/`openspec/` 或其他语言目录，并确认随包 `LICENSE` 与仓库根 `LICENSE` 逐字节一致。
  3. **发布元数据核验**：执行 `cargo metadata --no-deps --offline`，断言 `description`、`repository`、`readme` 与 `license-file` 完整有效且未誤设公共开源 SPDX `license` 标识。
  4. **源码外独立消费者测试**：在临时目录生成仅依赖解包路径的 `consumer` 工程，注入可控 `Protocol` 覆盖 generation 冷重开幂等、交互式 `read_artifact` 续读与撤权、压缩召回（`recall`）主链、延迟工具发现（`search_tools`）主链及按需技能发现（`discoverableSkills`、`search_skills`/`load_skill`、撤权零泄露与删盘冷重开幂等）主链。消费者还编译并运行同轮打断的存活子调查与硬退出恢复用例。
