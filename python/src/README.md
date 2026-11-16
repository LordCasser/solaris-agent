# src/:源码根

## 用途:

src 布局的源码目录,只包含 `solaris_agent` 包,由 `pyproject.toml` 的 `packages.find` 发现。

## 架构位置与职责边界:

包内容见 [`solaris_agent/README.md`](solaris_agent/README.md);共同合同见根 [openspec](../../openspec/)。

## 当前功能:

generation 最小闭环(F1)、持久化与恢复(F2)、错误与停止(F3)、interactive(F4)、工具(F5)、workflow(F6)、委派(F7)、loop(F8)及 P1 修复批已实现,其余子系统为骨架;详见 [solaris_agent/README.md](solaris_agent/README.md)。

## 文件与目录

- `solaris_agent/`:SDK 包,见 [solaris_agent/README.md](solaris_agent/README.md)。
