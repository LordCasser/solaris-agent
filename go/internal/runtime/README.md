# `internal/runtime` — L4 运行时执行栈父目录

本目录承载 Solaris Go SDK 的 L4 运行时子包，严格遵循层内偏序：
`prompts / scheduler / taskboard / tools -> host -> context / interaction -> sideband -> collaboration -> execution`。

## 子包说明

- [prompts/](prompts/README.md)：L4 叶包，通过 `//go:embed` 编译期内嵌全部 8 份运行时提示词 Markdown 资产。
