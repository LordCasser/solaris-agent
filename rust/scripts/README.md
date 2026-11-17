# scripts:包产物校验

## 用途:

`rust/` 包的发布链路脚本。当前只有一个脚本:`check-package.py` 用来在本地验收
`cargo package` 的产物——从源码目录之外解开 `.crate`、核对内容白名单与发布元数据,
再建一个只依赖解包目录的 consumer crate 跑真实公开入口。

## 架构位置与职责边界:

- 发布链路:`cargo package`(产出唯一分发形态 `.crate`)→ **本目录的校验** →
  registry 发布与 tag(发布流程,不在本目录)。本地打包与消费验证不构成正式发布。
- 职责边界:只读源码目录与自己创建的临时目录。不写 `rust/`(不碰 `Cargo.lock`、
  `target/`、源码与文档),不发布、不打 tag、不改版本号;每次运行结束删除临时
  `CARGO_TARGET_DIR` 与解包产物。
- 不是 SDK 合同的一部分:与 [`../examples/`](../examples/README.md) 相同,本目录不随
  `cargo package` 进 crate([`../Cargo.toml`](../Cargo.toml) 的 `include` 白名单不含
  `scripts/**`),因此不构成公开 API、兼容性承诺或版本演进的一部分。
- 版本与许可:首个正式发布版本 `0.1.0`,许可为 Proprietary / All rights reserved
  (随包分发 [`../LICENSE`](../LICENSE))。

## 当前功能:

`check-package.py` 一次运行完成四段验收,全部在 `tempfile.mkdtemp()` 下进行:

1. **打包**——在临时 `CARGO_TARGET_DIR` 里跑 `cargo package --locked --allow-dirty`,
   定位 `<target>/package/solaris-agent-0.1.0.crate`。`--allow-dirty` 只越过"工作区
   有未提交改动"这一项检查(本轮整理不提交、不发版),`--locked` 仍保证依赖与
   `Cargo.lock` 一致;该次构建的每一条 `warning:` 都统计并原样打印,包括既有
   `dead_code` 和「`examples/http_server.rs` 不在 `include` 里所以忽略该 example」。
   这些 warning 不让校验失败,也不靠改业务代码消除。
2. **内容**——解开 `.crate`,断言顶层只含 `include` 白名单(`src/**`、`tests/**`、
   `/README.md`、`Cargo.toml`、`Cargo.lock`、`/LICENSE`)与 cargo 自动附加的
   `Cargo.toml.orig`、`.cargo_vcs_info.json`;`target/`、`check2/`、仓库根文档
   (`AGENTS.md`/`docs`/`openspec`)与其他语言目录(`python`/`typescript`)在禁止表内,
   任何深度出现都不接受。另断言 crate 里的 `LICENSE` 与 `../LICENSE` 逐字节相同
   (许可文件只能有那一份内容)。
   白名单的两个文件条目锚定在包根(`/README.md`、`/LICENSE`):`include` 按
   `.gitignore` 语义匹配,裸 `README.md` 会连 `examples/README.md` 一起入包——那份
   文档写的是不随包分发的参考交付层。
3. **元数据**——用 `cargo metadata --no-deps --offline` 读解包后的清单,断言
   `description` 非空、`repository` 是期望地址、`readme` 与 `license-file` 指向随包
   文件,且没有同时声明 SPDX `license`(Proprietary 不能用现成许可证标识)。
4. **独立消费**——在 crate 之外建 consumer crate(`solaris-agent = { path = <解包目录> }`
   加 `tests/consumer.rs`),用 fake `Protocol` 走 `AgentServer::create` →
   `create_session` → `submit` → `wait` 得到 `completed` → `close`;再用同一 `data_dir`
   重新 `create` + `open_session`,对原 `requestId` 再次 `submit` 拿回原结果。最后断言
   consumer 的 `Cargo.lock` 把 `solaris-agent 0.1.0` 锁到本地路径(没有 `source`,因此
   不是 registry 版本),且模型调用次数仍为 1。

成功时向 stdout 打印一行结果(名称、版本、字节数、文件条目数、consumer 模型调用
次数);失败以非零码退出,并指出是哪一条断言:

```text
solaris-agent 0.1.0: crate 1561759 bytes, 300 files, consumer model calls 1
```

## 文件:

- [`check-package.py`](check-package.py)——唯一脚本:外部命令执行(`run`)、清单读取
  (`package_fields`)、`.crate` 条目列举与白名单断言(`crate_members`/
  `check_contents`)、元数据断言(`check_metadata`)、consumer 的生成与运行
  (`check_consumer`)、入口(`main`/`verify`),以及内嵌的 `CONSUMER_MANIFEST`/
  `CONSUMER_LIBRS`/`CONSUMER_TEST` 三份模板。
- [`README.md`](README.md)——本文件。

## 验证:

```bash
python3 rust/scripts/check-package.py
```

需要 PATH 上有 `cargo`;Python 用本机 `python3`(3.9 起,只用标准库)。脚本本身不
访问网络、不调用模型端点:consumer 的依赖版本与 crate 自身一致,cargo 从本地
registry 缓存解析(冷缓存时 cargo 会按普通构建的方式自行下载)。第一次运行要编译
打包验证与 consumer 两份 target,之后每次都在新的临时目录里重编。

补充的只读检查(不编译):`cd rust && cargo package --list --locked --allow-dirty`,
列出实际入包条目,可用于人工核对白名单。
