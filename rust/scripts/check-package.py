#!/usr/bin/env python3
"""从源码目录之外验证 solaris-agent 的正式打包产物可以独立消费。

发布链路位置:`cargo package` 产出的 `.crate` 是唯一分发形态,本脚本在本地验收
那一个文件——解包、检内容、在 crate 之外建 consumer 跑真实入口。它不发布
registry、不打 tag、不改版本号,结束时删除自己创建的全部临时目录(含临时 target)。

它验证四件事:

1. 在临时 `CARGO_TARGET_DIR` 里 `cargo package --locked` 成功,并如实报告该次
   构建的 warning(既有的 `dead_code` 会被打印出来,不会被隐藏);
2. 解开的 crate 只含 `Cargo.toml` 的 `include` 白名单加 cargo 自动附加的两项,
   不含构建产物、临时探针目录、仓库根文档与其他语言目录;
3. 打包后的清单仍带 description/repository/readme/license-file,且 crate 里的
   `LICENSE` 与源码目录那份逐字节相同;
4. 在 crate 之外建一个 consumer crate,只经 crate 根公开入口跑完一次 generation
   (`create` → `create_session` → `submit` → `wait` = completed → close),再用
   同一 `data_dir` 重新 create + `open_session`,对原 `requestId` 再次 submit
   拿回原结果,而模型调用次数不增加。协议是 fake,不访问网络。

成功时向 stdout 打印一行结果(名称、版本、字节数、条目数与 consumer 调用次数);
任何一项断言失败都以非零码退出,并说明失败的是哪一项。
"""

from __future__ import annotations

import json
import os
import re
import shutil
import subprocess
import sys
import tarfile
import tempfile
from pathlib import Path, PurePosixPath

CRATE_ROOT = Path(__file__).resolve().parent.parent

#: 打包后清单里必须点名的仓库地址(打错会跟着 `.crate` 一起发出去)。
EXPECTED_REPOSITORY = "https://github.com/LordCasser/solaris-agent"

#: cargo 总要附上的两项:改写前的原始清单与服务端生成的 VCS 信息。
CARGO_ADDED = {".cargo_vcs_info.json", "Cargo.toml.orig"}

#: `include` 白名单允许的顶层条目,加 cargo 自动附加项。
ALLOWED_TOP = {
    "src",
    "tests",
    "README.md",
    "Cargo.toml",
    "Cargo.lock",
    "LICENSE",
} | CARGO_ADDED

#: 这些条目必须真的在 crate 里;`src/lib.rs` 与一条集成测试代表可编译的公开面。
REQUIRED_ENTRIES = (
    "Cargo.toml",
    "Cargo.lock",
    "README.md",
    "LICENSE",
    "src/lib.rs",
    "tests/generation.rs",
)

#: 明确不许出现在 crate 顶层的名字 → 拒绝理由。
FORBIDDEN_TOP = {
    "target": "构建产物",
    "check2": "临时探针目录",
    "AGENTS.md": "仓库根文档",
    "docs": "仓库级文档",
    "openspec": "仓库合同",
    "arch_example": "架构示例",
    "archive": "存档",
    "fixtures": "测试夹具",
    ".atlas": "工具状态目录",
    ".github": "CI 配置",
    "examples": "参考交付层",
    "scripts": "本校验脚本",
    "python": "其他语言实现",
    "typescript": "其他语言实现",
}

#: 任何深度都不许出现的路径分量。
FORBIDDEN_COMPONENTS = {"target", "check2", "node_modules", ".git", ".DS_Store"}

PACKAGE_TIMEOUT_SECONDS = 1800
CONSUMER_TIMEOUT_SECONDS = 1800

CONSUMER_MANIFEST = """\
# 由 rust/scripts/check-package.py 生成:只依赖解包后的 crate,不指向仓库路径。
[package]
name = "solaris-package-consumer"
version = "0.0.0"
edition = "2024"

# 独立单包 workspace:不受任何上层 workspace 影响。
[workspace]

[dependencies]
solaris-agent = {{ path = "{crate}" }}

[dev-dependencies]
async-trait = "0.1"
futures-util = "0.3"
serde_json = "1"
tokio = {{ version = "1", features = ["macros", "rt"] }}
uuid = {{ version = "1", features = ["v4"] }}

[profile.dev]
debug = 0
"""

CONSUMER_LIBRS = """\
//! 让 consumer 成为一个可编译的 crate;验收入口在 `tests/consumer.rs`。
"""

CONSUMER_TEST = '''\
//! 打包产物的独立消费验收:只用 crate 根公开入口。
//!
//! 一次 generation 完成,以及同一 `data_dir` 上的冷重开幂等;协议是 fake,
//! 不访问网络。

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

use async_trait::async_trait;
use serde_json::{json, Value};
use solaris_agent::{
    define_generation_channel, AgentServer, Decision, Error, GenerationChannel, ModelStream,
    Protocol, ReadOutput, ServerOptions,
};
use uuid::Uuid;

/// 协议替身:只累计发送次数,不访问网络。
struct FakeProtocol {
    calls: AtomicUsize,
}

#[async_trait]
impl Protocol for FakeProtocol {
    async fn stream(&self, _request: Value) -> Result<ModelStream, Error> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        Ok(Box::pin(futures_util::stream::once(async {
            Ok(json!({"type": "result", "text": "answer", "stop": "stop"}))
        })))
    }
}

fn provider() -> Value {
    json!({
        "id": "prov",
        "type": "chat-completions",
        "baseUrl": "https://example.invalid/v1",
        "auth": {"scheme": "bearer", "credentialRef": "key"},
        "models": [{"id": "text", "contextTokens": 8192, "maxOutputTokens": 512}],
    })
}

fn principal() -> Value {
    json!({"namespace": "test", "id": "alice"})
}

/// 把正文转大写:同时证明公开的 `ReadOutput` 回调可用。
fn uppercase() -> ReadOutput {
    Arc::new(|text: &str, _content: &Value| Ok(json!({"text": text.to_uppercase()})))
}

fn channel() -> GenerationChannel {
    GenerationChannel {
        name: "gen".into(),
        version: "1".into(),
        model: "prov/text".into(),
        instructions: "Answer briefly.".into(),
        read_output: Some(uppercase()),
        ..Default::default()
    }
}

fn server(data_dir: &Path, protocol: Arc<FakeProtocol>) -> AgentServer {
    let options = ServerOptions {
        data_dir: data_dir.to_path_buf(),
        channels: vec![define_generation_channel(channel()).unwrap().into()],
        providers: vec![provider()],
        authorize: Arc::new(|_access: &Value| Decision::Allow),
        resolve_credential: Arc::new(|_principal: &Value, _reference: &str| Ok("secret".into())),
        protocol: Some(protocol),
        mcp_sources: Vec::new(),
        registered_tools: Vec::new(),
    };
    AgentServer::create(options).expect("the packaged crate must assemble a server")
}

/// 一次性数据目录,drop 时删除。
struct TempDir(PathBuf);

impl TempDir {
    fn new() -> Self {
        let path = std::env::temp_dir().join(format!("solaris-consumer-{}", Uuid::new_v4()));
        std::fs::create_dir_all(&path).unwrap();
        Self(path)
    }

    fn path(&self) -> &Path {
        &self.0
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

#[tokio::test]
async fn packaged_crate_completes_generation_and_replays_the_committed_result() {
    let data_dir = TempDir::new();
    let protocol = Arc::new(FakeProtocol {
        calls: AtomicUsize::new(0),
    });
    let session_id = Uuid::new_v4().to_string();
    let completed = json!({"status": "completed", "output": {"text": "ANSWER"}});

    // create → create_session → submit → wait → close。
    let first = server(data_dir.path(), Arc::clone(&protocol));
    let session = first
        .create_session("gen", &session_id, principal(), None)
        .await
        .expect("create_session must reach the packaged crate");
    let submission = session
        .submit("r1", "hello")
        .expect("submit must be accepted");
    assert_eq!(submission.wait().await, completed);
    assert_eq!(session.view().unwrap()["status"], "completed");
    assert_eq!(
        protocol.calls.load(Ordering::SeqCst),
        1,
        "one input samples the model once"
    );
    session.close().await;
    first.close().await;

    // 同一 data_dir 重新装配并显式打开:原 requestId 返回原结果,不再采样。
    let second = server(data_dir.path(), Arc::clone(&protocol));
    let reopened = second
        .open_session("gen", &session_id, principal())
        .await
        .expect("open_session must restore the committed session");
    assert_eq!(reopened.view().unwrap()["status"], "completed");
    let replay = reopened
        .submit("r1", "hello")
        .expect("the committed input replays");
    assert_eq!(replay.wait().await, completed);
    assert_eq!(
        protocol.calls.load(Ordering::SeqCst),
        1,
        "replaying a committed request must not sample again"
    );
    second.close().await;

    println!("CONSUMER_MODEL_CALLS={}", protocol.calls.load(Ordering::SeqCst));
}
'''


class CheckFailed(Exception):
    """一条断言失败;失败原因原样打印,进程以非零码退出。"""


def require(condition: bool, message: str) -> None:
    if not condition:
        raise CheckFailed(message)


def announce(message: str) -> None:
    print("==> %s" % message, file=sys.stderr, flush=True)


def run(command, cwd: Path, env=None, timeout: int = PACKAGE_TIMEOUT_SECONDS):
    """跑一条外部命令并收回输出;命令缺失或超时都作为断言失败。"""
    try:
        return subprocess.run(
            command,
            cwd=str(cwd),
            env=env,
            capture_output=True,
            text=True,
            encoding="utf-8",
            errors="replace",
            timeout=timeout,
        )
    except FileNotFoundError as error:
        raise CheckFailed("找不到可执行文件:%s" % error)
    except subprocess.TimeoutExpired:
        raise CheckFailed("命令超时(%ss):%s" % (timeout, " ".join(command)))


def package_fields(manifest: Path) -> dict:
    """用 cargo 自己的清单解析取名/版本与发布元数据,不另写 TOML 解析器。"""
    result = run(
        [
            "cargo",
            "metadata",
            "--no-deps",
            "--offline",
            "--format-version",
            "1",
            "--manifest-path",
            str(manifest),
        ],
        manifest.parent,
    )
    require(
        result.returncode == 0,
        "cargo metadata 读不了 %s:\n%s" % (manifest, result.stderr.strip()),
    )
    packages = json.loads(result.stdout)["packages"]
    require(len(packages) == 1, "cargo metadata 应只描述一个包,实际 %d 个" % len(packages))
    return packages[0]


def crate_members(archive: Path, top: str):
    """列出 `.crate` 里的 (相对路径, 是否目录);路径离开包根即失败。"""
    members = []
    with tarfile.open(str(archive), "r:gz") as tar:
        for member in tar.getmembers():
            path = PurePosixPath(member.name)
            require(bool(path.parts), "crate 里有空路径条目:%r" % member.name)
            require(
                not path.is_absolute() and ".." not in path.parts,
                "crate 条目路径不安全:%s" % member.name,
            )
            require(
                path.parts[0] == top,
                "crate 条目不在 %s/ 之下:%s" % (top, member.name),
            )
            if len(path.parts) == 1:
                require(member.isdir(), "crate 根条目不是目录:%s" % member.name)
                continue
            members.append((PurePosixPath(*path.parts[1:]), member.isdir()))
    return members


def check_contents(members, crate_dir: Path) -> int:
    """断言 crate 只含白名单内容,返回文件条目数。"""
    paths = [path for path, _ in members]
    files = [path for path, is_dir in members if not is_dir]
    top_levels = sorted({path.parts[0] for path in paths})

    unexpected = sorted(set(top_levels) - ALLOWED_TOP)
    require(
        not unexpected,
        "crate 顶层出现白名单外的条目 %s;允许的只有 %s"
        % (unexpected, sorted(ALLOWED_TOP)),
    )
    for name, reason in sorted(FORBIDDEN_TOP.items()):
        require(name not in top_levels, "crate 不应包含 %s/(%s)" % (name, reason))
    for path in paths:
        for part in path.parts:
            require(
                part not in FORBIDDEN_COMPONENTS,
                "crate 条目 %s 含禁止的路径分量 %r" % (path, part),
            )
    present = set(paths)
    for entry in REQUIRED_ENTRIES:
        require(PurePosixPath(entry) in present, "crate 缺少 %s" % entry)

    # 许可文件必须是源码目录里那一份(Proprietary / all rights reserved)。
    packaged_license = (crate_dir / "LICENSE").read_bytes()
    source_license = (CRATE_ROOT / "LICENSE").read_bytes()
    require(
        packaged_license == source_license,
        "crate 里的 LICENSE 与 %s/LICENSE 不一致" % CRATE_ROOT,
    )
    return len(files)


def check_metadata(crate_dir: Path, name: str, version: str) -> None:
    """断言打包后的清单仍带发布元数据。"""
    package = package_fields(crate_dir / "Cargo.toml")
    require(
        package.get("name") == name and package.get("version") == version,
        "打包后的清单身份是 %s %s,期望 %s %s"
        % (package.get("name"), package.get("version"), name, version),
    )
    description = package.get("description")
    require(
        isinstance(description, str) and description.strip(),
        "打包后的清单没有 description",
    )
    require(
        package.get("repository") == EXPECTED_REPOSITORY,
        "打包后的 repository 是 %r,期望 %r"
        % (package.get("repository"), EXPECTED_REPOSITORY),
    )
    require(
        package.get("readme") == "README.md",
        "打包后的 readme 是 %r,期望随包分发 README.md" % package.get("readme"),
    )
    require(
        package.get("license_file") == "LICENSE",
        "打包后的 license_file 是 %r,期望随包分发 LICENSE"
        % package.get("license_file"),
    )
    require(
        package.get("license") is None,
        "打包后的清单同时声明了 SPDX license=%r;Proprietary 只能用 license-file"
        % package.get("license"),
    )


def inside_repository(path: Path) -> bool:
    try:
        path.resolve().relative_to(CRATE_ROOT)
    except ValueError:
        return False
    return True


def check_consumer(workdir: Path, crate_dir: Path, name: str, version: str) -> int:
    """在 crate 之外建 consumer,跑真实公开入口,返回模型调用次数。"""
    require(
        not inside_repository(crate_dir),
        "consumer 的 path 依赖落在仓库内(%s),无法证明脱离源码目录可消费" % crate_dir,
    )
    consumer = workdir / "consumer"
    (consumer / "tests").mkdir(parents=True, exist_ok=True)
    (consumer / "src").mkdir(parents=True, exist_ok=True)
    (consumer / "Cargo.toml").write_text(
        CONSUMER_MANIFEST.format(crate=crate_dir.as_posix()), encoding="utf-8"
    )
    (consumer / "src" / "lib.rs").write_text(CONSUMER_LIBRS, encoding="utf-8")
    (consumer / "tests" / "consumer.rs").write_text(CONSUMER_TEST, encoding="utf-8")

    env = dict(os.environ)
    env["CARGO_TARGET_DIR"] = str(workdir / "consumer-target")
    announce("cargo test in the consumer crate (fresh lock file, path dependency only)")
    result = run(
        ["cargo", "test", "--test", "consumer", "--", "--nocapture"],
        consumer,
        env,
        CONSUMER_TIMEOUT_SECONDS,
    )
    require(
        result.returncode == 0,
        "consumer crate 没有通过(exit %s):\n%s\n%s"
        % (result.returncode, result.stdout.strip(), result.stderr.strip()),
    )
    require(
        "1 passed" in result.stdout,
        "consumer 测试没有真正运行:\n%s" % result.stdout.strip(),
    )
    reported = re.search(r"^CONSUMER_MODEL_CALLS=(\d+)$", result.stdout, re.MULTILINE)
    require(reported is not None, "consumer 测试没有报告模型调用次数")
    calls = int(reported.group(1))
    require(calls == 1, "模型应只被调用 1 次(一次完成 + 一次重放),实际 %d 次" % calls)

    # 锁文件必须把 crate 身份绑到解包目录,而不是 registry 或仓库路径。
    locked = None
    for block in (consumer / "Cargo.lock").read_text(encoding="utf-8").split("[[package]]")[1:]:
        fields = dict(re.findall(r'^([A-Za-z0-9_-]+) = "(.*)"$', block, re.MULTILINE))
        if fields.get("name") == name:
            locked = fields
            break
    require(locked is not None, "consumer 的 Cargo.lock 里没有 %s" % name)
    require(
        locked.get("version") == version,
        "consumer 锁到 %s %s,期望 %s" % (name, locked.get("version"), version),
    )
    require(
        "source" not in locked,
        "consumer 的 %s 来自 %s,不是解包后的本地 crate"
        % (name, locked.get("source")),
    )
    return calls


def verify(name: str, version: str, workdir: Path) -> None:
    top = "%s-%s" % (name, version)
    target_dir = workdir / "package-target"
    env = dict(os.environ)
    env["CARGO_TARGET_DIR"] = str(target_dir)

    # `--allow-dirty`:本仓库在正式发布前不提交本轮改动(tag/registry 由发布流程
    # 单独做),而 `cargo package` 默认拒绝带未提交改动的包。`--locked` 仍然保证
    # 依赖与 Cargo.lock 一致,不会为了打包悄悄改锁文件。
    announce("cargo package --locked --allow-dirty (%s)" % CRATE_ROOT)
    packaged = run(["cargo", "package", "--locked", "--allow-dirty"], CRATE_ROOT, env)
    require(
        packaged.returncode == 0,
        "cargo package 失败(exit %s):\n%s"
        % (packaged.returncode, packaged.stderr.strip()),
    )
    warnings = [line for line in packaged.stderr.splitlines() if line.startswith("warning:")]
    dead_code = [
        line
        for line in packaged.stderr.splitlines()
        if "is never used" in line or "is never read" in line or "is never constructed" in line
    ]
    announce(
        "cargo package warnings: %d (dead_code: %s)"
        % (len(warnings), "yes" if dead_code else "no")
    )
    # 既有 warning 原样列出,不按内容过滤:dead_code 与 "example 未入包" 都要看得见。
    for line in warnings:
        print("    %s" % line.strip(), file=sys.stderr)

    crate_file = target_dir / "package" / ("%s.crate" % top)
    require(
        crate_file.is_file(),
        "cargo package 没有产出 %s;实际内容:%s"
        % (crate_file.name, sorted(path.name for path in (target_dir / "package").glob("*"))),
    )
    size = crate_file.stat().st_size
    require(size > 0, "%s 是空文件" % crate_file.name)

    unpacked = workdir / "unpacked"
    members = crate_members(crate_file, top)
    with tarfile.open(str(crate_file), "r:gz") as tar:
        tar.extractall(str(unpacked))
    crate_dir = unpacked / top
    require(crate_dir.is_dir(), "解包后没有 %s/" % top)

    files = check_contents(members, crate_dir)
    announce("crate contents: %d files, all inside the include whitelist" % files)
    check_metadata(crate_dir, name, version)
    announce("packaged manifest keeps description/repository/readme/license-file")
    calls = check_consumer(workdir, crate_dir, name, version)

    print(
        "%s %s: crate %d bytes, %d files, consumer model calls %d"
        % (name, version, size, files, calls)
    )


def main() -> int:
    try:
        require(
            shutil.which("cargo") is not None,
            "PATH 上没有 cargo;本校验需要本地 Rust toolchain",
        )
        manifest = CRATE_ROOT / "Cargo.toml"
        require(manifest.is_file(), "缺少 crate 清单:%s" % manifest)
        source = package_fields(manifest)
        name, version = source["name"], source["version"]

        workdir = Path(tempfile.mkdtemp(prefix="solaris-agent-package-"))
        announce("temporary workdir: %s" % workdir)
        try:
            verify(name, version, workdir)
        finally:
            shutil.rmtree(str(workdir), ignore_errors=True)
    except CheckFailed as failure:
        print("FAILED: %s" % failure, file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
