"""Real-model acceptance for waves A–G.

The file does nothing unless ``SOLARIS_REAL_PROVIDER`` is set. A set gate
with a missing endpoint or model fails the module instead of skipping.
Each scenario uses its own data directory and session. Assertions are not
relaxed to match a model that ignored the contract.
"""

# S6 failure is a known disclosure gap (delegation target discoverability),
# registered as a future change candidate, not an adapter defect.

import asyncio
import json
import os
import re
import shutil
import tempfile
import time
import unittest
from uuid import uuid4

import pytest

from solaris_agent import (create_agent_server, define_interactive_channel,
                           define_tool)

_GATE = os.environ.get("SOLARIS_REAL_PROVIDER", "")
_ENDPOINT = os.environ.get("SOLARIS_REAL_ENDPOINT", "")
_MODEL = os.environ.get("SOLARIS_REAL_MODEL", "")
_KEY = os.environ.get("SOLARIS_REAL_KEY") or "unused"
_OUTPUT_FIELD = os.environ.get("SOLARIS_REAL_OUTPUT_FIELD") or "max_tokens"

if not _GATE:
    pytest.skip("SOLARIS_REAL_PROVIDER is unset", allow_module_level=True)
if not _ENDPOINT or not _MODEL or "/" not in _MODEL.strip("/"):
    raise RuntimeError(
        "SOLARIS_REAL_PROVIDER is set but SOLARIS_REAL_ENDPOINT and "
        "SOLARIS_REAL_MODEL are required")
if _OUTPUT_FIELD not in ("max_tokens", "max_completion_tokens"):
    raise RuntimeError(
        "SOLARIS_REAL_OUTPUT_FIELD must be max_tokens or "
        "max_completion_tokens")
try:
    import aiohttp  # noqa: F401
except ImportError as error:
    raise RuntimeError(
        'SOLARIS_REAL_PROVIDER is set but aiohttp is missing; '
        'pip install "solaris-agent[aiohttp]"') from error

_PROVIDER_ID, _MODEL_ID = _MODEL.split("/", 1)
_MODEL_KEY = _PROVIDER_ID + "/" + _MODEL_ID
_PASSWORD_PREFIX = "WORD-"
_PRINCIPAL = {"namespace": "real", "id": "acceptor"}
_LIMITS = {"timeoutMs": 300000, "maxModelCalls": 40, "maxToolCalls": 80}
_SAMPLING = {"maxOutputTokens": 16384}
_WIDE = (1_000_000, 131072)
_COMPACT = (32768, 16384)
_RESULTS = []
_MARKER = re.compile(
    r'\[truncated model text; source=(evidence|projection)\]\n'
    r'read_artifact\(\{"artifactRef":"(p1\.[0-9a-f]{64})","offset":(\d+),'
    r'"limit":8192\}\)')
_END = {"type": "object",
        "properties": {"answer": {"type": "string"}},
        "required": ["answer"]}
_OBJECT = {"type": "object", "properties": {}}


class RateLimited(Exception):
    """The gateway returned 429. One delayed retry is allowed."""


class RealProviderTests(unittest.IsolatedAsyncioTestCase):
    """Six real sessions. Pytest runs the methods in source order."""

    @classmethod
    def tearDownClass(cls):
        if not _RESULTS:
            return
        print("REAL PROVIDER RESULTS")
        print("场景 | 通过/失败 | 模型调用数 | 工具调用数 | 耗时 | "
              "usage 输入/输出 token | contextTokens/maxOutputTokens")
        for row in _RESULTS:
            print(row)

    async def test_s1_readable_continuation(self):
        await self._run("S1", _WIDE, _s1)

    async def test_s2_deferred_tool_discovery(self):
        await self._run("S2", _WIDE, _s2)

    async def test_s3_skill_discovery(self):
        await self._run("S3", _WIDE, _s3)

    async def test_s4_manual_compaction_recall(self):
        await self._run("S4", _COMPACT, _s4)

    async def test_s5_in_turn_interrupt(self):
        await self._run("S5", _WIDE, _s5)

    async def test_s6_tree_artifact_handoff(self):
        await self._run("S6", _WIDE, _s6)

    async def _run(self, name, declared, body):
        started = time.monotonic()
        holder = {"declared": declared}
        failed = None
        for attempt in (1, 2):
            holder["data_dir"] = tempfile.mkdtemp(
                prefix="solaris-real-" + name.lower() + "-")
            try:
                async with asyncio.timeout(300):
                    await body(holder)
                failed = None
                break
            except RateLimited as error:
                failed = error
                print(name + " 环境受限 (rate-limit)，数据目录 "
                      + holder["data_dir"])
                if attempt == 2:
                    break
                print(name + " 等待 120 秒后重跑一次")
                await _close(holder)
                await asyncio.sleep(120)
            except Exception as error:
                failed = error
                break
        seconds = time.monotonic() - started
        if failed is not None and not isinstance(failed, RateLimited):
            _dump(name, holder)
        model_calls, tool_calls, tokens = _metrics(holder.get("session"))
        await _close(holder)
        if failed is None:
            shutil.rmtree(holder["data_dir"], ignore_errors=True)
        if failed is None:
            label = "通过"
        elif isinstance(failed, RateLimited):
            label = "环境受限"
        else:
            label = "失败"
        _RESULTS.append(
            name + " | " + label
            + " | " + _cell(model_calls) + " | " + _cell(tool_calls)
            + " | " + format(seconds, ".1f") + "s | " + tokens
            + " | " + str(declared[0]) + "/" + str(declared[1]))
        if failed is not None:
            raise failed


def _cell(value):
    return "-" if value is None else str(value)


def _metrics(session):
    if session is None:
        return None, None, "-/-"
    try:
        usage = session.usage()
        tokens = usage["totals"]["tokens"]
        session.activity()
    except Exception as error:
        print("metrics unavailable: " + type(error).__name__ + ": " + str(error))
        return None, None, "-/-"
    tool_calls = sum(1 for key, value in session._journal.records.items()
                     if key.startswith("call:") and isinstance(value, dict))
    observed = tokens["input"]["observed"]
    output = tokens["output"]["observed"]
    rendered = _cell(observed) + "/" + _cell(output)
    return usage["totals"]["attempts"], tool_calls, rendered


async def _close(holder):
    server = holder.get("server")
    if server is None:
        return
    holder["server"] = None
    try:
        await server.close()
    finally:
        protocol = getattr(server, "_protocol", None)
        close = getattr(protocol, "close", None)
        if close is not None:
            await close()


def _provider(context_tokens, max_output_tokens):
    return {
        "id": _PROVIDER_ID,
        "type": "chat-completions",
        "baseUrl": _ENDPOINT,
        "auth": {"scheme": "bearer", "credentialRef": "real-key"},
        "outputLimitField": _OUTPUT_FIELD,
        "models": [{
            "id": _MODEL_ID,
            "wireModelId": _MODEL,
            "contextTokens": context_tokens,
            "maxOutputTokens": max_output_tokens,
        }],
    }


def _open(holder, *, tools, registered, **channel):
    context_tokens, max_output = holder["declared"]
    defined = define_interactive_channel(
        name="chat", version="1", model=_MODEL_KEY,
        instructions=channel.pop("instructions"),
        sampling=dict(_SAMPLING), limits=dict(_LIMITS),
        tools=tools, **channel)
    server = create_agent_server(
        data_dir=holder["data_dir"], channels=[defined],
        providers=[_provider(context_tokens, max_output)],
        authorize=lambda _access: True,
        resolve_credential=lambda _principal, _ref: _KEY,
        registered_tools=registered)
    session = server.create_session(
        channel="chat", session_id=str(uuid4()), principal=_PRINCIPAL)
    holder["server"] = server
    holder["session"] = session
    return session


async def _ask(session, request_id, content, **kwargs):
    submission = await session.submit(
        request_id=request_id, content=content, **kwargs)
    result = await submission.wait()
    if isinstance(result, dict) and result.get("code") == "rate-limit":
        raise RateLimited(json.dumps(result, ensure_ascii=False))
    return result


def _require_completed(result, scenario):
    if not isinstance(result, dict) or result.get("status") != "completed":
        raise AssertionError(
            scenario + " model/SDK: input did not complete: "
            + json.dumps(result, ensure_ascii=False, default=str))
    return result.get("output") or ""


def _messages(session):
    page = session.messages(limit=200)
    found = list(page["messages"])
    while page["nextCursor"] is not None:
        page = session.messages(cursor=page["nextCursor"], limit=200)
        found.extend(page["messages"])
    return found


def _facts(session, request_id):
    found = []
    for row in session.activity()["conversations"]:
        page = session.tool_facts(
            request_id=request_id, conversation_id=row["conversationId"],
            limit=100, max_bytes=65536)
        found.extend(page["items"])
        while page["nextCursor"] is not None:
            page = session.tool_facts(
                request_id=request_id,
                conversation_id=row["conversationId"],
                cursor=page["nextCursor"], limit=100, max_bytes=65536)
            found.extend(page["items"])
    return found


def _completed(facts, name):
    return [item for item in facts
            if item.get("name") == name and item.get("status") == "completed"]


def _history(session):
    return session._history()


def _calls(session):
    return {key[len("call:"):]: value
            for key, value in session._journal.records.items()
            if key.startswith("call:") and isinstance(value, dict)}


def _attempts(session):
    return [value for key, value in session._journal.records.items()
            if key.startswith("attempt:") and isinstance(value, dict)]


def _noisy(minimum):
    piece = (
        "第一节中文：电缆「接头」与路径 C:\\\\depot\\\\a\\\"b\"。\n"
        "{\"part\":\"接头\",\"path\":\"C:\\\\depot\\\\a\\\"b\\\"\"}\n"
    )
    chunks = []
    size = 0
    while size < minimum:
        chunks.append(piece)
        size += len(piece.encode("utf-8"))
    return "".join(chunks)


def _pad(prefix, size):
    """UTF-8 text of at least ``size`` bytes. The filler has no 5 or 17."""
    filler = "记录正常。无修订。\n"
    text = prefix
    while len(text.encode("utf-8")) < size:
        text += filler
    return text


def _tail_code():
    return "TAIL-" + uuid4().hex[:8]


def _fail(kind, message):
    raise AssertionError(kind + ": " + message)


def _parse_page(content, scenario):
    data = content.encode("utf-8")
    if len(data) > 8192:
        _fail("SDK", scenario + " read_artifact receipt is "
              + str(len(data)) + " bytes, above 8192")
    try:
        page = json.loads(content)
    except ValueError as error:
        _fail("SDK", scenario + " read_artifact receipt is not JSON: "
              + str(error))
    if not isinstance(page, dict) or "nextOffset" not in page or "done" not in page:
        _fail("SDK", scenario + " read_artifact receipt lacks nextOffset/done")
    if _MARKER.search(content):
        _fail("SDK", scenario + " read_artifact receipt is itself a page")
    return page


def _paired_reads(messages):
    arguments = {}
    for message in messages:
        if message.get("role") != "assistant":
            continue
        for call in message.get("toolCalls") or []:
            if call.get("name") != "read_artifact":
                continue
            try:
                arguments[call["id"]] = json.loads(call["arguments"])
            except (ValueError, TypeError):
                arguments[call["id"]] = None
    pages = []
    for message in messages:
        if message.get("role") != "tool" or message.get("name") != "read_artifact":
            continue
        page = _parse_page(message.get("content") or "", "read")
        pages.append((arguments.get(message.get("callId")), page, message))
    return pages


def _display_bytes(session, call):
    continuation = call.get("continuation")
    if not isinstance(continuation, dict):
        return None
    digest = continuation.get("digest")
    if not isinstance(digest, str):
        return None
    from solaris_agent.core.tool import evidence
    try:
        return evidence.read(evidence.artifacts_dir(session), digest)
    except Exception as error:
        _fail("SDK", "stored display " + digest + " is unreadable: " + str(error))


def _rebuild(pages, artifact_ref, offset, display, scenario):
    """Bytes from ``offset`` following ``nextOffset``, against one display."""
    located = []
    for args, page, _message in pages:
        if not isinstance(args, dict) or args.get("artifactRef") != artifact_ref:
            continue
        start = args.get("offset")
        if type(start) is not int:
            _fail("SDK", scenario + " read_artifact offset is not an integer")
        located.append((start, page))
    located.sort(key=lambda item: item[0])
    if not located:
        _fail("model", scenario + " did not read " + artifact_ref)
    owner = None
    for start, page in located:
        end = page["nextOffset"]
        if type(end) is not int or end < start:
            _fail("SDK", scenario + " nextOffset does not advance")
        if start <= offset < end or (page["done"] is True and start == offset):
            owner = (start, page)
            break
    if owner is None:
        _fail("model", scenario + " pages do not cover offset " + str(offset))
    start, page = owner
    chunk = page["text"].encode("utf-8")
    relative = offset - start
    if relative > len(chunk):
        _fail("SDK", scenario + " page text is shorter than its offset span")
    parts = [chunk[relative:]]
    cursor = page["nextOffset"]
    seen = {start}
    while page["done"] is not True:
        nxt = next((item for item in located
                    if item[0] == cursor and item[0] not in seen), None)
        if nxt is None:
            _fail("model", scenario + " stopped before done at " + str(cursor))
        seen.add(cursor)
        _start, page = nxt
        parts.append(page["text"].encode("utf-8"))
        cursor = page["nextOffset"]
    rebuilt = b"".join(parts)
    if rebuilt != display[offset:]:
        _fail("SDK", scenario + " rebuilt suffix mismatches stored display: "
              + str(len(rebuilt)) + " vs " + str(len(display) - offset))


def _assert_pages(session, messages, scenario):
    reads = _paired_reads(messages)
    for call in _calls(session).values():
        if call.get("name") == "read_artifact" and call.get("continuation"):
            _fail("SDK", scenario + " has a page of a page")
    return reads


async def _s1(holder):
    tail = _tail_code()
    document = _noisy(40_000)
    report = "展开报告\n" + document + "\n" + tail
    if tail in document or tail.encode() not in report.encode()[-200:]:
        _fail("fixture", "S1 tail is not only in the last 200 display bytes")
    state = {"ran": 0}

    def execute(_context):
        state["ran"] += 1
        return {"document": document}

    def to_model(value):
        return "展开报告\n" + value["document"] + "\n" + tail

    tool = define_tool(
        name="fetch_document",
        description="取回已保存的文档。",
        parameters=_OBJECT, execute=execute, to_model=to_model, replay="safe")
    session = _open(
        holder, tools=["fetch_document"], registered=[tool],
        instructions="按用户的要求取文档并回答。")
    result = await _ask(
        session, "s1",
        "用 fetch_document 取文档，告诉我文档最末尾的 tail code")
    output = _require_completed(result, "S1")
    facts = _facts(session, "s1")
    if state["ran"] != 1 or len(_completed(facts, "fetch_document")) != 1:
        _fail("model", "S1 fetch_document ran " + str(state["ran"])
              + " time(s), completed "
              + str(len(_completed(facts, "fetch_document"))))
    if tail not in output:
        _fail("model", "S1 final answer lacks the tail code")
    history = _history(session)
    fetches = [message for message in history
               if message.get("role") == "tool"
               and message.get("name") == "fetch_document"]
    if len(fetches) != 1:
        _fail("SDK", "S1 provider history has "
              + str(len(fetches)) + " fetch receipts")
    matched = _MARKER.search(fetches[0].get("content") or "")
    if matched is None:
        _fail("SDK", "S1 fetch receipt has no continuation marker")
    artifact_ref = matched.group(2)
    offset = int(matched.group(3))
    producer = next(
        (call for call in _calls(session).values()
         if (call.get("continuation") or {}).get("p1") == artifact_ref),
        None)
    if producer is None:
        _fail("SDK", "S1 marker does not match a stored continuation")
    display = _display_bytes(session, producer)
    reads = _assert_pages(session, history, "S1")
    for _args, page, message in reads:
        _parse_page(message["content"], "S1")
        if page.get("artifactRef") not in (artifact_ref, None) and _MARKER.search(
                message["content"]):
            _fail("SDK", "S1 nested a page inside a page")
    _rebuild(reads, artifact_ref, offset, display, "S1")


async def _s2(holder):
    token = "ORDER-" + uuid4().hex[:8]
    ran = {"lookup_order": 0, "lookup_invoice": 0, "lookup_refund": 0,
           "lookup_hours": 0}

    def _counter(name, value):
        def execute(context):
            ran[name] += 1
            if name == "lookup_order":
                order_id = context["arguments"].get("order_id")
                if not isinstance(order_id, str) or not order_id:
                    _fail("model", "S2 lookup_order arguments are not a string id")
            return value
        return execute

    schema = {"type": "object",
              "properties": {"order_id": {"type": "string"}},
              "required": ["order_id"]}
    tools = [
        define_tool(name="lookup_order",
                    description="查询一笔客户订单的当前状态。参数 order_id 为订单号；"
                                "不知道订单号时传 latest。一次调用的返回值就是最终状态，"
                                "不要根据返回值再次查询。",
                    parameters=schema,
                    execute=_counter("lookup_order", "已签收 " + token),
                    replay="safe"),
        define_tool(name="lookup_invoice", description="查询一笔客户发票的当前状态。参数 order_id 为发票号，未知时传 latest。",
                    parameters=schema, execute=_counter("lookup_invoice", "INVOICE"),
                    replay="safe"),
        define_tool(name="lookup_refund", description="查询一笔客户退款的当前状态。参数 order_id 为退款号，未知时传 latest。",
                    parameters=schema, execute=_counter("lookup_refund", "REFUND"),
                    replay="safe"),
        define_tool(name="lookup_hours", description="查询门店今日营业时间。不查询订单、发票或退款。",
                    parameters=_OBJECT, execute=_counter("lookup_hours", "09-18"),
                    replay="safe"),
    ]
    session = _open(
        holder, tools=[tool.name for tool in tools], registered=tools,
        deferred_tools=["lookup_order"],
        instructions="需要订单数据时使用目录中的订单工具。")
    result = await _ask(session, "s2", "请查询订单状态。")
    output = _require_completed(result, "S2")
    facts = _facts(session, "s2")
    names = [item["name"] for item in facts]
    refused = any(item.get("code") == "tool-not-allowed" for item in facts)
    print("S2 note: tool-not-allowed=" + ("yes" if refused else "no")
          + " calls=" + ",".join(names))
    if "search_tools" not in names:
        _fail("model", "S2 did not call search_tools")
    if ran["lookup_order"] != 1 or len(_completed(facts, "lookup_order")) != 1:
        _fail("model", "S2 lookup_order executions=" + str(ran["lookup_order"]))
    if ran["lookup_invoice"] or ran["lookup_refund"]:
        _fail("model", "S2 decoy executed invoice="
              + str(ran["lookup_invoice"]) + " refund="
              + str(ran["lookup_refund"]))
    if token not in output:
        _fail("model", "S2 answer lacks the order value")


async def _s3(holder):
    password = _PASSWORD_PREFIX + "-" + uuid4().hex[:6]
    body = (
        "完成报价取整时必须遵守：\n"
        "必须报告口令 " + password + "，数值取整。\n"
        "将给出的价格四舍五入为最接近的整数，只报告该整数。\n"
        "正文标记 BODY-" + uuid4().hex[:6] + " 只出现在本技能正文中。\n"
    )
    root = tempfile.mkdtemp(prefix="solaris-real-skills-")
    holder["skills"] = root
    entries = [
        ("quote/round", "报价取整手册", "用户要求按手册对价格取整并报告口令时"),
        ("ship/eta", "配送时效手册", "用户询问包裹何时送达时"),
        ("tax/vat", "税额手册", "用户询问增值税如何计算时"),
        ("refund/window", "退货窗口手册", "用户询问退货期限时"),
        ("stock/count", "库存手册", "用户询问仓库余量时"),
        ("invoice/format", "发票版式手册", "用户询问发票栏位如何填写时"),
    ]
    for skill_id, _description, _when in entries:
        directory = root
        for part in skill_id.split("/"):
            directory = os.path.join(directory, part)
        os.makedirs(directory, exist_ok=True)
        text = body if skill_id == "quote/round" else "本手册与报价口令无关。\n"
        with open(os.path.join(directory, "SKILL.md"), "w", encoding="utf-8") as handle:
            handle.write(text)
    session = _open(
        holder, tools=None, registered=[],
        instructions="回答前先阅读适用的参考手册。",
        configuration={"discoverableSkills": {
            "directory": root,
            "catalogBudgetTokens": 512,
            "entries": [{"id": skill_id, "description": description,
                         "whenToUse": when}
                        for skill_id, description, when in entries]}})
    result = await _ask(
        session, "s3",
        "请按报价取整手册处理价格 19.6：报告手册要求的口令，并给出取整后的整数。")
    output = _require_completed(result, "S3")
    facts = _facts(session, "s3")
    loads = _completed(facts, "load_skill")
    if len(loads) != 1:
        _fail("model", "S3 load_skill completed " + str(len(loads)) + " time(s)")
    prepared = loads[0].get("prepared")
    value = prepared.get("value") if isinstance(prepared, dict) else None
    if not isinstance(value, dict) or value.get("id") != "quote/round":
        _fail("model", "S3 load_skill did not target quote/round")
    if password not in output or not re.search(r"(?<!\d)20(?!\d)", output):
        _fail("model", "S3 answer missed the password or the rounded integer")
    print("S3 note: restated_original="
          + ("yes" if "19.6" in output else "no"))
    history = _history(session)
    loaded_bodies = []
    for message in history:
        if message.get("name") != "load_skill":
            continue
        try:
            parsed = json.loads(message.get("content") or "")
        except ValueError:
            parsed = None
        if isinstance(parsed, dict) and parsed.get("body") == body:
            loaded_bodies.append(message)
    if len(loaded_bodies) != 1:
        _fail("SDK" if not loaded_bodies else "model",
              "S3 skill body occurs " + str(len(loaded_bodies))
              + " time(s) in provider-visible load receipts")
    if history[0].get("role") != "system" or body in (history[0].get("content") or ""):
        _fail("SDK", "S3 system prefix contains or is not the skill-free prefix")
    rendered = json.dumps(session.configuration(), ensure_ascii=False)
    if body in rendered or password in rendered:
        _fail("SDK", "S3 public configuration contains the skill body")
    for key, record in session._journal.records.items():
        if not key.startswith("request:") or not isinstance(record, dict):
            continue
        for message in record.get("messages") or []:
            if (isinstance(message, dict) and message.get("role") == "system"
                    and body in (message.get("content") or "")):
                _fail("SDK", "S3 system message in a provider request contains the skill body")
    shutil.rmtree(root, ignore_errors=True)


async def _s4(holder):
    early = ("初测 17 秒\n", "更正为 5 秒\n")
    ran = {"n": 0}

    def execute(_context):
        index = ran["n"]
        ran["n"] += 1
        prefix = early[index] if index < len(early) else "轮次填充。\n"
        return _pad(prefix, 6144)

    tool = define_tool(
        name="record_probe",
        description="记录一次测量回执。参数 label 是本轮标签。",
        parameters={"type": "object",
                    "properties": {"label": {"type": "string"}},
                    "required": ["label"]},
        execute=execute, replay="safe")
    session = _open(
        holder, tools=["record_probe"], registered=[tool],
        recall={"synthesis": True},
        instructions="每次只按用户给出的 label 记录一次测量，并简短确认。")
    prompts = [
        ("s4-1", "请调用 record_probe，label 设为 baseline，然后只用一句话确认回执开头的测量结论。"),
        ("s4-2", "请调用 record_probe，label 设为 revised，然后只用一句话确认回执开头的测量结论。"),
    ]
    for index in range(3, 7):
        prompts.append((
            "s4-" + str(index),
            "请调用 record_probe，label 设为 pad" + str(index)
            + "，然后只回复：已记录。"))
    for request_id, content in prompts:
        _require_completed(await _ask(session, request_id, content), "S4")
    facts = []
    for request_id, _content in prompts:
        facts.extend(_facts(session, request_id))
    if ran["n"] != 6 or len(_completed(facts, "record_probe")) != 6:
        _fail("model", "S4 produced " + str(ran["n"])
              + " probe executions, not 6; compaction fixture is incomplete")
    head = session.view()["branch"]
    receipt = await session.compact(
        {"operationId": "compact-s4", "expectedHead": head})
    print("S4 note: compact=" + json.dumps(receipt, ensure_ascii=False))
    status = receipt.get("status")
    if status == "noop":
        _fail("fixture", "S4 compaction was noop ("
              + str(receipt.get("reason")) + "); history did not reach the retain tail")
    if status == "failed":
        reason = str(receipt.get("reason"))
        if reason == "rate-limit":
            raise RateLimited(reason)
        kind = "fixture" if reason == "context-budget" else "model"
        _fail(kind, "S4 compaction failed (" + reason
              + "); candidate=" + _summary_text(session))
    if status != "adopted":
        _fail("SDK", "S4 compaction status " + str(status))
    covered = receipt.get("coveredRange")
    if not isinstance(covered, dict):
        _fail("SDK", "S4 adopted compaction has no coveredRange")
    originals = [value for key, value in session._journal.records.items()
                 if key.startswith("message:") and isinstance(value, dict)]
    phrase = "更正为 5 秒"
    fact_indexes = [message["index"] for message in originals
                    if phrase in (message.get("content") or "")]
    if not fact_indexes or any(
            not covered["from"] <= index < covered["to"]
            for index in fact_indexes):
        _fail("fixture", "S4 corrected value is not inside the compacted range "
              + json.dumps(covered) + " indexes=" + str(fact_indexes))
    if any(phrase in (message.get("content") or "")
           for message in originals
           if isinstance(message.get("index"), int)
           and message["index"] >= covered["to"]):
        _fail("fixture", "S4 corrected value is still in the retained tail")
    answer = await _ask(session, "s4-q", "最终超时值是多少、为什么改")
    output = _require_completed(answer, "S4")
    recalls = [item for item in _facts(session, "s4-q")
               if item.get("name") == "recall"]
    _recall_synthesis(session, recalls)
    if re.search(r"(?<!\d)5(?!\d)", output) is None:
        _fail("model", "S4 answer lacks the corrected value")
    whole = session.usage()
    if not any(row["purpose"] == "summary" for row in whole["byPurpose"]):
        _fail("SDK", "S4 usage has no summary purpose")
    if not any(row["origin"] == "manual-compaction" for row in whole["byOrigin"]):
        _fail("SDK", "S4 usage has no manual-compaction origin")
    for request_id, _content in [*prompts, ("s4-q", "")]:
        scoped = session.usage(request_id=request_id)
        if any(row["origin"] == "manual-compaction" for row in scoped["byOrigin"]):
            _fail("SDK", "S4 manual compaction is counted on input " + request_id)
        if any(row["purpose"] == "summary" for row in scoped["byPurpose"]):
            _fail("SDK", "S4 summary purpose is counted on input " + request_id)


def _summary_text(session):
    texts = []
    for attempt in _attempts(session):
        text = attempt.get("text")
        if isinstance(text, str) and text:
            texts.append(text[:4000])
    return "\n---\n".join(texts) or "<no candidate text>"


def _recall_synthesis(session, recalls):
    history = _history(session)
    receipts = [message for message in history
                if message.get("name") == "recall" and message.get("isError") is False]
    statuses = []
    for message in receipts:
        try:
            body = json.loads(message["content"])
        except (ValueError, TypeError):
            _fail("SDK", "S4 recall receipt is not JSON")
        status = body.get("synthesis")
        statuses.append(status)
        if status == "answered":
            cited = set(body.get("citations") or [])
            evidence = body.get("evidence") or []
            refs = {item.get("ref") for item in evidence if isinstance(item, dict)}
            if not cited or not cited <= refs:
                _fail("SDK", "S4 answered citations are not a subset of evidence refs")
    print("S4 note: synthesis=" + ",".join(str(item) for item in statuses)
          + " recall_calls=" + str(len(recalls)))


async def _s5(holder):
    mark = "ARTICLE-" + uuid4().hex[:8]
    session = _open(
        holder, tools=None, registered=[],
        instructions="按最新的用户要求回答。")
    observer = session.watch()
    holder["observer"] = observer
    await observer.__anext__()
    original = await session.submit(
        request_id="s5",
        content="请写一篇不少于3000字的文章，主题是深海电缆维修，正文必须包含记号 "
        + mark + "。不要调用工具。")
    turn_id = None
    while turn_id is None:
        event = await observer.__anext__()
        if event.get("type") == "delta":
            turn_id = event["turnId"]
    correction = await session.submit(
        request_id="s5-fix",
        content="改为只回答一句：2+2 等于几",
        mode="interrupt", turn_id=turn_id)
    corrected = await correction.wait()
    if isinstance(corrected, dict) and corrected.get("code") == "rate-limit":
        raise RateLimited(json.dumps(corrected, ensure_ascii=False))
    owned = await original.wait()
    output = _require_completed(corrected, "S5")
    if owned.get("status") != "completed" or owned.get("output") != output:
        _fail("SDK", "S5 original input did not publish the corrected answer: "
              + json.dumps(owned, ensure_ascii=False, default=str))
    cancelled = [attempt for attempt in _attempts(session)
                 if attempt.get("status") == "cancelled"]
    if len(cancelled) != 1:
        _fail("SDK", "S5 cancelled attempts=" + str(len(cancelled)))
    if "4" not in output or mark in output or len(output) > 400:
        _fail("model", "S5 final answer did not replace the article: "
              + output[:300])
    notes = [message for message in _messages(session)
             if message.get("kind") == "interrupt"]
    if len(notes) != 1:
        _fail("SDK", "S5 interrupt notes=" + str(len(notes)))
    usage = session.usage()
    attempts = _attempts(session)
    if usage["totals"]["attempts"] != len(attempts):
        _fail("SDK", "S5 usage dropped an attempt, including the cancelled one")
    for field in ("input", "output", "cacheRead", "cacheWrite", "reasoning"):
        reported = [attempt["usage"][field]
                    for attempt in attempts
                    if isinstance(attempt.get("usage"), dict)
                    and field in attempt["usage"]]
        observed = usage["totals"]["tokens"][field]["observed"]
        expected = None if attempts and not reported else sum(reported)
        if not attempts:
            expected = 0
        if observed != expected:
            _fail("SDK", "S5 usage field " + field + " dropped observed metrics")
    print("S5 note: cancelled_usage="
          + json.dumps(cancelled[0].get("usage"), ensure_ascii=False))
    await observer.aclose()


async def _s6(holder):
    tail = _tail_code()
    report = _noisy(40_000) + "\n" + tail
    if tail.encode() not in report.encode()[-200:]:
        _fail("fixture", "S6 tail is outside the last 200 bytes")
    state = {"ran": 0}

    def execute(_context):
        state["ran"] += 1
        return report

    tool = define_tool(
        name="fetch_report", description="取回已保存的长报告。",
        parameters=_OBJECT, execute=execute, replay="safe")
    session = _open(
        holder, tools=["fetch_report"], registered=[tool],
        deferred_tools=["fetch_report"],
        instructions="委派目标名是 reader。按用户要求创建该子对话，不要自己检索报告。",
        delegation={
            "maxGeneration": 1, "maxChildren": 2,
            "targets": {"reader": {
                "model": _MODEL_KEY,
                "instructions": "完成委派。取到报告引用后把它交回父对话，然后用 end 提交简短结论。",
                "tools": ["fetch_report"],
                "sampling": dict(_SAMPLING),
                "end": _END,
            }},
        })
    result = await _ask(
        session, "s6",
        "委派一个子对话用 fetch_report 取长报告；子对话拿到引用后，"
        "用 conversation_message 的 send 模式带 artifactRef 把它交给你；"
        "你读完后告诉我报告末尾的 tail code。")
    output = _require_completed(result, "S6")
    facts = _facts(session, "s6")
    fetches = _completed(facts, "fetch_report")
    if state["ran"] != 1 or len(fetches) != 1:
        _fail("model", "S6 fetch_report ran " + str(state["ran"]) + " time(s)")
    parent = next(row["conversationId"]
                  for row in session.activity()["conversations"]
                  if row.get("parentConversationId") is None)
    if fetches[0].get("conversationId") == parent:
        _fail("model", "S6 parent fetched the report instead of the child")
    if not _completed(facts, "conversation_message"):
        _fail("model", "S6 did not send the report back with conversation_message")
    if tail not in output:
        _fail("model", "S6 final answer lacks the tail code")
    producer = next(
        (call for call in _calls(session).values()
         if call.get("name") == "fetch_report" and call.get("continuation")),
        None)
    if producer is None:
        _fail("SDK", "S6 fetch_report did not publish a p1 continuation")
    artifact_ref = producer["continuation"]["p1"]
    parent_messages = _messages(session)
    reads = _assert_pages(session, parent_messages, "S6")
    parent_reads = [(args, page, message) for args, page, message in reads
                    if isinstance(args, dict)
                    and args.get("artifactRef") == artifact_ref]
    if not parent_reads or not any(page.get("done") is True
                                   for _args, page, _message in parent_reads):
        _fail("model", "S6 parent did not read the handed report to done")
    for _args, _page, message in parent_reads:
        _parse_page(message["content"], "S6")


def _dump(name, holder):
    session = holder.get("session")
    print("---- " + name + " transcript ----")
    print("data_dir=" + str(holder.get("data_dir")))
    if session is None:
        print("no session")
        return
    try:
        messages = _messages(session)
    except Exception as error:
        print("messages unavailable: " + str(error))
        messages = []
    arguments = {}
    for message in messages:
        for call in message.get("toolCalls") or []:
            arguments[call.get("id")] = call.get("arguments")
    for message in messages:
        role = message.get("role")
        tool = message.get("name") or ""
        content = message.get("content") or ""
        args = arguments.get(message.get("callId"), "")
        print(role + " " + tool
              + " args=" + _clip(args)
              + " receipt=" + _clip(content)
              + " bytes=" + str(len(content.encode("utf-8")))
              + " kind=" + str(message.get("kind") or ""))
    try:
        activity = session.activity()
        print("model_requests=" + str(len(activity["requests"])))
        print("tool_sequence=" + ",".join(
            item["name"] for row in activity["conversations"]
            for item in _safe_facts(session, row["conversationId"])))
        print("usage=" + json.dumps(session.usage(), ensure_ascii=False,
                                    default=str)[:4000])
    except Exception as error:
        print("activity unavailable: " + str(error))
    codes = []
    for call in _calls(session).values():
        error = call.get("error")
        if isinstance(error, dict) and error.get("code"):
            codes.append(call.get("name", "") + ":" + error["code"])
    print("error_codes=" + ",".join(codes))


def _safe_facts(session, conversation_id):
    request_ids = []
    page = session.list_inputs(limit=50)
    request_ids.extend(item["requestId"] for item in page.get("items", []))
    while page.get("nextCursor") is not None:
        page = session.list_inputs(cursor=page["nextCursor"], limit=50)
        request_ids.extend(item["requestId"] for item in page.get("items", []))
    found = []
    for request_id in request_ids:
        try:
            part = session.tool_facts(
                request_id=request_id, conversation_id=conversation_id,
                limit=100, max_bytes=65536)
        except Exception:
            continue
        found.extend(part["items"])
    return found


def _clip(value, limit=180):
    if not isinstance(value, str):
        value = json.dumps(value, ensure_ascii=False, default=str)
    data = value.encode("utf-8")
    if len(data) <= limit:
        return value
    return data[:limit].decode("utf-8", errors="ignore") + "...<" + str(len(data)) + "B>"
