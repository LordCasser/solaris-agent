"""Timeline records: nodes, branches, points, the current marker, and the index.

A node is one committed step of the session timeline; its parent link carries
the path, so a branch is a head plus the node it forked from. These records are
born fixed: a node never changes, and a frozen branch accepts no revision. The
index is derived from the records alone, so a cold replay rebuilds the same
paths without keeping a second copy of history.
"""

from collections.abc import Mapping

from ..errors import ServiceError

NODE_PREFIX = "node:"
BRANCH_PREFIX = "branch:"
POINT_PREFIX = "point:"
CURRENT_KEY = "current"
POINT_KINDS = (
    "conversation-start",
    "conversation-turn",
)
NODE_KINDS = ("rewind",)
_NODE_FIELDS = {"nodeId", "parent", "seq", "depth"}
_BRANCH_FIELDS = {"branchId", "head", "baseHead", "createdSeq"}
_POINT_FIELDS = {"pointId", "nodeId", "kind"}
_CURRENT_FIELDS = {"branchId", "head"}


def _corrupt() -> ServiceError:
    return ServiceError("corrupt-session", 503)


def _valid_id(value) -> bool:
    return isinstance(value, str) and bool(value)


def _valid_count(value) -> bool:
    return type(value) is int and value >= 1


def new_node(node_id: str, parent: dict | None, seq: int, *, kind: str | None = None) -> dict:
    """One node record born at commit `seq`; its depth follows its parent.

    The root carries no parent and sits at depth 1, so a parent's sequence is
    always smaller than its child's and a chain can never loop.
    """
    if not _valid_count(seq) or (parent is not None and parent["seq"] >= seq):
        raise ServiceError("invalid-change")
    if kind is not None and kind not in NODE_KINDS:
        raise ServiceError("invalid-change")
    depth = 1 if parent is None else parent["depth"] + 1
    out = {
        "nodeId": node_id,
        "parent": None if parent is None else parent["nodeId"],
        "seq": seq,
        "depth": depth,
    }
    if kind is not None:
        out["kind"] = kind
    return out


def new_branch(branch_id: str, head: str, base_head: str,
               created_seq: int) -> dict:
    """One branch record: its head node and the node it forked from."""
    if not _valid_count(created_seq):
        raise ServiceError("invalid-change")
    return {"branchId": branch_id, "head": head, "baseHead": base_head,
            "createdSeq": created_seq}


def with_head(branch: dict, head: str) -> dict:
    """One revision moving a branch head; a frozen branch takes none."""
    if branch.get("frozen"):
        raise ServiceError("invalid-change")
    return {**branch, "head": head}


def freeze(branch: dict) -> dict:
    """One revision making a branch read-only; its nodes stay readable."""
    return {**branch, "frozen": True}


def new_point(point_id: str, node_id: str, kind: str) -> dict:
    """One point record marking a node as a safe fork boundary."""
    if kind not in POINT_KINDS:
        raise ServiceError("invalid-change")
    return {"pointId": point_id, "nodeId": node_id, "kind": kind}


def new_current(branch_id: str, head: str) -> dict:
    """The selected branch marker; writing it is the atomic switch."""
    return {"branchId": branch_id, "head": head}


def _checked_node(key, value) -> dict:
    if not isinstance(value, dict) or set(value) - {"kind"} != _NODE_FIELDS:
        raise _corrupt()
    if not _valid_id(value["nodeId"]) or key != NODE_PREFIX + value["nodeId"]:
        raise _corrupt()
    if not _valid_count(value["seq"]) or not _valid_count(value["depth"]):
        raise _corrupt()
    if value["parent"] is not None and not _valid_id(value["parent"]):
        raise _corrupt()
    if "kind" in value and value["kind"] not in NODE_KINDS:
        raise _corrupt()
    return value


def _checked_branch(key, value) -> dict:
    if not isinstance(value, dict) or set(value) - {"frozen"} != _BRANCH_FIELDS:
        raise _corrupt()
    if (not _valid_id(value["branchId"])
            or key != BRANCH_PREFIX + value["branchId"]):
        raise _corrupt()
    if not _valid_id(value["head"]) or not _valid_id(value["baseHead"]):
        raise _corrupt()
    if not _valid_count(value["createdSeq"]):
        raise _corrupt()
    if "frozen" in value and type(value["frozen"]) is not bool:
        raise _corrupt()
    return value


def _checked_point(key, value) -> dict:
    if not isinstance(value, dict) or set(value) != _POINT_FIELDS:
        raise _corrupt()
    if not _valid_id(value["pointId"]) or key != POINT_PREFIX + value["pointId"]:
        raise _corrupt()
    if not _valid_id(value["nodeId"]) or value["kind"] not in POINT_KINDS:
        raise _corrupt()
    return value


def _checked_current(value) -> dict:
    if not isinstance(value, dict) or set(value) != _CURRENT_FIELDS:
        raise _corrupt()
    if not _valid_id(value["branchId"]) or not _valid_id(value["head"]):
        raise _corrupt()
    return value


def _checked_parent(nodes, node) -> None:
    if node["parent"] is None:
        if node["depth"] != 1:
            raise _corrupt()
        return
    parent = nodes.get(node["parent"])
    if (parent is None or parent["seq"] >= node["seq"]
            or parent["depth"] + 1 != node["depth"]):
        raise _corrupt()


def _checked_base(index, branch) -> None:
    nodes = index["nodes"]
    base = nodes.get(branch["baseHead"])
    head = nodes.get(branch["head"])
    # `head` and `createdSeq` are different dimensions: forking at A3 keeps the
    # head at A3 (seq 3) while the creating commit is later (seq 6), so
    # `createdSeq > head.seq` is legal and necessary. The invariant that does
    # hold is `createdSeq >= base.seq`.
    if base is None or head is None or base["seq"] > branch["createdSeq"]:
        raise _corrupt()
    if branch["baseHead"] not in chain(index, branch["head"]):
        raise _corrupt()


def _checked_relations(index) -> None:
    nodes, branches, points = index["nodes"], index["branches"], index["points"]
    for node in nodes.values():
        _checked_parent(nodes, node)
    for branch in branches.values():
        _checked_base(index, branch)
    for point in points.values():
        if point["nodeId"] not in nodes:
            raise _corrupt()
    current = index["current"]
    branch = branches.get(current["branchId"]) if current is not None else None
    if branch is None or branch.get("frozen") or branch["head"] != current["head"]:
        raise _corrupt()


def checked_timeline(records) -> dict:
    """Validate replayed timeline records and derive the branch index.

    Every node, branch, point and the current marker is checked as written; a
    session with no timeline records predates branching and indexes to no
    branches (`current` stays None) instead of inventing one nobody wrote.
    The index holds the replayed records as they are, so later batches replace
    entries in the journal without changing this reconstruction.
    """
    if not isinstance(records, Mapping):
        raise _corrupt()
    journal = getattr(records, "_journal", None)
    if journal is not None and hasattr(journal, "iter_timeline_items"):
        nodes, branches, points = {}, {}, {}
        current = None
        for key, value in journal.iter_timeline_items():
            if value is None:
                continue
            if key.startswith(NODE_PREFIX):
                node = _checked_node(key, value)
                nodes[node["nodeId"]] = node
            elif key.startswith(BRANCH_PREFIX):
                branch = _checked_branch(key, value)
                branches[branch["branchId"]] = branch
            elif key.startswith(POINT_PREFIX):
                point = _checked_point(key, value)
                points[point["pointId"]] = point
            elif key == CURRENT_KEY:
                current = _checked_current(value)
        index = {"nodes": nodes, "branches": branches, "points": points,
                 "current": current}
        if nodes or branches or points or current is not None:
            _checked_relations(index)
        return index
    nodes, branches, points = {}, {}, {}
    current = None
    for key in records:
        if key.startswith(NODE_PREFIX):
            value = records.get(key)
            if value is None:
                continue
            node = _checked_node(key, value)
            nodes[node["nodeId"]] = node
        elif key.startswith(BRANCH_PREFIX):
            value = records.get(key)
            if value is None:
                continue
            branch = _checked_branch(key, value)
            branches[branch["branchId"]] = branch
        elif key.startswith(POINT_PREFIX):
            value = records.get(key)
            if value is None:
                continue
            point = _checked_point(key, value)
            points[point["pointId"]] = point
        elif key == CURRENT_KEY:
            value = records.get(key)
            if value is None:
                continue
            current = _checked_current(value)
    index = {"nodes": nodes, "branches": branches, "points": points,
             "current": current}
    if nodes or branches or points or current is not None:
        _checked_relations(index)
    return index


def chain(index, head: str) -> tuple:
    """The root-first node chain ending at one head; a dangling link is damage."""
    nodes = index["nodes"]
    path = []
    while head is not None:
        node = nodes.get(head)
        if node is None or len(path) > len(nodes):
            raise _corrupt()
        path.append(head)
        head = node["parent"]
    path.reverse()
    return tuple(path)


def visible(index, branch_id=None, head=None) -> dict | None:
    """Resolve a branch and an optional explicit head to its visible history.

    The result names the root-first node chain and the commits that chain
    covers: `baseSeq` is the path's first commit and `untilSeq` the head's own
    commit. **Those two are a coarse bracket around the path, never the
    membership test**: a record is visible when the commit that wrote it has
    the seq of some node on this chain. Forking at A3 out of A1..A4 and then
    continuing on B gives B's window `[1, 6]`, which would wrongly include A4
    (seq 4) and A5's commit, while the chain's own seq set `{1, 2, 3, 6}`
    excludes it — and excluding it is what the contract requires ("A4 不进入
    B 的模型上下文或业务进度"). So a read path that filters history decides on
    the seq set derived from `nodes`, not on the window.

    A branchless session returns the linear default (`branchId` and `head`
    null, no nodes, no upper bound): every commit is visible, which is what a
    timeline written before branching means. An unknown branch, or a head
    outside that branch's path, returns None so the read layer reports its own
    public error instead of treating it as damage.
    """
    current = index["current"]
    if branch_id is None:
        if current is None:
            return {"branchId": None, "head": None, "nodes": (), "baseSeq": 1,
                    "untilSeq": None}
        branch_id = current["branchId"]
    branch = index["branches"].get(branch_id)
    if branch is None:
        return None
    path = chain(index, branch["head"])
    target = branch["head"] if head is None else head
    if target not in path:
        return None
    nodes = path[:path.index(target) + 1]
    return {"branchId": branch_id, "head": target, "nodes": nodes,
            "baseSeq": index["nodes"][nodes[0]]["seq"],
            "untilSeq": index["nodes"][target]["seq"]}


def is_seq_visible_in_branch(
    tl_idx: dict,
    target_branch_id: str | None,
    visible_node_seqs: set[int] | None,
    seq: int,
) -> bool:
    """Exact timeline-interval + lineage ``cutSeq`` visibility check for node and non-node commits."""
    branches = tl_idx.get("branches") or {}
    nodes = tl_idx.get("nodes") or {}
    if not branches or target_branch_id is None or visible_node_seqs is None:
        return True
    target_branch = branches.get(target_branch_id)
    if target_branch is None:
        return False

    all_node_seqs = {int(n["seq"]) for n in nodes.values()}
    if seq in all_node_seqs:
        return seq in visible_node_seqs

    ordered_branches = sorted(
        branches.values(),
        key=lambda b: (int(b["createdSeq"]), str(b["branchId"])),
    )

    def _write_branch(s: int) -> dict:
        chosen = ordered_branches[0]
        for b in ordered_branches:
            if int(b["createdSeq"]) <= s:
                chosen = b
            else:
                break
        return chosen

    ancestor_cuts: dict[str, int] = {}
    curr = target_branch
    seen: set[str] = {curr["branchId"]}
    while True:
        base_node = nodes.get(curr["baseHead"])
        if base_node is None:
            break
        base_seq = int(base_node["seq"])
        anc = _write_branch(base_seq)
        anc_id = anc["branchId"]
        if anc_id == curr["branchId"] or anc_id in seen:
            break
        ancestor_cuts[anc_id] = base_seq
        seen.add(anc_id)
        curr = anc

    wb = _write_branch(seq)
    wb_id = wb["branchId"]
    if wb_id == target_branch_id:
        return True
    cut = ancestor_cuts.get(wb_id)
    return cut is not None and seq <= cut
