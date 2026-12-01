"""转送决议：按已发布的转送规则与接收端状态，为投递受理确定可执行的去向。

规则簿（route 模块）里状态为「已确认」的规则按生效版本与匹配顺序生效；
接收端（endpoint 模块）状态为「已撤回」的地址不可执行，
状态为「已确认」且被规则引用、标记为后备或与原目的端同族的地址可作为后备端。
决议一旦受理即持久化，之后规则切换或端点撤回都不改写已受理的决议。
"""
from __future__ import annotations

import re
from typing import Any

from app.store import store

_DIGITS = re.compile(r"\d+")
_NAME = re.compile(r"^(.*?)(\d+)$")
_BACKUP_MARKERS = ("后备", "备用", "候选", "backup", "fallback", "standby")


def _version_key(value: Any) -> tuple[int, str]:
    """生效版本按数字部分排序，V2 新于 V1，无法解析时退化为文本比较。"""
    text = str(value or "").strip()
    digits = _DIGITS.findall(text)
    return (int(digits[-1]) if digits else 0, text)


def _order_key(value: Any) -> tuple[int, str]:
    text = str(value or "").strip()
    try:
        return (int(text), text)
    except ValueError:
        return (0, text)


def _text(row: dict[str, Any], field: str) -> str:
    return str(row.get(field) or "").strip()


def _endpoint_row(name: str) -> dict[str, Any] | None:
    target = str(name or "").strip().casefold()
    if not target:
        return None
    for row in store.rows("endpoint"):
        for field in ("接收地址", "登记编号", "来源名称"):
            if str(row.get(field) or "").strip().casefold() == target:
                return row
    return None


def _endpoint_name(row: dict[str, Any]) -> str:
    return _text(row, "接收地址") or _text(row, "登记编号") or _text(row, "来源名称")


def _withdrawn(name: str) -> bool:
    row = _endpoint_row(name)
    return bool(row) and row.get("status") == "已撤回"


def _prefix(name: str) -> str:
    match = _NAME.match(str(name or "").strip())
    return match.group(1) if match else ""


def _marked_backup(row: dict[str, Any]) -> bool:
    blob = " ".join(
        str(row.get(field) or "") for field in ("附注", "生效版本", "来源名称")
    ).casefold()
    return any(marker in blob for marker in _BACKUP_MARKERS)


def _published_routes(category: str | None) -> list[dict[str, Any]]:
    rows = [row for row in store.rows("route") if row.get("status") == "已确认"]
    if category:
        wanted = str(category).strip().casefold()
        return [
            row for row in rows if _text(row, "消息类别").casefold() == wanted
        ]
    return rows


def _category_route_refs(category: str | None) -> set[str]:
    """同类别下所有规则行（含未发布）指向的目的端，作为后备候选的线索。"""
    wanted = str(category or "").strip().casefold()
    refs: set[str] = set()
    for row in store.rows("route"):
        if wanted and _text(row, "消息类别").casefold() != wanted:
            continue
        dest = _text(row, "目的端点")
        if dest:
            refs.add(dest.casefold())
    return refs


def _verified_candidates(primary: str, category: str | None) -> list[str]:
    """经过核验的后备端：显式标记后备、被未发布规则引用，或与原目的端同族。

    已发布规则（含被取代的旧版本）的目的端是主用端而不是后备端，排除在外。
    """
    refs = _category_route_refs(category)
    published_dests = {
        _text(row, "目的端点").casefold()
        for row in store.rows("route")
        if row.get("status") == "已确认" and _text(row, "目的端点")
    }
    prefix = _prefix(primary)
    candidates: list[tuple[int, str]] = []
    for row in store.rows("endpoint"):
        if row.get("status") != "已确认":
            continue
        name = _endpoint_name(row)
        if not name or name.casefold() == str(primary or "").casefold():
            continue
        names = {
            _text(row, field).casefold()
            for field in ("接收地址", "登记编号", "来源名称")
        } - {""}
        if names & published_dests:
            continue
        if names & refs or _marked_backup(row) or (prefix and _prefix(name) == prefix):
            candidates.append((int(row.get("id") or 0), name))
    candidates.sort()
    return [name for _, name in candidates]


def _consumer_group(endpoint: str) -> str:
    target = str(endpoint or "").strip().casefold()
    if not target:
        return ""
    for row in store.rows("consumer"):
        if _text(row, "执行节点").casefold() == target and _text(row, "消费组"):
            return _text(row, "消费组")
    for row in store.rows("consumer"):
        if _text(row, "消费组").casefold() == target:
            return _text(row, "消费组")
    for row in store.rows("partition"):
        if _text(row, "队列编号").casefold() == target and _text(row, "消费组别"):
            return _text(row, "消费组别")
    return f"{endpoint}-消费组"


def _arranged(endpoint: str, version: str, path: str, fallback: bool) -> dict[str, Any]:
    return {
        "state": "已安排",
        "path": path,
        "endpoint": endpoint,
        "route_version": version or None,
        "consumer_group": _consumer_group(endpoint),
        "disposition": "已安排到后备端" if fallback else "已安排到原目的端",
        "remedy": None,
        "reason": "",
    }


def _waiting(reason: str, category: str | None) -> dict[str, Any]:
    return {
        "state": "等待接手",
        "path": "等待接手",
        "endpoint": None,
        "route_version": None,
        "consumer_group": None,
        "disposition": "按原申请等待接手",
        "remedy": {
            "action": "申请续办",
            "state": "等待接手",
            "reason": reason,
            "category": category,
        },
        "reason": reason,
    }


def resolve(category: str | None) -> dict[str, Any]:
    """为一次新的投递受理计算转送决议（不持久化，由受理方写入）。"""
    routes = _published_routes(category)
    if not routes:
        return _waiting("暂无已发布的转送规则", category)
    active_version = max(_version_key(row.get("生效版本")) for row in routes)
    active = [
        row for row in routes if _version_key(row.get("生效版本")) == active_version
    ]
    active.sort(key=lambda row: (_order_key(row.get("匹配顺序")), int(row.get("id") or 0)))
    version_label = _text(active[0], "生效版本") or _text(active[0], "登记编号")
    seen_withdrawn = False
    primary = ""
    for row in active:
        dest = _text(row, "目的端点")
        if not dest:
            continue
        if not primary:
            primary = dest
        if _withdrawn(dest):
            seen_withdrawn = True
            continue
        path = "后备路径" if seen_withdrawn else "原路径"
        return _arranged(dest, _text(row, "生效版本") or version_label, path, seen_withdrawn)
    for candidate in _verified_candidates(primary, category):
        return _arranged(candidate, version_label, "后备路径", True)
    if seen_withdrawn:
        return _waiting(f"目的端点 {primary} 已撤回，暂无可用后备端", category)
    return _waiting("转送规则缺少可执行的目的端点", category)
