"""Durable handoff queue with forwarding decision receipts.

投递受理时把采用的转送规则版本与目的端点持久写入转送决议回执，
发送方重试与值班换班都能据此确认真实去向；已受理的决议不改写。
"""

from contextlib import contextmanager
import hashlib
import json
import os
from pathlib import Path
import sqlite3
import time
from uuid import uuid4

from fastapi import APIRouter, HTTPException
from pydantic import AliasChoices, BaseModel, ConfigDict, Field

from app.forwarding import resolve

router = APIRouter(prefix="/api/dispatch", tags=["投递"])


class Delivery(BaseModel):
    model_config = ConfigDict(populate_by_name=True)

    reference: str = Field(min_length=1, max_length=100, pattern=r"\S")
    message: str = Field(min_length=1, max_length=2000, pattern=r"\S")
    category: str | None = Field(
        default=None,
        max_length=100,
        validation_alias=AliasChoices("category", "消息类别", "message_category"),
    )


class Lease(BaseModel):
    worker: str = Field(min_length=1, max_length=100, pattern=r"\S")


class Receipt(BaseModel):
    token: str = Field(min_length=1, max_length=100)


class Resume(BaseModel):
    note: str | None = Field(default=None, max_length=500)


DELIVERIES_DDL = """
CREATE TABLE IF NOT EXISTS deliveries (
    id INTEGER PRIMARY KEY,
    reference TEXT UNIQUE NOT NULL,
    message TEXT NOT NULL,
    worker TEXT,
    token TEXT,
    expires REAL,
    done INTEGER NOT NULL DEFAULT 0,
    category TEXT,
    decision_id INTEGER
)
"""

DECISIONS_DDL = """
CREATE TABLE IF NOT EXISTS decisions (
    id INTEGER PRIMARY KEY,
    job_id INTEGER UNIQUE NOT NULL,
    reference TEXT UNIQUE NOT NULL,
    category TEXT,
    content_hash TEXT NOT NULL,
    route_version TEXT,
    endpoint TEXT,
    consumer_group TEXT,
    path TEXT NOT NULL,
    disposition TEXT NOT NULL,
    state TEXT NOT NULL,
    remedy TEXT,
    created_at REAL NOT NULL,
    updated_at REAL NOT NULL
)
"""


@contextmanager
def database():
    path = Path(os.environ.get("DISPATCH_DB", "runtime/dispatch.sqlite3"))
    path.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(path, timeout=10)
    conn.row_factory = sqlite3.Row
    try:
        with conn:
            conn.execute(DELIVERIES_DDL)
            conn.execute(DECISIONS_DDL)
            columns = {
                row["name"] for row in conn.execute("PRAGMA table_info(deliveries)")
            }
            if "category" not in columns:
                conn.execute("ALTER TABLE deliveries ADD COLUMN category TEXT")
            if "decision_id" not in columns:
                conn.execute("ALTER TABLE deliveries ADD COLUMN decision_id INTEGER")
            conn.execute("BEGIN IMMEDIATE")
            yield conn
    finally:
        conn.close()


def _content_hash(message: str, category: str | None) -> str:
    return hashlib.sha256(f"{category or ''}\n{message}".encode("utf-8")).hexdigest()


def _decision_row(conn, *, job_id=None, reference=None):
    if job_id is not None:
        return conn.execute(
            "SELECT * FROM decisions WHERE job_id=?", (job_id,)
        ).fetchone()
    return conn.execute(
        "SELECT * FROM decisions WHERE reference=?", (reference,)
    ).fetchone()


def _decision_payload(row):
    if row is None:
        return None
    return dict(
        id=row["id"],
        job_id=row["job_id"],
        reference=row["reference"],
        category=row["category"],
        route_version=row["route_version"],
        endpoint=row["endpoint"],
        consumer_group=row["consumer_group"],
        path=row["path"],
        disposition=row["disposition"],
        state=row["state"],
        remedy=json.loads(row["remedy"]) if row["remedy"] else None,
        created_at=row["created_at"],
        updated_at=row["updated_at"],
    )


def _record_decision(conn, job_id, reference, message, category):
    """受理即持久化转送决议回执；同一事务内写入，应答中断也不丢失。"""
    outcome = resolve(category)
    now = time.time()
    remedy = outcome["remedy"]
    if remedy is not None:
        remedy = dict(remedy)
        remedy["reference"] = reference
        remedy["apply"] = f"/api/dispatch/decisions/{reference}/resume"
    cursor = conn.execute(
        "INSERT INTO decisions(job_id, reference, category, content_hash,"
        " route_version, endpoint, consumer_group, path, disposition, state,"
        " remedy, created_at, updated_at)"
        " VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)",
        (
            job_id,
            reference,
            category,
            _content_hash(message, category),
            outcome["route_version"],
            outcome["endpoint"],
            outcome["consumer_group"],
            outcome["path"],
            outcome["disposition"],
            outcome["state"],
            json.dumps(remedy, ensure_ascii=False) if remedy else None,
            now,
            now,
        ),
    )
    conn.execute(
        "UPDATE deliveries SET decision_id=? WHERE id=?", (cursor.lastrowid, job_id)
    )
    return _decision_payload(_decision_row(conn, job_id=job_id))


def public(row, decision=None):
    waiting = bool(decision) and decision["state"] == "等待接手"
    state = (
        "已完成"
        if row["done"]
        else "等待接手"
        if waiting
        else "执行中"
        if (row["expires"] or 0) > time.time()
        else "待领取"
    )
    result = dict(
        id=row["id"],
        reference=row["reference"],
        message=row["message"],
        state=state,
        worker=row["worker"],
    )
    if decision is not None:
        result.update(
            decision=decision,
            path=decision["path"],
            disposition=decision["disposition"],
            endpoint=decision["endpoint"],
            route_version=decision["route_version"],
            consumer_group=decision["consumer_group"],
        )
    return result


@router.post("/jobs")
@router.post("/intake", status_code=201)
def enqueue(item: Delivery):
    """投递受理：同一业务编号重送返回原决议，变更内容必须另行提交。"""
    with database() as conn:
        conn.execute(
            "INSERT INTO deliveries(reference,message,category) VALUES (?,?,?)"
            " ON CONFLICT(reference) DO NOTHING",
            (item.reference, item.message, item.category),
        )
        row = conn.execute(
            "SELECT * FROM deliveries WHERE reference=?", (item.reference,)
        ).fetchone()
        if row["message"] != item.message or str(row["category"] or "") != str(
            item.category or ""
        ):
            raise HTTPException(
                409, "该业务编号已用于另一条消息，变更内容请使用新的业务编号另行提交"
            )
        decision = _decision_payload(_decision_row(conn, job_id=row["id"]))
        if decision is None:
            decision = _record_decision(
                conn, row["id"], row["reference"], row["message"], row["category"]
            )
        return public(row, decision)


@router.get("/jobs")
def jobs():
    with database() as conn:
        return [
            public(row, _decision_payload(_decision_row(conn, job_id=row["id"])))
            for row in conn.execute(
                "SELECT * FROM deliveries ORDER BY id DESC LIMIT 100"
            )
        ]


@router.get("/jobs/{job_id}")
def job_detail(job_id: int):
    with database() as conn:
        row = conn.execute(
            "SELECT * FROM deliveries WHERE id=?", (job_id,)
        ).fetchone()
        if row is None:
            raise HTTPException(404, "投递不存在")
        return public(row, _decision_payload(_decision_row(conn, job_id=job_id)))


@router.get("/jobs/{job_id}/decision")
def job_decision(job_id: int):
    with database() as conn:
        row = _decision_row(conn, job_id=job_id)
        if row is None:
            raise HTTPException(404, "转送决议回执不存在")
        return _decision_payload(row)


@router.post("/claim")
def claim(item: Lease):
    """领取：按受理时的转送决议回执派发，等待接手的投递不参与领取。"""
    with database() as conn:
        now = time.time()
        row = conn.execute(
            "SELECT d.* FROM deliveries d"
            " LEFT JOIN decisions dec ON dec.job_id = d.id"
            " WHERE d.done=0 AND COALESCE(d.expires,0)<=?"
            " AND COALESCE(dec.state,'已安排')='已安排'"
            " ORDER BY d.id LIMIT 1",
            (now,),
        ).fetchone()
        if row is None:
            waiting = conn.execute(
                "SELECT COUNT(*) AS c FROM decisions WHERE state='等待接手'"
            ).fetchone()["c"]
            detail = "暂时没有可领取的投递"
            if waiting:
                detail = (
                    f"暂时没有可领取的投递，{waiting} 笔等待接手，"
                    "可查询转送决议回执申请续办"
                )
            raise HTTPException(409, detail)
        token = uuid4().hex
        conn.execute(
            "UPDATE deliveries SET worker=?,token=?,expires=? WHERE id=?",
            (item.worker, token, now + 60, row["id"]),
        )
        decision = _decision_payload(_decision_row(conn, job_id=row["id"]))
        result = dict(
            id=row["id"], token=token, expires=now + 60, reference=row["reference"]
        )
        if decision is not None:
            result.update(
                endpoint=decision["endpoint"],
                consumer_group=decision["consumer_group"],
                route_version=decision["route_version"],
                path=decision["path"],
                decision=decision,
            )
        return result


@router.post("/jobs/{job_id}/ack")
def acknowledge(job_id: int, receipt: Receipt):
    with database() as conn:
        row = conn.execute("SELECT * FROM deliveries WHERE id=?", (job_id,)).fetchone()
        if row is None:
            raise HTTPException(404, "投递不存在")
        if row["token"] != receipt.token or (
            not row["done"] and row["expires"] <= time.time()
        ):
            raise HTTPException(409, "租约已失效，重新领取后确认")
        conn.execute("UPDATE deliveries SET done=1 WHERE id=?", (job_id,))
        return dict(id=job_id, state="已完成")


@router.get("/decisions")
def decisions(reference: str | None = None):
    """转送决议回执列表：发送方重试与值班换班都能据此确认真实去向。"""
    with database() as conn:
        if reference:
            rows = conn.execute(
                "SELECT * FROM decisions WHERE reference=? ORDER BY id", (reference,)
            ).fetchall()
        else:
            rows = conn.execute(
                "SELECT * FROM decisions ORDER BY id DESC LIMIT 100"
            ).fetchall()
        return [_decision_payload(row) for row in rows]


@router.get("/decisions/{reference}")
def decision_by_reference(reference: str):
    with database() as conn:
        row = _decision_row(conn, reference=reference)
        if row is None:
            raise HTTPException(404, "转送决议回执不存在")
        return _decision_payload(row)


@router.get("/receipts/{reference}")
def receipt_by_reference(reference: str):
    return decision_by_reference(reference)


@router.post("/decisions/{reference}/resume")
def resume_decision(reference: str, payload: Resume | None = None):
    """申请续办：等待接手的决议按当前规则簿补办；已受理的决议不改写。"""
    with database() as conn:
        row = _decision_row(conn, reference=reference)
        if row is None:
            raise HTTPException(404, "转送决议回执不存在")
        if row["state"] != "等待接手":
            return _decision_payload(row)
        outcome = resolve(row["category"])
        now = time.time()
        if outcome["state"] == "已安排":
            conn.execute(
                "UPDATE decisions SET route_version=?, endpoint=?, consumer_group=?,"
                " path=?, disposition=?, state=?, remedy=NULL, updated_at=?"
                " WHERE id=?",
                (
                    outcome["route_version"],
                    outcome["endpoint"],
                    outcome["consumer_group"],
                    outcome["path"],
                    outcome["disposition"],
                    outcome["state"],
                    now,
                    row["id"],
                ),
            )
        else:
            remedy = dict(outcome["remedy"] or {})
            remedy["reference"] = reference
            remedy["apply"] = f"/api/dispatch/decisions/{reference}/resume"
            conn.execute(
                "UPDATE decisions SET remedy=?, updated_at=? WHERE id=?",
                (json.dumps(remedy, ensure_ascii=False), now, row["id"]),
            )
        return _decision_payload(_decision_row(conn, reference=reference))


@router.post("/jobs/{job_id}/resume")
def resume_job(job_id: int, payload: Resume | None = None):
    with database() as conn:
        row = _decision_row(conn, job_id=job_id)
        if row is None:
            raise HTTPException(404, "转送决议回执不存在")
        reference = row["reference"]
    return resume_decision(reference, payload)
