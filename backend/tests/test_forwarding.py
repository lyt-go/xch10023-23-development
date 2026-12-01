"""转送决议回执：规则切换与端点撤回期间，受理决议持久且不改写。"""

from contextlib import closing
import os
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from fastapi import HTTPException

from app.dispatch_feature import (
    Delivery,
    Lease,
    Receipt,
    acknowledge,
    claim,
    decision_by_reference,
    enqueue,
    jobs,
    resume_decision,
)
from app.store import store

MODULES = ("endpoint", "route", "consumer", "partition")


def reset_workbench(directory: Path):
    store.path = directory / "workbench.sqlite3"
    with closing(store.connect()) as db, db:
        db.execute(
            "CREATE TABLE IF NOT EXISTS modules"
            " (name TEXT PRIMARY KEY, records TEXT NOT NULL)"
        )
        db.executemany(
            "INSERT OR IGNORE INTO modules VALUES (?,?)",
            [(name, "[]") for name in MODULES],
        )


def add_endpoint(address, status="已确认", note=""):
    with store.edit("endpoint"):
        rows = store.rows("endpoint")
        rows.append(
            {
                "id": len(rows) + 1,
                "status": status,
                "接收地址": address,
                "登记编号": address,
                "来源名称": address,
                "附注": note,
                "pending": False,
                "abnormal": False,
            }
        )


def set_endpoint_status(address, status):
    with store.edit("endpoint"):
        for row in store.rows("endpoint"):
            if address in (row.get("接收地址"), row.get("登记编号")):
                row["status"] = status


def add_route(category, destination, order, version, status="已确认"):
    with store.edit("route"):
        rows = store.rows("route")
        rows.append(
            {
                "id": len(rows) + 1,
                "status": status,
                "消息类别": category,
                "目的端点": destination,
                "匹配顺序": order,
                "生效版本": version,
                "登记编号": f"ROUT-{len(rows) + 1:04d}",
                "pending": False,
                "abnormal": False,
            }
        )


class ForwardingDecisionTests(unittest.TestCase):
    def setUp(self):
        temp = self.enterContext(tempfile.TemporaryDirectory())
        self.enterContext(
            patch.dict(os.environ, {"DISPATCH_DB": str(Path(temp) / "deliveries.db")})
        )
        original_path = store.path
        self.addCleanup(setattr, store, "path", original_path)
        reset_workbench(Path(temp))

    def test_switchover_keeps_promises_and_blocks_withdrawn_endpoint(self):
        add_endpoint("E1")
        add_endpoint("E2")
        add_endpoint("E3", note="后备")
        add_route("公告", "E1", "1", "V1")

        # F23 在 V1 下受理；应答中断后重送返回原路径，不复制投递。
        f23 = enqueue(Delivery(reference="F23", message="旧规则下的承诺", category="公告"))
        self.assertEqual(f23["path"], "原路径")
        self.assertEqual(f23["endpoint"], "E1")
        self.assertEqual(f23["route_version"], "V1")
        again = enqueue(Delivery(reference="F23", message="旧规则下的承诺", category="公告"))
        self.assertEqual(again["id"], f23["id"])
        self.assertEqual(again["path"], "原路径")
        self.assertEqual(again["endpoint"], "E1")
        self.assertEqual(len(jobs()), 1)

        # 换了内容只能另行提交。
        with self.assertRaises(HTTPException) as error:
            enqueue(Delivery(reference="F23", message="换了内容", category="公告"))
        self.assertEqual(error.exception.status_code, 409)

        # 发布 V2 指向 E2，随后撤回 E2，保留已核验的后备端 E3。
        add_route("公告", "E2", "1", "V2")
        set_endpoint_status("E2", "已撤回")

        # F24 此时提交：安排到后备端 E3，而不是不可执行的 E2。
        f24 = enqueue(Delivery(reference="F24", message="切换期间的新件", category="公告"))
        self.assertEqual(f24["path"], "后备路径")
        self.assertEqual(f24["endpoint"], "E3")
        self.assertEqual(f24["route_version"], "V2")
        self.assertNotEqual(f24["endpoint"], "E2")

        # 申请续办不改写已受理的决议。
        resumed = resume_decision("F24")
        self.assertEqual(resumed["endpoint"], "E3")
        self.assertEqual(resumed["state"], "已安排")

        # 领取时按决议辨认本单所属的目的端和消费组。
        lease = claim(Lease(worker="node-01"))
        self.assertEqual(lease["reference"], "F23")
        self.assertEqual(lease["endpoint"], "E1")
        self.assertEqual(lease["consumer_group"], f23["consumer_group"])
        lease2 = claim(Lease(worker="node-02"))
        self.assertEqual(lease2["reference"], "F24")
        self.assertEqual(lease2["endpoint"], "E3")
        self.assertNotEqual(lease2["endpoint"], "E2")

        # F23 保持原承诺，F24 不获得 E2 的无效资格。
        self.assertEqual(decision_by_reference("F23")["endpoint"], "E1")
        self.assertEqual(decision_by_reference("F23")["route_version"], "V1")
        self.assertNotEqual(decision_by_reference("F24")["endpoint"], "E2")

        # 完成回执流程不受影响。
        acknowledge(lease["id"], Receipt(token=lease["token"]))
        self.assertEqual(
            enqueue(Delivery(reference="F23", message="旧规则下的承诺", category="公告"))[
                "state"
            ],
            "已完成",
        )

    def test_waiting_decision_is_queryable_and_remediable(self):
        add_endpoint("E2", status="已撤回")
        add_route("公告", "E2", "1", "V2")

        # 目标端点撤回且没有后备端：新投递等待接手，不取得不可执行的去向。
        f25 = enqueue(Delivery(reference="F25", message="等待接手的新件", category="公告"))
        self.assertEqual(f25["state"], "等待接手")
        self.assertIsNone(f25["endpoint"])

        # 等待也能查到可补办记录。
        decision = decision_by_reference("F25")
        self.assertEqual(decision["state"], "等待接手")
        self.assertEqual(decision["remedy"]["action"], "申请续办")
        self.assertIn("E2", decision["remedy"]["reason"])

        # 等待接手的投递不参与领取。
        with self.assertRaises(HTTPException) as error:
            claim(Lease(worker="node-01"))
        self.assertEqual(error.exception.status_code, 409)

        # 候补端核验后申请续办，按当前规则簿补排到 E3。
        add_endpoint("E3", note="后备")
        resumed = resume_decision("F25")
        self.assertEqual(resumed["state"], "已安排")
        self.assertEqual(resumed["endpoint"], "E3")
        self.assertIsNone(resumed["remedy"])

        lease = claim(Lease(worker="node-01"))
        self.assertEqual(lease["reference"], "F25")
        self.assertEqual(lease["endpoint"], "E3")

    def test_resend_never_duplicates_or_rewrites_decision(self):
        add_endpoint("E1")
        add_route("公告", "E1", "1", "V1")
        first = enqueue(Delivery(reference="F30", message="首件", category="公告"))

        # 规则切换后重送同一编号，仍返回受理时的原决议。
        add_endpoint("E9")
        add_route("公告", "E9", "1", "V2")
        resent = enqueue(Delivery(reference="F30", message="首件", category="公告"))
        self.assertEqual(resent["id"], first["id"])
        self.assertEqual(resent["endpoint"], "E1")
        self.assertEqual(resent["route_version"], "V1")
        self.assertEqual(len(jobs()), 1)

        # 已受理的决议申请续办也不改写。
        resumed = resume_decision("F30")
        self.assertEqual(resumed["endpoint"], "E1")
        self.assertEqual(resumed["route_version"], "V1")

    def test_no_published_route_waits_for_takeover(self):
        pending = enqueue(Delivery(reference="F40", message="无规则", category="未知"))
        self.assertEqual(pending["state"], "等待接手")
        self.assertEqual(pending["disposition"], "按原申请等待接手")
        self.assertEqual(
            decision_by_reference("F40")["remedy"]["action"], "申请续办"
        )


if __name__ == "__main__":
    unittest.main()
