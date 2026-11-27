"""Order persistence + serialization (central document, but schema exists on both)."""
from __future__ import annotations

import sqlite3
from typing import Any

from .db import Database, now_iso

STATUS_ALIASES = {
    "pending": ["pending", "issued", "open", "awaiting_confirmation", "pending_confirmation", "unconfirmed"],
    "confirmed": ["confirmed", "synced", "repair_confirmed", "held_dirty"],
    "completed": ["completed", "done", "closed", "restored", "finished", "success"],
    "failed": ["failed", "error"],
}


def serialize_item(row: sqlite3.Row) -> dict[str, Any]:
    d = dict(row)
    d["id"] = d["product_id"]
    d["central"] = {
        "exists": bool(d["central_exists"]),
        "price_cents": d["central_price_cents"],
        "status": d["central_status"],
        "version": d["central_version"],
    }
    d["store"] = {
        "exists": bool(d["store_exists"]),
        "price_cents": d["store_price_cents"],
        "status": d["store_status"],
        "version": d["store_version"],
    }
    d["target"] = {
        "exists": bool(d["target_exists"]),
        "price_cents": d["target_price_cents"],
        "status": d["target_status"],
    }
    d["pending"] = d["item_status"] in ("pending", "stale")
    d["committed"] = bool(d["store_committed"])
    d["confirmed"] = bool(d["central_confirmed"])
    return d


def serialize_order(conn: sqlite3.Connection, row: sqlite3.Row) -> dict[str, Any]:
    o = dict(row)
    o["order_id"] = o["id"]
    o["order_no"] = o["id"]
    o["order_status"] = o["status"]
    o["active"] = True
    o["clean"] = bool(o["clean"])
    o["dirty"] = bool(o["dirty"])
    o["cashier_source_side"] = o["cashier_source"]
    o["cashier_routing"] = o["cashier_source"]
    o["cashier_pending_to_central"] = o["cashier_source"] == "central"
    o["pending"] = o["status"] == "pending"
    o["confirmed"] = o["status"] in ("confirmed", "completed")
    o["restored"] = o["status"] == "completed" and o["cashier_source"] == "store"
    o["completed"] = o["status"] == "completed"
    o["status_aliases"] = STATUS_ALIASES.get(o["status"], [o["status"]])
    label = {
        "pending": "待确认（收银暂查中心）",
        "confirmed": "中心已确认补写，但发单后有其他改动，收银暂留中心",
        "completed": "补写已确认且无其他改动，收银已恢复查门店",
        "failed": "单据失败",
    }.get(o["status"], o["status"])
    o["status_label_zh"] = label

    items = conn.execute(
        "SELECT * FROM order_items WHERE order_id=? ORDER BY product_id", (o["id"],)
    ).fetchall()
    o["items"] = [serialize_item(r) for r in items]
    o["list"] = [
        {
            "product_id": r["product_id"],
            "id": r["product_id"],
            "diff_kind": r["diff_kind"],
            "item_status": r["item_status"],
        }
        for r in o["items"]
    ]
    o["product_ids"] = [r["product_id"] for r in o["items"]]
    o["name_list"] = o["product_ids"]  # 名单
    o["item_count"] = len(o["items"])
    return o


def get_order_row(conn: sqlite3.Connection, order_id: str) -> sqlite3.Row | None:
    return conn.execute("SELECT * FROM orders WHERE id=?", (order_id,)).fetchone()


def get_active_order_id(db: Database) -> str | None:
    with db.read_tx() as conn:
        return Database.get_meta(conn, "active_order_id")


def load_order(db: Database, order_id: str | None = None) -> dict[str, Any] | None:
    with db.read_tx() as conn:
        if order_id in (None, "", "latest", "current", "active", "last"):
            order_id = Database.get_meta(conn, "active_order_id")
            if not order_id:
                row = conn.execute("SELECT id FROM orders ORDER BY seq DESC LIMIT 1").fetchone()
                order_id = row["id"] if row else None
        if not order_id:
            return None
        row = get_order_row(conn, order_id)
        if row is None:
            return None
        return serialize_order(conn, row)


def list_orders(db: Database, limit: int = 50) -> list[dict[str, Any]]:
    with db.read_tx() as conn:
        rows = conn.execute("SELECT id FROM orders ORDER BY seq DESC LIMIT ?", (limit,)).fetchall()
        out = []
        active = Database.get_meta(conn, "active_order_id")
        for r in rows:
            row = get_order_row(conn, r["id"])
            if row:
                d = serialize_order(conn, row)
                d["is_active"] = d["id"] == active
                out.append(
                    {k: v for k, v in d.items() if k not in ("items", "list")}
                    | {"product_ids": d["product_ids"], "item_count": d["item_count"]}
                )
        return out


def arm_fail_next_order(db: Database) -> None:
    with db.tx() as conn:
        Database.set_meta(conn, "fail_next_order", "1")


def is_fail_armed_and_clear(db: Database) -> bool:
    # 独立事务先解除故障开关，保证“下一次发单”必定失败一次，且不被发单回滚恢复
    with db.tx() as conn:
        armed = Database.get_meta(conn, "fail_next_order", "0") == "1"
        if armed:
            Database.set_meta(conn, "fail_next_order", "0")
        return armed


class OrderSuperseded(RuntimeError):
    """旧核对晚到：它取样之后已有更新的单据发出生效，禁止再替换当前单。"""

    def __init__(self, expected_max_seq: int, current_max_seq: int) -> None:
        super().__init__(
            f"reconcile superseded: expected max order seq {expected_max_seq}, "
            f"but current max is {current_max_seq}"
        )
        self.expected_max_seq = expected_max_seq
        self.current_max_seq = current_max_seq


def current_max_seq(db: Database) -> int:
    with db.read_tx() as conn:
        return int(conn.execute("SELECT COALESCE(MAX(seq),0) AS s FROM orders").fetchone()["s"])


def insert_order(
    db: Database,
    *,
    central_versions: dict[str, int],
    store_versions: dict[str, int],
    diffs: list[dict[str, Any]],
    read_stats: dict[str, Any],
    expected_max_seq: int | None = None,
) -> dict[str, Any]:
    """新单与名单在同一事务内一并替换；active_order_id 原子指向新单。

    expected_max_seq 是本次核对“开始/取样确认”时观察到的最大单号；发单事务内
    复查未变才允许插入，保证晚结束的旧核对不能换掉其间已生效的更新报价单。
    """
    if is_fail_armed_and_clear(db):
        # 模拟发单失败：开关已在独立事务清掉，这里直接抛错，绝不写单
        raise RuntimeError("simulated order issuance failure (drill_fail_next_order)")

    with db.tx() as conn:
        max_seq = int(conn.execute("SELECT COALESCE(MAX(seq),0) AS s FROM orders").fetchone()["s"])
        if expected_max_seq is not None and max_seq != int(expected_max_seq):
            # 回滚本事务，当前 active 单与名单原封不动
            raise OrderSuperseded(int(expected_max_seq), max_seq)
        seq = max_seq + 1
        order_id = f"ORD-{seq:06d}"
        ts = now_iso()
        cols = [
            "id", "seq", "status", "phase",
            "central_global_version", "central_user_seq",
            "store_global_version", "store_user_seq",
            "reads_total", "central_reads", "store_reads",
            "empty_reads", "digest_reads", "diff_count",
            "clean", "dirty", "cashier_source", "last_result",
            "note", "created_at", "issued_at",
        ]
        placeholders = ",".join(["?"] * len(cols))
        conn.execute(
            f"INSERT INTO orders ({','.join(cols)}) VALUES ({placeholders})",
            (
                order_id, seq, "pending", "issued_pending_confirmation",
                central_versions["global_version"], central_versions["user_version"],
                store_versions["global_version"], store_versions["user_version"],
                read_stats.get("reads_total", 0), read_stats.get("central_reads", 0),
                read_stats.get("store_reads", 0), read_stats.get("empty_reads", 0),
                read_stats.get("digest_reads", 0), len(diffs),
                0, 0, "central", "issued",
                f"差异 {len(diffs)} 处，已发单，待补写与确认", ts, ts,
            ),
        )
        for d in diffs:
            c = d.get("central") or {}
            s = d.get("store") or {}
            target = c if c.get("exists") else {"exists": False, "price_cents": None, "status": None}
            conn.execute(
                "INSERT INTO order_items(order_id, product_id, diff_kind, central_exists, central_price_cents, "
                "central_status, central_version, store_exists, store_price_cents, store_status, store_version, "
                "target_exists, target_price_cents, target_status, item_status) "
                "VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?, 'pending')",
                (
                    order_id,
                    d["product_id"],
                    d.get("diff_kind", "mismatch"),
                    1 if c.get("exists") else 0,
                    c.get("price_cents"),
                    c.get("status"),
                    int(c.get("version") or 0),
                    1 if s.get("exists") else 0,
                    s.get("price_cents"),
                    s.get("status"),
                    int(s.get("version") or 0),
                    1 if target.get("exists") else 0,
                    target.get("price_cents"),
                    target.get("status"),
                ),
            )
        Database.set_meta(conn, "active_order_id", order_id)
        row = get_order_row(conn, order_id)
        return serialize_order(conn, row)  # type: ignore[arg-type]
