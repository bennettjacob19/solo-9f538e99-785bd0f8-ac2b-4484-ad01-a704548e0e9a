"""Cross-service flows: digest reconciliation + issuance, strict sync,
crash-safe resume/confirm, lost-ACK drill, and cashier source routing."""
from __future__ import annotations

import sqlite3
import time
from typing import Any

from . import digests, orders, peer, service
from .config import MAX_DIFFERENCES, DIGEST_READ_BUDGET, settings
from .db import db, now_iso
from .utils import product_to_dict


class ReconcileError(Exception):
    def __init__(self, code: str, message: str, *, status_code: int = 400, extra: dict[str, Any] | None = None):
        super().__init__(message)
        self.code = code
        self.message = message
        self.status_code = status_code
        self.extra = extra or {}


class _TooMany(Exception):
    def __init__(self, count: int, partial_ids: list[int]):
        self.count = count
        self.partial_ids = partial_ids


class _Budget(Exception):
    pass


class _SnapshotGone(Exception):
    """钉住的快照在读取途中失效/丢失（TTL、对端重启），需要重新取样。"""


# ---------------------------------------------------------------- readers
class LocalReader:
    side = "central"
    remote = False

    def __init__(self, dbobj: Any = None) -> None:
        self._db = dbobj or db
        self.snapshot_id: str | None = None
        # 整个核对请求（含多轮取样/重试）累计的摘要实读条数
        self.reads = 0
        self.empty_reads = 0
        self.info: dict[str, Any] = {}

    def open(self) -> dict[str, Any]:
        self.info = self._db.open_snapshot()
        self.snapshot_id = self.info["snapshot_id"]
        return self.info

    def reopen(self) -> dict[str, Any]:
        self._discard_snapshot()
        return self.open()

    def version_now(self) -> dict[str, Any]:
        """当前最新已提交版本（新读事务），用于夹逼，不计摘要读数。"""
        return self._db.versions()

    def batch(self, keys: list[dict[str, Any]]) -> list[dict[str, Any]]:
        try:
            snap = self._db.snapshot(self.snapshot_id)  # may raise KeyError/Timeout
        except (KeyError, TimeoutError) as exc:
            raise _SnapshotGone(str(exc)) from exc
        with snap.lock:
            try:
                items = [digests.read_digest(snap.conn, int(k["level"]), str(k["prefix"])) for k in keys]
            except sqlite3.Error as exc:  # pragma: no cover - defensive
                raise _SnapshotGone(str(exc)) from exc
            n_empty = sum(1 for it in items if not it["found"])
            snap.reads += len(keys)
            snap.empty_reads += n_empty
        self.reads += len(keys)
        self.empty_reads += n_empty
        return items

    def products(self, ids: list[int]) -> dict[str, dict[str, Any]]:
        try:
            snap = self._db.snapshot(self.snapshot_id)
        except (KeyError, TimeoutError) as exc:
            raise _SnapshotGone(str(exc)) from exc
        out: dict[str, dict[str, Any]] = {}
        with snap.lock:
            for pid in ids:
                row = service.get_product_row(snap.conn, pid)
                out[str(pid)] = product_to_dict(row, side=self.side)
        return out

    def _discard_snapshot(self) -> None:
        if self.snapshot_id:
            self._db.close_snapshot(self.snapshot_id)
            self.snapshot_id = None

    def close(self) -> None:
        self._discard_snapshot()


class HttpReader:
    remote = True

    def __init__(self, side: str, base_url: str) -> None:
        self.side = side
        self.base_url = base_url
        self.snapshot_id: str | None = None
        # 对外的整个请求累计值（已结束快照 + 当前快照服务端累计）
        self.reads = 0
        self.empty_reads = 0
        self.info: dict[str, Any] = {}
        self._base_reads = 0
        self._base_empty = 0
        self._live_reads = 0
        self._live_empty = 0

    def open(self) -> dict[str, Any]:
        self.info = peer.open_snapshot(self.base_url, self.side)
        self.snapshot_id = self.info["snapshot_id"]
        self._live_reads = 0
        self._live_empty = 0
        self._sync_totals()
        return self.info

    def reopen(self) -> dict[str, Any]:
        self._discard_snapshot()
        return self.open()

    def version_now(self) -> dict[str, Any]:
        return peer.get_versions(self.base_url, self.side)

    def _sync_totals(self) -> None:
        self.reads = self._base_reads + self._live_reads
        self.empty_reads = self._base_empty + self._live_empty

    def batch(self, keys: list[dict[str, Any]]) -> list[dict[str, Any]]:
        try:
            data = peer.snapshot_batch(self.base_url, self.side, self.snapshot_id, keys)
        except peer.PeerError as exc:
            if exc.status_code in (404, 410):
                raise _SnapshotGone(str(exc)) from exc
            raise
        items = data.get("items", [])
        if "snapshot_reads" in data:
            # 以服务端快照累计为准：HTTP 重试造成的重复执行也计入
            self._live_reads = int(data["snapshot_reads"])
            self._live_empty = int(data.get("snapshot_empty_reads", self._live_empty))
        else:  # 兼容旧对端
            self._live_reads += int(data.get("reads", len(keys)))
            self._live_empty += int(data.get("empty_reads", 0))
        self._sync_totals()
        return items

    def products(self, ids: list[int]) -> dict[str, dict[str, Any]]:
        try:
            data = peer._request(
                "POST",
                f"{self.base_url}/internal/snapshots/{self.snapshot_id}/products",
                side=self.side,
                json={"ids": ids},
            )
        except peer.PeerError as exc:
            if exc.status_code in (404, 410):
                raise _SnapshotGone(str(exc)) from exc
            raise
        return data.get("items", {})

    def _discard_snapshot(self) -> None:
        if not self.snapshot_id:
            return
        sid = self.snapshot_id
        final = peer.close_snapshot(self.base_url, self.side, sid)
        if isinstance(final, dict) and "snapshot_reads" in final:
            live_reads = int(final["snapshot_reads"])
            live_empty = int(final.get("snapshot_empty_reads", self._live_empty))
        else:
            live_reads, live_empty = self._live_reads, self._live_empty
        self._base_reads += live_reads
        self._base_empty += live_empty
        self._live_reads = 0
        self._live_empty = 0
        self.snapshot_id = None
        self._sync_totals()

    def close(self) -> None:
        self._discard_snapshot()


# ---------------------------------------------------------------- reconcile
def _child_keys(level: int, prefix: str) -> list[dict[str, Any]]:
    child_level = level + 1
    if level == 0:
        return [{"level": 1, "prefix": c} for c in digests.HEX]
    return [{"level": child_level, "prefix": prefix + c} for c in digests.HEX]


def _pair_batch(central: "LocalReader", store: "HttpReader", keys: list[dict[str, Any]]):
    """两边同一批摘要点查；发前做硬预算检查，保证实读条数合计 <=512。"""
    n = len(keys)
    used = central.reads + store.reads
    if used + 2 * n > DIGEST_READ_BUDGET:
        raise _Budget()
    ci = central.batch(keys)
    # central 已读 n 条；确认还给 store 留足 n 条预算，不超额发起读取
    if central.reads + store.reads + n > DIGEST_READ_BUDGET:
        raise _Budget()
    si = store.batch(keys)
    if central.reads + store.reads > DIGEST_READ_BUDGET:
        raise _Budget()
    return ci, si


def _establish_sample(central: "LocalReader", store: "HttpReader") -> tuple[dict, dict, dict]:
    """取得一对“可证明曾在同一时刻同时存在”的两边已提交快照版本。

    夹逼协议（只依赖因果先后与版本单调，不需要跨边时钟）：
      1. 先开中心快照 C(cv)，再开门店快照 S(sv)；
      2. 再读中心当前版本：若仍为 cv，说明中心从开快照到此刻未提交，
         覆盖门店快照建立时刻 -> (cv,sv) 当时同时存在；
      3. 若中心已前进而门店仍为 sv，则以门店为稳定锚：重开中心快照 C(cv2)，
         再复查门店仍为 sv -> 门店稳定区间覆盖 C(cv2) 建立时刻 -> (cv2,sv) 成立；
      4. 两边都在窗口内前进 -> 整轮重采样，直到两边各写一次后停写即收敛；
         门店不动、中心连写时第 3 步每轮都成立，不要求中心停写。
    """
    trace: dict[str, Any] = {"rounds": 0, "path": [], "same_point_confirmed": False}
    deadline = time.monotonic() + settings.sample_deadline_seconds
    max_rounds = max(1, settings.sample_max_rounds)

    cinfo = central.reopen()
    sinfo = store.reopen()

    while True:
        trace["rounds"] += 1
        cv = int(cinfo["global_version"])
        sv = int(sinfo["global_version"])

        # (2) 中心自快照以来没有新提交 -> 覆盖门店快照时点
        c_now = central.version_now()
        if int(c_now["global_version"]) == cv:
            trace["same_point_confirmed"] = True
            trace["confirmed_by"] = "central_stable_bracket"
            trace["central_version"] = cv
            trace["store_version"] = sv
            trace["path"].append(f"r{trace['rounds']}:central_stable")
            return central.info, store.info, trace

        # 中心已前进；看看门店能否当稳定锚
        s_now = store.version_now()
        if int(s_now["global_version"]) == sv:
            cinfo = central.reopen()  # 在门店稳定区间内重新取中心
            s_end = store.version_now()
            if int(s_end["global_version"]) == sv:
                trace["same_point_confirmed"] = True
                trace["confirmed_by"] = "store_anchor_bracket"
                trace["central_version"] = int(cinfo["global_version"])
                trace["store_version"] = sv
                trace["path"].append(f"r{trace['rounds']}:store_anchor")
                return central.info, store.info, trace
            trace["path"].append(f"r{trace['rounds']}:store_moved_in_bracket")
        else:
            trace["path"].append(f"r{trace['rounds']}:both_moved")

        if trace["rounds"] >= max_rounds or time.monotonic() >= deadline:
            stats = _read_stats(central, store, trace)
            current = orders.load_order(db)
            raise ReconcileError(
                "same_point_unconfirmed",
                f"在 {max_rounds} 轮/{settings.sample_deadline_seconds}s 内无法确认两边的同一时点，"
                "已中止核对，当前单及收银名单保留",
                status_code=409,
                extra={
                    **stats,
                    "ok": False,
                    "issued": False,
                    "order": current,
                    "current_order": current,
                    "same_point_confirmed": False,
                    "error_aliases": ["snapshot_not_joint", "consistency_unconfirmed", "retry_reconcile"],
                },
            )

        time.sleep(settings.sample_retry_backoff)
        cinfo = central.reopen()
        sinfo = store.reopen()


def _digest_scan(central: "LocalReader", store: "HttpReader"):
    """在已确认一致时点的快照对上做 DFS，返回差异叶对应的商品与两边快照值。"""
    leaf_prefixes: list[str] = []
    root_key = [{"level": 0, "prefix": ""}]
    cr0, sr0 = _pair_batch(central, store, root_key)
    cr, sr = cr0[0], sr0[0]

    def drill(level: int, prefix: str, ch: dict[str, Any], sh: dict[str, Any]) -> None:
        if len(leaf_prefixes) > MAX_DIFFERENCES:
            raise _TooMany(len(leaf_prefixes), [int(p, 16) + 1 for p in leaf_prefixes])
        if ch["hash"] == sh["hash"]:
            return
        keys = _child_keys(level, prefix)
        ci, si = _pair_batch(central, store, keys)
        if level == 2:
            for a, b in zip(ci, si):
                if a["hash"] != b["hash"]:
                    leaf_prefixes.append(a["prefix"])
            if len(leaf_prefixes) > MAX_DIFFERENCES:
                raise _TooMany(len(leaf_prefixes), [int(p, 16) + 1 for p in leaf_prefixes])
            return
        for a, b in zip(ci, si):
            if a["hash"] != b["hash"]:
                drill(level + 1, a["prefix"], a, b)
                if len(leaf_prefixes) > MAX_DIFFERENCES:
                    raise _TooMany(len(leaf_prefixes), [int(p, 16) + 1 for p in leaf_prefixes])

    drill(0, "", cr, sr)

    product_ids = sorted({int(p, 16) + 1 for p in leaf_prefixes})
    # 同一对快照内取两边商品实值，保证摘要、名单、单据取值同一时点
    c_products = central.products(product_ids) if product_ids else {}
    s_products = store.products(product_ids) if product_ids else {}
    return product_ids, c_products, s_products


def run_reconcile(*, issue: bool = True) -> dict[str, Any]:
    if settings.role != "central":
        # 任意一边的 /reconcile 都可用：门店侧直接转发给中心编排
        return peer._request("POST", f"{settings.central_url}/reconcile?issue={'true' if issue else 'false'}",
                              side="central", retries=1)

    # 发单栅栏基线：本次核对开始前的最大单号。晚结束的旧核对发单时复查此值。
    base_order_seq = orders.current_max_seq(db)

    central = LocalReader()
    store = HttpReader("store", settings.store_url)
    sample_trace: dict[str, Any] = {"rounds": 0, "path": [], "same_point_confirmed": False}
    cinfo: dict[str, Any] = {}
    sinfo: dict[str, Any] = {}
    product_ids: list[int] = []
    c_products: dict[str, dict[str, Any]] = {}
    s_products: dict[str, dict[str, Any]] = {}

    try:
        scan_attempts = 0
        while True:
            scan_attempts += 1
            try:
                cinfo, sinfo, sample_trace = _establish_sample(central, store)
                product_ids, c_products, s_products = _digest_scan(central, store)
                break
            except _SnapshotGone as exc:
                sample_trace.setdefault("snapshot_gone", []).append(str(exc))
                if scan_attempts >= 2:
                    current = orders.load_order(db)
                    raise ReconcileError(
                        "same_point_unconfirmed",
                        "核对快照在读取途中失效，无法确认同一时点，已中止；当前单及名单保留",
                        status_code=409,
                        extra={
                            **_read_stats(central, store, sample_trace),
                            "ok": False, "issued": False,
                            "order": current, "current_order": current,
                            "same_point_confirmed": False,
                        },
                    ) from exc
                # 快照丢失：计数已累计，重新夹逼取样后再扫一次（预算仍硬约束 512）
                continue

    except _TooMany as exc:
        stats = _read_stats(central, store, sample_trace)
        current = orders.load_order(db)
        raise ReconcileError(
            "too_many_differences",
            f"差异超过 {MAX_DIFFERENCES} 处（至少发现 {exc.count} 处），不自动发单，原单及名单保留",
            status_code=400,
            extra={
                "diff_count": exc.count,
                "partial_product_ids": exc.partial_ids,
                "limit_differences": MAX_DIFFERENCES,
                "order": current,
                "current_order": current,
                "central_versions": cinfo,
                "store_versions": sinfo,
                **stats,
            },
        )
    except _Budget:
        stats = _read_stats(central, store, sample_trace)
        current = orders.load_order(db)
        raise ReconcileError(
            "read_budget_exceeded",
            f"摘要读取超过 {DIGEST_READ_BUDGET} 条预算，已中止，原单及名单保留",
            status_code=400,
            extra={
                **stats,
                "order": current,
                "current_order": current,
                "central_versions": cinfo,
                "store_versions": sinfo,
            },
        )
    finally:
        central.close()
        store.close()

    diffs: list[dict[str, Any]] = []
    for pid in product_ids:
        c = c_products.get(str(pid), {"exists": False})
        s = s_products.get(str(pid), {"exists": False})
        if c.get("exists") and s.get("exists"):
            pdiff = c.get("price_cents") != s.get("price_cents")
            sdiff = c.get("status") != s.get("status")
            kind = "price_and_status_mismatch" if pdiff and sdiff else (
                "price_mismatch" if pdiff else "status_mismatch"
            )
        elif c.get("exists"):
            kind = "missing_on_store"
        else:
            kind = "extra_on_store"
        diffs.append({"product_id": pid, "diff_kind": kind, "central": c, "store": s})

    stats = _read_stats(central, store, sample_trace)
    fence = {"base_order_seq": base_order_seq, "expected_max_order_seq": base_order_seq}
    result: dict[str, Any] = {
        "ok": True,
        "consistent": len(diffs) == 0,
        "diff_count": len(diffs),
        "differences": diffs,
        "limit_differences": MAX_DIFFERENCES,
        "budget_reads": DIGEST_READ_BUDGET,
        "central_versions": cinfo,
        "store_versions": sinfo,
        "same_point_confirmed": True,
        "order_fence": fence,
        **stats,
    }

    if not diffs:
        result["issued"] = False
        result["order"] = orders.load_order(db)
        result["message"] = "两边摘要一致，无差异，无需发单"
        return result

    if not issue:
        result["issued"] = False
        result["message"] = "issue=false，仅核对未发单"
        return result

    try:
        order = orders.insert_order(
            db,
            central_versions=cinfo,
            store_versions=sinfo,
            diffs=diffs,
            read_stats=stats,
            expected_max_seq=base_order_seq,
        )
    except orders.OrderSuperseded as exc:
        # 晚结束的旧核对：其间已有更新的单发出，绝不替换当前单与名单
        current = orders.load_order(db)
        result.update({
            "ok": False,
            "issued": False,
            "superseded": True,
            "stale_reconcile": True,
            "order": current,
            "current_order": current,
        })
        raise ReconcileError(
            "reconcile_superseded",
            "本次核对开始后已有更新的核对发单生效，晚到的旧结果不再发单/换单，当前单及收银名单保留",
            status_code=409,
            extra={
                **result,
                **stats,
                "error_aliases": ["stale_reconcile", "order_superseded", "concurrent_reconcile_conflict"],
                "base_order_seq": exc.expected_max_seq,
                "current_max_seq": exc.current_max_seq,
                "order_fence": {**fence, "current_max_seq": exc.current_max_seq, "superseded": True},
            },
        ) from exc
    except RuntimeError as exc:
        # 发单失败：保留原单及名单
        result.update({"ok": False, "issued": False, "order": orders.load_order(db)})
        raise ReconcileError(
            "order_issue_failed",
            f"发单失败，原单及名单保留：{exc}",
            status_code=500,
            extra={**result, **stats},
        ) from exc

    result["issued"] = True
    result["order"] = order
    result["active_order_id"] = order["id"]
    fence["issued_order_seq"] = order["seq"]
    result["message"] = f"发现 {len(diffs)} 处差异，已找齐并发出新单 {order['id']}，新单与名单一并替换"
    return result


def _read_stats(
    central: "LocalReader",
    store: "HttpReader",
    sample_trace: dict[str, Any] | None = None,
) -> dict[str, Any]:
    total = central.reads + store.reads
    empty_total = central.empty_reads + store.empty_reads
    stats: dict[str, Any] = {
        "central_reads": central.reads,
        "store_reads": store.reads,
        "reads_total": total,
        "read_total": total,
        "actual_read_count": total,
        "digest_read_count": total,
        "digest_reads": total,
        "reads": total,
        "read_count": total,
        "actual_reads": total,
        "total_reads": total,
        "empty_reads": empty_total,
        "misses": empty_total,
        "query_empty_counted": True,
        "budget_reads": DIGEST_READ_BUDGET,
        "read_budget": DIGEST_READ_BUDGET,
        "max_differences": MAX_DIFFERENCES,
        "within_budget": total <= DIGEST_READ_BUDGET,
    }
    if sample_trace is not None:
        rounds = int(sample_trace.get("rounds") or 0)
        stats.update({
            "sample_rounds": rounds,
            "sampling_rounds": rounds,
            "sampling_retries": max(0, rounds - 1),
            # “重试”口径：重采样轮数 + 快照失效重试，均已体现在累计读数中
            "retries": max(0, rounds - 1) + len(sample_trace.get("snapshot_gone", []) or []),
            "same_point_confirmed": bool(sample_trace.get("same_point_confirmed")),
            "sampling": sample_trace,
        })
    return stats


# ---------------------------------------------------------------- freshness
def _freshness_for_order(order: dict[str, Any]) -> tuple[list[str], dict[str, Any], dict[str, Any]]:
    central_f = service.freshness(db, int(order.get("central_user_seq") or 0))
    store_f = peer.freshness(
        settings.store_url, "store", int(order.get("store_user_seq") or 0)
    )
    changed: list[str] = []
    if central_f["changed"]:
        changed.append("central")
    if store_f["changed"]:
        changed.append("store")
    return changed, central_f, store_f


def _touch_order_result(order_id: str, result_code: str, **fields: Any) -> dict[str, Any] | None:
    with db.tx() as conn:
        sets = ["last_result=?"]
        params: list[Any] = [result_code]
        for k, v in fields.items():
            sets.append(f"{k}=?")
            params.append(v)
        params.append(order_id)
        conn.execute(f"UPDATE orders SET {', '.join(sets)} WHERE id=?", params)
    return orders.load_order(db, order_id)


# ---------------------------------------------------------------- sync / resume
def strict_sync(order_id: str | None = None) -> dict[str, Any]:
    if settings.role != "central":
        body = {"order_id": order_id} if order_id else {}
        return peer._request("POST", f"{settings.central_url}/sync", side="central", json=body)

    order = orders.load_order(db, order_id)
    if order is None:
        raise ReconcileError("no_order", "没有可用于补同步的单据", status_code=404)

    changed, cf, sf = _freshness_for_order(order)
    if changed:
        updated = _touch_order_result(
            order["id"],
            "skipped_changed_after_issue",
            dirty=1,
            note=f"发单后 {','.join(changed)} 边另有改动，按规则跳过补同步，原单保留",
        )
        return {
            "ok": True,
            "synced": False,
            "skipped": True,
            "skip_reason": "changed_after_issue",
            "reason": "changed_after_issue",
            "changed_sides": changed,
            "central_freshness": cf,
            "store_freshness": sf,
            "order": updated,
            "message": "发单后任一边另有改动，本次补同步已跳过；请重新核对发新单",
        }

    return settle_order(order["id"], mode="strict")


def resume(order_id: str | None = None) -> dict[str, Any]:
    if settings.role != "central":
        body = {"order_id": order_id} if order_id else {}
        path = f"/orders/{order_id}/resume" if order_id else "/resume"
        return peer._request("POST", f"{settings.central_url}{path}", side="central", json=body)

    order = orders.load_order(db, order_id)
    if order is None:
        raise ReconcileError("no_order", "没有可续办的原单", status_code=404)
    return settle_order(order["id"], mode="resume")


def confirm_order(order_id: str | None = None) -> dict[str, Any]:
    if settings.role != "central":
        oid = order_id or "latest"
        return peer._request(
            "POST", f"{settings.central_url}/orders/{oid}/confirm", side="central", json={}
        )
    order = orders.load_order(db, order_id)
    if order is None:
        raise ReconcileError("no_order", "没有可确认的单据", status_code=404)
    return settle_order(order["id"], mode="confirm_only")


def _item_spec(item: dict[str, Any]) -> dict[str, Any]:
    return {
        "product_id": item["product_id"],
        "store_exists": item["store_exists"],
        "store_version": item["store_version"],
        "target_exists": item["target_exists"],
        "target_price_cents": item["target_price_cents"],
        "target_status": item["target_status"],
    }


def settle_order(order_id: str, *, mode: str) -> dict[str, Any]:
    """对照门店持久化台账做幂等结算：补写缺失项 -> 读取台账 -> 中心确认 ->
    依据“是否另有改动”决定收银是否恢复门店来源。"""
    order = orders.load_order(db, order_id)
    if order is None:
        raise ReconcileError("no_order", "原单不存在", status_code=404)

    ledger1 = peer.repair_ledger(settings.store_url, "store", order_id)
    committed_map = {str(e["product_id"]): e for e in ledger1.get("entries", [])}

    # 中心侧若在发单后又改了同一商品，不拿旧单目标覆盖式推进，标记 stale
    central_now = service.products_batch(db, list(order["product_ids"]))["items"]
    stale_central: set[int] = set()
    specs_to_apply: list[dict[str, Any]] = []
    for item in order["items"]:
        pid = item["product_id"]
        if str(pid) in committed_map:
            continue
        now_c = central_now.get(str(pid), {"exists": False})
        pinned_v = int(item["central_version"] or 0)
        central_moved = (
            int(now_c.get("version") or 0) > pinned_v
            or bool(now_c.get("exists")) != bool(item["central_exists"])
            or now_c.get("price_cents") != item["central_price_cents"]
            or now_c.get("status") != item["central_status"]
        )
        if central_moved:
            stale_central.add(pid)
            continue
        specs_to_apply.append(_item_spec(item))

    apply_result: dict[str, Any] | None = None
    if mode != "confirm_only" and specs_to_apply:
        apply_result = peer.repair_apply(
            settings.store_url,
            "store",
            {"order_id": order_id, "items": specs_to_apply, "mode": mode},
        )

    ledger2 = peer.repair_ledger(settings.store_url, "store", order_id)
    committed_map = {str(e["product_id"]): e for e in ledger2.get("entries", [])}

    apply_outcomes = {}
    if apply_result:
        apply_outcomes = {str(r["product_id"]): r for r in apply_result.get("results", [])}

    changed_sides, cf, sf = _freshness_for_order(order)
    other_changed = bool(changed_sides)

    all_committed = all(str(pid) in committed_map for pid in order["product_ids"])
    unresolved: list[int] = []
    conflicts: list[dict[str, Any]] = []

    ts = now_iso()
    with db.tx() as conn:
        for item in order["items"]:
            pid = item["product_id"]
            key = str(pid)
            entry = committed_map.get(key)
            outcome = apply_outcomes.get(key)
            if entry is not None:
                conn.execute(
                    "UPDATE order_items SET item_status='confirmed', store_committed=1, central_confirmed=1, "
                    "applied_version=?, last_outcome='ledger_committed' WHERE order_id=? AND product_id=?",
                    (int(entry["product_version"]), order_id, pid),
                )
            elif pid in stale_central:
                unresolved.append(pid)
                conn.execute(
                    "UPDATE order_items SET item_status='stale', last_outcome='central_changed_after_issue', "
                    "conflict_reason='central_changed_after_issue' WHERE order_id=? AND product_id=?",
                    (order_id, pid),
                )
                conflicts.append({"product_id": pid, "reason": "central_changed_after_issue"})
            elif outcome is not None and outcome.get("outcome") == "conflict":
                unresolved.append(pid)
                conn.execute(
                    "UPDATE order_items SET item_status='conflict', last_outcome='store_changed_after_issue', "
                    "conflict_reason=? WHERE order_id=? AND product_id=?",
                    (outcome.get("reason", "version_mismatch"), order_id, pid),
                )
                conflicts.append({"product_id": pid, "reason": outcome.get("reason"), "actual": outcome.get("actual")})
            else:
                unresolved.append(pid)

        if all_committed and not other_changed:
            conn.execute(
                "UPDATE orders SET status='completed', phase='restored', clean=1, dirty=0, "
                "cashier_source='store', central_user_seq=?, store_user_seq=?, confirmed_at=COALESCE(confirmed_at,?), "
                "completed_at=?, last_result=?, note=? WHERE id=?",
                (
                    cf["current_user_seq"], sf["current_user_seq"], ts, ts,
                    f"{mode}_ok_restored",
                    "中心已确认补写，且发单后无其他改动，收银恢复查询门店",
                    order_id,
                ),
            )
        elif all_committed and other_changed:
            conn.execute(
                "UPDATE orders SET status='confirmed', phase='confirmed_but_held_dirty', clean=0, dirty=1, "
                "cashier_source='central', confirmed_at=COALESCE(confirmed_at,?), last_result=?, note=? WHERE id=?",
                (
                    ts, f"{mode}_confirmed_but_dirty",
                    "中心已确认补写，但发单后存在其他改动，收银暂继续查中心；请重新核对发新单",
                    order_id,
                ),
            )
        else:
            conn.execute(
                "UPDATE orders SET status='pending', phase='incomplete_or_conflict', dirty=?, "
                "cashier_source='central', last_result=?, note=? WHERE id=?",
                (
                    1 if other_changed else 0,
                    f"{mode}_incomplete",
                    "仍有商品未完成补写/确认（可能版本冲突），收银继续查中心，可凭原单再次续办",
                    order_id,
                ),
            )

    refreshed = orders.load_order(db, order_id)
    return {
        "ok": True,
        "mode": mode,
        "order_id": order_id,
        "synced": refreshed["status"] == "completed",
        "restored": refreshed["restored"],
        "cashier_source": refreshed["cashier_source"],
        "all_committed": all_committed,
        "other_changed_after_issue": other_changed,
        "changed_sides": changed_sides,
        "central_freshness": cf,
        "store_freshness": sf,
        "store_ledger": ledger2,
        "apply": apply_result,
        "unresolved_product_ids": unresolved,
        "conflicts": conflicts,
        "stale_central_product_ids": sorted(stale_central),
        "order": refreshed,
        "message": refreshed["status_label_zh"],
    }


# ---------------------------------------------------------------- lost-ACK drill
def drill_lost_ack(order_id: str | None = None, product_id: int | None = None) -> dict[str, Any]:
    """门店独立提交补写，但不把确认送达中心（模拟 ACK 丢失）。

    可打在中心或门店任一侧：打在门店时，门店会先向中心索取原单条目再本地提交。
    """
    if settings.role == "store":
        return _store_side_lost_ack(order_id, product_id)

    order = orders.load_order(db, order_id)
    if order is None:
        raise ReconcileError("no_order", "没有可演练的单据", status_code=404)

    item = _pick_drill_item(order, product_id)
    # 直接让门店提交；中心随后故意不调用 confirm —— 确认丢失
    receipt = peer.repair_apply(
        settings.store_url, "store",
        {"order_id": order["id"], "items": [_item_spec(item)], "drill": "lost_confirmation"},
    )
    target = next((r for r in receipt.get("results", []) if int(r["product_id"]) == int(item["product_id"])), None)
    central_after = orders.load_order(db, order["id"])
    store_actual = peer.actual_product(settings.store_url, "store", int(item["product_id"]))
    return {
        "ok": True,
        "drill": "store_committed_but_confirmation_lost",
        "confirmation_delivered_to_central": False,
        "order_id": order["id"],
        "product_id": item["product_id"],
        "store_commit_receipt": target,
        "store_actual": store_actual,
        "central_order_status_after_drill": central_after["status"],
        "central_order": {
            "id": central_after["id"],
            "status": central_after["status"],
            "phase": central_after["phase"],
            "confirmed": central_after["confirmed"],
        },
        "how_to_verify": {
            "store_price_and_version": f"GET {settings.store_url}/products/{item['product_id']}/actual",
            "central_order_status": f"GET {settings.central_url}/orders/{order['id']}",
            "recover": f"POST /orders/{order['id']}/resume",
        },
        "message": "门店已独立提交补写，确认未送达中心；现在可分别查门店实价/版本与中心单据状态",
    }


def _pick_drill_item(order: dict[str, Any], product_id: int | None) -> dict[str, Any]:
    if product_id is not None:
        for it in order["items"]:
            if int(it["product_id"]) == int(product_id):
                return it
        raise ReconcileError("item_not_in_order", f"商品 {product_id} 不在单 {order['id']} 名单内", status_code=404)
    if not order["items"]:
        raise ReconcileError("empty_order", "单据名单为空，无法演练", status_code=409)
    return order["items"][0]


def _store_side_lost_ack(order_id: str | None, product_id: int | None) -> dict[str, Any]:
    # 门店独立演练：从中心取原单（若未给 order_id 则取 active）
    oid = order_id or "latest"
    central_order = peer.get_order(settings.central_url, "central", oid) if order_id else peer.active_order(
        settings.central_url, "central"
    )
    real_id = central_order.get("id") or central_order.get("order_id")
    if not real_id:
        raise ReconcileError("no_order", "中心暂无单据", status_code=404)
    item = _pick_drill_item(central_order, product_id)
    receipt = service.repair_apply_batch(db, real_id, [_item_spec(item)])
    one = receipt["results"][0]
    actual = service.actual_product(db, int(item["product_id"]))
    return {
        "ok": True,
        "drill": "store_local_commit_then_lose_ack",
        "confirmation_delivered_to_central": False,
        "order_id": real_id,
        "product_id": item["product_id"],
        "store_commit_receipt": one,
        "store_actual": actual,
        "central_order_status_hint": central_order.get("status"),
        "message": "门店已在本地 SQLite 独立提交补写并记录幂等台账，ACK 不会自动发送；请分别查询两边",
    }


# ---------------------------------------------------------------- cashier
def cashier(ids: list[int] | None = None) -> dict[str, Any]:
    ids = [int(i) for i in (ids or []) if 1 <= int(i) <= 4096]
    seen: list[int] = []
    for i in ids:
        if i not in seen:
            seen.append(i)

    # 解析“待处理名单”：只有中心持单；门店侧通过内部接口获取
    active: dict[str, Any] | None
    if settings.role == "central":
        active = orders.load_order(db)
    else:
        try:
            active = peer.active_order(settings.central_url, "central")
        except peer.PeerError:
            active = None

    hold_central = bool(active and active.get("cashier_source") == "central")
    pending_ids: list[int] = list(active.get("product_ids", [])) if hold_central and active else []
    pending_set = set(pending_ids)

    if not seen:
        seen = list(pending_ids) if pending_ids else []

    central_ids = [i for i in seen if i in pending_set]
    store_ids = [i for i in seen if i not in pending_set]

    central_items: dict[str, dict[str, Any]] = {}
    store_items: dict[str, dict[str, Any]] = {}

    if settings.role == "central":
        if central_ids:
            central_items = service.products_batch(db, central_ids)["items"]
        if store_ids:
            store_items = peer.products_batch(settings.store_url, "store", store_ids).get("items", {})
    else:
        if store_ids:
            store_items = service.products_batch(db, store_ids)["items"]
        if central_ids:
            central_items = peer.products_batch(settings.central_url, "central", central_ids).get("items", {})

    items: list[dict[str, Any]] = []
    for pid in seen:
        key = str(pid)
        if pid in pending_set:
            raw = central_items.get(key) or {"exists": False, "product_id": pid, "id": pid}
            side = "central"
            pending = True
        else:
            raw = store_items.get(key) or {"exists": False, "product_id": pid, "id": pid}
            side = "store"
            pending = False
        entry = dict(raw)
        entry["product_id"] = pid
        entry["id"] = pid
        entry["source"] = side
        entry["side"] = side
        entry["source_side"] = side
        entry["source_label"] = "中心" if side == "central" else "门店"
        entry["pending"] = pending
        items.append(entry)

    return {
        "ok": True,
        "role_serving": settings.role,
        "items": items,
        "products": items,
        "results": items,
        "data": items,
        "ids": seen,
        "requested_ids": seen,
        "pending_ids": pending_ids,
        "central_ids": central_ids,
        "store_ids": store_ids,
        "sources": {"central": len(central_ids), "store": len(store_ids)},
        "active_order_id": active.get("id") if active else None,
        "cashier_source": "central" if hold_central else "store",
        "routing": {
            "pending_products": "central",
            "other_products": "store",
            "restored_to_store": not hold_central,
        },
        "message": (
            f"待处理商品 {central_ids} 查中心，其余 {store_ids} 查门店；来源已逐条标明"
            if hold_central else "无挂起单据（或单据已完成），全部商品查门店"
        ),
    }
