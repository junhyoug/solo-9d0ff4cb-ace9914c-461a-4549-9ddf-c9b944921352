"""
lock-lab —— 库位调拨行锁互斥实验（Flask + PostgreSQL）

两笔调拨单各开一个独立连接/事务，对同两条 inventory 记录执行
SELECT ... FOR UPDATE。可选择：
  * same     相同加锁次序：两笔都按 location_id 升序加锁 -> 普通等待，不会死锁
  * opposite 相反加锁次序：T1 先 A-01 后 A-02，T2 先 A-02 后 A-01 -> 数据库可报死锁

死锁只认 PostgreSQL 返回的 SQLSTATE 40P01，不自行推断。

可选“死锁补做”：首次尝试仍按原锁序并发执行；若数据库以 40P01 回滚其中一笔，
等另一笔事务结束后，仅对这笔被回滚的调拨按原方向、原数量新开一个事务补做一次。
补做只有单笔事务，不再与另一笔并发。取消一经受理或整轮硬性超时到达时，
不再发起补做；已经 BEGIN 但尚未发出 COMMIT 的补做事务一律回滚。
"""

import logging
import os
import threading
import time
import uuid
from dataclasses import dataclass, field
from datetime import datetime, timezone

import psycopg2
from flask import Flask, jsonify, render_template, request

from wait_snapshot import fetch_inventory, fetch_lock_waits

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s [%(name)s] %(message)s",
)
log = logging.getLogger("lock-lab")

app = Flask(__name__)

DB_CONF = {
    "host": os.environ.get("PGHOST", "db"),
    "port": int(os.environ.get("PGPORT", "5432")),
    "dbname": os.environ.get("PGDATABASE", "locklab"),
    "user": os.environ.get("PGUSER", "locklab"),
    "password": os.environ.get("PGPASSWORD", "locklab"),
}

TRANSFERS = {
    "T1": {"id": "TR-1001", "from": "A-01", "to": "A-02", "qty": 10},
    "T2": {"id": "TR-1002", "from": "A-02", "to": "A-01", "qty": 10},
}
ORDERED_LOCATIONS = ["A-01", "A-02"]

# 快照最多保留多少条，避免长时间等待时内存无限增长
MAX_SNAPSHOTS = 600
# 等待关系采样间隔（秒）
SAMPLE_INTERVAL = 0.1
# 起跑屏障最长等待（秒）。任一工作线程在建连阶段失败时，其余线程不能永久挂住
BARRIER_TIMEOUT_S = 20.0
# 历史轮次最多保留多少轮
MAX_HISTORY = 50

# 全局只允许一轮在跑（等待关系必须来自同一批连接才好复盘）
_manager_lock = threading.Lock()
_active_run = None          # type: ignore[var-annotated]
_runs: dict[str, "Run"] = {}


def now_iso():
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds")


def connect(app_name: str):
    conn = psycopg2.connect(application_name=app_name, **DB_CONF)
    conn.autocommit = False
    return conn


def _snapshot_worker(w: dict) -> dict:
    out = dict(w)
    out["timeline"] = list(w.get("timeline", []))
    out["attempts"] = [_snapshot_attempt(a) for a in w.get("attempts", [])]
    out["locks_acquired"] = list(w.get("locks_acquired", []))
    seq = w.get("lock_sequence")
    out["lock_sequence"] = list(seq) if seq else None
    return out


def _snapshot_attempt(a: dict) -> dict:
    out = dict(a)
    out["timeline"] = list(a.get("timeline", []))
    out["locks_acquired"] = list(a.get("locks_acquired", []))
    seq = a.get("lock_sequence")
    out["lock_sequence"] = list(seq) if seq else None
    return out


def _snapshot_retry(retry: dict) -> dict:
    out = dict(retry)
    out["timeline"] = list(retry.get("timeline", []))
    if retry.get("attempt"):
        out["attempt"] = _snapshot_attempt(retry["attempt"])
    return out


# --------------------------------------------------------------------------- #
# 一轮实验的状态容器
# --------------------------------------------------------------------------- #
@dataclass
class Run:
    run_id: str
    lock_order: str
    lock_timeout_ms: int
    deadlock_timeout_ms: int
    stagger_ms: int
    hard_timeout_s: float
    retry_deadlock: bool = False
    status: str = "running"                 # running / finished / cancelled
    error: str | None = None
    created_at: str = field(default_factory=now_iso)
    finished_at: str | None = None
    start_ts: float = 0.0
    snapshots: list[dict] = field(default_factory=list)
    workers: dict = field(default_factory=dict)
    cancel_event: threading.Event = field(default_factory=threading.Event)
    conns: dict = field(default_factory=dict)
    conn_pids: dict = field(default_factory=dict)
    lock: threading.RLock = field(default_factory=threading.RLock)
    # 取消受理与补做 COMMIT 的先后由这把锁定序：
    # 先受理取消 -> 补做必须回滚；先发出 COMMIT -> 取消在其后受理。
    accept_lock: threading.Lock = field(default_factory=threading.Lock)
    inventory_after: list[dict] | None = None
    wait_cycle: list[str] | None = None
    retry_wait_cycle: list[str] | None = None
    deadlock_victim: str | None = None
    db_declared_deadlock: bool = False
    phase: str = "first_attempt"            # first_attempt / retry / finalizing
    attempts_closed: threading.Event = field(default_factory=threading.Event)
    retry: dict = field(default_factory=dict)

    def __post_init__(self):
        if not self.retry:
            self.retry = {
                "enabled": self.retry_deadlock,
                "status": "pending" if self.retry_deadlock else "disabled",
                "key": None,
                "phase": None,
                "message": "未启用死锁补做" if not self.retry_deadlock else "等待首次尝试结束",
                "sqlstate": None,
                "pid": None,
                "timeline": [],
                "started_at": None,
                "finished_at": None,
            }

    def public(self):
        with self.lock:
            # 只做浅拷贝：工作线程仍在追加时间线，避免 deepcopy 遍历到变动中的容器
            return {
                "run_id": self.run_id,
                "lock_order": self.lock_order,
                "lock_timeout_ms": self.lock_timeout_ms,
                "deadlock_timeout_ms": self.deadlock_timeout_ms,
                "stagger_ms": self.stagger_ms,
                "hard_timeout_s": self.hard_timeout_s,
                "retry_deadlock": self.retry_deadlock,
                "retry": _snapshot_retry(self.retry),
                "phase": self.phase,
                "status": self.status,
                "error": self.error,
                "created_at": self.created_at,
                "finished_at": self.finished_at,
                "snapshots": list(self.snapshots),
                "workers": {k: _snapshot_worker(w) for k, w in self.workers.items()},
                "inventory_after": self.inventory_after,
                "wait_cycle": self.wait_cycle,
                "retry_wait_cycle": self.retry_wait_cycle,
                "deadlock_victim": self.deadlock_victim,
                "db_declared_deadlock": self.db_declared_deadlock,
                "transfers": TRANSFERS,
            }

    def add_snapshot(self, snap: dict):
        with self.lock:
            if len(self.snapshots) < MAX_SNAPSHOTS:
                self.snapshots.append(snap)

    def update_worker(self, key: str, patch: dict):
        with self.lock:
            self.workers.setdefault(key, {})
            self.workers[key].update(patch)

    def attach_attempt(self, key: str, attempt: dict):
        """尝试一开始就挂到调拨单下，页面上能实时看到“进行中”的尝试。"""
        with self.lock:
            w = self.workers.setdefault(key, {})
            attempts = w.setdefault("attempts", [])
            for i, a in enumerate(attempts):
                if a.get("attempt_no") == attempt.get("attempt_no"):
                    attempts[i] = attempt
                    break
            else:
                attempts.append(attempt)

    def finish_attempt(self, key: str, attempt: dict):
        """回填结局；skipped 只是“没发起补做”，不覆盖首次尝试的真实结局。"""
        with self.lock:
            self.attach_attempt(key, attempt)
            w = self.workers[key]
            if attempt.get("result") in ("committed", "rolled_back"):
                w["final_result"] = attempt["result"]

    def update_retry(self, **patch):
        with self.lock:
            self.retry.update(patch)

    def retry_note(self, phase: str):
        with self.lock:
            self.retry["timeline"].append(
                {"t": round(time.time() - self.start_ts, 3), "phase": phase}
            )
            self.retry["phase"] = phase

    def register_conn(self, key: str, conn, pid: int | None = None):
        with self.lock:
            self.conns[key] = conn
            if pid is not None:
                self.conn_pids[key] = pid

    def unregister_conn(self, key: str, conn):
        with self.lock:
            if self.conns.get(key) is conn:
                self.conns.pop(key, None)
            self.conn_pids.pop(key, None)

    def request_cancel(self, reason: str) -> bool:
        """
        受理取消。持 accept_lock 与补做提交互斥：
          * 先受理 -> 补做看到 cancel_event 必须回滚；
          * 补做已发出 COMMIT -> 取消在提交之后才受理。
        返回是否为本轮第一次受理。
        """
        with self.accept_lock:
            first = not self.cancel_event.is_set()
            self.cancel_event.set()
            if first and reason:
                with self.lock:
                    self.error = f"{self.error}；{reason}" if self.error else reason
            return first

    def snapshot_attempt(self) -> int:
        with self.lock:
            if self.phase == "retry":
                return 2
            if self.phase == "finalizing" and self.retry.get("started_at"):
                return 2
            return 1

    def deadline_reached(self) -> bool:
        """整轮时限是否已到（硬性超时与补做的发起/提交共用同一标准）。"""
        return self.start_ts > 0 and time.time() - self.start_ts >= self.hard_timeout_s


class RunCancelled(Exception):
    """取消受理后不再发出 COMMIT，由工作线程回滚当前事务。"""


# --------------------------------------------------------------------------- #
# 单笔调拨工作线程（首次尝试）
# --------------------------------------------------------------------------- #
def lock_sequence(key: str, lock_order: str) -> list[str]:
    """返回该调拨单的实际加锁顺序。"""
    if lock_order == "same":
        # 两笔都按统一的库位顺序加锁 -> 不会形成等待环
        return list(ORDERED_LOCATIONS)
    # opposite：按调拨方向“先锁源库位、再锁目标库位”，两笔方向相反
    t = TRANSFERS[key]
    return [t["from"], t["to"]]


def new_attempt(key: str, attempt_no: int, kind: str) -> dict:
    t = TRANSFERS[key]
    return {
        "attempt_no": attempt_no,
        "kind": kind,                    # first / retry
        "transfer_id": t["id"],
        "from": t["from"],
        "to": t["to"],
        "qty": t["qty"],
        "started_at": now_iso(),
        "finished_at": None,
        "result": None,                  # committed / rolled_back
        "sqlstate": None,
        "message": None,
        "lock_sequence": None,
        "locks_acquired": [],
        "pid": None,
        "cancelled": False,
        "timeline": [],
    }


def worker(run: Run, key: str, barrier: threading.Barrier):
    """
    每个调拨单一条独立数据库连接、一个事务（首次尝试）：
      BEGIN -> 逐行 SELECT ... FOR UPDATE -> UPDATE 两条库存 -> COMMIT
    """
    t = TRANSFERS[key]
    app_name = f"locklab-{key}"
    attempt = new_attempt(key, 1, "first")
    state = {
        "key": key,
        "transfer_id": t["id"],
        "app_name": app_name,
        "pid": None,
        "phase": "connecting",
        "locks_acquired": [],
        "result": None,          # committed / rolled_back
        "sqlstate": None,
        "message": None,
        "timeline": [],
    }
    # 注意：attempts / final_result 由 attach_attempt / finish_attempt 管理，
    # 不要放进这个 state 补丁里，否则每次 update_worker 都会把它们覆盖掉。
    run.update_worker(key, state)
    run.attach_attempt(key, attempt)

    def note(phase: str):
        state["phase"] = phase
        entry = {"t": round(time.time() - run.start_ts, 3), "phase": phase}
        state["timeline"].append(entry)
        attempt["timeline"].append(entry)
        run.update_worker(key, state)

    conn = None
    try:
        conn = connect(app_name)
        run.register_conn(key, conn)
        with conn.cursor() as cur:
            cur.execute("SELECT pg_backend_pid()")
            pid = cur.fetchone()[0]
            state["pid"] = pid
            attempt["pid"] = pid
            run.register_conn(key, conn, pid)
            run.update_worker(key, state)

            cur.execute("SET lock_timeout = %s", (run.lock_timeout_ms,))
            cur.execute("SET deadlock_timeout = %s", (run.deadlock_timeout_ms,))
            note("begin")
            cur.execute("BEGIN")

            seq = lock_sequence(key, run.lock_order)
            state["lock_sequence"] = seq
            attempt["lock_sequence"] = seq
            run.update_worker(key, state)

            # 三方屏障：两个工作线程与监控线程在此同时起跑，
            # 保证从“首锁请求”那一刻起监控就在采样等待关系。
            # 带超时：某个工作线程在屏障前就失败时，另外两个不会永久挂住。
            note("ready_waiting_barrier")
            barrier.wait(timeout=BARRIER_TIMEOUT_S)

            for idx, loc in enumerate(seq):
                if run.cancel_event.is_set():
                    raise RunCancelled("取消受理，未再请求库位 %s" % loc)
                note("requesting_lock:" + loc)
                cur.execute(
                    "SELECT qty_on_hand FROM inventory "
                    "WHERE location_id = %s FOR UPDATE",
                    (loc,),
                )
                cur.fetchone()
                note("lock_acquired:" + loc)
                state["locks_acquired"].append(loc)
                attempt["locks_acquired"].append(loc)
                run.update_worker(key, state)

                # 拿到第一把锁后停顿，保证两笔都先持有一把再去抢对方那把，
                # 相反次序下等待环稳定出现；相同次序下表现为排队等待
                if idx == 0 and not run.cancel_event.is_set():
                    if run.cancel_event.wait(run.stagger_ms / 1000.0):
                        raise RunCancelled("取消受理，首锁停顿期间中止")

            note("updating")
            cur.execute(
                "UPDATE inventory SET qty_on_hand = qty_on_hand - %s, "
                "updated_at = now() WHERE location_id = %s",
                (t["qty"], t["from"]),
            )
            cur.execute(
                "UPDATE inventory SET qty_on_hand = qty_on_hand + %s, "
                "updated_at = now() WHERE location_id = %s",
                (t["qty"], t["to"]),
            )
            note("committing")
            with run.accept_lock:
                if run.cancel_event.is_set():
                    raise RunCancelled("取消受理，COMMIT 前中止并回滚")
                conn.commit()
            state["result"] = "committed"
            state["message"] = "事务已提交"
            note("committed")
    except threading.BrokenBarrierError:
        # 屏障在异常路径下被重置时，工作线程直接退出即可
        log.warning("worker %s barrier broken, exiting", key)
        state["result"] = "rolled_back"
        state["message"] = "同步屏障异常，工作线程退出"
    except RunCancelled as exc:
        state["sqlstate"] = getattr(exc, "pgcode", None)
        state["result"] = "rolled_back"
        state["message"] = str(exc) + "，事务已回滚"
        attempt["cancelled"] = True
        if conn is not None:
            try:
                conn.rollback()
            except Exception:  # pragma: no cover
                pass
        note("cancelled_rollback")
    except Exception as exc:  # noqa: BLE001 - 需把所有结局如实回传页面
        sqlstate = getattr(exc, "pgcode", None)
        state["sqlstate"] = sqlstate
        if conn is not None:
            try:
                conn.rollback()
            except Exception:  # pragma: no cover
                pass
        state["result"] = "rolled_back"
        if sqlstate == "40P01":
            # 唯一的死锁判定来源：数据库自己报 deadlock detected
            state["message"] = "PostgreSQL 检测到死锁，本事务被数据库回滚（40P01）"
            note("deadlock_rollback")
            run.db_declared_deadlock = True
            run.deadlock_victim = key
        elif sqlstate == "55P03":
            state["message"] = "等待行锁超过 lock_timeout，本事务回滚（55P03）"
            note("lock_timeout_rollback")
        elif sqlstate == "57014":
            attempt["cancelled"] = True
            state["message"] = "取消受理，等待中的语句被数据库取消，事务已回滚（57014）"
            note("cancelled_rollback")
        elif run.cancel_event.is_set():
            # 硬性超时/取消会 pg_terminate_backend，连接异常断开时 sqlstate 为空
            attempt["cancelled"] = True
            state["message"] = "取消/硬性超时已受理，首次尝试连接被强制终止，事务已回滚"
            note("cancelled_rollback")
        else:
            state["message"] = f"{type(exc).__name__}: {exc}"
            note("error_rollback")
        log.warning("worker %s ended: %s", key, state["message"])
    finally:
        state["phase"] = "done"
        if state["result"] is None:
            # 兜底：不留下“done 但无结局”的尝试
            state["result"] = "rolled_back"
            state["message"] = state["message"] or "未正常完成，按回滚处理"
        attempt["result"] = state["result"]
        attempt["sqlstate"] = state["sqlstate"]
        attempt["message"] = state["message"]
        attempt["finished_at"] = now_iso()
        run.update_worker(key, state)
        run.finish_attempt(key, attempt)
        # 无论成功失败，本轮连接必须释放回操作系统
        if conn is not None:
            try:
                conn.close()
            except Exception:  # pragma: no cover
                pass
            run.unregister_conn(key, conn)


# --------------------------------------------------------------------------- #
# 死锁补做：仅对被 40P01 回滚的那一笔，按原方向/数量再开一个事务，只试一次
# --------------------------------------------------------------------------- #
def retry_worker(run: Run, key: str) -> dict | None:
    t = TRANSFERS[key]
    app_name = f"locklab-retry-{key}"
    attempt = new_attempt(key, 2, "retry")
    run.update_retry(
        status="running",
        key=key,
        phase="starting",
        message="正在补做被死锁回滚的调拨",
        sqlstate=None,
        pid=None,
        started_at=now_iso(),
        finished_at=None,
        attempt=attempt,
    )
    run.attach_attempt(key, attempt)

    def note(phase: str):
        entry = {"t": round(time.time() - run.start_ts, 3), "phase": phase}
        attempt["timeline"].append(entry)
        run.retry_note(phase)

    conn = None
    cancelled = False
    try:
        # 发起闸门：取消受理或整轮时限已到，都绝不再开新事务；
        # cancel_event 与 BEGIN 在 accept_lock 下原子判定，COMMIT 前也复核。
        if run.cancel_event.is_set() or run.deadline_reached():
            cancelled = True
        else:
            conn = connect(app_name)
            run.register_conn("retry", conn)
            with conn.cursor() as cur:
                cur.execute("SELECT pg_backend_pid()")
                pid = cur.fetchone()[0]
                attempt["pid"] = pid
                run.register_conn("retry", conn, pid)
                run.update_retry(pid=pid)
                cur.execute("SET lock_timeout = %s", (run.lock_timeout_ms,))
                cur.execute("SET deadlock_timeout = %s", (run.deadlock_timeout_ms,))
                with run.accept_lock:
                    if run.cancel_event.is_set() or run.deadline_reached():
                        cancelled = True
                    else:
                        note("begin")
                        cur.execute("BEGIN")
        if cancelled:
            attempt["result"] = "skipped"
            attempt["cancelled"] = True
            attempt["message"] = ("取消已受理，未发起补做"
                                  if run.cancel_event.is_set()
                                  else "整轮时限已到，未发起补做")
            attempt["finished_at"] = now_iso()
        else:
            with conn.cursor() as cur:
                if run.cancel_event.is_set() or run.deadline_reached():
                    raise RunCancelled("取消受理或整轮时限已到，未开始加锁")
                seq = lock_sequence(key, run.lock_order)
                attempt["lock_sequence"] = seq
                run.update_retry(lock_sequence=seq, attempt=attempt)
                for loc in seq:
                    if run.cancel_event.is_set() or run.deadline_reached():
                        raise RunCancelled("取消受理或整轮时限已到，未再请求库位 %s" % loc)
                    note("requesting_lock:" + loc)
                    cur.execute(
                        "SELECT qty_on_hand FROM inventory "
                        "WHERE location_id = %s FOR UPDATE",
                        (loc,),
                    )
                    cur.fetchone()
                    note("lock_acquired:" + loc)
                    attempt["locks_acquired"].append(loc)
                    run.update_retry(attempt=attempt)

                note("updating")
                cur.execute(
                    "UPDATE inventory SET qty_on_hand = qty_on_hand - %s, "
                    "updated_at = now() WHERE location_id = %s",
                    (t["qty"], t["from"]),
                )
                cur.execute(
                    "UPDATE inventory SET qty_on_hand = qty_on_hand + %s, "
                    "updated_at = now() WHERE location_id = %s",
                    (t["qty"], t["to"]),
                )
                note("committing")
                # 取消受理/时限到达与 COMMIT 的临界区：
                # 先受理则此处回滚，先提交则取消在其后生效
                with run.accept_lock:
                    if run.cancel_event.is_set() or run.deadline_reached():
                        raise RunCancelled("取消受理或整轮时限已到，COMMIT 前中止并回滚")
                    conn.commit()
                attempt["result"] = "committed"
                attempt["message"] = "补做事务已提交"
                note("committed")
    except RunCancelled as exc:
        attempt["result"] = "rolled_back"
        attempt["cancelled"] = True
        attempt["message"] = str(exc) + "，补做事务已回滚"
        if conn is not None:
            try:
                conn.rollback()
            except Exception:  # pragma: no cover
                pass
        note("cancelled_rollback")
    except Exception as exc:  # noqa: BLE001
        sqlstate = getattr(exc, "pgcode", None)
        attempt["sqlstate"] = sqlstate
        if sqlstate == "57014":
            attempt["cancelled"] = True
            attempt["message"] = "取消受理，等待中的补做语句被数据库取消，事务已回滚（57014）"
        elif sqlstate is None and run.cancel_event.is_set():
            attempt["cancelled"] = True
            attempt["message"] = "取消/硬性超时已受理，补做连接被强制终止，事务已回滚"
        elif sqlstate == "40P01":
            attempt["message"] = "补做时 PostgreSQL 再次报死锁（40P01），事务被回滚"
        elif sqlstate == "55P03":
            attempt["message"] = "补做等待行锁超过 lock_timeout，事务回滚（55P03）"
        else:
            attempt["message"] = f"{type(exc).__name__}: {exc}"
        attempt["result"] = "rolled_back"
        if conn is not None:
            try:
                conn.rollback()
            except Exception:  # pragma: no cover
                pass
        note("error_rollback")
        log.warning("retry %s ended: %s", key, attempt["message"])
    finally:
        attempt["finished_at"] = now_iso()
        if attempt.get("result") == "skipped":
            retry_status = "skipped"
        elif attempt.get("cancelled"):
            retry_status = "cancelled"
        else:
            retry_status = attempt["result"] or "rolled_back"
        # 先把调拨单下的尝试回填，再发布 retry 汇总，避免前端读到半截
        run.finish_attempt(key, attempt)
        run.update_retry(
            status=retry_status,
            sqlstate=attempt["sqlstate"],
            message=attempt["message"],
            finished_at=attempt["finished_at"],
            attempt=attempt,
        )
        if conn is not None:
            try:
                conn.close()
            except Exception:  # pragma: no cover
                pass
            run.unregister_conn("retry", conn)
    return attempt


# --------------------------------------------------------------------------- #
# 监控线程：周期读取数据库里真实的等待关系
# --------------------------------------------------------------------------- #
def monitor(run: Run, barrier: threading.Barrier):
    try:
        barrier.wait(timeout=BARRIER_TIMEOUT_S)
    except threading.BrokenBarrierError:
        log.warning("monitor barrier broken, exiting")
        return
    admin = connect("locklab-monitor")
    sample_no = 0
    try:
        while True:
            time.sleep(SAMPLE_INTERVAL)
            sample_no += 1
            try:
                edges = fetch_lock_waits(admin)
                _annotate_waited_locations(run, edges)
            except Exception as exc:  # noqa: BLE001
                log.warning("snapshot failed: %s", exc)
                edges = []
            snap = {
                "t": round(time.time() - run.start_ts, 3),
                "sample": sample_no,
                "attempt": run.snapshot_attempt(),
                "edges": edges,
            }
            run.add_snapshot(snap)

            # 硬性兜底超时：取消并强制 terminate 本轮连接，避免遗留。
            # 补做也受同一整轮时限约束，到点后不再发起/继续补做。
            if run.deadline_reached():
                run.request_cancel(
                    f"硬性超时 {run.hard_timeout_s:.0f}s 到达，"
                    "已取消本轮并强制释放数据库连接"
                )
                _terminate_run_connections(run, admin)
                break

            # 所有尝试（首次 + 补做）结束并且 supervisor 收尾后退出
            if run.attempts_closed.is_set():
                break
    finally:
        try:
            admin.close()
        except Exception:  # pragma: no cover
            pass


# 各工作线程“当前正在请求的库位”，用于在数据库视图未带 tuple 信息时补注
# （PG15 行锁等待者只有 transactionid/ShareLock，拿不到具体行）
def _annotate_waited_locations(run: Run, edges: list[dict]):
    for e in edges:
        if e.get("waited_location"):
            continue
        app = e.get("blocked_app", "")
        if app.startswith("locklab-retry-"):
            # 补做连接：库位取自补做阶段自己的当前步
            phase = run.retry.get("phase") or ""
            if phase.startswith("requesting_lock:"):
                e["waited_location"] = phase.split(":", 1)[1]
                e["location_source"] = "app-annotation"
            continue
        key = app.replace("locklab-", "")
        w = run.workers.get(key)
        if w and w.get("phase", "").startswith("requesting_lock:"):
            e["waited_location"] = w["phase"].split(":", 1)[1]
            e["location_source"] = "app-annotation"


def _terminate_run_connections(run: Run, admin_conn):
    """
    超时兜底：按 pid 终止本轮所有后端（含补做），确保连接被释放。
    不在监控线程里直接 close() 别的线程正在用的 psycopg2 连接，
    统一由各工作线程的 finally 关闭，避免跨线程并发操作连接对象。
    """
    with run.lock:
        pids = dict(run.conn_pids)
    with admin_conn.cursor() as cur:
        for key, pid in pids.items():
            if pid:
                cur.execute("SELECT pg_terminate_backend(%s)", (pid,))
                log.warning("hard timeout: terminated backend pid=%s (%s)", pid, key)
    admin_conn.commit()


# --------------------------------------------------------------------------- #
# 一轮实验的编排
# --------------------------------------------------------------------------- #
def reset_inventory():
    conn = connect("locklab-reset")
    try:
        with conn.cursor() as cur:
            cur.execute(
                "UPDATE inventory SET qty_on_hand = 100, updated_at = now() "
                "WHERE location_id IN ('A-01','A-02')"
            )
        conn.commit()
    finally:
        conn.close()


def derive_wait_cycle(run: Run, attempt: int = 1):
    """从数据库观测到的等待边里找环（仅用于页面高亮，死锁判定仍只看 40P01）。"""
    graph: dict[str, set[str]] = {}
    for snap in run.snapshots:
        if snap.get("attempt", 1) != attempt:
            continue
        for e in snap["edges"]:
            graph.setdefault(e["blocked_app"], set()).add(e["blocking_app"])
    for start in graph:
        stack = [(start, [start])]
        while stack:
            node, path = stack.pop()
            for nxt in graph.get(node, ()):  # type: ignore[union-attr]
                if nxt == start and len(path) >= 2:
                    return path + [start]
                if nxt not in path:
                    stack.append((nxt, path + [nxt]))
    return None


def run_supervisor(run: Run):
    global _active_run
    try:
        reset_inventory()
        run.start_ts = time.time()
        barrier = threading.Barrier(3)
        first_threads = [
            threading.Thread(target=worker, args=(run, "T1", barrier), name="T1"),
            threading.Thread(target=worker, args=(run, "T2", barrier), name="T2"),
        ]
        monitor_thread = threading.Thread(target=monitor, args=(run, barrier), name="monitor")
        for th in first_threads + [monitor_thread]:
            th.start()
        for th in first_threads:
            th.join()

        # 首次尝试全部结束（含另一笔事务结束）后，才考虑补做
        run.deadlock_victim = _detect_victim(run)
        retry_eligible = (
            run.retry_deadlock
            and not run.cancel_event.is_set()
            and not run.deadline_reached()
            and all(w.get("phase") == "done" for w in run.workers.values())
            and run.deadlock_victim is not None
        )
        if run.retry_deadlock and not retry_eligible:
            if run.cancel_event.is_set() or run.deadline_reached():
                retry_msg = "取消已受理或整轮时限已到，不再发起补做"
                retry_status = "skipped"
            elif run.deadlock_victim is None:
                retry_msg = "首次尝试未被 40P01 回滚，无需补做"
                retry_status = "not_needed"
            else:
                retry_msg = "首次尝试未全部结束，未发起补做"
                retry_status = "skipped"
            run.update_retry(status=retry_status, message=retry_msg,
                             finished_at=now_iso())

        if retry_eligible:
            with run.lock:
                run.phase = "retry"
            log.info("run %s retrying victim %s", run.run_id, run.deadlock_victim)
            retry_thread = threading.Thread(
                target=retry_worker, args=(run, run.deadlock_victim),
                name="retry-%s" % run.deadlock_victim, daemon=True,
            )
            retry_thread.start()
            retry_thread.join()

        # 所有尝试结束：通知监控收尾，之后才读取最终库存并开放下一轮
        with run.lock:
            run.phase = "finalizing"
        run.attempts_closed.set()
        monitor_thread.join()

        admin = connect("locklab-finalize")
        try:
            run.inventory_after = fetch_inventory(admin)
        finally:
            admin.close()

        run.wait_cycle = derive_wait_cycle(run, attempt=1)
        run.retry_wait_cycle = derive_wait_cycle(run, attempt=2)
        with run.lock:
            if run.status == "running":
                # 取消受理/硬性超时都由 cancel_event 标记，不能只看 error
                run.status = "cancelled" if run.cancel_event.is_set() else "finished"
            run.finished_at = now_iso()
    except Exception as exc:  # noqa: BLE001
        log.exception("supervisor failed")
        run.error = f"编排异常: {exc}"
        run.status = "cancelled"
        run.finished_at = now_iso()
        run.attempts_closed.set()
    finally:
        with _manager_lock:
            # 只有本轮的收尾才能清空活动指针，避免旧轮把新轮“解锁”
            if _active_run is run:
                _active_run = None
        with run.lock:
            if run.finished_at is None:
                run.finished_at = now_iso()
        _runs[run.run_id] = run
        # 控制历史长度
        if len(_runs) > MAX_HISTORY:
            for old_id in sorted(
                _runs, key=lambda rid: _runs[rid].created_at
            )[: len(_runs) - MAX_HISTORY]:
                _runs.pop(old_id, None)
        log.info("run %s finalized: %s", run.run_id, run.status)


def _detect_victim(run: Run) -> str | None:
    """找出被数据库以 40P01 回滚的那笔调拨；只信首次尝试的 SQLSTATE。"""
    with run.lock:
        if run.deadlock_victim:
            return run.deadlock_victim
        for key, w in run.workers.items():
            if w.get("sqlstate") == "40P01" and w.get("result") == "rolled_back":
                return key
    return None


# --------------------------------------------------------------------------- #
# HTTP 接口
# --------------------------------------------------------------------------- #
@app.route("/")
def index():
    return render_template("index.html", transfers=TRANSFERS)


@app.route("/api/runs", methods=["POST"])
def start_run():
    global _active_run
    payload = request.get_json(silent=True) or {}
    lock_order = payload.get("lock_order", "opposite")
    if lock_order not in ("same", "opposite"):
        return jsonify({"error": "lock_order 只能是 same 或 opposite"}), 400

    try:
        lock_timeout_ms = max(100, min(600000, int(payload.get("lock_timeout_ms", 15000))))
        deadlock_timeout_ms = max(50, min(60000, int(payload.get("deadlock_timeout_ms", 1000))))
        stagger_ms = max(0, min(10000, int(payload.get("stagger_ms", 1200))))
        hard_timeout_s = max(5.0, min(300.0, float(payload.get("hard_timeout_s", 30.0))))
        retry_deadlock = bool(payload.get("retry_deadlock", False))
    except (TypeError, ValueError):
        return jsonify({"error": "参数格式不正确"}), 400

    with _manager_lock:
        if _active_run is not None and _active_run.status == "running":
            return jsonify({"error": "已有一轮实验在运行，请先取消或等待结束",
                            "run_id": _active_run.run_id}), 409
        run = Run(
            run_id=uuid.uuid4().hex[:12],
            lock_order=lock_order,
            lock_timeout_ms=lock_timeout_ms,
            deadlock_timeout_ms=deadlock_timeout_ms,
            stagger_ms=stagger_ms,
            hard_timeout_s=hard_timeout_s,
            retry_deadlock=retry_deadlock,
            workers={},
        )
        _active_run = run
        _runs[run.run_id] = run

    threading.Thread(target=run_supervisor, args=(run,), name="supervisor", daemon=True).start()
    return jsonify({"run_id": run.run_id}), 201


@app.route("/api/runs/<run_id>")
def get_run(run_id):
    run = _runs.get(run_id)
    if run is None:
        return jsonify({"error": "轮次不存在"}), 404
    return jsonify(run.public())


@app.route("/api/runs/<run_id>/cancel", methods=["POST"])
def cancel_run(run_id):
    run = _runs.get(run_id)
    if run is None:
        return jsonify({"error": "轮次不存在"}), 404
    # 受理取消后不再发起补做；已 BEGIN 未 COMMIT 的补做会回滚
    first = run.request_cancel("用户手动取消，正在释放本轮连接")
    if first:
        # 让被 lock_timeout 之外阻塞的语句也能尽快退出（含补做连接）
        with run.lock:
            pids = [pid for pid in run.conn_pids.values() if pid]
        for pid in pids:
            try:
                admin = connect("locklab-cancel")
                try:
                    with admin.cursor() as cur:
                        cur.execute("SELECT pg_cancel_backend(%s)", (pid,))
                    admin.commit()
                finally:
                    admin.close()
            except Exception as exc:  # noqa: BLE001
                log.warning("cancel failed for %s: %s", pid, exc)
    return jsonify({"ok": True})


@app.route("/api/runs")
def list_runs():
    items = [
        {
            "run_id": r.run_id,
            "lock_order": r.lock_order,
            "status": r.status,
            "created_at": r.created_at,
            "db_declared_deadlock": r.db_declared_deadlock,
            "deadlock_victim": r.deadlock_victim,
            "retry_status": r.retry.get("status"),
        }
        for r in sorted(_runs.values(), key=lambda x: x.created_at, reverse=True)
    ]
    return jsonify(items)


@app.route("/api/health")
def health():
    try:
        conn = connect("locklab-health")
        try:
            with conn.cursor() as cur:
                cur.execute("SELECT 1")
                cur.fetchone()
        finally:
            conn.close()
        return jsonify({"ok": True})
    except Exception as exc:  # noqa: BLE001
        return jsonify({"ok": False, "error": str(exc)}), 503


if __name__ == "__main__":
    app.run(host="0.0.0.0", port=8000, threaded=True)
