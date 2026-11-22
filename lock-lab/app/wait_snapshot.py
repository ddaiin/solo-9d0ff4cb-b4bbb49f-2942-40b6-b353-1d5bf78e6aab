"""对 v_lock_waits 视图与 inventory 表的只读查询封装。"""

# 与应用同事务写入的提交凭据表；应用启动时幂等补建，兼容已存在的旧数据卷
ENSURE_COMMIT_LOG_SQL = """
CREATE TABLE IF NOT EXISTS transfer_commit_log (
    run_id        TEXT        NOT NULL,
    transfer_key  TEXT        NOT NULL,
    transfer_id   TEXT        NOT NULL,
    xid           BIGINT      NOT NULL,
    from_location TEXT        NOT NULL,
    to_location   TEXT        NOT NULL,
    qty           INTEGER     NOT NULL,
    recorded_at   TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (run_id, transfer_key)
);
CREATE INDEX IF NOT EXISTS transfer_commit_log_xid_idx
    ON transfer_commit_log (xid)
"""


def ensure_schema(conn) -> None:
    """幂等建表；已有数据卷（init.sql 只在首次初始化执行）也能补上提交凭据表。"""
    with conn.cursor() as cur:
        cur.execute(ENSURE_COMMIT_LOG_SQL)
    conn.commit()


WAIT_SQL = """
SELECT
    blocked_pid,
    blocked_app,
    blocked_state,
    blocked_query,
    blocking_pid,
    blocking_app,
    blocking_state,
    blocking_query,
    lock_type,
    lock_mode,
    COALESCE(relation_name, ''),
    COALESCE(waited_location, ''),
    COALESCE(EXTRACT(EPOCH FROM wait_duration), 0)
FROM v_lock_waits
ORDER BY blocked_app, lock_type
"""


def fetch_lock_waits(conn) -> list[dict]:
    """返回当前数据库里真实存在的等待边（空列表 = 当前无人等待）。"""
    with conn.cursor() as cur:
        cur.execute(WAIT_SQL)
        rows = cur.fetchall()
    edges = []
    for r in rows:
        edges.append({
            "blocked_pid": r[0],
            "blocked_app": r[1],
            "blocked_state": r[2],
            "blocked_query": r[3],
            "blocking_pid": r[4],
            "blocking_app": r[5],
            "blocking_state": r[6],
            "blocking_query": r[7],
            "lock_type": r[8],
            "lock_mode": r[9],
            "relation": r[10],
            "waited_location": r[11],
            "wait_seconds": round(float(r[12]), 3),
            "location_source": "pg_locks",
        })
    return edges


COMMIT_CREDENTIAL_SQL = """
SELECT transfer_id, xid, recorded_at
FROM transfer_commit_log
WHERE run_id = %s AND transfer_key = %s
"""

TXID_STATUS_SQL = "SELECT txid_status(%s)"

SESSION_STILL_ALIVE_SQL = """
SELECT EXISTS (
    SELECT 1 FROM pg_stat_activity
    WHERE pid = %s AND application_name = %s
)
"""


def fetch_commit_credential(conn, run_id: str, transfer_key: str) -> dict | None:
    """
    只读查询某轮某笔调拨的提交凭据。

    凭据行与库存变更在同一个事务里写入，因此“有行”= 事务确实提交；
    “无行”本身还不能判定回滚（COMMIT 确认可能丢失），需再结合事务状态。
    """
    with conn.cursor() as cur:
        cur.execute(COMMIT_CREDENTIAL_SQL, (run_id, transfer_key))
        row = cur.fetchone()
    if row is None:
        return None
    return {
        "transfer_id": row[0],
        "xid": int(row[1]),
        "recorded_at": row[2].isoformat() if row[2] else None,
    }


def fetch_txid_status(conn, xid: int) -> str | None:
    """
    只读查询 64 位事务号的最终状态：committed / aborted / in progress / NULL。
    NULL 表示事务号过旧或超出可查范围，不能据此断言任何结局。
    """
    with conn.cursor() as cur:
        cur.execute(TXID_STATUS_SQL, (xid,))
        row = cur.fetchone()
    return row[0] if row else None


def session_still_alive(conn, pid: int, app_name: str) -> bool:
    """
    只读核查原事务所在的后端会话是否还在。
    用于“找不到提交凭据”时判断原事务是否确实已结束：
    会话仍在这个 pid+application_name 上，就不能判回滚。
    """
    with conn.cursor() as cur:
        cur.execute(SESSION_STILL_ALIVE_SQL, (pid, app_name))
        return bool(cur.fetchone()[0])


def fetch_inventory(conn) -> list[dict]:
    with conn.cursor() as cur:
        cur.execute(
            "SELECT location_id, product_code, qty_on_hand, updated_at "
            "FROM inventory ORDER BY location_id"
        )
        rows = cur.fetchall()
    return [
        {
            "location_id": r[0],
            "product_code": r[1],
            "qty_on_hand": r[2],
            "updated_at": r[3].isoformat() if r[3] else None,
        }
        for r in rows
    ]
