"""Flask 侧写入回执台账（SQLite），按“数据卷账套（volume_id）”分账。

每条样例记录在 Redis 中原子写入的同时，把“最终落库的 JSON 载荷”和服务端
等候时间记入台账。封存后的独立 Redis 校验会把恢复出的记录与**取样时所属卷**
的回执逐序号比对，因此校验不依赖线上 Redis（封存期间线上仍在写入也不影响截点判定）。

卷代次语义：
- ``legacy`` 是升级前（没有卷标记功能）就存在的原始账套：旧 receipts 迁移到
  该 volume_id，旧 backup.json 没有 volume_id 字段时也一律按该卷校验。
- 值班员对“丢盘后换上的空卷”执行接管后，会得到新的 ``vol-...`` 账套，
  序号从 1 重新发号；新旧卷即使出现相同序号，也以 ``(volume_id, seq)``
  复合主键各自保留回执，互不覆盖。
"""
import hashlib
import sqlite3
import threading
from datetime import datetime

# 升级前没有卷标记的旧备份 / 旧回执统一归属的原始卷 ID。
LEGACY_VOLUME_ID = "legacy"


def now_iso() -> str:
    """本地时区 ISO8601 毫秒时间戳。"""
    return datetime.now().astimezone().isoformat(timespec="milliseconds")


def sha256_text(text: str) -> str:
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


class Ledger:
    def __init__(self, path):
        self.path = str(path)
        self._lock = threading.RLock()
        self._conn = sqlite3.connect(self.path, check_same_thread=False)
        self._conn.row_factory = sqlite3.Row
        self._init_schema()

    # ------------------------------------------------------------------ schema

    def _table_columns(self, table: str) -> set:
        rows = self._conn.execute(f"PRAGMA table_info({table})").fetchall()
        return {r["name"] for r in rows}

    def _init_schema(self) -> None:
        with self._lock:
            self._conn.executescript(
                """
                CREATE TABLE IF NOT EXISTS receipts (
                    volume_id      TEXT NOT NULL DEFAULT 'legacy',
                    seq            INTEGER NOT NULL,
                    message        TEXT NOT NULL,
                    payload_json   TEXT NOT NULL,
                    payload_sha256 TEXT NOT NULL,
                    created_at     TEXT NOT NULL,
                    created_ts     REAL NOT NULL,
                    wait_ms        REAL NOT NULL,
                    PRIMARY KEY (volume_id, seq)
                );
                CREATE TABLE IF NOT EXISTS seals (
                    seal_id      TEXT PRIMARY KEY,
                    volume_id    TEXT NOT NULL DEFAULT 'legacy',
                    cutoff       INTEGER,
                    status       TEXT NOT NULL,
                    created_at   TEXT NOT NULL,
                    finished_at  TEXT
                );
                CREATE TABLE IF NOT EXISTS volumes (
                    volume_id      TEXT PRIMARY KEY,
                    kind           TEXT NOT NULL DEFAULT 'takeover',
                    status         TEXT NOT NULL DEFAULT 'active',
                    fingerprint    TEXT,
                    label          TEXT,
                    marker_uuid    TEXT,
                    created_at     TEXT NOT NULL,
                    taken_over_at  TEXT,
                    note           TEXT
                );
                CREATE TABLE IF NOT EXISTS meta (
                    key   TEXT PRIMARY KEY,
                    value TEXT NOT NULL
                );
                CREATE TABLE IF NOT EXISTS takeover_intents (
                    fingerprint  TEXT PRIMARY KEY,
                    volume_id    TEXT NOT NULL,
                    status       TEXT NOT NULL,
                    created_at   TEXT NOT NULL,
                    updated_at   TEXT NOT NULL
                );
                """
            )
            self._migrate_legacy_receipts()
            self._migrate_seals_volume()
            self._conn.commit()

    def _migrate_legacy_receipts(self) -> None:
        """旧版 receipts 以 seq 为单列主键；迁移为 (volume_id, seq) 复合主键。

        旧库中的全部回执都是升级前原始卷的账，统一打上 LEGACY_VOLUME_ID。
        全新库直接就是新 schema，此函数检测到无旧结构时为空操作。
        """
        cols = self._table_columns("receipts")
        if "volume_id" in cols:
            return
        # 旧表结构：seq INTEGER PRIMARY KEY（可能还有 AUTOINCREMENT 语义无关）。
        self._conn.executescript(
            """
            CREATE TABLE receipts_new (
                volume_id      TEXT NOT NULL DEFAULT 'legacy',
                seq            INTEGER NOT NULL,
                message        TEXT NOT NULL,
                payload_json   TEXT NOT NULL,
                payload_sha256 TEXT NOT NULL,
                created_at     TEXT NOT NULL,
                created_ts     REAL NOT NULL,
                wait_ms        REAL NOT NULL,
                PRIMARY KEY (volume_id, seq)
            );
            INSERT INTO receipts_new
                (volume_id, seq, message, payload_json, payload_sha256,
                 created_at, created_ts, wait_ms)
            SELECT 'legacy', seq, message, payload_json, payload_sha256,
                   created_at, created_ts, wait_ms
            FROM receipts;
            DROP TABLE receipts;
            ALTER TABLE receipts_new RENAME TO receipts;
            """
        )
        # 旧台账意味着这是一次升级：当前活跃账套初始指向原始卷；
        # 但 legacy_bootstrapped 不置位 —— VolumeManager 首次巡检时会把
        # 卷标记补写到仍在服役的原始卷上（兼容“升级前没有卷标记”的现场）。
        self._conn.execute(
            "INSERT OR IGNORE INTO meta(key, value) VALUES ('active_volume_id', ?)",
            (LEGACY_VOLUME_ID,),
        )

    def _migrate_seals_volume(self) -> None:
        cols = self._table_columns("seals")
        if "volume_id" not in cols:
            self._conn.execute(
                "ALTER TABLE seals ADD COLUMN volume_id TEXT NOT NULL DEFAULT 'legacy'"
            )

    # ------------------------------------------------------------------ meta

    def get_meta(self, key: str, default=None):
        with self._lock:
            row = self._conn.execute(
                "SELECT value FROM meta WHERE key = ?", (key,)
            ).fetchone()
        return row["value"] if row else default

    def set_meta(self, key: str, value: str) -> None:
        with self._lock:
            self._conn.execute(
                "INSERT INTO meta(key, value) VALUES (?, ?) "
                "ON CONFLICT(key) DO UPDATE SET value = excluded.value",
                (key, str(value)),
            )
            self._conn.commit()

    # ------------------------------------------------------------------ volumes

    def upsert_volume(
        self,
        volume_id: str,
        kind: str = "takeover",
        status: str = "active",
        fingerprint: str = None,
        label: str = None,
        marker_uuid: str = None,
        created_at: str = None,
        taken_over_at: str = None,
        note: str = None,
    ) -> None:
        with self._lock:
            self._conn.execute(
                """
                INSERT INTO volumes
                    (volume_id, kind, status, fingerprint, label, marker_uuid,
                     created_at, taken_over_at, note)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(volume_id) DO UPDATE SET
                    kind = excluded.kind,
                    status = excluded.status,
                    fingerprint = COALESCE(excluded.fingerprint, volumes.fingerprint),
                    label = COALESCE(excluded.label, volumes.label),
                    marker_uuid = COALESCE(excluded.marker_uuid, volumes.marker_uuid),
                    taken_over_at = COALESCE(excluded.taken_over_at, volumes.taken_over_at),
                    note = COALESCE(excluded.note, volumes.note)
                """,
                (
                    volume_id, kind, status, fingerprint, label, marker_uuid,
                    created_at or now_iso(), taken_over_at, note,
                ),
            )
            self._conn.commit()

    def get_volume(self, volume_id: str):
        with self._lock:
            row = self._conn.execute(
                "SELECT * FROM volumes WHERE volume_id = ?", (volume_id,)
            ).fetchone()
        return dict(row) if row else None

    def list_volumes(self):
        with self._lock:
            rows = self._conn.execute(
                "SELECT * FROM volumes ORDER BY created_at ASC"
            ).fetchall()
        return [dict(r) for r in rows]

    def upsert_intent(self, fingerprint: str, volume_id: str, status: str) -> None:
        ts = now_iso()
        with self._lock:
            self._conn.execute(
                """
                INSERT INTO takeover_intents(fingerprint, volume_id, status, created_at, updated_at)
                VALUES (?, ?, ?, ?, ?)
                ON CONFLICT(fingerprint) DO UPDATE SET
                    volume_id = excluded.volume_id,
                    status = excluded.status,
                    updated_at = excluded.updated_at
                """,
                (fingerprint, volume_id, status, ts, ts),
            )
            self._conn.commit()

    def get_intent(self, fingerprint: str):
        with self._lock:
            row = self._conn.execute(
                "SELECT * FROM takeover_intents WHERE fingerprint = ?", (fingerprint,)
            ).fetchone()
        return dict(row) if row else None

    def list_intents(self):
        with self._lock:
            rows = self._conn.execute(
                "SELECT * FROM takeover_intents ORDER BY updated_at DESC"
            ).fetchall()
        return [dict(r) for r in rows]

    def mark_intent_claimed(self, fingerprint: str) -> None:
        with self._lock:
            self._conn.execute(
                "UPDATE takeover_intents SET status = 'claimed', updated_at = ? "
                "WHERE fingerprint = ?",
                (now_iso(), fingerprint),
            )
            self._conn.commit()

    # ------------------------------------------------------------------ receipts

    def add_receipt(
        self,
        volume_id: str,
        seq,
        message,
        payload_json,
        created_at,
        created_ts,
        wait_ms,
    ):
        digest = sha256_text(payload_json)
        with self._lock:
            self._conn.execute(
                """
                INSERT INTO receipts
                    (volume_id, seq, message, payload_json, payload_sha256,
                     created_at, created_ts, wait_ms)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(volume_id, seq) DO UPDATE SET
                    message = excluded.message,
                    payload_json = excluded.payload_json,
                    payload_sha256 = excluded.payload_sha256,
                    created_at = excluded.created_at,
                    created_ts = excluded.created_ts,
                    wait_ms = excluded.wait_ms
                """,
                (
                    volume_id or LEGACY_VOLUME_ID,
                    int(seq),
                    message,
                    payload_json,
                    digest,
                    created_at,
                    float(created_ts),
                    float(wait_ms),
                ),
            )
            self._conn.commit()
        return digest

    def receipts(self, limit=50, offset=0, volume_id=None):
        sql = (
            "SELECT volume_id, seq, message, payload_json, payload_sha256, "
            "created_at, created_ts, wait_ms FROM receipts"
        )
        args = []
        if volume_id:
            sql += " WHERE volume_id = ?"
            args.append(volume_id)
        # 按写入时间倒序（跨卷的“最近回执”）；同刻以 seq 兜底。
        sql += " ORDER BY created_ts DESC, seq DESC LIMIT ? OFFSET ?"
        args.extend((int(limit), int(offset)))
        with self._lock:
            rows = self._conn.execute(sql, args).fetchall()
        out = []
        for r in rows:
            out.append(
                {
                    "volume_id": r["volume_id"],
                    "seq": r["seq"],
                    "message": r["message"],
                    "payload_json": r["payload_json"],
                    "payload_sha256": r["payload_sha256"],
                    "created_at": r["created_at"],
                    "wait_ms": round(r["wait_ms"], 2),
                }
            )
        return out

    def receipt_count(self, volume_id=None) -> int:
        with self._lock:
            if volume_id:
                row = self._conn.execute(
                    "SELECT COUNT(*) FROM receipts WHERE volume_id = ?", (volume_id,)
                ).fetchone()
            else:
                row = self._conn.execute("SELECT COUNT(*) FROM receipts").fetchone()
        return row[0]

    def max_seq(self, volume_id=None):
        with self._lock:
            if volume_id:
                row = self._conn.execute(
                    "SELECT MAX(seq) FROM receipts WHERE volume_id = ?", (volume_id,)
                ).fetchone()
            else:
                row = self._conn.execute("SELECT MAX(seq) FROM receipts").fetchone()
        return row[0] or 0

    def payloads_up_to(self, cutoff: int, volume_id: str = LEGACY_VOLUME_ID) -> dict:
        """{seq: 最终载荷 JSON 字符串}，用于恢复后按“取样所属卷”逐字节比对。"""
        with self._lock:
            rows = self._conn.execute(
                "SELECT seq, payload_json FROM receipts "
                "WHERE volume_id = ? AND seq <= ? ORDER BY seq",
                (volume_id or LEGACY_VOLUME_ID, int(cutoff)),
            ).fetchall()
        return {r["seq"]: r["payload_json"] for r in rows}

    # ------------------------------------------------------------------ seals

    def record_seal(
        self, seal_id, cutoff, status, created_at, finished_at=None,
        volume_id: str = LEGACY_VOLUME_ID,
    ):
        with self._lock:
            self._conn.execute(
                """
                INSERT INTO seals (seal_id, volume_id, cutoff, status, created_at, finished_at)
                VALUES (?, ?, ?, ?, ?, ?)
                ON CONFLICT(seal_id) DO UPDATE SET
                    volume_id = excluded.volume_id,
                    cutoff = excluded.cutoff,
                    status = excluded.status,
                    finished_at = excluded.finished_at
                """,
                (
                    seal_id,
                    volume_id or LEGACY_VOLUME_ID,
                    cutoff,
                    status,
                    created_at,
                    finished_at,
                ),
            )
            self._conn.commit()

    def list_seals(self, limit=50):
        with self._lock:
            rows = self._conn.execute(
                "SELECT seal_id, volume_id, cutoff, status, created_at, finished_at "
                "FROM seals ORDER BY created_at DESC LIMIT ?",
                (int(limit),),
            ).fetchall()
        return [dict(r) for r in rows]

    def close(self) -> None:
        with self._lock:
            self._conn.close()
