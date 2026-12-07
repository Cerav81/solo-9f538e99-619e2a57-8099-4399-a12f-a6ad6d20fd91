"""数据卷代次（volume epoch）管理：丢盘换空卷后的接管与分账。

背景
----
线上 Redis 的数据在一个可替换的数据卷上（Compose 命名卷 ``redis-data``，
容器内 ``/data``，备份台通过共享挂载读到 ``/live-data``）。线上丢盘并换上
**空卷**后：

- 空卷上没有任何卷标记，Redis 里 ``sample:seq`` 也从不存在 → 序号会自然从 1 开始；
- 值班员必须在备份页显式“接管空卷”，接管前 ``POST /api/records`` 与
  ``POST /api/seals`` 一律拒绝（``VOLUME_NOT_TAKEN_OVER``）；
- 普通重启（同一物理卷、Redis 进程重启）不改变卷身份，标记文件与 AOF 都在，
  台账继续使用原 ``volume_id``，序号接着发；
- 每次接管生成一个新的 ``volume_id``（新账套）。新旧卷同序号的回执在 SQLite
  中以 ``(volume_id, seq)`` 复合主键并存；恢复点 backup.json 记录取样时的
  ``volume_id``，校验只取该卷回执；升级前没有卷标记的旧备份按
  :data:`ledger.LEGACY_VOLUME_ID`（``legacy``）校验。

卷身份的物理锚点
----------------
``<LIVE_VOLUME_DIR>/backupconsole-volume.json`` 标记文件写在 Redis 数据卷根目录
（与 ``appendonlydir/`` 同级），由备份台在接管/首次登记时原子写入。它随卷存活、
随旧卷丢失；Web 重启、Redis 普通重启都不影响它。另有 Redis 键
``backupconsole:volume_id`` 作为辅助身份（随 AOF 持久化），标记文件丢失时可据
此回写修复。

接管幂等（并发 / 中断重试）
--------------------------
- 进程内 ``RLock`` + ``DATA_DIR/takeover.lock`` 的 ``fcntl`` 排他锁串行化接管；
- 以“卷目录指纹（st_dev:st_ino）”为键在 SQLite ``takeover_intents`` 落接管意向：
  同一空卷的并发提交或 Web 中途重启后的重试，都复用同一个 ``volume_id``，
  不会开出第二套账；卷标记文件的原子 rename 是最终物理认领凭证。
"""
import fcntl
import json
import os
import sys
import threading
import uuid
from pathlib import Path

import redis

from . import config, redis_ops
from .faults import faults
from .ledger import LEGACY_VOLUME_ID, now_iso

# Redis 内的卷身份辅助键（不属于 sample:* 业务键，不参与截点对齐）。
VOLUME_KEY = "backupconsole:volume_id"
TAKEN_OVER_AT_KEY = "backupconsole:volume_taken_over_at"

# 卷状态
STATE_ACTIVE = "active"                    # 当前物理卷已登记/已接管，可写入可封存
STATE_AWAITING = "awaiting_takeover"        # 已登记过账套，但当前是无标记空卷
STATE_UNCLAIMED_NONEMPTY = "unclaimed_nonempty"  # 无标记但卷上有 AOF/数据，需人工确认
STATE_UNKNOWN = "unknown"


class VolumeGuardError(RuntimeError):
    """卷状态不允许该操作（路由层映射为 HTTP 错误）。"""

    code = "VOLUME_GUARD_ERROR"
    http_status = 409

    def __init__(self, message: str, state: dict = None):
        super().__init__(message)
        self.state = state


class VolumeNotTakenOver(VolumeGuardError):
    code = "VOLUME_NOT_TAKEN_OVER"
    http_status = 409


class VolumeUnclaimedNonEmpty(VolumeGuardError):
    code = "VOLUME_UNCLAIMED_NONEMPTY"
    http_status = 409


class VolumeNonEmptyConfirmRequired(VolumeGuardError):
    code = "VOLUME_NONEMPTY_CONFIRM_REQUIRED"
    http_status = 409


class TakeoverInterrupted(VolumeGuardError):
    """接管意向已落库但卷标记尚未写完时被故障钩子/进程崩溃打断。"""

    code = "TAKEOVER_INTERRUPTED"
    http_status = 500


class VolumeSwitchError(RuntimeError):
    """封存受理后线上卷身份与受理卷不一致：封存必须明确失败，不得归到新卷。"""


def _compact_ts() -> str:
    from datetime import datetime

    return datetime.now().strftime("%Y%m%d-%H%M%S")


class VolumeManager:
    def __init__(self, ledger):
        self.ledger = ledger
        self._lock = threading.RLock()
        self.volume_dir: Path = config.LIVE_VOLUME_DIR
        self.marker_path: Path = self.volume_dir / config.VOLUME_MARKER_NAME
        self.lock_path: Path = config.DATA_DIR / "takeover.lock"

    # ------------------------------------------------------------- 基础工具

    def fingerprint(self) -> str:
        """卷目录的设备/inode 指纹：同一挂载卷在 Web 重启后保持不变。"""
        st = self.volume_dir.stat()
        return f"{st.st_dev}:{st.st_ino}"

    def read_marker(self):
        try:
            with open(self.marker_path, "r", encoding="utf-8") as handle:
                data = json.load(handle)
            if isinstance(data, dict) and str(data.get("volume_id") or "").strip():
                return data
        except (OSError, json.JSONDecodeError):
            return None
        return None

    def _atomic_write_marker(self, payload: dict) -> None:
        self.volume_dir.mkdir(parents=True, exist_ok=True)
        tmp = self.marker_path.with_name(
            f"{self.marker_path.name}.tmp-{os.getpid()}-{uuid.uuid4().hex[:6]}"
        )
        with open(tmp, "w", encoding="utf-8") as handle:
            json.dump(payload, handle, ensure_ascii=False, indent=2)
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(tmp, self.marker_path)
        # 目录项落盘，降低掉电/容器异常后标记丢失的概率。
        try:
            dir_fd = os.open(str(self.volume_dir), os.O_RDONLY)
            try:
                os.fsync(dir_fd)
            finally:
                os.close(dir_fd)
        except OSError:
            pass

    def _stamp_redis_identity(self, volume_id: str, taken_at: str) -> None:
        """把卷身份写入线上 Redis（随 AOF 持久化的辅助锚点）；失败不致命。"""
        client = redis_ops.make_client()
        try:
            if redis_ops.ping(client):
                pipe = client.pipeline()
                pipe.set(VOLUME_KEY, volume_id)
                pipe.set(TAKEN_OVER_AT_KEY, taken_at)
                pipe.execute()
        finally:
            client.close()

    def _looks_empty(self, client, reachable: bool) -> bool:
        """物理卷是否像“刚换上的空卷”。

        注意 Redis 7 即使在全新空目录上开启 MP-AOF，也会生成 manifest +
        一个约 89B 的空 RDB 前导 base + 0B incr，所以“清单/文件存在”不能证明
        有业务数据。可达时以 Redis 业务键（sample:seq / sample:rec:* /
        卷身份键）为准；不可达时才用数据文件总大小做保守兜底。
        """
        if reachable and client is not None:
            try:
                if redis_ops.latest_seq(client) > 0:
                    return False
                if client.exists(VOLUME_KEY):
                    return False
                for _key in client.scan_iter(
                    match=redis_ops.RECORD_PREFIX + "*", count=100
                ):
                    return False
                return True
            except redis.RedisError:
                pass

        aof_dir = self.volume_dir / "appendonlydir"
        manifest = aof_dir / "appendonly.aof.manifest"
        if not manifest.is_file():
            return True
        try:
            total = 0
            for path in aof_dir.iterdir():
                if path.is_file() and (
                    path.name.endswith(".base.rdb") or path.name.endswith(".incr.aof")
                ):
                    total += path.stat().st_size
            # 全新空卷的空 RDB 前导约 89 字节；超过即认为含数据（fail-closed）。
            return total < 256
        except OSError:
            return False

    # ------------------------------------------------------------- 状态巡检

    def inspect(self, client=None) -> dict:
        """解析当前线上物理卷的状态（每次请求/封存取样时实时判定，不长期缓存）。"""
        own_client = False
        if client is None:
            client = redis_ops.make_client()
            own_client = True
        try:
            reachable = redis_ops.ping(client)
            redis_vid = None
            seq = None
            empty_by_redis = None
            if reachable:
                try:
                    redis_vid = client.get(VOLUME_KEY)
                    seq = redis_ops.latest_seq(client)
                    empty_by_redis = self._looks_empty(client, True)
                except redis.RedisError:
                    reachable = False

            marker = self.read_marker()
            marker_vid = marker.get("volume_id") if marker else None
            live_vid = marker_vid or redis_vid

            state = {
                "state": STATE_UNKNOWN,
                "volume_dir": str(self.volume_dir),
                "marker_path": str(self.marker_path),
                "marker": marker,
                "live_volume_id": live_vid,
                "marker_volume_id": marker_vid,
                "redis_volume_id": redis_vid,
                "redis_reachable": reachable,
                "live_sample_seq": seq,
                "active_volume_id": self.ledger.get_meta("active_volume_id"),
                "legacy_bootstrapped": self.ledger.get_meta("legacy_bootstrapped") == "1",
                "empty": empty_by_redis,
                "bootstrapped": False,
                "marker_restored": False,
                "reconciled_active": False,
                "volumes": self.ledger.list_volumes(),
                "intents": self.ledger.list_intents(),
            }

            # 1) 卷根标记文件存在：这是该物理卷的权威认领凭证。
            if marker_vid:
                self._ensure_volume_row(
                    marker_vid,
                    kind=marker.get("kind", "takeover"),
                    fingerprint=marker.get("fingerprint"),
                    label=marker.get("label"),
                    marker_uuid=marker.get("marker_uuid"),
                    taken_over_at=marker.get("created_at"),
                )
                active = state["active_volume_id"]
                if active != marker_vid:
                    self.ledger.set_meta("active_volume_id", marker_vid)
                    state["active_volume_id"] = marker_vid
                    state["reconciled_active"] = True
                state["state"] = STATE_ACTIVE
                return state

            # 2) 标记文件丢失但 Redis 身份键还在（同卷）：回写标记修复。
            if redis_vid:
                marker_payload = {
                    "volume_id": redis_vid,
                    "kind": "legacy" if redis_vid == LEGACY_VOLUME_ID else "takeover",
                    "fingerprint": self._safe_fingerprint(),
                    "marker_uuid": uuid.uuid4().hex,
                    "created_at": now_iso(),
                    "origin": "redis-key-reconcile",
                    "label": "由 Redis 卷身份键恢复的卷标记",
                }
                self._atomic_write_marker(marker_payload)
                self._ensure_volume_row(
                    redis_vid,
                    kind=marker_payload["kind"],
                    fingerprint=marker_payload["fingerprint"],
                    label=marker_payload["label"],
                    marker_uuid=marker_payload["marker_uuid"],
                    taken_over_at=marker_payload["created_at"],
                )
                active = state["active_volume_id"]
                if active != redis_vid:
                    self.ledger.set_meta("active_volume_id", redis_vid)
                    state["active_volume_id"] = redis_vid
                    state["reconciled_active"] = True
                state["marker"] = marker_payload
                state["marker_volume_id"] = redis_vid
                state["live_volume_id"] = redis_vid
                state["marker_restored"] = True
                state["state"] = STATE_ACTIVE
                return state

            # 3) 物理卷上没有任何身份标记。先用文件系统补一次空卷判定
            #    （Redis 不可达时仍可据清单/目录判断）。
            if state["empty"] is None:
                state["empty"] = self._looks_empty(None, False)

            # 3a) 升级/首次部署：台账里的原始账套尚未在物理卷上补过标记，
            #     或全新台账第一次巡检 —— 把当前卷登记为 legacy 原始卷，
            #     保证旧回执/无卷标记旧备份与连续写入不断账。
            if not state["legacy_bootstrapped"] and state["active_volume_id"] in (
                None,
                LEGACY_VOLUME_ID,
            ):
                return self._bootstrap_legacy(state, reachable)

            # 3b) 原卷早已登记过标记（或当前活跃的是接管卷），现在物理卷无标记：
            #     这就是“丢盘换空卷”后的待接管窗口（非空则要求人工确认）。
            if state["empty"]:
                state["state"] = STATE_AWAITING
            else:
                state["state"] = STATE_UNCLAIMED_NONEMPTY
            return state
        except OSError as exc:
            state["state"] = STATE_UNKNOWN
            state["error"] = f"{type(exc).__name__}: {exc}"
            return state
        finally:
            if own_client:
                client.close()

    def _safe_fingerprint(self):
        try:
            return self.fingerprint()
        except OSError:
            return None

    def _ensure_volume_row(self, vid, kind="takeover", fingerprint=None,
                           label=None, marker_uuid=None, taken_over_at=None):
        existing = self.ledger.get_volume(vid)
        if existing is None:
            self.ledger.upsert_volume(
                vid, kind=kind, status="active", fingerprint=fingerprint,
                label=label, marker_uuid=marker_uuid,
                created_at=now_iso(), taken_over_at=taken_over_at or now_iso(),
            )
        else:
            self.ledger.upsert_volume(
                vid, kind=kind, status="active", fingerprint=fingerprint,
                label=label, marker_uuid=marker_uuid,
                taken_over_at=taken_over_at,
            )

    def _bootstrap_legacy(self, state: dict, reachable: bool) -> dict:
        """把当前在线卷登记为原始账套 legacy（升级兼容 / 首次初始化）。"""
        vid = LEGACY_VOLUME_ID
        taken_at = now_iso()
        fp = self._safe_fingerprint()
        marker_payload = {
            "volume_id": vid,
            "kind": "legacy",
            "fingerprint": fp,
            "marker_uuid": uuid.uuid4().hex,
            "created_at": taken_at,
            "origin": "upgrade-bootstrap",
            "label": "原始数据卷（升级前旧回执/旧备份所属账套）",
        }
        self._atomic_write_marker(marker_payload)
        self.ledger.upsert_volume(
            vid, kind="legacy", status="active", fingerprint=fp,
            label=marker_payload["label"], marker_uuid=marker_payload["marker_uuid"],
            created_at=taken_at, taken_over_at=taken_at,
            note="升级兼容：首次巡检时把在线原卷补登记为 legacy",
        )
        self.ledger.set_meta("active_volume_id", vid)
        self.ledger.set_meta("legacy_bootstrapped", "1")
        if reachable:
            try:
                self._stamp_redis_identity(vid, taken_at)
            except Exception:
                pass
        state.update(
            state=STATE_ACTIVE,
            marker=marker_payload,
            marker_volume_id=vid,
            live_volume_id=vid,
            active_volume_id=vid,
            legacy_bootstrapped=True,
            bootstrapped=True,
        )
        return state

    # ------------------------------------------------------------- 写入门禁

    def guard_writable(self, client=None) -> dict:
        """追加/封存受理前调用；非 active 卷状态一律拒绝（fail-closed）。"""
        state = self.inspect(client)
        if state.get("state") == STATE_ACTIVE and state.get("live_volume_id"):
            return state
        if state.get("state") == STATE_UNCLAIMED_NONEMPTY:
            raise VolumeUnclaimedNonEmpty(
                "当前线上卷没有卷标记且目录中存在 AOF/数据：为避免与原账串号，"
                "请先人工确认该卷身份，再在接管时勾选“确认该卷为空白替换卷”。",
                state,
            )
        if state.get("state") == STATE_AWAITING:
            raise VolumeNotTakenOver(
                "线上 Redis 已更换为未接管的空卷：接管前禁止追加记录与封存。"
                "请在备份页顶部“数据卷接管”卡片点击“接管空卷”，新账套将从序号 1 重新发号。",
                state,
            )
        raise VolumeNotTakenOver(
            f"当前卷状态为 {state.get('state')}，暂不受理追加与封存"
            f"（{state.get('error') or '卷身份无法确认'}）。",
            state,
        )

    def assert_same_volume(self, pinned_volume_id: str, client=None) -> dict:
        """封存执行期核对：线上卷必须仍是受理时绑定的那个卷，否则明确失败。"""
        state = self.inspect(client)
        if (
            state.get("state") != STATE_ACTIVE
            or state.get("live_volume_id") != pinned_volume_id
        ):
            raise VolumeSwitchError(
                f"封存受理后线上卷身份已变化（受理账套={pinned_volume_id}，"
                f"当前状态={state.get('state')}，当前卷={state.get('live_volume_id')}）；"
                f"本次封存只能归到原卷或明确失败，已终止且不替换 current。"
            )
        return state

    # ------------------------------------------------------------- 接管

    def status(self) -> dict:
        return self.inspect()

    def takeover(self, body: dict = None) -> dict:
        """接管当前物理空卷，建立（或复用）一套新账。幂等、可并发、可中断重试。"""
        body = body or {}
        confirm_nonempty = bool(body.get("confirm_nonempty"))

        with self._lock:
            self.lock_path.parent.mkdir(parents=True, exist_ok=True)
            lock_file = open(self.lock_path, "w", encoding="utf-8")
            try:
                # 跨进程互斥（单 worker 部署下主要靠进程内锁；此锁保证
                # 测试中“Web 重启后新旧进程”等场景也不会并发开两套账）。
                fcntl.flock(lock_file.fileno(), fcntl.LOCK_EX)

                # 串行后重新巡检：可能已被另一个并发请求/上一次重试接管。
                current = self.inspect()
                if current.get("state") == STATE_ACTIVE and current.get("live_volume_id"):
                    vid = current["live_volume_id"]
                    return {
                        "volume": current,
                        "takeover": {
                            "volume_id": vid,
                            "already": True,
                            "resumed": False,
                            "fingerprint": (current.get("marker") or {}).get("fingerprint"),
                            "message": f"该空卷已由账套 {vid} 接管，并发/重复提交收敛为同一账套。",
                        },
                    }

                fp = self.fingerprint()
                intent = self.ledger.get_intent(fp)
                resumed = False
                if intent is not None and intent.get("volume_id"):
                    # 同一空卷的中断重试 / 并发收敛：复用意向中的 volume_id，
                    # 绝不新建第二套账。
                    vid = intent["volume_id"]
                    resumed = True
                    self.ledger.upsert_intent(fp, vid, intent.get("status", "prepared"))
                    self.ledger.upsert_volume(
                        vid, kind="takeover", status="taking_over", fingerprint=fp
                    )
                else:
                    vid = f"vol-{_compact_ts()}-{uuid.uuid4().hex[:6]}"
                    self.ledger.upsert_intent(fp, vid, "prepared")
                    self.ledger.upsert_volume(
                        vid,
                        kind="takeover",
                        status="taking_over",
                        fingerprint=fp,
                        label=f"接管空卷 {now_iso()}",
                        created_at=now_iso(),
                    )
                    self.ledger.set_meta("active_volume_id", vid)

                # 无标记但卷非空时，必须由操作员显式确认，防止把有数据的卷当空卷重发号。
                if current.get("state") == STATE_UNCLAIMED_NONEMPTY and not confirm_nonempty:
                    raise VolumeNonEmptyConfirmRequired(
                        "检测到该卷并非空卷（存在 AOF 清单或序号数据）。"
                        "如确认这是丢盘后换上的替换卷，请勾选确认后再次提交接管。",
                        current,
                    )

                # 故障注入 / 测试钩子：模拟“意向已落库、卷标记尚未写”的 Web 中断。
                if faults.maybe_takeover_interrupt():
                    raise TakeoverInterrupted(
                        "故障注入：接管意向已持久化（volume_id="
                        f"{vid}，fingerprint={fp}），但卷标记尚未写入；"
                        "Web 重启或重试本接口将复用同一账套。",
                        {"intent": {"fingerprint": fp, "volume_id": vid, "status": "prepared"}},
                    )
                if config.TAKEOVER_CRASH_AFTER_INTENT:
                    sys.stdout.flush()
                    sys.stderr.flush()
                    os._exit(7)

                taken_at = now_iso()
                marker_payload = {
                    "volume_id": vid,
                    "kind": "takeover",
                    "fingerprint": fp,
                    "marker_uuid": uuid.uuid4().hex,
                    "created_at": taken_at,
                    "origin": "operator-takeover",
                    "label": f"值班员接管空卷（{taken_at}），序号从 1 重新发号",
                }
                self._atomic_write_marker(marker_payload)

                # Redis 辅助身份键（best-effort；权威锚点是卷上标记文件）。
                try:
                    self._stamp_redis_identity(vid, taken_at)
                except Exception:
                    pass

                self.ledger.mark_intent_claimed(fp)
                self.ledger.upsert_volume(
                    vid,
                    kind="takeover",
                    status="active",
                    fingerprint=fp,
                    label=marker_payload["label"],
                    marker_uuid=marker_payload["marker_uuid"],
                    taken_over_at=taken_at,
                )
                self.ledger.set_meta("active_volume_id", vid)

                final_state = self.inspect()
                return {
                    "volume": final_state,
                    "takeover": {
                        "volume_id": vid,
                        "already": False,
                        "resumed": resumed,
                        "fingerprint": fp,
                        "marker": marker_payload,
                        "seq_restart_from": 1,
                        "message": (
                            f"空卷接管完成：新账套 {vid} 已启用，序号从 1 重新发号；"
                            "旧卷回执与恢复点按原卷保留。"
                        ),
                    },
                }
            finally:
                try:
                    fcntl.flock(lock_file.fileno(), fcntl.LOCK_UN)
                except OSError:
                    pass
                lock_file.close()
