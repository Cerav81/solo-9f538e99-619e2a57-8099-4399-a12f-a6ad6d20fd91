#!/usr/bin/env python3
"""换卷竞态专项：封存已受理、正在捕获窗口内切换到空卷，封存必须明确失败且不替换 current。

复用 volume_e2e.py 的进程编排（同目录导入；仅标准库）。通过
SEAL_CAPTURE_DELAY_MS 把首次捕获前的等待拉长，在该窗口内执行
“停 Redis -> 改名旧卷目录 -> 新建空目录 -> 起新 Redis”，验证封存执行期的
卷身份核对（seal.py 每轮捕获前 assert_same_volume）把任务判失败，
失败 backup.json 仍归受理时的 legacy 卷，且不产生 verified 新点、门禁仍锁。

用法：python3 scripts/volume_switch_race.py [--workdir /tmp/rab-race]
退出码 0 表示竞态语义符合预期。
"""
import argparse
import os
import shutil
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
try:
    sys.stdout.reconfigure(encoding="utf-8")
except Exception:
    pass

import volume_e2e as ve  # noqa: E402


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--workdir", default="/tmp/rab-race")
    args = ap.parse_args()
    work = Path(args.workdir)
    shutil.rmtree(work, ignore_errors=True)
    (work / "logs").mkdir(parents=True)
    (work / "data").mkdir()
    (work / "backups").mkdir()
    (work / "live").mkdir()

    redis_port = ve.free_port()
    web_port = ve.free_port()
    recovery_port = ve.free_port()
    redis_bin = ve.default_redis_bin()
    redis_cli = Path(redis_bin).parent / "redis-cli"
    redis_lib = ve.default_redis_lib()

    # 让封存首次捕获在取样后等待 5s，留出确定性换卷窗口（Web 子进程继承该环境变量）。
    os.environ["SEAL_CAPTURE_DELAY_MS"] = "5000"

    redis = ve.RedisProc(redis_bin, redis_cli, redis_lib, redis_port,
                         work / "live", work / "logs" / "redis-a.log")
    web = ve.WebProc(Path("/workspace/.tools/pylibs") if Path("/workspace/.tools/pylibs").is_dir() else None,
                     work, redis_port, web_port, recovery_port,
                     redis_bin, redis_lib, log_name="web-race.log")
    try:
        assert redis.wait_ready(), "redis A 未就绪"
        assert web.wait_ready(60), "web 未健康"
        base = web.base

        st, status = ve.call("GET", "/api/status", base=base)
        vol = status.get("volume") or {}
        print(f"[setup] volume state={vol.get('state')} vid={vol.get('live_volume_id')}")
        assert vol.get("state") == "active" and vol.get("live_volume_id") == "legacy"

        receipt = ve.append(base, "race-before-switch-1")
        print(f"[setup] append seq={receipt['seq']} vol={receipt['volume_id']}")
        assert receipt["seq"] == 1 and receipt["volume_id"] == "legacy"

        st, d = ve.call("POST", "/api/seals", base=base)
        sid = d.get("seal_id")
        print(f"[setup] seal accepted: {sid} (st={st})")
        assert st == 202 and sid

        # 等到封存进入 capture 阶段（步骤 0 的卷核对与取样已完成）。
        job = {}
        for _ in range(80):
            _, j = ve.call("GET", f"/api/seals/{sid}", base=base)
            job = j.get("job") or {}
            if job.get("phase") == "capture":
                break
            time.sleep(0.15)
        print(f"[race] seal phase={job.get('phase')} attempt={job.get('attempt')} cutoff={job.get('cutoff')}")
        assert job.get("cutoff") == 1

        # 在捕获延迟窗口内换空卷（与 volume_e2e 相同的物理换卷手法）。
        redis.stop()
        shutil.move(str(work / "live"), str(work / "vol-a-saved"))
        (work / "live").mkdir()
        redis = ve.RedisProc(redis_bin, redis_cli, redis_lib, redis_port,
                             work / "live", work / "logs" / "redis-b.log")
        assert redis.wait_ready(), "redis B 未就绪"
        print("[race] 旧卷已改名保存，新空卷已在同端口启动")

        job = ve.wait_seal(base, sid, timeout=150)
        print(f"[result] seal status={job['status']} volume={job.get('volume_id')}")
        print(f"[result] error={job.get('error')}")
        assert job["status"] == "failed", "封存应当因换卷明确失败"
        assert job.get("volume_id") == "legacy", "受理卷必须仍是 legacy"
        assert ("卷身份" in (job.get("error") or "")) or ("已变化" in (job.get("error") or "")), \
            "失败原因应明确指向卷身份变化"

        meta_path = work / "backups" / sid / "backup.json"
        meta = json_load(meta_path)
        print(f"[result] backup.json status={meta.get('status')} volume={meta.get('volume_id')}")
        assert meta.get("status") == "failed" and meta.get("volume_id") == "legacy"
        assert not (work / "backups" / "current").exists() and \
            not (work / "backups" / "current").is_symlink(), "失败封存不得切换 current"

        st, d = ve.call("POST", "/api/records", {"message": "after-switch"}, base=base)
        print(f"[gate] post-switch append st={st} code={d.get('code')}")
        assert st == 409 and d.get("code") == "VOLUME_NOT_TAKEN_OVER"

        print("VOLUME_SWITCH_RACE_OK：受理中换卷的封存归原卷并明确失败，current 未动，门禁仍锁")
        return 0
    except AssertionError as exc:
        print(f"VOLUME_SWITCH_RACE_FAIL: {exc}")
        try:
            print((work / "logs" / "web-race.log").read_text(errors="replace")[-2000:])
        except OSError:
            pass
        return 1
    finally:
        web.stop()
        redis.stop()


def json_load(path):
    import json
    return json.loads(Path(path).read_text(encoding="utf-8"))


if __name__ == "__main__":
    sys.exit(main())
