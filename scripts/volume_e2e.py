#!/usr/bin/env python3
"""数据卷接管端到端自测（仅依赖 Python 标准库；会自行拉起真实 Redis 7 与同一套 Web 代码）。

覆盖任务要求的三类实测：
  A. 普通重启续账：同一数据卷重启 Redis 后序号继续（1..5），原账套回执/封存/旧备份校验不受影响；
  B. 换空卷后同号异值：停旧卷、换全新空目录卷并重启 Redis -> 接管前追加/封存/演练全部 409
     (VOLUME_NOT_TAKEN_OVER)；8 个并发接管只开出一个新账套；新卷序号从 1 开始，
     与旧卷 seq=1/2 同号异值的回执在 (volume_id, seq) 复合主键下各自保留；
     新卷封存按新卷回执校验通过，升级前无 volume_id 的旧备份按 legacy 卷回执仍校验通过；
  C. 接管中断重试：
     C1. 故障注入在“意向落库、标记未写”处中断 -> 重试复用同一 volume_id（resumed）；
     C2. 用 TAKEOVER_CRASH_AFTER_INTENT=1 让 Web 在同一窗口 os._exit(7)（真实 Web 重启），
         重启后再接管仍复用同一账套，同一空卷始终只有一套新账。

用法：
  python3 scripts/volume_e2e.py \
    [--redis-bin /tmp/redis7-x/usr/bin/redis-server] \
    [--redis-lib /tmp/redis7-x/usr/lib/x86_64-linux-gnu] \
    [--pylibs /workspace/.tools/pylibs] \
    [--workdir /tmp/rab-volume-e2e]
退出码：全部断言通过 0，否则 1。
"""
import argparse
import json
import os
import shutil
import signal
import socket
import sqlite3
import subprocess
import sys
import time
import urllib.error
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

try:
    sys.stdout.reconfigure(encoding="utf-8")
except Exception:
    pass

REPO = Path(__file__).resolve().parents[1]
WEB_DIR = REPO / "web"
SERVER_PY = WEB_DIR / "server.py"

results = []


def check(name, cond, detail=""):
    results.append((name, bool(cond), detail))
    print(f"[{'PASS' if cond else 'FAIL'}] {name}" + (f" -- {detail}" if (detail and not cond) else ""))
    return bool(cond)


def free_port():
    s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    s.bind(("127.0.0.1", 0))
    port = int(s.getsockname()[1])
    s.close()
    return port


def call(method, path, body=None, base="", timeout=120):
    url = base + path
    data = json.dumps(body, ensure_ascii=False).encode("utf-8") if body is not None else None
    req = urllib.request.Request(
        url, data=data, method=method,
        headers={"Content-Type": "application/json"},
    )
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            raw = resp.read().decode("utf-8")
            return resp.status, (json.loads(raw) if raw else {})
    except urllib.error.HTTPError as exc:
        raw = exc.read().decode("utf-8", "replace")
        try:
            payload = json.loads(raw)
        except json.JSONDecodeError:
            payload = {"raw": raw[:500]}
        return exc.code, payload
    except Exception as exc:  # 连接重置/进程退出等
        return 0, {"error": f"{type(exc).__name__}: {exc}"}


def wait_http(base, timeout=60, path="/api/health"):
    deadline = time.time() + timeout
    while time.time() < deadline:
        status, data = call("GET", path, base=base, timeout=5)
        if status == 200 and data.get("ok"):
            return data
        time.sleep(0.5)
    return None


def wait_redis_cli(cli, lib, port, timeout=25):
    env = os.environ.copy()
    if lib:
        env["LD_LIBRARY_PATH"] = f"{lib}:{env.get('LD_LIBRARY_PATH', '')}".rstrip(":")
    deadline = time.time() + timeout
    while time.time() < deadline:
        try:
            out = subprocess.run(
                [str(cli), "-h", "127.0.0.1", "-p", str(port), "ping"],
                capture_output=True, text=True, env=env, timeout=3,
            )
            if out.returncode == 0 and "PONG" in out.stdout:
                return True
        except Exception:
            pass
        time.sleep(0.4)
    return False


def redis_cli(cli, lib, port, *args, timeout=8):
    env = os.environ.copy()
    if lib:
        env["LD_LIBRARY_PATH"] = f"{lib}:{env.get('LD_LIBRARY_PATH', '')}".rstrip(":")
    proc = subprocess.run(
        [str(cli), "-h", "127.0.0.1", "-p", str(port), *args],
        capture_output=True, text=True, env=env, timeout=timeout,
    )
    return proc.returncode, proc.stdout.strip(), proc.stderr.strip()


class RedisProc:
    def __init__(self, bin_path, cli_path, lib, port, dir_, log_path):
        self.bin = Path(bin_path)
        self.cli = Path(cli_path)
        self.lib = lib
        self.port = port
        self.dir = Path(dir_)
        self.log = open(log_path, "wb")
        env = os.environ.copy()
        if lib:
            env["LD_LIBRARY_PATH"] = f"{lib}:{env.get('LD_LIBRARY_PATH', '')}".rstrip(":")
        args = [
            str(self.bin), "--port", str(port), "--bind", "127.0.0.1",
            "--dir", str(self.dir),
            "--appendonly", "yes", "--appenddirname", "appendonlydir",
            "--appendfsync", "everysec", "--save", "",
            "--auto-aof-rewrite-percentage", "0", "--protected-mode", "no",
            "--loglevel", "notice", "--daemonize", "no",
        ]
        self.proc = subprocess.Popen(
            args, stdout=self.log, stderr=subprocess.STDOUT,
            stdin=subprocess.DEVNULL, env=env, start_new_session=True,
        )

    def wait_ready(self, timeout=25):
        return wait_redis_cli(self.cli, self.lib, self.port, timeout)

    def stop(self):
        if self.proc.poll() is not None:
            self.log.close()
            return
        try:
            redis_cli(self.cli, self.lib, self.port, "shutdown", "nosave")
        except Exception:
            pass
        try:
            self.proc.wait(timeout=8)
        except subprocess.TimeoutExpired:
            try:
                os.killpg(os.getpgid(self.proc.pid), signal.SIGTERM)
                self.proc.wait(timeout=6)
            except Exception:
                try:
                    os.killpg(os.getpgid(self.proc.pid), signal.SIGKILL)
                except Exception:
                    pass
        try:
            self.log.close()
        except OSError:
            pass


class WebProc:
    def __init__(self, pylibs, work, redis_port, web_port, recovery_port,
                 redis_bin, redis_lib, crash_after_intent=False, log_name="web.log"):
        self.web_port = web_port
        self.log_path = work / "logs" / log_name
        self.log = open(self.log_path, "wb")
        env = os.environ.copy()
        extra_pp = str(pylibs) if pylibs else ""
        env["PYTHONPATH"] = ":".join(p for p in [extra_pp, env.get("PYTHONPATH", "")] if p)
        env.update({
            "TZ": "Asia/Shanghai",
            "REDIS_HOST": "127.0.0.1",
            "REDIS_PORT": str(redis_port),
            "REDIS_DB": "0",
            "LIVE_VOLUME_DIR": str(work / "live"),
            "LIVE_AOF_DIR": str(work / "live" / "appendonlydir"),
            "BACKUP_DIR": str(work / "backups"),
            "DATA_DIR": str(work / "data"),
            "REDIS_SERVER_BIN": str(redis_bin),
            "REDIS_LD_LIBRARY_PATH": str(redis_lib or ""),
            "RECOVERY_PORT": str(recovery_port),
            "PORT": str(web_port),
            "ENABLE_FAULT_INJECT": "1",
            "PYTHONUNBUFFERED": "1",
        })
        env.pop("TAKEOVER_CRASH_AFTER_INTENT", None)
        if crash_after_intent:
            env["TAKEOVER_CRASH_AFTER_INTENT"] = "1"
        self.proc = subprocess.Popen(
            [sys.executable, str(SERVER_PY)],
            cwd=str(WEB_DIR), stdout=self.log, stderr=subprocess.STDOUT,
            stdin=subprocess.DEVNULL, env=env, start_new_session=True,
        )

    @property
    def base(self):
        return f"http://127.0.0.1:{self.web_port}"

    def wait_ready(self, timeout=60):
        return wait_http(self.base, timeout)

    def stop(self):
        if self.proc.poll() is not None:
            self.log.close()
            return
        try:
            self.proc.terminate()
            self.proc.wait(timeout=10)
        except subprocess.TimeoutExpired:
            try:
                os.killpg(os.getpgid(self.proc.pid), signal.SIGKILL)
            except Exception:
                pass
        try:
            self.log.close()
        except OSError:
            pass


def wait_seal(base, seal_id, timeout=240):
    deadline = time.time() + timeout
    terminal = None
    while time.time() < deadline:
        _, data = call("GET", f"/api/seals/{seal_id}", base=base)
        job = data.get("job")
        if job and job.get("status") in ("succeeded", "failed"):
            terminal = job
            break
        time.sleep(0.7)
    if terminal:
        time.sleep(0.3)
        _, data = call("GET", f"/api/seals/{seal_id}", base=base)
        return data.get("job") or terminal
    return terminal


def append(base, message):
    status, data = call("POST", "/api/records", {"message": message}, base=base)
    assert status == 201, f"追加失败 status={status}: {data}"
    return data["receipt"]


def fp_of(path):
    st = Path(path).stat()
    return f"{st.st_dev}:{st.st_ino}"


def sqlite(work):
    conn = sqlite3.connect(str(work / "data" / "ledger.sqlite3"), timeout=10)
    conn.row_factory = sqlite3.Row
    return conn


def default_redis_bin():
    env_bin = os.environ.get("REDIS_SERVER_BIN")
    if env_bin and Path(env_bin).is_file():
        return env_bin
    found = shutil.which("redis-server")
    if found:
        return found
    local = Path("/tmp/redis7-x/usr/bin/redis-server")  # 本沙箱解压的 Debian redis 包
    return str(local) if local.is_file() else "redis-server"


def default_redis_lib():
    env_lib = os.environ.get("REDIS_LD_LIBRARY_PATH")
    if env_lib:
        return env_lib
    local_lib = Path("/tmp/redis7-x/usr/lib/x86_64-linux-gnu")  # 本沙箱解压 deb 的依赖库
    return str(local_lib) if local_lib.is_dir() else ""


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--redis-bin", default=default_redis_bin())
    ap.add_argument("--redis-lib", default=default_redis_lib())
    ap.add_argument("--pylibs", default="/workspace/.tools/pylibs")
    ap.add_argument("--workdir", default="/tmp/rab-volume-e2e")
    args = ap.parse_args()

    redis_bin = Path(args.redis_bin)
    cli_path = redis_bin.parent / "redis-cli"
    if not cli_path.is_file():
        cli_path = Path(shutil.which("redis-cli") or "redis-cli")
    pylibs = Path(args.pylibs) if args.pylibs and Path(args.pylibs).is_dir() else None
    work = Path(args.workdir)
    shutil.rmtree(work, ignore_errors=True)
    (work / "logs").mkdir(parents=True)
    (work / "data").mkdir()
    (work / "backups").mkdir()
    (work / "live").mkdir()

    redis_port = free_port()
    web_port = free_port()
    recovery_port = free_port()
    print(f"== 卷接管 E2E  work={work}  redis={redis_bin}:{redis_port} "
          f"web=:{web_port} recovery=:{recovery_port} ==")

    redis = None
    web = None
    crash_web = None
    web2 = None
    try:
        # ------------------------------------------------------------ 阶段 0/1
        redis = RedisProc(redis_bin, cli_path, args.redis_lib, redis_port,
                          work / "live", work / "logs" / "redis-a.log")
        check("Redis 7（原卷 A）启动并 PONG", redis.wait_ready(),
              (work / "logs" / "redis-a.log").read_text(errors="replace")[-800:]
              if not redis.wait_ready() else "")

        web = WebProc(pylibs, work, redis_port, web_port, recovery_port,
                      redis_bin, args.redis_lib, log_name="web.log")
        check("Web（同一套 backupconsole 代码）健康", web.wait_ready(),
              (work / "logs" / "web.log").read_text(errors="replace")[-1200:])
        base = web.base

        st, status = call("GET", "/api/status", base=base)
        vol = status.get("volume") or {}
        check("首次巡检自动登记原始账套 legacy（升级兼容）",
              st == 200 and vol.get("state") == "active"
              and vol.get("live_volume_id") == "legacy",
              json.dumps(vol, ensure_ascii=False)[:600])
        marker_a = work / "live" / "backupconsole-volume.json"
        check("原卷根目录写入卷标记文件", marker_a.is_file()
              and json.loads(marker_a.read_text())["volume_id"] == "legacy")

        # 普通重启前写 3 条
        a_msgs = [f"E2E-A-{i + 1}-{int(time.time())}" for i in range(5)]
        r1 = [append(base, a_msgs[i]) for i in range(3)]
        check("原卷追加序号 1..3 且归属 legacy",
              [r["seq"] for r in r1] == [1, 2, 3]
              and all(r["volume_id"] == "legacy" for r in r1),
              str([(r["seq"], r["volume_id"]) for r in r1]))

        # ★ 普通重启：同一数据目录重启 Redis，序号必须继续
        redis.stop()
        redis = RedisProc(redis_bin, cli_path, args.redis_lib, redis_port,
                          work / "live", work / "logs" / "redis-a-restart.log")
        check("同一卷普通重启后 Redis PONG", redis.wait_ready())
        st, status = call("GET", "/api/status", base=base)
        check("普通重启后 sample:seq 仍为 3（AOF 续账，不重新发号）",
              status.get("sample_seq") == 3, f"sample_seq={status.get('sample_seq')}")
        r2 = [append(base, a_msgs[i]) for i in range(3, 5)]
        check("普通重启后续发序号 4..5（继续原来的账）",
              [r["seq"] for r in r2] == [4, 5]
              and all(r["volume_id"] == "legacy" for r in r2),
              str([(r["seq"], r["volume_id"]) for r in r2]))

        st, recs = call("GET", "/api/receipts?limit=100", base=base)
        leg = {(r["volume_id"], r["seq"]): r["message"] for r in recs["receipts"]}
        check("台账保留原卷 1..5 全部回执且内容一致",
              all(leg.get(("legacy", i)) == a_msgs[i - 1] for i in range(1, 6)),
              json.dumps({str(k): v for k, v in leg.items()}, ensure_ascii=False)[:500])

        # 原卷封存 SA（截点 5）
        st, seal = call("POST", "/api/seals", base=base)
        sa = seal.get("seal_id")
        check("原卷封存 #SA 已启动", st == 202 and bool(sa), json.dumps(seal, ensure_ascii=False))
        job_a = wait_seal(base, sa)
        check("原卷封存 #SA 成功且绑定 legacy",
              job_a and job_a["status"] == "succeeded" and job_a.get("volume_id") == "legacy"
              and job_a.get("cutoff") == 5,
              (job_a or {}).get("error") or json.dumps(job_a, ensure_ascii=False)[:400])

        st, rep = call("POST", f"/api/backups/{sa}/verify", base=base)
        rpt = rep.get("report", {})
        check("原卷 SA 独立校验通过（legacy 回执，恰好 1..5）",
              st == 200 and rpt.get("ok") and rpt.get("record_count") == 5
              and rpt.get("volume_id") == "legacy",
              json.dumps(rpt.get("problems"), ensure_ascii=False))

        # 制造一个“升级前没有卷标记”的旧备份：复制 SA 成品目录并剥掉 volume_id
        old_id = "20260101-000000-legacyold"
        old_dir = work / "backups" / old_id
        shutil.copytree(work / "backups" / sa, old_dir)
        old_meta_path = old_dir / "backup.json"
        old_meta = json.loads(old_meta_path.read_text(encoding="utf-8"))
        old_meta.pop("volume_id", None)
        old_meta.pop("volume_label", None)
        old_meta["backup_id"] = old_id
        tmp = old_meta_path.with_suffix(".json.tmp")
        tmp.write_text(json.dumps(old_meta, ensure_ascii=False, indent=2), encoding="utf-8")
        os.replace(tmp, old_meta_path)
        check("构造的升级前旧备份 backup.json 不含 volume_id",
              "volume_id" not in json.loads(old_meta_path.read_text()))

        st, rep = call("POST", f"/api/backups/{old_id}/verify", base=base)
        rpt_old = rep.get("report", {})
        check("★ 无卷标记旧备份按 legacy 卷回执校验通过",
              st == 200 and rpt_old.get("ok") and rpt_old.get("record_count") == 5
              and rep.get("volume_id") == "legacy",
              json.dumps({"st": st, "problems": rpt_old.get("problems")}, ensure_ascii=False))

        st, rec = call("POST", "/api/recovery/start", {"backup_id": old_id}, base=base)
        check("旧备份可启动受管恢复实例", st == 201 and rec.get("recovery", {}).get("running"),
              json.dumps(rec, ensure_ascii=False)[:400])
        time.sleep(1.0)
        st, rr = call("GET", "/api/recovery/records", base=base)
        restored = {r["seq"]: r.get("message") for r in rr.get("records", [])}
        check("旧备份恢复读回原卷 1..5 且逐字一致",
              [restored.get(i) for i in range(1, 6)] == a_msgs,
              json.dumps(restored, ensure_ascii=False)[:400])
        call("POST", "/api/recovery/stop", base=base)

        # ------------------------------------------------------------ 阶段 2
        # ★ 丢盘换空卷：停 Redis，把整个 live 卷目录改名移走，新建空目录同路径
        redis.stop()
        shutil.move(str(work / "live"), str(work / "vol-a-saved"))
        (work / "live").mkdir()
        redis = RedisProc(redis_bin, cli_path, args.redis_lib, redis_port,
                          work / "live", work / "logs" / "redis-b.log")
        check("换空卷 B 后 Redis 启动 PONG 且 dbsize=0",
              redis.wait_ready() and redis_cli(cli_path, args.redis_lib, redis_port, "dbsize")[1] == "0")

        st, status = call("GET", "/api/status", base=base)
        vol = status.get("volume") or {}
        check("换卷后状态为 awaiting_takeover（空卷、无 live 卷、活跃账套仍 legacy）",
              vol.get("state") == "awaiting_takeover" and vol.get("live_volume_id") is None
              and vol.get("active_volume_id") == "legacy" and vol.get("empty") is True,
              json.dumps({k: vol.get(k) for k in ("state", "live_volume_id", "active_volume_id", "empty")},
                         ensure_ascii=False))

        st, d1 = call("POST", "/api/records", {"message": "接管前应被拒"}, base=base)
        check("★ 接管前追加被拒绝 409 VOLUME_NOT_TAKEN_OVER",
              st == 409 and d1.get("code") == "VOLUME_NOT_TAKEN_OVER", f"st={st} code={d1.get('code')}")
        st, d2 = call("POST", "/api/seals", {}, base=base)
        check("★ 接管前封存被拒绝 409 VOLUME_NOT_TAKEN_OVER",
              st == 409 and d2.get("code") == "VOLUME_NOT_TAKEN_OVER", f"st={st} code={d2.get('code')}")
        st, d3 = call("POST", "/api/drill/concurrent", {}, base=base)
        check("★ 接管前一键演练（重写+封存）被拒绝",
              st == 409 and d3.get("code") == "VOLUME_NOT_TAKEN_OVER", f"st={st} code={d3.get('code')}")
        check("新空卷上不存在接管标记", not (work / "live" / "backupconsole-volume.json").exists())

        st, rep = call("POST", f"/api/backups/{old_id}/verify", base=base)
        check("待接管窗口内旧恢复点仍可按原卷回执校验（不受门禁影响）",
              st == 200 and rep.get("report", {}).get("ok"),
              json.dumps(rep.get("report", {}).get("problems"), ensure_ascii=False))

        # ------------------------------------------------------------ 阶段 3
        # ★ 并发接管同一空卷：8 个并发请求只开一套新账
        def takeover_once(_i):
            return call("POST", "/api/volumes/takeover", {}, base=base, timeout=60)

        with ThreadPoolExecutor(max_workers=8) as pool:
            touts = list(pool.map(takeover_once, range(8)))
        tvids = [ (d.get("takeover") or {}).get("volume_id") for stc, d in touts ]
        tstatus = [stc for stc, _ in touts]
        check("8 个并发接管全部 2xx", all(200 <= s < 300 for s in tstatus), str(tstatus))
        check("★ 并发接管同一空卷只产生一个 volume_id", len(set(tvids)) == 1 and tvids[0],
              str(tvids))
        v1 = tvids[0]
        check("并发中恰有一个创建者(201)，其余收敛为 already(200)",
              tstatus.count(201) == 1 and tstatus.count(200) == 7, str(tstatus))
        marker_b = work / "live" / "backupconsole-volume.json"
        check("并发接管后卷标记指向唯一新账套",
              marker_b.is_file() and json.loads(marker_b.read_text())["volume_id"] == v1)
        conn = sqlite(work)
        fp_b = fp_of(work / "live")
        intent_b = conn.execute("SELECT * FROM takeover_intents WHERE fingerprint=?", (fp_b,)).fetchone()
        volrow_b = conn.execute("SELECT * FROM volumes WHERE volume_id=?", (v1,)).fetchone()
        check("SQLite 接管意向 claimed 且 volumes 有唯一 active 新账",
              intent_b is not None and intent_b["status"] == "claimed"
              and volrow_b is not None and volrow_b["status"] == "active",
              f"intent={dict(intent_b) if intent_b else None}")
        check("Redis 辅助身份键等于新卷 ID",
              redis_cli(cli_path, args.redis_lib, redis_port, "get", "backupconsole:volume_id")[1] == v1)
        st, vols = call("GET", "/api/volumes", base=base)
        check("/api/volumes 实时状态为 active 且 live=V1",
              (vols.get("volume") or {}).get("state") == "active"
              and (vols.get("volume") or {}).get("live_volume_id") == v1)
        conn.close()

        # ------------------------------------------------------------ 阶段 4
        # ★ 同号异值：新卷从 1 重新发号，旧卷 seq=1/2 回执仍在
        new_msgs = [f"E2E-NEW-1-{int(time.time())}", f"E2E-NEW-2-{int(time.time())}"]
        n1 = append(base, new_msgs[0])
        n2 = append(base, new_msgs[1])
        check("新卷序号从 1 重新发号（1,2）且归属 V1",
              (n1["seq"], n1["volume_id"]) == (1, v1)
              and (n2["seq"], n2["volume_id"]) == (2, v1),
              str([(n1["seq"], n1["volume_id"]), (n2["seq"], n2["volume_id"])]))

        st, recs = call("GET", "/api/receipts?limit=200", base=base)
        kv = {(r["volume_id"], r["seq"]): r["message"] for r in recs["receipts"]}
        check("★ 新旧卷同序号 1/2 各自保留回执且值不同",
              kv.get(("legacy", 1)) == a_msgs[0] and kv.get((v1, 1)) == new_msgs[0]
              and kv.get(("legacy", 2)) == a_msgs[1] and kv.get((v1, 2)) == new_msgs[1]
              and kv[("legacy", 1)] != kv[(v1, 1)],
              json.dumps({f"{k}": v for k, v in kv.items() if k[1] in (1, 2)}, ensure_ascii=False))
        conn = sqlite(work)
        n_seq1 = conn.execute("SELECT COUNT(*) c FROM receipts WHERE seq=1").fetchone()["c"]
        n_distinct_vol = conn.execute(
            "SELECT COUNT(DISTINCT volume_id) c FROM receipts WHERE seq=1").fetchone()["c"]
        check("复合主键 (volume_id,seq) 允许同号两行（sqlite 直查）",
              n_seq1 == 2 and n_distinct_vol == 2, f"seq1 rows={n_seq1} vols={n_distinct_vol}")
        conn.close()

        # 新卷封存 SB：必须用 V1 回执校验（NEW 值），不能误用 legacy
        st, seal = call("POST", "/api/seals", base=base)
        sb = seal.get("seal_id")
        job_b = wait_seal(base, sb)
        check("新卷封存 #SB 成功并绑定 V1、截点 2",
              job_b and job_b["status"] == "succeeded" and job_b.get("volume_id") == v1
              and job_b.get("cutoff") == 2,
              (job_b or {}).get("error") or "")
        st, rep = call("POST", f"/api/backups/{sb}/verify", base=base)
        rpt_b = rep.get("report", {})
        check("★ 新卷恢复点按 V1 回执校验通过（恰好 1..2 且为新值）",
              st == 200 and rpt_b.get("ok") and rpt_b.get("seqs") == [1, 2]
              and rpt_b.get("volume_id") == v1,
              json.dumps(rpt_b.get("problems"), ensure_ascii=False))

        st, rec = call("POST", "/api/recovery/start", {"backup_id": sb}, base=base)
        check("新卷恢复实例启动", st == 201 and rec.get("recovery", {}).get("running"),
              json.dumps(rec, ensure_ascii=False)[:300])
        time.sleep(1.0)
        st, rr = call("GET", "/api/recovery/records", base=base)
        restored_new = [r.get("message") for r in rr.get("records", [])]
        rst_vol = (call("GET", "/api/recovery/status", base=base)[1].get("recovery") or {}).get("volume_id")
        check("新卷恢复读回同号异值的新内容且状态标注 V1",
              restored_new == new_msgs and rst_vol == v1,
              f"restored={restored_new} vol={rst_vol}")
        call("POST", "/api/recovery/stop", base=base)

        # 跨卷选择：再恢复旧点，仍是 A 卷 1..5
        st, rec = call("POST", "/api/recovery/start", {"backup_id": old_id}, base=base)
        check("新卷时代仍可启动旧卷恢复点", st == 201 and rec.get("recovery", {}).get("running"))
        time.sleep(1.0)
        st, rr = call("GET", "/api/recovery/records", base=base)
        restored_old = {r["seq"]: r.get("message") for r in rr.get("records", [])}
        check("旧卷恢复点读回仍是 A 卷 1..5（不被新卷同号污染）",
              [restored_old.get(i) for i in range(1, 6)] == a_msgs)
        call("POST", "/api/recovery/stop", base=base)
        st, rep = call("POST", f"/api/backups/{sa}/verify", base=base)
        check("原卷 SA 在新卷接管后复验仍通过", st == 200 and rep.get("report", {}).get("ok"))

        # ------------------------------------------------------------ 阶段 5a
        # ★ 接管中断（故障注入）+ 同进程重试：复用同一意向 volume_id
        redis.stop()
        shutil.move(str(work / "live"), str(work / "vol-b-saved"))
        (work / "live").mkdir()
        redis = RedisProc(redis_bin, cli_path, args.redis_lib, redis_port,
                          work / "live", work / "logs" / "redis-c.log")
        check("换空卷 C 后 Redis 就绪", redis.wait_ready())
        fp_c = fp_of(work / "live")
        st, f = call("POST", "/api/admin/fault", {"takeover_interrupt_times": 1}, base=base)
        check("设置 1 次接管中断注入", st == 200
              and f["faults"]["takeover_interrupt_remaining"] == 1)
        st, ti = call("POST", "/api/volumes/takeover", {}, base=base)
        check("中断的接管返回 500 TAKEOVER_INTERRUPTED",
              st == 500 and ti.get("code") == "TAKEOVER_INTERRUPTED", f"st={st} code={ti.get('code')}")
        check("中断时卷标记尚未写入", not (work / "live" / "backupconsole-volume.json").exists())
        conn = sqlite(work)
        intent_c = conn.execute("SELECT * FROM takeover_intents WHERE fingerprint=?", (fp_c,)).fetchone()
        c1 = intent_c["volume_id"] if intent_c else None
        vol_c = conn.execute("SELECT status FROM volumes WHERE volume_id=?", (c1,)).fetchone() if c1 else None
        check("中断后持久化意向为 prepared、账套 taking_over",
              intent_c is not None and intent_c["status"] == "prepared"
              and vol_c is not None and vol_c["status"] == "taking_over",
              f"intent={dict(intent_c) if intent_c else None}")
        conn.close()

        call("POST", "/api/admin/fault", {"reset": True}, base=base)
        st, to2 = call("POST", "/api/volumes/takeover", {}, base=base)
        t2 = to2.get("takeover") or {}
        check("★ 中断后重试接管复用同一 volume_id 且 resumed=true",
              st in (200, 201) and t2.get("volume_id") == c1 and t2.get("resumed") is True,
              json.dumps(to2, ensure_ascii=False)[:400])
        check("重试后卷标记写入且意向 claimed",
              (work / "live" / "backupconsole-volume.json").is_file()
              and json.loads((work / "live" / "backupconsole-volume.json").read_text())["volume_id"] == c1)
        rc = append(base, "E2E-C-1-resume")
        check("续接账套 C1 可追加且序号重新为 1", rc["seq"] == 1 and rc["volume_id"] == c1,
              str((rc["seq"], rc["volume_id"])))
        st, seal = call("POST", "/api/seals", base=base)
        job_c = wait_seal(base, seal.get("seal_id"))
        check("中断续接账套 C1 封存并校验成功",
              job_c and job_c["status"] == "succeeded" and job_c.get("volume_id") == c1,
              (job_c or {}).get("error") or "")

        # ------------------------------------------------------------ 阶段 5b
        # ★ 真实 Web 重启 + 崩溃钩子：意向落库后 os._exit(7)，重启再试复用账套
        redis.stop()
        shutil.move(str(work / "live"), str(work / "vol-c-saved"))
        (work / "live").mkdir()
        redis = RedisProc(redis_bin, cli_path, args.redis_lib, redis_port,
                          work / "live", work / "logs" / "redis-d.log")
        check("换空卷 D 后 Redis 就绪", redis.wait_ready())
        fp_d = fp_of(work / "live")

        web.stop()  # 停掉正常 Web（模拟 Web 重启前的下线）
        crash_web = WebProc(pylibs, work, redis_port, web_port, recovery_port,
                            redis_bin, args.redis_lib,
                            crash_after_intent=True, log_name="web-crash.log")
        check("带崩溃钩子的 Web 启动并健康", crash_web.wait_ready(60),
              (work / "logs" / "web-crash.log").read_text(errors="replace")[-1000:])
        crash_base = crash_web.base
        st, _ = call("GET", "/api/status", base=crash_base)
        check("崩溃 Web 巡检到待接管空卷 D",
              (st == 200) and ((call("GET", "/api/status", base=crash_base)[1].get("volume") or {}).get("state")
                                == "awaiting_takeover"))

        st, crash_resp = call("POST", "/api/volumes/takeover", {}, base=crash_base, timeout=30)
        # 进程应在处理中 os._exit(7)；HTTP 表现为连接失败(0)或 500（钩子在落库后直接退出）
        deadline = time.time() + 15
        while crash_web.proc.poll() is None and time.time() < deadline:
            time.sleep(0.2)
        crash_code = crash_web.proc.returncode
        check("★ 接管途中 Web 进程按钩子退出（returncode=7）", crash_code == 7,
              f"http_st={st} resp={str(crash_resp)[:200]} proc_rc={crash_code}")
        crash_web.log.close()

        conn = sqlite(work)
        intent_d = conn.execute("SELECT * FROM takeover_intents WHERE fingerprint=?", (fp_d,)).fetchone()
        d1 = intent_d["volume_id"] if intent_d else None
        check("崩溃前接管意向已落库（prepared）",
              intent_d is not None and intent_d["status"] == "prepared" and bool(d1),
              f"intent={dict(intent_d) if intent_d else None}")
        conn.close()
        check("崩溃未写卷标记", not (work / "live" / "backupconsole-volume.json").exists())

        # 重启 Web（正常代码，无崩溃钩子）后再试
        web2 = WebProc(pylibs, work, redis_port, web_port, recovery_port,
                       redis_bin, args.redis_lib,
                       crash_after_intent=False, log_name="web-restart.log")
        check("Web 重启后健康", web2.wait_ready(60),
              (work / "logs" / "web-restart.log").read_text(errors="replace")[-1000:])
        base = web2.base
        st, to3 = call("POST", "/api/volumes/takeover", {}, base=base)
        t3 = to3.get("takeover") or {}
        check("★ Web 重启后重试接管复用崩溃前同一 volume_id（D1）且 resumed",
              st in (200, 201) and t3.get("volume_id") == d1 and t3.get("resumed") is True,
              f"d1={d1} resp={json.dumps(to3, ensure_ascii=False)[:400]}")
        check("D 卷标记最终指向 D1",
              (work / "live" / "backupconsole-volume.json").is_file()
              and json.loads((work / "live" / "backupconsole-volume.json").read_text())["volume_id"] == d1)
        conn = sqlite(work)
        n_intents_d = conn.execute(
            "SELECT COUNT(*) c FROM takeover_intents WHERE fingerprint=?", (fp_d,)).fetchone()["c"]
        n_vol_d = conn.execute("SELECT COUNT(*) c FROM volumes WHERE volume_id=?", (d1,)).fetchone()["c"]
        intent_d2 = conn.execute("SELECT status FROM takeover_intents WHERE fingerprint=?", (fp_d,)).fetchone()
        conn.close()
        check("★ 同一空卷 D 只有一条接管意向、一个账套且已 claimed",
              n_intents_d == 1 and n_vol_d == 1 and intent_d2["status"] == "claimed",
              f"intents={n_intents_d} vol={n_vol_d} status={intent_d2 and intent_d2['status']}")
        rd = append(base, "E2E-D-1-after-web-restart")
        check("Web 重启续接账套 D1 可追加且序号为 1", rd["seq"] == 1 and rd["volume_id"] == d1,
              str((rd["seq"], rd["volume_id"])))

        # 故障注入复位（新进程默认也无残留内存状态）
        call("POST", "/api/admin/fault", {"reset": True}, base=base)

    finally:
        for w in (web2, crash_web, web):
            if w is not None:
                w.stop()
        if redis is not None:
            redis.stop()

    passed = sum(1 for _, ok, _ in results if ok)
    failed = sum(1 for _, ok, _ in results if not ok)
    print("\n== 卷接管 E2E 汇总 ==")
    print(f"通过 {passed} / {len(results)}，失败 {failed}")
    if failed:
        print("失败项：")
        for name, ok, detail in results:
            if not ok:
                print(f"  - {name} :: {detail}")
        sys.exit(1)
    print("卷接管三类场景全部断言通过 ✅")
    print(f"运行目录（含各卷保存目录/日志/台账/备份）：{work}")
    sys.exit(0)


if __name__ == "__main__":
    main()
