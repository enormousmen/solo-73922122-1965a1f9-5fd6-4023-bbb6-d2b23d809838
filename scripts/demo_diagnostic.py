#!/usr/bin/env python3
"""诊断取样（cgroup.freeze）端到端演示与关键场景试跑。

覆盖并自动断言：
  场景 1  等待延迟冻结：freeze 1.2s 后 cgroup.events 才 frozen=1，
          服务确实等待确认后才读；副本是实时 diagnostic.log 的前缀
          （证明冻结期间写入暂停、副本一致），读完解冻并确认 frozen=0。
  场景 2  重试补做解冻：thaw 延迟超过服务确认时限 -> 202 thaw_pending，
          副本与待恢复状态已持久化；调用 recover 重试后补完解冻。
  场景 3  中断后重启补做解冻：武装故障钩子，下一次取样在“副本落盘后、
          解冻前”强杀服务进程（模拟 SIGKILL/掉电）；重启后启动恢复
          自动解冻并把样本置为 complete，副本仍可下载。
  场景 4  客户端断开：原始 socket 发出取样请求并等到 freeze=1 后直接关连接，
          服务端检测断开 -> 丢弃副本 -> 解冻，记录 client_disconnected。
  场景 5  同路径换组保护：恢复一条钉住旧 ID 的待解冻记录时发现同路径已是
          新组，置 invalid，且绝不向新组写 freeze=0。

两种运行方式：
  # 裸机一键（自建临时目录并拉起/重启 uvicorn）：
  python -m scripts.demo_diagnostic --spawn-server --port 8021

  # Compose 内（或已运行的 API）：
  python -m scripts.demo_diagnostic --api-base http://api:8000 \
      --cgroup-root /sample-cgroups --work-root /sample-work
"""

from __future__ import annotations

import argparse
import json
import os
import shutil
import socket
import subprocess
import sys
import tempfile
import time
import urllib.error
import urllib.parse
import urllib.request
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from scripts.sample_group import SampleGroupSim  # noqa: E402

PASS = "PASS"
FAIL = "FAIL"


class Api:
    def __init__(self, base: str):
        self.base = base.rstrip("/")

    def request(self, method: str, path: str, body: dict | None = None,
                timeout: float = 30.0):
        data = None
        headers = {"Accept": "application/json"}
        if body is not None:
            data = json.dumps(body).encode()
            headers["Content-Type"] = "application/json"
        req = urllib.request.Request(
            self.base + path, data=data, headers=headers, method=method
        )
        try:
            with urllib.request.urlopen(req, timeout=timeout) as resp:
                raw = resp.read()
                ctype = resp.headers.get("Content-Type", "")
                if "application/json" in ctype:
                    return resp.status, json.loads(raw.decode())
                return resp.status, raw
        except urllib.error.HTTPError as exc:
            raw = exc.read()
            try:
                return exc.code, json.loads(raw.decode())
            except Exception:
                return exc.code, raw

    def wait_healthy(self, timeout: float = 30.0) -> None:
        deadline = time.time() + timeout
        last = None
        while time.time() < deadline:
            try:
                code, body = self.request("GET", "/health", timeout=3)
                if code == 200:
                    return
            except (OSError, urllib.error.URLError) as exc:
                last = exc
            time.sleep(0.4)
        raise RuntimeError(f"API 未在 {timeout}s 内就绪: {last}")

    def wait_down_then_healthy(self, down_deadline=8.0, up_timeout=30.0):
        """等待 API 先不可达（崩溃）再恢复健康（Compose restart 或外部重启）。"""
        deadline = time.time() + down_deadline
        went_down = False
        while time.time() < deadline:
            try:
                self.request("GET", "/health", timeout=2)
            except OSError:
                went_down = True
                break
            time.sleep(0.2)
        if not went_down:
            # 也许崩溃很快被拉起，直接进入健康等待
            print("  (未明确捕捉到宕机窗口，继续等待健康)")
        self.wait_healthy(up_timeout)


def banner(t: str) -> None:
    print("\n" + "=" * 74)
    print("  " + t)
    print("=" * 74)


def check(name: str, ok: bool, detail: str = "") -> None:
    print(f"  [{'PASS' if ok else 'FAIL'}] {name}" + (f" — {detail}" if detail else ""))
    if not ok:
        raise AssertionError(name)


def notify(api: Api, bid: str, rel: str, gid: int, lifecycle: str = "start"):
    return api.request("POST", "/api/v1/notifications", {
        "build_id": bid, "lifecycle": lifecycle,
        "cgroup_path": rel, "cgroup_id": gid,
    })


def wait_freeze_value(cgroup_root: str, rel: str, value: str, timeout=5.0):
    p = Path(cgroup_root) / rel / "cgroup.freeze"
    deadline = time.time() + timeout
    while time.time() < deadline:
        try:
            if p.read_text().strip() == value:
                return True
        except OSError:
            pass
        time.sleep(0.02)
    return False


def wait_events_frozen(cgroup_root: str, rel: str, frozen: int, timeout=5.0):
    p = Path(cgroup_root) / rel / "cgroup.events"
    deadline = time.time() + timeout
    while time.time() < deadline:
        try:
            for line in p.read_text().splitlines():
                if line.startswith("frozen") and int(line.split()[1]) == frozen:
                    return True
        except (OSError, ValueError, IndexError):
            pass
        time.sleep(0.03)
    return False


def raw_socket_abort(base_url: str, path: str, wait_path_freeze=None):
    parsed = urllib.parse.urlparse(base_url)
    host = parsed.hostname or "127.0.0.1"
    port = parsed.port or 80
    sock = socket.create_connection((host, port), timeout=5)
    req = (
        f"POST {path} HTTP/1.1\r\nHost: {host}:{port}\r\n"
        "Content-Type: application/json\r\nContent-Length: 2\r\n"
        "Connection: close\r\n\r\n{}"
    )
    sock.sendall(req.encode())
    if wait_path_freeze is not None:
        cgroup_root, rel = wait_path_freeze
        wait_freeze_value(cgroup_root, rel, "1", timeout=4)
        time.sleep(0.15)
    # 直接断开，不读响应
    try:
        sock.shutdown(socket.SHUT_RDWR)
    except OSError:
        pass
    sock.close()


def spawn_server(port: int, env_extra: dict, cwd: str) -> subprocess.Popen:
    env = dict(os.environ)
    env.update(env_extra)
    log = open(os.path.join(env_extra["_LOG_DIR"], f"uvicorn-{port}.log"), "ab")
    proc = subprocess.Popen(
        [sys.executable, "-m", "uvicorn", "app.main:app",
         "--host", "127.0.0.1", "--port", str(port)],
        env=env, cwd=cwd, stdout=log, stderr=subprocess.STDOUT,
    )
    return proc


def stop_proc(proc, exit_url: str | None = None):
    if proc is None or proc.poll() is not None:
        return
    try:
        proc.terminate()
        proc.wait(timeout=8)
    except subprocess.TimeoutExpired:
        try:
            proc.kill()
            proc.wait(timeout=5)
        except (PermissionError, subprocess.TimeoutExpired):
            pass
    except PermissionError:
        # 某些受限沙箱用 seccomp 禁止 kill()（即使是父进程对子进程）。
        # 允许时通过故障钩子让进程自行 os._exit 回收。
        if exit_url:
            try:
                req = urllib.request.Request(exit_url, data=b"{}",
                                             headers={"Content-Type": "application/json"},
                                             method="POST")
                urllib.request.urlopen(req, timeout=3).read()
            except Exception:
                pass
            deadline = time.time() + 5
            while time.time() < deadline and proc.poll() is None:
                time.sleep(0.2)
        if proc.poll() is None:
            print(f"  [warn] 沙箱禁止发送信号，测试服务器 pid={proc.pid} 需在沙箱外清理")


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--api-base", default="http://127.0.0.1:8021")
    ap.add_argument("--spawn-server", action="store_true")
    ap.add_argument("--port", type=int, default=8021)
    ap.add_argument("--cgroup-root", default=None)
    ap.add_argument("--work-root", default=None)
    ap.add_argument("--keep-dirs", action="store_true")
    args = ap.parse_args()

    repo_root = str(Path(__file__).resolve().parents[1])
    owns_dirs = args.cgroup_root is None
    run_base = tempfile.mkdtemp(prefix="diag-demo-")
    cgroup_root = args.cgroup_root or os.path.join(run_base, "cgroups")
    work_root = args.work_root or os.path.join(run_base, "work")
    db_path = os.path.join(run_base, "data", "diag.db")
    sample_dir = os.path.join(run_base, "samples")
    os.makedirs(os.path.join(run_base, "logs"), exist_ok=True)

    api_base = args.api_base
    server = None
    sims: list[SampleGroupSim] = []
    print(f"cgroup_root={cgroup_root}\nwork_root={work_root}\ndb={db_path}")

    common_env = {
        "CGROUP_ROOT": cgroup_root,
        "WORK_ROOT": work_root,
        "DB_PATH": db_path,
        "EVIDENCE_DIR": os.path.join(run_base, "evidence"),
        "SAMPLE_DIR": sample_dir,
        "SAMPLER_ENABLED": "0",
        "RECOVERY_INTERVAL": "0",
        "FREEZE_POLL_INTERVAL": "0.03",
        "THAW_CONFIRM_TIMEOUT": "1.0",
        "ENABLE_FAULT_HOOKS": "1",
        "_LOG_DIR": os.path.join(run_base, "logs"),
    }

    try:
        if args.spawn_server:
            api_base = f"http://127.0.0.1:{args.port}"
            server = spawn_server(args.port, common_env, repo_root)

        api = Api(api_base)
        api.wait_healthy()

        # 各组身份/路径
        groups = {
            "WAIT":  ("ci/diag-wait",  910001, dict(freeze_delay=1.2, thaw_delay=0.3)),
            "RETRY": ("ci/diag-retry", 910002, dict(freeze_delay=0.2, thaw_delay=3.0)),
            "CRASH": ("ci/diag-crash", 910003, dict(freeze_delay=0.3, thaw_delay=0.3)),
            "DISC":  ("ci/diag-disc",  910004, dict(freeze_delay=6.0, thaw_delay=0.2)),
            # SWAP：快速冻结、超慢解冻 -> 先经 API 得到真实 thaw_pending 行
            "SWAP":  ("ci/diag-swap",  910005, dict(freeze_delay=0.1, thaw_delay=30.0,
                                                    write_interval=0.05)),
        }
        sim_by_key: dict[str, SampleGroupSim] = {}
        for bid, (rel, gid, kw) in groups.items():
            sim = SampleGroupSim(cgroup_root, rel, gid, work_root, **kw)
            sim.initialize()
            sim.start()
            sims.append(sim)
            sim_by_key[bid] = sim
            code, ack = notify(api, f"build-{bid.lower()}", rel, gid)
            check(f"{bid} start 通知 accepted", code == 200 and ack.get("accepted") is True,
                  str(ack)[:160])

        # ---------------- 场景 1：等待延迟冻结并取一致副本 ----------------
        banner("场景 1  延迟生效的冻结：服务等待 frozen=1 后读取，解冻确认后返回")
        t0 = time.monotonic()
        code, body = api.request(
            "POST", "/api/v1/builds/build-wait/diagnostic-sample", timeout=20
        )
        elapsed = time.monotonic() - t0
        check("HTTP 200 complete", code == 200 and body.get("status") == "complete",
              f"code={code} status={body.get('status') if isinstance(body,dict) else body!r:.200}")
        fw = body.get("freeze_wait_seconds") or 0
        check("确实等待了延迟冻结（>=1.0s）", fw >= 1.0, f"freeze_wait={fw:.2f}s 总耗时={elapsed:.2f}s")
        check("总耗时覆盖冻结延迟（>=1.1s）", elapsed >= 1.1, f"{elapsed:.2f}s")
        data = body["content"].encode("utf-8", errors="replace")
        check("副本非空且含序号日志", b"seq=" in data and len(data) > 100,
              f"{len(data)} bytes")
        check("cgroup.freeze 已复位 0",
              wait_freeze_value(cgroup_root, groups["WAIT"][0], "0"))
        check("cgroup.events 确认 frozen=0",
              wait_events_frozen(cgroup_root, groups["WAIT"][0], 0))
        live = (Path(work_root) / str(groups["WAIT"][1]) / "diagnostic.log").read_bytes()
        check("副本是实时日志的严格前缀（冻结期无写入/无撕裂）",
              live.startswith(data) and data.endswith(b"\n"),
              f"copy={len(data)} live={len(live)}")
        print("  副本首尾行示例：\n    "
              + data.decode().strip().splitlines()[0][:90]
              + "\n    " + data.decode().strip().splitlines()[-1][:90])

        # ---------------- 场景 2：thaw 未确认 -> 202 -> retry 补做 ----------------
        banner("场景 2  解冻延迟超过确认时限：202 thaw_pending，retry 后补完")
        code, body = api.request(
            "POST", "/api/v1/builds/build-retry/diagnostic-sample", timeout=10
        )
        check("首次返回 202 thaw_pending",
              code == 202 and body.get("status") == "thaw_pending",
              f"code={code} status={body.get('status')}")
        ref = body["id"]
        check("待恢复期间副本标记保留但不返回内容",
              body.get("copy_available") == 1 and not body.get("content_base64"))
        code, body = api.request("POST", f"/api/v1/diagnostic-samples/{ref}/recover")
        check("立即 retry 仍可能 pending/或已完成（不报错）",
              code == 200 and body.get("status") in ("thaw_pending", "complete"),
              str(body.get("status")))
        final = None
        deadline = time.time() + 8
        while time.time() < deadline:
            code, body = api.request("POST", f"/api/v1/diagnostic-samples/{ref}/recover")
            if body.get("status") == "complete":
                final = body
                break
            time.sleep(0.4)
        check("延迟过去后 retry 补做解冻并 complete", final is not None,
              str(body.get("status")))
        check("RETRY 组 frozen=0",
              wait_events_frozen(cgroup_root, groups["RETRY"][0], 0))

        # ---------------- 场景 3：强杀进程 + 重启恢复 ----------------
        banner("场景 3  读完后解冻前进程被强杀：重启后自动补做解冻并保留副本")
        code, arm = api.request(
            "POST", "/api/v1/admin/faults/arm-crash-before-thaw"
        )
        check("故障钩子已武装", code == 200 and arm.get("armed") is True, str(arm))

        crashed_as_subprocess = args.spawn_server and server is not None
        try:
            api.request("POST", "/api/v1/builds/build-crash/diagnostic-sample", timeout=4)
            check("崩溃请求应当连接失败", False, "居然收到了响应")
        except Exception as exc:
            print(f"  预期中的请求失败：{type(exc).__name__}")

        if crashed_as_subprocess:
            # 等待子进程真正退出（os._exit(86)）
            deadline = time.time() + 6
            while time.time() < deadline and server.poll() is None:
                time.sleep(0.1)
            check("uvicorn 子进程已因故障钩子退出", server.poll() == 86,
                  f"rc={server.returncode}")
            server = spawn_server(args.port, common_env, repo_root)
            print("  已重新拉起 uvicorn，等待启动恢复……")
            api = Api(api_base)
            api.wait_healthy()
        else:
            # Compose：restart 策略会自动重启 api
            print("  等待 Compose 自动重启 API ……")
            api.wait_down_then_healthy()

        # 启动恢复协程在 lifespan 启动后 0.2s 开跑；轮询样本直到 complete
        recovered = None
        deadline = time.time() + 12
        while time.time() < deadline:
            code, latest = api.request(
                "GET", "/api/v1/builds/build-crash/diagnostic-sample"
            )
            if code == 200 and latest.get("status") == "complete":
                recovered = latest
                break
            time.sleep(0.4)
        check("重启后启动恢复把样本推进到 complete", recovered is not None,
              str(latest.get("status") if isinstance(latest, dict) else latest))
        check("CRASH 组已被恢复流程解冻 frozen=0",
              wait_events_frozen(cgroup_root, groups["CRASH"][0], 0, timeout=6))
        code, raw = api.request(
            "GET", f"/api/v1/diagnostic-samples/{recovered['id']}/content",
            timeout=5,
        )
        check("崩溃前持久化的副本仍可下载", code == 200 and isinstance(raw, bytes)
              and b"seq=" in raw, f"{len(raw) if isinstance(raw,bytes) else '-'} bytes")

        # ---------------- 场景 4：客户端断开 -> 丢弃副本并解冻 ----------------
        banner("场景 4  客户端断开：服务检测后丢弃副本并解冻")
        rel_disc = groups["DISC"][0]
        raw_socket_abort(
            api_base, "/api/v1/builds/build-disc/diagnostic-sample",
            wait_path_freeze=(cgroup_root, rel_disc),
        )
        disc_final = None
        deadline = time.time() + 8
        while time.time() < deadline:
            code, latest = api.request(
                "GET", "/api/v1/builds/build-disc/diagnostic-sample"
            )
            if code == 200 and latest.get("status") in ("aborted", "thaw_pending"):
                disc_final = latest
                if latest.get("status") == "aborted":
                    break
            time.sleep(0.25)
        check("断开取样落为 aborted/client_disconnected",
              disc_final is not None
              and disc_final.get("reason_code") == "client_disconnected"
              and disc_final.get("status") == "aborted",
              str(disc_final and (disc_final.get("status"), disc_final.get("reason_code"))))
        check("DISC 组已解冻 freeze=0",
              wait_freeze_value(cgroup_root, rel_disc, "0", timeout=5))
        check("DISC 组 events frozen=0",
              wait_events_frozen(cgroup_root, rel_disc, 0, timeout=5))

        # ---------------- 场景 5：同路径换组，旧操作不得写新组 ----------------
        banner("场景 5  原组消失/同路径换组：invalid 且绝不改动新组")
        rel_swap, gid_swap, _ = groups["SWAP"]
        # 先经 API 得到一条真实的 thaw_pending 记录（解冻延迟 30s > 确认时限）
        code, body = api.request(
            "POST", "/api/v1/builds/build-swap/diagnostic-sample", timeout=8
        )
        check("SWAP 首次取样进入 thaw_pending",
              code == 202 and body.get("status") == "thaw_pending",
              f"code={code} status={body.get('status') if isinstance(body,dict) else body}")
        swap_ref = body["id"]

        # 停掉旧组模拟器，避免它在删组后继续调和同路径
        sim_by_key["SWAP"].stop()

        # 同路径删旧建新（新 ID），并让新组处于 frozen=1 / freeze=1
        old_dir = Path(cgroup_root) / rel_swap
        shutil.rmtree(old_dir, ignore_errors=True)
        new_gid = 910099
        new_sim = SampleGroupSim(cgroup_root, rel_swap, new_gid, work_root, writer=False)
        new_sim.initialize()
        freeze_file = old_dir / "cgroup.freeze"
        freeze_file.write_text("1\n")
        (old_dir / "cgroup.events").write_text("populated 1\nfrozen 1\n")
        sims.append(new_sim)

        code, body = api.request(
            "POST", f"/api/v1/diagnostic-samples/{swap_ref}/recover"
        )
        check("恢复旧记录返回 invalid/group_replaced",
              code == 200 and body.get("status") == "invalid"
              and body.get("reason_code") == "group_replaced",
              f"code={code} {body.get('status') if isinstance(body,dict) else body}")
        check("新组的 freeze=1 未被旧操作改写",
              freeze_file.read_text().strip() == "1")

        banner("全部诊断场景断言通过")
        print("  API 仍在运行（spawn 模式下脚本退出会清理子进程）。")
        return 0
    finally:
        for sim in sims:
            try:
                sim.stop()
            except Exception:
                pass
        stop_proc(
            server,
            exit_url=api_base + "/api/v1/admin/faults/exit-process"
            if args.spawn_server
            else None,
        )
        if owns_dirs and not args.keep_dirs:
            shutil.rmtree(run_base, ignore_errors=True)


if __name__ == "__main__":
    sys.exit(main())
