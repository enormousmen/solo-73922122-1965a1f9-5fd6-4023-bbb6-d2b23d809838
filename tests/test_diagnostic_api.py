"""诊断取样 HTTP API 测试（含真实并发 409 与 finish 中止）。"""

from __future__ import annotations

import time
from concurrent.futures import ThreadPoolExecutor

import pytest
from fastapi.testclient import TestClient

from app.config import Settings
from app.main import create_app
from scripts.sample_group import SampleGroupSim

REL = "ci/api-diag"
GID = 800088


@pytest.fixture
def env(tmp_path):
    settings = Settings(
        cgroup_root=str(tmp_path / "cgroups"),
        db_path=str(tmp_path / "data" / "t.db"),
        evidence_dir=str(tmp_path / "evidence"),
        work_root=str(tmp_path / "work"),
        sample_dir=str(tmp_path / "samples"),
        sampler_enabled=False,
        recovery_interval_seconds=0,
        freeze_poll_interval=0.01,
        thaw_confirm_timeout_seconds=0.3,
        sample_deadline_seconds=5.0,
    )
    sim = SampleGroupSim(
        settings.cgroup_root, REL, GID, settings.work_root,
        freeze_delay=0.2, thaw_delay=0.1, write_interval=0.05,
    )
    sim.initialize()
    sim.start()
    app = create_app(settings)
    try:
        with TestClient(app) as client:
            yield client, settings, sim
    finally:
        sim.stop()


def _start_notification(client, bid="B", gid=GID, rel=REL):
    return client.post(
        "/api/v1/notifications",
        json={
            "build_id": bid,
            "lifecycle": "start",
            "cgroup_path": rel,
            "cgroup_id": gid,
        },
    )


def test_health_reports_work_root(env):
    client, settings, _ = env
    body = client.get("/health").json()
    assert body["status"] == "ok"
    assert body["work_root"] == settings.work_root


def test_full_sample_http_json_and_download(env):
    client, settings, _ = env
    assert _start_notification(client).status_code == 200

    r = client.post("/api/v1/builds/B/diagnostic-sample")
    assert r.status_code == 200, r.text
    body = r.json()
    assert body["status"] == "complete"
    assert body["cgroup_id"] == GID
    assert body["size_bytes"] > 0
    assert body["content_base64"]
    sample_id = body["id"]

    # 下载原始字节（POST ?download=1 会重新取一次样，仅校验字节与头存在）
    r = client.post("/api/v1/builds/B/diagnostic-sample?download=1")
    assert r.status_code == 200
    assert r.headers["content-type"] == "application/octet-stream"
    assert b"seq=" in r.content
    assert r.headers["x-sample-sha256"]

    # 第一个样本的详情 / 内容，sha 必须自洽
    detail = client.get(f"/api/v1/diagnostic-samples/{sample_id}").json()
    assert detail["status"] == "complete"
    content = client.get(
        f"/api/v1/diagnostic-samples/{sample_id}/content"
    )
    assert content.status_code == 200 and b"seq=" in content.content
    assert content.headers["x-sample-sha256"] == body["sha256"]

    listing = client.get("/api/v1/builds/B/diagnostic-samples").json()
    assert listing["count"] >= 2  # POST 了两次（JSON + download 各建一次取样）


def test_post_by_body_and_alias_routes(env):
    client, _, _ = env
    _start_notification(client, "ALIAS")
    r = client.post("/api/v1/diagnostic-samples", json={"build_id": "ALIAS"})
    assert r.status_code == 200, r.text
    assert r.json()["status"] == "complete"

    r = client.post("/api/v1/builds/ALIAS/diagnostic")
    assert r.status_code == 200


def test_unknown_build_404_and_identity_conflict(env):
    client, _, _ = env
    r = client.post("/api/v1/builds/nope/diagnostic-sample")
    assert r.status_code == 404

    client.post("/api/v1/notifications", json={
        "build_id": "NOID", "lifecycle": "start", "cgroup_path": "ci/x",
    })
    # 该路径不存在 -> 通知 accepted=False，构建没有 cgroup_id
    r = client.post("/api/v1/builds/NOID/diagnostic-sample")
    assert r.status_code == 409


def test_concurrent_same_group_second_rejected(env):
    client, settings, sim = env
    # 让第一次取样停在等待冻结阶段更久
    sim.freeze_delay = 0.8
    _start_notification(client)

    with ThreadPoolExecutor(max_workers=2) as pool:
        first = pool.submit(
            client.post, "/api/v1/builds/B/diagnostic-sample"
        )
        # 等待服务写下 freeze=1
        freeze = pytest.importorskip("pathlib").Path(
            settings.cgroup_root
        ) / REL / "cgroup.freeze"
        deadline = time.time() + 3
        while time.time() < deadline and freeze.read_text().strip() != "1":
            time.sleep(0.02)
        assert freeze.read_text().strip() == "1"

        r2 = client.post("/api/v1/builds/B/diagnostic-sample")
        assert r2.status_code == 409
        assert r2.json()["detail"]["error"] == "sample_already_in_progress"

        r1 = first.result(timeout=10)
        assert r1.status_code == 200
        assert r1.json()["status"] == "complete"


def test_finish_notification_aborts_inflight_sample(env):
    client, settings, sim = env
    sim.freeze_delay = 5.0
    _start_notification(client, "EXIT")
    freeze = pytest.importorskip("pathlib").Path(
        settings.cgroup_root
    ) / REL / "cgroup.freeze"

    with ThreadPoolExecutor(max_workers=1) as pool:
        fut = pool.submit(client.post, "/api/v1/builds/EXIT/diagnostic-sample")
        deadline = time.time() + 3
        while time.time() < deadline and freeze.read_text().strip() != "1":
            time.sleep(0.02)
        assert freeze.read_text().strip() == "1"

        r = client.post("/api/v1/notifications", json={
            "build_id": "EXIT", "lifecycle": "finish",
            "cgroup_path": REL, "cgroup_id": GID,
        })
        assert r.status_code == 200

        resp = fut.result(timeout=10)
        assert resp.status_code == 409
        # 错误响应是 detail 结构；取样记录里是 aborted/build_exited
        latest = client.get("/api/v1/builds/EXIT/diagnostic-sample").json()
        assert latest["status"] == "aborted"
        assert latest["reason_code"] == "build_exited"
        assert freeze.read_text().strip() == "0"


def test_thaw_pending_202_then_recover_endpoint(env):
    client, settings, sim = env
    sim.thaw_delay = 1.0  # 超过 settings.thaw_confirm_timeout_seconds=0.3
    _start_notification(client, "P")

    r = client.post("/api/v1/builds/P/diagnostic-sample")
    assert r.status_code == 202, r.text
    body = r.json()
    assert body["status"] == "thaw_pending"
    ref = body["id"]
    assert body["recover_url"].endswith("/recover")

    # 立刻 recover 可能仍 pending；轮询 recover 直到 complete
    final = None
    deadline = time.time() + 6
    while time.time() < deadline:
        rr = client.post(f"/api/v1/diagnostic-samples/{ref}/recover")
        final = rr.json()
        if final["status"] == "complete":
            break
        time.sleep(0.2)
    assert final is not None and final["status"] == "complete", final
    assert final["content_base64"]


def test_fault_hook_disabled_returns_404(env):
    client, _, _ = env
    r = client.post("/api/v1/admin/faults/arm-crash-before-thaw")
    assert r.status_code == 404


def test_admin_recover_endpoint_ok(env):
    client, _, _ = env
    r = client.post("/api/v1/admin/recover-pending-freezes")
    assert r.status_code == 200
    assert r.json()["recovered"] == []
