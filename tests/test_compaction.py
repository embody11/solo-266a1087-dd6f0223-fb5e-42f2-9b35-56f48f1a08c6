"""归档日志整理（journal 压缩）自测。

覆盖：
- 整理语义：已登记片段旧事件清除；开始时未登记片段写盘记录保留；开始后增量并入；
- 实际释放字节 / 停写时长统计；
- 故障注入后原日志完好、仍可续写；
- 重写期间收片（hook 放大窗口）与切换锁窗口阻塞追加；
- 整理完成后带原数据卷重启：已登记可下载、回执在途/待核实可原样重传补登记；
- 子进程在三个中断窗口被 os._exit 杀掉后的重启恢复；
- HTTP API 与联调页字段。
"""
from __future__ import annotations

import io
import json
import subprocess
import sys
import threading
import time
from pathlib import Path

import pytest

from app.main import create_app
from app.storage import ArchiveStorage, CompactionError

DRIVER = Path(__file__).parent / "_crash_driver.py"

# 固定长度/偏移的场景载荷，便于核对原盘位
P_R1 = b"R1-" + b"a" * 300          # len 303, zone0 offset 0
P_R2 = b"R2-" + b"b" * 500          # len 503, zone0 offset 303
P_P1 = b"P1-" + b"c" * 700          # len 703, zone0 offset 806（回执在途）
P_D1 = b"D1-" + b"d" * 200          # len 203, zone1 offset 0（回执丢弃->待核实）
OFF_P1 = 303 + 503


# ------------------------------------------------------------------ 辅助
def make_client_at(path: str):
    app = create_app(path, sweep_interval=0.05)
    app.config.update(TESTING=True)
    return app, app.test_client()


def upload(client, cam, no, zone, payload):
    return client.post("/api/upload", data={
        "camera_id": cam, "segment_no": str(no), "zone": str(zone),
        "file": (io.BytesIO(payload), f"{cam}_{no}.bin"),
    }, content_type="multipart/form-data")


def wait_compaction(client, timeout: float = 10.0):
    deadline = time.time() + timeout
    last = None
    while time.time() < deadline:
        st = client.get("/api/state").get_json()
        last = st.get("compaction")
        if last and last.get("state") in ("done", "failed"):
            return st
        time.sleep(0.05)
    raise AssertionError(f"整理任务未在 {timeout}s 内结束: {last}")


def read_journal_events(data_dir: Path):
    path = data_dir / "journal.jsonl"
    if not path.exists():
        return []
    return [json.loads(line) for line in path.read_text(encoding="utf-8").splitlines() if line.strip()]


def build_scenario(data_dir: Path):
    """R1/R2 已登记；P1 回执在途（无登记簿行）；D1 回执丢弃（待核实行）。"""
    storage = ArchiveStorage(str(data_dir))
    r1 = storage.ingest("camR", 1, 0, P_R1)
    storage.deliver_receipt(r1.receipt.write_id)
    r2 = storage.ingest("camR", 2, 0, P_R2)
    storage.deliver_receipt(r2.receipt.write_id)
    p1 = storage.ingest("camP", 1, 0, P_P1)
    d1 = storage.ingest("camD", 1, 1, P_D1)
    storage.drop_receipt(d1.receipt.write_id)
    payloads = {"r1": P_R1, "r2": P_R2, "p1": P_P1, "d1": P_D1}
    write_ids = {"r1": r1.receipt.write_id, "r2": r2.receipt.write_id,
                 "p1": p1.receipt.write_id, "d1": d1.receipt.write_id}
    return storage, payloads, write_ids


def assert_recovery_after_restart(data_dir: Path, payloads: dict):
    """用原数据卷重新打开存储，核对两类片段的恢复链路。"""
    s2 = ArchiveStorage(str(data_dir))
    try:
        # 已登记原片：直接按盘位下载，内容一致
        for key, cam, no in (("r1", "camR", 1), ("r2", "camR", 2)):
            seg, data, err = s2.read_segment(cam, no)
            assert err is None, (cam, no, err)
            assert data == payloads[key]
            assert seg.status == "registered"

        # 回执在途：整理后日志仍保留其 write 事件 -> 重启找回为待核实，盘位不变
        seg = s2._get("camP", 1)
        assert seg is not None and seg.status == "pending_verify"
        assert (seg.zone, seg.offset, seg.length) == (0, OFF_P1, len(P_P1))

        zone0_before = s2.zone_stats()[0]["size"]
        zone1_before = s2.zone_stats()[1]["size"]

        # 原样重传 -> 按原盘位补登记，不重复写盘
        up = s2.ingest("camP", 1, 0, payloads["p1"])
        assert up.kind == "recovered"
        seg, data, err = s2.read_segment("camP", 1)
        assert err is None and data == payloads["p1"]
        assert seg.status == "registered"
        assert (seg.zone, seg.offset, seg.length) == (0, OFF_P1, len(P_P1))
        assert s2.zone_stats()[0]["size"] == zone0_before

        # 回执丢弃 -> 待核实片段同样可原样重传补登记
        up = s2.ingest("camD", 1, 1, payloads["d1"])
        assert up.kind == "recovered"
        seg, data, err = s2.read_segment("camD", 1)
        assert err is None and data == payloads["d1"]
        assert (seg.zone, seg.offset, seg.length) == (1, 0, len(P_D1))
        assert s2.zone_stats()[1]["size"] == zone1_before
    finally:
        s2.close()


# ------------------------------------------------------------------ 1. 语义与统计
def test_compact_removes_registered_keeps_unregistered(tmp_path):
    data_dir = tmp_path / "data"
    storage, payloads, wids = build_scenario(data_dir)
    journal = data_dir / "journal.jsonl"
    before_bytes = journal.stat().st_size

    result = storage.compact_journal()
    assert result["state"] == "done"
    assert result["old_bytes"] == before_bytes          # 无并发追加
    assert result["freed_bytes"] == before_bytes - result["new_bytes"]
    assert result["freed_bytes"] > 0
    assert result["removed_events"] == 4                 # R1/R2 各 write+receipt
    assert result["kept_events"] == 3                    # P1 write；D1 write+dropped receipt
    assert result["post_start_events"] == 0
    assert result["pause_ms"] >= 0

    events = read_journal_events(data_dir)
    cams = {ev.get("camera_id") for ev in events}
    assert "camR" not in cams                            # 已登记片段旧记录全清

    by_wid = {ev.get("write_id"): ev for ev in events if ev.get("type") == "write"}
    assert wids["r1"] not in by_wid and wids["r2"] not in by_wid
    p1_write = by_wid[wids["p1"]]
    assert p1_write["type"] == "write"
    assert (p1_write["zone"], p1_write["offset"], p1_write["length"]) == (0, OFF_P1, len(P_P1))
    d1_write = by_wid[wids["d1"]]
    assert (d1_write["zone"], d1_write["offset"], d1_write["length"]) == (1, 0, len(P_D1))
    assert any(ev.get("type") == "receipt" and ev.get("write_id") == wids["d1"]
               and ev.get("result") == "dropped" for ev in events)

    # 整理后日志仍可续写，且既有片段读取正常
    new_payload = b"after-compact-" * 60
    up = storage.ingest("camN", 1, 0, new_payload)
    assert up.kind == "written"
    storage.deliver_receipt(up.receipt.write_id)
    seg, data, err = storage.read_segment("camN", 1)
    assert err is None and data == new_payload and seg.status == "registered"
    assert (data_dir / "compaction.json").exists()
    assert storage.compaction_status()["freed_bytes"] == result["freed_bytes"]
    storage.close()


# ------------------------------------------------------------------ 2. 重写期间收片 -> 增量并入
def test_appends_during_rewrite_are_carried_verbatim(tmp_path):
    data_dir = tmp_path / "data"
    storage = ArchiveStorage(str(data_dir))
    r = storage.ingest("camR", 1, 0, b"x" * 500)
    storage.deliver_receipt(r.receipt.write_id)

    entered = threading.Event()
    release = threading.Event()

    def hook(phase_name, _st):
        if phase_name == "rewrite":
            entered.set()
            assert release.wait(5)  # 放大“生成新日志”窗口，制造整理期间收片

    box: dict = {}

    def run_compact():
        try:
            box["result"] = storage.compact_journal(phase_hook=hook)
        except Exception as exc:  # noqa: BLE001
            box["error"] = exc

    thread = threading.Thread(target=run_compact)
    thread.start()
    assert entered.wait(5), "未进入 rewrite 钩子"

    # 重写阶段不持有全局锁：上传 + 投递照常完成，事件追加到旧日志 cutoff 之后
    during_payload = b"during-rewrite-fragment-" * 40
    up = storage.ingest("camN", 1, 0, during_payload)
    assert up.kind == "written"
    storage.deliver_receipt(up.receipt.write_id)
    during_wid = up.receipt.write_id

    release.set()
    thread.join(5)
    assert not thread.is_alive() and "error" not in box, box.get("error")

    result = box["result"]
    assert result["state"] == "done"
    assert result["post_start_events"] == 2             # 期间的 write + receipt
    events = read_journal_events(data_dir)
    assert "camR" not in {ev.get("camera_id") for ev in events}
    assert any(ev.get("type") == "write" and ev.get("write_id") == during_wid for ev in events)
    assert any(ev.get("type") == "receipt" and ev.get("write_id") == during_wid
               and ev.get("result") == "delivered" for ev in events)
    seg, data, err = storage.read_segment("camN", 1)
    assert err is None and data == during_payload and seg.status == "registered"
    storage.close()


# ------------------------------------------------------------------ 3. 切换窗口短暂停写并计时
def test_switch_window_blocks_journal_appends_and_reports_pause(tmp_path):
    data_dir = tmp_path / "data"
    storage = ArchiveStorage(str(data_dir))
    r = storage.ingest("camR", 1, 0, b"y" * 300)
    storage.deliver_receipt(r.receipt.write_id)

    in_switch = threading.Event()
    release_switch = threading.Event()

    def hook(phase_name, _st):
        if phase_name == "switch_locked":
            in_switch.set()
            release_switch.wait(5)  # 在持锁切换区内停留 ~0.2s

    box: dict = {}
    ct = threading.Thread(target=lambda: box.update(result=storage.compact_journal(phase_hook=hook)))
    ct.start()
    assert in_switch.wait(5)

    payload = b"blocked-at-switch-" * 40
    up_box: dict = {}

    def uploader():
        up_box["result"] = storage.ingest("camB", 1, 0, payload)

    ut = threading.Thread(target=uploader)
    ut.start()
    time.sleep(0.2)
    assert ut.is_alive(), "切换持锁窗口内上传应被短暂阻塞"

    release_switch.set()
    ct.join(5)
    ut.join(5)
    assert not ct.is_alive() and not ut.is_alive()

    result = box["result"]
    assert result["state"] == "done"
    assert result["pause_ms"] >= 150                     # 停写时长被实际测量
    assert up_box["result"].kind == "written"
    storage.deliver_receipt(up_box["result"].receipt.write_id)
    seg, data, err = storage.read_segment("camB", 1)
    assert err is None and data == payload
    storage.close()


# ------------------------------------------------------------------ 4. 失败后仍能续写
def test_failure_injection_keeps_old_journal_and_allows_append(tmp_path):
    data_dir = tmp_path / "data"
    storage, _payloads, _wids = build_scenario(data_dir)
    journal = data_dir / "journal.jsonl"
    before = journal.read_bytes()

    with pytest.raises(CompactionError):
        storage.compact_journal(inject_failure=True)

    assert journal.read_bytes() == before                # 原日志一字节未动
    assert list(data_dir.glob("journal.jsonl.tmp-*")) == []  # 临时文件已清理
    status = storage.compaction_status()
    assert status["state"] == "failed" and "故障注入" in status["error"]

    # 整理失败后上传/回执/下载链路照常
    payload = b"after-failure-continue-" * 50
    up = storage.ingest("camN", 1, 0, payload)
    assert up.kind == "written"
    storage.deliver_receipt(up.receipt.write_id)
    assert journal.stat().st_size > len(before)
    seg, data, err = storage.read_segment("camN", 1)
    assert err is None and data == payload
    storage.close()


# ------------------------------------------------------------------ 5. 整理完成 -> 重启恢复（引擎层）
def test_compact_completed_then_restart_recovers(tmp_path):
    data_dir = tmp_path / "data"
    storage, payloads, _wids = build_scenario(data_dir)
    assert storage.compact_journal()["state"] == "done"
    storage.close()

    assert list(data_dir.glob("journal.jsonl.tmp-*")) == []
    assert_recovery_after_restart(data_dir, payloads)


# ------------------------------------------------------------------ 6. 中途退出（子进程 kill 模拟）-> 重启恢复
@pytest.mark.parametrize("crash_at", ["after_snapshot", "after_build", "after_rename"])
def test_interrupted_compaction_then_restart_recovers(tmp_path, crash_at):
    data_dir = tmp_path / "data"
    storage, payloads, _wids = build_scenario(data_dir)
    storage.close()  # 释放 registry.db，交给中断驱动进程

    proc = subprocess.run(
        [sys.executable, str(DRIVER), str(data_dir), crash_at],
        capture_output=True, text=True, timeout=60,
    )
    assert proc.returncode != 0, f"驱动应在 {crash_at} 触发 os._exit；stdout={proc.stdout} stderr={proc.stderr}"

    # 无论死在哪个窗口，原数据卷上的日志/登记簿都足以恢复
    assert_recovery_after_restart(data_dir, payloads)

    # 重启时启动清理已把崩溃残留临时文件清掉
    assert list(data_dir.glob("journal.jsonl.tmp-*")) == []


# ------------------------------------------------------------------ 7. HTTP API 全链路 + 页面字段
def test_api_compact_flow_failure_and_continuation(tmp_path):
    app, client = make_client_at(str(tmp_path / "api-data"))
    for i, payload in enumerate((b"api-r1-" * 200, b"api-r2-" * 200), start=1):
        assert upload(client, "camApi", i, 0, payload).status_code == 202
    for rec in client.get("/api/state").get_json()["receipts"]:
        assert client.post(f"/api/receipts/{rec['write_id']}/deliver").status_code == 200

    st = client.get("/api/state").get_json()
    assert st["journal"]["exists"] and st["journal"]["events"] == 4
    assert st["compaction"] is None

    r = client.post("/api/compact", json={})
    assert r.status_code == 202 and r.get_json()["compaction"]["state"] == "running"
    st = wait_compaction(client)
    comp = st["compaction"]
    assert comp["state"] == "done"
    assert comp["freed_bytes"] > 0 and comp["pause_ms"] >= 0
    assert st["journal"]["events"] == 0                  # 4 行全属已登记片段

    # 整理后收片、处置、下载照常
    new_payload = b"after-api-compact-" * 100
    assert upload(client, "camApi", 9, 1, new_payload).status_code == 202
    wid = client.get("/api/state").get_json()["receipts"][0]["write_id"]
    assert client.post(f"/api/receipts/{wid}/deliver").status_code == 200
    resp = client.get("/download?camera_id=camApi&segment_no=9")
    assert resp.status_code == 200 and resp.data == new_payload

    # 故障注入走 API：状态 failed，页面状态字段可见，之后仍可上传
    r = client.post("/api/compact", json={"inject_failure": True})
    assert r.status_code == 202
    st = wait_compaction(client)
    assert st["compaction"]["state"] == "failed"
    assert "故障注入" in st["compaction"]["error"]
    assert upload(client, "camApi", 10, 0, b"post-fail-" * 100).status_code == 202

    # 已有任务运行时再触发 -> 409
    app.storage._compaction_run = {"state": "running", "phase": "switch"}
    r = client.post("/api/compact", json={})
    assert r.status_code == 409 and r.get_json()["error"] == "compaction_busy"
    app.storage._compaction_run = None

    app.storage.close()


def test_api_demo_seed_then_compact(tmp_path):
    app, client = make_client_at(str(tmp_path / "seed-data"))
    r = client.post("/api/demo/seed", json={"count": 12})
    assert r.status_code == 200
    body = r.get_json()
    assert body["count"] == 12 and body["written"] == 12 and body["existed"] == 0
    st = client.get("/api/state").get_json()
    segs = st["segments"]
    assert len(segs) == 12 and all(s["status"] == "registered" for s in segs)
    journal_size_before = st["journal"]["size"]
    assert journal_size_before > 0

    client.post("/api/compact", json={})
    st = wait_compaction(client)
    comp = st["compaction"]
    assert comp["state"] == "done"
    assert comp["freed_bytes"] == journal_size_before - st["journal"]["size"]
    assert st["journal"]["events"] == 0

    # 种子片段整理后仍全部可下载
    for i in range(1, 13):
        resp = client.get(f"/download?camera_id=histcam&segment_no={i}")
        assert resp.status_code == 200, i
    app.storage.close()


def test_index_page_exposes_compaction_panel(tmp_path):
    app, client = make_client_at(str(tmp_path / "page-data"))
    html = client.get("/").get_data(as_text=True)
    assert "开始整理归档日志" in html
    assert "/api/compact" in html
    assert "/api/demo/seed" in html
    assert "实际释放" in html or "释放" in html
    app.storage.close()


# ------------------------------------------------------------------ 8. 端到端：整理后重启（HTTP 层 + 原卷）
def test_compact_then_full_app_restart_headline(tmp_path):
    vol = tmp_path / "volume"
    app1, c1 = make_client_at(str(vol))
    assert upload(c1, "camH", 1, 0, P_R1).status_code == 202
    wid_r = c1.get("/api/state").get_json()["receipts"][0]["write_id"]
    c1.post(f"/api/receipts/{wid_r}/deliver")

    assert upload(c1, "camH", 2, 0, P_P1).status_code == 202   # 回执在途
    assert upload(c1, "camH", 3, 1, P_D1).status_code == 202
    wid_d = [r for r in c1.get("/api/state").get_json()["receipts"]
             if r["camera_id"] == "camH" and r["segment_no"] == 3][0]["write_id"]
    c1.post(f"/api/receipts/{wid_d}/drop")

    c1.post("/api/compact", json={})
    st = wait_compaction(c1)
    assert st["compaction"]["state"] == "done"
    zone_sizes = {z["zone"]: z["size"] for z in st["zones"]}
    app1.storage.close()  # 模拟容器/进程退出，数据卷保留

    # 用同一数据卷重新启动应用
    app2, c2 = make_client_at(str(vol))
    st2 = c2.get("/api/state").get_json()
    assert {z["zone"]: z["size"] for z in st2["zones"]} == zone_sizes

    # 已登记原片仍可下载且内容一致
    resp = c2.get("/download?camera_id=camH&segment_no=1")
    assert resp.status_code == 200 and resp.data == P_R1

    segs = {(s["camera_id"], s["segment_no"]): s for s in st2["segments"]}
    assert segs[("camH", 2)]["status"] == "pending_verify"   # 在途回执由保留日志找回
    assert segs[("camH", 3)]["status"] == "pending_verify"   # 丢弃回执

    # 在途片段原样重传 -> 原盘位补登记，区文件不变长
    r = upload(c2, "camH", 2, 0, P_P1)
    assert r.status_code == 200 and r.get_json()["result"] == "recovered"
    seg = r.get_json()["segment"]
    # 该场景 zone0 上只有 camH/1（P_R1，303 字节）在前
    assert (seg["zone"], seg["offset"], seg["length"]) == (0, len(P_R1), len(P_P1))
    assert c2.get("/download?camera_id=camH&segment_no=2").data == P_P1

    r = upload(c2, "camH", 3, 1, P_D1)
    assert r.status_code == 200 and r.get_json()["result"] == "recovered"
    assert c2.get("/download?camera_id=camH&segment_no=3").data == P_D1

    st3 = c2.get("/api/state").get_json()
    assert {z["zone"]: z["size"] for z in st3["zones"]} == zone_sizes  # 未重复写盘
    app2.storage.close()


# ------------------------------------------------------------------ 9. 同步整理模式
def test_api_compact_sync_returns_stats(tmp_path):
    app, client = make_client_at(str(tmp_path / "sync-data"))
    payload = b"sync-mode-" * 200
    assert upload(client, "camSync", 1, 0, payload).status_code == 202
    wid = client.get("/api/state").get_json()["receipts"][0]["write_id"]
    client.post(f"/api/receipts/{wid}/deliver")

    r = client.post("/api/compact", json={"sync": True})
    assert r.status_code == 200, r.get_data(as_text=True)
    body = r.get_json()
    assert body["result"] == "compacted"
    c = body["compaction"]
    assert c["state"] == "done" and c["freed_bytes"] > 0 and c["pause_ms"] >= 0
    # 同步失败模式：返回 500 且状态 failed，日志仍在
    r = client.post("/api/compact", json={"sync": True, "inject_failure": True})
    assert r.status_code == 500 and r.get_json()["error"] == "compaction_failed"
    assert client.get("/api/state").get_json()["compaction"]["state"] == "failed"
    assert upload(client, "camSync", 2, 1, payload).status_code == 202
    app.storage.close()
