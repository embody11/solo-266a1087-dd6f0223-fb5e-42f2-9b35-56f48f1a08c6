"""归档存储引擎。

- 两个只能从末尾追加的区（zone0.dat / zone1.dat），模拟落盘。
- 写前日志 journal.jsonl：每笔追加都先落一条 write 事件，回执处置再落 receipt 事件。
- SQLite 登记簿 registry.db：(摄像头编号, 片号) -> (区号, 偏移, 长度, 内容哈希, 状态)。
- 回执（写盘回执）由联调页逐笔处置：投递 / 延迟 / 丢弃。
  回执乱序不影响登记——登记用的是写入时记录的真实盘位（偏移+长度）。
- 已落盘但回执丢失（被丢弃，或重启时仍在途中）-> 状态“待核实”。
  用原数据卷重启后，原样重传可按内容哈希找回原盘位并补登记。
- 归档日志整理（compact_journal）：原子重写 journal.jsonl，清掉整理开始时
  已 registered 片段的旧事件；保留开始时尚未登记片段的写盘记录，以及开始后
  追加的全部事件。新日志先写临时文件，切换时在全局锁内合并增量并
  os.replace 原子换名——切换窗口即“停写时长”。失败或中途退出都不会破坏
  原日志；带原数据卷重启后恢复链路不变。
"""
from __future__ import annotations

import hashlib
import json
import logging
import os
import sqlite3
import threading
import time
import uuid
from dataclasses import dataclass
from typing import Callable, Optional

log = logging.getLogger("archive.storage")

STATUS_REGISTERED = "registered"          # 已登记
STATUS_PENDING_VERIFY = "pending_verify"  # 待核实（已落盘但回执丢失）

RECEIPT_DELIVERED = "delivered"
RECEIPT_DROPPED = "dropped"

JOURNAL_TMP_PREFIX = "journal.jsonl.tmp-"   # 整理中的临时新日志
COMPACTION_STATE_FILE = "compaction.json"  # 最近一次整理结果（随数据卷持久化）


class ConflictError(Exception):
    """同一摄像头同号片段内容不同。"""

    def __init__(self, existing: "Segment"):
        super().__init__("segment conflict: same camera/segment_no, different content")
        self.existing = existing


class CompactionError(Exception):
    """日志整理失败（原日志保持完好，可继续追加）。"""


class CompactionBusy(Exception):
    """已有整理任务在运行。"""

    def __init__(self, status: dict):
        super().__init__("journal compaction already running")
        self.status = status


@dataclass
class Segment:
    camera_id: str
    segment_no: int
    zone: int
    offset: int
    length: int
    sha256: str
    status: str
    write_id: str
    updated_at: float

    def as_dict(self) -> dict:
        return {
            "camera_id": self.camera_id,
            "segment_no": self.segment_no,
            "zone": self.zone,
            "offset": self.offset,
            "length": self.length,
            "sha256": self.sha256,
            "status": self.status,
            "write_id": self.write_id,
            "updated_at": self.updated_at,
        }


@dataclass
class Receipt:
    """一笔待处置的写盘回执。"""

    write_id: str
    camera_id: str
    segment_no: int
    zone: int
    offset: int
    length: int
    sha256: str
    created_at: float
    deliver_after: Optional[float] = None  # None = 等待人工处置

    def as_dict(self, now: Optional[float] = None) -> dict:
        now = time.time() if now is None else now
        return {
            "write_id": self.write_id,
            "camera_id": self.camera_id,
            "segment_no": self.segment_no,
            "zone": self.zone,
            "offset": self.offset,
            "length": self.length,
            "sha256": self.sha256,
            "age_sec": round(now - self.created_at, 1),
            "deliver_in_sec": (
                round(self.deliver_after - now, 1) if self.deliver_after is not None else None
            ),
        }


@dataclass
class IngestResult:
    kind: str  # written | inflight | exists | recovered
    segment: Optional[Segment] = None
    receipt: Optional[Receipt] = None
    write_id: Optional[str] = None


class ArchiveStorage:
    def __init__(self, data_dir: str, zone_count: int = 2):
        self.data_dir = data_dir
        os.makedirs(data_dir, exist_ok=True)
        self.zone_paths = [os.path.join(data_dir, f"zone{i}.dat") for i in range(zone_count)]
        for path in self.zone_paths:
            open(path, "ab").close()
        self.journal_path = os.path.join(data_dir, "journal.jsonl")
        self._lock = threading.RLock()          # 登记簿 / 日志 / 回执表
        self._zone_locks = [threading.Lock() for _ in range(zone_count)]  # 每个区独立追加锁
        self._db = sqlite3.connect(
            os.path.join(data_dir, "registry.db"), check_same_thread=False
        )
        self._db.row_factory = sqlite3.Row
        self._db.execute(
            """
            CREATE TABLE IF NOT EXISTS segments (
                camera_id  TEXT NOT NULL,
                segment_no INTEGER NOT NULL,
                zone       INTEGER NOT NULL,
                offset     INTEGER NOT NULL,
                length     INTEGER NOT NULL,
                sha256     TEXT NOT NULL,
                status     TEXT NOT NULL,
                write_id   TEXT NOT NULL,
                updated_at REAL NOT NULL,
                PRIMARY KEY (camera_id, segment_no)
            )
            """
        )
        self._db.commit()
        self._receipts: dict[str, Receipt] = {}            # 待处置回执（内存态）
        # (摄像头,片号) -> (write_id, 内容哈希)：追加落盘前先占位，保证同键并发只写一次
        self._inflight: dict[tuple[str, int], tuple[str, str]] = {}
        self._closed = False
        # 日志整理：单飞锁 + 当前/最近一次任务状态
        self._compact_lock = threading.Lock()
        self._compaction_run: Optional[dict] = None
        self._last_compaction: Optional[dict] = self._load_compaction_state()
        self._cleanup_journal_temps()  # 上次进程在整理切换前退出会留下临时文件
        self._recover()

    # ------------------------------------------------------------------ 恢复
    def _recover(self) -> None:
        """用原数据卷重启：按日志找回已落盘但未登记的片段，标为待核实。"""
        writes: dict[str, dict] = {}
        receipts: dict[str, str] = {}
        if os.path.exists(self.journal_path):
            with open(self.journal_path, "r", encoding="utf-8") as fh:
                for line in fh:
                    line = line.strip()
                    if not line:
                        continue
                    try:
                        ev = json.loads(line)
                    except json.JSONDecodeError:
                        # 进程在追加途中退出可能留下半行；跳过而不是让整个重启失败
                        log.warning("journal 中存在无法解析的残行，已跳过: %.120r", line)
                        continue
                    if ev.get("type") == "write":
                        writes[ev["write_id"]] = ev
                    elif ev.get("type") == "receipt":
                        receipts[ev["write_id"]] = ev["result"]
        for write_id, w in writes.items():
            if self._get(w["camera_id"], w["segment_no"]) is not None:
                continue
            # 重启后在途回执一律视为丢失；已投递但登记缺失的补登记。
            status = (
                STATUS_REGISTERED
                if receipts.get(write_id) == RECEIPT_DELIVERED
                else STATUS_PENDING_VERIFY
            )
            self._upsert(
                w["camera_id"], w["segment_no"], w["zone"], w["offset"],
                w["length"], w["sha256"], status, write_id,
            )

    # ------------------------------------------------------------------ 写入
    def ingest(self, camera_id: str, segment_no: int, zone: int, data: bytes) -> IngestResult:
        """上传一段录像。同号同内容只写一次；同号不同内容报冲突。"""
        if not 0 <= zone < len(self.zone_paths):
            raise ValueError(f"zone must be 0..{len(self.zone_paths) - 1}")
        digest = hashlib.sha256(data).hexdigest()
        key = (camera_id, segment_no)

        with self._lock:
            row = self._get(camera_id, segment_no)
            if row is not None:
                if row.sha256 != digest:
                    raise ConflictError(row)
                if row.status == STATUS_REGISTERED:
                    return IngestResult("exists", segment=row)  # 幂等：重试直接返回原登记
                # 待核实 + 内容一致 -> 找回原盘位并补登记
                self._receipts.pop(row.write_id, None)
                self._inflight.pop(key, None)
                seg = self._upsert(
                    camera_id, segment_no, row.zone, row.offset, row.length,
                    row.sha256, STATUS_REGISTERED, row.write_id,
                )
                self._journal({"type": "receipt", "write_id": row.write_id,
                               "result": RECEIPT_DELIVERED, "via": "reupload"})
                return IngestResult("recovered", segment=seg)

            inflight = self._inflight.get(key)
            if inflight is not None:
                write_id, inflight_sha = inflight
                if inflight_sha != digest:
                    raise ConflictError(self._inflight_as_segment(key, inflight))
                # 并发同内容：挂在同一笔写入上；回执对象可能尚未生成（追加进行中）
                return IngestResult("inflight", receipt=self._receipts.get(write_id),
                                    write_id=write_id)

            # 占位后再写盘：同键并发只会有一笔真正追加
            write_id = uuid.uuid4().hex
            self._inflight[key] = (write_id, digest)

        try:
            offset, length = self._append_zone(zone, data)
        except Exception:
            with self._lock:
                self._inflight.pop(key, None)
            raise

        with self._lock:
            self._journal({
                "type": "write", "write_id": write_id, "zone": zone, "offset": offset,
                "length": length, "sha256": digest,
                "camera_id": camera_id, "segment_no": segment_no,
            })
            receipt = Receipt(
                write_id=write_id, camera_id=camera_id, segment_no=segment_no,
                zone=zone, offset=offset, length=length, sha256=digest,
                created_at=time.time(),
            )
            self._receipts[write_id] = receipt
        return IngestResult("written", receipt=receipt, write_id=write_id)

    # ------------------------------------------------------------------ 回执
    def deliver_receipt(self, write_id: str) -> Optional[Segment]:
        """回执送达：按写入时记录的真实盘位登记（与回执顺序无关）。"""
        with self._lock:
            rec = self._receipts.pop(write_id, None)
            if rec is None:
                return None
            self._inflight.pop((rec.camera_id, rec.segment_no), None)
            seg = self._upsert(
                rec.camera_id, rec.segment_no, rec.zone, rec.offset, rec.length,
                rec.sha256, STATUS_REGISTERED, rec.write_id,
            )
            self._journal({"type": "receipt", "write_id": write_id, "result": RECEIPT_DELIVERED})
            return seg

    def drop_receipt(self, write_id: str) -> Optional[Segment]:
        """回执丢弃：数据已在盘上但无法确认 -> 待核实。"""
        with self._lock:
            rec = self._receipts.pop(write_id, None)
            if rec is None:
                return None
            self._inflight.pop((rec.camera_id, rec.segment_no), None)
            seg = self._upsert(
                rec.camera_id, rec.segment_no, rec.zone, rec.offset, rec.length,
                rec.sha256, STATUS_PENDING_VERIFY, rec.write_id,
            )
            self._journal({"type": "receipt", "write_id": write_id, "result": RECEIPT_DROPPED})
            return seg

    def delay_receipt(self, write_id: str, seconds: float) -> Optional[Receipt]:
        """回执延迟：seconds 秒后自动投递。"""
        with self._lock:
            rec = self._receipts.get(write_id)
            if rec is not None:
                rec.deliver_after = time.time() + max(0.0, seconds)
            return rec

    def sweep_due_receipts(self) -> int:
        """投递所有到期的延迟回执（由后台线程周期调用）。"""
        now = time.time()
        with self._lock:
            due = [wid for wid, r in self._receipts.items()
                   if r.deliver_after is not None and r.deliver_after <= now]
        count = 0
        for wid in due:
            if self.deliver_receipt(wid) is not None:
                count += 1
        return count

    # ------------------------------------------------------------------ 读取
    def read_segment(self, camera_id: str, segment_no: int):
        """按摄像头编号+片号取回原片。返回 (segment, data, error)。"""
        row = self._get(camera_id, segment_no)
        if row is None:
            with self._lock:
                pending = (camera_id, segment_no) in self._inflight
            return None, None, "receipt_pending" if pending else "not_found"
        if row.status != STATUS_REGISTERED:
            return row, None, "pending_verify"
        with open(self.zone_paths[row.zone], "rb") as fh:
            fh.seek(row.offset)
            data = fh.read(row.length)
        if hashlib.sha256(data).hexdigest() != row.sha256:
            return row, None, "corrupt"
        return row, data, None

    # ------------------------------------------------------------------ 查询
    def list_segments(self) -> list[Segment]:
        with self._lock:
            rows = self._db.execute(
                "SELECT * FROM segments ORDER BY camera_id, segment_no"
            ).fetchall()
            return [self._row_to_segment(r) for r in rows]

    def list_receipts(self) -> list[Receipt]:
        with self._lock:
            return sorted(self._receipts.values(), key=lambda r: r.created_at)

    def zone_stats(self) -> list[dict]:
        return [
            {"zone": i, "size": os.path.getsize(p), "path": p}
            for i, p in enumerate(self.zone_paths)
        ]

    # ------------------------------------------------------------------ 日志整理
    def journal_info(self) -> dict:
        """journal.jsonl 的实际字节数与事件行数（供联调页展示）。"""
        try:
            size = os.path.getsize(self.journal_path)
        except OSError:
            return {"path": self.journal_path, "exists": False, "size": 0, "events": 0}
        events = 0
        try:
            with open(self.journal_path, "rb") as fh:
                for line in fh:
                    if line.strip():
                        events += 1
        except OSError as exc:
            log.warning("统计 journal 事件失败: %s", exc)
        return {"path": self.journal_path, "exists": True, "size": size, "events": events}

    def compaction_status(self) -> Optional[dict]:
        """当前运行中的整理任务；没有则返回最近一次持久化结果。"""
        rec = self._compaction_run or self._last_compaction
        return dict(rec) if rec else None

    def compaction_running(self) -> bool:
        cur = self._compaction_run
        return bool(cur is not None and cur.get("state") == "running")

    def start_compaction(self, inject_failure: bool = False) -> dict:
        """后台启动一次日志整理（联调页 API 使用）；同一时刻只允许一个任务。"""
        with self._compact_lock:
            cur = self._compaction_run
            if cur is not None and cur.get("state") == "running":
                raise CompactionBusy(dict(cur))
            run = {
                "id": "cmp-" + uuid.uuid4().hex[:12],
                "state": "running",
                "phase": "planning",
                "inject_failure": bool(inject_failure),
                "started_at": time.time(),
                "finished_at": None,
                "old_bytes": 0,
                "new_bytes": 0,
                "freed_bytes": 0,
                "pause_ms": 0.0,
                "removed_events": 0,
                "kept_events": 0,
                "post_start_events": 0,
                "error": None,
            }
            self._compaction_run = run
        thread = threading.Thread(
            target=self._compaction_worker, args=(run,),
            daemon=True, name="journal-compaction",
        )
        thread.start()
        return dict(run)

    def _compaction_worker(self, run: dict) -> None:
        try:
            self.compact_journal(
                status=run,
                inject_failure=bool(run.get("inject_failure", False)),
            )
        except CompactionError as exc:
            # compact_journal 已把状态置为 failed 并持久化；这里只补日志，不打堆栈
            log.warning("日志整理任务 %s 未完成（原日志保留，可续写）: %s", run.get("id"), exc)
            run.update(
                state="failed", phase="failed", finished_at=time.time(), error=str(exc),
            )
            self._save_compaction_state(run)
        except Exception as exc:  # 兜底：绝不让后台线程静默死掉
            log.exception("日志整理任务 %s 发生未预期异常", run.get("id"))
            run.update(
                state="failed", phase="failed", finished_at=time.time(),
                error=f"{type(exc).__name__}: {exc}",
            )
            self._save_compaction_state(run)

    def compact_journal(
        self,
        *,
        inject_failure: bool = False,
        crash_at: Optional[str] = None,
        phase_hook: Optional[Callable[[str, dict], None]] = None,
        status: Optional[dict] = None,
    ) -> dict:
        """压缩 journal.jsonl。

        保留规则（以整理开始瞬间为准）：
          1. 快照中属于 ``status=registered`` 片段的 write/receipt 旧事件全部清除；
          2. 快照中其余事件（开始时尚未登记片段的写盘记录及其回执事件、残行等）原样保留；
          3. 快照之后、切换之前追加到旧日志的字节（开始后成功追加的记录）原样并入新日志；
          4. 切换完成后新追加的事件直接落在换名后的 journal.jsonl 上，天然保留。

        崩溃/失败安全：新日志先写 ``journal.jsonl.tmp-*`` 并 fsync；只有在全局锁内
        合并增量、fsync 后才 ``os.replace`` 原子换名。换名前任何失败都只留下可清理的
        临时文件，原 journal.jsonl 一字节不动，续写不受影响。

        ``inject_failure`` / ``crash_at`` / ``phase_hook`` 为联调故障注入与自测钩子。
        """
        st = status if status is not None else {
            "id": "cmp-" + uuid.uuid4().hex[:12],
            "state": "running",
            "phase": "planning",
            "inject_failure": bool(inject_failure),
            "started_at": time.time(),
            "finished_at": None,
            "old_bytes": 0, "new_bytes": 0, "freed_bytes": 0, "pause_ms": 0.0,
            "removed_events": 0, "kept_events": 0, "post_start_events": 0, "error": None,
        }
        self._compaction_run = st
        tmp_path: Optional[str] = None

        def phase(name: str, **extra) -> None:
            st["phase"] = name
            if extra:
                st.update(extra)
            if phase_hook is not None:
                phase_hook(name, st)

        try:
            # ------------------------------------------------ 阶段 1：启动快照
            # 所有 _journal 追加都持有 self._lock，故锁内测得的 cutoff 与读到的
            # 行集合对“整理开始时已落盘的记录”是一致的。
            with self._lock:
                phase("snapshot")
                if os.path.exists(self.journal_path):
                    cutoff = os.path.getsize(self.journal_path)
                    with open(self.journal_path, "rb") as fh:
                        snapshot_lines = fh.readlines()
                else:
                    cutoff = 0
                    snapshot_lines = []
                registered_keys = {
                    (row["camera_id"], row["segment_no"])
                    for row in self._db.execute(
                        "SELECT camera_id, segment_no FROM segments WHERE status = ?",
                        (STATUS_REGISTERED,),
                    ).fetchall()
                }

            # 解析快照事件，建立 write_id -> 片段键（receipt 事件本身只带 write_id）
            parsed: list[tuple[bytes, Optional[dict]]] = []
            write_key: dict[str, tuple[str, int]] = {}
            for raw in snapshot_lines:
                ev: Optional[dict] = None
                if raw.strip():
                    try:
                        ev = json.loads(raw.decode("utf-8"))
                    except (UnicodeDecodeError, json.JSONDecodeError):
                        ev = None  # 残行/坏行：保守保留
                parsed.append((raw, ev))
                if ev and ev.get("type") == "write" and ev.get("write_id"):
                    try:
                        write_key[ev["write_id"]] = (
                            str(ev.get("camera_id", "")), int(ev.get("segment_no", -1))
                        )
                    except (TypeError, ValueError):
                        pass

            keep_flags: list[bool] = []
            removed_events = kept_events = 0
            for raw, ev in parsed:
                keep = bool(raw.strip())  # 空行不搬运
                if keep and ev is not None and ev.get("type") in ("write", "receipt"):
                    wid = ev.get("write_id")
                    if ev.get("type") == "write":
                        try:
                            key = (str(ev.get("camera_id", "")), int(ev.get("segment_no", -1)))
                        except (TypeError, ValueError):
                            key = None
                        if wid:
                            write_key[wid] = key
                    else:
                        key = write_key.get(wid) if wid else None
                    # 仅清除“整理开始时已登记”片段的旧记录；其余一律保留
                    if key is not None and key in registered_keys:
                        keep = False
                keep_flags.append(keep)
                if keep:
                    kept_events += 1
                else:
                    removed_events += 1

            if crash_at == "after_snapshot":
                os._exit(96)  # 模拟快照后、重写前进程退出

            # ------------------------------------------------ 阶段 2：重写临时日志
            phase("rewrite")
            tmp_path = f"{self.journal_path}{JOURNAL_TMP_PREFIX}{uuid.uuid4().hex[:8]}"
            with open(tmp_path, "wb") as out:
                for (raw, _ev), keep in zip(parsed, keep_flags):
                    if keep:
                        out.write(raw)  # 原样字节搬运，不重新序列化
                out.flush()
                os.fsync(out.fileno())

            if inject_failure:
                self._unlink_quiet(tmp_path)
                tmp_path = None
                raise CompactionError(
                    "故障注入：新日志已重写但切换前失败；原 journal.jsonl 未替换，续写不受影响"
                )
            if crash_at == "after_build":
                os._exit(97)  # 模拟新日志生成完、切换前进程退出（留下临时文件）

            # ------------------------------------------------ 阶段 3：锁内合并 + 原子切换
            # 这一小段持有 self._lock：所有 journal 追加（_journal 的调用方都在
            # 该锁内）在此窗口内被阻塞，pause_ms 即“停写时长”。
            phase("switch")
            pause_t0 = time.perf_counter()
            with self._lock:
                if phase_hook is not None:
                    phase_hook("switch_locked", st)  # 自测钩子：可在此放大切换窗口
                old_size = (
                    os.path.getsize(self.journal_path)
                    if os.path.exists(self.journal_path) else cutoff
                )
                tail = b""
                if os.path.exists(self.journal_path):
                    with open(self.journal_path, "rb") as fh:
                        fh.seek(cutoff)
                        tail = fh.read()  # 开始后成功追加的记录，整段原样并入
                post_start_events = sum(1 for ln in tail.splitlines() if ln.strip())
                with open(tmp_path, "ab") as out:
                    if tail:
                        out.write(tail)
                    out.flush()
                    os.fsync(out.fileno())
                new_size = os.path.getsize(tmp_path)
                os.replace(tmp_path, self.journal_path)  # 原子换名：完成点
                self._fsync_dir(self.data_dir)
                tmp_path = None
            pause_ms = (time.perf_counter() - pause_t0) * 1000.0

            if crash_at == "after_rename":
                os._exit(98)  # 模拟换名后、结果落盘前进程退出

            freed_bytes = old_size - new_size
            st.update(
                state="done",
                phase="done",
                finished_at=time.time(),
                old_bytes=old_size,
                new_bytes=new_size,
                freed_bytes=freed_bytes,
                pause_ms=round(pause_ms, 3),
                removed_events=removed_events,
                kept_events=kept_events,
                post_start_events=post_start_events,
                error=None,
            )
            self._save_compaction_state(st)
            log.info(
                "journal 整理完成: %s -> %s 字节（释放 %s），移除 %s 行/保留 %s 行，"
                "开始后增量 %s 行，停写 %.2f ms",
                old_size, new_size, freed_bytes, removed_events, kept_events,
                post_start_events, pause_ms,
            )
            return st
        except Exception as exc:
            if tmp_path is not None:
                self._unlink_quiet(tmp_path)
            if not isinstance(exc, CompactionError):
                exc = CompactionError(f"{type(exc).__name__}: {exc}")
            st.update(
                state="failed", phase="failed", finished_at=time.time(),
                error=str(exc),
            )
            self._save_compaction_state(st)
            log.warning("journal 整理失败，原日志保留: %s", exc)
            raise exc

    def seed_demo_history(self, count: int = 36, camera_id: str = "histcam") -> dict:
        """联调演示用：串行生成若干“已登记”历史片段，把 journal 撑出可整理的旧记录。"""
        count = max(1, min(int(count), 200))
        written = existed = 0
        for i in range(1, count + 1):
            base = f"hist-{camera_id}-{i:04d}-".encode("utf-8")
            target = 900 + (i % 5) * 137  # 每片 900~1448 字节，略有差异
            payload = (base * ((target // len(base)) + 2))[:target]
            result = self.ingest(camera_id, i, i % len(self.zone_paths), payload)
            if result.kind == "written" and result.receipt is not None:
                self.deliver_receipt(result.receipt.write_id)
                written += 1
            elif result.kind == "exists":
                existed += 1
        return {
            "count": count, "camera_id": camera_id,
            "written": written, "existed": existed,
            "journal": self.journal_info(), "zones": self.zone_stats(),
        }

    def close(self) -> None:
        with self._lock:
            self._closed = True
            self._db.close()

    # ------------------------------------------------------------------ 内部
    def _load_compaction_state(self) -> Optional[dict]:
        path = os.path.join(self.data_dir, COMPACTION_STATE_FILE)
        try:
            with open(path, "r", encoding="utf-8") as fh:
                rec = json.load(fh)
            if isinstance(rec, dict) and rec.get("state") in ("done", "failed"):
                return rec
        except FileNotFoundError:
            return None
        except Exception as exc:  # 状态文件损坏不影响主流程
            log.warning("读取整理结果状态失败 %s: %s", path, exc)
        return None

    def _save_compaction_state(self, rec: dict) -> None:
        path = os.path.join(self.data_dir, COMPACTION_STATE_FILE)
        tmp = path + ".tmp"
        try:
            with open(tmp, "w", encoding="utf-8") as fh:
                json.dump(rec, fh, ensure_ascii=False, indent=2)
                fh.flush()
                os.fsync(fh.fileno())
            os.replace(tmp, path)
        except OSError as exc:
            log.warning("写入整理结果状态失败: %s", exc)
            self._unlink_quiet(tmp)

    def _cleanup_journal_temps(self) -> None:
        try:
            names = os.listdir(self.data_dir)
        except OSError:
            return
        for name in names:
            if name.startswith(JOURNAL_TMP_PREFIX):
                self._unlink_quiet(os.path.join(self.data_dir, name))

    @staticmethod
    def _unlink_quiet(path: str) -> None:
        try:
            os.remove(path)
        except OSError:
            pass

    @staticmethod
    def _fsync_dir(path: str) -> None:
        try:
            fd = os.open(path, os.O_RDONLY)
            try:
                os.fsync(fd)
            finally:
                os.close(fd)
        except OSError:
            pass

    def _append_zone(self, zone: int, data: bytes) -> tuple[int, int]:
        """只从末尾追加；返回 (偏移, 长度)。"""
        with self._zone_locks[zone]:
            with open(self.zone_paths[zone], "ab") as fh:
                fh.seek(0, os.SEEK_END)
                offset = fh.tell()
                fh.write(data)
                fh.flush()
                os.fsync(fh.fileno())
        return offset, len(data)

    def _journal(self, event: dict) -> None:
        event = dict(event)
        event["ts"] = time.time()
        with open(self.journal_path, "a", encoding="utf-8") as fh:
            fh.write(json.dumps(event, ensure_ascii=False) + "\n")
            fh.flush()
            os.fsync(fh.fileno())

    def _get(self, camera_id: str, segment_no: int) -> Optional[Segment]:
        row = self._db.execute(
            "SELECT * FROM segments WHERE camera_id = ? AND segment_no = ?",
            (camera_id, segment_no),
        ).fetchone()
        return self._row_to_segment(row) if row else None

    def _upsert(self, camera_id, segment_no, zone, offset, length, sha256, status, write_id):
        now = time.time()
        self._db.execute(
            """
            INSERT INTO segments (camera_id, segment_no, zone, offset, length,
                                  sha256, status, write_id, updated_at)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT (camera_id, segment_no) DO UPDATE SET
                zone=excluded.zone, offset=excluded.offset, length=excluded.length,
                sha256=excluded.sha256, status=excluded.status,
                write_id=excluded.write_id, updated_at=excluded.updated_at
            """,
            (camera_id, segment_no, zone, offset, length, sha256, status, write_id, now),
        )
        self._db.commit()
        return Segment(camera_id, segment_no, zone, offset, length, sha256, status, write_id, now)

    @staticmethod
    def _row_to_segment(row: sqlite3.Row) -> Segment:
        return Segment(
            camera_id=row["camera_id"], segment_no=row["segment_no"], zone=row["zone"],
            offset=row["offset"], length=row["length"], sha256=row["sha256"],
            status=row["status"], write_id=row["write_id"], updated_at=row["updated_at"],
        )

    @staticmethod
    def _inflight_as_segment(key: tuple[str, int], inflight: tuple[str, str]) -> Segment:
        (camera_id, segment_no), (write_id, sha256) = key, inflight
        return Segment(camera_id, segment_no, -1, -1, -1, sha256, "inflight",
                       write_id, time.time())
