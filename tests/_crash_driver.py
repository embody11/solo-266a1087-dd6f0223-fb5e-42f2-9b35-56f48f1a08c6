"""子进程中断驱动（仅自测用）。

在指定整理窗口调用 ArchiveStorage.compact_journal，并通过 crash_at 触发
os._exit 模拟“整理中途进程退出 / 容器被 kill”，用于验证原数据卷重启后的
恢复行为。

用法:
    python tests/_crash_driver.py <data_dir> <crash_at>

crash_at 取值:
    after_snapshot  快照分类完成、临时日志尚未生成
    after_build     新日志临时文件已 fsync、原子切换之前
    after_rename    os.replace 原子换名完成、结果状态落盘之前
"""
from __future__ import annotations

import os
import sys

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if ROOT not in sys.path:
    sys.path.insert(0, ROOT)

from app.storage import ArchiveStorage  # noqa: E402


def main() -> int:
    if len(sys.argv) != 3:
        print("usage: _crash_driver.py <data_dir> <crash_at>", file=sys.stderr)
        return 2
    data_dir, crash_at = sys.argv[1], sys.argv[2]
    storage = ArchiveStorage(data_dir)
    result = storage.compact_journal(crash_at=crash_at)
    print("unexpected clean completion:", result.get("state"))
    storage.close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
