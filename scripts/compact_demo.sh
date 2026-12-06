#!/usr/bin/env bash
# 归档日志整理 端到端演示（联调页之外的命令行对照）。
# 用法：先启动服务（docker compose up --build 或 python -m app.main），再执行 ./scripts/compact_demo.sh
# 覆盖：生成历史 -> 整理（期间并发收片）-> 核对释放字节/停写时长 -> 下载核对
#       -> 故障注入失败后仍可续写 -> （重启恢复见 README 与 tests/test_compaction.py）
set -euo pipefail
BASE="${BASE:-http://127.0.0.1:8000}"
TMP="$(mktemp -d)"
trap 'rm -rf "$TMP"' EXIT

say() { printf '\n\033[1;36m== %s ==\033[0m\n' "$*"; }
jget() { python3 -c 'import json,sys; print(json.load(sys.stdin)'$1')'; }

wait_up() {
  for i in $(seq 1 50); do
    curl -s -o /dev/null "$BASE/api/state" && return 0
    sleep 0.2
  done
  echo "服务未就绪: $BASE" >&2; exit 1
}

upload_file() { # cam no zone file
  curl -s -o "$TMP/up_$1_$2.json" -w '%{http_code}' \
    -F "camera_id=$1" -F "segment_no=$2" -F "zone=$3" -F "file=@$4" "$BASE/api/upload"
}

wait_compact() { # 轮询直到 compaction.state 终态，输出最终 state JSON
  for i in $(seq 1 100); do
    local st
    st="$(curl -s "$BASE/api/state")"
    echo "$st" | python3 -c 'import json,sys; c=json.load(sys.stdin).get("compaction") or {}; sys.exit(0 if c.get("state") in ("done","failed") else 1)' \
      && { echo "$st"; return 0; }
    sleep 0.2
  done
  echo "整理任务超时" >&2; exit 1
}

wait_up

say "1) 生成 36 片已登记演示历史（每片约 0.9~1.4KB，write+receipt 两行日志）"
curl -s -X POST "$BASE/api/demo/seed" -H 'Content-Type: application/json' -d '{"count": 36}' \
  | python3 -m json.tool | grep -E '"(count|written|existed)"' || true
echo "整理前 journal："
curl -s "$BASE/api/state" | jget '["journal"]'

say "2) 布置两类“整理开始时未登记”片段：一笔回执在途、一笔回执丢弃(待核实)"
head -c 1200 /dev/urandom > "$TMP/pending.bin"
head -c 800 /dev/urandom > "$TMP/dropped.bin"
upload_file camKeep 1 0 "$TMP/pending.bin" >/dev/null   # 不传回执 -> 在途
upload_file camKeep 2 1 "$TMP/dropped.bin" >/dev/null
DROPPED_WID="$(curl -s "$BASE/api/state" | python3 -c '
import json,sys
for r in json.load(sys.stdin)["receipts"]:
    if r["camera_id"]=="camKeep" and r["segment_no"]==2: print(r["write_id"])')"
curl -s -X POST "$BASE/api/receipts/$DROPPED_WID/drop" | python3 -m json.tool | grep -E '"status"' || true

say "3) 整理进行中并发收片：后台连续上传 6 片，同时立即触发整理"
uploader() {
  for i in 1 2 3 4 5 6; do
    head -c "$((600 + i * 137))" /dev/urandom > "$TMP/live$i.bin"
    local code
    code="$(upload_file camLive "$i" "$((i % 2))" "$TMP/live$i.bin")"
    echo "  并发收片 camLive/$i zone$((i % 2)) -> HTTP $code"
    sleep 0.05
  done
}
uploader &
UPLOADER_PID=$!
sleep 0.05
curl -s -X POST "$BASE/api/compact" -H 'Content-Type: application/json' -d '{}' | python3 -m json.tool | grep -E '"result"|"state"' || true
STATE="$(wait_compact)"
wait "$UPLOADER_PID"  # 等并发上传收尾

echo "$STATE" | python3 -c '
import json, sys
c = json.load(sys.stdin)["compaction"]
print("整理结果:")
for k in ("state", "old_bytes", "new_bytes", "freed_bytes", "pause_ms",
          "removed_events", "kept_events", "post_start_events"):
    print(f"  {k} = {c.get(k)}")
'
echo "$STATE" | python3 -c 'import json,sys; print("整理后 journal:", json.load(sys.stdin)["journal"])'

say "4) 核对整理后内容：36 片历史 + 6 片期间收片全部可下载且字节一致"
fail=0
for i in $(seq 1 36); do
  code="$(curl -s -o "$TMP/h$i.bin" -w '%{http_code}' "$BASE/download?camera_id=histcam&segment_no=$i")"
  [ "$code" = "200" ] || { echo "histcam/$i HTTP $code"; fail=1; }
done
echo "36 片历史下载 HTTP 全部 200"
mapfile -t IDS < <(curl -s "$BASE/api/state" | python3 -c '
import json,sys
for r in json.load(sys.stdin)["receipts"]:
    if r["camera_id"]=="camLive": print(r["write_id"])')
for wid in "${IDS[@]}"; do curl -s -X POST "$BASE/api/receipts/$wid/deliver" >/dev/null; done
for i in 1 2 3 4 5 6; do
  curl -s "$BASE/download?camera_id=camLive&segment_no=$i" -o "$TMP/dl$i.bin"
  cmp "$TMP/live$i.bin" "$TMP/dl$i.bin" && echo "camLive/$i 内容一致" || { echo "camLive/$i 内容不一致"; fail=1; }
done

say "5) 故障注入：切换前模拟整理失败 -> 页面/API 显示 failed，旧日志完好且仍可续写"
curl -s -X POST "$BASE/api/compact" -H 'Content-Type: application/json' -d '{"inject_failure": true}' >/dev/null
STATE="$(wait_compact)"
echo "$STATE" | python3 -c 'import json,sys; c=json.load(sys.stdin)["compaction"]; print("失败整理状态:", c["state"], "|", c.get("error"))'
head -c 500 /dev/urandom > "$TMP/afterfail.bin"
code="$(upload_file camAfterFail 1 0 "$TMP/afterfail.bin")"
echo "失败后上传 camAfterFail/1 -> HTTP $code（202=日志链路仍可用）"
WID="$(curl -s "$BASE/api/state" | python3 -c '
import json,sys
for r in json.load(sys.stdin)["receipts"]:
    if r["camera_id"]=="camAfterFail" and r["segment_no"]==1:
        print(r["write_id"]); break')"
curl -s -X POST "$BASE/api/receipts/$WID/deliver" | python3 -m json.tool | grep -E '"result"' || true
curl -s "$BASE/download?camera_id=camAfterFail&segment_no=1" -o "$TMP/afterfail_dl.bin"
cmp "$TMP/afterfail.bin" "$TMP/afterfail_dl.bin" && echo "失败后续写片段下载一致" || fail=1

say "6) 重启恢复对照（手工）"
cat <<'TIP'
  本脚本不重启服务。请执行：
    docker compose restart        # 或 kill 后重新 python -m app.main（DATA_DIR 不变）
  重启后：
    - histcam/*、camLive/*、camAfterFail/1 等已登记片段仍可下载；
    - camKeep/1（回执在途）与 camKeep/2（已丢弃待核实）仍为“待核实”，
      用 $TMP 之外留存的原文件原样重传即可按原盘位补登记
      （脚本临时目录已清理，可用 scripts/demo.sh 或联调页重新造一片验证）。
  自动化中断恢复见：.venv/bin/python -m pytest tests/test_compaction.py -q
TIP

if [ "$fail" -ne 0 ]; then echo "演示核对存在失败项"; exit 1; fi
say "compact_demo 全部核对通过"
