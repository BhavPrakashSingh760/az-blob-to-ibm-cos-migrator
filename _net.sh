#!/bin/bash
cd /home/bhas/ca3s-utility/az-to-ibm-cpoy
PID=$(pgrep -f "azure_to_ibm_cos.py --config" | head -1)
echo "pid=$PID threads=$(ls /proc/$PID/task | wc -l)"
echo "--- retry/warning lines in log"
grep -c '"level": "WARNING"' migration_output/migration.log.jsonl
grep '"level": "WARNING"' migration_output/migration.log.jsonl | tail -5 | cut -c1-260
echo "--- relationals retry_count / duration"
python3 - <<'EOF'
import sqlite3
db = sqlite3.connect("file:migration_output/state.db?mode=ro", uri=True)
for r in db.execute("select substr(name,instr(name,'_20261017')-12,14), source_size/1048576.0, retry_count, duration_seconds, status from blobs where retry_count>0 or duration_seconds>60 or status='in_progress'"):
    print(r)
EOF
echo "--- established connections of the process"
ss -tnpi 2>/dev/null | grep -A1 "pid=$PID" | grep -E "ESTAB|bytes_sent|bytes_acked|bytes_received|rto" | cut -c1-220 | head -20
echo "--- network bytes over 10s (all interfaces)"
r1=$(awk '/eth0|ens|enp/ {print $2, $10}' /proc/net/dev | head -1); sleep 10; r2=$(awk '/eth0|ens|enp/ {print $2, $10}' /proc/net/dev | head -1)
echo "before(rx tx): $r1"; echo "after (rx tx): $r2"
python3 - "$r1" "$r2" <<'EOF'
import sys
a=list(map(int,sys.argv[1].split())); b=list(map(int,sys.argv[2].split()))
print("rx %.2f MiB/s   tx %.2f MiB/s" % ((b[0]-a[0])/10/1048576, (b[1]-a[1])/10/1048576))
EOF
