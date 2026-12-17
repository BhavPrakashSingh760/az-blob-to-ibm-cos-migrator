#!/bin/bash
# Resumable, parallel MongoDB -> IBM COS backup.
#
# Unit of work = one collection, or one _id-range chunk of a big collection:
#   mongodump --archive --gzip [--query <range>] | aws s3 cp -
# JOBS units run at the same time. Collections larger than CHUNK_BYTES
# (uncompressed) whose _id is an ObjectId are split into _id-range chunks, so
# a single huge collection is uploaded by many workers instead of one stream,
# and a failure only redoes one chunk.
#
# Each finished unit is recorded in a state file, so if the script dies
# (network, Ctrl-C, reboot) simply re-run it: finished units are skipped and
# the run continues under the SAME DATE_TAG / COS prefix.
#
# COS layout:
#   <FOLDER>/<DATE_TAG>/<db>/<coll>.archive.gz                      whole collection
#   <FOLDER>/<DATE_TAG>/<db>/<coll>/part-0001-of-0016.archive.gz    chunked collection
#   <FOLDER>/<DATE_TAG>/_manifest.tsv, _plan.tsv, _SUCCESS
# Restore: `mongorestore --archive=<file> --gzip` once per object; for a
# chunked collection restore every part-* object (order does not matter).
#
# Required env vars: MONGO_USER, MONGO_PASS, MONGO_HOST, FOLDER
# (put them in ~/.mongo-backup.env and `set -a; source` it before running)
# Optional: JOBS (default 4), CHUNK_BYTES (default 20 GiB), MAX_CHUNKS (500),
#           EXPECTED_SIZE, MAX_RETRIES, BUCKET, AWS_PROFILE_NAME, STATE_DIR
#
#   ./mongo-backup.sh            # start or resume
#   JOBS=8 ./mongo-backup.sh     # more parallelism (watch CPU: mongodump gzips)
#   FRESH=1 ./mongo-backup.sh    # discard unfinished run, start new
set -uo pipefail

: "${MONGO_USER:?Set MONGO_USER in the environment (do not hardcode credentials)}"
: "${MONGO_PASS:?Set MONGO_PASS in the environment (do not hardcode credentials)}"
: "${MONGO_HOST:?Set MONGO_HOST in the environment}"
MONGO_URI="mongodb+srv://${MONGO_USER}:${MONGO_PASS}@${MONGO_HOST}/?retryWrites=true&w=majority"

COS_ENDPOINT="https://s3.us-south.cloud-object-storage.appdomain.cloud"
BUCKET="${BUCKET:-case-2026-09-09-4197}"
: "${FOLDER:?Set FOLDER in the environment}"
AWS_PROFILE_NAME="${AWS_PROFILE_NAME:-ibm-cos}"

MAX_RETRIES="${MAX_RETRIES:-5}"
JOBS="${JOBS:-4}"
CHUNK_BYTES="${CHUNK_BYTES:-21474836480}"        # split collections above this size (uncompressed bytes)
MAX_CHUNKS="${MAX_CHUNKS:-500}"
# Minimum --expected-size for stdin uploads (bytes). The AWS CLI derives the
# multipart part size as expected-size / 10000, so it must be >= the real
# upload size or it fails with "Part number must be an integer between 1 and
# 10000". run_unit raises it per unit from the collection size.
EXPECTED_SIZE="${EXPECTED_SIZE:-107374182400}"
MAX_EXPECTED_SIZE=10995116277760                 # 10 TiB, COS max object size
STATE_DIR="${STATE_DIR:-$HOME/.mongo-backup-state}"

[[ "${JOBS}" =~ ^[1-9][0-9]*$ ]] || { echo "[!] JOBS must be a positive integer"; exit 1; }

aws_cos() { aws --endpoint-url "${COS_ENDPOINT}" --profile "${AWS_PROFILE_NAME}" "$@"; }
log() { echo "[$(date +%H:%M:%S)] $*"; }

mkdir -p "${STATE_DIR}"

# Prevent two runs from clobbering the same state.
exec 200>"${STATE_DIR}/lock"
flock -n 200 || { echo "[!] Another backup is already running"; exit 1; }

# ---- run identity: reuse the unfinished run's tag so COS keys stay stable ----
RUN_FILE="${STATE_DIR}/current_run"
if [[ -f "${RUN_FILE}" && -z "${FRESH:-}" ]]; then
  DATE_TAG=$(<"${RUN_FILE}")
  log "[~] Resuming unfinished run ${DATE_TAG}"
else
  DATE_TAG=$(date +%Y-%m-%d_%H%M%S)
  echo "${DATE_TAG}" > "${RUN_FILE}"
  log "[*] Starting new run ${DATE_TAG}"
fi
PREFIX="${FOLDER}/${DATE_TAG}"
MANIFEST="${STATE_DIR}/${DATE_TAG}.manifest"
PLAN="${STATE_DIR}/${DATE_TAG}.plan"
DONE_FILE="${STATE_DIR}/${DATE_TAG}.done"          # db<TAB>coll              (finished collections)
CHUNK_FILE="${STATE_DIR}/${DATE_TAG}.chunks.done"  # db<TAB>coll<TAB>index    (finished chunks)
APPEND_LOCK="${STATE_DIR}/append.lock"
touch "${DONE_FILE}" "${CHUNK_FILE}"

# ---- manifest: frozen list of db<TAB>collection for this run ----
if [[ ! -s "${MANIFEST}" ]]; then
  log "[*] Discovering collections on ${MONGO_HOST}..."
  mongosh "${MONGO_URI}" --quiet --eval '
    db.adminCommand("listDatabases").databases
      .map(d => d.name)
      .filter(n => !["admin", "config", "local"].includes(n))
      .forEach(n => {
        db.getSiblingDB(n).getCollectionInfos({ type: "collection" })
          .filter(c => !c.name.startsWith("system."))
          .forEach(c => print(n + "\t" + c.name));
      });
  ' > "${MANIFEST}.tmp" || { echo "[!] Failed to list collections"; rm -f "${MANIFEST}.tmp"; exit 1; }
  mv "${MANIFEST}.tmp" "${MANIFEST}"
fi

TOTAL=$(wc -l < "${MANIFEST}")
log "[+] ${TOTAL} collections in manifest, $(wc -l < "${DONE_FILE}") already done"

# ---- plan: frozen per-collection size + _id split points for this run ----
# Line: db<TAB>coll<TAB>uncompressed_bytes<TAB>comma-separated ObjectId hex split points, or "-"
# N split points => N+1 chunks. Split points are quantiles of a random _id sample,
# so chunks hold similar amounts of data even when the collection is time-skewed.
# Only collections whose first and last _id are both ObjectIds are chunked
# (so every document is covered by a range); anything else is one stream.
if [[ ! -s "${PLAN}" ]]; then
  log "[*] Planning (sizes, chunk boundaries for collections > $(( CHUNK_BYTES / 1073741824 )) GiB)..."
  if B_CHUNK_BYTES="${CHUNK_BYTES}" B_MAX_CHUNKS="${MAX_CHUNKS}" mongosh "${MONGO_URI}" --quiet --eval '
    const CH = Number(process.env.B_CHUNK_BYTES), MAXC = Number(process.env.B_MAX_CHUNKS), SAMPLE = 20000;
    db.adminCommand("listDatabases").databases
      .map(d => d.name)
      .filter(n => !["admin", "config", "local"].includes(n))
      .forEach(dbn => {
        const d = db.getSiblingDB(dbn);
        d.getCollectionInfos({ type: "collection" })
          .filter(c => !c.name.startsWith("system."))
          .forEach(c => {
            let size = 0, bounds = [];
            try {
              const col = d.getCollection(c.name);
              size = Math.ceil(Number(col.stats().size)) || 0;
              if (size > CH) {
                const lo = col.find({}, { _id: 1 }).sort({ _id: 1 }).limit(1).toArray()[0];
                const hi = col.find({}, { _id: 1 }).sort({ _id: -1 }).limit(1).toArray()[0];
                if (lo && hi && lo._id instanceof ObjectId && hi._id instanceof ObjectId) {
                  const n = Math.min(MAXC, Math.ceil(size / CH));
                  const ids = col.aggregate([{ $sample: { size: SAMPLE } }, { $project: { _id: 1 } }])
                    .toArray().map(x => x._id.toHexString()).sort();
                  if (n > 1 && ids.length >= n * 10) {
                    for (let i = 1; i < n; i++) {
                      const b = ids[Math.floor(i * ids.length / n)];
                      if (bounds.length === 0 || b > bounds[bounds.length - 1]) bounds.push(b);
                    }
                  }
                }
              }
            } catch (e) { bounds = []; }
            print(dbn + "\t" + c.name + "\t" + size + "\t" + (bounds.length ? bounds.join(",") : "-"));
          });
      });
  ' | awk -F'\t' 'NF==4' > "${PLAN}.tmp" && [[ -s "${PLAN}.tmp" ]]; then
    mv "${PLAN}.tmp" "${PLAN}"
  else
    rm -f "${PLAN}.tmp"
    log "[!] Planning failed; this run uploads every collection as a single stream"
  fi
fi

# ---- load state ----
declare -A DONE_SET=() CHUNK_SET=() PLAN_SIZE=() PLAN_BOUNDS=()
load_done() {
  DONE_SET=(); CHUNK_SET=()
  local l
  while IFS= read -r l; do [[ -n "${l}" ]] && DONE_SET["${l}"]=1; done < "${DONE_FILE}"
  while IFS= read -r l; do [[ -n "${l}" ]] && CHUNK_SET["${l}"]=1; done < "${CHUNK_FILE}"
}
load_done
if [[ -s "${PLAN}" ]]; then
  while IFS=$'\t' read -r p_db p_coll p_size p_bounds; do
    PLAN_SIZE["${p_db}"$'\t'"${p_coll}"]="${p_size}"
    PLAN_BOUNDS["${p_db}"$'\t'"${p_coll}"]="${p_bounds}"
  done < "${PLAN}"
fi

# ---- build the unit list (collections or chunks), biggest first ----
UNITS_TMP="${STATE_DIR}/${DATE_TAG}.units.tmp"
: > "${UNITS_TMP}"
while IFS=$'\t' read -r -u 9 DB COLL; do
  ENTRY="${DB}"$'\t'"${COLL}"
  [[ -n "${DONE_SET[${ENTRY}]:-}" ]] && continue
  size="${PLAN_SIZE[${ENTRY}]:-0}"
  bounds="${PLAN_BOUNDS[${ENTRY}]:--}"
  if [[ "${bounds}" == "-" ]]; then
    printf '%s\t%s\t%s\t0\t0\t-\t-\n' "${size}" "${DB}" "${COLL}" >> "${UNITS_TMP}"
  else
    IFS=',' read -r -a B <<< "${bounds}"
    n=$(( ${#B[@]} + 1 ))
    for (( i = 1; i <= n; i++ )); do
      [[ -n "${CHUNK_SET[${ENTRY}$'\t'${i}]:-}" ]] && continue
      lo="-"; hi="-"
      (( i > 1 )) && lo="${B[i-2]}"
      (( i < n )) && hi="${B[i-1]}"
      printf '%s\t%s\t%s\t%s\t%s\t%s\t%s\n' "$(( size / n ))" "${DB}" "${COLL}" "${i}" "${n}" "${lo}" "${hi}" >> "${UNITS_TMP}"
    done
  fi
done 9< "${MANIFEST}"
mapfile -t UNIT_LINES < <(sort -t$'\t' -k1,1nr "${UNITS_TMP}")
rm -f "${UNITS_TMP}"
TOTAL_UNITS=${#UNIT_LINES[@]}

PROGRESS_FILE="${STATE_DIR}/${DATE_TAG}.progress"
FAILED_FILE="${STATE_DIR}/${DATE_TAG}.failed"
: > "${PROGRESS_FILE}"; : > "${FAILED_FILE}"

append_line() {  # append_line <file> <text>   (safe from parallel workers)
  ( flock 201; printf '%s\n' "$2" >> "$1" ) 201>>"${APPEND_LOCK}"
}

# ---- dump + upload one unit, retrying with backoff ----
# args: weight(bytes this unit covers) db coll idx n lo hi   (n=0 => whole collection)
run_unit() {
  local weight="$1" db="$2" coll="$3" idx="$4" n="$5" lo="$6" hi="$7"
  local label="${db}.${coll}" key pct range="" attempt=1 delay=10 expected
  local -a qargs=()

  if (( n > 0 )); then
    label+=" [${idx}/${n}]"
    key=$(printf '%s/%s/%s/part-%04d-of-%04d.archive.gz' "${PREFIX}" "${db}" "${coll}" "${idx}" "${n}")
    [[ "${lo}" != "-" ]] && range+="\"\$gte\":{\"\$oid\":\"${lo}\"}"
    if [[ "${hi}" != "-" ]]; then
      [[ -n "${range}" ]] && range+=","
      range+="\"\$lt\":{\"\$oid\":\"${hi}\"}"
    fi
    qargs=(--query="{\"_id\":{${range}}}")
    pct=150    # chunk size is an estimate from a sample, leave room
  else
    key="${PREFIX}/${db}/${coll}.archive.gz"
    pct=120
  fi

  # Upper bound for the gzipped stream: estimate + headroom, never below
  # EXPECTED_SIZE, never above the COS object size limit.
  expected=$(( weight * pct / 100 + 1073741824 ))
  (( expected < EXPECTED_SIZE )) && expected="${EXPECTED_SIZE}"
  (( expected > MAX_EXPECTED_SIZE )) && expected="${MAX_EXPECTED_SIZE}"
  log "    start ${label} (expected-size ${expected}, part ~$(( expected / 10000 / 1048576 )) MiB)"

  while (( attempt <= MAX_RETRIES )); do
    # Object only appears in COS when the multipart upload completes, so a
    # failed attempt never leaves a partial object behind.
    if mongodump --uri="${MONGO_URI}" --db="${db}" --collection="${coll}" ${qargs[@]+"${qargs[@]}"} --archive --gzip --quiet \
         | aws_cos s3 cp - "s3://${BUCKET}/${key}" --expected-size "${expected}" --only-show-errors \
       && aws_cos s3api head-object --bucket "${BUCKET}" --key "${key}" >/dev/null 2>&1; then
      if (( n > 0 )); then
        append_line "${CHUNK_FILE}" "${db}"$'\t'"${coll}"$'\t'"${idx}"
      else
        append_line "${DONE_FILE}" "${db}"$'\t'"${coll}"
      fi
      append_line "${PROGRESS_FILE}" x
      local k; k=$(wc -l < "${PROGRESS_FILE}")
      log "[${k}/${TOTAL_UNITS}] done ${label}"
      return 0
    fi
    log "    [!] ${label} attempt ${attempt}/${MAX_RETRIES} failed; retrying in ${delay}s"
    sleep "${delay}"
    attempt=$((attempt + 1)); delay=$((delay * 2))
  done
  log "    [x] GAVE UP on ${label}"
  append_line "${FAILED_FILE}" "${label}"
  return 1
}

# ---- stop workers (and their mongodump/aws children) on Ctrl-C / kill ----
kill_tree() {
  local kids c
  kids=$(pgrep -P "$1" 2>/dev/null)
  kill "$1" 2>/dev/null
  for c in ${kids}; do kill_tree "${c}"; done
}
on_signal() {
  trap '' INT TERM
  log "[!] interrupted; stopping workers (finished units are kept, re-run to resume)"
  local p
  for p in $(jobs -p); do kill_tree "${p}"; done
  exit 130
}
trap on_signal INT TERM

# ---- worker pool ----
log "[+] ${TOTAL_UNITS} units to upload with ${JOBS} parallel workers"
for line in "${UNIT_LINES[@]}"; do
  IFS=$'\t' read -r W DB COLL IDX N LO HI <<< "${line}"
  while (( $(jobs -rp | wc -l) >= JOBS )); do wait -n || true; done
  run_unit "${W}" "${DB}" "${COLL}" "${IDX}" "${N}" "${LO}" "${HI}" &
done
wait

# ---- a chunked collection is done once all of its chunks are done ----
load_done
FAILED=()
while IFS=$'\t' read -r DB COLL; do
  ENTRY="${DB}"$'\t'"${COLL}"
  [[ -n "${DONE_SET[${ENTRY}]:-}" ]] && continue
  bounds="${PLAN_BOUNDS[${ENTRY}]:--}"
  ok=0
  if [[ "${bounds}" != "-" ]]; then
    IFS=',' read -r -a B <<< "${bounds}"
    n=$(( ${#B[@]} + 1 )); ok=1
    for (( i = 1; i <= n; i++ )); do
      [[ -n "${CHUNK_SET[${ENTRY}$'\t'${i}]:-}" ]] || { ok=0; break; }
    done
    (( ok )) && append_line "${DONE_FILE}" "${ENTRY}"
  fi
  (( ok )) || FAILED+=("${DB}.${COLL}")
done < "${MANIFEST}"

DONE=$(wc -l < "${DONE_FILE}")
echo "--------------------------------------------------------"
if (( ${#FAILED[@]} > 0 )); then
  log "[!] ${DONE}/${TOTAL} collections done. Not finished: ${FAILED[*]}"
  [[ -s "${FAILED_FILE}" ]] && log "[!] Failed units: $(paste -sd, "${FAILED_FILE}")"
  log "[!] Re-run the script to resume; finished units will be skipped."
  exit 1
fi

# Completion marker + manifest so a backup set is verifiably complete.
aws_cos s3 cp "${MANIFEST}" "s3://${BUCKET}/${PREFIX}/_manifest.tsv" --only-show-errors || exit 1
[[ -s "${PLAN}" ]] && { aws_cos s3 cp "${PLAN}" "s3://${BUCKET}/${PREFIX}/_plan.tsv" --only-show-errors || exit 1; }
echo "${TOTAL} collections, finished $(date -u +%FT%TZ)" \
  | aws_cos s3 cp - "s3://${BUCKET}/${PREFIX}/_SUCCESS" --only-show-errors || exit 1

rm -f "${RUN_FILE}" "${PROGRESS_FILE}" "${FAILED_FILE}"
log "[100%] All ${TOTAL} collections uploaded to s3://${BUCKET}/${PREFIX}/"

