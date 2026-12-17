#!/bin/bash
# Resumable MongoDB -> IBM COS backup.
#
# Unit of work = one collection (mongodump --archive --gzip | aws s3 cp -).
# Each finished collection is recorded in a state file, so if the script dies
# (network, Ctrl-C, reboot) simply re-run it: finished collections are skipped
# and the run continues under the SAME DATE_TAG / COS prefix.
#
# Required env vars: MONGO_USER, MONGO_PASS, MONGO_HOST, FOLDER
# (put them in ~/.mongo-backup.env and `set -a; source` it before running)
#
#   ./mongo-backup.sh          # start or resume
#   FRESH=1 ./mongo-backup.sh  # discard unfinished run, start new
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
EXPECTED_SIZE="${EXPECTED_SIZE:-107374182400}"   # upper bound for stdin uploads (bytes)
STATE_DIR="${STATE_DIR:-$HOME/.mongo-backup-state}"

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
DONE_FILE="${STATE_DIR}/${DATE_TAG}.done"
touch "${DONE_FILE}"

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
DONE=$(wc -l < "${DONE_FILE}")
log "[+] ${TOTAL} collections in manifest, ${DONE} already done"

# ---- dump + upload one collection, retrying with backoff ----
backup_one() {
  local db="$1" coll="$2"
  local key="${PREFIX}/${db}/${coll}.archive.gz"
  local attempt=1 delay=10

  while (( attempt <= MAX_RETRIES )); do
    # Object only appears in COS when the multipart upload completes, so a
    # failed attempt never leaves a partial object behind.
    if mongodump --uri="${MONGO_URI}" --db="${db}" --collection="${coll}" --archive --gzip --quiet \
         | aws_cos s3 cp - "s3://${BUCKET}/${key}" --expected-size "${EXPECTED_SIZE}" --only-show-errors \
       && aws_cos s3api head-object --bucket "${BUCKET}" --key "${key}" >/dev/null 2>&1; then
      return 0
    fi
    log "    [!] ${db}.${coll} attempt ${attempt}/${MAX_RETRIES} failed; retrying in ${delay}s"
    sleep "${delay}"
    attempt=$((attempt + 1)); delay=$((delay * 2))
  done
  return 1
}

FAILED=()
# fd 9 for the manifest so mongodump/aws can't swallow the loop's stdin
while IFS=$'\t' read -r -u 9 DB COLL; do
  ENTRY="${DB}"$'\t'"${COLL}"
  if grep -Fxq -- "${ENTRY}" "${DONE_FILE}"; then
    continue
  fi

  DONE=$(wc -l < "${DONE_FILE}")
  log "[$((DONE * 100 / TOTAL))%] (${DONE}/${TOTAL}) dumping ${DB}.${COLL}"

  if backup_one "${DB}" "${COLL}"; then
    echo "${ENTRY}" >> "${DONE_FILE}"
  else
    log "    [x] GAVE UP on ${DB}.${COLL}"
    FAILED+=("${DB}.${COLL}")
  fi
done 9< "${MANIFEST}"

DONE=$(wc -l < "${DONE_FILE}")
echo "--------------------------------------------------------"
if (( ${#FAILED[@]} > 0 )); then
  log "[!] ${DONE}/${TOTAL} done. Failed: ${FAILED[*]}"
  log "[!] Re-run the script to resume; finished collections will be skipped."
  exit 1
fi

# Completion marker + manifest so a backup set is verifiably complete.
aws_cos s3 cp "${MANIFEST}" "s3://${BUCKET}/${PREFIX}/_manifest.tsv" --only-show-errors || exit 1
echo "${TOTAL} collections, finished $(date -u +%FT%TZ)" \
  | aws_cos s3 cp - "s3://${BUCKET}/${PREFIX}/_SUCCESS" --only-show-errors || exit 1

rm -f "${RUN_FILE}"
log "[100%] All ${TOTAL} collections uploaded to s3://${BUCKET}/${PREFIX}/"
