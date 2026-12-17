# MongoDB Atlas Backup to IBM Cloud Object Storage (COS)

Back up every database on a MongoDB Atlas cluster to IBM Cloud Object Storage (COS) over the S3-compatible API. Data is streamed (`mongodump | aws s3 cp -`), so nothing is written to local disk.

The recommended way is [`mongo-backup.sh`](mongo-backup.sh). It runs in the background with `nohup`, uploads **one object per collection**, and **resumes from where it stopped** if it fails.

**Contents**

1. [Configuration values](#1-configuration-values)
2. [Prerequisites](#2-prerequisites)
3. [Verify COS access](#3-verify-cos-access)
4. [Recommended: `mongo-backup.sh` (resumable, background)](#4-recommended-mongo-backupsh-resumable-background)
5. [Alternative: simple one-shot commands](#5-alternative-simple-one-shot-commands)
6. [Restore](#6-restore)
7. [Troubleshooting](#7-troubleshooting)
8. [Security](#8-security)

---

## 1. Configuration values

| Item | Value |
|---|---|
| S3 endpoint | `https://s3.us-south.cloud-object-storage.appdomain.cloud` |
| Bucket | `case-2026-09-09-4197` |
| Folder (prefix) used by `mongo-backup.sh` | `mongo-backups-au/` |
| Atlas cluster host (script default) | `azure-b2b-prod-01-boc-m.n2owu.mongodb.net` |
| COS HMAC access key / secret key | `<COS_ACCESS_KEY_ID>` / `<COS_SECRET_ACCESS_KEY>` |
| Mongo user / password | `<DB_USER>` / `<DB_PASSWORD>` |

Get the HMAC keys from the COS service credentials (created with the **Include HMAC Credential** option). Never write real secrets into this file or into the script.

---

## 2. Prerequisites

### 2.1 Install MongoDB Shell and Database Tools (Ubuntu / Debian) and aws CLI

```
#!/bin/bash
set -Eeuo pipefail

# Support both root and non-root execution
if [[ "$EUID" -eq 0 ]]; then
    SUDO=""
else
    SUDO="sudo"
fi

echo "======================================"
echo " Installing MongoDB Tools and AWS CLI"
echo "======================================"

# Dependencies
$SUDO apt-get update
$SUDO apt-get install -y curl gnupg unzip ca-certificates

# MongoDB GPG key
echo "Installing MongoDB GPG key..."

curl -fsSL https://pgp.mongodb.com/server-8.0.asc | \
    $SUDO gpg --dearmor --yes \
    -o /usr/share/keyrings/mongodb-server-8.0.gpg

$SUDO chmod 644 /usr/share/keyrings/mongodb-server-8.0.gpg

# MongoDB repository
echo "deb [ arch=amd64,arm64 signed-by=/usr/share/keyrings/mongodb-server-8.0.gpg ] https://repo.mongodb.org/apt/ubuntu noble/mongodb-org/8.0 multiverse" | \
    $SUDO tee /etc/apt/sources.list.d/mongodb-org-8.0.list > /dev/null

# Install MongoDB tools
$SUDO apt-get update

$SUDO apt-get install -y \
    mongodb-mongosh \
    mongodb-database-tools

# Install AWS CLI v2
echo "Installing AWS CLI v2..."

ARCH=$(uname -m)

case "$ARCH" in
    x86_64)
        AWS_ARCH="x86_64"
        ;;
    aarch64)
        AWS_ARCH="aarch64"
        ;;
    *)
        echo "Unsupported architecture: $ARCH"
        exit 1
        ;;
esac

curl -fsSL \
    "https://awscli.amazonaws.com/awscli-exe-linux-${AWS_ARCH}.zip" \
    -o /tmp/awscliv2.zip

unzip -qo /tmp/awscliv2.zip -d /tmp

$SUDO /tmp/aws/install --update

rm -rf /tmp/aws /tmp/awscliv2.zip

# Verify
echo ""
echo "======================================"
echo " Installation Verification"
echo "======================================"

mongosh --version
mongodump --version
aws --version
flock --version

echo ""
echo "All required tools installed successfully."

```

### 2.3 Configure the AWS CLI profile for IBM COS

1. Create the `.aws` directory and an empty credentials file with restricted permissions:

```bash
mkdir -p /root/.aws
touch /root/.aws/credentials
chmod 700 /root/.aws
chmod 600 /root/.aws/credentials
```

2. Edit the credentials file and add the IBM COS HMAC keys:

```bash
vi /root/.aws/credentials
```

```ini
[ibm-cos]
aws_access_key_id = YOUR_IBM_COS_HMAC_ACCESS_KEY
aws_secret_access_key = YOUR_IBM_COS_HMAC_SECRET_KEY
```

3. Create the config file:

```bash
cat > /root/.aws/config <<'EOF'
[profile ibm-cos]
region = us-south
output = json
EOF

chmod 600 /root/.aws/config
```

4. Verify the profile and COS access:

```bash
aws configure list --profile ibm-cos

aws --endpoint-url https://s3.us-south.cloud-object-storage.appdomain.cloud \
    --profile ibm-cos s3 ls
```

### 2.4 Create a MongoDB backup user in Atlas (required)

Use a dedicated, read-only database user for backups. It becomes `MONGO_USER` / `MONGO_PASS` in `~/.mongo-backup.env`.

1. In the Atlas console, open the project that holds the cluster, then go to **Security → Database Access → Add New Database User**.
2. **Authentication Method:** Password.
3. **Username / Password:** for example `<DB_USER>` and a strong generated password. Save them for the env file.
4. **Built-in Role:** select **Only read any database** (`readAnyDatabase`). This lets `mongosh` list databases and collections and lets `mongodump` read all of them. It cannot modify data.
5. Optional: under **Restrict Access to Specific Clusters/Data Lakes**, limit the user to this cluster.
6. Click **Add User** and wait for the deployment to finish.

Notes:
- The script builds the connection string as `mongodb+srv://${MONGO_USER}:${MONGO_PASS}@...` without URL-encoding. Use a password with letters and digits only, or URL-encode special characters (`@` → `%40`, `:` → `%3A`, `/` → `%2F`, `%` → `%25`), otherwise authentication fails.
- This user is only for backup. Restores need a separate user with write access to the target cluster.
- A `bad auth` or `Authentication failed` error in the log means the user, password or role is wrong.

### 2.5 Whitelist the server's IP in MongoDB Atlas (required)

Atlas only accepts connections from IPs on its **Network Access** allow list. If the server running `mongo-backup.sh` is not on it, the script fails at the start with:

```
MongoServerSelectionError: Server selection timed out after 30000 ms ... Please ensure that your Network Access List allows connections from your IP.
[!] Failed to list collections
```

Do this **before the first run**, and again whenever the server's public IP changes.

1. On the server that will run the backup, find its public IP:
   ```bash
   curl -s ifconfig.me
   ```
2. In the Atlas console, open the project that holds the cluster, then go to **Security → Network Access → Add IP Address**.
3. Enter the IP from step 1 (or use **Add Current IP Address** if you are working from the server itself), add a comment such as `mongo-backup VM`, and click **Confirm**.
4. Wait for the entry to show **Active**. This usually takes under a minute.
5. Test the connection from the server:
   ```bash
   set -a; source ~/.mongo-backup.env; set +a
   mongosh "mongodb+srv://${MONGO_USER}:${MONGO_PASS}@${MONGO_HOST}/?retryWrites=true&w=majority" \
     --quiet --eval 'db.adminCommand("ping")'
   ```
   It should print `{ ok: 1 }`. A timeout means the IP is still not allowed, or the server blocks outbound connections to MongoDB (see below).

Notes:
- Use a **static public IP** or a NAT gateway IP for the server. If the IP changes, backups will fail with the error above.
- Add only the specific IP of the backup server. Do not use `0.0.0.0/0` (open to the world) on a production cluster.
- The IP that matters is the one Atlas sees, which is the server's outbound public IP. Behind a NAT gateway, use the gateway's IP.
- Outbound firewall rules or security groups on the server must allow TCP port `27017` (and DNS) to the Atlas hosts. `mongodb+srv://` also needs outbound DNS SRV lookups.
- If the cluster uses a private endpoint or VPC/VNet peering, whitelist the peered network instead of a public IP.

---

## 3. Verify COS access

```bash
# Top-level bucket contents
aws --endpoint-url https://s3.us-south.cloud-object-storage.appdomain.cloud \
  --profile ibm-cos s3 ls s3://case-2026-09-09-4197/

# Backups written by mongo-backup.sh, with sizes
aws --endpoint-url https://s3.us-south.cloud-object-storage.appdomain.cloud \
  --profile ibm-cos s3 ls s3://case-2026-09-09-4197/mongo-backups-au/ --recursive --human-readable
```

---

## 4. Recommended: `mongo-backup.sh` (resumable, background)

### 4.1 How it works

```mermaid
flowchart TD
    A[Start] --> B{MONGO_USER, MONGO_PASS, MONGO_HOST, FOLDER set?}
    B -- no --> X[Exit with error]
    B -- yes --> C{Another run active? flock}
    C -- yes --> X
    C -- no --> D{current_run exists and FRESH unset?}
    D -- yes --> E[Resume: reuse saved DATE_TAG]
    D -- no --> F[New run: create DATE_TAG and save it]
    E --> G{Manifest exists?}
    F --> G
    G -- no --> H[mongosh lists db and collection pairs and writes manifest]
    G -- yes --> I[Loop over manifest]
    H --> I
    I --> J{Entry in done file?}
    J -- yes --> I
    J -- no --> K[mongodump one collection piped to aws s3 cp]
    K --> L{Upload OK and head-object OK?}
    L -- yes --> M[Append entry to done file]
    L -- no --> N{Attempts left?}
    N -- yes --> O[Backoff wait, then retry]
    O --> K
    N -- no --> P[Record as FAILED and continue]
    M --> I
    P --> I
    I -- manifest finished --> Q{Any failures?}
    Q -- yes --> R[Print failed list and exit 1. Re-run to resume]
    Q -- no --> S[Upload _manifest.tsv and _SUCCESS, delete current_run, exit 0]
```

1. **Pre-flight.** Exits if `MONGO_USER`, `MONGO_PASS`, `MONGO_HOST` or `FOLDER` is not set. Takes a `flock` lock on `~/.mongo-backup-state/lock` so two instances can't run at once.
2. **Run identity.** If `~/.mongo-backup-state/current_run` exists, the script reuses the `DATE_TAG` in it (a resume). Otherwise it creates a new `DATE_TAG` and saves it. `FRESH=1` forces a new run.
3. **Manifest.** On a new run, `mongosh` lists every database and collection pair. It skips the `admin`, `config` and `local` databases and any `system.*` collections. The list is saved to `<DATE_TAG>.manifest` and is not regenerated on resume, so the total (and the percentage) stays stable.
4. **Per-collection backup.** For each manifest entry not yet in `<DATE_TAG>.done`, it runs `mongodump --db=<db> --collection=<coll> --archive --gzip` and pipes it to `aws s3 cp -` with the key `<FOLDER>/<DATE_TAG>/<db>/<coll>.archive.gz`.
5. **Verify and record.** After the upload, `head-object` confirms the object exists. Only then is the collection appended to `.done`. A crash mid-collection leaves no `.done` entry, so that collection is redone on the next run.
6. **Retries.** A failed collection is retried up to `MAX_RETRIES` times (default 5), waiting 10s, 20s, 40s and so on. If it still fails, it is recorded and the loop moves on to the next collection.
7. **Progress.** Each collection logs `[NN%] (done/total) dumping db.coll`. The percentage is the share of collections finished, not bytes.
8. **Finish.**
   - If any collection failed, the script lists them and exits with status 1. Re-running retries only those.
   - If all succeeded, it uploads `_manifest.tsv` and `_SUCCESS` to the run's prefix and deletes `current_run`. The next invocation starts a fresh run.

### 4.2 One-time setup

Keep the password out of the script and out of shell history by using a private env file:

```bash
chmod +x mongo-backup.sh

cat > ~/.mongo-backup.env <<'EOF'
MONGO_USER=<DB_USER>
MONGO_PASS=<DB_PASSWORD>
MONGO_HOST=azure-b2b-prod-01-boc-m.n2owu.mongodb.net
FOLDER=mongo-backups-au
# Optional overrides: BUCKET, AWS_PROFILE_NAME, MAX_RETRIES, EXPECTED_SIZE, STATE_DIR
EOF
chmod 600 ~/.mongo-backup.env
```

### 4.3 Start in the background (nohup)

```bash
set -a; source ~/.mongo-backup.env; set +a
nohup ./mongo-backup.sh >> ~/mongo-backup.log 2>&1 &
echo $! > ~/mongo-backup.pid
disown
```

The command returns immediately and the job keeps running after you log out. `tmux` or `screen` also work if you want to re-attach and watch it.

### 4.4 Monitor

```bash
tail -f ~/mongo-backup.log                 # e.g. "[37%] (12/32) dumping db.coll"
ps -p "$(cat ~/mongo-backup.pid)"          # still running?
wc -l ~/.mongo-backup-state/*.done         # collections finished so far
wc -l ~/.mongo-backup-state/*.manifest     # total collections
```

### 4.5 Resume after a failure, reboot or `kill`

Run the same start command from 4.3 again. Finished collections are skipped and the run continues under the same `<DATE_TAG>` prefix.

To discard an unfinished run and begin a new one, add `FRESH=1`:

```bash
set -a; source ~/.mongo-backup.env; set +a
FRESH=1 nohup ./mongo-backup.sh >> ~/mongo-backup.log 2>&1 &
echo $! > ~/mongo-backup.pid
disown
```

### 4.6 Stop

```bash
kill "$(cat ~/mongo-backup.pid)"           # re-run later to resume
```

### 4.7 Confirm it completed

A backup set is complete only when `_SUCCESS` exists under its prefix:

```bash
aws --endpoint-url https://s3.us-south.cloud-object-storage.appdomain.cloud \
  --profile ibm-cos s3 ls s3://case-2026-09-09-4197/mongo-backups-au/ --recursive | grep -E '_SUCCESS|_manifest'
```

### 4.8 Object layout

```
s3://case-2026-09-09-4197/mongo-backups-au/
└── <DATE_TAG>/                  e.g. 2026-12-17_030000
    ├── <db>/<collection>.archive.gz
    ├── _manifest.tsv            list of db<TAB>collection in this run
    └── _SUCCESS                 present only when every collection finished
```

### 4.9 State files

Stored in `~/.mongo-backup-state/` (or `$STATE_DIR`):

| File | Purpose |
|---|---|
| `current_run` | `DATE_TAG` of the unfinished run. Its presence means "resume". |
| `<DATE_TAG>.manifest` | Frozen list of `db<TAB>collection` to back up. |
| `<DATE_TAG>.done` | Collections already uploaded and verified. |
| `lock` | `flock` lock file that prevents concurrent runs. |

### 4.10 Environment variables

| Variable | Default | Meaning |
|---|---|---|
| `MONGO_USER` | required | Mongo user. |
| `MONGO_PASS` | required | Mongo password. |
| `MONGO_HOST` | required | Atlas cluster host, e.g. `azure-b2b-prod-01-boc-m.n2owu.mongodb.net`. |
| `BUCKET` | `case-2026-09-09-4197` | Target bucket. |
| `FOLDER` | required | Key prefix inside the bucket, e.g. `mongo-backups-au`. |
| `AWS_PROFILE_NAME` | `ibm-cos` | AWS CLI profile holding the COS HMAC keys. |
| `MAX_RETRIES` | `5` | Attempts per collection. |
| `EXPECTED_SIZE` | `107374182400` (100 GiB) | Size hint so `aws s3 cp -` picks large enough multipart parts for a stream. Raise it if one collection can exceed 100 GiB. |
| `STATE_DIR` | `~/.mongo-backup-state` | Where state files are stored. |
| `FRESH` | unset | If set, ignore `current_run` and start a new run. |

### 4.11 Limits

- Resume is per collection. A collection that fails restarts from its beginning.
- The collection list is fixed when a run starts. Collections created later are not in that run.
- The backup is not a point-in-time snapshot across collections, because each collection is dumped separately.

---

## 5. Alternative: simple one-shot commands

These have no resume. If they fail, you start over. Use them for small clusters or quick tests. Set the variables first:

```bash
export MONGO_URI="mongodb+srv://<DB_USER>:<DB_PASSWORD>@<ATLAS_HOST>/?retryWrites=true&w=majority"
export COS_ENDPOINT="https://s3.us-south.cloud-object-storage.appdomain.cloud"
export BUCKET="case-2026-09-09-4197"
export FOLDER="historicalnew"
export DATE_TAG=$(date +%Y-%m-%d_%H%M%S)
```

### 5.1 One file per database

```bash
DATABASES=("database_one" "database_two" "database_three")

for DB in "${DATABASES[@]}"; do
  echo "[*] Dumping and uploading ${DB}..."
  mongodump --uri="${MONGO_URI}" --db="${DB}" --archive --gzip | \
    aws --endpoint-url "${COS_ENDPOINT}" --profile ibm-cos s3 cp - \
    "s3://${BUCKET}/${FOLDER}/${DB}-${DATE_TAG}.archive.gz"
done
```

### 5.2 One archive for the whole cluster

```bash
mongodump --uri="${MONGO_URI}" --archive --gzip | \
  aws --endpoint-url "${COS_ENDPOINT}" --profile ibm-cos s3 cp - \
  "s3://${BUCKET}/${FOLDER}/all-databases-${DATE_TAG}.archive.gz"
```

> Streaming a very large archive from stdin may need `--expected-size <bytes>` on `aws s3 cp` (see `EXPECTED_SIZE` above).

---

## 6. Restore

Use a **target** cluster URI. Restoring into the source cluster can overwrite live data.

### 6.1 One collection (from `mongo-backup.sh`)

```bash
aws --endpoint-url https://s3.us-south.cloud-object-storage.appdomain.cloud --profile ibm-cos \
  s3 cp s3://case-2026-09-09-4197/mongo-backups-au/<DATE_TAG>/<db>/<collection>.archive.gz - | \
  mongorestore --uri="mongodb+srv://<DB_USER>:<DB_PASSWORD>@<TARGET_CLUSTER_HOST>/?retryWrites=true&w=majority" \
    --archive --gzip --nsInclude="<db>.<collection>"
```

### 6.2 A whole database (from `mongo-backup.sh`)

```bash
DATE_TAG=<DATE_TAG>; DB=<db>
EP=https://s3.us-south.cloud-object-storage.appdomain.cloud
PFX=s3://case-2026-09-09-4197/mongo-backups-au/${DATE_TAG}/${DB}/

for KEY in $(aws --endpoint-url "$EP" --profile ibm-cos s3 ls "$PFX" | awk '{print $4}'); do
  echo "[*] Restoring ${DB}/${KEY}"
  aws --endpoint-url "$EP" --profile ibm-cos s3 cp "${PFX}${KEY}" - | \
    mongorestore --uri="mongodb+srv://<DB_USER>:<DB_PASSWORD>@<TARGET_CLUSTER_HOST>/?retryWrites=true&w=majority" \
      --archive --gzip
done
```

Repeat for each database, or loop over the databases listed in `_manifest.tsv`.

### 6.3 From the simple one-shot archives (section 5)

```bash
# One database
aws --endpoint-url https://s3.us-south.cloud-object-storage.appdomain.cloud --profile ibm-cos s3 cp \
  s3://case-2026-09-09-4197/historicalnew/<db>-<DATE_TAG>.archive.gz - | \
  mongorestore --uri="mongodb+srv://<DB_USER>:<DB_PASSWORD>@<TARGET_CLUSTER_HOST>/?retryWrites=true&w=majority" \
    --nsInclude="<db>.*" --archive --gzip

# Entire cluster archive
aws --endpoint-url https://s3.us-south.cloud-object-storage.appdomain.cloud --profile ibm-cos s3 cp \
  s3://case-2026-09-09-4197/historicalnew/all-databases-<DATE_TAG>.archive.gz - | \
  mongorestore --uri="mongodb+srv://<DB_USER>:<DB_PASSWORD>@<TARGET_CLUSTER_HOST>/?retryWrites=true&w=majority" \
    --archive --gzip
```

---

## 7. Troubleshooting

| Symptom | Cause / fix |
|---|---|
| `Set MONGO_USER in the environment` (or `MONGO_PASS`, `MONGO_HOST`, `FOLDER`) | The env file was not loaded. Run `set -a; source ~/.mongo-backup.env; set +a` first. |
| `Another backup is already running` | A previous run still holds the lock. Check `ps -p "$(cat ~/mongo-backup.pid)"`. If nothing is running, the lock is released automatically on process exit, so re-run. |
| `Failed to list collections` / `Server selection timed out ... Network Access List` | The server's public IP is not on the Atlas allow list. See [2.5](#25-whitelist-the-servers-ip-in-mongodb-atlas-required). Other causes are a wrong host or credentials (see [2.4](#24-create-a-mongodb-backup-user-in-atlas-required)). |
| `Authentication failed` / `bad auth` | Wrong `MONGO_USER` / `MONGO_PASS`, a special character in the password that is not URL-encoded, or the user lacks the `readAnyDatabase` role. See [2.4](#24-create-a-mongodb-backup-user-in-atlas-required). |
| Same collection fails every attempt | Read the error in `~/mongo-backup.log`. Common causes are an `EXPECTED_SIZE` smaller than the collection, bad COS keys, or a bucket permission error. |
| A run keeps resuming an old, unwanted run | Start with `FRESH=1`, or delete `~/.mongo-backup-state/current_run`. |
| Want to redo one collection | Delete its line from `~/.mongo-backup-state/<DATE_TAG>.done` and re-run. |
| Job died when the terminal closed | It was not started with `nohup ... &`. Use the command in 4.3, then resume. |

---

## 8. Security

1. **Rotate credentials that were ever shared in plain text.** This covers the COS HMAC keys, the COS API key and the Mongo password. Rotate them in IBM Cloud IAM and Atlas.
2. **Do not commit secrets.** Keep passwords in `~/.mongo-backup.env` (mode `600`) and COS keys in `~/.aws/credentials` (mode `600`). Do not put them in scripts, this README or git history.
3. **Least privilege.** Use a Mongo user with read-only access for backups, and a COS key limited to the backup bucket.
4. **Atlas Network Access.** Allow only the static IP or NAT gateway IP of the machine that runs the backup.
5. **Command history and process lists.** Passing the password inline on the command line exposes it in shell history and `ps`. Use the env file instead.
