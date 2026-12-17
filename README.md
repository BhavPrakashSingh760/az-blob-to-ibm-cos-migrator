# Azure Blob Storage -> IBM Cloud Object Storage (COPY)

Copies blobs from the Azure container `wmioprod01ltr/mysql-ltr` to an IBM Cloud Object Storage (COS) bucket,
preserving names/paths, bytes, content type and metadata.

* **Copy only.** The tool never writes to or deletes from Azure. Its only Azure calls are list and download.
* **Integrity first.** A blob is marked `copied` only after the destination object has been read back and its
  SHA-256 matches the source bytes.
* **Safe to re-run.** State is checkpointed in SQLite; verified blobs are never re-uploaded, and nothing at the
  destination is overwritten unless you ask for it.
* **Streaming.** Data goes Azure -> memory -> COS. Nothing is written to local disk.

## Contents

1. [Quick start](#quick-start)
2. [How it works](#how-it-works)
3. [Prerequisites and install](#prerequisites-and-install)
4. [Configuration reference](#configuration-reference)
5. [Running a migration (runbook)](#running-a-migration-runbook)
6. [Tuning](#tuning)
7. [Outputs, statuses and the checkpoint](#outputs-statuses-and-the-checkpoint)
8. [Recovery and troubleshooting](#recovery-and-troubleshooting)
9. [Security notes](#security-notes)
10. [Tests](#tests)
11. [Limitations](#limitations)

## Quick start

```bash
python3 -m venv .venv && source .venv/bin/activate && pip install -r requirements.txt
az login && az account set --subscription <subscription_id from config.yaml>

# IBM secrets (see "Secrets"): values come from the COS service credential JSON
mkdir -p .secrets && chmod 700 .secrets
printf '%s' '<"apikey" value>'               > .secrets/cos_api_key
printf '%s' '<"resource_instance_id" value>' > .secrets/cos_instance_id
chmod 600 .secrets/*

# edit config.yaml (azure.*, cos.endpoint_url, cos.bucket, prefixes), then:
python3 azure_to_ibm_cos.py --config config.yaml --dry-run        # 1. look, upload nothing
python3 azure_to_ibm_cos.py --config config.yaml --execute        # 2. copy (resumable)
python3 azure_to_ibm_cos.py --config config.yaml --retry-failed   # 3. only if something failed
python3 azure_to_ibm_cos.py --config config.yaml --verify-only    # 4. final integrity pass
python3 azure_to_ibm_cos.py --config config.yaml --list-destination   # what is in the IBM bucket now
python3 azure_to_ibm_cos.py --config config.yaml --download live/x/file.gz --to ./downloads   # fetch from IBM
```

Do a pilot on one small folder first. See the [runbook](#running-a-migration-runbook).

## How it works

### Components

```mermaid
flowchart LR
    CLI["az login session"] -->|"AzureCliCredential<br/>(or account key fetched via az)"| AZ["Azure Blob<br/>wmioprod01ltr / mysql-ltr<br/>READ-ONLY"]
    AZ -->|"ETag-pinned streaming GET"| W["Worker thread<br/>(one per blob)<br/>SHA-256 + MD5 while streaming"]
    W -->|"PutObject, or multipart parts<br/>with Content-MD5"| COS["IBM COS bucket<br/>(S3 API + IAM API key)"]
    COS -->|"HEAD + streamed read-back"| W
    W --> DB[("state.db<br/>SQLite checkpoint")]
    DB --> R["CSV / JSON reports<br/>JSONL log"]
```

**Why an S3 API?** IBM COS implements the S3 protocol. No AWS account or AWS service is involved: the traffic goes
to IBM Cloud hostnames (`*.cloud-object-storage.appdomain.cloud`) using `ibm-cos-sdk` (IBM's fork of boto3,
imported as `ibm_boto3`) and IBM IAM authentication.

### Authentication

| Side | Mechanism |
|---|---|
| Azure (default, `auth_mode: azure_ad`) | `AzureCliCredential` reuses your `az login` session; needs the data-plane role **Storage Blob Data Reader**. |
| Azure (fallback, `auth_mode: account_key_via_cli`) | The storage account key is fetched at runtime with `az storage account keys list`, held **in memory only** and registered with the log redactor. Broader access than the role; use only if you cannot get the role. |
| IBM COS | IAM API key (exchanged for an OAuth token by the SDK) plus the COS service instance ID (CRN). The HMAC keys (`access_key_id` / `secret_access_key`) in a service credential are **not used**; see [IAM vs HMAC](#iam-vs-hmac). |

#### IAM vs HMAC

A COS service credential can contain an IAM `apikey` and, if it was created with HMAC enabled, an
`cos_hmac_keys` block (`access_key_id` + `secret_access_key`). Both authenticate to the same S3-compatible API:

| | IAM API key (used here) | HMAC keys (not used) |
|---|---|---|
| How requests are signed | OAuth bearer token obtained from IBM IAM; the SDK refreshes it automatically | AWS-style Signature V4 using the key pair |
| Needs the instance CRN | Yes (`ibm_service_instance_id`) | No |
| Long-running jobs | Token refresh handled by the SDK | Static keys, no token exchange |
| Access control | IAM roles (the key here has **Writer**: list, read, write, abort multipart) | Same permissions as the credential's role |

Only one is needed, so the code passes `ibm_api_key_id` and `ibm_service_instance_id`
(`a2c/cos_destination.py`) and never reads HMAC values. They appear nowhere in the config, code or README. If you
no longer need them, delete them (or the whole service credential) in the IBM Cloud console.

### What happens to each blob

```mermaid
flowchart TD
    A["Blob selected"] --> B{"Object already at<br/>destination key?"}
    B -- "no" --> U["Stream Azure to COS<br/>hash while streaming"]
    B -- "yes, same size" --> H["Hash source and read back destination"]
    H -- "SHA-256 equal" --> S["skipped (verified)"]
    H -- "differs" --> O{"overwrite on, or an object<br/>this tool wrote that failed verification?"}
    B -- "yes, different size" --> O
    O -- "no" --> F["failed: destination exists,<br/>overwrite disabled"]
    O -- "yes" --> U
    U --> V["HEAD size, then read back destination<br/>and compare SHA-256"]
    V -- "all checks pass" --> C["copied (verified)"]
    V -- "any mismatch" --> VF["verify_failed"]
```

1. **Discovery.** The container is listed flat (all virtual directories) with metadata, for the selected
   [folders](#copy-only-some-folders) or the whole container. Name, size, content type, last modified, ETag,
   blob type, metadata, HTTP headers and Azure `Content-MD5` are recorded in `state.db`. Total count and size
   are logged before anything is copied.
2. **Existing-object check.** `HEAD` on the destination key. See the flowchart for the outcomes.
   Hashing an existing object means reading the source blob once, so skipping a large pre-existing object still
   costs a source read (unless its SHA-256 is already in the checkpoint).
3. **Upload.**
   * Blobs up to one part (`part_size_mb`, default 16 MiB) use a single `PutObject`.
   * Larger blobs use a multipart upload. The tool reads one part at a time into memory, uploads up to
     `part_concurrency` parts at once, and only reads the next part when an upload slot frees up, so memory stays
     bounded however large the blob is. The part size is raised automatically if a blob would need more than
     10,000 parts (the S3/COS limit).
   * Every part/object is sent with `Content-MD5`; COS rejects a body that does not match.
   * Content type, `Cache-Control`, `Content-Disposition`, `Content-Encoding`, `Content-Language` and user metadata
     are copied. The destination objects also get `a2c-source-etag` metadata. Non-ASCII metadata values are
     percent-encoded (S3 metadata must be ASCII) and listed in `a2c-urlencoded-keys`.
4. **Verification** (all must pass, otherwise the blob is `verify_failed` and is **not** counted as migrated):
   1. the ETag COS returns for each part/object equals the locally computed MD5;
   2. the locally computed MD5 equals Azure's `Content-MD5`, when Azure has one;
   3. destination `HEAD` size equals source size;
   4. the destination object is **streamed back** and its SHA-256 equals the SHA-256 of the bytes read from Azure.

   Azure and COS ETags are never compared with each other, and an HTTP success on upload is never treated as proof.
5. **Record.** Status, sizes, both SHA-256 values, duration, retry count and any error are written to `state.db`
   and to one log line per blob.

> The SHA-256 cannot be stored in the COS object's metadata (metadata is fixed when an upload starts, before the
> hash is known). It lives in `state.db` and the reports.

### Where the data goes (nothing is written to disk)

```
Azure Blob --HTTPS--> RAM of the machine running the tool (one chunk / part at a time) --HTTPS--> IBM COS
```

* Blob bytes are never written to local disk: the code has no temp files and does not use the SDK's
  `download_file` / `upload_file` helpers. The only local files are `state.db` (names, sizes, hashes, status), the
  log and the reports; none contain blob content.
* Azure is read in chunks that are hashed as they pass and collected into a buffer of `part_size_mb`; that buffer is
  uploaded as one part and then freed. Blobs smaller than one part go in a single `PutObject` from memory.
* The read-back used for verification is streamed and hashed, never stored.
* Peak memory is about `workers x (part_concurrency + 1) x part_size_mb` (see [Memory](#memory)), regardless of
  blob size. A 41 GiB blob does not need 41 GiB of RAM.
* Both legs use HTTPS (TLS): the Azure Blob endpoint and the COS endpoint must be `https://`.
* The data does **not** flow cloud-to-cloud. It crosses the network of the machine running the tool twice (down from
  Azure, up to COS) plus once more for the read-back. Run the tool on a well-connected host.
* Caveats outside the tool's control: the OS may page memory buffers to swap under memory pressure, and anyone with
  root or debugger access to the host can read process memory. Credentials are held in memory (Azure key, in the
  fallback mode) or in `.secrets/` with mode 600.

### ETag, MD5 and SHA-256

| Term | What it is | How it is used here |
|---|---|---|
| **ETag** | A version tag assigned by the storage service. On **Azure** it is an opaque ID that changes whenever the blob is modified (not a content hash). On **COS/S3** a single-part upload's ETag is the MD5 of the content, while a multipart ETag is `MD5(concatenated part MD5s)-<parts>`, which depends on the part size. | **Never compared between Azure and COS** and never used as proof of integrity. Azure's ETag pins every read (`If-Match`, see [Source consistency](#source-consistency)) and is stored as `a2c-source-etag` object metadata. COS's returned ETag is checked against the locally computed MD5. |
| **MD5** | 128-bit hash. Not collision-resistant against an attacker, but fine for detecting accidental corruption, and natively supported by S3/COS. | Sent as `Content-MD5` on every part/object so COS rejects corrupted bytes immediately (only that part is retried). Also compared with Azure's `Content-MD5` when Azure has one. |
| **SHA-256** | 256-bit cryptographic hash. Neither Azure nor COS stores it. | The end-to-end proof. It is computed while streaming from Azure, and again by streaming the object back from COS. The blob is `copied` only if the two are equal. |

While streaming, one pass over each chunk updates a running SHA-256 and a running MD5, so hashing adds only a few
bytes of state and no extra reads of the source.

### Source consistency

Every Azure read is conditional on the ETag seen at discovery (`If-Match`). If the blob is modified or replaced
while being copied (for example a backup file that is still being written), the copy fails with
"changed during copy" instead of storing a mixture of old and new bytes. Re-run later; discovery picks up the new
ETag. Downloads are never decompressed, so bytes are stored exactly as they are in Azure.

### Failure handling: four layers

| Layer | Scope | Behaviour |
|---|---|---|
| 1. Request retry | each Azure read, each COS call, each multipart part | Up to `max_retries` retries with exponential backoff and full jitter: wait is a random value in `[0, min(backoff_max_seconds, backoff_base_seconds x 2^attempt)]`. Retried: connection resets/timeouts, truncated reads, HTTP 408/429/500/502/503/504, COS codes such as `SlowDown`, `RequestTimeout`, `InternalError`, `ServiceUnavailable`, `ExpiredToken`. **Not** retried: 400/403/404, integrity errors. |
| 2. Azure stream resume | one blob download | If the download dies mid-stream, it is re-opened at the current byte offset (same ETag condition), so the blob does not restart and the byte stream stays contiguous. |
| 3. Blob retry | one blob | If a transient failure still escapes layer 1, the whole blob is attempted again, up to 2 more times (or `max_retries` if smaller). A failed multipart upload is aborted first so no orphaned parts are left. |
| 4. Re-run | whole migration | Blobs that still failed are recorded as `failed` / `verify_failed` / `missing` and are retried with `--retry-failed`, without touching blobs that already succeeded. |

One failing blob never stops the others.

### Resume and idempotency

* `state.db` is updated after every blob. Re-running `--execute` continues where it stopped.
* On each run, blobs left `in_progress` by a crash go back to `pending`; blobs whose source ETag or size changed
  are reset and re-evaluated.
* Blobs recorded as done get a cheap `HEAD` check before being trusted: if the destination object is gone, or its
  size differs, the blob is queued again. (So changing `key_prefix` or the bucket simply queues the affected blobs
  again; it does not corrupt anything.)
* Leftover incomplete multipart uploads for keys this run manages are aborted at start. Uploads for other keys
  in the bucket are left alone.
* The resume unit is the blob: an interrupted multipart upload is aborted and that blob starts over. Everything
  already verified is skipped.
* **Graceful stop.** Ctrl+C or SIGTERM stops new work, aborts in-flight multipart uploads, leaves those blobs
  `pending`, writes the reports and exits with code 130. A second Ctrl+C exits immediately.

### Safety guarantees

| Rule | How it is enforced |
|---|---|
| Azure is never modified | Only `list_blobs` and `download_blob` are used. No upload/delete/set-property calls exist in the code. |
| No overwrite by default | An existing destination object is skipped only if its SHA-256 equals the source. A different one makes the blob `failed` unless `transfer.overwrite: true` or `--overwrite`. The single exception: an object that this tool itself wrote and that failed verification may be replaced on `--retry-failed`. |
| No secrets in config or logs | A literal key in YAML is rejected. All log output passes through a redactor that masks the IBM key, the instance ID and the Azure account key (when used), and token/key-looking values. |
| Dry run is read-only | It lists Azure and `HEAD`s COS. It writes only local files (`state.db` and the dry-run reports). |

## Prerequisites and install

1. Python 3.8+ (unit tests run on 3.12; a real copy has run on 3.8), Azure CLI, and an active `az login`. The tool verifies the active subscription is
   `b4a548db-55e3-40bb-b7c7-381892cfd8a8` and does **not** change it (`az account set --subscription ...`).
2. Azure access to the container, one of:
   * the **Storage Blob Data Reader** role on the storage account or container (data-plane RBAC; `Reader` or
     `Owner` alone are not enough, and without the role preflight fails with a 403), or
   * `azure.auth_mode: account_key_via_cli`, which needs permission to list the account keys.
3. An IBM COS bucket, plus an IBM API key with at least the **Writer** role on it and the instance CRN.
4. Network access from the machine to `*.blob.core.windows.net`, `iam.cloud.ibm.com` and the COS endpoint.

```bash
python3 -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt
```

## Configuration reference

Everything lives in `config.yaml`. It never contains secrets.

### `azure:`

| Key | Default | Meaning |
|---|---|---|
| `subscription_id` | required | Must equal the active `az` subscription, otherwise preflight stops. |
| `resource_group` | `""` | Used for an ARM sanity check; **required** when `auth_mode` is `account_key_via_cli`. |
| `storage_account` | required | `wmioprod01ltr`. |
| `container` | required | `mysql-ltr`. |
| `prefixes` | `[]` | Folders to copy. Empty = the whole container. See below. (The older single `prefix:` key is still accepted.) |
| `auth_mode` | `azure_ad` | `azure_ad` or `account_key_via_cli`. |

### `cos:`

```yaml
cos:
  endpoint_url: "https://s3.us-south.cloud-object-storage.appdomain.cloud"
  bucket: "case-2026-09-09-4197"
  key_prefix: ""
  api_key_file: ./.secrets/cos_api_key
  service_instance_id_file: ./.secrets/cos_instance_id
```

| Key | Default | Meaning |
|---|---|---|
| `endpoint_url` | required | S3 endpoint **for the region the bucket lives in** (must be `https://`). See below. |
| `bucket` | required | Destination bucket. It must already exist; the tool never creates buckets. |
| `key_prefix` | `""` | Put in front of every destination object name. `""` stores `live/x/file.gz` as-is; `"azure-mysql-ltr/"` stores `azure-mysql-ltr/live/x/file.gz`. Include the trailing `/`. Decide before the first `--execute`; changing it later creates a second copy under the new path. |
| `api_key_file`, `service_instance_id_file` | none | Files that contain only the value. Environment variables win if set. |
| `api_key_env`, `service_instance_id_env` | `IBM_COS_API_KEY`, `IBM_COS_SERVICE_INSTANCE_ID` | Names of the environment variables to read. |
| `auth_endpoint` | `https://iam.cloud.ibm.com/identity/token` | IAM token URL. |

### `transfer:` (see [Tuning](#tuning))

| Key | Default | Meaning |
|---|---|---|
| `workers` | 4 | Blobs copied in parallel. |
| `part_size_mb` | 16 | Multipart part size, minimum 5. Blobs up to this size use one `PutObject`. |
| `part_concurrency` | 2 | Parts uploaded in parallel for one large blob. |
| `max_retries` | 5 | Retries per request (layer 1 above). |
| `backoff_base_seconds` | 1.0 | Starting backoff. |
| `backoff_max_seconds` | 60.0 | Backoff cap. |
| `overwrite` | `false` | Allow replacing destination objects that differ. Leave `false` unless you mean it. |

### `output:`

| Key | Default | Meaning |
|---|---|---|
| `directory` | `./migration_output` | `state.db`, log and reports. Use a separate directory per destination bucket/prefix. |
| `log_level` | `INFO` | `DEBUG`, `INFO`, `WARNING`, `ERROR`. |

### Choosing the COS endpoint

`https://control.cloud-object-storage.cloud.ibm.com/v2/endpoints` is IBM's **catalog** of COS endpoints, not an
endpoint you can upload to. Pick the entry that matches your bucket's location and where the tool runs:

| Where the tool runs | Endpoint type |
|---|---|
| Outside IBM Cloud (laptop, WSL, Azure VM) | **public** |
| Inside IBM Cloud, same region | private |
| Over IBM Cloud Direct Link | direct |

For the regional `us-south` bucket used here:

| Type | Endpoint |
|---|---|
| public (**used**) | `https://s3.us-south.cloud-object-storage.appdomain.cloud` |
| private | `https://s3.private.us-south.cloud-object-storage.appdomain.cloud` |
| direct | `https://s3.direct.us-south.cloud-object-storage.appdomain.cloud` |

The endpoint must match the bucket's location. This bucket answered on the `us-south` endpoint and returned
HTTP 404 on the `us`, `eu-de`, `eu`, `jp-tok`, `au-syd`, `ap` and `syd.ap` endpoints. If preflight says the bucket
does not exist, check the region first (IBM Cloud console > bucket > **Configuration**).

> **Open question for this project:** the bucket was expected to be in Australia, but it only resolves on
> `us-south`. Either it really is a `us-south` bucket, or a bucket with the same name exists in another account, or
> a different bucket was intended (the instance also has `australia-backup` and `ap-case-*` buckets). Confirm this
> before a large copy. If you switch bucket or region, use a new `output.directory`, or expect the affected blobs
> to be re-queued. The Azure and COS regions are independent: the data streams through the machine running the
> tool, so choose the host for network quality, not to match either region.

### Secrets

Resolved in this order; a literal `api_key:` in the YAML is refused.

1. Environment variables `IBM_COS_API_KEY` and `IBM_COS_SERVICE_INSTANCE_ID`.
2. The files named by `api_key_file` / `service_instance_id_file` (each holds only the value; `chmod 600`;
   `.secrets/` is in `.gitignore`).

**Step by step**

1. **Get a service credential.** In the IBM Cloud console open the COS instance > **Service credentials** and
   create (or open) a credential with the **Writer** role. It is a JSON document.
2. **Map two fields.** Only these are used:

   | JSON field | Goes into | Notes |
   |---|---|---|
   | `apikey` | `.secrets/cos_api_key` | The IAM API key. |
   | `resource_instance_id` | `.secrets/cos_instance_id` | The full CRN, ending in `::`. |

   Everything else is ignored, including `cos_hmac_keys` (see [IAM vs HMAC](#iam-vs-hmac)), `iam_apikey_id`,
   `iam_serviceid_crn` and `endpoints`.
3. **Write the files.** Only the value, with no quotes (surrounding whitespace and a trailing newline are stripped):
   ```bash
   mkdir -p .secrets && chmod 700 .secrets
   printf '%s' '<apikey from the service credential>'       > .secrets/cos_api_key
   printf '%s' '<resource_instance_id from the credential>' > .secrets/cos_instance_id
   chmod 600 .secrets/*
   ```
4. **Check the paths in `config.yaml`** (these are the defaults, so normally no change is needed):
   ```yaml
   cos:
     api_key_file: ./.secrets/cos_api_key
     service_instance_id_file: ./.secrets/cos_instance_id
   ```
5. **Or use environment variables instead of files** (they win if both are set):
   ```bash
   export IBM_COS_API_KEY='<apikey>'
   export IBM_COS_SERVICE_INSTANCE_ID='<resource_instance_id>'
   ```
6. **Check them.** `--list-destination` needs only these secrets and no Azure login, so it is a quick test:
   ```bash
   python3 azure_to_ibm_cos.py --config config.yaml --list-destination
   ```
   `Configuration error: Secret 'cos.api_key' not found` means a file is missing or the path is wrong; HTTP 403
   means a wrong key or instance ID, or a key without the Writer role.

Never put the key in `config.yaml` or commit `.secrets/`. To replace a key later, see
[Common situations](#common-situations).

### Copy only some folders

Set `azure.prefixes` in `config.yaml`, or pass `--prefix` (repeatable; replaces the config list for that run):

```bash
python3 azure_to_ibm_cos.py --config config.yaml --dry-run \
    --prefix live/wmio-prod-01-wmiodb01/2026/10/20261019 \
    --prefix historical/wmio-prod-01-wmiodb01-temp/2026/10/20261015
```

* `live/db1` means the folder `live/db1/`, so it does **not** also match `live/db1-temp/...`.
* A trailing `*` means a raw name prefix: `historical/x_bic_*` matches files starting with `x_bic_`.
* No prefixes at all copies the whole container. An empty `--prefix ""` is rejected rather than silently widening
  to everything.
* Blobs keep their full original path at the destination, and a blob matching several prefixes is copied once.
* One checkpoint serves all runs, so folders can be migrated in separate runs. Each run's reports cover only the
  folders selected in that run. Use the same `--prefix` values with `--retry-failed` and `--verify-only` to limit
  them to those folders.

### Command-line options

| Option | Meaning |
|---|---|
| `--config PATH` | Required. |
| `--dry-run` | Discover blobs, compare with the destination, upload nothing. |
| `--execute` | Copy everything not yet migrated (resumes automatically). |
| `--retry-failed` | Retry only `failed`, `verify_failed` and `missing` blobs. |
| `--verify-only` | Check destination objects against the source; uploads nothing. |
| `--list-destination` | List the objects in the COS bucket (key, size, last modified, ETag). Read-only; needs no Azure login and does not touch the checkpoint. See [Listing the destination](#listing-the-destination). |
| `--download NAME` | Download an object (blob name) or a folder (name ending in `/`) from COS. Repeatable. Read-only; verifies size and SHA-256. See [Downloading from IBM](#downloading-from-ibm). |
| `--to DIR` | Local folder for `--download` (default `./downloads`). Blob paths are recreated under it. |
| `--prefix FOLDER` | Limit to a folder (repeatable). Overrides `azure.prefixes`. With `--list-destination` it narrows the listing to that folder. |
| `--workers N` | Override `transfer.workers`. |
| `--overwrite` | Override `transfer.overwrite` to `true` for this run. |

Exactly one of the six mode flags is required. Every mode except `--list-destination` and `--download` starts with the same preflight: `az` installed, login
active, subscription matches, container readable, COS credentials valid, bucket exists and is accessible.

**Exit codes:** `0` everything selected is done; `1` some blobs are not done (failed, verification failure,
missing or still pending); `2` configuration error; `3` preflight failed; `130` interrupted.

## Running a migration (runbook)

1. **Pilot.** Pick the smallest folder and run all of it:
   ```bash
   python3 azure_to_ibm_cos.py --config config.yaml --dry-run  --prefix <small/folder>
   python3 azure_to_ibm_cos.py --config config.yaml --execute  --prefix <small/folder>
   python3 azure_to_ibm_cos.py --config config.yaml --verify-only --prefix <small/folder>
   ```
   Check `summary.csv`, then confirm in the COS console that the objects and their paths look right, and note
   the throughput from the log (see [Tuning](#tuning)).
2. **Dry run for the real selection.** Review blob count, total size and `dry_run.csv` (all `would_upload` on a
   fresh bucket).
3. **Execute** in a session that survives disconnects. Closing the terminal sends SIGHUP, which the tool does not
   handle, so a plain foreground run is killed (the work is resumable, but in-flight uploads are lost):
   ```bash
   source .venv/bin/activate
   setsid nohup python3 azure_to_ibm_cos.py --config config.yaml --execute > run.out 2>&1 &
   echo $! > run.pid
   # or: tmux new -s migrate   (detach Ctrl+B then D, re-attach: tmux attach -t migrate)
   ```
   Be logged in (`az login`) before launching in the background. In WSL the job also stops if the distro shuts
   down (`wsl --shutdown`, Windows restart). Do not run two instances against the same `output.directory`.
4. **Watch progress:**
   ```bash
   tail -f run.out                                              # "Progress: n/N blobs processed"
   grep -c '"msg": "blob copied:' migration_output/migration.log.jsonl
   grep -E 'retry [0-9]+/' migration_output/migration.log.jsonl | tail     # transient errors being retried
   ```
5. **Stop** with Ctrl+C (foreground) or `kill -TERM $(cat run.pid)`; wait for the summary. Re-run `--execute` to resume.
6. **Fix failures:** open `failed_blobs.csv`, read the `error` column ([troubleshooting](#recovery-and-troubleshooting)),
   fix the cause, then `--retry-failed`.
7. **Final check:** `--verify-only`, then read `summary.csv`: every selected blob should be `copied` or `skipped`
   and completion should be 100%.

### Pilot result (recorded)

First real run: `--execute` with
`--prefix historicalnew/wmio-prod-01-wmiodb01-temp/2026/10/20261017`, from a WSL machine, Python 3.8, with
`auth_mode: account_key_via_cli`, to bucket `case-2026-09-09-4197` on the `us-south` public endpoint.

| Item | Result |
|---|---|
| Blobs selected | 25 (460.52 MiB) |
| `copied` (uploaded and SHA-256 verified) | 25 |
| `failed`, `verify_failed`, `missing`, `pending` | 0 |
| Completion | 100% by blobs and by bytes |
| Throughput | about 0.3 MiB/s up and 0.2 MiB/s down (see below) |

The result is correct but the link was very slow, with round-trip times of 0.3 to 1.8 s and 30 to 40% TCP
retransmits to the COS endpoint. At that speed the 44 GiB day folders and the 233 GiB container are impractical
from that machine. Run the larger folders from a better-connected host before continuing.

Container size for planning (537 block blobs, 232.69 GiB; five blobs are about 41 GiB each):

| Folder | Blobs | Size |
|---|---|---|
| `live/wmio-prod-01-wmiodb01/2026/10` | 115 | 44.35 GiB |
| `historical/wmio-prod-01-wmiodb01-temp/2026/10` | 118 | 50.65 GiB |
| `historicalnew/wmio-prod-01-wmiodb01-temp/2026/10` | 304 | 137.69 GiB |

**Cost awareness.** For the selected blobs the tool reads each source blob from Azure once, uploads it to COS, and
reads the object back from COS once for verification. So the data volume crosses the network roughly three times.
Check the data-transfer and request pricing for your Azure account and your IBM COS plan before a large run;
the read-back is the price of the SHA-256 integrity guarantee.

## Tuning

### What each knob does

| Setting | Raising it | Lowering it | Notes |
|---|---|---|---|
| `workers` | More blobs in flight: the main throughput lever | Gentler on bandwidth, APIs and memory | Useless beyond the number of blobs you actually have. Each Azure read is a single sequential stream per blob. |
| `part_concurrency` | Faster upload of a single large blob | Less memory | Only affects blobs larger than `part_size_mb`. |
| `part_size_mb` | Fewer requests per large blob; better for fast links | Less memory per in-flight part | Min 5. Auto-raised for very large blobs (10,000-part limit). A larger part also means a failed part costs more to resend. |
| `max_retries`, `backoff_*` | Rides out longer outages | Fails fast | Worst-case wait per request with the defaults is about 31 s of backoff in total. |
| `overwrite` | Replaces differing objects | n/a | A correctness setting, not a speed one. |

### Memory

Peak buffer memory is roughly `workers x (part_concurrency + 1) x part_size_mb`. A worker copying a blob smaller
than one part only holds that blob. Examples:

| workers | part_size_mb | part_concurrency | approx. peak buffers |
|---|---|---|---|
| 2 | 8 | 1 | 32 MiB |
| 4 (default) | 16 | 2 | 192 MiB |
| 5 | 32 | 4 | 800 MiB |
| 8 | 32 | 4 | 1.25 GiB |

Add a few hundred MiB for Python and the SDKs. The HTTP connection pool is sized automatically from
`workers x (part_concurrency + 2)`.

### Starting points (measure on the pilot, then adjust)

| Situation | Suggested settings |
|---|---|
| Small VM or laptop (about 2 GiB RAM) | `workers: 2`, `part_size_mb: 8`, `part_concurrency: 1` |
| Default, mixed sizes | `workers: 4`, `part_size_mb: 16`, `part_concurrency: 2` |
| A few very large blobs (like the roughly 41 GiB dumps) and a fast link | `workers` = number of large blobs (up to about 5), `part_size_mb: 32`, `part_concurrency: 4` |
| Many small blobs | `workers: 8` to `16`; `part_*` barely matter |

### Estimating duration

Each blob is processed as: stream Azure -> COS, then read back from COS. Plan for about two passes over the data.
With an aggregate throughput of `T` MiB/s (all workers combined), elapsed time is about
`2 x size_MiB / T`. Rough guide, not a measurement:

| Selection | 50 MiB/s | 100 MiB/s | 200 MiB/s |
|---|---|---|---|
| 44 GiB (one day folder, about 115 blobs) | about 30 min | about 15 min | about 8 min |
| 233 GiB (whole container) | about 2.7 h | about 1.3 h | about 40 min |

**Check the link before trusting these numbers.** On a degraded network the tool still works but can be orders of
magnitude slower: a first real run from a laptop over WSL to the COS `us-south` endpoint saw round-trip times of
0.3 to 1.8 s and 30 to 40% TCP retransmits, giving about 0.3 MiB/s. If the pilot is far below 10 MiB/s, run the
tool from a better-connected machine (a VM in the same cloud or region as one of the two stores) rather than
tuning settings. See "Reading the symptoms" and the check below.

Measure real throughput from the pilot's log, per blob in MiB/s:

```bash
python3 - <<'EOF'
import json
for line in open("migration_output/migration.log.jsonl"):
    r = json.loads(line)
    if r.get("status") == "copied" and r.get("duration_s"):
        print(f'{r["source_size"]/1048576/r["duration_s"]:8.1f} MiB/s  {r["source_size"]/1073741824:7.2f} GiB  {r["blob"]}')
EOF
```

(`duration_s` includes the read-back, so this is the end-to-end rate per blob.)

### Reading the symptoms

| You see | Likely cause | Try |
|---|---|---|
| Many `retry n/m` warnings with `SlowDown`, 429 or 503 | COS or Azure is throttling | Lower `workers` (and `part_concurrency`) |
| Low MiB/s but no errors, CPU idle | Network-bound, or too little parallelism | Raise `workers`; for large blobs raise `part_concurrency` |
| One large blob always the last to finish | Single-stream Azure read bound | Start large blobs early (they are scheduled biggest-first) and keep other workers busy with smaller ones |
| Throughput well under 1 MiB/s, no retry warnings, `ss -ti` shows high `rtt` and `bytes_retrans` for the COS connections | Lossy or congested network path (VPN, Wi-Fi, WSL networking) | Run from a better-connected host; settings will not fix this. Do not Ctrl+C a large blob mid-upload: it restarts from zero |
| Memory growing or OOM kill | Buffers too large for the host | Lower `part_size_mb`, `part_concurrency` or `workers` |
| Timeouts on large parts | Slow or unstable link | Lower `part_size_mb`; raise `max_retries` |
| "changed during copy" errors | Blob is still being written at the source | Re-run once the backup job has finished |

## Outputs, statuses and the checkpoint

Everything is written under `output.directory` (default `./migration_output`).

| File | Content |
|---|---|
| `summary.csv` / `summary.json` | Total source blobs and size, copied, skipped, failed, checksum-verification failures, missing destination objects, pending, bytes transferred, total duration, completion % (by blob count and by bytes), and the names of failed/verification-failed/missing blobs. |
| `blobs.csv` / `blobs.json` | Per blob: `blob_name`, `dest_key`, `source_size`, `destination_size`, `status`, `verification`, source and destination SHA-256, `duration_seconds`, `retry_count`, `bytes_transferred`, content type, last modified, source ETag, `error`. |
| `failed_blobs.csv` | The `failed`, `verify_failed` and `missing` blobs, same columns. |
| `dry_run.csv` / `dry_run.json` | Per blob action: `would_upload`, `already_migrated`, `exists_same_size_will_verify`, `exists_size_mismatch`. |
| `destination_objects.csv` / `.json` | Output of `--list-destination`: `key`, `size`, `last_modified`, `etag`, `storage_class` per object, plus a summary (count, total bytes). |
| `migration.log.jsonl` | Structured log, one JSON object per line. Each blob produces one event with `blob`, `dest_key`, `source_size`, `dest_size`, `status`, `verification`, `retry_count`, `duration_s`, `error`. |
| `state.db` | SQLite checkpoint. Keep it if you want to resume. |

Reports are regenerated at the end of every non-dry run (also after an interruption). "Total migration duration"
is the sum of all execute, retry and verify runs recorded in `state.db`, including the run that produced the
report. A dry run does not add to it. (Reports written by older versions of the tool left the current run out, so
the first run showed `0.0`; re-running any non-dry mode regenerates the reports with the correct total.)

### Statuses

```mermaid
stateDiagram-v2
    [*] --> pending: discovered
    pending --> in_progress: worker starts
    in_progress --> copied: uploaded and verified
    in_progress --> skipped: identical object already present
    in_progress --> failed: error, source changed, or destination differs and overwrite is off
    in_progress --> verify_failed: size or checksum mismatch
    in_progress --> pending: interrupted
    failed --> pending: --retry-failed
    verify_failed --> pending: --retry-failed
    missing --> pending: --retry-failed
```

| Status | Meaning |
|---|---|
| `pending` | Not copied yet, or interrupted and waiting to resume. |
| `in_progress` | A worker is on it (also what a crash leaves behind; reset on the next run). |
| `copied` | Uploaded and independently verified. |
| `skipped` | Already at the destination with identical SHA-256; nothing uploaded. |
| `failed` | Transfer error, source changed mid-copy, or a differing object exists and overwrite is off. |
| `verify_failed` | Uploaded but size or checksum did not match. Not counted as migrated. |
| `missing` | The destination object is absent (found by `--verify-only` or by a post-upload check). |

### `--verify-only`

* Does a `HEAD` and a streamed read-back of every selected destination object and compares size and SHA-256
  with the **source SHA-256 recorded when the blob was copied**. Azure is re-read only for blobs that have no
  recorded hash.
* It updates statuses, so a mismatch shows up as `verify_failed` and is fixable with `--retry-failed`.
* Blobs that have not been copied yet appear as `missing`. Run it after `--execute`, not before.

### Listing the destination

```bash
python3 azure_to_ibm_cos.py --config config.yaml --list-destination                       # whole bucket
python3 azure_to_ibm_cos.py --config config.yaml --list-destination --prefix live/wmio-prod-01-wmiodb01/2026/10
```

* Uses only `ListObjectsV2` (paginated), so it cannot change anything in the bucket or in Azure.
* Lists everything under `cos.key_prefix`; `--prefix` narrows it to a folder. It ignores `azure.prefixes`, so it
  shows what is really in the bucket, not what a config selection would copy.
* Prints the first 50 objects and the total count and size, and writes the full list to
  `destination_objects.csv` and `destination_objects.json` in `output.directory`.
* It shows what exists, not whether it is correct. For integrity use `--verify-only`.
* It needs only the COS credentials (`az login` is not required), so a teammate can run it with their own
  read-only key. Give them an IBM IAM **Reader** or **Content Reader** role on the bucket instead of the Writer key
  this tool uses for copying. The listing makes only `HeadBucket` and `ListObjectsV2` calls, which read-only roles
  allow, but this has not been tested with a read-only key here; if the preflight message mentions the Writer role,
  ignore that wording for this mode and check the key's role instead.

### Downloading from IBM

```bash
# one file (name as shown by --list-destination, without cos.key_prefix)
python3 azure_to_ibm_cos.py --config config.yaml --download historicalnew/wmio-prod-01-wmiodb01-temp/2026/10/20261017/<file>.sql.gz --to ./downloads
# a whole folder (note the trailing slash); --download can be repeated
python3 azure_to_ibm_cos.py --config config.yaml --download historicalnew/wmio-prod-01-wmiodb01-temp/2026/10/20261017/ --to ./downloads
```

* The object is streamed from COS to `<--to>/<blob path>`, so folders are recreated. A name ending in `/` downloads
  everything under that folder; a name without it downloads exactly that one object.
* Each file is written to `<name>.part` first and renamed only after it passes the checks, so you never see a
  half-written file under the final name. A failed or interrupted download removes the `.part` file.
* Checks: the byte count equals the object size, and the SHA-256 of the downloaded bytes equals the value recorded in
  `state.db` when the blob was copied. If there is no recorded hash (for example the object was not copied by this
  tool), only the size is checked and the output says so.
* Never overwrites a local file unless you pass `--overwrite`; existing files are reported as skipped.
* Paths that would escape the `--to` folder are refused.
* Read-only for Azure and COS, and needs no `az login`. Network drops are retried and resumed with range requests.
* Downloaded files are plain copies of sensitive backups on local disk. Put `--to` somewhere protected, and delete
  them when done.
* Without this tool you can also use any S3 client (for example the AWS CLI with `--endpoint-url` and HMAC keys), or
  the IBM Cloud console for single files. This mode just reuses your config and secrets and checks integrity.

### Inspecting the checkpoint

```bash
sqlite3 migration_output/state.db \
  "select status, count(*), round(sum(source_size)/1073741824.0,2) as GiB from blobs group by status;"
# no sqlite3? use Python:
python3 -c "import sqlite3;print(sqlite3.connect('migration_output/state.db').execute('select status,count(*) from blobs group by status').fetchall())"
```

### Tracing what has been uploaded

These work while `--execute` is running. `state.db` only reflects blobs that have finished; an in-flight blob
shows as `in_progress`. Use `.schema blobs` in `sqlite3` to see all column names.

| Where | Command | Shows |
|---|---|---|
| Checkpoint | the `sqlite3` query above | Counts and GiB per status. `copied` = uploaded and SHA-256 verified; `skipped` = already in the bucket with identical content. |
| Log, live | `tail -f migration_output/migration.log.jsonl` (or `tail -f run.out` if started with `nohup`) | Per-blob events and `Progress: n/N blobs processed`. |
| Log, finished blobs | `grep -c '"msg": "blob copied:' migration_output/migration.log.jsonl` and `grep '"msg": "blob copied:' migration_output/migration.log.jsonl \| tail -5` | How many finished, and the latest ones. |
| Log, retries | `grep -E 'retry [0-9]+/' migration_output/migration.log.jsonl \| tail` | Transient errors being retried. |
| Bucket | `python3 azure_to_ibm_cos.py --config config.yaml --list-destination --prefix <folder>` | What is really in COS (first 50 objects, total count and size; full list in `destination_objects.csv`). Read-only, needs no Azure login. The IBM Cloud console (bucket > Objects) shows the same. |
| Reports | `summary.csv`, `blobs.csv`, `failed_blobs.csv` in `migration_output/` | Written after a run or Ctrl+C: totals and completion %, one row per blob (status, sizes, both SHA-256 values, error), and what needs `--retry-failed`. |
| Integrity | `--verify-only` | Re-reads every selected object from COS and compares its SHA-256 with the recorded one. Do not run it while `--execute` is running on the same `output.directory`. |

### Stopping and re-running

Stopping and re-running is supported; the copy is resumable.

* **Stop cleanly:** press Ctrl+C **once** (foreground) or `kill -TERM $(cat run.pid)` (background) and wait. The
  tool stops new work, aborts in-flight multipart uploads, leaves those blobs `pending`, writes the reports and
  exits with code 130.
* **Do not** press Ctrl+C a second time, use `kill -9`, or close the terminal of a foreground run. Those exit
  uncleanly (state stays safe, but in-flight uploads are lost and stale multipart uploads are only aborted on the
  next run).
* **Cost of stopping:** the resume unit is the blob, so a blob that was mid-upload restarts from zero. On a slow
  link, stop right after a `blob copied:` log line if you can. Blobs already `copied` are never re-uploaded.
* **Re-run:** `python3 azure_to_ibm_cos.py --config config.yaml --execute`. Keep the same config and
  `output.directory` (changing the bucket or `key_prefix` re-queues everything). Change settings such as `workers`,
  `part_size_mb` or `prefixes` before the re-run; a running process keeps the old values, including the old IBM
  API key.

## Recovery and troubleshooting

### Common situations

| Situation | What to do |
|---|---|
| Machine rebooted, SSH dropped, process killed | Re-run `--execute`. Unfinished blobs restart; verified ones are skipped. Stale multipart uploads are aborted automatically. |
| `state.db` deleted | Safe. Everything is re-evaluated; objects already at the destination are hash-compared and `skipped` if identical, at the cost of re-reading those source blobs. |
| Reset the checkpoint | There is no reset flag. Stop any running instance, then `rm -f migration_output/state.db migration_output/state.db-wal migration_output/state.db-shm`. To retry only failures without a reset, use `--retry-failed`. |
| IBM API key replaced or rotated | Overwrite `.secrets/cos_api_key` (`printf '%s' '<new apikey>' > .secrets/cos_api_key`; `chmod 600`) and unset `IBM_COS_API_KEY` if exported, since the environment variable wins. Keep `.secrets/cos_instance_id` if the instance CRN is unchanged. Restart any running migration. |
| A destination object was deleted by someone | Re-run `--execute`; the done-blob `HEAD` check re-queues it. |
| Changed `key_prefix` or bucket | Affected blobs are re-queued and copied to the new location. Prefer a separate `output.directory` per destination. |
| You want to replace differing destination objects | Run with `--overwrite` (or `overwrite: true`), ideally with a narrow `--prefix`. |

### Errors you may see

| Message (abridged) | Meaning and fix |
|---|---|
| `Azure CLI ('az') not found` / `az account show failed` | Install Azure CLI or run `az login`. |
| `Active subscription is X, expected Y` | `az account set --subscription <id>`. The tool will not switch it for you. |
| `Access denied to source container` | HTTP 401/403 from Azure. With `azure_ad`: your identity lacks **Storage Blob Data Reader**, or switch to `azure.auth_mode: account_key_via_cli`. If you are already on `account_key_via_cli`, the usual causes are the storage account firewall (`networkRuleSet.defaultAction` is `Deny` and your public IP is not allowed: `az storage account network-rule add ...`) or shared-key access disabled (`allowSharedKeyAccess` is `false`, so use `azure_ad` with the role). |
| `Container '...' not found` | Check `azure.container`. |
| `Destination bucket '...' does not exist ... check bucket name and endpoint region` | Wrong bucket name or wrong region endpoint. Match the endpoint to the bucket's location. |
| `IBM COS rejected the credentials or the bucket is not accessible (HTTP 403 ...)` | Wrong API key or instance ID, or the key lacks the Writer role on this bucket. |
| `Destination object exists with ...; overwrite is disabled` | A different object is already at that key. Investigate; use `--overwrite` only if replacing is intended. |
| `Source blob '...' changed during copy` | The blob was modified while copying. Re-run when its producer has finished. |
| `SHA-256 mismatch after upload` / `Destination size ... != source size` | Data did not arrive intact. Retry with `--retry-failed`; if it repeats for the same blob, check for proxies or inspection devices on the path and keep the log line. |
| `Source bytes MD5 ... != Azure Content-MD5` | The bytes read from Azure do not match Azure's own recorded MD5. Nothing is accepted; retry, and investigate if it persists. |
| `Azure stream ended early` | Transient; handled by retry. |
| Repeated `SlowDown` / 503 | Throttling; reduce `workers`. |
| `Configuration error: Secret 'cos.api_key' not found` | Set the environment variable or create the key file. |

## Security notes

* The API key, instance CRN and Azure account key (fallback mode) never appear in the config, in reports or in
  log files. The redaction filter is applied to every log handler, and SDK wire-level logging is silenced.
* `.secrets/`, `migration_output/` and `*.db` are in `.gitignore`.
* Rotate or delete the IBM API key and the HMAC keys (`access_key_id`, `secret_access_key`) after the migration, and
  immediately if they were ever pasted into a chat, ticket or shell history. In the IBM Cloud console open the COS
  instance, go to **Service credentials**, delete the credential or create a new one, then update
  `.secrets/cos_api_key` and `.secrets/cos_instance_id`.
* `config.yaml` holds real identifiers (subscription ID, storage account, bucket name). They are not secrets, but
  before publishing the repository publicly, replace them with placeholders (for example commit a
  `config.example.yaml` and git-ignore `config.yaml`).
* Prefer `azure_ad` with the Reader role over the account-key fallback; the key grants far more than read access.
* Use a dedicated service credential with the Writer role for this job rather than a personal or manager key.

## Tests

```bash
pip install pytest && python -m pytest tests
```

The tests use in-memory fakes for Azure and COS (no network, no credentials). They cover the engine (copy,
skip, no-overwrite, overwrite, resume, source change, interruption, retry-failed, verify-only, dry run),
the multipart path (ordering, part retry, bad part ETag aborts the upload, cancellation aborts the upload),
the resumable Azure reader, folder selection, config/secret handling and log redaction.

What has been validated against the real services: Azure login and subscription checks, container access, COS
authentication and bucket access, and full discovery/dry-run. **No real data transfer has been exercised by the
automated tests.** That is why the pilot in the runbook comes first.

## Limitations

* Resume granularity is the blob: an interrupted multipart upload is aborted and that blob restarts.
* Blob versions, snapshots, tags and ACLs are not copied (the current version of each blob only).
* Page and append blobs are copied as flat byte streams; COS has no equivalent blob types.
* "Directory marker" blobs, if any, are copied like any other blob.
* Azure metadata keys are lower-cased (S3 semantics) and non-ASCII values are percent-encoded.
* Each Azure download is a single sequential stream per blob; scaling comes from `workers`, not from splitting
  one blob across several Azure connections.
* One instance per `output.directory`; concurrent instances on the same checkpoint are not supported.

## Verify :
aws --endpoint-url https://s3.us-south.cloud-object-storage.appdomain.cloud \
  --profile ibm-cos s3 ls s3://case-2026-09-09-4197/historicalnew/ --recursive --human-readable
