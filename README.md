# DaemonMFPS (Modular File Processing Service)

Student Number: <STUDENT_NUMBER>
Name: <FIRST_NAME> <LAST_NAME>
Course: Network Programming - Project 03

DaemonMFPS is my implementation of the Project 03 modular file processing service in Python 3. The main idea is to tie together a few different network protocols we covered in class into one working pipeline: a Flask REST API for controlling jobs, a raw TCP service for binary file transfers, a seperate JSON-RPC worker process that actually crunches the files, and a bonus WebSocket dashboard so you can watch jobs happen live in the browser.

Instead of doing a plain command line client (honestly I find CLI clients pretty messy when you have to keep copy-pasting job IDs and file paths back and forth), I built a desktop GUI client with `customtkinter` that also remembers past inputs and lets you use Up/Down arrows to cycle through old file paths and job IDs.

## Setup and Dependencies

Tested on **Python 3.14.3**. The project uses standard library modules (`socket`, `struct`, `threading`, `hashlib`, `json`, `csv`, `decimal`, `asyncio`, `argparse`, `uuid`, `os`, `time`) plus these third-party libraries (also listed in `requirements.txt`):

- `flask==3.1.3`
- `requests==2.34.2`
- `websockets==17.4`
- `customtkinter==6.0.0`

Install them with:
```bash
python -m pip install -r requirements.txt
```


## Ports, Addresses and How to Run It

By default every server piece binds to `127.0.0.1` and shares a single data folder (`data/`). You can change the host, ports, or data directory through command line flags if you want to connect from another PC on the network.

- **RPC Worker (`rpc_worker.py`)** -> `127.0.0.1:5002` (runs as its own process)
- **REST API (`api_server.py`)** -> `127.0.0.1:5000` (also serves `monitor.html` at `/monitor`)
- **TCP File Transfer (`file_transfer.py`)** -> `127.0.0.1:5001` (started automatically in a thread by `api_server.py`)
- **WebSocket Monitor (`ws_monitor.py`)** -> `127.0.0.1:5003` (bonus, also started in a thread by `api_server.py`)
- **Desktop Client (`client.py`)** -> connects to REST (`5000`) and TCP (`5001`)

### Startup order
Always boot the RPC worker first so it's already listening when the API server tries to dispatch a job.

1. Terminal 1 (RPC worker):
```bash
python rpc_worker.py
```
2. Terminal 2 (API server + TCP transfer + WebSocket monitor):
```bash
python api_server.py
```
3. Terminal 3 (Client GUI - you can open a 2nd terminal and run this again for concurrent testing):
```bash
python client.py
```
4. Browser (optional live monitor): open `[http://127.0.0.1:5000/monitor](http://127.0.0.1:5000/monitor)`

If you want to expose the server on another adress/port or use a different data folder, pass flags like this:
```bash
python rpc_worker.py --host 127.0.0.1 --port 5002 --data-dir data
python api_server.py --host 0.0.0.0 --port 5000 --tcp-port 5001 --rpc-host 127.0.0.1 --rpc-port 5002 --ws-port 5003 --data-dir data
python client.py --host 192.168.1.50 --api-port 5000 --tcp-port 5001
```

## Where Files and Logs Live

Everything the server touches stays inside `DATA_DIR` (`data/` by default):
- Job inputs and generated reports: `data/jobs/<job_id>/<filename>` and `data/jobs/<job_id>/<report_filename>`
- API & TCP transfer log file: `data/api_server.log`
- RPC worker log file: `data/rpc_worker.log`

On the client side:
- Downloaded reports get saved to `downloads/<job_id>_<report_filename>`
- Past file paths, job IDs, and recent runs are cached locally in `client_history.json` so the client recalls them next time you open it.


## Supported Operations

Both operations live inside their own `processors/` package, completely seperate from the Flask/TCP/RPC networking code:

1. **`text_report`** (accepts `.txt`, outputs `text_report.json`)
   Reads a UTF-8 plain text file and counts:
   - `character_count`: total Unicode characters after decoding (`len(content)`)
   - `word_count`: whitespace-separated tokens (`len(content.split())`)
   - `line_count`: lines via `content.splitlines()` (an empty file gives `0` lines)

   Example result:
   ```json
   {"character_count": 84, "word_count": 14, "line_count": 3}
   ```

2. **`csv_summary`** (accepts `.csv`, outputs `csv_summary.json`)
   Reads a UTF-8 CSV file (handles optional UTF-8 BOM via `utf-8-sig`) using Python's `csv.reader` so quoted fields and escaped delimiters work properly.
   - First non-empty row is taken as the header; column names are trimmed and checked to be non-empty and unique.
   - Completely blank lines (no fields) are skipped, while delimiter-only rows like `,,` still count as data rows.
   - Every data row has to match the header column count, otherwise the job fails cleanly with `INVALID_CSV`.
   - Whitespace-only cells are treated as empty.
   - If a column has at least one non-empty value and all of its non-empty values parse as finite numbers (checked with `Decimal` so `NaN`/`Inf` are rejected), it returns `value_count`, `min`, `max`, and `mean` (rounded to 2 decimals with `ROUND_HALF_UP`).
   - Otherwise (text columns or all-empty columns) it returns `non_empty_count`. A header-only CSV is valid and returns `data_row_count: 0` with `non_empty_count: 0` for every column.

   Example result:
   ```json
   {
     "data_row_count": 3,
     "columns": [
       {"name": "name", "non_empty_count": 3},
       {"name": "score", "value_count": 3, "min": 70.0, "max": 95.0, "mean": 81.67}
     ]
   }
   ```


## REST API, TCP File Transfer & JSON-RPC Protocols

### REST API (Port 5000)

All requests and responses use JSON. Any error response uses `{"error": {"code": "SOME_CODE", "message": "..."}}` (plus `job_id` and `status` where needed) and never leaks a Python traceback.

- `GET /api/operations` -> `200` with `{"operations": [...]}` listing `name`, `extension`, and `description`.
- `POST /api/jobs` -> expects `{"operation": "...", "filename": "..."}`. Returns `201` with `{"job_id": "...", "status": "WAITING_FOR_UPLOAD"}`. Bad JSON, unknown operations, invalid basenames, or mismatched extensions return `400`.
- `POST /api/jobs/{job_id}/run` -> if the job is `READY`, flips it to `PROCESSING`, starts a background thread to call the RPC worker, and returns `202` with `{"job_id": "...", "status": "PROCESSING"}`. Unknown job gives `404`; any status other than `READY` (like running before upload or running twice) gives `409`.
- `GET /api/jobs/{job_id}` -> `200` with `job_id`, `operation`, `filename`, `status`, and `error` (`null` unless status is `FAILED`). Unknown job gives `404`.
- `GET /api/jobs/{job_id}/result` ->
  - `COMPLETED`: `200` with `{job_id, status, result, report_filename}`
  - `PROCESSING`: `202` with `{job_id, status}`
  - `WAITING_FOR_UPLOAD` or `READY`: `409` with `{error, job_id, status}`
  - `FAILED`: `422` with `{error, job_id, status}`
  - Unknown job: `404` with `{error}`
- `GET /monitor` (and `/`) -> serves `monitor.html`.

### TCP Control Framing & File Transfer (Port 5001)

Raw files are never stuffed into REST JSON or Base64—they go over raw TCP sockets on port `5001`, one upload or download per connection.

Because TCP is a byte stream and one `recv()` call doesn't guarantee a full message, `protocol.py` uses a **4-byte unsigned big-endian length prefix** (`struct.pack("!I", len(raw))`) followed by that exact number of UTF-8 JSON bytes. `recv_exact()` loops until all requested bytes arrive. Control frames are capped at **64 KiB** (`65536` bytes).

File size & name rules:
- Max uploaded input file size is **10 MiB** (`10 * 1024 * 1024 = 10485760` bytes). Exactly 10 MiB is allowed, anything bigger gets rejected with `FILE_TOO_LARGE`.
- Filenames must be 1–255 UTF-8 bytes, cannot be `.` or `..`, and cannot contain `/` or `\` path separators. Extension matching is case-insensitive.

**Upload:** client sends a framed JSON header followed immediately by `size` raw bytes:
```json
{"action":"UPLOAD","job_id":"<id>","filename":"notes.txt","size":84,"sha256":"<64-char-hex>"}
```
The server writes incoming chunks to `<filename>.part` while computing SHA-256 on the fly. If size and hash match, it atomically renames the file to `data/jobs/<job_id>/<filename>`, marks the job `READY`, and replies:
```json
{"ok":true,"job_id":"<id>","status":"READY"}
```
If the hash fails, the file is too big, or the client disconnects mid-upload, the `.part` file is deleted, the job stays `WAITING_FOR_UPLOAD` (so the user can retry), and a framed error `{"ok":false,"error":{"code":"...","message":"..."}}` is sent back if the socket is still open.

**Download:** client sends:
```json
{"action":"DOWNLOAD","job_id":"<id>","report_filename":"text_report.json"}
```
If the job is `COMPLETED` and the report exists, the server sends a framed JSON header followed by `size` raw report bytes:
```json
{"ok":true,"filename":"text_report.json","size":62,"sha256":"<64-char-hex>"}
```
The client verifies the downloaded SHA-256 digest before saving it to `downloads/`.

### JSON-RPC Worker Protocol (Port 5002)

`api_server.py` talks to `rpc_worker.py` over TCP using the exact same 4-byte length-prefixed JSON framing (no local Python function calls and no `pickle` over the network).

Request from API server to worker:
```json
{"request_id":"<req-id>","job_id":"<job-id>","operation":"text_report","input_file":"jobs/<job-id>/notes.txt"}
```
Success response from worker:
```json
{"request_id":"<req-id>","ok":true,"result":{"character_count":84,"word_count":14,"line_count":3},"report_filename":"text_report.json"}
```
Error response from worker:
```json
{"request_id":"<req-id>","ok":false,"error":{"code":"INVALID_CSV","message":"Row 3 has 3 fields, expected 2."}}
```


## Design Notes

### Module Breakdown
I split the codebase so each component has one clear job instead of cramming everything into one giant script:
- `protocol.py` — length-prefixed framing (`send_json_frame`, `recv_json_frame`, `recv_exact`), `ProtocolError`, filename validation, SHA-256 helper, and size limits.
- `processors/__init__.py`, `processors/text_report.py`, `processors/csv_summary.py` — the fixed operation registry and the two isolated processing functions.
- `rpc_worker.py` — standalone multithreaded TCP server on port `5002` that validates paths, dispatches to `processors`, writes reports, cleans up partial reports on failure, and logs to `data/rpc_worker.log`.
- `file_transfer.py` — threaded TCP upload/download listener on port `5001`, started by `api_server.py` so it shares the in-memory `jobs` dictionary and `jobs_lock`.
- `api_server.py` — Flask app on port `5000` holding the job state machine, REST routes, RPC client calls, local file logger (`data/api_server.log`), and hooks into the WebSocket monitor.
- `ws_monitor.py` & `monitor.html` — bonus read-only WebSocket monitor on port `5003` pushing live job events and job status counters to the browser.
- `client.py` — desktop GUI client with two tabs: normal workflow controls (with recent-input dropdown + Up/Down history) and a test tab for triggering the T05/T07 error & disconnect cases cleanly.

*Note on UI design:* For the visual presentation side only—specifically the `customtkinter` widget layout/styling in `client.py`, the HTML/CSS layout and styling in `monitor.html`, and displaying data that was already provided to the UI—I used AI assistance to help make the visual interface cleaner and easier to read.

### Job Lifecycle & State Transitions
Every job follows a strict state path:
`WAITING_FOR_UPLOAD` -> `READY` -> `PROCESSING` -> `COMPLETED` or `FAILED`

A job can only enter `PROCESSING` from `READY`, and only once. If an upload is rejected or cut off partway through, the partial `.part` file is removed and the job stays `WAITING_FOR_UPLOAD` so the client can try uploading again. There is also an `uploading` flag protected by `jobs_lock` so two sockets can't overwrite the same job's upload at the same time.

### Concurrency Model
- Flask runs with `threaded=True`. When `/api/jobs/<id>/run` is called, it immediately returns HTTP `202` and runs the TCP RPC request on a background daemon thread.
- Both `file_transfer.py` and `rpc_worker.py` spawn a new daemon thread per accepted TCP connection, so two or more clients can upload and process jobs at the same time without blocking each other.
- Shared structures (`jobs` dict and log file writes) are guarded by `threading.Lock` (`jobs_lock` and `log_lock`), and every job gets its own isolated directory `data/jobs/<job_id>/` so files never get mixed.
- The WebSocket monitor runs its `asyncio` event loop in its own daemon thread (`asyncio.run_coroutine_threadsafe` is used to broadcast events from Flask/TCP threads). If the browser tab disconnects or closes, the dead socket is just discarded from `clients` and the rest of the services keep running without noticing.

### Operation Allowlist & Path Security
The RPC worker never executes OS commands, never runs `eval()`, and never uses `pickle.loads()`. It only dispatches operation names that exist as keys in the hardcoded `OPERATIONS` dictionary inside `processors/__init__.py`. Before touching any file on disk, `resolve_job_file()` checks `job_id` and uses `os.path.realpath` + `os.path.commonpath` to make sure `input_file` resolves strictly inside `DATA_DIR/jobs/<job_id>/`—any path traversal attempt like `../../` is rejected with `PATH_OUTSIDE_JOB_DIR`.

### Error Handling & Logging
Expected errors raise structured exceptions (`ProtocolError` for bad frames/JSON/EOF, `ProcessError` for bad UTF-8/CSV/paths) that get translated into clean JSON error payloads. Flask also defines custom `404`, `405`, and `500` handlers so even bad routes or unexpected issues return JSON instead of HTML error pages. Both `api_server.py` and `rpc_worker.py` write timestamped entries (`[timestamp] [job=...] [EVENT] detail`) to `data/api_server.log` and `data/rpc_worker.log`, covering job creation, upload acceptance/rejection, processing start/done/fail, mid-transfer disconnects, and server errors.


## Functional Tests (T01 - T08)

All tests were run manually with the sample files included under `samples/` (`notes.txt`, `scores.csv`, `broken.csv`).

### T01 - REST Job Creation
Clicked **Fetch Operations** (`GET /api/operations` -> HTTP `200`) showing `text_report` and `csv_summary`, picked `samples/notes.txt`, and clicked **1. Create Job** (`POST /api/jobs` -> HTTP `201`), which returned a unique `job_id` and `WAITING_FOR_UPLOAD` status.

![T01 REST Job Creation](screenshots/T01_rest_job_creation.png)

### T02 - File Upload
Uploaded `notes.txt` over TCP port `5001` for the T01 job. The client sent the framed header with exact byte size and SHA-256 digest, recieved `ok: true` with `status: READY`, and `GET /api/jobs/<id>` confirmed `READY`. The API server terminal logged `[UPLOAD_OK]` with the verified size and hash.

![T02 Client Upload](screenshots/T02_file_upload_1.png)
![T02 Server Upload Log](screenshots/T02_file_upload_2.png)

### T03 - RPC Processing (Both Operations)
Ran both `text_report` on `notes.txt` and `csv_summary` on `scores.csv`. Retrieved both results via `GET /api/jobs/<id>/result` (`HTTP 200`), and checked the separate `rpc_worker.py` terminal showing `[RPC_START]` and `[RPC_DONE]` for both jobs.

![T03 Text Report Result](screenshots/T03_rpc_processing_1.png)
![T03 CSV Summary Result](screenshots/T03_rpc_processing_2.png)
![T03 RPC Worker Terminal](screenshots/T03_rpc_processing_3.png)

### T04 - Report Download
Downloaded `csv_summary.json` over TCP port `5001` for the completed CSV job. The client verified the SHA-256 digest, printed the downloaded JSON right below the REST result showing they match identically, saved the file under `downloads/`, and the server logged `[DOWNLOAD_OK]`.

![T04 Client Comparison](screenshots/T04_report_download_1.png)
![T04 Downloaded File and Server Log](screenshots/T04_report_download_2.png)

### T05 - Invalid Requests & Malformed JSON
Triggered every required error case from the client's test tab: unknown operation (`400`), unknown job (`404`), unsupported extension (`400`), run-before-upload (`409`), oversized file >10 MiB (`FILE_TOO_LARGE`), SHA-256 hash mismatch (`HASH_MISMATCH`), malformed REST JSON (`400 INVALID_JSON`), and a malformed length-prefixed TCP control frame (`INVALID_JSON`). After all of those, sending `GET /api/operations` still returned `200`, showing the server stayed availible and logged each rejection cleanly.

![T05 REST Validation Errors](screenshots/T05_invalid_requests_1.png)
![T05 TCP and Malformed JSON Errors](screenshots/T05_invalid_requests_2.png)
![T05 Server Logs Staying Alive](screenshots/T05_invalid_requests_3.png)

### T06 - Concurrent Clients
Opened two `client.py` windows side-by-side and kicked off `notes.txt` (`text_report`) on the left and `scores.csv` (`csv_summary`) on the right at the same time. Both finished cleanly with different job IDs, completely seperate `data/jobs/<job_id>/` folders, and unmixed results.

![T06 Two Clients Side by Side](screenshots/T06_concurrent_clients_1.png)
![T06 Isolated Job Folders and Worker Logs](screenshots/T06_concurrent_clients_2.png)

### T07 - Disconnection During Upload & Local Logs
Created a job for `dropped.txt`, sent the TCP upload header + only `1000/4096` bytes, and closed the socket mid-transfer. Checked `GET /api/jobs/<id>` right after and confirmed it stayed `WAITING_FOR_UPLOAD`. In VS Code, the job's folder under `data/jobs/<job_id>/` is empty (partial `.part` file deleted), `data/api_server.log` recorded the `[UPLOAD_ABORT]` disconnect event, and the server kept serving HTTP `200` requests afterward.

![T07 Client Mid-Upload Disconnect](screenshots/T07_disconnect_logs_1.png)
![T07 Empty Job Dir and Local Log File](screenshots/T07_disconnect_logs_2.png)

### T08 - WebSocket Live Monitor (10-Point Bonus)
Opened `[http://127.0.0.1:5000/monitor](http://127.0.0.1:5000/monitor)` (connected to `ws://127.0.0.1:5003`) and left it open without refreshing. Ran `broken.csv` (mismatched column count -> `FAILED`) and `notes.txt` (`COMPLETED`) from the client, and watched the `Active`, `Completed`, and `Failed` job counters plus the live event table update in real time. Then closed the browser tab completely and ran a full `scores.csv` pipeline (`Create -> Upload -> Process -> Download`) to verify all other services kept working normally.

![T08 Live WebSocket Monitor](screenshots/T08_ws_monitor_1.png)
![T08 Services Working After Monitor Closed Part 1](screenshots/T08_ws_monitor_2.png)
![T08 Services Working After Monitor Closed Part 2](screenshots/T08_ws_monitor_3.png)
