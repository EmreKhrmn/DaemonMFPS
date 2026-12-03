import hashlib
import os
import socket
import threading

from protocol import (
    BUF_SIZE,
    MAX_FILE_SIZE,
    ProtocolError,
    get_sha256,
    recv_json_frame,
    send_json_frame,
)


def err_reply(code, msg):
    return {"ok": False, "error": {"code": code, "message": msg}}


def is_valid_sha256(val):
    if not isinstance(val, str) or len(val) != 64:
        return False
    hex_chars = "0123456789abcdef"
    for ch in val:
        if ch not in hex_chars:
            return False
    return True


def handle_upload(conn, addr, header, data_dir, jobs, jobs_lock, log_fn, notify_fn):
    job_id = header.get("job_id")
    filename = header.get("filename")
    size = header.get("size")
    expected_hash = header.get("sha256")

    if not isinstance(job_id, str) or not job_id:
        send_json_frame(conn, err_reply("INVALID_REQUEST", "Missing job_id."))
        return

    if not isinstance(filename, str) or not filename:
        send_json_frame(conn, err_reply("INVALID_REQUEST", "Missing filename."))
        return

    # bool is a subclass of int in python, so check that too
    if isinstance(size, bool) or not isinstance(size, int) or size < 0:
        log_fn("UPLOAD_REJECT", job_id, f"invalid size={size}")
        send_json_frame(conn, err_reply("INVALID_SIZE", "File size must be a non-negative integer."))
        return

    if size > MAX_FILE_SIZE:
        log_fn("UPLOAD_REJECT", job_id, f"file too large ({size} bytes)")
        send_json_frame(conn, err_reply("FILE_TOO_LARGE", f"File exceeds 10 MiB limit ({MAX_FILE_SIZE} bytes)."))
        return

    if not is_valid_sha256(expected_hash):
        log_fn("UPLOAD_REJECT", job_id, "invalid sha256 format")
        send_json_frame(conn, err_reply("INVALID_HASH", "sha256 must be a 64-characcter lowercase hex digest."))
        return

    # validate job state and reserve upload slot
    with jobs_lock:
        job = jobs.get(job_id)
        if not job:
            log_fn("UPLOAD_REJECT", job_id, "job not found")
            send_json_frame(conn, err_reply("JOB_NOT_FOUND", f"Job '{job_id}' does not exist."))
            return

        if job["status"] != "WAITING_FOR_UPLOAD":
            log_fn("UPLOAD_REJECT", job_id, f"wrong status {job['status']}")
            send_json_frame(conn, err_reply("INVALID_STATE", f"Job is in status {job['status']}, cannot upload."))
            return


        if job.get("uploading"):
            log_fn("UPLOAD_REJECT", job_id, "concurrent upload already running")
            send_json_frame(conn, err_reply("UPLOAD_IN_PROGRESS", "An upload for this job is already in progress."))
            return

        if filename != job["filename"]:
            log_fn("UPLOAD_REJECT", job_id, f"filenkame mismatch: got '{filename}', expected '{job['filename']}'")
            send_json_frame(conn, err_reply("FILENAME_MISMATCH", f"Expected filename '{job['filename']}'."))
            return

        job["uploading"] = True

    job_dir = os.path.join(data_dir, "jobs", job_id)
    os.makedirs(job_dir, exist_ok=True)
    part_path = os.path.join(job_dir, filename + ".part")
    final_path = os.path.join(job_dir, filename)

    received = 0
    sha = hashlib.sha256()


    try:
        with open(part_path, "wb") as f:
            while received < size:
                to_read = min(BUF_SIZE, size - received)
                chunk = conn.recv(to_read)
                if not chunk:
                    # client disconnected before finishing
                    raise ConnectionError(f"client {addr} disconnected after {received}/{size} bytes")
                f.write(chunk)
                sha.update(chunk)
                received += len(chunk)


        actual_hash = sha.hexdigest()
        if actual_hash != expected_hash:
            if os.path.exists(part_path):
                os.remove(part_path)
            with jobs_lock:
                jobs[job_id]["uploading"] = False
            log_fn("UPLOAD_REJECT", job_id, f"sha256 mismatch (got {actual_hash[:12]}...)")
            send_json_frame(conn, err_reply("HASH_MISMATCH", "SHA-256 verification failed."))
            return

        # move verified file into place and marök READY
        os.replace(part_path, final_path)
        with jobs_lock:
            jobs[job_id]["uploading"] = False
            jobs[job_id]["status"] = "READY"
            jobs[job_id]["size"] = size
            jobs[job_id]["sha256"] = actual_hash

        log_fn("UPLOAD_OK", job_id, f"file={filename} size={size} sha256={actual_hash[:12]}...")
        if notify_fn:
            notify_fn("UPLOAD_OK", job_id, f"Uploaded {filename} ({size} bytes) -> READY")

        send_json_frame(conn, {
            "ok": True,
            "job_id": job_id,
            "status": "READY"
        })




    except (ConnectionError, OSError, socket.timeout) as e:
        # clean up partial file so client can retry
        if os.path.exists(part_path):
            try:
                os.remove(part_path)
            except OSError:
                pass
        with jobs_lock:
            if job_id in jobs:
                jobs[job_id]["uploading"] = False
        log_fn("UPLOAD_ABORT", job_id, f"interrupted upload, partial file deleted ({e})")
        if notify_fn:
            notify_fn("UPLOAD_ABORT", job_id, f"Upload interrupted ({received}/{size} bytes), partial file removed")
        try:
            send_json_frame(conn, err_reply("TRANSFER_INTERRUPTED", "Upload was interrupted before completion."))
        except OSError:
            pass


def handle_download(conn, header, data_dir, jobs, jobs_lock, log_fn):
    job_id = header.get("job_id")
    report_name = header.get("report_filename")

    if not isinstance(job_id, str) or not job_id or not isinstance(report_name, str) or not report_name:
        send_json_frame(conn, err_reply("INVALID_REQUEST", "job_id and report_filename are required."))
        return



    with jobs_lock:
        job = jobs.get(job_id)
        if not job:
            log_fn("DOWNLOAD_REJECT", job_id, "job not found")
            send_json_frame(conn, err_reply("JOB_NOT_FOUND", f"Job '{job_id}' does not exist."))
            return
        status = job["status"]
        expected_report = job.get("report_filename")

    if status != "COMPLETED" or not expected_report:
        log_fn("DOWNLOAD_REJECT", job_id, f"report not ready (status={status})")
        send_json_frame(conn, err_reply("REPORT_UNAVAILABLE", f"Report is not available (status: {status})."))
        return


    if report_name != expected_report or "/" in report_name or "\\" in report_name:
        log_fn("DOWNLOAD_REJECT", job_id, f"bad report name '{report_name}'")
        send_json_frame(conn, err_reply("REPORT_NOT_FOUND", f"Report '{report_name}' not found for this job."))
        return

    report_path = os.path.join(data_dir, "jobs", job_id, report_name)
    if not os.path.isfile(report_path):
        log_fn("DOWNLOAD_REJECT", job_id, "report file missing on disk")
        send_json_frame(conn, err_reply("REPORT_NOT_FOUND", "Report file is missing on server."))
        return






    file_size = os.path.getsize(report_path)
    file_hash = get_sha256(report_path)

    send_json_frame(conn, {
        "ok": True,
        "filename": report_name,
        "size": file_size,
        "sha256": file_hash
    })


    # stream raw report bytes
    with open(report_path, "rb") as f:
        while True:
            chunk = f.read(BUF_SIZE)
            if not chunk:
                break
            conn.sendall(chunk)

    log_fn("DOWNLOAD_OK", job_id, f"sent {report_name} ({file_size} bytes)")




def handle_transfer_client(conn, addr, data_dir, jobs, jobs_lock, log_fn, notify_fn):
    conn.settimeout(30)
    with conn:
        try:
            header = recv_json_frame(conn)
            if header is None:
                return

            action = header.get("action")
            if action == "UPLOAD":
                handle_upload(conn, addr, header, data_dir, jobs, jobs_lock, log_fn, notify_fn)
            elif action == "DOWNLOAD":
                handle_download(conn, header, data_dir, jobs, jobs_lock, log_fn)
            else:
                log_fn("TCP_BAD_ACTION", "-", f"from={addr} action={action}")
                send_json_frame(conn, err_reply("UNKNOWN_ACTION", f"Unknown action '{action}'."))

        except ProtocolError as e:
            log_fn("TCP_PROTO_ERR", "-", f"from={addr} code={e.code} msg={e.message}")
            try:
                send_json_frame(conn, err_reply(e.code, e.message))
            except OSError:
                pass
        except OSError as e:
            log_fn("TCP_CONN_ERR", "-", f"from={addr} err={e}")



def start_file_server(host, port, data_dir, jobs, jobs_lock, log_fn, notify_fn=None):
    srv = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    srv.bind((host, port))
    srv.listen(16)
    log_fn("TCP_START", "-", f"File transfer service listening on {host}:{port}")



    while True:
        conn, addr = srv.accept()
        t = threading.Thread(
            target=handle_transfer_client,
            args=(conn, addr, data_dir, jobs, jobs_lock, log_fn, notify_fn),
            daemon=True
        )
        t.start()