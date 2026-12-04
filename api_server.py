import argparse
import os
import socket
import threading
import time
import uuid
from flask import Flask, jsonify, request, send_from_directory

from file_transfer import start_file_server
from processors import OPERATIONS, get_operations_list
from protocol import ProtocolError, recv_json_frame, send_json_frame, validate_filename
import ws_monitor

DEFAULT_HOST = "127.0.0.1"
DEFAULT_API_PORT = 5000
DEFAULT_TCP_PORT = 5001
DEFAULT_RPC_HOST = "127.0.0.1"
DEFAULT_RPC_PORT = 5002
DEFAULT_WS_PORT = 5003
DEFAULT_DATA_DIR = "data"
BASE_DIR = os.path.dirname(os.path.abspath(__file__))

app = Flask(__name__)

# shared job state (also passed to file_transfer thread)
jobs = {}
jobs_lock = threading.Lock()
log_lock = threading.Lock()

config = {
    "data_dir": DEFAULT_DATA_DIR,
    "rpc_host": DEFAULT_RPC_HOST,
    "rpc_port": DEFAULT_RPC_PORT,
}


def write_log(event, job_id="-", detail=""):
    ts = time.strftime("%Y-%m-%d %H:%M:%S")
    line = f"[{ts}] [job={job_id}] [{event}] {detail}"
    log_path = os.path.join(config["data_dir"], "api_server.log")
    with log_lock:
        print(line)
        os.makedirs(config["data_dir"], exist_ok=True)
        with open(log_path, "a", encoding="utf-8") as f:
            f.write(line + "\n")


def get_job_counts():
    active = 0
    completed = 0
    failed = 0
    with jobs_lock:
        for job in jobs.values():
            st = job["status"]
            if st in ("WAITING_FOR_UPLOAD", "READY", "PROCESSING"):
                active += 1
            elif st == "COMPLETED":
                completed += 1
            elif st == "FAILED":
                failed += 1
    return {"active": active, "completed": completed, "failed": failed}


def notify_monitor(event, job_id="-", detail=""):
    ws_monitor.push_event(event, job_id, detail, get_job_counts())


def api_error(code, message, status_code, extra=None):
    body = {"error": {"code": code, "message": message}}
    if extra:
        body.update(extra)
    return jsonify(body), status_code


def call_rpc_worker(job_id, operation, filename):
    req_id = uuid.uuid4().hex[:12]
    rel_path = f"jobs/{job_id}/{filename}"
    req_payload = {
        "request_id": req_id,
        "job_id": job_id,
        "operation": operation,
        "input_file": rel_path
    }

    write_log("RPC_SEND", job_id, f"req={req_id} op={operation} -> {config['rpc_host']}:{config['rpc_port']}")

    err_obj = None
    result_data = None
    report_name = None

    try:
        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
            s.settimeout(30)
            s.connect((config["rpc_host"], config["rpc_port"]))
            send_json_frame(s, req_payload)
            resp = recv_json_frame(s)

        if resp is None:
            err_obj = {"code": "RPC_NO_RESPONSE", "message": "RPC worker closed connection without responding."}
        elif resp.get("request_id") != req_id:
            err_obj = {"code": "RPC_MISMATCH", "message": "RPC response request_id did not match."}
        elif resp.get("ok") is True:
            result_data = resp.get("result")
            report_name = resp.get("report_filename")
        else:
            raw_err = resp.get("error") or {}
            err_obj = {
                "code": str(raw_err.get("code", "PROCESSING_FAILED")),
                "message": str(raw_err.get("message", "Worker failed to process the job."))
            }

    except ProtocolError as e:
        err_obj = {"code": e.code, "message": e.message}
    except (OSError, socket.timeout) as e:
        err_obj = {"code": "RPC_UNAVAILABLE", "message": f"Could not reach RPC worker: {e}"}

    with jobs_lock:
        job = jobs.get(job_id)
        if not job:
            return
        if err_obj is None:
            job["status"] = "COMPLETED"
            job["result"] = result_data
            job["report_filename"] = report_name
            job["error"] = None
        else:
            job["status"] = "FAILED"
            job["error"] = err_obj

    if err_obj is None:
        write_log("JOB_COMPLETED", job_id, f"op={operation} report={report_name}")
        notify_monitor("JOB_COMPLETED", job_id, f"Completed {operation} -> {report_name}")
    else:
        write_log("JOB_FAILED", job_id, f"code={err_obj['code']} msg={err_obj['message']}")
        notify_monitor("JOB_FAILED", job_id, f"Failed: {err_obj['code']} - {err_obj['message']}")


@app.route("/")
@app.route("/monitor")
def serve_monitor():
    return send_from_directory(BASE_DIR, "monitor.html")


@app.route("/api/operations", methods=["GET"])
def list_operations():
    return jsonify({"operations": get_operations_list()}), 200


@app.route("/api/jobs", methods=["POST"])
def create_job():
    data = request.get_json(force=True, silent=True)
    if not isinstance(data, dict):
        write_log("REST_ERR", "-", "POST /api/jobs malformed JSON")
        return api_error("INVALID_JSON", "Request body must be a valid JSON object.", 400)

    op_name = data.get("operation")
    filename = data.get("filename")

    if not isinstance(op_name, str) or not op_name:
        return api_error("INVALID_REQUEST", "Field 'operation' is required.", 400)

    if op_name not in OPERATIONS:
        write_log("JOB_REJECT", "-", f"unknown operation '{op_name}'")
        return api_error("UNKNOWN_OPERATION", f"Operation '{op_name}' is not supported.", 400)

    expected_ext = OPERATIONS[op_name]["extension"]
    ok, err_code, err_msg = validate_filename(filename, expected_ext)
    if not ok:
        write_log("JOB_REJECT", "-", f"bad filename '{filename}' ({err_code})")
        return api_error(err_code, err_msg, 400)

    job_id = uuid.uuid4().hex[:10]
    with jobs_lock:
        jobs[job_id] = {
            "job_id": job_id,
            "operation": op_name,
            "filename": filename,
            "status": "WAITING_FOR_UPLOAD",
            "result": None,
            "report_filename": None,
            "error": None,
            "uploading": False,
        }

    write_log("JOB_CREATED", job_id, f"op={op_name} file={filename}")
    notify_monitor("JOB_CREATED", job_id, f"Created {op_name} job for {filename}")

    return jsonify({
        "job_id": job_id,
        "status": "WAITING_FOR_UPLOAD"
    }), 201


@app.route("/api/jobs/<job_id>/run", methods=["POST"])
def run_job(job_id):
    with jobs_lock:
        job = jobs.get(job_id)
        if not job:
            return api_error("JOB_NOT_FOUND", f"Job '{job_id}' was not found.", 404)

        if job["status"] != "READY":
            write_log("RUN_REJECT", job_id, f"cannot run from status {job['status']}")
            return api_error(
                "JOB_NOT_READY",
                "The job must be READY before processing.",
                409,
                extra={"job_id": job_id, "status": job["status"]}
            )

        job["status"] = "PROCESSING"
        op_name = job["operation"]
        filename = job["filename"]

    write_log("JOB_PROCESSING", job_id, f"starting {op_name} on {filename}")
    notify_monitor("JOB_PROCESSING", job_id, f"Processing {filename} ({op_name})")

    t = threading.Thread(target=call_rpc_worker, args=(job_id, op_name, filename), daemon=True)
    t.start()

    return jsonify({
        "job_id": job_id,
        "status": "PROCESSING"
    }), 202


@app.route("/api/jobs/<job_id>", methods=["GET"])
def get_job(job_id):
    with jobs_lock:
        job = jobs.get(job_id)
        if not job:
            return api_error("JOB_NOT_FOUND", f"Job '{job_id}' was not found.", 404)

        resp = {
            "job_id": job["job_id"],
            "operation": job["operation"],
            "filename": job["filename"],
            "status": job["status"],
            "error": job["error"] if job["status"] == "FAILED" else None
        }
    return jsonify(resp), 200


@app.route("/api/jobs/<job_id>/result", methods=["GET"])
def get_job_result(job_id):
    with jobs_lock:
        job = jobs.get(job_id)
        if not job:
            return api_error("JOB_NOT_FOUND", f"Job '{job_id}' was not found.", 404)

        status = job["status"]
        result = job["result"]
        report_name = job["report_filename"]
        err = job["error"]

    if status == "COMPLETED":
        return jsonify({
            "job_id": job_id,
            "status": "COMPLETED",
            "result": result,
            "report_filename": report_name
        }), 200

    if status == "PROCESSING":
        return jsonify({
            "job_id": job_id,
            "status": "PROCESSING"
        }), 202

    if status in ("WAITING_FOR_UPLOAD", "READY"):
        return api_error(
            "RESULT_NOT_READY",
            f"Job is in status {status}; result is not available yet.",
            409,
            extra={"job_id": job_id, "status": status}
        )

    # FAILED
    err_obj = err or {"code": "PROCESSING_FAILED", "message": "Job failed."}
    return api_error(
        err_obj["code"],
        err_obj["message"],
        422,
        extra={"job_id": job_id, "status": "FAILED"}
    )


# keep all flask errors as JSOn
@app.errorhandler(404)
def handle_404(e):
    return api_error("NOT_FOUND", "Endpoint not found.", 404)


@app.errorhandler(405)
def handle_405(e):
    return api_error("METHOD_NOT_ALLOWED", "HTTP method not allowed for this endpoint.", 405)


@app.errorhandler(500)
def handle_500(e):
    write_log("SERVER_ERROR", "-", f"unhandled flask error: {e}")
    return api_error("INTERNAL_ERROR", "Internal server error.", 500)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="DaemonMFPS API + File Transfer Server")
    parser.add_argument("--host", action="store", dest="host", default=DEFAULT_HOST)
    parser.add_argument("--port", action="store", dest="port", type=int, default=DEFAULT_API_PORT)
    parser.add_argument("--tcp-port", action="store", dest="tcp_port", type=int, default=DEFAULT_TCP_PORT)
    parser.add_argument("--rpc-host", action="store", dest="rpc_host", default=DEFAULT_RPC_HOST)
    parser.add_argument("--rpc-port", action="store", dest="rpc_port", type=int, default=DEFAULT_RPC_PORT)
    parser.add_argument("--ws-port", action="store", dest="ws_port", type=int, default=DEFAULT_WS_PORT)
    parser.add_argument("--data-dir", action="store", dest="data_dir", default=DEFAULT_DATA_DIR)
    given_args = parser.parse_args()

    config["data_dir"] = given_args.data_dir
    config["rpc_host"] = given_args.rpc_host
    config["rpc_port"] = given_args.rpc_port
    os.makedirs(os.path.join(config["data_dir"], "jobs"), exist_ok=True)

    # start WebSocket monitor in background thread
    ws_monitor.start_ws_thread(given_args.host, given_args.ws_port, get_job_counts, write_log)

    # start TCP file transfer server in background thread
    tcp_thread = threading.Thread(
        target=start_file_server,
        args=(given_args.host, given_args.tcp_port, config["data_dir"], jobs, jobs_lock, write_log, notify_monitor),
        daemon=True
    )
    tcp_thread.start()

    write_log("API_START", "-", f"DaemonMFPS REST API on http://{given_args.host}:{given_args.port} (monitor: http://{given_args.host}:{given_args.port}/monitor)")
    app.run(host=given_args.host, port=given_args.port, threaded=True, use_reloader=False)