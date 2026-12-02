import argparse
import json
import os
import socket
import threading
import time

from protocol import ProtocolError, recv_json_frame, send_json_frame
from processors import OPERATIONS
from processors.text_report import ProcessError

DEFAULT_HOST = "127.0.0.1"
DEFAULT_PORT = 5002
DEFAULT_DATA_DIR = "data"

log_lock = threading.Lock()


def write_log(data_dir, event, job_id="-", detail=""):
    ts = time.strftime("%Y-%m-%d %H:%M:%S")
    line = f"[{ts}] [job={job_id}] [{event}] {detail}"
    log_path = os.path.join(data_dir, "rpc_worker.log")
    with log_lock:
        print(line)
        os.makedirs(data_dir, exist_ok=True)
        with open(log_path, "a", encoding="utf-8") as f:
            f.write(line + "\n")






def make_error(req_id, code, msg):
    return {
        "request_id": req_id,
        "ok": False,
        "error": {"code": code, "message": msg}
    }





def resolve_job_file(data_dir, job_id, rel_input):
    # basic check on job_id so nobody passes ../
    if not isinstance(job_id, str) or not job_id or job_id in (".", "..") or "/" in job_id or "\\" in job_id:
        raise ProcessError("INVALID_JOB_ID", "Invalid job_id in RPC request.")

    if not isinstance(rel_input, str) or not rel_input:
        raise ProcessError("INVALID_PATH", "Missing input_file path.")

    job_dir = os.path.realpath(os.path.join(data_dir, "jobs", job_id))
    target_path = os.path.realpath(os.path.join(data_dir, rel_input))

    # reject anything outside DATA_DIR/jobs/<job_id>/
    try:
        inside = os.path.commonpath([job_dir, target_path]) == job_dir
    except ValueError:
        inside = False

    if not inside or target_path == job_dir:
        raise ProcessError("PATH_OUTSIDE_JOB_DIR", "Input path resolves outside the job dşirectory.")

    if not os.path.isfile(target_path):
        raise ProcessError("FILE_NOT_FOUND", "Input file does not exist.")

    return job_dir, target_path


def rpc_dispatch(req, data_dir):
    req_id = req.get("request_id")
    job_id = req.get("job_id")
    op_name = req.get("operation")
    input_file = req.get("input_file")

    if not req_id or not isinstance(req_id, str):
        return make_error(req_id, "INVALID_REQUEST", "request_id is required.")

    # only run operations from the fixed allowlist
    if op_name not in OPERATIONS:
        write_log(data_dir, "RPC_REJECT", job_id or "-", f"unknown operation '{op_name}'")
        return make_error(req_id, "UNKNOWN_OPERATION", f"Operation '{op_name}' is not allowed.")

    op_info = OPERATIONS[op_name]
    report_name = op_info["report_filename"]
    report_path = None

    try:
        job_dir, full_input_path = resolve_job_file(data_dir, job_id, input_file)
        write_log(data_dir, "RPC_START", job_id, f"req={req_id} op={op_name} file={input_file}")

        result = op_info["handler"](full_input_path)

        # write json report into the job folder
        report_path = os.path.join(job_dir, report_name)
        with open(report_path, "w", encoding="utf-8") as f:
            json.dump(result, f, indent=2)

        write_log(data_dir, "RPC_DONE", job_id, f"req={req_id} op={op_name} report={report_name}")
        return {
            "request_id": req_id,
            "ok": True,
            "result": result,
            "report_filename": report_name
        }

    except ProcessError as e:
        # clean up partial report if something broke
        if report_path and os.path.exists(report_path):
            try:
                os.remove(report_path)
            except OSError:
                pass
        write_log(data_dir, "RPC_FAIL", job_id or "-", f"req={req_id} code={e.code} msg={e.message}")
        return make_error(req_id, e.code, e.message)

    except Exception as e:
        if report_path and os.path.exists(report_path):
            try:
                os.remove(report_path)
            except OSError:
                pass
        write_log(data_dir, "RPC_ERROR", job_id or "-", f"req={req_id} unexpected={e}")
        return make_error(req_id, "WORKER_ERROR", "Internal worker error while processing job.")


def handle_rpc_conn(conn, addr, data_dir):
    with conn:
        try:
            req = recv_json_frame(conn)
            if req is None:
                return
            resp = rpc_dispatch(req, data_dir)
            send_json_frame(conn, resp)
        except ProtocolError as e:
            write_log(data_dir, "RPC_PROTO_ERR", "-", f"from={addr} code={e.code} msg={e.message}")
            try:
                send_json_frame(conn, make_error(None, e.code, e.message))
            except OSError:
                pass
        except OSError as e:
            write_log(data_dir, "RPC_CONN_ERR", "-", f"from={addr} err={e}")


def start_worker(host, port, data_dir):
    os.makedirs(os.path.join(data_dir, "jobs"), exist_ok=True)
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as srv:
        srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        srv.bind((host, port))
        srv.listen(16)
        write_log(data_dir, "WORKER_START", "-", f"DaemonMFPS RPC worker on {host}:{port} (data_dir={os.path.abspath(data_dir)})")

        while True:
            conn, addr = srv.accept()
            t = threading.Thread(target=handle_rpc_conn, args=(conn, addr, data_dir), daemon=True)
            t.start()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="DaemonMFPS RPC Worker")
    parser.add_argument("--host", action="store", dest="host", default=DEFAULT_HOST)
    parser.add_argument("--port", action="store", dest="port", type=int, default=DEFAULT_PORT)
    parser.add_argument("--data-dir", action="store", dest="data_dir", default=DEFAULT_DATA_DIR)
    given_args = parser.parse_args()

    try:
        start_worker(given_args.host, given_args.port, given_args.data_dir)
    except KeyboardInterrupt:
        print("\nRPC worker stopped.")