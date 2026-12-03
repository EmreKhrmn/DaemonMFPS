import argparse
import hashlib
import json
import os
import socket
import struct
import threading
import time
from tkinter import filedialog

import customtkinter as ctk
import requests

from protocol import (
    BUF_SIZE,
    MAX_FILE_SIZE,
    ProtocolError,
    get_sha256,
    recv_exact,
    recv_json_frame,
    send_json_frame,
)

HISTORY_FILE = "client_history.json"
DOWNLOAD_DIR = "downloads"


class HistoryStore:
    def __init__(self, path=HISTORY_FILE):
        self.path = path
        self.files = []
        self.job_ids = []
        self.runs = []  # list of {"op": ..., "file": ...}
        self.load()

    def load(self):
        if not os.path.isfile(self.path):
            return
        try:
            with open(self.path, "r", encoding="utf-8") as f:
                data = json.load(f)
            self.files = data.get("files", [])[-20:]
            self.job_ids = data.get("job_ids", [])[-20:]
            self.runs = data.get("runs", [])[-15:]
        except (OSError, json.JSONDecodeError):
            pass

    def save(self):
        try:
            with open(self.path, "w", encoding="utf-8") as f:
                json.dump({
                    "files": self.files[-20:],
                    "job_ids": self.job_ids[-20:],
                    "runs": self.runs[-15:]
                }, f, indent=2)
        except OSError:
            pass

    def add_file(self, filepath):
        if not filepath:
            return
        if filepath in self.files:
            self.files.remove(filepath)
        self.files.append(filepath)
        self.save()

    def add_job_id(self, job_id):
        if not job_id:
            return
        if job_id in self.job_ids:
            self.job_ids.remove(job_id)
        self.job_ids.append(job_id)
        self.save()

    def add_run(self, op_name, filepath):
        if not op_name or not filepath:
            return
        entry = {"op": op_name, "file": filepath}
        self.runs = [r for r in self.runs if not (r["op"] == op_name and r["file"] == filepath)]
        self.runs.append(entry)
        self.save()


class DaemonMFPSClient(ctk.CTk):
    def __init__(self, host="127.0.0.1", api_port=5000, tcp_port=5001):
        super().__init__()
        ctk.set_appearance_mode("light")
        ctk.set_default_color_theme("blue")

        self.title("DaemonMFPS — File Processing Client")
        self.geometry("920x680")
        self.minsize(820, 600)
        self.configure(fg_color="#f3f5f9")

        self.history = HistoryStore()
        self.file_hist_idx = len(self.history.files)
        self.job_hist_idx = len(self.history.job_ids)
        self.last_report_name = None

        self.build_ui(host, api_port, tcp_port)
        self.refresh_history_menu()

    def build_ui(self, host, api_port, tcp_port):
        # top header & server settings bar
        top_card = ctk.CTkFrame(self, fg_color="#ffffff", corner_radius=10, border_width=1, border_color="#dde3ec")
        top_card.pack(fill="x", padx=16, pady=(14, 8))

        title_row = ctk.CTkFrame(top_card, fg_color="transparent")
        title_row.pack(fill="x", padx=14, pady=(10, 6))

        ctk.CTkLabel(
            title_row, text="DaemonMFPS", font=ctk.CTkFont(size=18, weight="bold"), text_color="#1e293b"
        ).pack(side="left")
        ctk.CTkLabel(
            title_row, text="Modular File Processing Client", font=ctk.CTkFont(size=12), text_color="#64748b"
        ).pack(side="left", padx=(10, 0))

        self.status_badge = ctk.CTkLabel(
            title_row, text="IDLE", width=150, height=26, corner_radius=13,
            fg_color="#e2e8f0", text_color="#334155", font=ctk.CTkFont(size=11, weight="bold")
        )
        self.status_badge.pack(side="right")

        conn_row = ctk.CTkFrame(top_card, fg_color="transparent")
        conn_row.pack(fill="x", padx=14, pady=(0, 10))

        ctk.CTkLabel(conn_row, text="Host:", text_color="#475569", font=ctk.CTkFont(size=12)).pack(side="left")
        self.host_entry = ctk.CTkEntry(conn_row, width=130, height=30)
        self.host_entry.insert(0, host)
        self.host_entry.pack(side="left", padx=(6, 14))

        ctk.CTkLabel(conn_row, text="REST Port:", text_color="#475569", font=ctk.CTkFont(size=12)).pack(side="left")
        self.api_port_entry = ctk.CTkEntry(conn_row, width=70, height=30)
        self.api_port_entry.insert(0, str(api_port))
        self.api_port_entry.pack(side="left", padx=(6, 14))

        ctk.CTkLabel(conn_row, text="TCP Port:", text_color="#475569", font=ctk.CTkFont(size=12)).pack(side="left")
        self.tcp_port_entry = ctk.CTkEntry(conn_row, width=70, height=30)
        self.tcp_port_entry.insert(0, str(tcp_port))
        self.tcp_port_entry.pack(side="left", padx=(6, 14))

        ctk.CTkButton(
            conn_row, text="Fetch Operations", width=130, height=30,
            fg_color="#3b5bdb", hover_color="#364fc7",
            command=lambda: self.run_bg(self.do_list_operations)
        ).pack(side="right")

        # tabbed workspace
        self.tabs = ctk.CTkTabview(
            self, fg_color="#ffffff", corner_radius=10, border_width=1, border_color="#dde3ec",
            segmented_button_selected_color="#3b5bdb", segmented_button_selected_hover_color="#364fc7"
        )
        self.tabs.pack(fill="both", expand=True, padx=16, pady=(4, 14))

        tab_job = self.tabs.add("Job Workspace")
        tab_test = self.tabs.add("Error & Disconnect Tests (T05 / T07)")

        self.build_job_tab(tab_job)
        self.build_test_tab(tab_test)

    def build_job_tab(self, parent):
        # recall past inputs bar
        hist_row = ctk.CTkFrame(parent, fg_color="#f8fafc", corner_radius=8)
        hist_row.pack(fill="x", padx=10, pady=(6, 10))

        ctk.CTkLabel(
            hist_row, text="Recent Inputs:", text_color="#475569", font=ctk.CTkFont(size=12, weight="bold")
        ).pack(side="left", padx=(10, 8), pady=8)

        self.history_var = ctk.StringVar(value="No past runs yet")
        self.history_menu = ctk.CTkOptionMenu(
            hist_row, variable=self.history_var, values=["No past runs yet"],
            width=420, height=28, fg_color="#e2e8f0", button_color="#cbd5e1",
            button_hover_color="#94a3b8", text_color="#1e293b",
            command=self.on_select_history
        )
        self.history_menu.pack(side="left", pady=8)

        ctk.CTkLabel(
            hist_row, text="(Tip: Up/Down arrows work in File & Job ID boxes)",
            text_color="#94a3b8", font=ctk.CTkFont(size=11)
        ).pack(side="right", padx=10)

        # form inputs
        form = ctk.CTkFrame(parent, fg_color="transparent")
        form.pack(fill="x", padx=10, pady=2)

        # row 1: operation + file picker
        r1 = ctk.CTkFrame(form, fg_color="transparent")
        r1.pack(fill="x", pady=4)

        ctk.CTkLabel(r1, text="Operation:", width=85, anchor="w", text_color="#334155").pack(side="left")
        self.op_var = ctk.StringVar(value="text_report")
        self.op_menu = ctk.CTkOptionMenu(
            r1, variable=self.op_var, values=["text_report", "csv_summary"], width=150, height=32,
            fg_color="#edf2ff", button_color="#3b5bdb", button_hover_color="#364fc7", text_color="#1e293b"
        )
        self.op_menu.pack(side="left", padx=(0, 14))

        ctk.CTkLabel(r1, text="Input File:", width=70, anchor="w", text_color="#334155").pack(side="left")
        self.file_entry = ctk.CTkEntry(r1, height=32, placeholder_text="Pick a .txt or .csv file...")
        self.file_entry.pack(side="left", fill="x", expand=True, padx=(0, 8))
        self.file_entry.bind("<Up>", lambda e: self.cycle_file_history(-1))
        self.file_entry.bind("<Down>", lambda e: self.cycle_file_history(1))

        ctk.CTkButton(
            r1, text="Browse", width=85, height=32,
            fg_color="#475569", hover_color="#334155", command=self.browse_file
        ).pack(side="left")

        # row 2: job id + report filename
        r2 = ctk.CTkFrame(form, fg_color="transparent")
        r2.pack(fill="x", pady=4)

        ctk.CTkLabel(r2, text="Job ID:", width=85, anchor="w", text_color="#334155").pack(side="left")
        self.job_id_entry = ctk.CTkEntry(r2, width=180, height=32, placeholder_text="Created job ID")
        self.job_id_entry.pack(side="left", padx=(0, 14))
        self.job_id_entry.bind("<Up>", lambda e: self.cycle_job_history(-1))
        self.job_id_entry.bind("<Down>", lambda e: self.cycle_job_history(1))

        ctk.CTkLabel(r2, text="Report:", width=70, anchor="w", text_color="#334155").pack(side="left")
        self.report_entry = ctk.CTkEntry(r2, height=32, placeholder_text="text_report.json / csv_summary.json")
        self.report_entry.pack(side="left", fill="x", expand=True)

        # workflow action buttons
        btn_row = ctk.CTkFrame(parent, fg_color="transparent")
        btn_row.pack(fill="x", padx=10, pady=(10, 8))

        steps = [
            ("1. Create Job", "#3b5bdb", "#364fc7", self.do_create_job),
            ("2. Upload TCP", "#2b8a3e", "#237032", self.do_upload_file),
            ("3. Run Job", "#d9480f", "#b83d0c", self.do_run_job),
            ("4. Status", "#495057", "#343a40", self.do_get_status),
            ("5. Result", "#495057", "#343a40", self.do_get_result),
            ("6. Download Report", "#0c8599", "#0b7285", self.do_download_report),
        ]
        for label, color, hover, fn in steps:
            ctk.CTkButton(
                btn_row, text=label, height=34, fg_color=color, hover_color=hover,
                font=ctk.CTkFont(size=12, weight="bold"),
                command=lambda f=fn: self.run_bg(f)
            ).pack(side="left", padx=(0, 6), expand=True, fill="x")

        # quick full-pipeline button + clear log
        sub_row = ctk.CTkFrame(parent, fg_color="transparent")
        sub_row.pack(fill="x", padx=10, pady=(0, 8))

        ctk.CTkButton(
            sub_row, text="Run Full Pipeline (Create -> Upload -> Process -> Download)", height=32,
            fg_color="#1e293b", hover_color="#0f172a",
            command=lambda: self.run_bg(self.do_full_pipeline)
        ).pack(side="left", fill="x", expand=True, padx=(0, 8))

        ctk.CTkButton(
            sub_row, text="Clear Output", width=110, height=32,
            fg_color="#e2e8f0", hover_color="#cbd5e1", text_color="#334155",
            command=self.clear_log
        ).pack(side="right")

        # output console box
        self.output_box = ctk.CTkTextbox(
            parent, fg_color="#f8fafc", text_color="#1e293b",
            border_width=1, border_color="#cbd5e1",
            font=ctk.CTkFont(family="Consolas", size=12)
        )
        self.output_box.pack(fill="both", expand=True, padx=10, pady=(0, 8))

    def build_test_tab(self, parent):
        info = ctk.CTkLabel(
            parent,
            text="Quick triggers for T05 (Invalid Requests / Malformed JSON) and T07 (Mid-Upload Disconnect).\n"
                 "Results are printed in the log box below so you can screenshot them easily.",
            justify="left", text_color="#475569", font=ctk.CTkFont(size=12)
        )
        info.pack(anchor="w", padx=12, pady=(8, 10))

        grid = ctk.CTkFrame(parent, fg_color="transparent")
        grid.pack(fill="x", padx=12)

        tests = [
            ("Unknown Operation (REST 400)", self.test_unknown_op),
            ("Unknown Job ID (REST 404)", self.test_unknown_job),
            ("Unsupported Extension (REST 400)", self.test_bad_ext),
            ("Run Before Upload (REST 409)", self.test_run_before_upload),
            ("Oversized File >10 MiB (TCP)", self.test_oversized_file),
            ("SHA-256 Hash Mismatch (TCP)", self.test_hash_mismatch),
            ("Malformed REST JSON (REST 400)", self.test_malformed_rest),
            ("Malformed TCP Control Frame", self.test_malformed_tcp),
            ("T07: Drop Mid-Upload & Cleanup", self.test_mid_upload_disconnect),
        ]

        for idx, (label, fn) in enumerate(tests):
            r = idx // 3
            c = idx % 3
            btn_color = "#c92a2a" if "T07" in label else "#495057"
            hover_color = "#a61e1e" if "T07" in label else "#343a40"
            ctk.CTkButton(
                grid, text=label, height=34, fg_color=btn_color, hover_color=hover_color,
                font=ctk.CTkFont(size=12),
                command=lambda f=fn: self.run_bg(f)
            ).grid(row=r, column=c, padx=5, pady=5, sticky="ew")
            grid.grid_columnconfigure(c, weight=1)

        self.test_box = ctk.CTkTextbox(
            parent, fg_color="#f8fafc", text_color="#1e293b",
            border_width=1, border_color="#cbd5e1",
            font=ctk.CTkFont(family="Consolas", size=12)
        )
        self.test_box.pack(fill="both", expand=True, padx=12, pady=(10, 8))

    # --- UI helpers ---
    def api_base(self):
        return f"http://{self.host_entry.get().strip()}:{int(self.api_port_entry.get().strip())}"

    def tcp_addr(self):
        return (self.host_entry.get().strip(), int(self.tcp_port_entry.get().strip()))

    def log(self, title, body="", target="main"):
        ts = time.strftime("%H:%M:%S")
        text = f"[{ts}] {title}\n"
        if body != "":
            if isinstance(body, (dict, list)):
                text += json.dumps(body, indent=2) + "\n"
            else:
                text += str(body) + "\n"
        text += "-" * 60 + "\n"

        def append():
            box = self.output_box if target == "main" else self.test_box
            box.insert("end", text)
            box.see("end")

        self.after(0, append)

    def clear_log(self):
        self.output_box.delete("1.0", "end")

    def set_badge(self, status):
        colors = {
            "WAITING_FOR_UPLOAD": ("#fff3bf", "#d9480f"),
            "READY": ("#d0ebff", "#1864ab"),
            "PROCESSING": ("#e5dbff", "#5f3dc4"),
            "COMPLETED": ("#d3f9d8", "#2b8a3e"),
            "FAILED": ("#ffe3e3", "#c92a2a"),
        }
        bg, fg = colors.get(status, ("#e2e8f0", "#334155"))
        self.after(0, lambda: self.status_badge.configure(text=status, fg_color=bg, text_color=fg))

    def run_bg(self, fn):
        threading.Thread(target=fn, daemon=True).start()

    def browse_file(self):
        path = filedialog.askopenfilename(
            title="Select Input File",
            filetypes=[("Text & CSV files", "*.txt *.csv"), ("All files", "*.*")]
        )
        if path:
            self.file_entry.delete(0, "end")
            self.file_entry.insert(0, path)
            self.history.add_file(path)
            self.file_hist_idx = len(self.history.files)
            # auto-pick operation from extension
            if path.lower().endswith(".csv"):
                self.op_var.set("csv_summary")
            elif path.lower().endswith(".txt"):
                self.op_var.set("text_report")

    def refresh_history_menu(self):
        if not self.history.runs:
            self.history_menu.configure(values=["No past runs yet"])
            self.history_var.set("No past runs yet")
            return
        labels = [f"{r['op']}  |  {os.path.basename(r['file'])}" for r in reversed(self.history.runs)]
        self.history_menu.configure(values=labels)
        self.history_var.set("Select a previous run...")

    def on_select_history(self, choice):
        for r in reversed(self.history.runs):
            label = f"{r['op']}  |  {os.path.basename(r['file'])}"
            if label == choice:
                self.op_var.set(r["op"])
                self.file_entry.delete(0, "end")
                self.file_entry.insert(0, r["file"])
                break

    def cycle_file_history(self, step):
        if not self.history.files:
            return
        self.file_hist_idx = max(0, min(len(self.history.files) - 1, self.file_hist_idx + step))
        self.file_entry.delete(0, "end")
        self.file_entry.insert(0, self.history.files[self.file_hist_idx])

    def cycle_job_history(self, step):
        if not self.history.job_ids:
            return
        self.job_hist_idx = max(0, min(len(self.history.job_ids) - 1, self.job_hist_idx + step))
        self.job_id_entry.delete(0, "end")
        self.job_id_entry.insert(0, self.history.job_ids[self.job_hist_idx])

    # --- main workflow operations ---
    def do_list_operations(self):
        try:
            r = requests.get(f"{self.api_base()}/api/operations", timeout=10)
            data = r.json()
            self.log(f"GET /api/operations -> HTTP {r.status_code}", data)
            ops = [item["name"] for item in data.get("operations", [])]
            if ops:
                self.after(0, lambda: self.op_menu.configure(values=ops))
        except Exception as e:
            self.log("GET /api/operations FAILED", str(e))

    def do_create_job(self):
        op_name = self.op_var.get().strip()
        filepath = self.file_entry.get().strip()
        if not filepath:
            self.log("Create Job Error", "Please select or type an input file path first.")
            return None

        filename = os.path.basename(filepath)
        self.history.add_file(filepath)
        self.history.add_run(op_name, filepath)
        self.after(0, self.refresh_history_menu)

        try:
            payload = {"operation": op_name, "filename": filename}
            r = requests.post(f"{self.api_base()}/api/jobs", json=payload, timeout=10)
            data = r.json()
            self.log(f"POST /api/jobs ({op_name}, {filename}) -> HTTP {r.status_code}", data)
            if r.status_code == 201 and "job_id" in data:
                jid = data["job_id"]
                self.history.add_job_id(jid)
                self.job_hist_idx = len(self.history.job_ids)
                self.after(0, lambda: (self.job_id_entry.delete(0, "end"), self.job_id_entry.insert(0, jid)))
                self.set_badge(data.get("status", "WAITING_FOR_UPLOAD"))
                return jid
        except Exception as e:
            self.log("POST /api/jobs FAILED", str(e))
        return None

    def do_upload_file(self):
        job_id = self.job_id_entry.get().strip()
        filepath = self.file_entry.get().strip()
        if not job_id or not filepath or not os.path.isfile(filepath):
            self.log("Upload Error", "Need a valid Job ID and an existing local file.")
            return False

        filename = os.path.basename(filepath)
        file_size = os.path.getsize(filepath)
        file_hash = get_sha256(filepath)

        header = {
            "action": "UPLOAD",
            "job_id": job_id,
            "filename": filename,
            "size": file_size,
            "sha256": file_hash
        }

        try:
            with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
                s.settimeout(30)
                s.connect(self.tcp_addr())
                send_json_frame(s, header)
                with open(filepath, "rb") as f:
                    while True:
                        chunk = f.read(BUF_SIZE)
                        if not chunk:
                            break
                        s.sendall(chunk)
                ack = recv_json_frame(s)

            self.log(f"TCP UPLOAD ({filename}, {file_size} B, sha256={file_hash[:12]}...)", ack)
            if ack and ack.get("ok"):
                self.set_badge(ack.get("status", "READY"))
                return True
        except Exception as e:
            self.log("TCP UPLOAD FAILED", str(e))
        return False

    def do_run_job(self):
        job_id = self.job_id_entry.get().strip()
        if not job_id:
            self.log("Run Error", "Enter a Job ID first.")
            return False
        try:
            r = requests.post(f"{self.api_base()}/api/jobs/{job_id}/run", timeout=10)
            data = r.json()
            self.log(f"POST /api/jobs/{job_id}/run -> HTTP {r.status_code}", data)
            if "status" in data:
                self.set_badge(data["status"])
            return r.status_code == 202
        except Exception as e:
            self.log("POST /run FAILED", str(e))
            return False

    def do_get_status(self):
        job_id = self.job_id_entry.get().strip()
        if not job_id:
            self.log("Status Error", "Enter a Job ID first.")
            return None
        try:
            r = requests.get(f"{self.api_base()}/api/jobs/{job_id}", timeout=10)
            data = r.json()
            self.log(f"GET /api/jobs/{job_id} -> HTTP {r.status_code}", data)
            if "status" in data:
                self.set_badge(data["status"])
            return data
        except Exception as e:
            self.log("GET status FAILED", str(e))
            return None

    def do_get_result(self):
        job_id = self.job_id_entry.get().strip()
        if not job_id:
            self.log("Result Error", "Enter a Job ID first.")
            return None
        try:
            r = requests.get(f"{self.api_base()}/api/jobs/{job_id}/result", timeout=10)
            data = r.json()
            self.log(f"GET /api/jobs/{job_id}/result -> HTTP {r.status_code}", data)
            if "status" in data:
                self.set_badge(data["status"])
            if r.status_code == 200 and data.get("report_filename"):
                rname = data["report_filename"]
                self.last_report_name = rname
                self.after(0, lambda: (self.report_entry.delete(0, "end"), self.report_entry.insert(0, rname)))
            return data
        except Exception as e:
            self.log("GET result FAILED", str(e))
            return None

    def do_download_report(self):
        job_id = self.job_id_entry.get().strip()
        report_name = self.report_entry.get().strip()
        if not job_id or not report_name:
            self.log("Download Error", "Need Job ID and Report Filename (fetch Result first).")
            return False

        os.makedirs(DOWNLOAD_DIR, exist_ok=True)
        out_path = os.path.join(DOWNLOAD_DIR, f"{job_id}_{report_name}")

        try:
            with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
                s.settimeout(30)
                s.connect(self.tcp_addr())
                send_json_frame(s, {
                    "action": "DOWNLOAD",
                    "job_id": job_id,
                    "report_filename": report_name
                })
                hdr = recv_json_frame(s)
                if not hdr or not hdr.get("ok"):
                    self.log("TCP DOWNLOAD REJECTED", hdr)
                    return False

                expected_size = hdr["size"]
                expected_hash = hdr["sha256"]
                raw = recv_exact(s, expected_size)
                if raw is None:
                    self.log("TCP DOWNLOAD ERROR", "Server closed stream early.")
                    return False

            actual_hash = hashlib.sha256(raw).hexdigest()
            if actual_hash != expected_hash:
                self.log("TCP DOWNLOAD HASH MISMATCH", f"Expected {expected_hash}, got {actual_hash}")
                return False

            with open(out_path, "wb") as f:
                f.write(raw)

            parsed = json.loads(raw.decode("utf-8"))
            self.log(
                f"TCP DOWNLOAD OK -> saved {out_path} ({expected_size} B, sha256 verified)",
                parsed
            )
            return True
        except Exception as e:
            self.log("TCP DOWNLOAD FAILED", str(e))
            return False

    def do_full_pipeline(self):
        jid = self.do_create_job()
        if not jid:
            return
        if not self.do_upload_file():
            return
        if not self.do_run_job():
            return

        # poll briefly until worker finishes
        for _ in range(30):
            time.sleep(0.25)
            st = self.do_get_status()
            if st and st.get("status") in ("COMPLETED", "FAILED"):
                break

        res = self.do_get_result()
        if res and res.get("status") == "COMPLETED":
            time.sleep(0.1)
            self.do_download_report()

    # --- T05 & T07 test triggers ---
    def test_unknown_op(self):
        r = requests.post(f"{self.api_base()}/api/jobs", json={"operation": "magic_op", "filename": "a.txt"}, timeout=10)
        self.log(f"[T05] Unknown Operation -> HTTP {r.status_code}", r.json(), target="test")

    def test_unknown_job(self):
        r = requests.get(f"{self.api_base()}/api/jobs/doesnotexist99", timeout=10)
        self.log(f"[T05] Unknown Job ID -> HTTP {r.status_code}", r.json(), target="test")

    def test_bad_ext(self):
        r = requests.post(f"{self.api_base()}/api/jobs", json={"operation": "text_report", "filename": "photo.png"}, timeout=10)
        self.log(f"[T05] Unsupported Extension -> HTTP {r.status_code}", r.json(), target="test")

    def test_run_before_upload(self):
        r1 = requests.post(f"{self.api_base()}/api/jobs", json={"operation": "text_report", "filename": "early.txt"}, timeout=10)
        jid = r1.json().get("job_id")
        r2 = requests.post(f"{self.api_base()}/api/jobs/{jid}/run", timeout=10)
        self.log(f"[T05] Run Before Upload (job={jid}) -> HTTP {r2.status_code}", r2.json(), target="test")

    def test_oversized_file(self):
        r1 = requests.post(f"{self.api_base()}/api/jobs", json={"operation": "text_report", "filename": "huge.txt"}, timeout=10)
        jid = r1.json().get("job_id")
        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
            s.settimeout(10)
            s.connect(self.tcp_addr())
            send_json_frame(s, {
                "action": "UPLOAD",
                "job_id": jid,
                "filename": "huge.txt",
                "size": MAX_FILE_SIZE + 1024,
                "sha256": "0" * 64
            })
            ack = recv_json_frame(s)
        self.log(f"[T05] Oversized File (>10 MiB, job={jid})", ack, target="test")

    def test_hash_mismatch(self):
        r1 = requests.post(f"{self.api_base()}/api/jobs", json={"operation": "text_report", "filename": "badhash.txt"}, timeout=10)
        jid = r1.json().get("job_id")
        body = b"hello world hash mismatch test"
        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
            s.settimeout(10)
            s.connect(self.tcp_addr())
            send_json_frame(s, {
                "action": "UPLOAD",
                "job_id": jid,
                "filename": "badhash.txt",
                "size": len(body),
                "sha256": "f" * 64
            })
            s.sendall(body)
            ack = recv_json_frame(s)
        self.log(f"[T05] SHA-256 Hash Mismatch (job={jid})", ack, target="test")

    def test_malformed_rest(self):
        r = requests.post(
            f"{self.api_base()}/api/jobs",
            data="{broken_json: not valid",
            headers={"Content-Type": "application/json"},
            timeout=10
        )
        self.log(f"[T05] Malformed REST JSON -> HTTP {r.status_code}", r.json(), target="test")

    def test_malformed_tcp(self):
        bad_bytes = b"{not valid json!!!"
        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
            s.settimeout(10)
            s.connect(self.tcp_addr())
            s.sendall(struct.pack("!I", len(bad_bytes)) + bad_bytes)
            ack = recv_json_frame(s)
        self.log("[T05] Malformed Length-Prefixed TCP Frame", ack, target="test")

    def test_mid_upload_disconnect(self):
        r1 = requests.post(f"{self.api_base()}/api/jobs", json={"operation": "text_report", "filename": "dropped.txt"}, timeout=10)
        jid = r1.json().get("job_id")
        full_data = b"A" * 4096
        sha = hashlib.sha256(full_data).hexdigest()

        # send header + only half the bytes, then abruptly close
        s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        s.connect(self.tcp_addr())
        send_json_frame(s, {
            "action": "UPLOAD",
            "job_id": jid,
            "filename": "dropped.txt",
            "size": len(full_data),
            "sha256": sha
        })
        s.sendall(full_data[:1000])
        s.close()

        time.sleep(0.4)
        r2 = requests.get(f"{self.api_base()}/api/jobs/{jid}", timeout=10)
        self.log(
            f"[T07] Disconnected Mid-Upload (sent 1000/{len(full_data)} B, job={jid})\n"
            f"Status check after disconnect (should stay WAITING_FOR_UPLOAD):",
            r2.json(),
            target="test"
        )


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="DaemonMFPS GUI Client")
    parser.add_argument("--host", action="store", dest="host", default="127.0.0.1")
    parser.add_argument("--api-port", action="store", dest="api_port", type=int, default=5000)
    parser.add_argument("--tcp-port", action="store", dest="tcp_port", type=int, default=5001)
    given_args = parser.parse_args()

    app = DaemonMFPSClient(host=given_args.host, api_port=given_args.api_port, tcp_port=given_args.tcp_port)
    app.mainloop()