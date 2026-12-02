import hashlib
import json
import os
import struct

MAX_CTRL_SIZE = 64 * 1024        # 64 KiB limit for JSON control frames
MAX_FILE_SIZE = 10 * 1024 * 1024 # 10 MiB max upload size
BUF_SIZE = 4096


class ProtocolError(Exception):
    def __init__(self, code, message):
        super().__init__(message)
        self.code = code
        self.message = message



# read exact byte count from tcp stream
def recv_exact(sock, size):
    buf = b""
    while len(buf) < size:
        chunk = sock.recv(size - len(buf))
        if not chunk:
            if len(buf) == 0:
                return None
            raise ProtocolError("TRUNCATED_STREAM", "Connection closed mid-message.")
        buf += chunk
    return buf


def send_json_frame(sock, data):
    raw = json.dumps(data).encode("utf-8")
    if len(raw) > MAX_CTRL_SIZE:
        raise ProtocolError("CONTROL_TOO_LARGE", "Control message exceeds 64 KiB.")
    size_bytes = struct.pack("!I", len(raw))
    sock.sendall(size_bytes + raw)


def recv_json_frame(sock, max_size=MAX_CTRL_SIZE):
    size_data = recv_exact(sock, 4)
    if size_data is None:
        return None

    size = struct.unpack("!I", size_data)[0]
    if size == 0 or size > max_size:
        raise ProtocolError("INVALID_FRAME_SIZE", f"Bad control frame size: {size}")

    raw = recv_exact(sock, size)
    if raw is None:
        raise ProtocolError("TRUNCATED_FRAME", "Connection closed before JSON finished.")

    try:
        obj = json.loads(raw.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError):
        raise ProtocolError("INVALID_JSON", "Malformed JSON in TCP message.")

    if not isinstance(obj, dict):
        raise ProtocolError("INVALID_JSON", "Expected a JSON object.")
    return obj


def validate_filename(filename, expected_ext=None):
    if not isinstance(filename, str) or len(filename) == 0:
        return False, "INVALID_FILENAME", "Filename is required."

    # length in UTF-8 bytes must be 1..255
    b_len = len(filename.encode("utf-8"))
    if b_len < 1 or b_len > 255:
        return False, "INVALID_FILENAME", "Filename must be 1-255 UTF-8 bytes."

    if filename in (".", "..") or "/" in filename or "\\" in filename or "\x00" in filename:
        return False, "INVALID_FILENAME", "Filename cannot contain path separators."

    if os.path.basename(filename) != filename:
        return False, "INVALID_FILENAME", "Fiğlename must be a basename only."

    if expected_ext and not filename.lower().endswith(expected_ext.lower()):
        return False, "UNSUPPORTED_EXTENSION", f"Expected a {expected_ext} file."

    return True, None, None


def get_sha256(filepath):
    h = hashlib.sha256()
    with open(filepath, "rb") as f:
        while True:
            chunk = f.read(BUF_SIZE)
            if not chunk:
                break
            h.update(chunk)
    return h.hexdigest()