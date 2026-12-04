import asyncio
import json
import threading
import time
import websockets

clients = set()
recent_events = []
ws_loop = None
get_counts_cb = None
log_cb = None


async def ws_handler(websocket):
    clients.add(websocket)
    try:
        # send current counts and recent events right when browser connects
        counts = get_counts_cb() if get_counts_cb else {"active": 0, "completed": 0, "failed": 0}
        init_msg = {
            "type": "INIT",
            "counts": counts,
            "events": recent_events[-50:]
        }
        await websocket.send(json.dumps(init_msg))

        # read-only monitor, just wait until browser tab closes
        async for _ in websocket:
            pass
    except Exception:
        pass
    finally:
        clients.discard(websocket)


async def broadcast_msg(payload):
    if not clients:
        return
    text = json.dumps(payload)
    dead = []
    for ws in list(clients):
        try:
            await ws.send(text)
        except Exception:
            dead.append(ws)
    for ws in dead:
        clients.discard(ws)


def push_event(event_type, job_id, detail, counts):
    entry = {
        "timestamp": time.strftime("%Y-%m-%d %H:%M:%S"),
        "event": event_type,
        "job_id": job_id,
        "detail": detail
    }
    recent_events.append(entry)
    if len(recent_events) > 100:
        del recent_events[0]

    payload = {
        "type": "EVENT",
        "entry": entry,
        "counts": counts
    }

    if ws_loop is not None and ws_loop.is_running():
        asyncio.run_coroutine_threadsafe(broadcast_msg(payload), ws_loop)


def start_ws_thread(host, port, counts_fn, log_fn=None):
    global get_counts_cb, log_cb
    get_counts_cb = counts_fn
    log_cb = log_fn

    def runner():
        global ws_loop
        ws_loop = asyncio.new_event_loop()
        asyncio.set_event_loop(ws_loop)

        async def serve():
            async with websockets.serve(lambda ws: ws_handler(ws), host, port):
                if log_cb:
                    log_cb("WS_START", "-", f"WebSocket monitor listening on ws://{host}:{port}")
                await asyncio.Future()

        try:
            ws_loop.run_until_complete(serve())
        except Exception as e:
            if log_cb:
                log_cb("WS_ERROR", "-", f"WebSocket monitor stopğped: {e}")

    t = threading.Thread(target=runner, daemon=True)
    t.start()