# -*- coding: utf-8 -*-
"""m2c 局域网互传工具 —— 单进程服务端。
手机（WiFi）与 PC 之间双向互传文件 / 短文本。
"""
import asyncio
import base64
import io
import json
import os
import socket
import sys
import time
import uuid
from pathlib import Path

import qrcode
import uvicorn
from fastapi import FastAPI, HTTPException, WebSocket, WebSocketDisconnect, Request
from fastapi.responses import FileResponse, JSONResponse

BASE = Path(__file__).parent
STATIC = BASE / "static"
STAGING = BASE / "staging"
CHUNK = 4 * 1024 * 1024          # 4MB 分块
MAX_TEXT = 1000                  # 短文本上限（字）
MAX_TEXTS_KEEP = 50
TRANSFER_TIMEOUT = 300           # 未接受的传输请求 5 分钟后过期

STAGING.mkdir(exist_ok=True)
# staging 是临时区，启动时清空（下载/续传均在单次会话内完成）
for f in STAGING.iterdir():
    if f.is_file():
        f.unlink()

def safe_name(filename: str) -> str:
    name = os.path.basename(filename or "").replace("\x00", "").strip()
    return name or "file"

def lan_ip() -> str:
    s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    try:
        s.connect(("8.8.8.8", 80))
        return s.getsockname()[0]
    except OSError:
        try:
            return socket.gethostbyname(socket.gethostname())
        except OSError:
            return "127.0.0.1"
    finally:
        s.close()

def open_in_explorer(path: str):
    """Win11：在文件资源管理器中打开并高亮该文件。
    资源管理器已打开时会在现有窗口新开标签，未打开则新窗口（explorer.exe 的原生行为）。
    失败静默忽略，不影响传输结果。"""
    if sys.platform != "win32":
        return
    try:
        import subprocess
        subprocess.Popen(["explorer.exe", "/select," + str(path)])
    except Exception:
        pass

def unique_path(target: Path) -> Path:
    """目标已存在时，自动生成 'name (1).ext' 形式的不冲突路径。"""
    if not target.exists():
        return target
    stem, ext = target.stem, target.suffix
    for i in range(1, 1000):
        cand = target.with_name(f"{stem} ({i}){ext}")
        if not cand.exists():
            return cand
    raise HTTPException(500, "无法生成不冲突的文件名")

def drive_list() -> list:
    drives = []
    for letter in "CDEFGHIJKLMNOPQRSTUVWXYZ":
        p = f"{letter}:\\"
        if os.path.exists(p):
            drives.append({"name": p, "path": p})
    return drives

app = FastAPI(title="m2c", docs_url=None, redoc_url=None, openapi_url=None)

# ------------------------- 运行时状态（内存） -------------------------
class Device:
    def __init__(self, name: str, device_id: str, ws: WebSocket, ip: str):
        self.name = name
        self.device_id = device_id
        self.ws = ws
        self.ip = ip

devices: dict[WebSocket, Device] = {}     # ws -> Device
device_conns: dict[str, list[WebSocket]] = {}  # device_id -> [ws, ...]（同一设备多个页面都可收消息）
texts: list[dict] = []
transfers: dict[str, dict] = {}
active_tid: str | None = None
LAST_BROADCAST = 0.0

def device_list() -> list[dict]:
    seen = {}
    for ws, d in devices.items():
        host = ws.client.host if ws.client else ""
        seen[d.device_id] = {"id": d.device_id, "name": d.name, "ip": d.ip,
                             "pc": host in ("127.0.0.1", "::1", "localhost")}
    return list(seen.values())

async def broadcast(msg: dict):
    dead = []
    data = json.dumps(msg, ensure_ascii=False)
    for ws in list(devices):
        try:
            await ws.send_text(data)
        except Exception:
            dead.append(ws)
    for ws in dead:
        await drop_device(ws)

async def send_to(device_id: str, msg: dict):
    ok = False
    for ws in list(device_conns.get(device_id, [])):
        if ws in devices:
            try:
                await ws.send_text(json.dumps(msg, ensure_ascii=False))
                ok = True
            except Exception:
                await drop_device(ws)
    return ok

async def drop_device(ws: WebSocket):
    d = devices.pop(ws, None)
    if d:
        lst = device_conns.get(d.device_id)
        if lst and ws in lst:
            lst.remove(ws)
            if not lst:
                del device_conns[d.device_id]
    await broadcast_devices()

async def broadcast_devices():
    await broadcast({"type": "devices", "devices": device_list()})

def sweep_stale():
    """把超时未完成的传输标记取消并释放锁（防止崩溃残留阻塞后续传输）。"""
    global active_tid
    now = time.time()
    for t in transfers.values():
        if t["state"] in ("pending", "accepted", "uploading") and now - t["created"] > TRANSFER_TIMEOUT:
            t["state"] = "cancelled"
    if active_tid:
        cur = transfers.get(active_tid)
        if not cur or cur["state"] in ("done", "staged", "cancelled", "rejected"):
            active_tid = None

def get_transfer(tid: str) -> dict:
    t = transfers.get(tid)
    if not t:
        raise HTTPException(404, "传输不存在或已结束")
    if t["state"] in ("cancelled", "rejected", "done"):
        raise HTTPException(409, "传输已结束")
    return t

def release_lock(t: dict):
    global active_tid
    if active_tid == t["id"]:
        active_tid = None

# ------------------------- 页面与二维码 -------------------------
@app.get("/")
async def index():
    return FileResponse(STATIC / "index.html")

@app.get("/api/info")
async def info():
    ip = lan_ip()
    port = app.state.port
    url = f"http://{ip}:{port}"
    img = qrcode.make(url)
    buf = io.BytesIO()
    img.save(buf, format="PNG")
    data_uri = "data:image/png;base64," + base64.b64encode(buf.getvalue()).decode()
    default_dir = Path.home() / "Downloads"
    if not default_dir.is_dir():
        default_dir = Path.home()
    return {"url": url, "qr": data_uri, "default_dir": str(default_dir)}

# ------------------------- 目录浏览（PC 侧选保存位置） -------------------------
@app.get("/api/browse")
async def browse(path: str = ""):
    if not path:  # 根：列出盘符
        return {"path": "", "parent": None, "entries": drive_list(), "is_drives": True}
    p = Path(path)
    if not p.is_dir():
        raise HTTPException(400, "目录不存在")
    parent = str(p.parent) if str(p.parent) != str(p) else None
    entries = []
    try:
        for child in sorted(p.iterdir(), key=lambda c: c.name.lower()):
            try:
                if child.is_dir() and not child.name.startswith("."):
                    entries.append({"name": child.name, "path": str(child)})
            except OSError:
                continue
    except PermissionError:
        raise HTTPException(403, "无权限访问该目录")
    return {"path": str(p), "parent": parent, "entries": entries, "is_drives": False}

@app.get("/api/resume_check")
async def resume_check(path: str, name: str, size: int):
    """检查目标位置是否有可续传的 .part 文件。"""
    p = Path(path)
    if not p.is_dir():
        raise HTTPException(400, "目录不存在")
    part = p / (safe_name(name) + ".part")
    if part.is_file():
        rec = part.stat().st_size
        if 0 < rec < size:
            return {"resumable": True, "received": rec}
    return {"resumable": False, "received": 0}

# ------------------------- 传输：发起 / 决策 / 取消 -------------------------
@app.post("/api/offer")
async def offer(payload: dict):
    global active_tid
    try:
        direction = payload["direction"]          # to_pc | to_phone
        target_id = payload["target_device_id"]
        filename = safe_name(payload["filename"])
        size = int(payload["size"])
        mime = str(payload.get("mime") or "application/octet-stream")
        from_id = payload["from_device_id"]
    except (KeyError, TypeError, ValueError):
        raise HTTPException(400, "参数不完整")
    if direction not in ("to_pc", "to_phone"):
        raise HTTPException(400, "direction 必须是 to_pc 或 to_phone")
    if size <= 0:
        raise HTTPException(400, "文件大小不合法")
    # 同一来源的「同一文件」重新发起：自动顶掉未完成的旧传输（断点续传场景），保留 .part
    sweep_stale()
    for t in transfers.values():
        if (t["state"] in ("accepted", "uploading") and t["direction"] == direction
                and t["from"] == from_id and t["filename"] == filename and t["size"] == size):
            t["state"] = "cancelled"
            release_lock(t)
            break
    if active_tid:
        raise HTTPException(409, "已有一个传输正在进行，请等它结束或先取消")
    if from_id not in device_conns or target_id not in device_conns:
        raise HTTPException(400, "设备不在线")
    if from_id == target_id:
        raise HTTPException(400, "不能发给自己")

    tid = uuid.uuid4().hex[:12]
    transfers[tid] = {
        "id": tid, "direction": direction, "filename": filename, "size": size,
        "mime": mime, "from": from_id, "to": target_id,
        "state": "pending", "received": 0, "created": time.time(),
        "save_path": None,
        "staging": str(STAGING / filename),
    }
    active_tid = tid
    from_dev = next((d for d in devices.values() if d.device_id == from_id), None)
    meta = {"id": tid, "direction": direction, "filename": filename, "size": size,
            "mime": mime, "from_name": from_dev.name if from_dev else "?"}
    await send_to(target_id, {"type": "offer", "transfer": meta})
    await send_to(from_id, {"type": "offer_created", "transfer": meta})
    return {"transferId": tid}

@app.post("/api/offer/{tid}/decision")
async def decision(tid: str, payload: dict):
    t = get_transfer(tid)
    if t["state"] != "pending":
        raise HTTPException(409, "传输已处理")
    accept = bool(payload.get("accept"))
    if not accept:
        t["state"] = "rejected"
        release_lock(t)
        await send_to(t["from"], {"type": "transfer_state", "tid": tid, "state": "rejected"})
        return {"ok": True, "state": "rejected"}

    if t["direction"] == "to_pc":
        save_dir = payload.get("save_dir") or ""
        save_name = safe_name(payload.get("save_name") or t["filename"])
        if not save_dir:                      # 默认存到「下载」
            save_dir = str(Path.home() / "Downloads")
            if not Path(save_dir).is_dir():
                save_dir = str(Path.home())
        d = Path(save_dir)
        if not d.is_dir():
            raise HTTPException(400, "保存目录不存在")
        target = unique_path(d / save_name)   # 冲突自动追加 (1)
        t["save_path"] = str(target)
        part = Path(str(target) + ".part")
        if payload.get("resume") and part.is_file() and 0 < part.stat().st_size < t["size"]:
            t["received"] = part.stat().st_size   # 断点续传：从已收字节继续
        else:
            if part.exists():
                part.unlink()
            t["received"] = 0
    else:  # to_phone：写到 staging，文件名冲突则加 tid 前缀保证互不覆盖
        staging = Path(t["staging"])
        if staging.exists():
            if staging.stat().st_size < t["size"] and payload.get("resume"):
                t["received"] = staging.stat().st_size
            else:
                staging = STAGING / f"{tid}_{t['filename']}"
                t["staging"] = str(staging)
                t["received"] = 0
        else:
            t["received"] = 0

    t["state"] = "accepted"
    await send_to(t["from"], {"type": "transfer_state", "tid": tid,
                              "state": "accepted", "received": t["received"]})
    await send_to(t["to"], {"type": "transfer_state", "tid": tid,
                            "state": "accepted", "received": t["received"]})
    return {"ok": True, "state": "accepted", "received": t["received"], "save_path": t["save_path"]}

@app.post("/api/cancel/{tid}")
async def cancel(tid: str, payload: dict = None):
    t = transfers.get(tid)
    if not t:
        return {"ok": True}
    t["state"] = "cancelled"
    release_lock(t)
    try:  # 只删 .part / staging，绝不删用户目录里的正式文件
        if t["direction"] == "to_pc" and t.get("save_path"):
            part = Path(t["save_path"] + ".part")
            if part.exists():
                part.unlink()
        elif t["direction"] == "to_phone":
            sp = Path(t["staging"])
            if sp.exists():
                sp.unlink()
    except OSError:
        pass
    for dev in (t["from"], t["to"]):
        await send_to(dev, {"type": "transfer_state", "tid": tid, "state": "cancelled"})
    return {"ok": True}

# ------------------------- 分块上传 -------------------------
@app.post("/api/upload/{tid}")
async def upload_chunk(tid: str, request: Request, offset: int = 0):
    t = get_transfer(tid)
    if t["state"] not in ("accepted", "uploading"):
        raise HTTPException(409, "传输尚未被接受")
    if offset != t["received"]:
        return JSONResponse(status_code=409, content={"received": t["received"]})

    dest = Path(t["save_path"] + ".part") if t["direction"] == "to_pc" else Path(t["staging"])
    body = await request.body()
    if not body:
        raise HTTPException(400, "空数据块")
    try:
        with open(dest, "r+b" if dest.exists() else "wb") as f:
            f.seek(offset)
            f.write(body)
    except OSError as e:
        raise HTTPException(500, f"写入失败：{e}")

    t["received"] = offset + len(body)
    t["state"] = "uploading"
    done = t["received"] >= t["size"]

    if done:
        if t["direction"] == "to_pc":
            try:
                os.replace(str(dest), t["save_path"])  # .part → 正式文件
            except OSError as e:
                raise HTTPException(500, f"重命名失败：{e}")
            open_in_explorer(t["save_path"])
        t["state"] = "staged" if t["direction"] == "to_phone" else "done"
        release_lock(t)

    msg = {"type": "progress", "tid": tid, "received": t["received"],
           "size": t["size"], "done": done}
    await send_to(t["from"], msg)
    await send_to(t["to"], msg)
    if done:
        final_msg = {"type": "transfer_state", "tid": tid,
                     "state": t["state"], "save_path": t.get("save_path")}
        await send_to(t["from"], final_msg)
        await send_to(t["to"], final_msg)
    return {"received": t["received"], "done": done}

@app.get("/api/offer/{tid}")
async def offer_state(tid: str):
    t = transfers.get(tid)
    if not t:
        raise HTTPException(404, "传输不存在")
    return {"id": tid, "state": t["state"], "received": t["received"],
            "size": t["size"], "filename": t["filename"],
            "direction": t["direction"], "save_path": t.get("save_path")}

# ------------------------- PC→手机：下载 -------------------------
@app.get("/api/download/{tid}")
async def download(tid: str):
    t = transfers.get(tid)
    if not t or t["direction"] != "to_phone":
        raise HTTPException(404, "传输不存在")
    if t["state"] not in ("staged", "done"):
        raise HTTPException(409, "文件尚未就绪")
    return FileResponse(t["staging"], filename=t["filename"], media_type=t["mime"])

# ------------------------- 短文本 -------------------------
@app.post("/api/texts")
async def send_text(payload: dict):
    text = str(payload.get("text") or "").strip()
    from_id = payload.get("device_id") or ""
    if not text:
        raise HTTPException(400, "文本为空")
    if len(text) > MAX_TEXT:
        raise HTTPException(400, f"文本超过 {MAX_TEXT} 字上限")
    dev = next((d for d in devices.values() if d.device_id == from_id), None)
    item = {"id": uuid.uuid4().hex[:8], "deviceId": from_id,
            "name": dev.name if dev else "未知设备",
            "text": text, "ts": time.time()}
    texts.append(item)
    if len(texts) > MAX_TEXTS_KEEP:
        del texts[: len(texts) - MAX_TEXTS_KEEP]
    await broadcast({"type": "text", "item": item})
    return {"ok": True}

@app.get("/api/texts")
async def list_texts():
    return {"texts": texts}

# ------------------------- WebSocket -------------------------
@app.websocket("/ws")
async def ws_endpoint(ws: WebSocket):
    await ws.accept()
    try:
        hello = json.loads(await ws.receive_text())
        name = str(hello.get("name") or "设备").strip()[:40] or "设备"
        device_id = str(hello.get("deviceId") or uuid.uuid4().hex)
    except Exception:
        await ws.close()
        return

    # 同一 deviceId 允许多个页面同时在线（都收消息、列表只显示一条）
    client_host = ws.client.host if ws.client else "?"
    devices[ws] = Device(name, device_id, ws, client_host)
    device_conns.setdefault(device_id, []).append(ws)
    await broadcast_devices()
    # 补发最近文本（手机晚打开页面也能看到之前收到的内容）
    await send_to(device_id, {"type": "texts", "texts": texts})

    try:
        while True:
            await ws.receive_text()   # 目前客户端不主动推送，仅保活
    except WebSocketDisconnect:
        pass
    except Exception:
        pass
    finally:
        await drop_device(ws)

# ------------------------- 启动 -------------------------
def pick_port() -> int:
    for port in range(8000, 8010):
        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
            s.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
            try:
                s.bind(("0.0.0.0", port))
                return port
            except OSError:
                continue
    sys.exit("8000–8009 端口都被占用了")

if __name__ == "__main__":
    port = pick_port()
    ip = lan_ip()
    url = f"http://{ip}:{port}"
    print("=" * 48)
    print("  m2c 局域网互传工具已启动")
    print(f"  PC 打开：http://127.0.0.1:{port}")
    print(f"  手机扫码或访问：{url}")
    print("=" * 48)
    try:
        qr = qrcode.QRCode()
        qr.add_data(url)
        qr.print_ascii(invert=True)
        print("（终端二维码扫不出时，用 PC 页面上的二维码）")
    except Exception:
        pass
    app.state.port = port
    uvicorn.run(app, host="0.0.0.0", port=port, access_log=False)
