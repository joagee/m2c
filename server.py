# -*- coding: utf-8 -*-
"""m2c 局域网互传工具 —— 单进程服务端。
手机（WiFi）与 PC 之间双向互传文件 / 短文本。
"""
import asyncio
import base64
import io
import json
import os
import shutil
import socket
import sys
import time
import uuid
import zipfile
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
for _p in STAGING.iterdir():
    try:
        if _p.is_dir():
            shutil.rmtree(_p)
        else:
            _p.unlink()
    except OSError:
        pass

def safe_name(filename: str) -> str:
    name = os.path.basename(filename or "").replace("\x00", "").strip()
    return name or "file"

def split_relpath(relpath: str, fallback: str = "") -> list:
    """把上传来的相对路径（文件夹上传会带子目录）拆成安全的片段列表。"""
    raw = (relpath or fallback or "").replace("\\", "/")
    parts = []
    for seg in raw.split("/"):
        seg = seg.replace("\x00", "").strip()
        if seg in ("", ".", ".."):
            continue
        seg = "".join(("_" if c in '<>:"|?*' else c) for c in seg).rstrip(". ")
        parts.append(seg or "_")
    if not parts:
        parts = [safe_name(fallback) if fallback else "file"]
    return parts

def build_zip(t: dict):
    """把 to_phone 批次的所有文件按相对路径打进一个 zip（不压缩，只拷贝）。"""
    zip_path = STAGING / f"{t['id']}.zip"
    with zipfile.ZipFile(zip_path, "w", zipfile.ZIP_STORED, allowZip64=True) as z:
        for f in t["files"]:
            z.write(f["staging"], arcname=f["relpath"])
    t["zip_path"] = str(zip_path)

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

def open_in_explorer(path: str, select: bool = True):
    """Win11：打开文件资源管理器。
    select=True → 高亮该文件（单文件接收）；select=False → 直接打开该目录（多文件接收）。
    资源管理器已打开时会在现有窗口新开标签，未打开则新窗口（explorer.exe 的原生行为）。
    失败静默忽略，不影响传输结果。"""
    if sys.platform != "win32":
        return
    try:
        import subprocess
        arg = ("/select," + str(path)) if select else str(path)
        subprocess.Popen(["explorer.exe", arg])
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
    if t["state"] in ("cancelled", "rejected", "done", "staged", "packing"):
        raise HTTPException(409, "传输已结束")
    return t

def t_total_received(t: dict) -> int:
    return sum(f["received"] for f in t["files"])

def t_all_done(t: dict) -> bool:
    return all(f["done"] for f in t["files"])

def t_meta(t: dict) -> dict:
    return {"id": t["id"], "direction": t["direction"],
            "files": [{"name": f["name"], "relpath": f["relpath"], "size": f["size"]} for f in t["files"]],
            "size": t["total"], "count": len(t["files"])}

def release_lock(t: dict):
    global active_tid
    if active_tid == t["id"]:
        active_tid = None

# ------------------------- 页面与二维码 -------------------------
@app.get("/")
async def index():
    return FileResponse(STATIC / "index.html", headers={"Cache-Control": "no-cache"})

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

@app.post("/api/resume_check")
async def resume_check(payload: dict):
    """检查目标位置是否已有可续传的 .part 或已传完的同名同大小文件。"""
    save_dir = payload.get("save_dir") or ""
    raw_files = payload.get("files") or []
    if not save_dir or not isinstance(raw_files, list) or not raw_files:
        return {"resumable": False, "received": 0, "total": 0, "doneCount": 0, "count": 0}
    d = Path(save_dir)
    if not d.is_dir():
        raise HTTPException(400, "目录不存在")
    done_count = 0; received = 0; total = 0; has_part = False
    for rf in raw_files:
        parts = split_relpath(rf.get("relpath") or rf.get("name") or "", rf.get("name") or "")
        size = int(rf.get("size") or 0)
        total += size
        final = d.joinpath(*parts)
        part = Path(str(final) + ".part")
        if final.is_file() and final.stat().st_size == size:
            done_count += 1; received += size
        elif part.is_file() and 0 < part.stat().st_size <= size:
            has_part = True; received += part.stat().st_size
    return {"resumable": bool(has_part or done_count), "received": received, "total": total,
            "doneCount": done_count, "count": len(raw_files)}

# ------------------------- 传输：发起 / 决策 / 取消 -------------------------
@app.post("/api/offer")
async def offer(payload: dict):
    global active_tid
    try:
        direction = payload["direction"]          # to_pc | to_phone
        target_id = payload["target_device_id"]
        from_id = payload["from_device_id"]
        raw_files = payload["files"]
        if not isinstance(raw_files, list) or not raw_files:
            raise ValueError
        files = []
        for rf in raw_files:
            parts = split_relpath(rf.get("relpath") or rf.get("name") or "", rf.get("name") or "")
            size = int(rf["size"])
            if size < 0:
                raise ValueError
            files.append({
                "name": parts[-1], "relpath": "/".join(parts), "parts": parts,
                "size": size, "mime": str(rf.get("mime") or "application/octet-stream"),
                "received": 0, "done": False, "save_path": None, "part": None, "staging": None,
            })
    except (KeyError, TypeError, ValueError, AttributeError):
        raise HTTPException(400, "参数不完整")
    if direction not in ("to_pc", "to_phone"):
        raise HTTPException(400, "direction 必须是 to_pc 或 to_phone")
    if len(files) > 5000:
        raise HTTPException(400, "文件数量过多")
    total = sum(f["size"] for f in files)
    if total <= 0:
        raise HTTPException(400, "文件大小不合法")
    sig = [[f["relpath"], f["size"]] for f in files]

    # 同一来源的「同一批文件」重新发起：自动顶掉未完成的旧传输（断点续传场景），保留 .part
    sweep_stale()
    for t in transfers.values():
        if (t["state"] in ("accepted", "uploading") and t["direction"] == direction
                and t["from"] == from_id and t["sig"] == sig):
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
    t = {"id": tid, "direction": direction, "files": files, "total": total,
         "from": from_id, "to": target_id, "state": "pending", "created": time.time(),
         "save_dir": None, "open_path": None, "zip_path": None, "zip_name": None,
         "staging_dir": None, "sig": sig}
    transfers[tid] = t
    active_tid = tid
    from_dev = next((d for d in devices.values() if d.device_id == from_id), None)
    meta = t_meta(t)
    meta["from_name"] = from_dev.name if from_dev else "?"
    await send_to(target_id, {"type": "offer", "transfer": meta})
    await send_to(from_id, {"type": "offer_created", "transfer": meta})
    return {"transferId": tid}

@app.post("/api/offer/{tid}/decision")
async def decision(tid: str, payload: dict):
    t = get_transfer(tid)
    if t["state"] != "pending":
        raise HTTPException(409, "传输已处理")
    if not bool(payload.get("accept")):
        t["state"] = "rejected"
        release_lock(t)
        await send_to(t["from"], {"type": "transfer_state", "tid": tid, "state": "rejected"})
        return {"ok": True, "state": "rejected"}

    files = t["files"]
    single = len(files) == 1
    if t["direction"] == "to_pc":
        save_dir = payload.get("save_dir") or ""
        if not save_dir:                      # 默认存到「下载」
            save_dir = str(Path.home() / "Downloads")
            if not Path(save_dir).is_dir():
                save_dir = str(Path.home())
        d = Path(save_dir)
        if not d.is_dir():
            raise HTTPException(400, "保存目录不存在")
        resume = bool(payload.get("resume"))
        save_name = payload.get("save_name") if single else None
        for f in files:
            parts = list(f["parts"])
            if single and save_name:
                parts[-1] = safe_name(save_name)
            target_dir = d.joinpath(*parts[:-1])
            try:
                target_dir.mkdir(parents=True, exist_ok=True)
            except OSError as e:
                raise HTTPException(500, f"无法创建目录：{e}")
            final = target_dir / parts[-1]
            part = Path(str(final) + ".part")
            if f["size"] == 0:
                if not (resume and final.exists()):
                    final = unique_path(final)
                    final.touch()
                f["save_path"] = str(final); f["done"] = True
                continue
            if resume:
                if final.is_file() and final.stat().st_size == f["size"]:
                    f["save_path"] = str(final); f["received"] = f["size"]; f["done"] = True
                    continue
                if part.is_file() and 0 < part.stat().st_size < f["size"]:
                    f["save_path"] = str(final); f["part"] = str(part)
                    f["received"] = part.stat().st_size
                    continue
                if part.is_file():
                    part.unlink()
                final = unique_path(final)
            else:
                if part.is_file():
                    part.unlink()
                final = unique_path(final)
            f["save_path"] = str(final); f["part"] = str(final) + ".part"; f["received"] = 0
        t["save_dir"] = str(d)
    else:  # to_phone：每个文件写到 staging/{tid}/{相对路径}，多文件完成时再打 zip
        tdir = STAGING / tid
        if tdir.exists():
            shutil.rmtree(tdir)
        tdir.mkdir(parents=True, exist_ok=True)
        t["staging_dir"] = str(tdir)
        for f in files:
            sp = tdir.joinpath(*f["parts"])
            sp.parent.mkdir(parents=True, exist_ok=True)
            f["staging"] = str(sp)
            f["received"] = 0
            if f["size"] == 0:
                sp.touch(); f["done"] = True
        if not single:
            tops = {f["parts"][0] for f in files if len(f["parts"]) > 1}
            top = next(iter(tops)) if len(tops) == 1 else None
            under_top = bool(top) and all(len(f["parts"]) > 1 and f["parts"][0] == top for f in files)
            t["zip_name"] = (top + ".zip") if under_top else "m2c_files.zip"

    t["state"] = "accepted"
    out = {"tid": tid, "state": "accepted", "received": t_total_received(t)}
    await send_to(t["from"], {"type": "transfer_state", **out})
    await send_to(t["to"], {"type": "transfer_state", **out})
    return {"ok": True, "state": "accepted", "received": t_total_received(t),
            "save_path": (files[0]["save_path"] if single and t["direction"] == "to_pc" else t.get("save_dir"))}

@app.post("/api/cancel/{tid}")
async def cancel(tid: str, payload: dict = None):
    t = transfers.get(tid)
    if not t:
        return {"ok": True}
    t["state"] = "cancelled"
    release_lock(t)
    try:  # 只删 .part / staging，绝不删用户目录里的正式文件
        if t["direction"] == "to_pc":
            for f in t["files"]:
                if f.get("part"):
                    p = Path(f["part"])
                    if p.exists():
                        p.unlink()
        elif t["direction"] == "to_phone":
            if t.get("staging_dir") and Path(t["staging_dir"]).exists():
                shutil.rmtree(t["staging_dir"])
            if t.get("zip_path") and Path(t["zip_path"]).exists():
                Path(t["zip_path"]).unlink()
    except OSError:
        pass
    for dev in (t["from"], t["to"]):
        await send_to(dev, {"type": "transfer_state", "tid": tid, "state": "cancelled"})
    return {"ok": True}

# ------------------------- 分块上传 -------------------------
@app.post("/api/upload/{tid}")
async def upload_chunk(tid: str, request: Request, index: int = 0, offset: int = 0):
    t = get_transfer(tid)
    if t["state"] not in ("accepted", "uploading"):
        raise HTTPException(409, "传输尚未被接受")
    files = t["files"]
    if index < 0 or index >= len(files):
        raise HTTPException(400, "文件序号不合法")
    f = files[index]
    if f["done"] or offset != f["received"]:
        return JSONResponse(status_code=409, content={"received": f["received"], "index": index})

    body = await request.body()
    if not body:
        raise HTTPException(400, "空数据块")
    dest = Path(f["part"]) if t["direction"] == "to_pc" else Path(f["staging"])
    try:
        with open(dest, "r+b" if dest.exists() else "wb") as fh:
            fh.seek(offset)
            fh.write(body)
    except OSError as e:
        raise HTTPException(500, f"写入失败：{e}")

    f["received"] = offset + len(body)
    t["state"] = "uploading"
    if f["received"] >= f["size"]:
        f["received"] = f["size"]
        f["done"] = True
        if t["direction"] == "to_pc":
            try:
                os.replace(dest, f["save_path"])  # .part → 正式文件
            except OSError as e:
                raise HTTPException(500, f"重命名失败：{e}")

    all_done = t_all_done(t)
    total_received = t_total_received(t)
    if all_done:
        if t["direction"] == "to_pc":
            single = len(files) == 1
            t["open_path"] = files[0]["save_path"] if single else t["save_dir"]
            open_in_explorer(t["open_path"], select=single)
            t["state"] = "done"
        else:
            if len(files) > 1:
                t["state"] = "packing"
                pack = {"type": "transfer_state", "tid": tid, "state": "packing"}
                await send_to(t["from"], pack)
                await send_to(t["to"], pack)
                try:
                    await asyncio.to_thread(build_zip, t)
                except Exception as e:
                    t["state"] = "cancelled"
                    release_lock(t)
                    raise HTTPException(500, f"打包失败：{e}")
            t["state"] = "staged"
        release_lock(t)

    msg = {"type": "progress", "tid": tid, "received": total_received, "size": t["total"],
           "done": all_done, "fileIndex": index, "fileCount": len(files), "fileName": f["name"]}
    await send_to(t["from"], msg)
    await send_to(t["to"], msg)
    if all_done:
        final_msg = {"type": "transfer_state", "tid": tid, "state": t["state"],
                     "save_path": t.get("open_path"), "count": len(files),
                     "zip_name": t.get("zip_name")}
        await send_to(t["from"], final_msg)
        await send_to(t["to"], final_msg)
    return {"received": f["received"], "totalReceived": total_received,
            "done": f["done"], "allDone": all_done}

@app.get("/api/offer/{tid}")
async def offer_state(tid: str):
    t = transfers.get(tid)
    if not t:
        raise HTTPException(404, "传输不存在")
    return {"id": tid, "state": t["state"], "received": t_total_received(t), "size": t["total"],
            "count": len(t["files"]), "direction": t["direction"],
            "files": [{"name": f["name"], "relpath": f["relpath"], "size": f["size"],
                       "received": f["received"], "done": f["done"]} for f in t["files"]],
            "save_path": t.get("open_path")}

# ------------------------- PC→手机：下载 -------------------------
@app.get("/api/download/{tid}")
async def download(tid: str):
    t = transfers.get(tid)
    if not t or t["direction"] != "to_phone":
        raise HTTPException(404, "传输不存在")
    if t["state"] not in ("staged", "done"):
        raise HTTPException(409, "文件尚未就绪")
    if len(t["files"]) == 1:
        f = t["files"][0]
        return FileResponse(f["staging"], filename=f["name"], media_type=f["mime"])
    return FileResponse(t["zip_path"], filename=t["zip_name"], media_type="application/zip")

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
