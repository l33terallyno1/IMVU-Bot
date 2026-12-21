from __future__ import annotations

import asyncio
import base64
import hashlib
import json
import queue
import re
import socket
import sys
import threading
import uuid
import webbrowser
from collections import deque
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import parse_qs, unquote, urlparse

try:
    import requests
    from requests.adapters import HTTPAdapter
except Exception as e:
    sys.exit(f"Установите requests: pip install requests websockets ({e})")

try:
    import websockets
except Exception as e:
    sys.exit(f"Установите websockets: pip install requests websockets ({e})")

APP_DIR = Path(__file__).resolve().parent
CONFIG_PATH = APP_DIR / "config.json"
OUTFITS_PATH = APP_DIR / "outfits.json"
CACHE_3D_DIR = APP_DIR / "cache_3d"
ENGINE_CACHE_DIR = CACHE_3D_DIR / "engine"
ASSET_CACHE_DIR = CACHE_3D_DIR / "assets"

# Реальный assetURL для базового Male avatar (PID: 191) из GET https://api.imvu.com/look/191
NAKED_ASSET_URL = "https://asset-server-akm.imvu.com/asset/avatar/cb87/K5DVmFYhbWifS5p6HDJXeA%3D%3D"

IMQ_ENDPOINT = "wss://wss-imq.imvu.com/streaming/imvu_pre"
POLARIS_URL = "https://api.imvu.com/bootstrap/polaris"
DEFAULT_UA = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/142.0.0.0 Safari/537.36"
)
DEFAULT_PORT = 8080

NORTHSTAR_FILES = {
    "Northstar.load.js": {
        "url": "https://webasset-akm.imvu.com/asset/ea390c90cff76681/build/northstar/js/Northstar.load.js",
        "mime": "application/javascript; charset=utf-8",
        "aliases": [],
    },
    "Northstar.min.js": {
        "url": "https://webasset-akm.imvu.com/asset/22d252161437cacd/build/northstar/js/Northstar.min.js",
        "mime": "application/javascript; charset=utf-8",
        "aliases": ["Northstar.min_2.js"],
    },
    "northstar_api.min.js": {
        "url": "https://webasset-akm.imvu.com/asset/9174b1e5cc2a5f5a/build/northstar/js/northstar_api.min.js",
        "mime": "application/javascript; charset=utf-8",
        "aliases": [],
    },
    "northstar_api.wasm": {
        "url": "https://webasset-akm.imvu.com/asset/053be9e4e27e690c/build/northstar/js/northstar_api.wasm",
        "mime": "application/wasm",
        "aliases": [],
    },
}


def get_local_ip() -> str:
    try:
        s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        s.connect(("8.8.8.8", 80))
        ip = s.getsockname()[0]
        s.close()
        if ip and not ip.startswith("127."):
            return ip
    except Exception:
        pass
    return "127.0.0.1"


def _safe_float(v, default: float = 0.0) -> float:
    try:
        return float(v)
    except Exception:
        return default


def _safe_int(v, default: int = 0) -> int:
    try:
        return int(v)
    except Exception:
        return default


def parse_room_id(text: str) -> str | None:
    text = (text or "").strip().replace(" ", "")
    m = re.search(r"room-(\d+-\d+)", text)
    if m:
        return m.group(1)
    if re.match(r"^\d+-\d+$", text):
        return text
    return None


def parse_product_ids(text: str) -> list[str]:
    pids: list[str] = []
    for token in re.split(r"[\s,;]+", (text or "").strip()):
        if not token:
            continue
        m = (
            re.search(r"products_id=(\d+)", token)
            or re.search(r"product[-/](\d+)", token)
            or re.match(r"^(\d+)$", token)
        )
        if m and m.group(1) not in pids:
            pids.append(m.group(1))
    return pids


def extract_look_pids(resp_json: dict) -> list[str]:
    """Извлекает список PID из плоского ответа /look/<pids> и из denormalized (/avatar/, /look_model/)."""
    pids: list[str] = []
    if not isinstance(resp_json, dict):
        return pids

    def _add(val):
        if isinstance(val, dict):
            pid = val.get("product_id")
            if pid is not None and str(pid).isdigit():
                s = str(pid)
                if s not in pids:
                    pids.append(s)
                return
            val = val.get("id", "")
        s = str(val).strip()
        m = re.search(r"product-(\d+)", s) or re.match(r"^(\d+)$", s)
        if m and m.group(1) not in pids:
            pids.append(m.group(1))

    # 1. Плоский ответ от GET https://api.imvu.com/look/<pids>
    if isinstance(resp_json.get("products"), list):
        for el in resp_json["products"]:
            _add(el)

    # 2. Denormalized-ответ от /avatar/ и /look_model/
    denorm = resp_json.get("denormalized") or {}
    if isinstance(denorm, dict):
        for v in denorm.values():
            if not isinstance(v, dict):
                continue
            d = v.get("data") or {}
            if not isinstance(d, dict):
                continue
            for key in ("products", "items", "product_ids"):
                if isinstance(d.get(key), list):
                    for el in d[key]:
                        _add(el)
            if not pids and isinstance(d.get("look_url"), str) and "/look/" in d["look_url"]:
                raw_part = unquote(d["look_url"].split("/look/", 1)[1].split("?")[0])
                for p in parse_product_ids(raw_part):
                    if p not in pids:
                        pids.append(p)
    return pids


def load_config() -> dict | None:
    if not CONFIG_PATH.exists():
        return None
    try:
        return json.loads(CONFIG_PATH.read_text(encoding="utf-8"))
    except Exception:
        return None


def save_config(cfg: dict):
    CONFIG_PATH.write_text(json.dumps(cfg, indent=2, ensure_ascii=False), encoding="utf-8")


def load_local_outfits() -> list[dict]:
    if not OUTFITS_PATH.exists():
        return []
    try:
        data = json.loads(OUTFITS_PATH.read_text(encoding="utf-8"))
        return data if isinstance(data, list) else []
    except Exception:
        return []


def save_local_outfits(items: list[dict]):
    OUTFITS_PATH.write_text(json.dumps(items, indent=2, ensure_ascii=False), encoding="utf-8")


def build_api_headers(config: dict | None, extra: dict | None = None) -> dict:
    cfg = config or {}
    h = {
        "Cookie": cfg.get("cookies", f"osCsid={cfg.get('osCsid', '')}"),
        "X-Imvu-Application": "next_desktop/1",
        "X-Imvu-Sauce": cfg.get("sauce", ""),
        "User-Agent": cfg.get("user_agent", DEFAULT_UA),
    }
    if extra:
        h.update(extra)
    return h


def sync_login(username: str, password: str, twofa: str | None = None):
    url = "https://api.imvu.com/login"
    headers = {
        "Content-Type": "application/json; charset=UTF-8",
        "X-Imvu-Application": "welcome/1",
        "Accept": "application/json; charset=utf-8",
        "Origin": "https://secure.imvu.com",
        "Referer": "https://secure.imvu.com/",
        "User-Agent": DEFAULT_UA,
    }
    payload = {"username": username, "password": password, "gdpr_cookie_acceptance": False}
    if twofa:
        payload["2fa_code"] = twofa
        payload["remember_device"] = True

    try:
        session = requests.Session()
        res = session.post(url, headers=headers, json=payload, timeout=10)
        data = res.json()
        if res.status_code == 202 and data.get("error") == "LOGIN-017" and not twofa:
            email = data.get("details", {}).get("email_address", "почту")
            return ("need2fa", f"Код 2FA отправлен на {email}", None)
        if res.status_code in (200, 201):
            denorm_key = next(iter(data["denormalized"]))
            sdata = data["denormalized"][denorm_key]["data"]
            sauce = sdata.get("sauce")
            user_url = sdata.get("user", {}).get("id", "")
            user_id = user_url.split("cid/")[-1] if "cid/" in user_url else None
            oscsid = session.cookies.get("osCsid")
            if sauce and user_id and oscsid:
                cookies = "; ".join(f"{k}={v}" for k, v in session.cookies.items())
                cfg = {
                    "user_id": user_id,
                    "sauce": sauce,
                    "osCsid": oscsid,
                    "cookies": cookies,
                    "imq_endpoint": IMQ_ENDPOINT,
                    "user_agent": DEFAULT_UA,
                }
                return ("ok", f"Вход выполнен (ID: {user_id})", cfg)
            return ("fail", "Не удалось извлечь данные сессии.", None)
        return ("fail", f"HTTP {res.status_code}: {data.get('message', res.text[:120])}", None)
    except Exception as e:
        return ("fail", f"Ошибка авторизации: {e}", None)


class AppState:
    def __init__(self):
        self._lock = threading.Lock()
        self.connected = False
        self.room_id = ""
        self.last_room = ""
        self.user_id = ""
        self.auth_status = ""
        self.chat_history: deque[dict] = deque(maxlen=300)
        self.participants: dict[str, dict] = {}
        self._clients: set[queue.Queue] = set()

        cfg = load_config()
        if cfg:
            self.user_id = str(cfg.get("user_id", ""))
            self.auth_status = f"Авторизован (ID: {self.user_id})"
        else:
            self.auth_status = "Не авторизован"

    def _broadcast(self, event: str, payload: dict):
        with self._lock:
            clients = list(self._clients)
        for q in clients:
            try:
                q.put_nowait((event, payload))
            except queue.Full:
                try:
                    q.get_nowait()
                    q.put_nowait((event, payload))
                except Exception:
                    pass

    def subscribe(self) -> queue.Queue:
        q: queue.Queue = queue.Queue(maxsize=200)
        with self._lock:
            self._clients.add(q)
        return q

    def unsubscribe(self, q: queue.Queue):
        with self._lock:
            self._clients.discard(q)

    def add_chat(self, kind: str, text: str):
        item = {"ts": datetime.now().strftime("%H:%M"), "kind": kind, "text": text}
        with self._lock:
            self.chat_history.append(item)
        self._broadcast("chat", item)

    def set_auth(self, kind: str, message: str, user_id: str | None = None):
        with self._lock:
            self.auth_status = message
            if user_id is not None:
                self.user_id = user_id
            uid = self.user_id
        self._broadcast("auth", {"kind": kind, "message": message, "user_id": uid})

    def set_state(self, connected: bool, room_id: str):
        with self._lock:
            self.connected = connected
            self.room_id = room_id
            if room_id:
                self.last_room = room_id
        self._broadcast("state", {"connected": connected, "room_id": room_id})

    def part_clear(self):
        with self._lock:
            self.participants.clear()
        self._broadcast("part_clear", {})

    def part_upsert(self, rec: dict):
        with self._lock:
            self.participants[rec["uid"]] = rec
        self._broadcast("part_upsert", rec)

    def part_remove(self, uid: str):
        with self._lock:
            self.participants.pop(uid, None)
        self._broadcast("part_remove", {"uid": uid})

    def part_seat(self, uid: str, seat_furni_id: str, seat_number: int):
        with self._lock:
            if uid in self.participants:
                self.participants[uid]["seat_furni_id"] = str(seat_furni_id)
                self.participants[uid]["seat_number"] = int(seat_number)
        self._broadcast("part_seat", {
            "uid": uid,
            "seat_furni_id": str(seat_furni_id),
            "seat_number": int(seat_number),
        })

    def part_trigger(self, uid: str, trigger: str):
        self._broadcast("part_trigger", {"uid": uid, "trigger": trigger})

    def snapshot(self) -> dict:
        with self._lock:
            return {
                "connected": self.connected,
                "room_id": self.room_id,
                "last_room": self.last_room,
                "user_id": self.user_id,
                "auth_status": self.auth_status,
                "chat_history": list(self.chat_history),
                "participants": dict(self.participants),
                "local_outfits": load_local_outfits(),
            }


class ImvuClient:
    def __init__(self, state: AppState):
        self.state = state
        self.loop = asyncio.new_event_loop()
        self.thread = threading.Thread(target=self.loop.run_forever, daemon=True)
        self.thread.start()
        self.ws = None
        self.op_id = 0
        self.is_connected = False
        self.is_running = False
        self.config: dict | None = load_config()
        self.target_chat_id: str | None = None
        self.target_imq_queue: str | None = None
        self.user_cache: dict[str, dict] = {}
        self._prod_meta_cache: dict[str, dict] = {}
        self._run_task: asyncio.Future | None = None
        self._init_outfit_task: asyncio.Task | None = None

        # Состояние для Classic-протокола и двухфазного входа (191 -> текущий аутфит)
        self.my_outfit_pids: list[str] = []
        self.my_outfit_asset_url: str = ""
        self.my_original_pids: list[str] = []
        self.my_seat_number: int = 1
        self.my_seat_furni_id: str = "0"
        self._naked_asset_url: str = NAKED_ASSET_URL
        self._keepalive_tick: int = 0

    def _schedule(self, coro):
        return asyncio.run_coroutine_threadsafe(coro, self.loop)

    def _next_op(self) -> int:
        self.op_id += 1
        return self.op_id

    def headers(self, extra: dict | None = None) -> dict:
        return build_api_headers(self.config, extra)

    def enter_room(self, raw_room: str):
        room_id = parse_room_id(raw_room)
        if not room_id:
            self.state.add_chat("error", "Неверный ID комнаты (пример: 211802880-163).")
            return
        if self.is_running:
            self.leave_room()
        self.config = load_config()
        if not self.config:
            self.state.add_chat("error", "Сначала авторизуйтесь в меню ☰ → ⚙ Вход.")
            return
        self.my_seat_number = 1
        self.my_seat_furni_id = "0"
        self._keepalive_tick = 0
        self.is_running = True
        self.state.add_chat("system", f"Вхожу в комнату {room_id}…")
        self._run_task = self._schedule(self._run_room(room_id))

    def leave_room(self):
        if not self.is_running:
            return
        self.is_running = False
        try:
            self._schedule(self._leave_async()).result(timeout=3)
        except Exception:
            pass
        self.is_connected = False
        self.target_chat_id = None
        self.target_imq_queue = None
        self.state.part_clear()
        self.state.set_state(False, "")
        self.state.add_chat("system", "Вы вышли из комнаты.")

    def send_chat(self, text: str):
        text = (text or "").strip()
        if not text:
            return
        if not self.is_connected or not self.target_imq_queue:
            self.state.add_chat("error", "Вы не в комнате.")
            return
        self._schedule(self._send_chat_async(text))

    def send_trigger(self, trig: str):
        trig = (trig or "").strip()
        if not trig or not self.is_connected or not self.target_imq_queue:
            return
        self._schedule(self._send_system_msg(f"*imvu:trigger {trig}"))

    def broadcast_outfit(self, pids: list[str]):
        """Анонсирует смену вещей в чат комнаты для Classic-клиентов (*putOnOutfit + *use)."""
        clean = [str(p).strip() for p in (pids or []) if str(p).strip().isdigit()]
        if not clean:
            return
        self.my_outfit_pids = clean
        if not self.is_connected or not self.target_imq_queue:
            return

        async def _send():
            pids_str = " ".join(clean)
            await self._send_system_msg(f"*putOnOutfit {pids_str}")
            await self._send_system_msg(f"*use {pids_str}")

        self._schedule(_send())

    def change_seat_async(self, seat_furni_id: str, seat_number: int):
        threading.Thread(
            target=self._change_seat_sync,
            args=(seat_furni_id, seat_number),
            daemon=True,
        ).start()

    def _change_seat_sync(self, seat_furni_id: str, seat_number: int):
        if not self.config or not self.target_chat_id:
            return
        hdrs = self.headers({
            "Content-Type": "application/json; charset=UTF-8",
            "Accept": "application/json; charset=utf-8",
            "Origin": "https://www.imvu.com",
            "Referer": f"https://www.imvu.com/next/chat/room-{self.target_chat_id}/",
        })
        url = (
            f"https://api.imvu.com/chat/chat-{self.target_chat_id}"
            f"/participants/user-{self.config['user_id']}"
        )
        fid_val: int | str = int(seat_furni_id) if str(seat_furni_id).isdigit() else str(seat_furni_id)
        try:
            res = requests.post(
                url, headers=hdrs,
                json={"seat_furni_id": fid_val, "seat_number": int(seat_number)},
                timeout=10,
            )
            if res.status_code in (200, 201):
                uid = str(self.config["user_id"])
                self.my_seat_furni_id = str(seat_furni_id)
                self.my_seat_number = int(seat_number)
                if uid in self.user_cache:
                    self.user_cache[uid]["seat_furni_id"] = str(seat_furni_id)
                    self.user_cache[uid]["seat_number"] = int(seat_number)
                self.state.part_seat(uid, str(seat_furni_id), int(seat_number))
                if self.is_connected and self.target_imq_queue:
                    self._schedule(self._send_system_msg(
                        f"*msg SeatAssignment 3 {uid} {int(seat_number)} {seat_furni_id}"
                    ))
        except Exception as e:
            self.state.add_chat("error", f"Ошибка смены места: {e}")

    def _fetch_avatar_record_sync(self, uid: str) -> dict:
        """Возвращает полный список PID и asset_url пользователя через /avatar/avatar-{uid}."""
        out = {"pids": [], "asset_url": "", "legacy_message": "", "gender": ""}
        self.config = self.config or load_config()
        if not self.config or not str(uid).isdigit():
            return out
        hdrs = self.headers({"Accept": "application/json; charset=utf-8", "Origin": "https://www.imvu.com"})

        av_url = f"https://api.imvu.com/avatar/avatar-{uid}"
        try:
            r = requests.get(av_url, headers=hdrs, timeout=10)
            if r.status_code == 200:
                j = r.json()
                denorm = j.get("denormalized") or {}
                node = denorm.get(av_url) or denorm.get(j.get("id") or "") or next(iter(denorm.values()), {})
                d = (node or {}).get("data") or {}
                out["pids"] = extract_look_pids(j)
                out["asset_url"] = d.get("asset_url") or ""
                out["legacy_message"] = d.get("legacy_message") or ""
                out["gender"] = (d.get("gender") or "").lower()
                if out["pids"]:
                    return out
        except Exception as e:
            print(f"[_fetch_avatar_record_sync] {av_url} error: {e}")

        lm_url = f"https://api.imvu.com/look_model/look_model-avatar-{uid}"
        try:
            r = requests.get(lm_url, headers=hdrs, timeout=10)
            if r.status_code == 200:
                j = r.json()
                out["pids"] = extract_look_pids(j)
                for v in (j.get("denormalized") or {}).values():
                    if isinstance(v, dict) and v.get("data", {}).get("asset_url"):
                        out["asset_url"] = v["data"]["asset_url"]
                        break
        except Exception as e:
            print(f"[_fetch_avatar_record_sync] {lm_url} error: {e}")
        return out

    def _fetch_naked_asset_url_sync(self) -> str:
        """Получает актуальный assetURL для базового Male avatar (PID: 191)."""
        self.config = self.config or load_config()
        if not self.config:
            return NAKED_ASSET_URL
        hdrs = self.headers({"Accept": "application/json; charset=utf-8", "Origin": "https://www.imvu.com"})
        try:
            r = requests.get("https://api.imvu.com/look/191", headers=hdrs, timeout=10)
            if r.status_code == 200:
                url = r.json().get("assetURL") or ""
                if url:
                    return url
        except Exception:
            pass
        return NAKED_ASSET_URL

    def _fetch_user_sync(self, uid: str) -> dict:
        base = {
            "uid": uid, "uname": f"ID:{uid}", "dname": "",
            "img_url": "", "asset_url": "", "seat_furni_id": "0", "seat_number": 1,
        }
        if not self.config:
            return base
        hdrs = self.headers({"Accept": "application/json; charset=utf-8"})
        if self.target_chat_id:
            p_url = f"https://api.imvu.com/chat/chat-{self.target_chat_id}/participants/user-{uid}"
            try:
                r = requests.get(p_url, headers=hdrs, timeout=8)
                if r.status_code == 200:
                    denorm = r.json().get("denormalized", {})
                    if p_url in denorm:
                        pd = denorm[p_url].get("data", {})
                        u_url = denorm[p_url].get("relations", {}).get("ref", "")
                        ud = denorm.get(u_url, {}).get("data", {})
                        base["uname"] = ud.get("username", base["uname"])
                        base["dname"] = ud.get("display_name", "") or ""
                        base["img_url"] = pd.get("look_image") or ud.get("avatar_image") or ""
                        base["asset_url"] = pd.get("asset_url", "") or ""
                        base["seat_furni_id"] = str(pd.get("seat_furni_id", 0))
                        base["seat_number"] = _safe_int(pd.get("seat_number", 1), 1)
                        return base
            except Exception:
                pass
        return base

    def _fetch_participants_sync(self) -> list[dict]:
        if not self.config or not self.target_chat_id:
            return []
        url = f"https://api.imvu.com/chat/chat-{self.target_chat_id}/participants"
        try:
            r = requests.get(url, headers=self.headers({"Accept": "application/json; charset=utf-8"}), timeout=10)
            if r.status_code != 200:
                return []
            denorm = r.json().get("denormalized", {})
            items = denorm.get(url, {}).get("data", {}).get("items", [])
            out = []
            for p_url in items:
                p_node = denorm.get(p_url, {})
                pd = p_node.get("data", {})
                u_url = p_node.get("relations", {}).get("ref", "")
                ud = denorm.get(u_url, {}).get("data", {})
                m = re.search(r"user-(\d+)", u_url)
                if not m:
                    continue
                uid = m.group(1)
                rec = {
                    "uid": uid,
                    "uname": ud.get("username", f"ID:{uid}"),
                    "dname": ud.get("display_name", "") or "",
                    "img_url": pd.get("look_image") or ud.get("avatar_image") or "",
                    "asset_url": pd.get("asset_url", "") or "",
                    "seat_furni_id": str(pd.get("seat_furni_id", 0)),
                    "seat_number": _safe_int(pd.get("seat_number", 1), 1),
                }
                self.user_cache[uid] = rec
                out.append(rec)
            return out
        except Exception:
            return []

    def fetch_scene3d_sync(self) -> dict:
        if not self.config or not self.target_chat_id:
            return {"ok": False, "error": "Сначала войдите в комнату."}
        room_id = str(self.target_chat_id)
        hdrs = self.headers({
            "Accept": "application/json; charset=utf-8",
            "Origin": "https://www.imvu.com",
            "Referer": f"https://www.imvu.com/next/chat/room-{room_id}/",
        })
        room_name = f"Комната {room_id}"
        avatar_lights = True
        scene_url = f"https://api.imvu.com/scene/scene-{room_id}"
        try:
            r_url = f"https://api.imvu.com/room/room-{room_id}"
            rr = requests.get(r_url, headers=hdrs, timeout=10)
            if rr.status_code == 200:
                rn = rr.json().get("denormalized", {}).get(r_url, {})
                rd = rn.get("data", {})
                room_name = rd.get("name") or room_name
                if isinstance(rd.get("avatar_lights"), bool):
                    avatar_lights = rd["avatar_lights"]
                scene_url = rn.get("relations", {}).get("scene") or scene_url
        except Exception:
            pass

        try:
            rs = requests.get(scene_url, headers=hdrs, timeout=10)
            if rs.status_code != 200:
                return {"ok": False, "error": f"Сцена: HTTP {rs.status_code}"}
            sn = rs.json().get("denormalized", {}).get(scene_url, {})
            room_asset_url = sn.get("data", {}).get("room_asset_url", "")
            if not room_asset_url:
                return {"ok": False, "error": "Нет room_asset_url."}
            furni_url = sn.get("relations", {}).get("furniture") or f"{scene_url}/furniture"
        except Exception as e:
            return {"ok": False, "error": str(e)}

        furniture_specs = []
        seen: set[str] = set()
        next_url = furni_url
        pages = 0
        while next_url and pages < 20:
            pages += 1
            try:
                rf = requests.get(next_url, headers=hdrs, timeout=12)
                if rf.status_code != 200:
                    break
                fj = rf.json()
                denorm = fj.get("denormalized", {})
                col = denorm.get(fj.get("id") or next_url)
                if not col:
                    col = next((v for v in denorm.values() if isinstance(v, dict) and "items" in v.get("data", {})), None)
                if not col:
                    break
                for edge_url in col.get("data", {}).get("items", []):
                    ref = denorm.get(edge_url, {}).get("relations", {}).get("ref", "")
                    fd = denorm.get(ref, {}).get("data", {})
                    if not fd.get("asset_url") or fd.get("instance_id") is None:
                        continue
                    fid = str(fd["instance_id"])
                    if fid in seen:
                        continue
                    seen.add(fid)
                    furniture_specs.append({
                        "instanceId": fid,
                        "assetUrl": str(fd["asset_url"]),
                        "attachmentNodeName": str(fd.get("node", "")),
                        "x": _safe_float(fd.get("x", 0.0)),
                        "y": _safe_float(fd.get("y", 0.0)),
                        "z": _safe_float(fd.get("z", 0.0)),
                        "yaw": _safe_float(fd.get("yaw", 0.0)),
                        "pitch": _safe_float(fd.get("pitch", 0.0)),
                        "roll": _safe_float(fd.get("roll", 0.0)),
                        "scale": _safe_float(fd.get("scale", 1.0), 1.0),
                        "lock": False,
                        "syncPropActions": bool(fd.get("sync_prop_actions", False)),
                        "syncSeatStances": bool(fd.get("sync_seat_stances", False)),
                        "isPoseProduct": bool(fd.get("is_pose_product", False)),
                    })
                rels = col.get("relations")
                next_url = rels.get("next") if isinstance(rels, dict) else None
            except Exception:
                break

        parts = self._fetch_participants_sync()
        return {
            "ok": True,
            "room_id": room_id,
            "room_name": room_name,
            "my_uid": str(self.config.get("user_id", "")),
            "avatar_lights": avatar_lights,
            "polaris_url": POLARIS_URL,
            "naked_asset_url": self._naked_asset_url or NAKED_ASSET_URL,
            "current_outfit": {
                "pids": list(self.my_outfit_pids),
                "original_pids": list(self.my_original_pids),
                "asset_url": self.my_outfit_asset_url,
            },
            "scene_spec": {
                "roomAssetUrl": room_asset_url,
                "furnitureSpecs": furniture_specs,
                "participantSpecs": [],
                "sceneCameraSpec": {
                    "cameraSpecEnabled": False,
                    "povX": 0.0, "povY": 0.0, "povZ": 0.0,
                    "targetX": 0.0, "targetY": 0.0, "targetZ": 0.0,
                },
            },
            "participants": parts,
        }

    def fetch_imvu_outfits_sync(self) -> dict:
        self.config = self.config or load_config()
        if not self.config:
            return {"ok": False, "error": "Нет авторизации."}
        uid = str(self.config.get("user_id", ""))
        hdrs = self.headers({"Accept": "application/json; charset=utf-8", "Origin": "https://www.imvu.com"})
        next_url = f"https://api.imvu.com/user/user-{uid}/outfits?limit=50"
        outfits = []
        pages = 0
        while next_url and pages < 4:
            pages += 1
            try:
                r = requests.get(next_url, headers=hdrs, timeout=12)
                if r.status_code != 200:
                    return {"ok": False, "error": f"HTTP {r.status_code}"}
                j = r.json()
                denorm = j.get("denormalized", {})
                col = denorm.get(j.get("id") or next_url)
                if not col:
                    col = next((v for v in denorm.values() if isinstance(v, dict) and "items" in v.get("data", {})), None)
                if not col:
                    break
                for item_url in col.get("data", {}).get("items", []):
                    node = denorm.get(item_url, {})
                    ref = node.get("relations", {}).get("ref")
                    if ref and ref in denorm:
                        node = denorm[ref]
                    d = node.get("data", {})
                    if not d:
                        continue
                    look_url = d.get("look_url") or ""
                    pids = []
                    if look_url and "/look/" in look_url:
                        raw_part = unquote(look_url.split("/look/", 1)[1].split("?")[0])
                        pids = parse_product_ids(raw_part)
                    outfits.append({
                        "id": item_url,
                        "name": d.get("outfit_name") or "Без названия",
                        "image": d.get("outfit_image") or "",
                        "asset_url": d.get("asset_url") or "",
                        "look_url": look_url,
                        "pids": pids,
                    })
                rels = col.get("relations")
                next_url = rels.get("next") if isinstance(rels, dict) else None
            except Exception as e:
                return {"ok": False, "error": str(e)}
        return {"ok": True, "outfits": outfits}

    def fetch_inventory_sync(self, start_index: int = 0, limit: int = 50, next_url: str = "") -> dict:
        self.config = self.config or load_config()
        if not self.config:
            return {"ok": False, "error": "Нет авторизации."}
        uid = str(self.config.get("user_id", ""))
        hdrs = self.headers({"Accept": "application/json; charset=utf-8", "Origin": "https://www.imvu.com"})

        if next_url and next_url.startswith(f"https://api.imvu.com/user/user-{uid}/inventory"):
            url = next_url
        else:
            limit = max(1, min(int(limit or 50), 100))
            start_index = max(0, int(start_index or 0))
            url = f"https://api.imvu.com/user/user-{uid}/inventory?start_index={start_index}&limit={limit}"

        try:
            r = requests.get(url, headers=hdrs, timeout=15)
            if r.status_code != 200:
                return {"ok": False, "error": f"HTTP {r.status_code}"}
            j = r.json()
            denorm = j.get("denormalized") or {}
            col = denorm.get(j.get("id") or url)
            if not col:
                col = next(
                    (v for v in denorm.values() if isinstance(v, dict) and isinstance((v.get("data") or {}).get("items"), list)),
                    None,
                )
            if not col:
                return {"ok": True, "items": [], "next_url": ""}

            items = []
            for edge_url in (col.get("data") or {}).get("items") or []:
                ref = (denorm.get(edge_url) or {}).get("relations", {}).get("ref", "")
                pd = (denorm.get(ref) or {}).get("data") or {}
                pid = str(pd.get("product_id") or "").strip()
                if not pid:
                    continue

                asset_url = pd.get("asset_url") or ""
                is_tags = pd.get("is") or []
                if isinstance(is_tags, str):
                    is_tags = [is_tags]
                cat_path = pd.get("category_path") or []
                cat_id = (
                    _safe_int(cat_path[-1].get("id", 0), 0)
                    if (isinstance(cat_path, list) and cat_path and isinstance(cat_path[-1], dict))
                    else 0
                )

                kind = "avatar"
                if any(t in ("furniture_room", "locked_room", "room") for t in is_tags) or "/asset/room/" in asset_url:
                    kind = "room"
                elif any("furniture" in str(t) for t in is_tags) or "/asset/furniture/" in asset_url:
                    kind = "furniture"

                name = pd.get("product_name") or f"#{pid}"
                image = pd.get("product_image") or ""
                self._prod_meta_cache[pid] = {"pid": pid, "name": name, "image": image}

                items.append({
                    "pid": pid,
                    "name": name,
                    "image": image,
                    "kind": kind,
                    "gender": (pd.get("gender") or "").lower(),
                    "categories": pd.get("categories") or [],
                    "asset_url": asset_url,
                    "category_id": cat_id,
                })

            rels = col.get("relations")
            next_page = rels.get("next") if isinstance(rels, dict) else ""
            return {"ok": True, "items": items, "next_url": next_page or ""}
        except Exception as e:
            return {"ok": False, "error": str(e)}

    def try_on_sync(self, add_pids: list[str], gender: str = "auto",
                    target_uid: str = "", replace: bool = False,
                    look_url: str = "", remove_pids: list[str] | None = None) -> dict:
        self.config = self.config or load_config()
        if not self.config:
            return {"ok": False, "error": "Нет авторизации."}
        uid = str(target_uid or self.config.get("user_id", "")).strip()
        hdrs = self.headers({"Accept": "application/json; charset=utf-8", "Origin": "https://www.imvu.com"})

        # 1. Прямая сборка точного состава через GET /look/<pids> (плоский JSON с assetURL)
        if replace and (look_url or add_pids):
            clean_url = (
                look_url if (look_url and "api.imvu.com/look/" in look_url)
                else f"https://api.imvu.com/look/{','.join(add_pids)}"
            )
            try:
                r = requests.get(clean_url, headers=hdrs, timeout=12)
                if r.status_code == 200:
                    j = r.json()
                    asset_url = j.get("assetURL") or ""
                    if not asset_url:
                        for v in (j.get("denormalized") or {}).values():
                            if isinstance(v, dict) and v.get("data", {}).get("asset_url"):
                                asset_url = v["data"]["asset_url"]
                                break
                    if asset_url:
                        pids = extract_look_pids(j) or list(add_pids)
                        return {"ok": True, "asset_url": asset_url, "pids": pids}
                else:
                    print(f"[try_on /look/] HTTP {r.status_code} | {r.url} | {r.text[:200]}")
            except Exception as e:
                print(f"[try_on /look/] error: {e}")

        # 2. Фолбэк через look_model (add/remove относительно базы)
        params: dict[str, str] = {}
        if add_pids:
            params["add"] = ",".join(add_pids)
        if remove_pids:
            params["remove"] = ",".join(remove_pids)

        g = (gender or "auto").lower()
        urls = []
        if g == "female":
            urls.append("https://api.imvu.com/look_model/look_model-avatar-ftux_female")
        elif g == "male":
            urls.append("https://api.imvu.com/look_model/look_model-avatar-ftux_male")
        else:
            if self.target_chat_id and uid.isdigit():
                urls.append(f"https://api.imvu.com/look_model/look_model-chat-{self.target_chat_id}:participants:user-{uid}")
            if uid.isdigit():
                urls.append(f"https://api.imvu.com/look_model/look_model-avatar-{uid}")
            urls.append(f"https://api.imvu.com/look_model/look_model-avatar-{self.config['user_id']}")

        last_err = "Не удалось собрать образ."
        for base_url in urls:
            try:
                r = requests.get(base_url, params=params, headers=hdrs, timeout=12)
                if r.status_code != 200:
                    last_err = f"HTTP {r.status_code} | {r.url}"
                    print(f"[try_on look_model] {last_err} | {r.text[:200]}")
                    continue
                j = r.json()
                for v in (j.get("denormalized") or {}).values():
                    if isinstance(v, dict) and v.get("data", {}).get("asset_url"):
                        return {
                            "ok": True,
                            "asset_url": v["data"]["asset_url"],
                            "pids": extract_look_pids(j),
                        }
            except Exception as e:
                last_err = str(e)
        return {"ok": False, "error": last_err}

    def fetch_product_3d_sync(self, pid: str) -> dict:
        self.config = self.config or load_config()
        if not self.config:
            return {"ok": False, "error": "Нет авторизации."}
        pids = parse_product_ids(pid)
        if not pids:
            return {"ok": False, "error": "Некорректный ID."}
        pid = pids[0]
        hdrs = self.headers({"Accept": "application/json; charset=utf-8", "Origin": "https://www.imvu.com"})
        p_url = f"https://api.imvu.com/product/product-{pid}"
        try:
            r = requests.get(p_url, headers=hdrs, timeout=12)
            if r.status_code != 200:
                print(f"[product3d] HTTP {r.status_code} | {p_url} | {r.text[:160]}")
                return {"ok": False, "status": r.status_code, "error": f"Товар #{pid}: HTTP {r.status_code}"}
            j = r.json()
            denorm = j.get("denormalized", {})
            pd = (denorm.get(p_url) or denorm.get(j.get("id")) or {}).get("data", {})
            asset_url = pd.get("asset_url") or ""
            scene_url = pd.get("scene_url") or ""
            is_tags = pd.get("is") or []
            if isinstance(is_tags, str):
                is_tags = [is_tags]
            cat_path = pd.get("category_path") or []
            cat_id = _safe_int(cat_path[-1].get("id", 0), 0) if (isinstance(cat_path, list) and cat_path and isinstance(cat_path[-1], dict)) else 0

            kind = "avatar"
            if any(t in ("furniture_room", "locked_room", "room") for t in is_tags) or "/asset/room/" in asset_url:
                kind = "room"
            elif any("furniture" in str(t) for t in is_tags) or "/asset/furniture/" in asset_url:
                kind = "furniture"

            if kind == "room" and not asset_url and scene_url:
                rs = requests.get(scene_url, headers=hdrs, timeout=10)
                if rs.status_code == 200:
                    asset_url = rs.json().get("denormalized", {}).get(scene_url, {}).get("data", {}).get("room_asset_url", "") or asset_url

            return {
                "ok": True,
                "pid": pid,
                "name": pd.get("product_name") or f"#{pid}",
                "image": pd.get("product_image") or "",
                "kind": kind,
                "gender": (pd.get("gender") or "").lower(),
                "asset_url": asset_url,
                "category_id": cat_id,
            }
        except Exception as e:
            return {"ok": False, "error": str(e)}

    def _fetch_product_meta_cached(self, pid: str) -> dict:
        if pid in self._prod_meta_cache:
            return self._prod_meta_cache[pid]
        info = {"pid": pid, "name": f"#{pid}", "image": ""}
        if not self.config:
            return info
        hdrs = self.headers({"Accept": "application/json; charset=utf-8", "Origin": "https://www.imvu.com"})
        p_url = f"https://api.imvu.com/product/product-{pid}"
        try:
            r = requests.get(p_url, headers=hdrs, timeout=8)
            if r.status_code == 200:
                j = r.json()
                denorm = j.get("denormalized", {})
                pd = (denorm.get(p_url) or denorm.get(j.get("id")) or {}).get("data", {})
                if pd:
                    info["name"] = pd.get("product_name") or info["name"]
                    info["image"] = pd.get("product_image") or ""
                    self._prod_meta_cache[pid] = info
        except Exception:
            pass
        return info

    def fetch_avatar_info_sync(self, asset_url: str, proxy: AssetProxyCache,
                               uid: str = "", known_pids: list[str] | None = None) -> dict:
        if not asset_url:
            return {"ok": False, "error": "Нет asset_url."}
        target = asset_url
        if "type=application%2Fjson" not in target and "type=application/json" not in target:
            sep = "&" if "?" in target else "?"
            target = f"{target}{sep}filter=actions%3Dtrigger%7Cstance%7Censemble&type=application%2Fjson&ver=17"
        code, _, body = proxy.proxy_get(target, "application/json", {})
        if code != 200 or not body:
            return {"ok": False, "error": f"Не удалось загрузить манифест аватара (HTTP {code})."}
        try:
            raw_text = body.decode("utf-8", errors="replace")
            data = json.loads(raw_text)
        except Exception as e:
            return {"ok": False, "error": f"Ошибка парсинга аватара: {e}"}

        triggers: list[str] = []
        seen_t: set[str] = set()
        for obj in (data.get("objects") or []):
            for act in (obj.get("actions") or {}).values():
                if act.get("type") == "trigger":
                    desc = (act.get("description") or "").strip()
                    if desc and desc.lower() not in seen_t:
                        seen_t.add(desc.lower())
                        triggers.append(desc)

        pids: list[str] = []
        if known_pids:
            for p in known_pids:
                ps = str(p).strip()
                if ps.isdigit() and ps not in pids:
                    pids.append(ps)
        elif uid and str(uid).isdigit() and self.config:
            rec = self._fetch_avatar_record_sync(str(uid))
            for p in rec.get("pids") or []:
                if p not in pids:
                    pids.append(p)

        # Добираем PID, упомянутые в actions/effects манифеста (если вдруг их не было выше)
        for pid in re.findall(r"products?/product-(\d+)", raw_text):
            if pid not in pids:
                pids.append(pid)

        items = []
        if pids:
            with ThreadPoolExecutor(max_workers=8) as ex:
                items = list(ex.map(self._fetch_product_meta_cached, pids))

        return {"ok": True, "triggers": triggers, "items": items, "pids": pids}

    # --- Async IMQ ---

    async def _send_json(self, data: dict):
        if self.ws:
            try:
                await self.ws.send(json.dumps(data))
            except Exception:
                pass

    async def _send_system_msg(self, text: str):
        if not self.target_imq_queue or not self.config:
            return
        chat_id = self.target_imq_queue.split("/")[-1]
        payload = {"chatId": chat_id, "message": text, "to": 0, "userId": str(self.config["user_id"])}
        b64 = base64.b64encode(json.dumps(payload, separators=(",", ":")).encode("utf-8")).decode("utf-8")
        await self._send_json({
            "record": "msg_c2g_send_message",
            "queue": self.target_imq_queue,
            "mount": "messages",
            "message": b64,
            "op_id": self._next_op(),
        })

    async def _send_chat_async(self, text: str):
        await self._send_system_msg(text)
        self.state.add_chat("self", text)

    async def _leave_async(self):
        if self._init_outfit_task and not self._init_outfit_task.done():
            self._init_outfit_task.cancel()
        if self.target_imq_queue:
            await self._send_json({
                "record": "msg_c2g_unsubscribe",
                "queues": [self.target_imq_queue, f"inv:/chat/chat-{self.target_chat_id}"],
            })
            try:
                del_url = f"https://api.imvu.com/chat/chat-{self.target_chat_id}/participants/user-{self.config['user_id']}"
                await asyncio.to_thread(requests.delete, del_url, headers=self.headers(), timeout=5)
            except Exception:
                pass
        if self.ws:
            try:
                await self.ws.close()
            except Exception:
                pass
            self.ws = None

    def _join_room_rest(self, room_id: str) -> str | None:
        hdrs = self.headers({
            "Content-Type": "application/json; charset=UTF-8",
            "Accept": "application/json; charset=utf-8",
            "Origin": "https://www.imvu.com",
            "Referer": f"https://www.imvu.com/next/chat/room-{room_id}/",
        })
        uid = str((self.config or {}).get("user_id", ""))

        # Снимаем полный реальный текущий образ до входа в комнату
        av_rec = self._fetch_avatar_record_sync(uid)
        self.my_outfit_pids = list(av_rec.get("pids") or [])
        self.my_original_pids = list(self.my_outfit_pids)
        self.my_outfit_asset_url = av_rec.get("asset_url") or ""
        self._naked_asset_url = self._fetch_naked_asset_url_sync()

        try:
            r = requests.post(f"https://api.imvu.com/chat/chat-{room_id}/participants", headers=hdrs, json={}, timeout=10)
            if r.status_code not in (200, 201):
                self.state.add_chat("error", f"Ошибка входа: HTTP {r.status_code}")
                return None
            g_url = f"https://api.imvu.com/chat/chat-{room_id}"
            gr = requests.get(g_url, headers=hdrs, timeout=10)
            if gr.status_code == 200:
                return gr.json().get("denormalized", {}).get(g_url, {}).get("data", {}).get("imq_queue")
        except Exception as e:
            self.state.add_chat("error", f"REST ошибка: {e}")
        return None

    async def _run_room(self, room_id: str):
        self.target_chat_id = room_id
        self.target_imq_queue = await asyncio.to_thread(self._join_room_rest, room_id)
        if not self.target_imq_queue:
            self.is_running = False
            self.state.set_state(False, "")
            return

        hdrs = {"Origin": "https://www.imvu.com", "User-Agent": self.config.get("user_agent", DEFAULT_UA)}
        while self.is_running:
            try:
                try:
                    self.ws = await websockets.connect(self.config["imq_endpoint"], additional_headers=hdrs, ping_interval=None)
                except TypeError:
                    self.ws = await websockets.connect(self.config["imq_endpoint"], extra_headers=hdrs, ping_interval=None)
                encoded = base64.b64encode(self.config["osCsid"].encode("utf-8")).decode("utf-8")
                await self._send_json({
                    "record": "msg_c2g_connect",
                    "user_id": str(self.config["user_id"]),
                    "cookie": encoded,
                    "metadata": [
                        {"record": "metadata", "key": "app", "value": "aW12dV9uZXh0"},
                        {"record": "metadata", "key": "platform_type", "value": "Ymln"},
                    ],
                    "op_id": 0,
                })
                t_listen = asyncio.create_task(self._listen())
                t_ping = asyncio.create_task(self._ping_loop())
                t_keep = asyncio.create_task(self._keepalive_loop())
                _, pending = await asyncio.wait({t_listen, t_ping, t_keep}, return_when=asyncio.FIRST_COMPLETED)
                for t in pending:
                    t.cancel()
                if not self.is_running:
                    break
                self.is_connected = False
                self.state.set_state(False, room_id)
                self.state.add_chat("system", "Переподключение через 5 сек…")
                await asyncio.sleep(5)
            except Exception as e:
                self.state.add_chat("error", f"WS ошибка: {e}")
                await asyncio.sleep(5)

    async def _ping_loop(self):
        while self.is_running:
            await asyncio.sleep(10)
            if self.is_connected:
                await self._send_json({"record": "msg_c2g_ping"})

    async def _keepalive_loop(self):
        hdrs = self.headers({
            "Content-Type": "application/json; charset=UTF-8",
            "Accept": "application/json; charset=utf-8",
            "Origin": "https://www.imvu.com",
        })
        uid = str(self.config["user_id"])
        url = f"https://api.imvu.com/chat/chat-{self.target_chat_id}/participants/user-{uid}"
        while self.is_running:
            await asyncio.sleep(10)
            if self.is_connected:
                try:
                    await asyncio.to_thread(requests.post, url, headers=hdrs, json={}, timeout=10)
                except Exception:
                    pass
                # Каждые 60 сек дублируем *use и SeatAssignment для Classic-клиентов
                self._keepalive_tick += 1
                if self._keepalive_tick % 6 == 0 and self.my_outfit_pids:
                    pids_str = " ".join(self.my_outfit_pids)
                    await self._send_system_msg(f"*use {pids_str}")
                    await self._send_system_msg(
                        f"*msg SeatAssignment 3 {uid} {self.my_seat_number} {self.my_seat_furni_id}"
                    )

    async def _listen(self):
        try:
            async for raw in self.ws:
                if not self.is_running:
                    break
                await self._handle_imq(raw)
        except Exception:
            pass

    async def _handle_imq(self, raw: str):
        try:
            data = json.loads(raw)
        except Exception:
            return
        rec = data.get("record")
        if rec == "msg_g2c_result" and data.get("op_id") == 0 and data.get("status") == 0:
            self.is_connected = True
            self.state.set_state(True, str(self.target_chat_id))
            await self._send_json({"record": "msg_c2g_open_floodgates"})
            for qname in (self.target_imq_queue, f"inv:/chat/chat-{self.target_chat_id}"):
                await self._send_json({
                    "record": "msg_c2g_subscribe",
                    "queues_with_results": [{"record": "subscription", "name": qname, "op_id": self._next_op()}],
                })

            uid = str(self.config["user_id"])
            # Фаза 1: вход базовым PID 191 + валидное место (1 0) для Classic-клиента
            await self._send_system_msg("*imvu:isPureUser")
            await self._send_system_msg("*putOnOutfit 191")
            await self._send_system_msg("*use 191")
            await self._send_system_msg(
                f"*msg SeatAssignment 3 {uid} {self.my_seat_number} {self.my_seat_furni_id}"
            )

            self.state.part_clear()
            parts = await asyncio.to_thread(self._fetch_participants_sync)
            for p in parts:
                if p["uid"] == uid:
                    if p.get("seat_number"):
                        self.my_seat_number = int(p["seat_number"])
                    if p.get("seat_furni_id") is not None:
                        self.my_seat_furni_id = str(p["seat_furni_id"])
                    if not self.my_outfit_asset_url and p.get("asset_url"):
                        self.my_outfit_asset_url = p["asset_url"]
                self.state.part_upsert(p)

            # Фаза 2: через 2 сек автоматически надеваем текущий аутфит в Classic
            if self._init_outfit_task and not self._init_outfit_task.done():
                self._init_outfit_task.cancel()

            async def _apply_initial_outfit():
                await asyncio.sleep(2.0)
                if not self.is_connected or not self.my_outfit_pids:
                    return
                pids_str = " ".join(self.my_outfit_pids)
                await self._send_system_msg(f"*putOnOutfit {pids_str}")
                await self._send_system_msg(f"*use {pids_str}")
                await self._send_system_msg(
                    f"*msg SeatAssignment 3 {uid} {self.my_seat_number} {self.my_seat_furni_id}"
                )

            self._init_outfit_task = asyncio.create_task(_apply_initial_outfit())
            self.state.add_chat("system", f"Вы вошли в комнату {self.target_chat_id}.")

        elif rec == "msg_g2c_send_message":
            mount = data.get("mount")
            enc = data.get("message", "")
            if not enc:
                return
            try:
                decoded = base64.b64decode(enc).decode("utf-8")
            except Exception:
                decoded = enc if isinstance(enc, str) else ""

            if mount == "messages":
                try:
                    p = json.loads(decoded)
                    sid = str(p.get("userId", ""))
                    txt = p.get("message", "")
                    if txt.startswith("*msg SeatAssignment "):
                        parts = txt.split()
                        if len(parts) >= 6:
                            uid, snum, fid = parts[3], _safe_int(parts[4], 1), parts[5]
                            if uid in self.user_cache:
                                self.user_cache[uid]["seat_number"] = snum
                                self.user_cache[uid]["seat_furni_id"] = fid
                            self.state.part_seat(uid, fid, snum)
                    elif txt.startswith("*imvu:trigger "):
                        trig = txt[len("*imvu:trigger "):].strip()
                        if trig:
                            self.state.part_trigger(sid, trig)
                    elif not txt.startswith("*") and sid != str(self.config.get("user_id")):
                        info = self.user_cache.get(sid) or await asyncio.to_thread(self._fetch_user_sync, sid)
                        self.user_cache[sid] = info
                        who = info.get("dname") or info.get("uname") or sid
                        self.state.add_chat("chat", f"{who}|{txt}")
                except Exception:
                    pass

            elif mount == "edge:participants":
                try:
                    p = json.loads(decoded)
                    act = p.get("action")
                    objs = p.get("objects", [])
                    if not objs:
                        return
                    m = re.search(r"user-(\d+)", objs[0])
                    if not m:
                        return
                    uid = m.group(1)
                    if act in ("created", "updated"):
                        info = await asyncio.to_thread(self._fetch_user_sync, uid)
                        self.user_cache[uid] = info
                        self.state.part_upsert(info)
                        who = info.get("dname") or info.get("uname") or uid
                        self.state.add_chat("enter" if act == "created" else "update",
                                            f"{'➡ Вошёл' if act == 'created' else '🔄 Обновил образ'}: {who}")
                    elif act == "deleted":
                        old = self.user_cache.pop(uid, {})
                        self.state.part_remove(uid)
                        who = old.get("dname") or old.get("uname") or uid
                        self.state.add_chat("leave", f"⬅ Вышел: {who}")
                except Exception:
                    pass


class AssetProxyCache:
    CACHEABLE_HOSTS = {"asset-server-akm.imvu.com", "webasset-akm.imvu.com", "static-akm.imvu.com"}

    def __init__(self):
        self._locks = {k: threading.Lock() for k in NORTHSTAR_FILES}
        self._session = requests.Session()
        adapter = HTTPAdapter(pool_connections=32, pool_maxsize=32)
        self._session.mount("https://", adapter)
        self._session.mount("http://", adapter)

    def get_engine_file(self, filename: str) -> tuple[int, str, bytes]:
        spec = NORTHSTAR_FILES.get(filename)
        if not spec:
            return 404, "text/plain; charset=utf-8", b"Not found"
        for cand in [filename] + spec["aliases"]:
            lp = APP_DIR / cand
            if lp.is_file() and lp.stat().st_size > 100:
                return 200, spec["mime"], lp.read_bytes()
        ENGINE_CACHE_DIR.mkdir(parents=True, exist_ok=True)
        cp = ENGINE_CACHE_DIR / filename
        with self._locks[filename]:
            if cp.is_file() and cp.stat().st_size > 100:
                return 200, spec["mime"], cp.read_bytes()
            try:
                r = self._session.get(
                    spec["url"],
                    headers={"User-Agent": DEFAULT_UA, "Origin": "https://www.imvu.com", "Referer": "https://www.imvu.com/"},
                    timeout=60,
                )
                if r.status_code != 200:
                    return r.status_code, "text/plain", b"CDN error"
                tmp = cp.with_suffix(cp.suffix + ".tmp")
                tmp.write_bytes(r.content)
                tmp.replace(cp)
                return 200, spec["mime"], r.content
            except Exception as e:
                return 502, "text/plain", str(e).encode("utf-8")

    def proxy_get(self, target_url: str, accept_hdr: str, extra: dict) -> tuple[int, dict, bytes]:
        parsed = urlparse(target_url)
        host = (parsed.hostname or "").lower()
        if parsed.scheme not in ("http", "https") or not (host == "imvu.com" or host.endswith(".imvu.com")):
            return 403, {"Content-Type": "text/plain"}, b"Forbidden"

        cacheable = host in self.CACHEABLE_HOSTS
        c_bin = c_meta = None
        if cacheable:
            key = hashlib.sha256(f"{target_url}|{accept_hdr}".encode("utf-8")).hexdigest()
            sub = ASSET_CACHE_DIR / key[:2]
            c_bin, c_meta = sub / f"{key}.bin", sub / f"{key}.json"
            if c_bin.is_file() and c_meta.is_file():
                try:
                    meta = json.loads(c_meta.read_text(encoding="utf-8"))
                    return 200, meta.get("headers", {}), c_bin.read_bytes()
                except Exception:
                    pass

        hdrs = {"User-Agent": DEFAULT_UA, "Origin": "https://www.imvu.com", "Referer": "https://www.imvu.com/"}
        if accept_hdr:
            hdrs["Accept"] = accept_hdr
        hdrs.update(extra)
        if host in ("api.imvu.com", "www.imvu.com", "secure.imvu.com"):
            cfg = load_config()
            if cfg:
                hdrs = build_api_headers(cfg, hdrs)

        try:
            r = self._session.get(target_url, headers=hdrs, timeout=30)
            out_h = {"Content-Type": r.headers.get("Content-Type", "application/octet-stream")}
            if "X-Mesh-Quality-Hint" in r.headers:
                out_h["X-Mesh-Quality-Hint"] = r.headers["X-Mesh-Quality-Hint"]
            if cacheable and r.status_code == 200 and c_bin and c_meta:
                try:
                    c_bin.parent.mkdir(parents=True, exist_ok=True)
                    tmp = c_bin.with_suffix(".tmp")
                    tmp.write_bytes(r.content)
                    tmp.replace(c_bin)
                    c_meta.write_text(json.dumps({"url": target_url, "headers": out_h}), encoding="utf-8")
                except Exception:
                    pass
            return r.status_code, out_h, r.content
        except Exception as e:
            return 502, {"Content-Type": "text/plain"}, str(e).encode("utf-8")


WEB_HTML = r"""<!DOCTYPE html>
<html lang="ru">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1, maximum-scale=1, viewport-fit=cover">
<title>IMVU 3D</title>
<style>
  :root {
    --bg: #0f1118;
    --panel: rgba(24, 27, 38, 0.94);
    --panel-solid: #181b26;
    --panel2: #232838;
    --border: rgba(255,255,255,0.11);
    --text: #eef0f6;
    --muted: #9aa0b5;
    --accent: #c93cd0;
    --accent-h: #a92bb1;
    --danger: #f4547c;
    --ok: #3ddc84;
  }
  * { box-sizing: border-box; -webkit-tap-highlight-color: transparent; }
  html, body {
    margin: 0; padding: 0; width: 100%; height: 100%; height: 100dvh;
    background: var(--bg); color: var(--text); overflow: hidden;
    font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, sans-serif;
    font-size: 13px;
  }

  /* 3D сцена на весь экран */
  #stage {
    position: fixed; inset: 0; background: #0c0e15; overflow: hidden;
  }
  #canvas-host { position: absolute; inset: 0; }
  #canvas-host canvas { display: block; width: 100%; height: 100%; touch-action: none; user-select: none; }
  #labels { position: absolute; inset: 0; pointer-events: none; z-index: 3; }
  .v-label {
    position: absolute; transform: translate(-50%, -100%);
    background: rgba(15,17,24,0.78); color: #fff;
    border: 1px solid rgba(255,255,255,0.16); border-radius: 7px;
    padding: 2px 7px; font-size: 11px; font-weight: 600; white-space: nowrap;
  }
  .v-label.active { border-color: var(--accent); color: #f8c8fa; }

  /* Верхняя панель поверх 3D */
  .topbar {
    position: fixed; top: max(10px, env(safe-area-inset-top)); left: 10px; right: 10px;
    display: flex; align-items: center; gap: 6px; z-index: 20; pointer-events: none;
  }
  .topbar > * { pointer-events: auto; }
  .icon-btn {
    background: var(--panel); border: 1px solid var(--border); color: var(--text);
    border-radius: 10px; height: 38px; padding: 0 11px; cursor: pointer;
    display: inline-flex; align-items: center; gap: 6px; font-size: 13px;
    backdrop-filter: blur(10px);
  }
  .icon-btn:hover { background: var(--panel2); }
  .icon-btn.burger { width: 40px; padding: 0; justify-content: center; font-size: 18px; }
  .icon-btn.danger { color: var(--danger); }
  .icon-btn.active { border-color: var(--accent); }
  .pill {
    background: var(--panel); border: 1px solid var(--border);
    border-radius: 10px; height: 38px; padding: 0 12px;
    display: inline-flex; align-items: center; gap: 6px;
    font-size: 12px; color: var(--muted); backdrop-filter: blur(10px);
    max-width: 180px; white-space: nowrap; overflow: hidden; text-overflow: ellipsis;
  }
  .pill strong { color: var(--text); font-weight: 600; }
  .spacer { flex: 1; }

  /* Прогресс загрузки 3D */
  #progress {
    position: fixed; top: 58px; left: 50%; transform: translateX(-50%);
    width: min(360px, calc(100% - 24px)); background: var(--panel);
    border: 1px solid var(--border); border-radius: 10px; padding: 8px 12px;
    z-index: 18; display: none; flex-direction: column; gap: 6px;
  }
  #progress.open { display: flex; }
  .bar-bg { height: 4px; background: var(--panel2); border-radius: 2px; overflow: hidden; }
  .bar-fill { height: 100%; width: 0%; background: var(--accent); transition: width .15s; }

  /* Стартовый экран 3D */
  #idle {
    position: fixed; inset: 0; z-index: 10;
    display: flex; flex-direction: column; align-items: center; justify-content: center;
    gap: 14px; padding: 24px; text-align: center;
    background: radial-gradient(circle at center, #1b1f2e 0%, #0d0f16 100%);
  }
  #idle.hidden { display: none; }
  #idle h1 { margin: 0; font-size: 18px; }
  #idle p { margin: 0; color: var(--muted); max-width: 360px; line-height: 1.45; }
  .opts { display: flex; gap: 10px; align-items: center; flex-wrap: wrap; justify-content: center; }
  .opts label { color: var(--muted); font-size: 12px; display: inline-flex; align-items: center; gap: 6px; }

  /* Выдвижная левая панель */
  #drawer-bg {
    position: fixed; inset: 0; background: rgba(0,0,0,0.55); z-index: 30;
    opacity: 0; pointer-events: none; transition: opacity .2s;
  }
  #drawer-bg.open { opacity: 1; pointer-events: auto; }
  #drawer {
    position: fixed; top: 0; left: 0; bottom: 0; width: min(360px, 90vw);
    background: var(--panel-solid); border-right: 1px solid var(--border);
    z-index: 31; transform: translateX(-102%); transition: transform .22s ease;
    display: flex; flex-direction: column;
    padding-top: env(safe-area-inset-top);
    padding-bottom: env(safe-area-inset-bottom);
  }
  #drawer.open { transform: translateX(0); }
  .drawer-head {
    padding: 12px 14px; border-bottom: 1px solid var(--border);
    display: flex; align-items: center; justify-content: space-between; gap: 8px;
  }
  .drawer-tabs {
    display: flex; flex-wrap: wrap; gap: 4px;
    padding: 8px 10px; border-bottom: 1px solid var(--border);
  }
  .d-tab {
    flex: 1 1 28%;
    background: transparent; border: 1px solid transparent; color: var(--muted);
    border-radius: 8px; padding: 7px 4px; font-size: 11.5px; cursor: pointer;
    white-space: nowrap; overflow: hidden; text-overflow: ellipsis;
  }
  .d-tab.active { background: var(--panel2); color: var(--text); border-color: var(--border); font-weight: 600; }
  .drawer-body { flex: 1; min-height: 0; overflow-y: auto; padding: 12px; }
  .d-pane { display: none; flex-direction: column; gap: 10px; }
  .d-pane.active { display: flex; }

  /* Формы и кнопки */
  input[type="text"], input[type="password"], select {
    background: var(--panel2); border: 1px solid var(--border); color: var(--text);
    border-radius: 9px; padding: 8px 10px; font-size: 13px; outline: none; width: 100%;
  }
  input:focus, select:focus { border-color: var(--accent); }
  .row { display: flex; gap: 6px; align-items: center; }
  .btn {
    background: var(--panel2); border: 1px solid var(--border); color: var(--text);
    border-radius: 9px; padding: 8px 12px; cursor: pointer; font-size: 13px;
    white-space: nowrap;
  }
  .btn.sm { padding: 5px 9px; font-size: 12px; border-radius: 7px; }
  .btn.primary { background: var(--accent); border-color: var(--accent); color: #fff; font-weight: 700; }
  .btn.primary:hover:not(:disabled) { background: var(--accent-h); }
  .btn.danger { color: var(--danger); }
  .btn:disabled { opacity: 0.5; cursor: default; }
  .hint { color: var(--muted); font-size: 11px; line-height: 1.4; }

  /* Карточки участников, нарядов, триггеров */
  .card-list { display: flex; flex-direction: column; gap: 8px; }
  .item-card {
    background: var(--panel2); border: 1px solid var(--border); border-radius: 10px;
    padding: 8px; display: flex; align-items: center; gap: 10px;
  }
  .item-card.controlled { border-color: var(--accent); }
  .thumb {
    width: 44px; height: 44px; border-radius: 8px; object-fit: cover;
    background: var(--bg); flex-shrink: 0; display: flex; align-items: center;
    justify-content: center; color: var(--muted); font-weight: 700;
  }
  .item-info { flex: 1; min-width: 0; }
  .item-title { font-weight: 600; white-space: nowrap; overflow: hidden; text-overflow: ellipsis; }
  .item-sub { font-size: 11px; color: var(--muted); white-space: nowrap; overflow: hidden; text-overflow: ellipsis; }
  .grid-outfits { display: grid; grid-template-columns: repeat(2, 1fr); gap: 8px; }
  .outfit-tile {
    background: var(--panel2); border: 1px solid var(--border); border-radius: 10px;
    padding: 6px; cursor: pointer; text-align: center; display: flex; flex-direction: column; gap: 5px;
  }
  .outfit-tile:hover { border-color: var(--accent); }
  .outfit-tile.worn { border-color: var(--ok); box-shadow: inset 0 0 0 1px var(--ok); }
  .outfit-tile img { width: 100%; aspect-ratio: 1/1; object-fit: contain; border-radius: 7px; background: var(--bg); }
  .outfit-tile span { font-size: 11px; white-space: nowrap; overflow: hidden; text-overflow: ellipsis; }
  .trig-grid { display: flex; flex-wrap: wrap; gap: 6px; }
  .trig-btn {
    background: var(--panel2); border: 1px solid var(--border); color: var(--text);
    border-radius: 8px; padding: 7px 11px; font-size: 12px; cursor: pointer;
  }
  .trig-btn:hover { border-color: var(--accent); background: rgba(201,60,208,0.18); }

  /* Панель 3D-редактора мебели */
  .edit-bar {
    position: fixed; left: 50%; bottom: 44px; transform: translateX(-50%);
    max-width: calc(100% - 16px); z-index: 22;
    background: var(--panel); border: 1px solid var(--border);
    border-radius: 12px; padding: 6px; backdrop-filter: blur(12px);
    display: none; align-items: center; gap: 5px; flex-wrap: wrap;
    justify-content: center;
  }
  .edit-bar.open { display: flex; }
  .edit-bar .btn.sm { min-width: 34px; height: 34px; padding: 0 8px; font-size: 14px; }
  .edit-bar .btn.sm.active { background: var(--accent); border-color: var(--accent); color: #fff; }
  .edit-bar select {
    width: auto; max-width: 155px; height: 34px; padding: 0 8px; font-size: 12px;
  }

  /* Нижняя всплывающая плашка мини-чата */
  #chat-sheet {
    position: fixed; left: 50%; bottom: 0; transform: translateX(-50%);
    width: min(520px, 100%); z-index: 25;
    background: var(--panel); border: 1px solid var(--border); border-bottom: none;
    border-radius: 14px 14px 0 0; backdrop-filter: blur(12px);
    display: flex; flex-direction: column;
    transition: height .22s ease;
    height: 32px;
    padding-bottom: env(safe-area-inset-bottom);
  }
  #chat-sheet.open { height: min(46dvh, 360px); }
  .chat-handle {
    position: relative; height: 32px; flex-shrink: 0; cursor: pointer;
    display: flex; align-items: center; justify-content: center;
    user-select: none; touch-action: none;
  }
  .handle-bar { width: 46px; height: 4px; border-radius: 2px; background: rgba(255,255,255,0.32); }
  .unread-dot {
    position: absolute; right: 14px;
    width: 7px; height: 7px; border-radius: 50%; background: var(--accent); display: none;
  }
  .unread-dot.show { display: inline-block; }
  #chat-feed {
    flex: 1; min-height: 0; overflow-y: auto; padding: 4px 12px;
    line-height: 1.45; word-wrap: break-word;
  }
  .chat-line { margin-bottom: 4px; font-size: 12.5px; }
  .chat-ts { color: #7b8196; font-size: 10.5px; margin-right: 5px; }
  .chat-who { color: var(--accent); font-weight: 700; margin-right: 4px; }
  .chat-form { display: flex; gap: 6px; padding: 8px 10px; border-top: 1px solid var(--border); }
</style>
</head>
<body>

<div id="stage">
  <div id="canvas-host"></div>
  <div id="labels"></div>
</div>

<!-- Верхняя панель -->
<div class="topbar">
  <button id="burger-btn" class="icon-btn burger" title="Меню">☰</button>
  <div id="target-pill" class="pill">🎮 <strong id="target-name">Вы</strong></div>
  <div class="spacer"></div>
  <button id="focus-btn" class="icon-btn" style="display:none" title="Камера на управляемого">🎯</button>
  <button id="seats-btn" class="icon-btn active" style="display:none" title="Показать/скрыть места">🪑</button>
  <button id="edit-btn" class="icon-btn" style="display:none" title="Редактор мебели и поз">🛠</button>
  <button id="fs-btn" class="icon-btn" title="Полный экран">⛶</button>
  <button id="stop3d-btn" class="icon-btn danger" style="display:none" title="Выключить 3D">⏹</button>
</div>

<div id="progress">
  <div id="progress-text">Загрузка…</div>
  <div class="bar-bg"><div id="progress-fill" class="bar-fill"></div></div>
</div>

<!-- Стартовый экран 3D -->
<div id="idle">
  <h1>IMVU 3D</h1>
  <p id="idle-sub">Откройте меню ☰ → «⚙ Вход», чтобы войти в комнату, затем нажмите «Запустить 3D».</p>
  <div class="opts">
    <label>Масштаб:
      <select id="scale-sel" style="width:auto">
        <option value="0.75">0.75x</option>
        <option value="1" selected>1.0x</option>
        <option value="auto">HiDPI</option>
      </select>
    </label>
    <label><input id="sound-cb" type="checkbox"> Звуки</label>
  </div>
  <button id="start3d-btn" class="btn primary" disabled>▶ Запустить 3D</button>
</div>

<!-- Левая выдвижная панель -->
<div id="drawer-bg"></div>
<aside id="drawer">
  <div class="drawer-head">
    <strong id="drawer-room">⚪ Не в комнате</strong>
    <button id="drawer-close" class="btn sm">✕</button>
  </div>
  <div class="drawer-tabs">
    <button class="d-tab active" data-pane="people">👥 Люди</button>
    <button class="d-tab" data-pane="worn">🧥 Надето</button>
    <button class="d-tab" data-pane="triggers">⚡ Триггеры</button>
    <button class="d-tab" data-pane="imvu">👔 IMVU</button>
    <button class="d-tab" data-pane="inv">📦 Вещи</button>
    <button class="d-tab" data-pane="mine">🎒 Мои</button>
    <button class="d-tab" data-pane="room">⚙ Вход</button>
  </div>
  <div class="drawer-body">
    <!-- ЛЮДИ + NPC -->
    <div class="d-pane active" id="pane-people">
      <div class="row">
        <input id="npc-name" type="text" placeholder="Имя нового NPC…">
        <button id="npc-add-btn" class="btn sm primary">+ NPC</button>
      </div>
      <div class="hint">Нажмите «🎮», чтобы управлять персонажем, смотреть его триггеры/вещи и переодевать.</div>
      <div id="people-list" class="card-list"></div>
    </div>

    <!-- ОДЕТЫЕ ПРЕДМЕТЫ -->
    <div class="d-pane" id="pane-worn">
      <div class="row">
        <span id="worn-status" class="hint" style="flex:1">Предметы на управляемом персонаже</span>
        <button id="worn-reload-btn" class="btn sm">🔄</button>
      </div>
      <div id="worn-list" class="card-list"></div>
    </div>

    <!-- ТРИГГЕРЫ (АНИМАЦИИ ПРЕДМЕТОВ) -->
    <div class="d-pane" id="pane-triggers">
      <div class="row">
        <input id="trig-filter" type="text" placeholder="Поиск триггера…">
        <button id="trig-reload-btn" class="btn sm">🔄</button>
      </div>
      <div id="trig-status" class="hint">Анимации текущего персонажа (для себя также отправляется *imvu:trigger в чат).</div>
      <div id="trig-grid" class="trig-grid"></div>
    </div>

    <!-- РЕАЛЬНЫЕ НАРЯДЫ IMVU -->
    <div class="d-pane" id="pane-imvu">
      <div class="row">
        <button id="imvu-reload-btn" class="btn sm" style="width:100%">🔄 Загрузить наряды с IMVU</button>
      </div>
      <div id="imvu-status" class="hint">Наряды надеваются на текущего управляемого персонажа.</div>
      <div id="imvu-grid" class="grid-outfits"></div>
    </div>

    <!-- ИНВЕНТАРЬ АККАУНТА -->
    <div class="d-pane" id="pane-inv">
      <div class="row">
        <input id="inv-search" type="text" placeholder="Поиск по названию или PID…">
        <button id="inv-reload-btn" class="btn sm" title="Обновить">🔄</button>
      </div>
      <select id="inv-filter">
        <option value="all">Все категории</option>
        <option value="avatar">👕 Одежда и аксессуары</option>
        <option value="male">♂ Мужское</option>
        <option value="female">♀ Женское</option>
        <option value="furniture">🪑 Мебель и позы</option>
        <option value="room">🏠 Комнаты</option>
      </select>
      <div id="inv-status" class="hint">Клик надевает/снимает вещь на управляемого персонажа.</div>
      <div id="inv-grid" class="grid-outfits"></div>
      <button id="inv-more-btn" class="btn sm" style="display:none;width:100%">⬇ Загрузить ещё</button>
    </div>

    <!-- ВАШИ НАРЯДЫ / МЕБЕЛЬ / КОРОБКИ -->
    <div class="d-pane" id="pane-mine">
      <input id="mine-name" type="text" placeholder="Название (необязательно)">
      <input id="mine-pids" type="text" placeholder="PID или ссылка (можно несколько через пробел)">
      <div class="row">
        <select id="mine-gender">
          <option value="auto">База: Текущий</option>
          <option value="male">♂ Чистый (191)</option>
          <option value="female">♀ Чистый (80)</option>
        </select>
        <select id="mine-kind">
          <option value="auto">Тип: Авто</option>
          <option value="avatar">👕 Аватар</option>
          <option value="furniture">🪑 Мебель/Поза</option>
          <option value="room">🏠 Коробка</option>
        </select>
      </div>
      <div class="row">
        <button id="mine-apply-btn" class="btn sm primary" style="flex:1">Применить</button>
        <button id="mine-save-btn" class="btn sm" style="flex:1">💾 Сохранить</button>
      </div>
      <div class="row">
        <button id="mine-reset-btn" class="btn sm danger" style="width:100%">↩ Сбросить образ / комнату</button>
      </div>
      <div id="mine-status" class="hint">Локальные наборы (работают без покупки).</div>
      <div id="mine-list" class="card-list"></div>
    </div>

    <!-- ВХОД В КОМНАТУ И АВТОРИЗАЦИЯ -->
    <div class="d-pane" id="pane-room">
      <div class="hint">Комната IMVU</div>
      <input id="room-input" type="text" placeholder="Ссылка или ID (211802880-163)">
      <div class="row">
        <button id="enter-btn" class="btn primary" style="flex:1">Войти</button>
        <button id="leave-btn" class="btn danger" style="flex:1" disabled>Выйти</button>
      </div>
      <hr style="border:none;border-top:1px solid var(--border);margin:6px 0">
      <div class="hint">Аккаунт IMVU</div>
      <input id="login-user" type="text" placeholder="Логин">
      <input id="login-pass" type="password" placeholder="Пароль">
      <input id="login-2fa" type="text" placeholder="2FA код (если нужен)">
      <button id="login-btn" class="btn primary">Авторизоваться</button>
      <div id="auth-status" class="hint"></div>
    </div>
  </div>
</aside>

<!-- Панель 3D-редактора -->
<div id="edit-bar" class="edit-bar">
  <select id="edit-furni-sel" title="Выбрать мебель или позу">
    <option value="">— Мебель / Поза —</option>
  </select>
  <button class="btn sm" data-gizmo="DISABLED" title="Без гизмо (перенос по узлам)">✋</button>
  <button class="btn sm active" data-gizmo="TRANSLATE" title="Сдвиг (XYZ)">✥</button>
  <button class="btn sm" data-gizmo="ROTATE_Y_ONLY" title="Поворот (Y)">↻</button>
  <button class="btn sm" data-gizmo="ROTATE" title="3D Поворот">🌐</button>
  <button class="btn sm" data-gizmo="SCALE" title="Размер">⤢</button>
  <button id="edit-focus-btn" class="btn sm" title="Камера на предмет" disabled>🎯</button>
  <button id="edit-reset-btn" class="btn sm" title="Сбросить трансформацию" disabled>↺</button>
  <button id="edit-del-btn" class="btn sm danger" title="Удалить предмет" disabled>🗑</button>
</div>

<!-- Нижняя выдвижная плашка чата -->
<section id="chat-sheet">
  <div class="chat-handle" id="chat-handle">
    <span class="handle-bar"></span>
    <span id="unread-dot" class="unread-dot"></span>
  </div>
  <div id="chat-feed"></div>
  <div class="chat-form">
    <input id="chat-input" type="text" placeholder="Сообщение…">
    <button id="chat-send" class="btn sm primary">➤</button>
  </div>
</section>

<script>
(() => {
  const $ = id => document.getElementById(id);
  const COLORS = { system: "#9aa0b5", self: "#3ddc84", error: "#f4547c", enter: "#3ddc84", leave: "#f0a45c", update: "#d7b15c" };

  let connected = false, roomId = "", myUid = "";
  let participants = {};
  let localOutfits = [];
  let imvuOutfits = [];
  let invItems = [];
  let invNextUrl = "";
  let invLoading = false;
  let controlledUid = "";
  let customLooks = {};   // uid -> asset_url
  let activePids = {};    // uid -> [pid, ...] (точный список надетых вещей)
  let npcCounter = 0;

  let currentTriggers = [];
  let currentWornItems = [];
  let lastInfoKey = "";

  function makeInfoNode(title, sub) {
    const info = document.createElement("div");
    info.className = "item-info";
    const t = document.createElement("div");
    t.className = "item-title";
    t.textContent = title;
    const s = document.createElement("div");
    s.className = "item-sub";
    s.textContent = sub;
    info.appendChild(t);
    info.appendChild(s);
    return info;
  }

  // --- Fullscreen ---
  $("fs-btn").addEventListener("click", () => {
    const doc = document;
    const el = doc.documentElement;
    if (!doc.fullscreenElement && !doc.webkitFullscreenElement) {
      (el.requestFullscreen || el.webkitRequestFullscreen)?.call(el);
    } else {
      (doc.exitFullscreen || doc.webkitExitFullscreen)?.call(doc);
    }
  });
  document.addEventListener("fullscreenchange", () => {
    $("fs-btn").classList.toggle("active", !!document.fullscreenElement);
  });

  // --- Drawer & Chat Sheet ---
  function toggleDrawer(open) {
    $("drawer").classList.toggle("open", open);
    $("drawer-bg").classList.toggle("open", open);
  }
  $("burger-btn").addEventListener("click", () => toggleDrawer(true));
  $("drawer-close").addEventListener("click", () => toggleDrawer(false));
  $("drawer-bg").addEventListener("click", () => toggleDrawer(false));

  document.querySelectorAll(".d-tab").forEach(btn => {
    btn.addEventListener("click", () => {
      document.querySelectorAll(".d-tab").forEach(b => b.classList.toggle("active", b === btn));
      document.querySelectorAll(".d-pane").forEach(p => p.classList.toggle("active", p.id === "pane-" + btn.dataset.pane));
      if (btn.dataset.pane === "imvu" && !imvuOutfits.length) loadImvuOutfits();
      if (btn.dataset.pane === "inv" && !invItems.length) loadInventory(true);
      if (btn.dataset.pane === "worn" || btn.dataset.pane === "triggers") refreshAvatarDetails(false);
    });
  });

  let chatOpen = false, dragY = null;
  function setChatOpen(open) {
    chatOpen = open;
    $("chat-sheet").classList.toggle("open", open);
    if (open) {
      $("unread-dot").classList.remove("show");
      $("chat-feed").scrollTop = $("chat-feed").scrollHeight;
    }
  }
  $("chat-handle").addEventListener("click", () => setChatOpen(!chatOpen));
  $("chat-handle").addEventListener("touchstart", e => { dragY = e.touches[0].clientY; }, { passive: true });
  $("chat-handle").addEventListener("touchend", e => {
    if (dragY === null) return;
    const dy = e.changedTouches[0].clientY - dragY;
    dragY = null;
    if (dy < -25) setChatOpen(true);
    else if (dy > 25) setChatOpen(false);
  });

  async function apiPost(url, body) {
    const r = await fetch(url, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(body || {}),
    });
    return r.json();
  }

  function appendChat(msg) {
    const feed = $("chat-feed");
    const div = document.createElement("div");
    div.className = "chat-line";
    const ts = document.createElement("span");
    ts.className = "chat-ts";
    ts.textContent = msg.ts || "";
    div.appendChild(ts);
    if (msg.kind === "chat" && msg.text.includes("|")) {
      const i = msg.text.indexOf("|");
      const w = document.createElement("span");
      w.className = "chat-who";
      w.textContent = msg.text.slice(0, i) + ":";
      const b = document.createElement("span");
      b.textContent = msg.text.slice(i + 1);
      div.appendChild(w); div.appendChild(b);
    } else {
      const s = document.createElement("span");
      s.style.color = COLORS[msg.kind] || "#eef0f6";
      s.textContent = msg.text || "";
      div.appendChild(s);
    }
    feed.appendChild(div);
    while (feed.children.length > 200) feed.removeChild(feed.firstChild);
    feed.scrollTop = feed.scrollHeight;
    if (!chatOpen && msg.kind === "chat") $("unread-dot").classList.add("show");
  }

  function getControlledAssetUrl() {
    const uid = controlledUid || myUid;
    return customLooks[uid] || (participants[uid] && participants[uid].asset_url) || "";
  }

  function updateTargetBadge() {
    const p = participants[controlledUid];
    const name = !p ? "Вы" : (controlledUid === myUid ? "Вы" : (p.dname || p.uname));
    $("target-name").textContent = name;
  }

  function setControlled(uid) {
    if (!uid || !participants[uid]) return;
    const prev = controlledUid;
    controlledUid = uid;
    updateTargetBadge();
    renderPeople();
    if (viewer3D.running && viewer3D.sceneEstablished) {
      if (prev && prev !== uid && participants[prev]) viewer3D.upsertAvatar(participants[prev], false);
      viewer3D.upsertAvatar(participants[uid], false);
    }
    refreshAvatarDetails(true);
  }

  // Точная сборка образа из списка PID через GET /look/<pids> (без стаканья на чужую базу)
  async function applyExactPids(uid, pids, shouldBroadcast = true, lookUrl = "") {
    const clean = [];
    for (const p of (pids || [])) {
      const s = String(p).trim();
      if (/^\d+$/.test(s) && !clean.includes(s)) clean.push(s);
    }
    if (!clean.length && !lookUrl) throw new Error("Пустой список PID.");
    const res = await apiPost("/api/tryon", {
      add: clean, uid, replace: true, look_url: lookUrl || ""
    });
    if (!res.ok) throw new Error(res.error || "Не удалось собрать образ");
    const finalPids = (res.pids && res.pids.length) ? res.pids : clean;
    customLooks[uid] = res.asset_url;
    activePids[uid] = [...finalPids];
    if (participants[uid]) viewer3D.upsertAvatar(participants[uid], false);
    if (shouldBroadcast && uid === myUid && finalPids.length) {
      apiPost("/api/action", { action: "broadcast_outfit", pids: finalPids });
    }
    refreshAvatarDetails(true);
  }

  // Гарантирует, что у нас загружен точный список текущих PID управляемого персонажа
  async function ensureActivePids(uid) {
    if (activePids[uid] && activePids[uid].length) return [...activePids[uid]];
    const assetUrl = customLooks[uid] || (participants[uid] && participants[uid].asset_url) || "";
    if (!assetUrl) return [];
    const data = await apiPost("/api/avatar_info", {
      asset_url: assetUrl,
      uid: customLooks[uid] ? "" : uid,
      pids: [],
    });
    if (data.ok && data.pids && data.pids.length) {
      activePids[uid] = [...data.pids];
      return [...data.pids];
    }
    return [];
  }

  // --- Триггеры и Одетые предметы ---
  async function refreshAvatarDetails(force = false) {
    const uid = controlledUid || myUid;
    const assetUrl = getControlledAssetUrl();
    if (!assetUrl) {
      $("worn-status").textContent = "Нет активного аватара.";
      $("trig-status").textContent = "Нет активного аватара.";
      $("worn-list").innerHTML = "";
      $("trig-grid").innerHTML = "";
      return;
    }
    const key = `${uid}|${assetUrl}|${(activePids[uid] || []).join(",")}`;
    if (!force && key === lastInfoKey) return;
    lastInfoKey = key;
    $("worn-status").textContent = "Загружаю надетые предметы…";
    $("trig-status").textContent = "Загружаю триггеры…";
    try {
      const data = await apiPost("/api/avatar_info", {
        asset_url: assetUrl,
        uid: (customLooks[uid] || (participants[uid] && participants[uid].isNpc)) ? "" : uid,
        pids: activePids[uid] || [],
      });
      if (!data.ok) throw new Error(data.error || "Ошибка");
      currentTriggers = data.triggers || [];
      currentWornItems = data.items || [];
      if (data.pids && data.pids.length && (!activePids[uid] || !activePids[uid].length)) {
        activePids[uid] = [...data.pids];
      }
      renderWornItems();
      renderTriggers();
    } catch (e) {
      $("worn-status").textContent = "Ошибка: " + e.message;
      $("trig-status").textContent = "Ошибка: " + e.message;
    }
  }

  function renderWornItems() {
    const box = $("worn-list");
    box.innerHTML = "";
    $("worn-status").textContent = `Надето (${currentWornItems.length}) на ${$("target-name").textContent}:`;
    if (invItems.length) renderInventory();
    if (!currentWornItems.length) {
      box.innerHTML = '<div class="hint">Предметы не найдены.</div>';
      return;
    }
    for (const it of currentWornItems) {
      const card = document.createElement("div");
      card.className = "item-card";
      if (it.image) {
        const img = document.createElement("img");
        img.className = "thumb";
        img.loading = "lazy";
        img.src = "/api/proxy?url=" + encodeURIComponent(it.image);
        card.appendChild(img);
      } else {
        const ph = document.createElement("div");
        ph.className = "thumb";
        ph.textContent = "👕";
        card.appendChild(ph);
      }
      card.appendChild(makeInfoNode(it.name, "PID: " + it.pid));

      const rmBtn = document.createElement("button");
      rmBtn.className = "btn sm danger";
      rmBtn.textContent = "✕";
      rmBtn.title = "Снять предмет";
      rmBtn.addEventListener("click", () => removeWornPid(it.pid));
      card.appendChild(rmBtn);
      box.appendChild(card);
    }
  }

  async function removeWornPid(pid) {
    if (!viewer3D.running || !viewer3D.sceneEstablished) return;
    if (pid === "80" || pid === "191") {
      $("worn-status").textContent = "Базовый скелет (#80/#191) снять нельзя.";
      return;
    }
    const uid = controlledUid || myUid;
    $("worn-status").textContent = `Снимаю #${pid}…`;
    try {
      const cur = await ensureActivePids(uid);
      const next = cur.filter(x => x !== pid);
      if (!next.length) next.push("191");
      await applyExactPids(uid, next, true);
    } catch (e) {
      $("worn-status").textContent = "Ошибка: " + e.message;
    }
  }

  function renderTriggers() {
    const grid = $("trig-grid");
    const filt = ($("trig-filter").value || "").trim().toLowerCase();
    grid.innerHTML = "";
    const list = currentTriggers.filter(t => !filt || t.toLowerCase().includes(filt));
    $("trig-status").textContent = `Триггеров: ${list.length} (${$("target-name").textContent})`;
    if (!list.length) {
      grid.innerHTML = '<div class="hint">Триггеры не найдены.</div>';
      return;
    }
    for (const trig of list) {
      const btn = document.createElement("button");
      btn.className = "trig-btn";
      btn.textContent = trig;
      btn.addEventListener("click", () => {
        const uid = controlledUid || myUid;
        viewer3D.playTrigger(uid, trig);
        if (uid === myUid) {
          apiPost("/api/action", { action: "send_trigger", trigger: trig });
        }
      });
      grid.appendChild(btn);
    }
  }
  $("trig-filter").addEventListener("input", renderTriggers);
  $("trig-reload-btn").addEventListener("click", () => refreshAvatarDetails(true));
  $("worn-reload-btn").addEventListener("click", () => refreshAvatarDetails(true));

  function renderPeople() {
    const box = $("people-list");
    box.innerHTML = "";
    const list = Object.values(participants);
    for (const p of list) {
      const card = document.createElement("div");
      card.className = "item-card" + (p.uid === controlledUid ? " controlled" : "");
      if (p.img_url) {
        const img = document.createElement("img");
        img.className = "thumb";
        img.src = "/api/proxy?url=" + encodeURIComponent(p.img_url);
        card.appendChild(img);
      } else {
        const ph = document.createElement("div");
        ph.className = "thumb";
        ph.textContent = (p.uname || "?").slice(0, 1).toUpperCase();
        card.appendChild(ph);
      }
      const title = (p.dname || p.uname) + (p.isNpc ? " (NPC)" : "");
      const sub = `Место: ${p.seat_number || 1}${p.uid === controlledUid ? " • Управляется" : ""}`;
      card.appendChild(makeInfoNode(title, sub));

      const ctrlBtn = document.createElement("button");
      ctrlBtn.className = "btn sm" + (p.uid === controlledUid ? " primary" : "");
      ctrlBtn.textContent = "🎮";
      ctrlBtn.title = "Управлять";
      ctrlBtn.addEventListener("click", () => { setControlled(p.uid); toggleDrawer(false); });
      card.appendChild(ctrlBtn);

      if (p.isNpc) {
        const del = document.createElement("button");
        del.className = "btn sm danger";
        del.textContent = "✕";
        del.addEventListener("click", () => {
          delete participants[p.uid];
          delete customLooks[p.uid];
          delete activePids[p.uid];
          viewer3D.removeAvatar(p.uid);
          if (controlledUid === p.uid) setControlled(myUid);
          else renderPeople();
        });
        card.appendChild(del);
      }
      box.appendChild(card);
    }
  }

  // --- NPC ---
  $("npc-add-btn").addEventListener("click", () => {
    const name = $("npc-name").value.trim() || ("NPC_" + (++npcCounter));
    $("npc-name").value = "";
    const me = participants[myUid] || {};
    const uid = "npc_" + Date.now().toString(36);
    const npc = {
      uid, uname: name, dname: name, img_url: me.img_url || "",
      asset_url: customLooks[myUid] || me.asset_url || "",
      seat_furni_id: "0", seat_number: (Object.keys(participants).length % 6) + 1,
      isNpc: true,
    };
    participants[uid] = npc;
    if (activePids[myUid] && activePids[myUid].length) {
      activePids[uid] = [...activePids[myUid]];
    }
    renderPeople();
    if (viewer3D.running && viewer3D.sceneEstablished && npc.asset_url) {
      viewer3D.upsertAvatar(npc, false);
    }
    setControlled(uid);
  });

  // --- Реальные наряды IMVU ---
  async function loadImvuOutfits() {
    $("imvu-status").textContent = "Загружаю наряды с IMVU…";
    try {
      const data = await (await fetch("/api/imvu_outfits", { cache: "no-store" })).json();
      if (!data.ok) throw new Error(data.error || "Ошибка");
      imvuOutfits = data.outfits || [];
      $("imvu-status").textContent = `Найдено: ${imvuOutfits.length}. Клик наденет на управляемого.`;
      const grid = $("imvu-grid");
      grid.innerHTML = "";
      for (const o of imvuOutfits) {
        const tile = document.createElement("div");
        tile.className = "outfit-tile";
        if (o.image) {
          const img = document.createElement("img");
          img.loading = "lazy";
          img.src = "/api/proxy?url=" + encodeURIComponent(o.image);
          tile.appendChild(img);
        }
        const sp = document.createElement("span");
        sp.textContent = o.name;
        tile.appendChild(sp);
        tile.addEventListener("click", () => applyImvuOutfit(o));
        grid.appendChild(tile);
      }
    } catch (e) {
      $("imvu-status").textContent = "Ошибка: " + e.message;
    }
  }
  $("imvu-reload-btn").addEventListener("click", loadImvuOutfits);

  async function applyImvuOutfit(o) {
    if (!viewer3D.running || !viewer3D.sceneEstablished) {
      $("imvu-status").textContent = "Сначала запустите 3D.";
      return;
    }
    const uid = controlledUid || myUid;
    $("imvu-status").textContent = `Надеваю «${o.name}»…`;
    try {
      if (o.asset_url && o.pids && o.pids.length) {
        customLooks[uid] = o.asset_url;
        activePids[uid] = [...o.pids];
        if (participants[uid]) viewer3D.upsertAvatar(participants[uid], false);
        if (uid === myUid) {
          apiPost("/api/action", { action: "broadcast_outfit", pids: activePids[uid] });
        }
        refreshAvatarDetails(true);
      } else {
        await applyExactPids(uid, o.pids || [], true, o.look_url || "");
      }
      $("imvu-status").textContent = `Надето: ${o.name}`;
    } catch (e) {
      $("imvu-status").textContent = "Ошибка: " + e.message;
    }
  }

  // --- Инвентарь IMVU ---
  async function loadInventory(reset = false) {
    if (invLoading) return;
    invLoading = true;
    if (reset) {
      invItems = [];
      invNextUrl = "";
      $("inv-grid").innerHTML = "";
    }
    $("inv-status").textContent = "Загружаю инвентарь…";
    $("inv-more-btn").disabled = true;
    try {
      const url = invNextUrl
        ? "/api/inventory?next=" + encodeURIComponent(invNextUrl)
        : "/api/inventory?start=0&limit=50";
      const data = await (await fetch(url, { cache: "no-store" })).json();
      if (!data.ok) throw new Error(data.error || "Ошибка");
      const seen = new Set(invItems.map(x => x.pid));
      for (const it of (data.items || [])) {
        if (!seen.has(it.pid)) {
          seen.add(it.pid);
          invItems.push(it);
        }
      }
      invNextUrl = data.next_url || "";
      renderInventory();
    } catch (e) {
      $("inv-status").textContent = "Ошибка: " + e.message;
    } finally {
      invLoading = false;
      $("inv-more-btn").disabled = false;
    }
  }

  function renderInventory() {
    const grid = $("inv-grid");
    const q = ($("inv-search").value || "").trim().toLowerCase();
    const filt = $("inv-filter").value;
    const uid = controlledUid || myUid;
    const wornSet = new Set(activePids[uid] || []);

    const filtered = invItems.filter(it => {
      if (filt === "avatar" && it.kind !== "avatar") return false;
      if (filt === "furniture" && it.kind !== "furniture") return false;
      if (filt === "room" && it.kind !== "room") return false;
      if (filt === "male" && it.gender !== "male") return false;
      if (filt === "female" && it.gender !== "female") return false;
      if (q) {
        const hay = `${it.name} ${it.pid} ${(it.categories || []).join(" ")}`.toLowerCase();
        if (!hay.includes(q)) return false;
      }
      return true;
    });

    $("inv-status").textContent = `Показано: ${filtered.length} из ${invItems.length}${invNextUrl ? "+" : ""}`;
    $("inv-more-btn").style.display = invNextUrl ? "block" : "none";
    grid.innerHTML = "";

    for (const it of filtered) {
      const isWorn = it.kind === "avatar" && wornSet.has(it.pid);
      const tile = document.createElement("div");
      tile.className = "outfit-tile" + (isWorn ? " worn" : "");
      if (it.image) {
        const img = document.createElement("img");
        img.loading = "lazy";
        img.src = "/api/proxy?url=" + encodeURIComponent(it.image);
        tile.appendChild(img);
      }
      const sp = document.createElement("span");
      const badge = it.kind === "room" ? "🏠 " : (it.kind === "furniture" ? "🪑 " : (isWorn ? "✓ " : ""));
      sp.textContent = badge + it.name;
      sp.title = `${it.name} (PID: ${it.pid})`;
      tile.appendChild(sp);
      tile.addEventListener("click", () => toggleInventoryItem(it));
      grid.appendChild(tile);
    }
  }

  async function toggleInventoryItem(it) {
    if (!viewer3D.running || !viewer3D.sceneEstablished) {
      $("inv-status").textContent = "Сначала запустите 3D.";
      return;
    }
    try {
      if (it.kind === "furniture") {
        if (it.asset_url) {
          viewer3D.addLocalFurniture(it);
        } else {
          const prod = await apiPost("/api/product3d", { pid: it.pid });
          if (!prod.ok) throw new Error(prod.error);
          viewer3D.addLocalFurniture(prod);
        }
        $("inv-status").textContent = `Поставлено: ${it.name}`;
        return;
      }
      if (it.kind === "room") {
        let assetUrl = it.asset_url;
        if (!assetUrl) {
          const prod = await apiPost("/api/product3d", { pid: it.pid });
          if (!prod.ok) throw new Error(prod.error);
          assetUrl = prod.asset_url;
        }
        viewer3D.swapRoomShell(assetUrl, it.name);
        $("inv-status").textContent = `Коробка: ${it.name}`;
        return;
      }

      const uid = controlledUid || myUid;
      const cur = await ensureActivePids(uid);
      if (cur.includes(it.pid)) {
        if (it.pid === "80" || it.pid === "191") return;
        $("inv-status").textContent = `Снимаю «${it.name}»…`;
        const next = cur.filter(x => x !== it.pid);
        await applyExactPids(uid, next.length ? next : ["191"], true);
      } else {
        $("inv-status").textContent = `Надеваю «${it.name}»…`;
        await applyExactPids(uid, [...cur, it.pid], true);
      }
      renderInventory();
    } catch (e) {
      $("inv-status").textContent = "Ошибка: " + e.message;
    }
  }

  $("inv-reload-btn").addEventListener("click", () => loadInventory(true));
  $("inv-more-btn").addEventListener("click", () => loadInventory(false));
  $("inv-search").addEventListener("input", renderInventory);
  $("inv-filter").addEventListener("change", renderInventory);

  // --- Локальные наряды / Мебель / Коробки ---
  function renderLocalOutfits() {
    const box = $("mine-list");
    box.innerHTML = "";
    for (const item of localOutfits) {
      const card = document.createElement("div");
      card.className = "item-card";
      const icon = item.kind === "room" ? "🏠" : (item.kind === "furniture" ? "🪑" : "👕");
      card.appendChild(makeInfoNode(`${icon} ${item.name}`, `PID: ${(item.pids || []).join(", ")}`));

      const useBtn = document.createElement("button");
      useBtn.className = "btn sm primary";
      useBtn.textContent = "▶";
      useBtn.addEventListener("click", () => applyCustomItem(item.pids.join(" "), item.gender, item.kind));
      card.appendChild(useBtn);

      const delBtn = document.createElement("button");
      delBtn.className = "btn sm danger";
      delBtn.textContent = "✕";
      delBtn.addEventListener("click", async () => {
        const res = await apiPost("/api/local_outfits", { op: "delete", id: item.id });
        if (res.ok) { localOutfits = res.items; renderLocalOutfits(); }
      });
      card.appendChild(delBtn);
      box.appendChild(card);
    }
  }

  async function applyCustomItem(rawPids, gender, kind) {
    if (!viewer3D.running || !viewer3D.sceneEstablished) {
      $("mine-status").textContent = "Сначала запустите 3D.";
      return;
    }
    const pids = String(rawPids || "").match(/\d+/g) || [];
    if (!pids.length) { $("mine-status").textContent = "Введите PID или ссылку."; return; }
    $("mine-status").textContent = "Применяю…";
    try {
      let targetKind = kind;
      let prod = null;
      if (kind !== "avatar") {
        prod = await apiPost("/api/product3d", { pid: pids[0] });
        if (prod.ok) {
          if (targetKind === "auto") targetKind = prod.kind;
        } else {
          // Если товар скрыт/AP и /product/ вернул 404 — в режиме Авто не падаем, а надеваем на аватара
          if (targetKind === "auto") targetKind = "avatar";
          else throw new Error(prod.error || "Товар не найден");
        }
      }

      if (targetKind === "room") {
        viewer3D.swapRoomShell(prod.asset_url, prod.name);
        $("mine-status").textContent = "Коробка: " + prod.name;
      } else if (targetKind === "furniture") {
        viewer3D.addLocalFurniture(prod);
        $("mine-status").textContent = "Поставлено: " + prod.name;
      } else {
        const uid = controlledUid || myUid;
        let nextPids = [];
        if (gender === "male") {
          nextPids = ["191", ...pids.filter(p => p !== "191")];
        } else if (gender === "female") {
          nextPids = ["80", ...pids.filter(p => p !== "80")];
        } else {
          const cur = await ensureActivePids(uid);
          nextPids = [...cur];
          for (const p of pids) {
            if (!nextPids.includes(p)) nextPids.push(p);
          }
        }
        await applyExactPids(uid, nextPids, true);
        $("mine-status").textContent = "Надето на " + $("target-name").textContent;
      }
    } catch (e) {
      $("mine-status").textContent = "Ошибка: " + e.message;
    }
  }

  $("mine-apply-btn").addEventListener("click", () => {
    applyCustomItem($("mine-pids").value, $("mine-gender").value, $("mine-kind").value);
  });
  $("mine-save-btn").addEventListener("click", async () => {
    const pids = ($("mine-pids").value.match(/\d+/g) || []);
    if (!pids.length) { $("mine-status").textContent = "Введите PID для сохранения."; return; }
    const name = $("mine-name").value.trim() || ("Набор #" + pids[0]);
    const res = await apiPost("/api/local_outfits", {
      op: "add", name, pids, gender: $("mine-gender").value, kind: $("mine-kind").value,
    });
    if (res.ok) {
      localOutfits = res.items;
      renderLocalOutfits();
      $("mine-name").value = "";
      $("mine-pids").value = "";
      $("mine-status").textContent = "Сохранено в «Мои».";
    }
  });
  $("mine-reset-btn").addEventListener("click", () => {
    const uid = controlledUid || myUid;
    delete customLooks[uid];
    delete activePids[uid];
    if (uid === myUid && viewer3D.lastSceneData?.current_outfit?.original_pids?.length) {
      const orig = [...viewer3D.lastSceneData.current_outfit.original_pids];
      activePids[myUid] = orig;
      apiPost("/api/action", { action: "broadcast_outfit", pids: orig });
    }
    if (participants[uid]) viewer3D.upsertAvatar(participants[uid], false);
    viewer3D.clearLocalFurniture();
    viewer3D.restoreOriginalRoom();
    $("mine-status").textContent = "Сброшено.";
    refreshAvatarDetails(true);
  });

  // --- ProxyXHR & Жесты ---
  class ProxyXHR extends XMLHttpRequest {
    open(method, url, async = true) {
      let u = (url && url.toString) ? url.toString() : String(url);
      if (u.startsWith("//")) u = "https:" + u;
      if (/^https?:\/\//i.test(u)) u = "/api/proxy?url=" + encodeURIComponent(u);
      return super.open(method, u, async);
    }
    setRequestHeader(name, value) {
      const l = String(name).toLowerCase();
      if (l === "accept") return super.setRequestHeader("X-Proxy-Accept", value);
      if (["user-agent","origin","referer","cookie","host","content-length"].includes(l)) return;
      return super.setRequestHeader(name, value);
    }
  }

  class UnifiedGestureAdapter {
    constructor(canvas, session, scale) {
      this.canvas = canvas; this.session = session.clone(); this.scale = scale || 1;
      this.tapThr = 10 * this.scale;
      this.mDown = false; this.mBtn = 0; this.mStart = null; this.mLast = null; this.mGest = null;
      this.tId = null; this.tStart = null; this.tLast = null; this.tGest = null;
      this.pinch = 0; this.pinchMid = null;
      this._bind();
    }
    _pol() { return this.session.getCurrentPolicy().deleteLater(); }
    _pos(cx, cy) {
      const r = this.canvas.getBoundingClientRect();
      return { x: (cx - r.left) * this.scale, y: (cy - r.top) * this.scale };
    }
    _bind() {
      this.onCtx = e => e.preventDefault();
      this.onMD = e => {
        e.preventDefault(); const p = this._pos(e.clientX, e.clientY);
        this.mDown = true; this.mBtn = e.button; this.mStart = this.mLast = p; this.mGest = "tap";
        const pol = this._pol(); pol.handleGestureMouseButton(e.button, true); pol.handleGestureTouchEnterAtRasterCoordinates(p);
        document.addEventListener("mousemove", this.onMMDoc, true);
        document.addEventListener("mouseup", this.onMUDoc, true);
      };
      this.onMM = e => {
        if (this.mDown) return;
        const p = this._pos(e.clientX, e.clientY), prev = this.mLast || p; this.mLast = p;
        this._pol().handleGestureMoveToRasterCoordinates(p, { x: p.x - prev.x, y: p.y - prev.y }, { x: 0, y: 0 });
      };
      this.onMMDoc = e => {
        if (!this.mDown) return; e.preventDefault();
        const p = this._pos(e.clientX, e.clientY), prev = this.mLast || p; this.mLast = p;
        if (this.mGest === "tap" && Math.hypot(p.x - this.mStart.x, p.y - this.mStart.y) > this.tapThr) this.mGest = "drag";
        if (this.mGest === "drag") this._pol().handleGestureDragToRasterCoordinates(p, { x: p.x - prev.x, y: p.y - prev.y }, { x: 0, y: 0 });
      };
      this.onMUDoc = e => {
        if (!this.mDown) return; e.preventDefault();
        document.removeEventListener("mousemove", this.onMMDoc, true);
        document.removeEventListener("mouseup", this.onMUDoc, true);
        const p = this._pos(e.clientX, e.clientY), pol = this._pol();
        pol.handleGestureMouseButton(this.mBtn, false); pol.handleGestureTouchLeaveAtRasterCoordinates(p);
        if (this.mGest === "tap" && this.mBtn === 0) pol.handleGestureTapAtRasterCoordinates(p, 1);
        this.mDown = false; this.mGest = null;
      };
      this.onWh = e => {
        e.preventDefault();
        let dy = e.deltaY; if (e.deltaMode === 1) dy *= 16; else if (e.deltaMode === 2) dy *= 256;
        this._pol().handleGestureZoomByScaleChange(Math.pow(1.2, -dy / 100));
      };
      this.onTS = e => {
        e.preventDefault();
        if (e.touches.length === 1) {
          const t = e.touches[0], p = this._pos(t.clientX, t.clientY);
          this.tId = t.identifier; this.tStart = this.tLast = p; this.tGest = "tap";
          const pol = this._pol(); pol.handleGestureMouseButton(0, true); pol.handleGestureTouchEnterAtRasterCoordinates(p);
        } else if (e.touches.length >= 2) {
          if (this.tId !== null) {
            const pol = this._pol(); pol.handleGestureMouseButton(0, false);
            if (this.tLast) pol.handleGestureTouchLeaveAtRasterCoordinates(this.tLast);
            this.tId = null;
          }
          const t0 = e.touches[0], t1 = e.touches[1];
          this.pinch = Math.hypot(t1.clientX - t0.clientX, t1.clientY - t0.clientY) || 1;
          this.pinchMid = this._pos((t0.clientX + t1.clientX) / 2, (t0.clientY + t1.clientY) / 2);
          this.tGest = "pinch";
          const pol = this._pol();
          pol.handleGestureMouseButton(2, true);
          pol.handleGestureTouchEnterAtRasterCoordinates(this.pinchMid);
        }
      };
      this.onTM = e => {
        e.preventDefault();
        if (this.tGest === "pinch" && e.touches.length >= 2) {
          const t0 = e.touches[0], t1 = e.touches[1];
          const mid = this._pos((t0.clientX + t1.clientX) / 2, (t0.clientY + t1.clientY) / 2);
          const pol = this._pol();
          if (this.pinchMid) {
            const d = { x: mid.x - this.pinchMid.x, y: mid.y - this.pinchMid.y };
            pol.handleGestureDragToRasterCoordinates(mid, d, { x: 0, y: 0 });
          }
          this.pinchMid = mid;
          const dist = Math.hypot(t1.clientX - t0.clientX, t1.clientY - t0.clientY);
          if (this.pinch > 0 && dist > 0) {
            pol.handleGestureZoomByScaleChange(dist / this.pinch);
            this.pinch = dist;
          }
          return;
        }
        const t = [...e.touches].find(x => x.identifier === this.tId);
        if (!t) return;
        const p = this._pos(t.clientX, t.clientY), prev = this.tLast || p; this.tLast = p;
        if (this.tGest === "tap" && Math.hypot(p.x - this.tStart.x, p.y - this.tStart.y) > this.tapThr) this.tGest = "drag";
        if (this.tGest === "drag") this._pol().handleGestureDragToRasterCoordinates(p, { x: p.x - prev.x, y: p.y - prev.y }, { x: 0, y: 0 });
      };
      this.onTE = e => {
        e.preventDefault();
        if (this.tGest === "pinch") {
          if (e.touches.length < 2) {
            const pol = this._pol();
            pol.handleGestureMouseButton(2, false);
            if (this.pinchMid) pol.handleGestureTouchLeaveAtRasterCoordinates(this.pinchMid);
            this.tGest = null; this.pinch = 0; this.pinchMid = null;
          }
          return;
        }
        const t = [...e.changedTouches].find(x => x.identifier === this.tId);
        if (!t) return;
        const p = this._pos(t.clientX, t.clientY), pol = this._pol();
        pol.handleGestureMouseButton(0, false); pol.handleGestureTouchLeaveAtRasterCoordinates(p);
        if (this.tGest === "tap") pol.handleGestureTapAtRasterCoordinates(p, 1);
        this.tId = null; this.tGest = null;
      };
      this.canvas.addEventListener("contextmenu", this.onCtx);
      this.canvas.addEventListener("mousedown", this.onMD);
      this.canvas.addEventListener("mousemove", this.onMM);
      this.canvas.addEventListener("wheel", this.onWh, { passive: false });
      this.canvas.addEventListener("touchstart", this.onTS, { passive: false });
      this.canvas.addEventListener("touchmove", this.onTM, { passive: false });
      this.canvas.addEventListener("touchend", this.onTE, { passive: false });
      this.canvas.addEventListener("touchcancel", this.onTE, { passive: false });
    }
    delete() {
      this.canvas.removeEventListener("contextmenu", this.onCtx);
      this.canvas.removeEventListener("mousedown", this.onMD);
      this.canvas.removeEventListener("mousemove", this.onMM);
      this.canvas.removeEventListener("wheel", this.onWh);
      this.canvas.removeEventListener("touchstart", this.onTS);
      this.canvas.removeEventListener("touchmove", this.onTM);
      this.canvas.removeEventListener("touchend", this.onTE);
      this.canvas.removeEventListener("touchcancel", this.onTE);
      document.removeEventListener("mousemove", this.onMMDoc, true);
      document.removeEventListener("mouseup", this.onMUDoc, true);
      try { this.session.delete(); } catch {}
    }
  }

  let nsPromise = null;
  function loadNS(onProg) {
    if (nsPromise) return nsPromise;
    nsPromise = (async () => {
      if (!window.loadNorthstar) {
        onProg("Загрузка Northstar.load.js…", 10);
        await new Promise((res, rej) => {
          const s = document.createElement("script");
          s.src = "/engine/Northstar.load.js"; s.onload = res; s.onerror = rej;
          document.head.appendChild(s);
        });
      }
      onProg("Компиляция northstar_api.wasm…", 25);
      return window.loadNorthstar({
        northstarUrl: "/engine/Northstar.min.js",
        apiJsUrl: "/engine/northstar_api.min.js",
        wasmUrl: "/engine/northstar_api.wasm",
      });
    })().catch(e => { nsPromise = null; throw e; });
    return nsPromise;
  }

  // --- 3D Viewer ---
  const viewer3D = {
    NS: null, running: false, starting: false, sceneEstablished: false,
    showSeats: true, editMode: false, selectedFid: "", gizmoMode: "TRANSLATE",
    scale: 1, lastSceneData: null, customRoom: false,
    roomFurnis: [], localFurnis: [], furniSeq: 0,
    inhabited: {}, inhabitedAsset: {}, labelNodes: {}, _spawnTimer: null,
    canvas: null, gl: null, net: null, pTimer: null, fTimer: null,
    session: null, policy: null, cursorDel: null, gesture: null, ro: null,

    setProg(txt, pct) {
      const box = $("progress");
      if (pct === null) { box.classList.remove("open"); return; }
      box.classList.add("open");
      $("progress-text").textContent = txt;
      $("progress-fill").style.width = Math.max(0, Math.min(100, pct)) + "%";
    },

    updateUI() {
      $("start3d-btn").disabled = !connected || this.running || this.starting;
      $("idle").classList.toggle("hidden", this.running || this.starting);
      const show = this.running ? "inline-flex" : "none";
      $("focus-btn").style.display = show;
      $("seats-btn").style.display = show;
      $("edit-btn").style.display = show;
      $("stop3d-btn").style.display = show;
      if (!this.running) $("edit-bar").classList.remove("open");
      if (!connected) $("idle-sub").textContent = "Откройте ☰ → «⚙ Вход», чтобы войти в комнату.";
      else $("idle-sub").textContent = `Комната ${roomId} готова. Нажмите «Запустить 3D».`;
    },

    rebuildFurniSelect() {
      const sel = $("edit-furni-sel");
      const prev = this.selectedFid;
      sel.innerHTML = '<option value="">— Мебель / Поза —</option>';
      for (const f of this.roomFurnis) {
        const opt = document.createElement("option");
        opt.value = f.fid;
        opt.textContent = (f.isPose ? "🕺 " : "🪑 ") + f.label;
        sel.appendChild(opt);
      }
      if (prev && this.roomFurnis.some(f => f.fid === prev)) sel.value = prev;
    },

    async start() {
      if (this.running || this.starting || !connected) return;
      this.starting = true; this.sceneEstablished = false;
      this.inhabited = {}; this.inhabitedAsset = {};
      clearTimeout(this._spawnTimer); this._spawnTimer = null;
      this.updateUI();
      try {
        this.setProg("Загрузка сцены…", 5);
        const sd = await (await fetch("/api/scene3d", { cache: "no-store" })).json();
        if (!sd.ok) throw new Error(sd.error);
        this.lastSceneData = sd;
        if (sd.current_outfit?.pids?.length && !activePids[myUid]) {
          activePids[myUid] = [...sd.current_outfit.pids];
        }
        this.roomFurnis = (sd.scene_spec.furnitureSpecs || []).map(s => ({
          fid: String(s.instanceId),
          label: (s.isPoseProduct ? "Поза #" : "Мебель #") + s.instanceId,
          isPose: !!s.isPoseProduct,
        }));
        this.rebuildFurniSelect();

        this.NS = await loadNS((t, p) => this.setProg(t, p));
        if (!this.starting) return;

        const mode = $("scale-sel").value;
        this.scale = mode === "auto" ? Math.min(window.devicePixelRatio || 1, 2) : (parseFloat(mode) || 1);

        const host = $("canvas-host"); host.innerHTML = "";
        const c = document.createElement("canvas");
        c.id = "ns-canvas-" + Date.now(); c.tabIndex = 0;
        host.appendChild(c); this.canvas = c;

        const NS = this.NS;
        this.net = new NS.XHRNetwork(ProxyXHR);
        this.pTimer = new NS.PreciseTimer();
        this.fTimer = new NS.RequestAnimationFrameTimer();
        const isMob = /Android|iPhone|iPad|iPod/i.test(navigator.userAgent);
        this.fTimer.setTargetFrameRate(isMob ? 30 : 60);

        this.gl = new NS.WebGL2(c.id);
        const gfx = new NS.WebGLGraphicsConduit(this.gl).deleteLater();
        const http = new NS.HttpConduit(this.net).deleteLater();
        const svc = NS.createServiceProvider(http.getForwarder().deleteLater(), this.pTimer, $("sound-cb").checked, false, true).deleteLater();
        const ui = new NS.UIReal(gfx.acquireGfxRenderer().deleteLater()).deleteLater();

        this.session = NS.Session3dAggregate.create(svc, ui, gfx, http, sd.polaris_url, 8, 8, this.scale, 0, 0, 1, 1);
        this.policy = this.session.acquirePolicyChat();
        this.policy.setEditBehaviorMode(NS.BehaviorMode.PREVIEW);

        const chatDel = NS.ChatDelegate.implement({
          changedPrimaryAvatarSeat: seat => {
            if (!seat) return;
            const fid = String(seat.furnitureInstanceId ?? "0");
            const num = Number(seat.seatNumber ?? 1);
            if (controlledUid === myUid) {
              apiPost("/api/action", { action: "change_seat", seat_furni_id: fid, seat_number: num });
            } else if (participants[controlledUid]) {
              participants[controlledUid].seat_furni_id = fid;
              participants[controlledUid].seat_number = num;
              this.upsertAvatar(participants[controlledUid], false);
              renderPeople();
            }
          },
          changedPreviewAvatarSeat: () => {},
          avatarSelected: () => {},
          updatedChatLabels: l => this._updateLabels(l),
          seatIconWasClicked: () => {},
          seatIconsWereDisplayed: () => {},
          changedPrimaryAvatarScreenVisibility: () => {},
          changedPrimaryAvatarScreenLocation: () => {},
          loaderStatsOutput: () => {},
          firstFrameRendered: () => {},
          videoIconWasClicked: () => {},
          modifiedFurniture: () => {},
          updatedFurniture: (fid, selected) => {
            if (!this.editMode) return;
            this.selectedFid = selected ? String(fid || "") : "";
            this._updateEditBar();
          },
        });
        this.policy.setChatDelegate(chatDel); chatDel.delete();

        this.cursorDel = NS.CursorDelegate.implement({
          changedCursor: cur => {
            if (this.canvas) this.canvas.style.cursor = (cur === NS.Cursor.POINTER || cur === NS.Cursor.CROSSHAIRS) ? "pointer" : "grab";
          }
        });
        this.policy.setCursorDelegate(this.cursorDel);
        this.gesture = new UnifiedGestureAdapter(c, this.session, this.scale);
        this.ro = new ResizeObserver(() => this.resize()); this.ro.observe(host);
        this.resize();

        this.fTimer.onUpdate(dt => {
          if (!this.session) return;
          try { this.session.tickByDeltaSeconds(dt); this.session.processCompletions(); } catch {}
        });
        this.fTimer.run();

        this.running = true; this.starting = false; this.updateUI();
        this._establish(sd.scene_spec, sd.avatar_lights);
      } catch (e) {
        appendChat({ ts: "--:--", kind: "error", text: "3D ошибка: " + e.message });
        this.stop();
      }
    },

    _establish(spec, avatarLights) {
      const NS = this.NS, isMob = /Android|iPhone|iPad|iPod/i.test(navigator.userAgent);
      const pCfg = new NS.PolicyConfig().deleteLater();
      pCfg.setQualityDesktopHigh();
      pCfg.setColorBackground(0.06, 0.07, 0.1, 1.0);
      pCfg.useAntiAlias = false;
      pCfg.disallowUseOfLightsOnAvatars = !avatarLights;
      if (pCfg.setUseTeSe) pCfg.setUseTeSe(true);
      if (pCfg.setAllowCompressionEtc2) pCfg.setAllowCompressionEtc2(true);

      const cCfg = new NS.ChatConfig().deleteLater();
      cCfg.moderateTextureDemand = isMob; cCfg.useAntiAlias = false;
      cCfg.enableStudioCameraSetup = true; cCfg.seatSelectorScale = isMob ? 1.15 : 1.0;

      const joinAll = () => {
        if (this.sceneEstablished || !this.running) return;
        this.sceneEstablished = true;
        const nakedUrl = this.lastSceneData?.naked_asset_url || "";
        for (const p of Object.values(participants)) {
          if (p.uid === myUid && !customLooks[myUid] && nakedUrl) {
            // Двухфазный спавн в 3D: сначала чистый PID 191, затем через 1.5с текущий аутфит
            this.upsertAvatar(p, p.uid === controlledUid, nakedUrl);
            clearTimeout(this._spawnTimer);
            this._spawnTimer = setTimeout(() => {
              this._spawnTimer = null;
              if (!this.running || !this.sceneEstablished || customLooks[myUid]) return;
              const me = participants[myUid];
              if (me) {
                const realUrl = this.lastSceneData?.current_outfit?.asset_url || me.asset_url;
                if (realUrl) me.asset_url = realUrl;
                this.upsertAvatar(me, false);
              }
              refreshAvatarDetails(true);
            }, 1500);
          } else {
            this.upsertAvatar(p, p.uid === controlledUid);
          }
        }
        refreshAvatarDetails(true);
      };

      const comp = NS.LoadCompletion.implement({
        onProgress: p => this.setProg(`Загрузка 3D: ${Math.round((p || 0) * 100)}%`, 40 + (p || 0) * 60),
        onRoomReady: joinAll,
        onCriticalAssetsReady: joinAll,
        onAllActionsReady: () => {},
        onAllAssetsFinished: () => { joinAll(); this.setProg("", null); },
        onCriticalAssetFailure: (c, s, sum) => { appendChat({ ts: "--:--", kind: "error", text: "3D asset: " + sum }); this.setProg("", null); },
        onNonCriticalAssetFailure: () => {},
      }).deleteLater();

      this.policy.establishScene(spec, pCfg, cCfg, comp);
      this.policy.setSeatSelectorsEnabled(this.editMode ? false : this.showSeats);
    },

    resize() {
      if (!this.canvas || !this.session) return;
      const host = $("canvas-host"), w = host.clientWidth, h = host.clientHeight;
      if (w <= 0 || h <= 0) return;
      this.canvas.width = Math.round(w * this.scale);
      this.canvas.height = Math.round(h * this.scale);
      try { this.session.setCanvasSize(w, h, this.scale, w, h, 0, 0, 1, 1); } catch {}
    },

    upsertAvatar(p, moveCam = false, overrideAssetUrl = "") {
      if (!this.running || !this.policy || !this.NS || !this.sceneEstablished || !p) return;
      const cid = String(p.uid);
      const assetUrl = overrideAssetUrl || customLooks[cid] || p.asset_url;
      if (!assetUrl) return;
      const role = cid === controlledUid ? this.NS.OptionAvatarRole.PRIMARY : this.NS.OptionAvatarRole.OTHER;
      const seat = { furnitureInstanceId: String(p.seat_furni_id ?? "0"), seatNumber: Number(p.seat_number ?? 1) };
      const key = `${assetUrl}|${seat.furnitureInstanceId}|${seat.seatNumber}|${role === this.NS.OptionAvatarRole.PRIMARY}`;
      if (this.inhabited[cid] === key) return;
      const prevAsset = this.inhabitedAsset[cid];
      this.inhabited[cid] = key;
      if (prevAsset && prevAsset !== assetUrl) {
        try { this.policy.vacateAvatar(cid); } catch {}
      }
      this.inhabitedAsset[cid] = assetUrl;
      const comp = this.NS.AsyncCompletion.implement({ onSuccess: () => {}, onFailure: () => {} }).deleteLater();
      try { this.policy.inhabitAvatar(cid, assetUrl, seat, role, !!moveCam, comp); } catch {}
    },

    removeAvatar(uid) {
      delete this.inhabited[uid];
      delete this.inhabitedAsset[uid];
      try { this.policy?.vacateAvatar(String(uid)); } catch {}
      if (this.labelNodes[uid]) { this.labelNodes[uid].remove(); delete this.labelNodes[uid]; }
    },

    playTrigger(uid, trig) {
      if (!this.running || !this.policy || !this.NS || !this.inhabited[uid]) return;
      try {
        const comp = this.NS.AsyncCompletionLoad.implement({
          onStartLoad:()=>{}, onLoadSuccess:()=>{}, onLoadFailure:()=>{}, onSuccess:()=>{}, onFailure:()=>{}
        }).deleteLater();
        this.policy.playTriggerActionOnParticipant(String(uid), trig.toLowerCase(), comp);
      } catch {}
    },

    focusAvatar(uid) {
      try { this.policy?.focusOnAvatar(String(uid || controlledUid || myUid), true); } catch {}
    },

    toggleEditMode() {
      if (!this.running || !this.policy || !this.NS) return;
      this.editMode = !this.editMode;
      $("edit-btn").classList.toggle("active", this.editMode);
      $("edit-bar").classList.toggle("open", this.editMode);
      try {
        this.policy.setEditBehaviorMode(
          this.editMode ? this.NS.BehaviorMode.EDIT : this.NS.BehaviorMode.PREVIEW
        );
        const seatsVis = this.editMode ? false : this.showSeats;
        this.policy.setSeatSelectorsEnabled(seatsVis);
        $("seats-btn").classList.toggle("active", seatsVis);
        if (this.editMode) {
          this.setGizmo(this.gizmoMode);
        } else {
          this.selectedFid = "";
          this.policy.setGizmoMode?.(this.NS.GizmoMode.DISABLED);
        }
      } catch (e) {
        appendChat({ ts: "--:--", kind: "error", text: "Редактор: " + e.message });
      }
      this._updateEditBar();
    },

    selectFurniture(fid) {
      this.selectedFid = String(fid || "");
      if (this.policy && this.selectedFid) {
        try { this.policy.selectFurnitureItem?.(this.selectedFid); } catch {}
        try { this.policy.focusOnFurniture?.(this.selectedFid); } catch {}
        this.setGizmo(this.gizmoMode);
      }
      this._updateEditBar();
    },

    setGizmo(modeName) {
      this.gizmoMode = modeName;
      document.querySelectorAll("#edit-bar [data-gizmo]").forEach(b => {
        b.classList.toggle("active", b.dataset.gizmo === modeName);
      });
      if (!this.policy || !this.NS || !this.editMode) return;
      try {
        const gm = this.NS.GizmoMode?.[modeName];
        if (gm !== undefined) this.policy.setGizmoMode?.(gm);
      } catch {}
    },

    _updateEditBar() {
      let fid = this.selectedFid;
      if (!fid && this.editMode && this.policy?.getSelectedFurnitureItemId) {
        try { fid = String(this.policy.getSelectedFurnitureItemId() || ""); } catch {}
      }
      this.selectedFid = fid;
      const has = !!fid && fid !== "0";
      $("edit-furni-sel").value = has ? fid : "";
      $("edit-focus-btn").disabled = !has;
      $("edit-reset-btn").disabled = !has;
      $("edit-del-btn").disabled = !has;
    },

    focusSelectedFurniture() {
      if (!this.selectedFid || !this.policy) return;
      try { this.policy.focusOnFurniture(this.selectedFid); } catch {}
    },

    resetSelectedFurniture() {
      if (!this.selectedFid || !this.policy) return;
      try {
        const p = this.policy.getParentFurnitureAttachmentNode(this.selectedFid);
        this.policy.modifyFurnitureItem(
          "UNDO/REDO", this.selectedFid, p.fid || "", p.fan || "",
          p.fid || "", p.fan || "", [0, 0, 0, 1], [0, 0, 0, 0], 1
        );
      } catch {}
    },

    deleteSelectedFurniture() {
      if (!this.selectedFid || !this.policy || !this.NS) return;
      const fid = this.selectedFid;
      try {
        const cb = this.NS.AsyncResultParticipantOnSeatList.implement({
          onSuccess: () => {}, onFailure: () => {}
        }).deleteLater();
        this.policy.removeFurnitureItem(fid, cb);
        this.localFurnis = this.localFurnis.filter(x => x !== fid);
        this.roomFurnis = this.roomFurnis.filter(x => x.fid !== fid);
        this.selectedFid = "";
        this.rebuildFurniSelect();
        this._updateEditBar();
      } catch {}
    },

    addLocalFurniture(prod) {
      if (!this.policy || !this.NS) return;
      const fid = "loc-f-" + (++this.furniSeq);
      let node = "";
      try { node = this.policy.getNearestTargetFurnitureNodeIdWithoutAsset(prod.asset_url) || ""; } catch {}
      if (!node) node = "furniture.Floor.01";
      const comp = this.NS.AsyncCompletion.implement({ onSuccess: () => {}, onFailure: () => {} }).deleteLater();
      this.policy.addFurnitureItem(prod.asset_url, fid, "", node, Number(prod.category_id || 0), null, false, false, true, true, comp);
      this.localFurnis.push(fid);
      this.roomFurnis.unshift({ fid, label: prod.name || ("#" + prod.pid), isPose: true });
      this.rebuildFurniSelect();
    },

    clearLocalFurniture() {
      if (!this.policy || !this.NS) return;
      for (const fid of this.localFurnis) {
        try {
          const cb = this.NS.AsyncResultParticipantOnSeatList.implement({ onSuccess:()=>{}, onFailure:()=>{} }).deleteLater();
          this.policy.removeFurnitureItem(fid, cb);
        } catch {}
      }
      this.roomFurnis = this.roomFurnis.filter(x => !this.localFurnis.includes(x.fid));
      this.localFurnis = [];
      this.rebuildFurniSelect();
    },

    swapRoomShell(roomAssetUrl, label) {
      if (!this.lastSceneData || !this.policy) return;
      clearTimeout(this._spawnTimer); this._spawnTimer = null;
      this.sceneEstablished = false; this.inhabited = {}; this.inhabitedAsset = {};
      this.localFurnis = []; this.roomFurnis = []; this.customRoom = true;
      this.rebuildFurniSelect();
      const spec = { ...this.lastSceneData.scene_spec, roomAssetUrl, furnitureSpecs: [], participantSpecs: [] };
      this._establish(spec, this.lastSceneData.avatar_lights);
    },

    restoreOriginalRoom() {
      if (!this.customRoom || !this.lastSceneData || !this.policy) return;
      clearTimeout(this._spawnTimer); this._spawnTimer = null;
      this.sceneEstablished = false; this.inhabited = {}; this.inhabitedAsset = {};
      this.localFurnis = []; this.customRoom = false;
      this.roomFurnis = (this.lastSceneData.scene_spec.furnitureSpecs || []).map(s => ({
        fid: String(s.instanceId),
        label: (s.isPoseProduct ? "Поза #" : "Мебель #") + s.instanceId,
        isPose: !!s.isPoseProduct,
      }));
      this.rebuildFurniSelect();
      this._establish(this.lastSceneData.scene_spec, this.lastSceneData.avatar_lights);
    },

    _updateLabels(labels) {
      const box = $("labels");
      if (!labels) return;
      const seen = new Set();
      for (const [cid, pos] of Object.entries(labels)) {
        seen.add(cid);
        let el = this.labelNodes[cid];
        if (!el) {
          el = document.createElement("div");
          box.appendChild(el); this.labelNodes[cid] = el;
        }
        el.className = "v-label" + (cid === controlledUid ? " active" : "");
        const p = participants[cid];
        el.textContent = p ? (p.dname || p.uname) : cid;
        const ok = pos && typeof pos.pixelX === "number" && pos.pixelX > -50 && pos.pixelY > -50 && (pos.relativeDepth === undefined || pos.relativeDepth > 0);
        el.style.display = ok ? "block" : "none";
        if (ok) { el.style.left = Math.round(pos.pixelX) + "px"; el.style.top = Math.round(pos.pixelY) + "px"; }
      }
      for (const cid of Object.keys(this.labelNodes)) {
        if (!seen.has(cid)) { this.labelNodes[cid].remove(); delete this.labelNodes[cid]; }
      }
    },

    stop() {
      clearTimeout(this._spawnTimer); this._spawnTimer = null;
      this.starting = false; this.running = false; this.sceneEstablished = false;
      this.editMode = false; this.selectedFid = "";
      $("edit-btn").classList.remove("active");
      $("edit-bar").classList.remove("open");
      $("seats-btn").classList.toggle("active", this.showSeats);
      this.inhabited = {}; this.inhabitedAsset = {};
      this.localFurnis = []; this.roomFurnis = []; this.customRoom = false;
      try { this.ro?.disconnect(); } catch {}
      try { this.fTimer?.stop(); this.fTimer?.delete(); } catch {}
      try { this.gesture?.delete(); } catch {}
      try { this.policy?.delete(); } catch {}
      try { this.cursorDel?.delete(); } catch {}
      try { this.session?.delete(); } catch {}
      try { this.gl?.delete(); } catch {}
      try { this.net?.delete(); } catch {}
      try { this.pTimer?.delete(); } catch {}
      try { this.NS?.flushPendingDeletes?.(); } catch {}
      this.ro = this.fTimer = this.gesture = this.policy = this.cursorDel = this.session = this.gl = this.net = this.pTimer = this.canvas = null;
      $("canvas-host").innerHTML = ""; $("labels").innerHTML = ""; this.labelNodes = {};
      this.setProg("", null); this.updateUI();
    }
  };

  $("start3d-btn").addEventListener("click", () => viewer3D.start());
  $("stop3d-btn").addEventListener("click", () => viewer3D.stop());
  $("focus-btn").addEventListener("click", () => viewer3D.focusAvatar());
  $("seats-btn").addEventListener("click", () => {
    viewer3D.showSeats = !viewer3D.showSeats;
    $("seats-btn").classList.toggle("active", viewer3D.showSeats);
    try { viewer3D.policy?.setSeatSelectorsEnabled(viewer3D.showSeats); } catch {}
  });
  $("edit-btn").addEventListener("click", () => viewer3D.toggleEditMode());
  $("edit-furni-sel").addEventListener("change", () => viewer3D.selectFurniture($("edit-furni-sel").value));
  document.querySelectorAll("#edit-bar [data-gizmo]").forEach(btn => {
    btn.addEventListener("click", () => viewer3D.setGizmo(btn.dataset.gizmo));
  });
  $("edit-focus-btn").addEventListener("click", () => viewer3D.focusSelectedFurniture());
  $("edit-reset-btn").addEventListener("click", () => viewer3D.resetSelectedFurniture());
  $("edit-del-btn").addEventListener("click", () => viewer3D.deleteSelectedFurniture());

  // --- Чат, комната, логин ---
  function sendChat() {
    const inp = $("chat-input"), txt = inp.value.trim();
    if (!txt) return;
    inp.value = "";
    apiPost("/api/action", { action: "send_chat", text: txt });
  }
  $("chat-send").addEventListener("click", sendChat);
  $("chat-input").addEventListener("keydown", e => { if (e.key === "Enter") sendChat(); });

  $("enter-btn").addEventListener("click", () => {
    apiPost("/api/action", { action: "enter_room", room: $("room-input").value.trim() });
    toggleDrawer(false);
  });
  $("leave-btn").addEventListener("click", () => apiPost("/api/action", { action: "leave_room" }));
  $("login-btn").addEventListener("click", () => {
    $("auth-status").textContent = "Отправляю…";
    apiPost("/api/action", {
      action: "login",
      username: $("login-user").value.trim(),
      password: $("login-pass").value.trim(),
      twofa: $("login-2fa").value.trim(),
    });
  });

  function applyState(conn, rid) {
    const prev = roomId;
    connected = conn; roomId = rid || "";
    $("enter-btn").disabled = conn;
    $("leave-btn").disabled = !conn;
    $("drawer-room").textContent = conn ? `🟢 Комната ${rid}` : "⚪ Не в комнате";
    if (viewer3D.running && (!conn || (prev && rid !== prev))) viewer3D.stop();
    viewer3D.updateUI();
  }

  async function init() {
    const st = await (await fetch("/api/state", { cache: "no-store" })).json();
    myUid = st.user_id || "";
    if (!controlledUid) controlledUid = myUid;
    if (st.last_room) $("room-input").value = st.last_room;
    $("auth-status").textContent = st.auth_status || "";
    localOutfits = st.local_outfits || [];
    renderLocalOutfits();
    participants = st.participants || {};
    renderPeople(); updateTargetBadge();
    $("chat-feed").innerHTML = "";
    (st.chat_history || []).forEach(appendChat);
    applyState(!!st.connected, st.room_id);

    const es = new EventSource("/api/events");
    es.addEventListener("chat", e => appendChat(JSON.parse(e.data)));
    es.addEventListener("state", e => { const d = JSON.parse(e.data); applyState(!!d.connected, d.room_id); });
    es.addEventListener("auth", e => {
      const d = JSON.parse(e.data);
      $("auth-status").textContent = d.message || "";
      if (d.user_id) { myUid = d.user_id; if (!controlledUid) controlledUid = myUid; }
    });
    es.addEventListener("part_clear", () => {
      for (const uid of Object.keys(participants)) {
        if (!participants[uid].isNpc) {
          viewer3D.removeAvatar(uid);
          delete participants[uid];
          delete customLooks[uid];
          delete activePids[uid];
        }
      }
      renderPeople();
    });
    es.addEventListener("part_upsert", e => {
      const p = JSON.parse(e.data);
      participants[p.uid] = p;
      if (!controlledUid && p.uid === myUid) controlledUid = myUid;
      renderPeople(); updateTargetBadge();
      if (!(viewer3D._spawnTimer && p.uid === myUid)) {
        viewer3D.upsertAvatar(p, false);
      }
      if (p.uid === controlledUid && !customLooks[p.uid]) {
        delete activePids[p.uid];
        refreshAvatarDetails(true);
      }
    });
    es.addEventListener("part_remove", e => {
      const d = JSON.parse(e.data);
      delete participants[d.uid];
      delete customLooks[d.uid];
      delete activePids[d.uid];
      viewer3D.removeAvatar(d.uid);
      if (controlledUid === d.uid) setControlled(myUid);
      else renderPeople();
    });
    es.addEventListener("part_seat", e => {
      const d = JSON.parse(e.data);
      if (participants[d.uid]) {
        participants[d.uid].seat_furni_id = d.seat_furni_id;
        participants[d.uid].seat_number = d.seat_number;
        if (!(viewer3D._spawnTimer && d.uid === myUid)) {
          viewer3D.upsertAvatar(participants[d.uid], false);
        }
        renderPeople();
      }
    });
    es.addEventListener("part_trigger", e => {
      const d = JSON.parse(e.data);
      viewer3D.playTrigger(d.uid, d.trigger);
    });
  }

  window.addEventListener("beforeunload", () => viewer3D.stop());
  init();
})();
</script>
</body>
</html>
"""


class ReusableServer(ThreadingHTTPServer):
    allow_reuse_address = True
    daemon_threads = True


def run_server(port: int = DEFAULT_PORT):
    state = AppState()
    client = ImvuClient(state)
    proxy = AssetProxyCache()

    class Handler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def log_message(self, fmt, *args):
            pass

        def _send(self, code: int, ctype: str, body: bytes, extra: dict | None = None, cc: str = "no-store"):
            try:
                self.send_response(code)
                self.send_header("Content-Type", ctype)
                self.send_header("Content-Length", str(len(body)))
                self.send_header("Cache-Control", cc)
                if extra:
                    for k, v in extra.items():
                        if k.lower() not in ("content-type", "content-length", "cache-control"):
                            self.send_header(k, v)
                self.end_headers()
                self.wfile.write(body)
            except OSError:
                pass

        def _send_json(self, obj: dict, code: int = 200):
            self._send(code, "application/json; charset=utf-8", json.dumps(obj, ensure_ascii=False).encode("utf-8"))

        def _read_json(self) -> dict:
            n = int(self.headers.get("Content-Length", "0"))
            raw = self.rfile.read(n) if n > 0 else b"{}"
            return json.loads(raw.decode("utf-8"))

        def do_GET(self):
            parsed = urlparse(self.path)
            path = parsed.path
            if path in ("/", "/index.html"):
                self._send(200, "text/html; charset=utf-8", WEB_HTML.encode("utf-8"))
            elif path == "/api/state":
                self._send_json(state.snapshot())
            elif path == "/api/scene3d":
                self._send_json(client.fetch_scene3d_sync())
            elif path == "/api/imvu_outfits":
                self._send_json(client.fetch_imvu_outfits_sync())
            elif path == "/api/inventory":
                qs = parse_qs(parsed.query)
                start = _safe_int((qs.get("start") or ["0"])[0], 0)
                limit = _safe_int((qs.get("limit") or ["50"])[0], 50)
                next_u = (qs.get("next") or [""])[0]
                self._send_json(client.fetch_inventory_sync(start_index=start, limit=limit, next_url=next_u))
            elif path.startswith("/engine/"):
                code, mime, body = proxy.get_engine_file(path[len("/engine/"):])
                self._send(code, mime, body, cc="public, max-age=86400" if code == 200 else "no-store")
            elif path == "/api/proxy":
                qs = parse_qs(parsed.query)
                target = (qs.get("url") or [""])[0]
                acc = self.headers.get("X-Proxy-Accept") or self.headers.get("Accept", "")
                extra = {k: self.headers[k] for k in ("X-Mesh-Quality-Hint", "X-Imvu-Application") if self.headers.get(k)}
                code, hdrs, body = proxy.proxy_get(target, acc, extra)
                self._send(code, hdrs.get("Content-Type", "application/octet-stream"), body, extra=hdrs)
            elif path == "/api/events":
                try:
                    self.send_response(200)
                    self.send_header("Content-Type", "text/event-stream; charset=utf-8")
                    self.send_header("Cache-Control", "no-cache")
                    self.send_header("Connection", "keep-alive")
                    self.end_headers()
                except OSError:
                    return
                q = state.subscribe()
                try:
                    self.wfile.write(b": ok\n\n")
                    self.wfile.flush()
                    while True:
                        try:
                            item = q.get(timeout=15)
                        except queue.Empty:
                            self.wfile.write(b": ping\n\n")
                            self.wfile.flush()
                            continue
                        if item is None:
                            break
                        ev, payload = item
                        self.wfile.write(f"event: {ev}\ndata: {json.dumps(payload, ensure_ascii=False)}\n\n".encode("utf-8"))
                        self.wfile.flush()
                except OSError:
                    pass
                finally:
                    state.unsubscribe(q)
            else:
                self._send(404, "text/plain", b"Not Found")

        def do_POST(self):
            path = urlparse(self.path).path
            try:
                data = self._read_json()
            except Exception as e:
                self._send_json({"ok": False, "error": str(e)}, 400)
                return

            if path == "/api/action":
                act = data.get("action")
                if act == "enter_room":
                    client.enter_room(str(data.get("room", "")))
                elif act == "leave_room":
                    client.leave_room()
                elif act == "send_chat":
                    client.send_chat(str(data.get("text", "")))
                elif act == "send_trigger":
                    client.send_trigger(str(data.get("trigger", "")))
                elif act == "broadcast_outfit":
                    client.broadcast_outfit(data.get("pids") or [])
                elif act == "change_seat":
                    client.change_seat_async(str(data.get("seat_furni_id", "0")), _safe_int(data.get("seat_number", 1), 1))
                elif act == "login":
                    def _login():
                        kind, msg, cfg = sync_login(
                            str(data.get("username", "")).strip(),
                            str(data.get("password", "")).strip(),
                            str(data.get("twofa", "")).strip() or None,
                        )
                        uid = None
                        if cfg:
                            save_config(cfg)
                            client.config = cfg
                            uid = str(cfg["user_id"])
                        state.set_auth(kind, msg, uid)
                    threading.Thread(target=_login, daemon=True).start()
                self._send_json({"ok": True})

            elif path == "/api/tryon":
                add_pids = parse_product_ids(" ".join(str(x) for x in (data.get("add") or [])))
                rem_pids = parse_product_ids(" ".join(str(x) for x in (data.get("remove") or [])))
                res = client.try_on_sync(
                    add_pids,
                    gender=str(data.get("gender", "auto")),
                    target_uid=str(data.get("uid", "")),
                    replace=bool(data.get("replace", False)),
                    look_url=str(data.get("look_url", "")),
                    remove_pids=rem_pids or None,
                )
                self._send_json(res)

            elif path == "/api/avatar_info":
                self._send_json(client.fetch_avatar_info_sync(
                    str(data.get("asset_url", "")),
                    proxy,
                    uid=str(data.get("uid", "")),
                    known_pids=data.get("pids") or None,
                ))

            elif path == "/api/product3d":
                self._send_json(client.fetch_product_3d_sync(str(data.get("pid", ""))))

            elif path == "/api/local_outfits":
                items = load_local_outfits()
                op = data.get("op")
                if op == "add":
                    items.insert(0, {
                        "id": uuid.uuid4().hex[:8],
                        "name": str(data.get("name", "Набор")),
                        "pids": parse_product_ids(" ".join(str(x) for x in (data.get("pids") or []))),
                        "gender": str(data.get("gender", "auto")),
                        "kind": str(data.get("kind", "auto")),
                    })
                    save_local_outfits(items)
                elif op == "delete":
                    items = [x for x in items if x.get("id") != data.get("id")]
                    save_local_outfits(items)
                self._send_json({"ok": True, "items": items})
            else:
                self._send(404, "text/plain", b"Not Found")

    srv = ReusableServer(("0.0.0.0", port), Handler)
    local_ip = get_local_ip()
    print("IMVU 3D Web запущен:")
    print(f"  ПК:      http://127.0.0.1:{port}")
    print(f"  Телефон: http://{local_ip}:{port}")
    try:
        webbrowser.open(f"http://127.0.0.1:{port}")
    except Exception:
        pass
    try:
        srv.serve_forever()
    except KeyboardInterrupt:
        client.leave_room()
        srv.shutdown()


if __name__ == "__main__":
    if sys.platform == "win32":
        try:
            sys.stdout.reconfigure(encoding="utf-8")
        except Exception:
            pass
    run_server(DEFAULT_PORT)
