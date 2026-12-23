from __future__ import annotations

import asyncio
import base64
import hashlib
import gzip
import json
import queue
import re
import socket
import sys
import threading
import time
import secrets
import string
import uuid
import webbrowser
from collections import deque
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import parse_qs, unquote, urlparse
import classic_converter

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
AP_CONFIG_PATH = APP_DIR / "ap_config.json"
OUTFITS_PATH = APP_DIR / "outfits.json"
INVENTORY_CACHE_PATH = APP_DIR / "inventory_cache.json"
USERS_DIR = APP_DIR / "users"
KEYS_PATH = APP_DIR / "access_keys.json"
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


def load_config(path: Path = CONFIG_PATH) -> dict | None:
    if not path.exists():
        return None
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except Exception:
        return None


def save_config(cfg: dict, path: Path = CONFIG_PATH):
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(cfg, indent=2, ensure_ascii=False), encoding="utf-8")


def load_local_outfits(path: Path = OUTFITS_PATH) -> list[dict]:
    if not path.exists():
        return []
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
        return data if isinstance(data, list) else []
    except Exception:
        return []


def save_local_outfits(items: list[dict], path: Path = OUTFITS_PATH):
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(items, indent=2, ensure_ascii=False), encoding="utf-8")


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
    def __init__(self, config_path: Path = CONFIG_PATH, outfits_path: Path = OUTFITS_PATH):
        self._lock = threading.Lock()
        self.config_path = config_path
        self.outfits_path = outfits_path
        self.connected = False
        self.room_id = ""
        self.last_room = ""
        self.user_id = ""
        self.auth_status = ""
        self.chat_history: deque[dict] = deque(maxlen=300)
        self.participants: dict[str, dict] = {}
        self._clients: set[queue.Queue] = set()

        cfg = load_config(self.config_path)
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
                "local_outfits": load_local_outfits(self.outfits_path),
            }


class ImvuClient:
    def __init__(
        self,
        state: AppState,
        config_path: Path = CONFIG_PATH,
        inv_cache_path: Path = INVENTORY_CACHE_PATH,
        host_finder=None,
        room_hub=None,
        owner_id: str = "",
    ):
        self.state = state
        self.config_path = config_path
        self.inv_cache_path = inv_cache_path
        self._host_finder = host_finder
        self._room_hub = room_hub
        self.owner_id = owner_id
        self.ghost_mode: bool = False
        self._ghost_host: ImvuClient | None = None
        self._ghost_announced: bool = False
        self.loop = asyncio.new_event_loop()
        self.thread = threading.Thread(target=self.loop.run_forever, daemon=True)
        self.thread.start()
        self.ws = None
        self.op_id = 0
        self.is_connected = False
        self.is_running = False
        self.config: dict | None = load_config(self.config_path)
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
        self._last_outfit_log: dict[str, float] = {}

    def _schedule(self, coro):
        return asyncio.run_coroutine_threadsafe(coro, self.loop)

    def _next_op(self) -> int:
        self.op_id += 1
        return self.op_id

    def headers(self, extra: dict | None = None) -> dict:
        return build_api_headers(self.config, extra)

    def _ap_fallback_config(self) -> dict | None:
        my_uid = str((self.config or {}).get("user_id", ""))
        for cand_path in (AP_CONFIG_PATH, CONFIG_PATH):
            if cand_path == self.config_path:
                continue
            cfg = load_config(cand_path)
            if cfg and cfg.get("osCsid") and str(cfg.get("user_id", "")) != my_uid:
                return cfg
        return None

    def _ap_fallback_headers(self, extra: dict | None = None) -> dict | None:
        cfg = self._ap_fallback_config()
        if not cfg:
            return None
        return build_api_headers(cfg, extra)

    def enter_room(self, raw_room: str):
        room_id = parse_room_id(raw_room)
        if not room_id:
            self.state.add_chat("error", "Неверный ID комнаты (пример: 211802880-163).")
            return
        if self.is_running:
            self.leave_room()
        self.config = load_config(self.config_path)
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
        if not self.is_running and not self.ghost_mode:
            return
        was_ghost = self.ghost_mode
        rid = self.target_chat_id
        uid = str((self.config or {}).get("user_id", ""))
        self.is_running = False
        self.ghost_mode = False
        self._ghost_host = None
        if was_ghost:
            if self._ghost_announced and self._room_hub and rid and uid:
                self._ghost_announced = False
                self._room_hub.publish(rid, f"ghost:{self.owner_id}", {"kind": "ghost_leave", "uid": uid})
        else:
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
        if self.ghost_mode and self.is_connected and self.target_chat_id:
            self.state.add_chat("self", text)
            uid = str((self.config or {}).get("user_id", ""))
            me = self.user_cache.get(uid) or {}
            who = me.get("dname") or me.get("uname") or (f"ID:{uid}" if uid else "Ghost")
            if self._room_hub:
                self._room_hub.publish(self.target_chat_id, f"ghost:{self.owner_id}", {
                    "kind": "ghost_chat",
                    "uid": uid,
                    "who": f"👻 {who}",
                    "text": text,
                    "ts": datetime.now().strftime("%H:%M"),
                })
            return
        if not self.is_connected or not self.target_imq_queue:
            self.state.add_chat("error", "Вы не в комнате.")
            return
        self._schedule(self._send_chat_async(text))

    def send_trigger(self, trig: str):
        trig = (trig or "").strip()
        if not trig or self.ghost_mode or not self.is_connected or not self.target_imq_queue:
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
        if self.ghost_mode:
            uid = str(self.config["user_id"])
            self.my_seat_furni_id = str(seat_furni_id)
            self.my_seat_number = int(seat_number)
            if uid in self.user_cache:
                self.user_cache[uid]["seat_furni_id"] = str(seat_furni_id)
                self.user_cache[uid]["seat_number"] = int(seat_number)
            self.state.part_seat(uid, str(seat_furni_id), int(seat_number))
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
        self.config = self.config or load_config(self.config_path)
        if not self.config or not str(uid).isdigit():
            return out
        hdrs = self.headers({"Accept": "application/json; charset=utf-8", "Origin": "https://www.imvu.com"})

        av_url = f"https://api.imvu.com/avatar/avatar-{uid}"
        hdr_list = [hdrs]
        fb_hdrs = self._ap_fallback_headers({"Accept": "application/json; charset=utf-8", "Origin": "https://www.imvu.com"})
        if fb_hdrs:
            hdr_list.append(fb_hdrs)
        for req_h in hdr_list:
            try:
                r = requests.get(av_url, headers=req_h, timeout=10)
                if r.status_code == 200:
                    j = r.json()
                    denorm = j.get("denormalized") or {}
                    node = denorm.get(av_url) or denorm.get(j.get("id") or "") or next(iter(denorm.values()), {})
                    d = (node or {}).get("data") or {}
                    pids = extract_look_pids(j)
                    if len(pids) > len(out["pids"]):
                        out["pids"] = pids
                        out["asset_url"] = d.get("asset_url") or out["asset_url"]
                        out["legacy_message"] = d.get("legacy_message") or out["legacy_message"]
                        out["gender"] = (d.get("gender") or "").lower() or out["gender"]
                    if out["pids"] and req_h is hdrs and not fb_hdrs:
                        return out
            except Exception as e:
                print(f"[_fetch_avatar_record_sync] {av_url} error: {e}")
        if out["pids"]:
            return out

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
        self.config = self.config or load_config(self.config_path)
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
        if self.ghost_mode and self._ghost_host:
            res = self._ghost_host.fetch_scene3d_sync()
            if not res.get("ok"):
                return res
            my_uid = str(self.config.get("user_id", ""))
            res = dict(res)
            res["my_uid"] = my_uid
            res["naked_asset_url"] = self._naked_asset_url or NAKED_ASSET_URL
            res["current_outfit"] = {
                "pids": list(self.my_outfit_pids),
                "original_pids": list(self.my_original_pids),
                "asset_url": self.my_outfit_asset_url,
            }
            parts = list(res.get("participants") or [])
            me = self.state.participants.get(my_uid) or self.user_cache.get(my_uid)
            if me and not any(str(x.get("uid")) == my_uid for x in parts):
                parts.append(dict(me))
            res["participants"] = parts
            return res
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
        self.config = self.config or load_config(self.config_path)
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

    def _parse_room_node(self, rid: str, rd: dict, fallback_img: str = "") -> dict:
        img = rd.get("image_url") or rd.get("rendered_image") or fallback_img or ""
        if img.startswith("//"):
            img = "https:" + img
        privacy = str(rd.get("privacy") or "").lower()
        rtype = str(rd.get("type") or "").lower()
        is_private = (privacy != "public") if privacy else (rtype != "listed")
        return {
            "room_id": rid,
            "name": rd.get("name") or f"Комната {rid}",
            "owner": rd.get("owner_avatarname") or "",
            "image": img,
            "occupancy": _safe_int(rd.get("occupancy", 0), 0),
            "capacity": _safe_int(rd.get("capacity", 10), 10),
            "language": (rd.get("language_code") or "").upper(),
            "rating": rd.get("content_rating") or ("AP" if rd.get("is_ap") else "GA"),
            "is_private": is_private,
            "privacy": privacy or ("private" if is_private else "public"),
        }

    def _extract_rooms_collection(self, j: dict, fallback_url: str = "") -> tuple[list[dict], str]:
        denorm = j.get("denormalized") or {}
        col = denorm.get(j.get("id") or fallback_url)
        if not col:
            col = next(
                (v for v in denorm.values() if isinstance(v, dict) and isinstance((v.get("data") or {}).get("items"), list)),
                None,
            )
        rooms: list[dict] = []
        seen: set[str] = set()
        if col:
            for edge_url in (col.get("data") or {}).get("items") or []:
                node = denorm.get(edge_url) or {}
                ref = (node.get("relations") or {}).get("ref") or edge_url
                rd = (denorm.get(ref) or {}).get("data") or {}
                m = re.search(r"room-(\d+-\d+)", str(ref)) or re.search(r"room-(\d+-\d+)", str(edge_url))
                if not m:
                    continue
                rid = m.group(1)
                if rid in seen or not rd:
                    continue
                seen.add(rid)
                rooms.append(self._parse_room_node(rid, rd))
            rels = col.get("relations")
            nxt = rels.get("next") if isinstance(rels, dict) else ""
        else:
            nxt = ""
        if not rooms:
            for k, v in denorm.items():
                if not isinstance(v, dict):
                    continue
                m = re.search(r"/room/room-(\d+-\d+)$", str(k))
                if m and m.group(1) not in seen and v.get("data"):
                    seen.add(m.group(1))
                    rooms.append(self._parse_room_node(m.group(1), v["data"]))
        if nxt and nxt.startswith("/"):
            nxt = "https://api.imvu.com" + nxt
        return rooms, nxt or ""

    def fetch_friends_sync(self) -> dict:
        self.config = self.config or load_config(self.config_path)
        if not self.config:
            return {"ok": False, "error": "Нет авторизации."}
        uid = str(self.config.get("user_id", ""))
        hdrs = self.headers({
            "Accept": "application/json; charset=utf-8",
            "Origin": "https://www.imvu.com",
            "Referer": "https://www.imvu.com/",
        })
        base = f"https://api.imvu.com/user/user-{uid}"
        friends: list[dict] = []
        seen: set[str] = set()

        for url, params in (
            (f"{base}/friends", {"limit": 100}),
            (f"{base}/online_friends", {"limit": 100}),
        ):
            try:
                r = requests.get(url, params=params, headers=hdrs, timeout=12)
                if r.status_code != 200:
                    continue
                j = r.json()
                denorm = j.get("denormalized") or {}
                for k, v in denorm.items():
                    if not isinstance(v, dict):
                        continue
                    data = v.get("data") or {}
                    m = re.search(r"/user/user-(\d+)$", str(k))
                    if not m:
                        continue
                    fuid = m.group(1)
                    if fuid == uid or fuid in seen:
                        continue
                    name = data.get("avatarname") or data.get("display_name") or data.get("username")
                    if not name:
                        continue
                    seen.add(fuid)
                    avatar = data.get("avatar_image") or data.get("portrait_url") or data.get("image_url") or ""
                    if avatar.startswith("//"):
                        avatar = "https:" + avatar
                    online = bool(
                        data.get("online")
                        or data.get("is_online")
                        or str(data.get("presence") or "").lower() in ("online", "available", "in_room", "chat")
                    )
                    room_ref = str((v.get("relations") or {}).get("current_room") or data.get("room_id") or "")
                    m_room = re.search(r"room-(\d+-\d+)", room_ref)
                    friends.append({
                        "uid": fuid,
                        "name": str(name),
                        "avatar": avatar,
                        "online": online,
                        "room_id": m_room.group(1) if m_room else "",
                        "status": str(data.get("status_message") or data.get("presence") or ""),
                    })
            except Exception:
                pass

        # Дополнительно подтягиваем комнаты друзей из room_list-friends, если есть
        try:
            rf = requests.get(f"https://api.imvu.com/room_list/room_list-{uid}-friends/rooms", params={"limit": 50}, headers=hdrs, timeout=10)
            if rf.status_code == 200:
                rooms, _ = self._extract_rooms_collection(rf.json(), rf.url)
                by_owner = {str(r.get("owner") or "").lower(): r for r in rooms if r.get("owner")}
                for fr in friends:
                    rm = by_owner.get(fr["name"].lower())
                    if rm:
                        fr["online"] = True
                        if not fr["room_id"]:
                            fr["room_id"] = rm["room_id"]
        except Exception:
            pass

        friends.sort(key=lambda x: (not x["online"], x["name"].lower()))
        return {"ok": True, "friends": friends, "online_count": sum(1 for x in friends if x["online"])}

    def fetch_rooms_sync(self, tab: str = "public", query: str = "", lang: str = "", next_url: str = "") -> dict:
        self.config = self.config or load_config(self.config_path)
        if not self.config:
            return {"ok": False, "error": "Нет авторизации."}
        uid = str(self.config.get("user_id", ""))
        hdrs = self.headers({
            "Accept": "application/json; charset=utf-8",
            "Origin": "https://www.imvu.com",
            "Referer": "https://www.imvu.com/",
        })
        base = f"https://api.imvu.com/user/user-{uid}"
        rl_base = f"https://api.imvu.com/room_list/room_list-{uid}"
        tab = (tab or "public").lower()

        try:
            if tab == "my":
                rooms_map: dict[str, dict] = {}
                for rtype in ("inventory", "listed", "shared"):
                    u = f"{base}/my_rooms"
                    prm = {"type": rtype, "limit": 50}
                    seen_u: set[str] = set()
                    pages = 0
                    while u and u not in seen_u and pages < 6:
                        seen_u.add(u)
                        pages += 1
                        try:
                            r = requests.get(u, params=prm, headers=hdrs, timeout=12)
                            prm = None
                            if r.status_code != 200:
                                break
                            found, nxt = self._extract_rooms_collection(r.json(), r.url)
                            for rm in found:
                                rooms_map[rm["room_id"]] = rm
                            u = nxt
                        except Exception:
                            break
                items = list(rooms_map.values())
                items.sort(key=lambda x: (not x["is_private"], -x["occupancy"], x["name"].lower()))
                return {"ok": True, "rooms": items, "next_url": ""}

            allowed_next = (base + "/", rl_base + "-")
            if next_url and next_url.startswith(allowed_next):
                r = requests.get(next_url, headers=hdrs, timeout=12)
                if r.status_code != 200:
                    return {"ok": False, "error": f"HTTP {r.status_code}"}
                rooms, nxt = self._extract_rooms_collection(r.json(), next_url)
                return {"ok": True, "rooms": rooms, "next_url": nxt}

            if tab == "recent":
                for u in (f"{rl_base}-recent/rooms", f"{base}/recent_rooms"):
                    r = requests.get(u, params={"limit": 25}, headers=hdrs, timeout=12)
                    if r.status_code == 200:
                        rooms, nxt = self._extract_rooms_collection(r.json(), r.url)
                        if rooms:
                            return {"ok": True, "rooms": rooms, "next_url": nxt}
                return {"ok": True, "rooms": [], "next_url": ""}

            if tab == "fav":
                for u in (f"{rl_base}-favorite/rooms", f"{base}/favorite_rooms"):
                    r = requests.get(u, params={"limit": 25}, headers=hdrs, timeout=12)
                    if r.status_code == 200:
                        rooms, nxt = self._extract_rooms_collection(r.json(), r.url)
                        if rooms:
                            return {"ok": True, "rooms": rooms, "next_url": nxt}
                return {"ok": True, "rooms": [], "next_url": ""}

            # Публичные комнаты и поиск
            params: dict[str, object] = {"limit": 25}
            q_clean = query.strip()
            l_clean = lang.strip().lower()
            if q_clean:
                params["filter_text"] = q_clean
            if l_clean:
                params["language"] = l_clean

            r = requests.get(f"{base}/filtered_rooms", params=params, headers=hdrs, timeout=12)
            if r.status_code == 200:
                rooms, nxt = self._extract_rooms_collection(r.json(), r.url)
                if rooms:
                    return {"ok": True, "rooms": rooms, "next_url": nxt}

            # Фолбэк на room_list (explore / feature / recommendation), если filtered_rooms временно пуст
            fb_rooms: list[dict] = []
            seen_ids: set[str] = set()
            fb_next = ""
            for slug in ("explore", "feature", "recommendation"):
                rf = requests.get(f"{rl_base}-{slug}/rooms", params={"limit": 25}, headers=hdrs, timeout=12)
                if rf.status_code == 200:
                    found, nxt = self._extract_rooms_collection(rf.json(), rf.url)
                    for rm in found:
                        if rm["room_id"] not in seen_ids:
                            seen_ids.add(rm["room_id"])
                            fb_rooms.append(rm)
                    if not fb_next and nxt:
                        fb_next = nxt
                    if len(fb_rooms) >= 25:
                        break

            filtered_fb = fb_rooms
            if l_clean:
                by_lang = [x for x in filtered_fb if (x.get("language") or "").lower() == l_clean]
                if by_lang:
                    filtered_fb = by_lang
            if q_clean:
                ql = q_clean.lower()
                filtered_fb = [
                    x for x in filtered_fb
                    if ql in (x.get("name") or "").lower()
                    or ql in (x.get("owner") or "").lower()
                    or ql in (x.get("room_id") or "")
                ]

            note = "IMVU ограничил поиск, показан список Explore" if fb_rooms else ""
            return {"ok": True, "rooms": filtered_fb, "next_url": "" if (q_clean or l_clean) else fb_next, "note": note}
        except Exception as e:
            return {"ok": False, "error": str(e)}

    def fetch_inventory_sync(self, force: bool = False) -> dict:
        self.config = self.config or load_config(self.config_path)
        if not self.config:
            return {"ok": False, "error": "Нет авторизации."}
        uid = str(self.config.get("user_id", ""))

        if not force and self.inv_cache_path.is_file():
            try:
                cached = json.loads(self.inv_cache_path.read_text(encoding="utf-8"))
                if str(cached.get("user_id", "")) == uid and isinstance(cached.get("items"), list):
                    for it in cached["items"]:
                        pid = str(it.get("pid", ""))
                        if pid:
                            self._prod_meta_cache[pid] = {
                                "pid": pid,
                                "name": it.get("name") or f"#{pid}",
                                "image": it.get("image") or "",
                            }
                    return {"ok": True, "items": cached["items"], "cached": True}
            except Exception:
                pass

        hdrs = self.headers({"Accept": "application/json; charset=utf-8", "Origin": "https://www.imvu.com"})
        next_url = f"https://api.imvu.com/user/user-{uid}/inventory?start_index=0&limit=50"
        items: list[dict] = []
        seen_pids: set[str] = set()
        visited_urls: set[str] = set()
        pages = 0

        try:
            while next_url and next_url not in visited_urls and pages < 200:
                visited_urls.add(next_url)
                pages += 1
                r = requests.get(next_url, headers=hdrs, timeout=20)
                if r.status_code != 200:
                    if items:
                        break
                    return {"ok": False, "error": f"HTTP {r.status_code}"}
                j = r.json()
                denorm = j.get("denormalized") or {}
                col = denorm.get(j.get("id") or next_url)
                if not col:
                    col = next(
                        (v for v in denorm.values() if isinstance(v, dict) and isinstance((v.get("data") or {}).get("items"), list)),
                        None,
                    )
                if not col:
                    break

                for edge_url in (col.get("data") or {}).get("items") or []:
                    ref = (denorm.get(edge_url) or {}).get("relations", {}).get("ref", "")
                    pd = (denorm.get(ref) or {}).get("data") or {}
                    pid = str(pd.get("product_id") or "").strip()
                    if not pid or pid in seen_pids:
                        continue
                    seen_pids.add(pid)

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
                nxt = rels.get("next") if isinstance(rels, dict) else ""
                if nxt and nxt.startswith("/"):
                    nxt = "https://api.imvu.com" + nxt
                next_url = nxt or ""

            try:
                tmp = self.inv_cache_path.with_suffix(".tmp")
                tmp.write_text(
                    json.dumps({"user_id": uid, "items": items, "updated_at": datetime.now().isoformat()}, ensure_ascii=False),
                    encoding="utf-8",
                )
                tmp.replace(self.inv_cache_path)
            except Exception:
                pass
            return {"ok": True, "items": items, "cached": False}
        except Exception as e:
            return {"ok": False, "error": str(e)}

    def try_on_sync(self, add_pids: list[str], gender: str = "auto",
                    target_uid: str = "", replace: bool = False,
                    look_url: str = "", remove_pids: list[str] | None = None) -> dict:
        self.config = self.config or load_config(self.config_path)
        if not self.config:
            return {"ok": False, "error": "Нет авторизации."}
        uid = str(target_uid or self.config.get("user_id", "")).strip()
        hdrs = self.headers({"Accept": "application/json; charset=utf-8", "Origin": "https://www.imvu.com"})

        fb_hdrs = self._ap_fallback_headers({"Accept": "application/json; charset=utf-8", "Origin": "https://www.imvu.com"})

        def _fetch_look(req_url: str, req_h: dict) -> tuple[str, list[str], int]:
            try:
                r = requests.get(req_url, headers=req_h, timeout=12)
                if r.status_code != 200:
                    print(f"[try_on /look/] HTTP {r.status_code} | {r.url} | {r.text[:200]}")
                    return "", [], r.status_code
                j = r.json()
                a_url = j.get("assetURL") or ""
                if not a_url:
                    for v in (j.get("denormalized") or {}).values():
                        if isinstance(v, dict) and v.get("data", {}).get("asset_url"):
                            a_url = v["data"]["asset_url"]
                            break
                return a_url, extract_look_pids(j), 200
            except Exception as e:
                print(f"[try_on /look/] error: {e}")
                return "", [], 0

        def _with_classic(a_url: str, got: list[str]) -> dict:
            final_pids = list(got or [])
            rem_set = {str(x).strip() for x in (remove_pids or []) if str(x).strip()}
            fc_env = __import__("os").environ.get("FORCE_CLASSIC", "").strip().lower()
            fc_set = {x.strip() for x in fc_env.split(",") if x.strip()}
            got_set = set(final_pids)
            missing = [str(x).strip() for x in (add_pids or []) if str(x).strip() and str(x).strip() not in got_set and str(x).strip() not in rem_set]
            av_pids: list[str] = []
            for x in list(final_pids) + missing:
                sp = str(x).strip()
                if not sp.isdigit() or sp in av_pids or sp in rem_set:
                    continue
                want = (sp in missing) or (fc_env in ("1", "all", "true")) or (sp in fc_set)
                if want:
                    pkg = classic_converter.build_classic_product(sp)
                    if pkg and pkg.get("kind") == "avatar":
                        av_pids.append(sp)
                        if sp not in got_set:
                            final_pids.append(sp)
                            got_set.add(sp)
            if av_pids:
                a_url = classic_converter.build_hybrid_avatar_manifest(a_url, av_pids)
            return {"ok": True, "asset_url": a_url, "pids": final_pids}

        # 1. Прямая сборка точного состава через GET /look/<pids> (AP-донор в приоритете, чтобы IMVU не вырезал AP)
        if replace and (look_url or add_pids):
            clean_url = (
                look_url if (look_url and "api.imvu.com/look/" in look_url)
                else f"https://api.imvu.com/look/{','.join(add_pids)}"
            )
            hdr_order = ([("donor", fb_hdrs), ("self", hdrs)] if fb_hdrs else [("self", hdrs)])
            for tag, req_h in hdr_order:
                asset_url, extracted, code = _fetch_look(clean_url, req_h)
                if asset_url:
                    print(f"[try_on /look/] OK ({tag}): got {len(extracted)}/{len(add_pids)} pids", flush=True)
                    return {"ok": True, "asset_url": asset_url, "pids": extracted or list(add_pids)}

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
        best_res = None
        for req_h in ([fb_hdrs, hdrs] if fb_hdrs else [hdrs]):
            for base_url in urls:
                try:
                    r = requests.get(base_url, params=params, headers=req_h, timeout=12)
                    if r.status_code != 200:
                        last_err = f"HTTP {r.status_code} | {r.url}"
                        print(f"[try_on look_model] {last_err} | {r.text[:200]}")
                        continue
                    j = r.json()
                    for v in (j.get("denormalized") or {}).values():
                        if isinstance(v, dict) and v.get("data", {}).get("asset_url"):
                            got_pids = extract_look_pids(j)
                            cand = {"ok": True, "asset_url": v["data"]["asset_url"], "pids": got_pids}
                            missing_lm = [p for p in add_pids if got_pids and p not in got_pids]
                            if not missing_lm or req_h is fb_hdrs:
                                return _with_classic(cand["asset_url"], cand["pids"])
                            best_res = cand
                            break
                    if best_res is not None:
                        break
                except Exception as e:
                    last_err = str(e)
        if best_res is not None:
            return _with_classic(best_res["asset_url"], best_res["pids"])
        return {"ok": False, "error": last_err}

    def fetch_product_3d_sync(self, pid: str) -> dict:
        self.config = self.config or load_config(self.config_path)
        if not self.config:
            return {"ok": False, "error": "Нет авторизации."}
        pids = parse_product_ids(pid)
        if not pids:
            return {"ok": False, "error": "Некорректный ID."}
        pid = pids[0]
        base_extra = {"Accept": "application/json; charset=utf-8", "Origin": "https://www.imvu.com"}
        hdrs = self.headers(base_extra)
        use_hdrs = hdrs
        _fc = __import__("os").environ.get("FORCE_CLASSIC", "").strip().lower()
        if _fc and (_fc in ("1", "all", "true") or str(pid) in [x.strip() for x in _fc.split(",")]):
            _cr = classic_converter.get_classic_product_info(pid)
            if _cr:
                return _cr
        p_url = f"https://api.imvu.com/product/product-{pid}"
        try:
            r = requests.get(p_url, headers=use_hdrs, timeout=12)
            if r.status_code != 200:
                fb_hdrs = self._ap_fallback_headers(base_extra)
                if fb_hdrs:
                    r_fb = requests.get(p_url, headers=fb_hdrs, timeout=12)
                    if r_fb.status_code == 200:
                        print(f"[product3d AP fallback] #{pid} OK via donor (HTTP {r.status_code}->200)", flush=True)
                        r = r_fb
                        use_hdrs = fb_hdrs
                    else:
                        print(f"[product3d AP donor FAIL] #{pid} HTTP {r_fb.status_code} | {r_fb.text[:120]}", flush=True)
                else:
                    print(f"[product3d] #{pid} no AP donor (self={self.config_path.name})", flush=True)
            if r.status_code != 200:
                print(f"[product3d] HTTP {r.status_code} | {p_url} | {r.text[:160]}")
                classic_res = classic_converter.get_classic_product_info(pid)
                if classic_res:
                    return classic_res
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
                rs = requests.get(scene_url, headers=use_hdrs, timeout=10)
                if rs.status_code != 200 and use_hdrs is hdrs:
                    fb_hdrs = self._ap_fallback_headers(base_extra)
                    if fb_hdrs:
                        rs = requests.get(scene_url, headers=fb_hdrs, timeout=10)
                if rs.status_code == 200:
                    asset_url = rs.json().get("denormalized", {}).get(scene_url, {}).get("data", {}).get("room_asset_url", "") or asset_url

            if not asset_url:
                classic_res = classic_converter.get_classic_product_info(pid)
                if classic_res:
                    return classic_res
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
        base_extra = {"Accept": "application/json; charset=utf-8", "Origin": "https://www.imvu.com"}
        hdrs = self.headers(base_extra)
        p_url = f"https://api.imvu.com/product/product-{pid}"
        try:
            r = requests.get(p_url, headers=hdrs, timeout=8)
            if r.status_code != 200:
                fb_hdrs = self._ap_fallback_headers(base_extra)
                if fb_hdrs:
                    r = requests.get(p_url, headers=fb_hdrs, timeout=8)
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
        code, _, body = proxy.proxy_get(target, "application/json", {}, config=self.config)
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

    def invite_user_sync(self, room_id: str, target_uid: str) -> bool:
        if not self.config or not room_id or not str(target_uid).isdigit():
            return False
        hdrs = self.headers({
            "Content-Type": "application/json; charset=UTF-8",
            "Accept": "application/json; charset=utf-8",
            "Origin": "https://www.imvu.com",
            "Referer": f"https://www.imvu.com/next/chat/room-{room_id}/",
        })
        user_uri = f"https://api.imvu.com/user/user-{target_uid}"
        chat_uri = f"https://api.imvu.com/chat/chat-{room_id}"
        inv_base = f"{chat_uri}/invites"
        try:
            gr = requests.get(chat_uri, headers=hdrs, timeout=8)
            if gr.status_code == 200:
                rels = gr.json().get("denormalized", {}).get(chat_uri, {}).get("relations") or {}
                u = rels.get("invites")
                if u:
                    inv_base = u if u.startswith("http") else "https://api.imvu.com" + u
        except Exception:
            pass

        attempts = [
            (inv_base, {"relations": {"invitee": user_uri}}),
            (inv_base, {"relations": {"user": user_uri}}),
            (inv_base, {"relations": {"ref": user_uri}}),
            (inv_base, {"relations": {"recipient": user_uri}}),
        ]
        for url, body in attempts:
            try:
                r = requests.post(url, headers=hdrs, json=body, timeout=8)
                print(f"[AUTO-INVITE] POST {url} {body} -> HTTP {r.status_code} {r.text[:160]}", flush=True)
                if r.status_code in (200, 201, 204):
                    return True
            except Exception as e:
                print(f"[AUTO-INVITE] ERR {url}: {e}", flush=True)
        return False

    def _fetch_self_profile_sync(self) -> dict:
        uid = str((self.config or {}).get("user_id", ""))
        rec = {
            "uid": uid,
            "uname": f"ID:{uid}",
            "dname": "",
            "img_url": "",
            "asset_url": self.my_outfit_asset_url or self._naked_asset_url or NAKED_ASSET_URL,
            "seat_furni_id": str(self.my_seat_furni_id or "0"),
            "seat_number": int(self.my_seat_number or 1),
            "isGhost": True,
        }
        if not self.config or not uid.isdigit():
            return rec
        try:
            u_url = f"https://api.imvu.com/user/user-{uid}"
            r = requests.get(u_url, headers=self.headers({"Accept": "application/json; charset=utf-8"}), timeout=8)
            if r.status_code == 200:
                ud = r.json().get("denormalized", {}).get(u_url, {}).get("data", {})
                if ud:
                    rec["uname"] = ud.get("username") or ud.get("avatarname") or rec["uname"]
                    rec["dname"] = ud.get("display_name") or ud.get("avatarname") or ""
                    rec["img_url"] = ud.get("avatar_image") or ud.get("portrait_url") or ""
        except Exception:
            pass
        return rec

    def _join_room_rest(self, room_id: str) -> tuple[str | None, ImvuClient | None]:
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

        part_url = f"https://api.imvu.com/chat/chat-{room_id}/participants"
        try:
            r = requests.post(part_url, headers=hdrs, json={}, timeout=10)
            if r.status_code not in (200, 201):
                host_sess = self._host_finder(room_id) if self._host_finder else None
                if host_sess is not None:
                    self.state.add_chat("system", f"Вход закрыт (HTTP {r.status_code}), отправляю авто-инвайт от хоста…")
                    invited = host_sess.client.invite_user_sync(room_id, uid)
                    if invited:
                        time.sleep(0.6)
                        r = requests.post(part_url, headers=hdrs, json={}, timeout=10)
                        if r.status_code in (200, 201):
                            self.state.add_chat("system", "Авто-инвайт сработал, подключаюсь штатно…")
                    if r.status_code not in (200, 201):
                        self.state.add_chat("system", f"IMVU отклонил вход (HTTP {r.status_code}). Переход в Ghost-режим через хоста…")
                        return None, host_sess.client
                else:
                    self.state.add_chat("error", f"Ошибка входа: HTTP {r.status_code}")
                    return None, None
            g_url = f"https://api.imvu.com/chat/chat-{room_id}"
            gr = requests.get(g_url, headers=hdrs, timeout=10)
            if gr.status_code == 200:
                return gr.json().get("denormalized", {}).get(g_url, {}).get("data", {}).get("imq_queue"), None
        except Exception as e:
            self.state.add_chat("error", f"REST ошибка: {e}")
        return None, None

    async def _run_ghost_room(self, room_id: str, host: ImvuClient):
        self.ghost_mode = True
        self._ghost_host = host
        self.target_chat_id = room_id
        self.target_imq_queue = None
        self.is_connected = True
        self.state.set_state(True, room_id)
        self.state.part_clear()

        my_uid = str((self.config or {}).get("user_id", ""))
        snap_parts = list((host.state.snapshot().get("participants") or {}).values())
        if not snap_parts:
            snap_parts = await asyncio.to_thread(host._fetch_participants_sync)
        used_seats = set()
        for p in snap_parts:
            if str(p.get("uid")) != my_uid:
                self.state.part_upsert(dict(p))
                if str(p.get("seat_furni_id", "0")) == "0":
                    used_seats.add(_safe_int(p.get("seat_number", 1), 1))

        me = await asyncio.to_thread(self._fetch_self_profile_sync)
        for cand_seat in range(1, 10):
            if cand_seat not in used_seats:
                me["seat_number"] = cand_seat
                break
        self.my_seat_furni_id = str(me.get("seat_furni_id", "0"))
        self.my_seat_number = _safe_int(me.get("seat_number", 1), 1)
        self.user_cache[my_uid] = dict(me)
        self.state.part_upsert(dict(me))

        if self._room_hub:
            self._ghost_announced = True
            self._room_hub.publish(room_id, f"ghost:{self.owner_id}", {"kind": "ghost_join", "participant": dict(me)})

        self.state.add_chat("system", f"👻 Подключено в Ghost-режиме к комнате {room_id}.")

        hq = host.state.subscribe()
        host_uid = str((host.config or {}).get("user_id", ""))
        try:
            while self.is_running and self.ghost_mode:
                if not host.is_connected or RoomSyncHub._norm_rid(host.target_chat_id or "") != RoomSyncHub._norm_rid(room_id):
                    alt = self._host_finder(room_id) if self._host_finder else None
                    if alt is not None and alt.client is not host:
                        host.state.unsubscribe(hq)
                        host = alt.client
                        self._ghost_host = host
                        host_uid = str((host.config or {}).get("user_id", ""))
                        hq = host.state.subscribe()
                        continue
                    self.state.add_chat("system", "👻 Хост покинул комнату, Ghost-сессия завершена.")
                    break
                try:
                    ev, payload = await asyncio.to_thread(hq.get, True, 0.4)
                except queue.Empty:
                    continue
                if ev == "chat" and isinstance(payload, dict):
                    kind = str(payload.get("kind") or "")
                    txt = str(payload.get("text") or "")
                    if kind == "self":
                        h_info = host.user_cache.get(host_uid) or host.state.participants.get(host_uid) or {}
                        h_name = h_info.get("dname") or h_info.get("uname") or (f"ID:{host_uid}" if host_uid else "Host")
                        self.state.add_chat("chat", f"{h_name}|{txt}")
                    elif kind in ("chat", "enter", "leave", "update"):
                        self.state.add_chat(kind, txt)
                elif ev == "part_upsert" and isinstance(payload, dict):
                    if str(payload.get("uid", "")) != my_uid:
                        self.state.part_upsert(dict(payload))
                elif ev == "part_remove" and isinstance(payload, dict):
                    ruid = str(payload.get("uid", ""))
                    if ruid and ruid != my_uid:
                        self.state.part_remove(ruid)
                elif ev == "part_seat" and isinstance(payload, dict):
                    suid = str(payload.get("uid", ""))
                    if suid and suid != my_uid:
                        self.state.part_seat(suid, str(payload.get("seat_furni_id", "0")), _safe_int(payload.get("seat_number", 1), 1))
                elif ev == "part_trigger" and isinstance(payload, dict):
                    tuid = str(payload.get("uid", ""))
                    if tuid and tuid != my_uid:
                        self.state.part_trigger(tuid, str(payload.get("trigger", "")))
        finally:
            try:
                host.state.unsubscribe(hq)
            except Exception:
                pass
            if self._ghost_announced and self._room_hub and my_uid:
                self._ghost_announced = False
                self._room_hub.publish(room_id, f"ghost:{self.owner_id}", {"kind": "ghost_leave", "uid": my_uid})
            was_running = self.is_running
            self.ghost_mode = False
            self._ghost_host = None
            self.is_running = False
            self.is_connected = False
            if was_running:
                self.target_chat_id = None
                self.state.part_clear()
                self.state.set_state(False, "")

    async def _run_room(self, room_id: str):
        self.target_chat_id = room_id
        self.ghost_mode = False
        self._ghost_host = None
        imq_q, ghost_host = await asyncio.to_thread(self._join_room_rest, room_id)
        if ghost_host is not None:
            await self._run_ghost_room(room_id, ghost_host)
            return
        self.target_imq_queue = imq_q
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

    async def _refresh_participants_diff(self, force_uid: str = ""):
        if not self.is_connected or not self.target_chat_id:
            return
        my_uid = str((self.config or {}).get("user_id", ""))
        prev_sig = {
            u: (
                str(info.get("asset_url") or ""),
                str(info.get("seat_furni_id") or "0"),
                _safe_int(info.get("seat_number", 1), 1),
            )
            for u, info in self.user_cache.items()
        }
        parts = await asyncio.to_thread(self._fetch_participants_sync)
        if not parts:
            return
        for part in parts:
            u = str(part.get("uid") or "")
            if not u or u == my_uid:
                continue
            sig = (
                str(part.get("asset_url") or ""),
                str(part.get("seat_furni_id") or "0"),
                _safe_int(part.get("seat_number", 1), 1),
            )
            if u == force_uid or prev_sig.get(u) != sig:
                self.state.part_upsert(part)

    def _schedule_participants_refresh(self, uid: str = ""):
        async def _job():
            for delay in (0.9, 2.8):
                await asyncio.sleep(delay)
                await self._refresh_participants_diff(force_uid=uid)
        try:
            asyncio.create_task(_job())
        except Exception:
            pass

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
                try:
                    await self._refresh_participants_diff()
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
                    elif txt.startswith("*putOnOutfit "):
                        outfit_pids = [x for x in txt.split()[1:] if x.isdigit()]
                        pids_cnt = len(outfit_pids)
                        now_ts = time.monotonic()
                        if now_ts - self._last_outfit_log.get(sid, 0.0) > 1.0:
                            self._last_outfit_log[sid] = now_ts
                            info = self.user_cache.get(sid) or await asyncio.to_thread(self._fetch_user_sync, sid)
                            self.user_cache[sid] = info
                            who = info.get("dname") or info.get("uname") or sid
                            self.state.add_chat("update", f"🔄 Обновил образ: {who} ({pids_cnt} PID)")
                        if sid and sid != str(self.config.get("user_id")):
                            if outfit_pids:
                                async def _apply_classic_outfit(u=sid, p_list=outfit_pids):
                                    res = await asyncio.to_thread(self.try_on_sync, p_list, "auto", u, True)
                                    if res.get("ok") and res.get("asset_url"):
                                        rec = dict(self.user_cache.get(u) or await asyncio.to_thread(self._fetch_user_sync, u))
                                        rec["asset_url"] = res["asset_url"]
                                        self.user_cache[u] = rec
                                        self.state.part_upsert(rec)
                                asyncio.create_task(_apply_classic_outfit())
                            else:
                                self._schedule_participants_refresh(sid)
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
                        if act == "created":
                            self.state.add_chat("enter", f"➡ Вошёл: {who}")
                        else:
                            now_ts = time.monotonic()
                            if now_ts - self._last_outfit_log.get(uid, 0.0) > 2.0:
                                self._last_outfit_log[uid] = now_ts
                                self.state.add_chat("update", f"🔄 Обновил образ: {who}")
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
        self._local = threading.local()
        self._session = self._make_session()

    def _make_session(self) -> requests.Session:
        s = requests.Session()
        adapter = HTTPAdapter(pool_connections=16, pool_maxsize=16)
        s.mount("https://", adapter)
        s.mount("http://", adapter)
        return s

    def _get_session(self) -> requests.Session:
        s = getattr(self._local, "session", None)
        if s is None:
            s = self._make_session()
            self._local.session = s
        return s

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

    def proxy_get(self, target_url: str, accept_hdr: str, extra: dict, config: dict | None = None, fallback_config: dict | None = None) -> tuple[int, dict, bytes]:
        parsed = urlparse(target_url)
        host = (parsed.hostname or "").lower()
        if host == "asset-server-akm.imvu.com" and parsed.path.startswith("/classic/"):
            return classic_converter.serve_classic_path(parsed.path)
        if parsed.scheme not in ("http", "https") or not (host == "imvu.com" or host.endswith(".imvu.com")):
            print(f"[PROXY 403] {target_url}", flush=True)
            return 403, {"Content-Type": "text/plain"}, b"Forbidden"

        cacheable = (host in self.CACHEABLE_HOSTS) or (host == "api.imvu.com" and parsed.path.startswith("/bootstrap/"))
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

        is_api_img = host == "api.imvu.com" and (
            parsed.path.startswith("/image_avatar/") or parsed.path.startswith("/rendered_image/")
        )
        hdrs = {"User-Agent": DEFAULT_UA}
        if is_api_img:
            hdrs["Accept"] = "application/json"
        else:
            hdrs["Origin"] = "https://www.imvu.com"
            hdrs["Referer"] = "https://www.imvu.com/"
            if accept_hdr:
                hdrs["Accept"] = accept_hdr
        hdrs.update(extra)
        if host in ("api.imvu.com", "www.imvu.com", "secure.imvu.com"):
            if config:
                hdrs.pop("User-Agent", None)
                hdrs = build_api_headers(config, hdrs)

        last_err = ""
        used_fb = False
        for attempt in range(3):
            try:
                sess = self._get_session()
                r = sess.get(target_url, headers=hdrs, timeout=25)
                if r.status_code in (401, 403) and host == "api.imvu.com" and fallback_config and not used_fb:
                    used_fb = True
                    fb_extra = {"Accept": "application/json"} if is_api_img else {k: v for k, v in hdrs.items() if k.lower() not in ("cookie", "x-imvu-sauce", "x-imvu-application", "user-agent")}
                    hdrs = build_api_headers(fallback_config, fb_extra)
                    continue
                if r.status_code == 401 and host == "api.imvu.com" and config and attempt == 0:
                    hdrs = build_api_headers(config, {"Accept": "application/json"})
                    continue
                if r.status_code in (502, 503, 504, 429) and attempt < 2:
                    print(f"[PROXY RETRY {attempt+1}] HTTP {r.status_code} {target_url}", flush=True)
                    time.sleep(0.4 * (attempt + 1))
                    continue
                if r.status_code >= 400:
                    print(f"[PROXY HTTP {r.status_code}] {target_url}", flush=True)
                out_h = {"Content-Type": r.headers.get("Content-Type", "application/octet-stream")}
                if "X-Mesh-Quality-Hint" in r.headers:
                    out_h["X-Mesh-Quality-Hint"] = r.headers["X-Mesh-Quality-Hint"]
                if cacheable and r.status_code == 200 and c_bin and c_meta:
                    try:
                        c_bin.parent.mkdir(parents=True, exist_ok=True)
                        tmp = c_bin.with_suffix(f".tmp.{threading.get_ident()}")
                        tmp.write_bytes(r.content)
                        tmp.replace(c_bin)
                        c_meta.write_text(json.dumps({"url": target_url, "headers": out_h}), encoding="utf-8")
                    except Exception:
                        pass
                return r.status_code, out_h, r.content
            except Exception as e:
                last_err = f"{type(e).__name__}: {e}"
                print(f"[PROXY ERR {attempt+1}] {target_url} -> {last_err}", flush=True)
                self._local.session = None
                if attempt < 2:
                    time.sleep(0.4 * (attempt + 1))
        return 502, {"Content-Type": "text/plain"}, last_err.encode("utf-8")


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

  /* Панель 3D-редактора мебели и поз (фиксированная сетка без прыжков) */
  .edit-bar {
    position: fixed; left: 50%; bottom: 40px; transform: translateX(-50%);
    width: min(364px, calc(100vw - 12px)); z-index: 22;
    background: var(--panel); border: 1px solid var(--border);
    border-radius: 12px; padding: 7px 8px; backdrop-filter: blur(12px);
    display: none; flex-direction: column; gap: 5px;
  }
  .edit-bar.open { display: flex; }
  .edit-row-top {
    display: grid; grid-template-columns: minmax(0, 1fr) repeat(3, 34px);
    gap: 4px; width: 100%; align-items: center;
  }
  .edit-row-modes {
    display: grid; grid-template-columns: repeat(5, minmax(0, 1fr)) 54px;
    gap: 4px; width: 100%; align-items: center;
  }
  .edit-pad {
    display: flex; flex-direction: column; gap: 4px; width: 100%;
  }
  .edit-grid-6 {
    display: grid; grid-template-columns: repeat(6, minmax(0, 1fr));
    gap: 4px; width: 100%;
  }
  .edit-bar .btn.sm {
    min-width: 0; width: 100%; height: 32px; padding: 0;
    font-size: 12px; font-weight: 600;
    display: inline-flex; align-items: center; justify-content: center;
    white-space: nowrap; overflow: hidden;
    touch-action: manipulation; user-select: none;
  }
  .edit-bar .btn.sm.active { background: var(--accent); border-color: var(--accent); color: #fff; }
  .edit-bar select {
    width: 100%; min-width: 0; height: 32px; padding: 0 8px; font-size: 12px;
  }
  .edit-coords {
    width: 100%; height: 16px; line-height: 16px; text-align: center;
    font-size: 11px; color: var(--muted);
    font-family: ui-monospace, SFMono-Regular, Menlo, Consolas, monospace;
    font-variant-numeric: tabular-nums;
    white-space: nowrap; overflow: hidden; text-overflow: ellipsis;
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
  /* Браузер комнат */
  .room-subtabs { display: grid; grid-template-columns: repeat(4, 1fr); gap: 4px; }
  .r-tab {
    background: var(--panel2); border: 1px solid var(--border); color: var(--muted);
    border-radius: 8px; padding: 6px 4px; font-size: 11px; cursor: pointer;
    white-space: nowrap; overflow: hidden; text-overflow: ellipsis;
  }
  .r-tab.active { background: var(--accent); border-color: var(--accent); color: #fff; font-weight: 700; }
  .room-card {
    background: var(--panel2); border: 1px solid var(--border); border-radius: 10px;
    padding: 7px; display: flex; align-items: center; gap: 9px; cursor: pointer;
  }
  .room-card:hover { border-color: var(--accent); }
  .room-thumb {
    width: 56px; height: 44px; border-radius: 7px; object-fit: cover;
    background: var(--bg); flex-shrink: 0; display: flex; align-items: center;
    justify-content: center; color: var(--muted); font-size: 18px;
  }
  details.auth-box {
    border-top: 1px solid var(--border); padding-top: 8px; margin-top: 4px;
  }
  details.auth-box summary {
    cursor: pointer; color: var(--muted); font-size: 12px; user-select: none;
  }
  .auth-inner { display: flex; flex-direction: column; gap: 8px; margin-top: 8px; }
  /* Экран входа по ключу и выбор языка */
  #gate-overlay {
    position: fixed; inset: 0; z-index: 100;
    background: radial-gradient(circle at center, #1b1f2e 0%, #0b0d14 100%);
    display: flex; align-items: center; justify-content: center; padding: 20px;
  }
  #gate-overlay.hidden { display: none; }
  .gate-card {
    width: min(340px, 100%); background: var(--panel-solid);
    border: 1px solid var(--border); border-radius: 14px; padding: 20px;
    display: flex; flex-direction: column; gap: 12px; text-align: center;
    box-shadow: 0 18px 50px rgba(0,0,0,0.55);
  }
  .gate-card h2 { margin: 0; font-size: 17px; }
  .lang-switch { display: grid; grid-template-columns: 1fr 1fr; gap: 6px; }
  .lang-btn {
    background: var(--panel2); border: 1px solid var(--border); color: var(--muted);
    border-radius: 9px; padding: 7px 8px; cursor: pointer; font-size: 12.5px; font-weight: 600;
  }
  .lang-btn.active { border-color: var(--accent); color: var(--text); background: rgba(201,60,208,0.18); }
  #gate-key {
    text-align: center; font-family: ui-monospace, SFMono-Regular, Menlo, Consolas, monospace;
    font-size: 17px; font-weight: 700; letter-spacing: 3px; text-transform: uppercase;
    padding: 10px 12px;
  }
  #gate-err { color: var(--danger); font-size: 12px; min-height: 16px; }
  /* Админ-панель управления ключами */
  #admin-modal {
    position: fixed; inset: 0; z-index: 95;
    background: rgba(0,0,0,0.65); backdrop-filter: blur(6px);
    display: none; align-items: center; justify-content: center; padding: 16px;
  }
  #admin-modal.open { display: flex; }
  .admin-card {
    width: min(400px, 100%); max-height: 85dvh;
    background: var(--panel-solid); border: 1px solid var(--border);
    border-radius: 14px; padding: 16px;
    display: flex; flex-direction: column; gap: 10px;
    box-shadow: 0 18px 50px rgba(0,0,0,0.6);
  }
  .admin-head { display: flex; align-items: center; justify-content: space-between; gap: 8px; }
  .admin-list { overflow-y: auto; display: flex; flex-direction: column; gap: 8px; max-height: 50dvh; }
  .key-code {
    font-family: ui-monospace, SFMono-Regular, Menlo, Consolas, monospace;
    font-weight: 700; letter-spacing: 1.5px; color: var(--accent);
  }
</style>
</head>
<body>

<!-- Админ-панель -->
<div id="admin-modal">
  <div class="admin-card">
    <div class="admin-head">
      <strong id="admin-title">👑 Ключи доступа</strong>
      <button id="admin-close" class="btn sm">✕</button>
    </div>
    <div id="admin-hint" class="hint">Создайте ключ для другого пользователя. У него будет отдельный профиль без ваших данных и без админки.</div>
    <div class="row">
      <input id="admin-label" type="text" placeholder="Имя / заметка (необязательно)">
      <button id="admin-create-btn" class="btn sm primary">+ Ключ</button>
    </div>
    <div id="admin-status" class="hint"></div>
    <div id="admin-list" class="admin-list"></div>
  </div>
</div>

<!-- Экран доступа по 10-значному ключу -->
<div id="gate-overlay">
  <div class="gate-card">
    <div class="lang-switch">
      <button type="button" class="lang-btn active" data-lang="ru">🇷🇺 Русский</button>
      <button type="button" class="lang-btn" data-lang="en">🇬🇧 English</button>
    </div>
    <h2 id="gate-title">🔐 Доступ к IMVU 3D</h2>
    <div id="gate-hint" class="hint">Введите 10-значный ключ из терминала для входа.</div>
    <input id="gate-key" type="text" maxlength="10" autocomplete="off" autocapitalize="characters" spellcheck="false" placeholder="XXXXXXXXXX">
    <button id="gate-submit" class="btn primary" type="button">Войти</button>
    <div id="gate-err"></div>
  </div>
</div>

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
    <label><span id="lbl-scale">Масштаб:</span>
      <select id="scale-sel" style="width:auto">
        <option value="0.75">0.75x</option>
        <option value="1" selected>1.0x</option>
        <option value="auto">HiDPI</option>
      </select>
    </label>
    <label><input id="sound-cb" type="checkbox"> <span id="lbl-sound">Звуки</span></label>
  </div>
  <button id="start3d-btn" class="btn primary" disabled>▶ Запустить 3D</button>
</div>

<!-- Левая выдвижная панель -->
<div id="drawer-bg"></div>
<aside id="drawer">
  <div class="drawer-head">
    <strong id="drawer-room">⚪ Не в комнате</strong>
    <div class="row" style="gap:4px">
      <button id="admin-btn" class="btn sm" style="display:none" title="Админка">👑</button>
      <button id="lang-toggle-btn" class="btn sm" title="RU / EN">RU</button>
      <button id="lock-btn" class="btn sm" title="Заблокировать">🔒</button>
      <button id="drawer-close" class="btn sm">✕</button>
    </div>
  </div>
  <div class="drawer-tabs">
    <button class="d-tab active" data-pane="people">👥 Люди</button>
    <button class="d-tab" data-pane="worn">🧥 Надето</button>
    <button class="d-tab" data-pane="triggers">⚡ Триггеры</button>
    <button class="d-tab" data-pane="imvu">👔 Наряды</button>
    <button class="d-tab" data-pane="inv">📦 Вещи</button>
    <button class="d-tab" data-pane="mine">🎒 Заметки</button>
    <button class="d-tab" data-pane="friends">👥 Друзья</button>
    <button class="d-tab" data-pane="room">⚙ Вход</button>
  </div>
  <div class="drawer-body">
    <!-- ЛЮДИ + NPC -->
    <div class="d-pane active" id="pane-people">
      <div class="row">
        <input id="npc-name" type="text" placeholder="Имя нового NPC…">
        <button id="npc-add-btn" class="btn sm primary">+ NPC</button>
      </div>
      <div id="lbl-people-hint" class="hint">Нажмите «🎮», чтобы управлять персонажем, смотреть его триггеры/вещи и переодевать.</div>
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

    <!-- ДРУЗЬЯ -->
    <div class="d-pane" id="pane-friends">
      <div class="row">
        <input id="friends-filter" type="text" placeholder="Поиск друга…">
        <button id="friends-reload-btn" class="btn sm">🔄</button>
      </div>
      <div id="friends-status" class="hint">Нажмите «🔄», чтобы загрузить список друзей.</div>
      <div id="friends-list" class="card-list"></div>
    </div>

        <!-- ВХОД В КОМНАТУ, ПОИСК И АВТОРИЗАЦИЯ -->
    <div class="d-pane" id="pane-room">
      <div id="lbl-manual-room" class="hint">Ручной вход (ID или ссылка)</div>
      <input id="room-input" type="text" placeholder="Ссылка или ID (211802880-163)">
      <div class="row">
        <button id="enter-btn" class="btn primary" style="flex:1">Войти</button>
        <button id="leave-btn" class="btn danger" style="flex:1" disabled>Выйти</button>
      </div>

      <hr style="border:none;border-top:1px solid var(--border);margin:4px 0">
      <div class="room-subtabs">
        <button class="r-tab active" data-rtab="public">🌐 Публ.</button>
        <button class="r-tab" data-rtab="my">🔒 Мои</button>
        <button class="r-tab" data-rtab="recent">🕒 Нед.</button>
        <button class="r-tab" data-rtab="fav">⭐ Избр.</button>
      </div>
      <div id="rooms-search-bar" class="row">
        <input id="rooms-q" type="text" placeholder="Поиск публичных комнат…">
        <select id="rooms-lang" style="width:74px;flex-shrink:0">
          <option value="">Все</option>
          <option value="ru" selected>RU</option>
          <option value="en">EN</option>
          <option value="es">ES</option>
          <option value="pt">PT</option>
          <option value="fr">FR</option>
          <option value="de">DE</option>
        </select>
        <button id="rooms-go-btn" class="btn sm primary" title="Найти">🔍</button>
      </div>
      <div id="rooms-status" class="hint">Нажмите на комнату для входа.</div>
      <div id="rooms-list" class="card-list"></div>
      <button id="rooms-more-btn" class="btn sm" style="display:none;width:100%">⬇ Загрузить ещё</button>

      <details class="auth-box" id="auth-details">
        <summary>🔑 Аккаунт IMVU</summary>
        <div class="auth-inner">
          <input id="login-user" type="text" placeholder="Логин">
          <input id="login-pass" type="password" placeholder="Пароль">
          <input id="login-2fa" type="text" placeholder="2FA код (если нужен)">
          <button id="login-btn" class="btn primary">Авторизоваться</button>
          <div id="auth-status" class="hint"></div>
        </div>
      </details>
    </div>
  </div>
</aside>

<!-- Панель 3D-редактора мебели и поз -->
<div id="edit-bar" class="edit-bar">
  <div class="edit-row-top">
    <select id="edit-furni-sel" title="Выбрать мебель или позу">
      <option value="">— Мебель / Поза —</option>
    </select>
    <button id="edit-focus-btn" class="btn sm" title="Камера на предмет" disabled>🎯</button>
    <button id="edit-reset-btn" class="btn sm" title="Сбросить трансформацию" disabled>↺</button>
    <button id="edit-del-btn" class="btn sm danger" title="Удалить предмет" disabled>🗑</button>
  </div>
  <div class="edit-row-modes">
    <button class="btn sm active" data-gizmo="PREVIEW" title="Пульт (позы + можно садиться)">🎮</button>
    <button class="btn sm" data-gizmo="TRANSLATE" title="3D Гизмо: Сдвиг">✥</button>
    <button class="btn sm" data-gizmo="ROTATE_Y_ONLY" title="3D Гизмо: Поворот Y">↻</button>
    <button class="btn sm" data-gizmo="ROTATE" title="3D Гизмо: 3D Поворот">🌐</button>
    <button class="btn sm" data-gizmo="SCALE" title="3D Гизмо: Размер">⤢</button>
    <button id="edit-step-btn" class="btn sm" title="Шаг перемещения">0.25</button>
  </div>
  <div class="edit-pad" id="edit-pad">
    <div class="edit-grid-6">
      <button class="btn sm" data-move="x:-1" title="Сдвиг X -" disabled>X−</button>
      <button class="btn sm" data-move="x:1" title="Сдвиг X +" disabled>X+</button>
      <button class="btn sm" data-move="y:-1" title="Высота Y -" disabled>Y−</button>
      <button class="btn sm" data-move="y:1" title="Высота Y +" disabled>Y+</button>
      <button class="btn sm" data-move="z:-1" title="Сдвиг Z -" disabled>Z−</button>
      <button class="btn sm" data-move="z:1" title="Сдвиг Z +" disabled>Z+</button>
    </div>
    <div class="edit-grid-6">
      <button class="btn sm" data-rot="yaw:-1" title="Поворот влево (Y)" disabled>⟲</button>
      <button class="btn sm" data-rot="yaw:1" title="Поворот вправо (Y)" disabled>⟳</button>
      <button class="btn sm" data-rot="pitch:-1" title="Наклон -" disabled>P−</button>
      <button class="btn sm" data-rot="pitch:1" title="Наклон +" disabled>P+</button>
      <button class="btn sm" data-scl="-1" title="Меньше" disabled>－</button>
      <button class="btn sm" data-scl="1" title="Больше" disabled>＋</button>
    </div>
  </div>
  <div id="edit-coords" class="edit-coords">—</div>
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
  window.__imvuErrHook = true;
  window.addEventListener("error", e => {
    const box = document.getElementById("gate-err") || document.getElementById("auth-status");
    if (box) box.textContent = "JS: " + (e.message || e.type);
  });

(() => {
  const $ = id => document.getElementById(id);
  const COLORS = { system: "#9aa0b5", self: "#3ddc84", error: "#f4547c", enter: "#3ddc84", leave: "#f0a45c", update: "#d7b15c" };

  let connected = false, roomId = "", myUid = "";
  let participants = {};
  let localOutfits = [];
  let imvuOutfits = [];
  let invItems = [];
  let invFiltered = [];
  let invRendered = 0;
  let invLoading = false;
  let invFromCache = false;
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
    $("drawer")?.classList.toggle("open", open);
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
      if (btn.dataset.pane === "inv" && !invItems.length) loadInventory(false);
      if (btn.dataset.pane === "room" && !roomsLoadedOnce) loadRooms(roomTab, true);
      if (btn.dataset.pane === "friends" && !friendsLoaded) loadFriends(false);
      syncFriendsAutoRefresh();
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
    if (r.status === 401) {
      showGate("");
      return { ok: false, error: "Unauthorized" };
    }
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
      s.dataset.kind = msg.kind || "";
      s.dataset.rawText = msg.text || "";
      s.textContent = translateChatText(msg.kind, msg.text || "");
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
    const name = !p ? tr("you") : (controlledUid === myUid ? tr("you") : (p.dname || p.uname));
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
    viewer3D.syncDelta({ kind: 'avatar_look', uid, asset_url: res.asset_url, pids: finalPids });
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
      $("worn-status").textContent = tr("worn_no_av");
      $("trig-status").textContent = tr("worn_no_av");
      $("worn-list").innerHTML = "";
      $("trig-grid").innerHTML = "";
      return;
    }
    const key = `${uid}|${assetUrl}|${(activePids[uid] || []).join(",")}`;
    if (!force && key === lastInfoKey) return;
    lastInfoKey = key;
    $("worn-status").textContent = tr("worn_loading");
    $("trig-status").textContent = tr("trig_loading");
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
    $("worn-status").textContent = tr("worn_count", currentWornItems.length, $("target-name").textContent);
    if (invItems.length) renderInventory();
    if (!currentWornItems.length) {
      box.innerHTML = `<div class="hint">${tr("worn_none")}</div>`;
      return;
    }
    for (const it of currentWornItems) {
      const card = document.createElement("div");
      card.className = "item-card";
      if (it.image) {
        const img = document.createElement("img");
        img.className = "thumb";
        img.loading = "lazy";
        img.src = proxyImgUrl(it.image);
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
      $("worn-status").textContent = tr("worn_base_err");
      return;
    }
    const uid = controlledUid || myUid;
    $("worn-status").textContent = tr("worn_removing", pid);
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
    const list = currentTriggers.filter(t => !/^imvu-pid-\d+/i.test(t) && (!filt || t.toLowerCase().includes(filt)));
    $("trig-status").textContent = tr("trig_count", list.length, $("target-name").textContent);
    if (!list.length) {
      grid.innerHTML = `<div class="hint">${tr("trig_none")}</div>`;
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
        viewer3D.syncDelta({ kind: 'trigger', uid, trigger: trig });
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
        img.src = proxyImgUrl(p.img_url);
        card.appendChild(img);
      } else {
        const ph = document.createElement("div");
        ph.className = "thumb";
        ph.textContent = (p.uname || "?").slice(0, 1).toUpperCase();
        card.appendChild(ph);
      }
      const title = (p.dname || p.uname) + (p.isNpc ? " (NPC)" : (p.isGhost ? " (Ghost)" : ""));
      const sub = `${tr("seat")}: ${p.seat_number || 1}${p.uid === controlledUid ? " • " + tr("controlled") : ""}`;
      card.appendChild(makeInfoNode(title, sub));

      const ctrlBtn = document.createElement("button");
      ctrlBtn.className = "btn sm" + (p.uid === controlledUid ? " primary" : "");
      ctrlBtn.textContent = "🎮";
      ctrlBtn.title = tr("control");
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
    $("imvu-status").textContent = tr("imvu_loading");
    try {
      const data = await (await fetch("/api/imvu_outfits", { cache: "no-store" })).json();
      if (!data.ok) throw new Error(data.error || "Error");
      imvuOutfits = data.outfits || [];
      $("imvu-status").textContent = tr("imvu_found", imvuOutfits.length);
      const grid = $("imvu-grid");
      grid.innerHTML = "";
      for (const o of imvuOutfits) {
        const tile = document.createElement("div");
        tile.className = "outfit-tile";
        if (o.image) {
          const img = document.createElement("img");
          img.loading = "lazy";
          img.src = proxyImgUrl(o.image);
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
        viewer3D.syncDelta({ kind: "avatar_look", uid, asset_url: o.asset_url, pids: activePids[uid] });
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
  async function loadInventory(force = false) {
    if (invLoading) return;
    invLoading = true;
    $("inv-reload-btn").disabled = true;
    $("inv-status").textContent = force ? tr("inv_refreshing") : tr("inv_loading");
    try {
      const url = force ? "/api/inventory?force=1" : "/api/inventory";
      const data = await (await fetch(url, { cache: "no-store" })).json();
      if (!data.ok) throw new Error(data.error || "Ошибка");
      invItems = data.items || [];
      invFromCache = !!data.cached;
      renderInventory();
    } catch (e) {
      $("inv-status").textContent = "Ошибка: " + e.message;
    } finally {
      invLoading = false;
      $("inv-reload-btn").disabled = false;
    }
  }

  function appendInvBatch() {
    const grid = $("inv-grid");
    if (invRendered >= invFiltered.length) return;
    const uid = controlledUid || myUid;
    const wornSet = new Set(activePids[uid] || []);
    const end = Math.min(invRendered + 80, invFiltered.length);
    const frag = document.createDocumentFragment();
    for (let i = invRendered; i < end; i++) {
      const it = invFiltered[i];
      const isWorn = it.kind === "avatar" && wornSet.has(it.pid);
      const tile = document.createElement("div");
      tile.className = "outfit-tile" + (isWorn ? " worn" : "");
      if (it.image) {
        const img = document.createElement("img");
        img.loading = "lazy";
        img.src = proxyImgUrl(it.image);
        tile.appendChild(img);
      }
      const sp = document.createElement("span");
      const badge = it.kind === "room" ? "🏠 " : (it.kind === "furniture" ? "🪑 " : (isWorn ? "✓ " : ""));
      sp.textContent = badge + it.name;
      sp.title = `${it.name} (PID: ${it.pid})`;
      tile.appendChild(sp);
      tile.addEventListener("click", () => toggleInventoryItem(it));
      frag.appendChild(tile);
    }
    grid.appendChild(frag);
    invRendered = end;
  }

  function renderInventory() {
    const q = ($("inv-search").value || "").trim().toLowerCase();
    const filt = $("inv-filter").value;

    invFiltered = invItems.filter(it => {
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

    $("inv-status").textContent = tr("inv_count", invFiltered.length, invItems.length) + (invFromCache ? tr("cache_tag") : "");
    $("inv-grid").innerHTML = "";
    invRendered = 0;
    appendInvBatch();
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
  $("inv-search").addEventListener("input", renderInventory);
  $("inv-filter").addEventListener("change", renderInventory);
  document.querySelector(".drawer-body").addEventListener("scroll", e => {
    if (!$("pane-inv").classList.contains("active")) return;
    const el = e.target;
    if (el.scrollTop + el.clientHeight >= el.scrollHeight - 250) appendInvBatch();
  });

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
          if (!cur.length) {
            const res = await apiPost("/api/tryon", { add: pids, uid, gender: "auto", replace: false });
            if (!res.ok) throw new Error(res.error || "Не удалось собрать образ");
            customLooks[uid] = res.asset_url;
            if (res.pids && res.pids.length) activePids[uid] = [...res.pids];
            if (participants[uid]) viewer3D.upsertAvatar(participants[uid], false);
            if (uid === myUid && activePids[uid]?.length) {
              apiPost("/api/action", { action: "broadcast_outfit", pids: activePids[uid] });
            }
            viewer3D.syncDelta({ kind: "avatar_look", uid, asset_url: res.asset_url, pids: activePids[uid] || pids });
            refreshAvatarDetails(true);
            $("mine-status").textContent = "Надето на " + $("target-name").textContent;
            return;
          }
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
      $("mine-status").textContent = tr("saved_mine");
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
  function isDirectCdnEnabled() {
    try {
      const q = new URLSearchParams(location.search).get("direct_cdn");
      if (q === "1" || q === "true") return true;
      if (q === "0" || q === "false") return false;
      const h = (location.hostname || "").toLowerCase();
      return !(h === "localhost" || h === "127.0.0.1" || h === "::1" || h === "[::1]");
    } catch { return false; }
  }
  function getDirectCdnHost(urlStr, allowUserImages = false) {
    if (!isDirectCdnEnabled()) return "";
    try {
      const pu = new URL(urlStr);
      if (pu.protocol !== "https:" && pu.protocol !== "http:") return "";
      if (pu.pathname.startsWith("/classic/")) return "";
      const h = pu.hostname.toLowerCase();
      if (h === "asset-server-akm.imvu.com" || h === "webasset-akm.imvu.com" || h === "static-akm.imvu.com") return h;
      if (allowUserImages && /^userimages\d*\.imvu\.com$/i.test(h)) return h;
    } catch {}
    return "";
  }
  function proxyImgUrl(raw) {
    if (!raw) return "";
    let u = String(raw);
    if (u.startsWith("//")) u = "https:" + u;
    if (getDirectCdnHost(u, true)) return u;
    return "/api/proxy?url=" + encodeURIComponent(u);
  }

  class ProxyXHR extends XMLHttpRequest {
    open(method, url, async = true) {
      let u = (url && url.toString) ? url.toString() : String(url);
      if (u.startsWith("//")) u = "https:" + u;
      this._directHost = "";
      if (/^https?:\/\//i.test(u)) {
        const dh = getDirectCdnHost(u, false);
        if (dh) {
          this._directHost = dh;
        } else {
          u = "/api/proxy?url=" + encodeURIComponent(u);
        }
      }
      return super.open(method, u, async);
    }
    setRequestHeader(name, value) {
      const l = String(name).toLowerCase();
      if (this._directHost) {
        if (l === "accept") return super.setRequestHeader("Accept", value);
        if (l === "x-mesh-quality-hint" && this._directHost === "asset-server-akm.imvu.com") {
          return super.setRequestHeader(name, value);
        }
        return;
      }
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
    showSeats: true, editMode: false, selectedFid: "", gizmoMode: "PREVIEW",
    stepIdx: 1, unitScale: 1, furniTransforms: {}, furniParents: {}, _selfModifying: false,
    scale: 1, lastSceneData: null, customRoom: false, currentRoomAssetUrl: "", pendingRoomSync: null, _applyingRemote: false,
    _clientId: "c-" + Math.random().toString(36).slice(2, 10) + "-" + Date.now().toString(36),
    _pendingFurniTransforms: {}, _queuedRemoteDeltas: [], _editorSyncTimer: null, _editorSyncHashes: {},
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
      if (!connected) $("idle-sub").textContent = tr("idle_need_room");
      else $("idle-sub").textContent = tr("idle_ready", roomId);
    },

    rebuildFurniSelect() {
      const sel = $("edit-furni-sel");
      const prev = this.selectedFid;
      sel.innerHTML = `<option value="">${tr("furni_none")}</option>`;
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
        try {
          const rs = await (await fetch("/api/room_sync?room_id=" + encodeURIComponent(sd.room_id || roomId), { cache: "no-store" })).json();
          if (rs && rs.ok) this.pendingRoomSync = rs;
        } catch {}
        if (sd.current_outfit?.pids?.length && !activePids[myUid]) {
          activePids[myUid] = [...sd.current_outfit.pids];
        }
        this.furniParents = {};
        this.furniTransforms = {};
        this.roomFurnis = (sd.scene_spec.furnitureSpecs || []).map(s => {
          const fid = String(s.instanceId);
          if (s.attachmentNodeName) this.furniParents[fid] = String(s.attachmentNodeName);
          return {
            fid,
            label: (s.isPoseProduct ? "Поза #" : "Мебель #") + s.instanceId,
            isPose: !!s.isPoseProduct,
          };
        });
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
            const isLocal = fid.startsWith("loc-f-") || this.localFurnis.includes(fid);
            if (participants[controlledUid]) {
              participants[controlledUid].seat_furni_id = fid;
              participants[controlledUid].seat_number = num;
              this.upsertAvatar(participants[controlledUid], false);
              renderPeople();
            }
            if (controlledUid === myUid && !isLocal) {
              apiPost("/api/action", { action: "change_seat", seat_furni_id: fid, seat_number: num });
            }
            if (isLocal || controlledUid !== myUid) {
              this.syncDelta({ kind: "seat_change", uid: controlledUid, seat_furni_id: fid, seat_number: num });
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
          modifiedFurniture: () => { if (!this._selfModifying && this.selectedFid) { delete this.furniTransforms[this.selectedFid]; this._renderEditCoords(); } },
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
      this.currentRoomAssetUrl = (spec && spec.roomAssetUrl) || "";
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

      clearTimeout(this._progTimer); this._progTimer = null;
      clearTimeout(this._progHardTimer); this._progHardTimer = null;
      this._ncErrLogged = 0;
      let progDone = false;
      const finishProg = () => {
        if (progDone) return;
        progDone = true;
        clearTimeout(this._progTimer); this._progTimer = null;
        clearTimeout(this._progHardTimer); this._progHardTimer = null;
        this.setProg("", null);
      };
      this._progHardTimer = setTimeout(finishProg, 7000);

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
        const snap = this.pendingRoomSync;
        this.pendingRoomSync = null;
        try {
          this.applyRoomSyncSnapshot(snap);
        } catch (err) {
          appendChat({ ts: "--:--", kind: "error", text: "Sync err: " + (err?.message || err) });
        }
        if (this.sceneEstablished && this._queuedRemoteDeltas && this._queuedRemoteDeltas.length) {
          const qd = this._queuedRemoteDeltas.splice(0);
          for (const d of qd) { try { this.handleRemoteSync(d); } catch {} }
        }
        if (this.sceneEstablished && this.editMode) this._captureEditorBaseline();
        if (!this._progTimer) this._progTimer = setTimeout(finishProg, 1500);
      };

      const comp = NS.LoadCompletion.implement({
        onProgress: p => {
          if (progDone) return;
          const v = Math.max(0, Math.min(1, Number(p) || 0));
          this.setProg(`Загрузка 3D: ${Math.round(v * 100)}%`, 40 + v * 60);
          if (v >= 0.99) finishProg();
        },
        onRoomReady: joinAll,
        onCriticalAssetsReady: joinAll,
        onAllActionsReady: () => {},
        onAllAssetsFinished: () => { joinAll(); finishProg(); },
        onCriticalAssetFailure: (c, s, sum) => { appendChat({ ts: "--:--", kind: "error", text: "3D asset: " + sum }); finishProg(); },
        onNonCriticalAssetFailure: (c, s, sum) => {
          if (this._ncErrLogged < 5) {
            this._ncErrLogged++;
            appendChat({ ts: "--:--", kind: "error", text: "3D furni/asset: " + (sum || s || c || "fail") });
          }
          if (this.sceneEstablished && !progDone && !this._progTimer) {
            this._progTimer = setTimeout(finishProg, 800);
          }
        },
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

    _detectUnitScale() {
      const specs = this.lastSceneData?.scene_spec?.furnitureSpecs || [];
      let maxAbs = 0;
      for (const s of specs) {
        maxAbs = Math.max(maxAbs, Math.abs(Number(s.x) || 0), Math.abs(Number(s.y) || 0), Math.abs(Number(s.z) || 0));
      }
      if (this.policy?.getFurnitureOffset) {
        for (const f of this.roomFurnis.slice(0, 12)) {
          try {
            const off = this._readVec3(this.policy.getFurnitureOffset(f.fid));
            if (off) maxAbs = Math.max(maxAbs, Math.abs(off[0]), Math.abs(off[1]), Math.abs(off[2]));
          } catch {}
        }
      }
      this.unitScale = maxAbs > 40 ? 1000 : 1;
      this._updateStepBtn();
    },

    _getSteps() {
      return this.unitScale > 1
        ? { move: [25, 100, 400, 1000], rot: [5, 15, 45, 90], scl: [0.05, 0.15, 0.3, 0.5], lbl: ["25", "100", "400", "1000"] }
        : { move: [0.05, 0.25, 1.0, 5.0], rot: [5, 15, 45, 90], scl: [0.05, 0.15, 0.3, 0.5], lbl: ["0.05", "0.25", "1.0", "5.0"] };
    },

    _updateStepBtn() {
      const btn = $("edit-step-btn");
      if (btn) btn.textContent = this._getSteps().lbl[this.stepIdx] || "0.25";
    },

    cycleStep() {
      this.stepIdx = (this.stepIdx + 1) % 4;
      this._updateStepBtn();
    },

    _readVec3(v) {
      if (!v) return null;
      if (Array.isArray(v) || ArrayBuffer.isView(v)) {
        return [Number(v[0]) || 0, Number(v[1]) || 0, Number(v[2]) || 0];
      }
      if (typeof v === "object") {
        if ("x" in v || "y" in v || "z" in v) return [Number(v.x) || 0, Number(v.y) || 0, Number(v.z) || 0];
        if ("yaw" in v || "pitch" in v || "roll" in v) return [Number(v.yaw) || 0, Number(v.pitch) || 0, Number(v.roll) || 0];
        if (typeof v.get === "function") return [Number(v.get(0)) || 0, Number(v.get(1)) || 0, Number(v.get(2)) || 0];
      }
      return null;
    },

    _yprToQuat(yaw, pitch, roll) {
      const cy = Math.cos(yaw * 0.5), sy = Math.sin(yaw * 0.5);
      const cp = Math.cos(pitch * 0.5), sp = Math.sin(pitch * 0.5);
      const cr = Math.cos(roll * 0.5), sr = Math.sin(roll * 0.5);
      return [
        cy * sp * cr + sy * cp * sr,
        sy * cp * cr - cy * sp * sr,
        cy * cp * sr - sy * sp * cr,
        cy * cp * cr + sy * sp * sr,
      ];
    },

    _readFurniTransform(fid) {
      if (this.furniTransforms[fid]) return this.furniTransforms[fid];
      let x = 0, y = 0, z = 0, yaw = 0, pitch = 0, roll = 0, scale = 1, rotOrder = 0;
      const spec = (this.lastSceneData?.scene_spec?.furnitureSpecs || []).find(s => String(s.instanceId) === fid);
      if (spec) {
        x = Number(spec.x) || 0; y = Number(spec.y) || 0; z = Number(spec.z) || 0;
        yaw = Number(spec.yaw) || 0; pitch = Number(spec.pitch) || 0; roll = Number(spec.roll) || 0;
        scale = Number(spec.scale) || 1;
      }
      try {
        const off = this._readVec3(this.policy?.getFurnitureOffset?.(fid));
        if (off) {
          [x, y, z] = off;
          if (Math.max(Math.abs(x), Math.abs(y), Math.abs(z)) > 40 && this.unitScale === 1) {
            this.unitScale = 1000;
            this._updateStepBtn();
          }
        }
      } catch {}
      try {
        const rawYpr = this.policy?.getFurnitureYawPitchRoll?.(fid);
        if (Array.isArray(rawYpr) || ArrayBuffer.isView(rawYpr)) {
          pitch = Number(rawYpr[0]) || 0;
          yaw = Number(rawYpr[1]) || 0;
          roll = Number(rawYpr[2]) || 0;
          if (rawYpr.length > 3 && Number.isFinite(Number(rawYpr[3]))) rotOrder = Number(rawYpr[3]);
        } else if (rawYpr && typeof rawYpr === "object") {
          if ("radX" in rawYpr || "radY" in rawYpr || "radZ" in rawYpr) {
            pitch = Number(rawYpr.radX) || 0;
            yaw = Number(rawYpr.radY) || 0;
            roll = Number(rawYpr.radZ) || 0;
            if ("orderAsFloat" in rawYpr && Number.isFinite(Number(rawYpr.orderAsFloat))) rotOrder = Number(rawYpr.orderAsFloat);
          } else if ("yaw" in rawYpr || "pitch" in rawYpr || "roll" in rawYpr) {
            yaw = Number(rawYpr.yaw) || 0;
            pitch = Number(rawYpr.pitch) || 0;
            roll = Number(rawYpr.roll) || 0;
          }
        }
      } catch {}
      if (Math.max(Math.abs(yaw), Math.abs(pitch), Math.abs(roll)) > 6.5) {
        const k = Math.PI / 180;
        yaw *= k; pitch *= k; roll *= k;
      }
      try {
        const sc = this.policy?.getFurnitureScale?.(fid);
        if (typeof sc === "number" && Number.isFinite(sc) && sc > 0) scale = sc;
      } catch {}
      const st = { x, y, z, yaw, pitch, roll, scale, rotOrder };
      this.furniTransforms[fid] = st;
      return st;
    },

    _callModify(fid, pFid, pFan, q, st, mode, newPFid, newPFan) {
      const w = mode.endsWith("_w1") ? 1 : 0;
      const off = [st.x, st.y, st.z, w];
      const npFid = newPFid !== undefined ? newPFid : pFid;
      const npFan = newPFan !== undefined ? newPFan : pFan;
      if (mode.startsWith("offset_quat")) {
        this.policy.modifyFurnitureItem("UNDO/REDO", fid, pFid, pFan, npFid, npFan, off, q, st.scale);
      } else {
        this.policy.modifyFurnitureItem("UNDO/REDO", fid, pFid, pFan, npFid, npFan, q, off, st.scale);
      }
    },

    _applyFurniTransform(fid, broadcast = true) {
      if (!fid || !this.policy) return;
      const st = this._readFurniTransform(fid);
      let curPFid = "", curPFan = "";
      try {
        const p = this.policy.getParentFurnitureAttachmentNode?.(fid);
        if (p) {
          curPFid = String(p.fid || "");
          curPFan = String(p.fan || "");
        }
        p?.delete?.();
      } catch {}
      if (!curPFan) {
        try { curPFan = String(this.policy.getFurnitureNodeId?.(fid) || ""); } catch {}
      }
      let oldPFid = curPFid;
      let oldPFan = curPFan || this.furniParents[fid] || st.pFan || "furniture.Floor.01";
      let newPFid = oldPFid;
      let newPFan = oldPFan;
      if (broadcast === false && (st.pFan || st.pFid !== undefined)) {
        if (st.pFid !== undefined && st.pFid !== null) newPFid = String(st.pFid);
        if (st.pFan) newPFan = String(st.pFan);
      }
      this.furniParents[fid] = newPFan;
      st.pFid = newPFid;
      st.pFan = newPFan;
      const q = [Number(st.pitch) || 0, Number(st.yaw) || 0, Number(st.roll) || 0, Number(st.rotOrder) || 0];
      this._selfModifying = true;
      try {
        if (!this._modMode && typeof this.policy.getFurnitureOffset === "function") {
          const dist = (a, b) => a ? Math.hypot(a[0] - b[0], a[1] - b[1], a[2] - b[2]) : 1e9;
          const target = [st.x, st.y, st.z];
          const modes = ["offset_quat", "quat_offset", "offset_quat_w1", "quat_offset_w1"];
          let bestMode = "offset_quat", bestErr = 1e9, worstErr = 0;
          for (const m of modes) {
            try {
              this._callModify(fid, oldPFid, oldPFan, q, st, m, newPFid, newPFan);
              const curOff = this._readVec3(this.policy.getFurnitureOffset(fid));
              const err = dist(curOff, target);
              if (err < bestErr) { bestErr = err; bestMode = m; }
              if (err < 1e8 && err > worstErr) worstErr = err;
            } catch {}
          }
          if (worstErr - bestErr > 1e-4) this._modMode = bestMode;
          this._callModify(fid, oldPFid, oldPFan, q, st, this._modMode || bestMode, newPFid, newPFan);
        } else {
          this._callModify(fid, oldPFid, oldPFan, q, st, this._modMode || "offset_quat", newPFid, newPFan);
        }
      } catch (e) {
        appendChat({ ts: "--:--", kind: "error", text: "Редактор: " + e.message });
      } finally {
        this._selfModifying = false;
      }
      this._editorSyncHashes[fid] = this._furniStateSig(st);
      this._renderEditCoords();
      if (broadcast !== false) this.syncDelta({ kind: 'furni_modify', fid, transform: { ...st, pFid: newPFid, pFan: newPFan } });
    },

    nudgeSelected(axis, dir) {
      if (!this.selectedFid || !this.policy) return;
      const st = this._readFurniTransform(this.selectedFid);
      const step = this._getSteps().move[this.stepIdx];
      st[axis] = (Number(st[axis]) || 0) + dir * step;
      this._applyFurniTransform(this.selectedFid);
    },

    rotateSelected(axisOrDir, dir) {
      if (!this.selectedFid || !this.policy) return;
      let axis = "yaw", sign = 1;
      if (typeof axisOrDir === "string") { axis = axisOrDir; sign = Number(dir) || 1; }
      else { sign = Number(axisOrDir) || 1; }
      const st = this._readFurniTransform(this.selectedFid);
      const deg = this._getSteps().rot[this.stepIdx];
      const rawAng = (Number(st[axis]) || 0) + sign * (deg * Math.PI / 180);
      st[axis] = ((rawAng + Math.PI) % (2 * Math.PI) + 2 * Math.PI) % (2 * Math.PI) - Math.PI;
      this._applyFurniTransform(this.selectedFid);
    },

    scaleSelected(dir) {
      if (!this.selectedFid || !this.policy) return;
      const st = this._readFurniTransform(this.selectedFid);
      const step = this._getSteps().scl[this.stepIdx];
      st.scale = Math.max(0.1, Math.min(8.0, (Number(st.scale) || 1) + dir * step));
      this._applyFurniTransform(this.selectedFid);
    },

    _renderEditCoords() {
      const el = $("edit-coords");
      if (!el) return;
      if (!this.selectedFid) { el.textContent = "—"; return; }
      const st = this._readFurniTransform(this.selectedFid);
      const dec = this.unitScale > 1 ? 0 : 2;
      const deg = Math.round(((st.yaw * 180 / Math.PI) % 360 + 360) % 360);
      el.textContent = `X:${st.x.toFixed(dec)} Y:${st.y.toFixed(dec)} Z:${st.z.toFixed(dec)} ↻${deg}° ×${st.scale.toFixed(2)}`;
    },

    _getAllFurniIds() {
      const ids = new Set();
      if (this.policy?.getFurnitureIds) {
        let vec = null;
        try {
          vec = this.policy.getFurnitureIds();
          if (Array.isArray(vec)) {
            for (const id of vec) { if (id && String(id) !== "0") ids.add(String(id)); }
          } else if (vec && typeof vec.size === "function" && typeof vec.get === "function") {
            const n = vec.size();
            for (let i = 0; i < n; i++) {
              const id = String(vec.get(i) || "");
              if (id && id !== "0") ids.add(id);
            }
          }
        } catch {} finally { try { vec?.delete?.(); } catch {} }
      }
      for (const f of (this.roomFurnis || [])) { if (f?.fid) ids.add(String(f.fid)); }
      for (const fid of (this.localFurnis || [])) { if (fid) ids.add(String(fid)); }
      return Array.from(ids);
    },

    _readLiveFurniState(fid) {
      if (!fid || !this.policy) return null;
      let rawOff = null, off = null;
      try {
        rawOff = this.policy.getFurnitureOffset?.(fid);
        off = this._readVec3(rawOff);
      } catch { return null; } finally { try { rawOff?.delete?.(); } catch {} }
      if (!off) return null;

      let yaw = 0, pitch = 0, roll = 0, rotOrder = 0;
      let rawYpr = null;
      try {
        rawYpr = this.policy.getFurnitureYawPitchRoll?.(fid);
        if (Array.isArray(rawYpr) || ArrayBuffer.isView(rawYpr)) {
          pitch = Number(rawYpr[0]) || 0;
          yaw = Number(rawYpr[1]) || 0;
          roll = Number(rawYpr[2]) || 0;
          if (rawYpr.length > 3 && Number.isFinite(Number(rawYpr[3]))) rotOrder = Number(rawYpr[3]);
        } else if (rawYpr && typeof rawYpr === "object") {
          if ("radX" in rawYpr || "radY" in rawYpr || "radZ" in rawYpr) {
            pitch = Number(rawYpr.radX) || 0;
            yaw = Number(rawYpr.radY) || 0;
            roll = Number(rawYpr.radZ) || 0;
            if ("orderAsFloat" in rawYpr && Number.isFinite(Number(rawYpr.orderAsFloat))) rotOrder = Number(rawYpr.orderAsFloat);
          } else if ("yaw" in rawYpr || "pitch" in rawYpr || "roll" in rawYpr) {
            yaw = Number(rawYpr.yaw) || 0;
            pitch = Number(rawYpr.pitch) || 0;
            roll = Number(rawYpr.roll) || 0;
          }
        }
      } catch {} finally { try { rawYpr?.delete?.(); } catch {} }
      if (Math.max(Math.abs(yaw), Math.abs(pitch), Math.abs(roll)) > 6.5) {
        const k = Math.PI / 180;
        yaw *= k; pitch *= k; roll *= k;
      }

      let scale = 1;
      try {
        const sc = this.policy.getFurnitureScale?.(fid);
        if (typeof sc === "number" && Number.isFinite(sc) && sc > 0) scale = sc;
      } catch {}

      let pFid = "", pFan = "";
      try {
        const p = this.policy.getParentFurnitureAttachmentNode?.(fid);
        if (p) {
          pFid = String(p.fid || "");
          pFan = String(p.fan || "");
        }
        p?.delete?.();
      } catch {}
      if (!pFan) {
        try { pFan = String(this.policy.getFurnitureNodeId?.(fid) || ""); } catch {}
      }
      if (!pFan) pFan = this.furniParents[fid] || "furniture.Floor.01";

      return { x: off[0], y: off[1], z: off[2], yaw, pitch, roll, rotOrder, scale, pFid, pFan };
    },

    _furniStateSig(st) {
      if (!st) return "";
      const r = v => Math.round((Number(v) || 0) * 10000);
      return `${r(st.x)}|${r(st.y)}|${r(st.z)}|${r(st.yaw)}|${r(st.pitch)}|${r(st.roll)}|${r(st.rotOrder)}|${r(st.scale)}|${st.pFid || ""}|${st.pFan || ""}`;
    },

    _captureEditorBaseline() {
      if (!this.running || !this.sceneEstablished || !this.policy) return;
      const hashes = {};
      for (const fid of this._getAllFurniIds()) {
        const live = this._readLiveFurniState(fid);
        if (live) hashes[fid] = this._furniStateSig(live);
      }
      this._editorSyncHashes = hashes;
    },

    _syncEditorChangesNow() {
      if (!this.running || !this.sceneEstablished || !this.policy || this._applyingRemote || this._selfModifying) return;
      const changed = {};
      let count = 0;
      for (const fid of this._getAllFurniIds()) {
        const live = this._readLiveFurniState(fid);
        if (!live) continue;
        const sig = this._furniStateSig(live);
        if (this._editorSyncHashes[fid] === undefined) {
          this._editorSyncHashes[fid] = sig;
          continue;
        }
        if (sig !== this._editorSyncHashes[fid]) {
          this._editorSyncHashes[fid] = sig;
          this.furniTransforms[fid] = { ...live };
          if (live.pFan) this.furniParents[fid] = live.pFan;
          changed[fid] = live;
          count++;
        }
      }
      if (count > 0) {
        if (this.selectedFid && changed[this.selectedFid]) this._renderEditCoords();
        this.syncDelta({ kind: "furni_batch_modify", transforms: changed });
      }
    },

    _startEditorSync() {
      clearInterval(this._editorSyncTimer);
      this._editorSyncTimer = null;
      this._captureEditorBaseline();
      this._editorSyncTimer = setInterval(() => {
        if (this.editMode) this._syncEditorChangesNow();
      }, 2000);
    },

    _stopEditorSync(flush = true) {
      if (flush) this._syncEditorChangesNow();
      clearInterval(this._editorSyncTimer);
      this._editorSyncTimer = null;
    },

    toggleEditMode() {
      if (!this.running || !this.policy || !this.NS) return;
      this.editMode = !this.editMode;
      $("edit-btn").classList.toggle("active", this.editMode);
      $("edit-bar").classList.toggle("open", this.editMode);
      this._detectUnitScale();
      try {
        if (this.editMode) {
          if (!this.selectedFid && this.roomFurnis.length) {
            this.selectedFid = this.roomFurnis[0].fid;
          }
          this.setGizmo(this.gizmoMode || "PREVIEW");
          this._startEditorSync();
        } else {
          this._stopEditorSync(true);
          this.policy.setEditBehaviorMode(this.NS.BehaviorMode.PREVIEW);
          this.policy.setGizmoMode?.(this.NS.GizmoMode.DISABLED);
          this.policy.setSeatSelectorsEnabled(this.showSeats);
          $("seats-btn").classList.toggle("active", this.showSeats);
        }
      } catch (e) {
        appendChat({ ts: "--:--", kind: "error", text: "Редактор: " + e.message });
      }
      this._updateEditBar();
    },

    selectFurniture(fid) {
      this.selectedFid = String(fid || "");
      if (this.policy && this.selectedFid) {
        delete this.furniTransforms[this.selectedFid];
        if (this.gizmoMode !== "PREVIEW") {
          try { this.policy.selectFurnitureItem?.(this.selectedFid); } catch {}
        }
        try { this.policy.focusOnFurniture?.(this.selectedFid); } catch {}
      }
      this._updateEditBar();
    },

    setGizmo(modeName) {
      this.gizmoMode = modeName || "PREVIEW";
      document.querySelectorAll("#edit-bar [data-gizmo]").forEach(b => {
        b.classList.toggle("active", b.dataset.gizmo === this.gizmoMode);
      });
      if (!this.policy || !this.NS || !this.editMode) return;
      try {
        if (this.gizmoMode === "PREVIEW") {
          this.policy.setEditBehaviorMode(this.NS.BehaviorMode.PREVIEW);
          this.policy.setGizmoMode?.(this.NS.GizmoMode.DISABLED);
          this.policy.setSeatSelectorsEnabled(this.showSeats);
          $("seats-btn").classList.toggle("active", this.showSeats);
        } else {
          this.policy.setEditBehaviorMode(this.NS.BehaviorMode.EDIT);
          this.policy.setSeatSelectorsEnabled(false);
          $("seats-btn").classList.remove("active");
          if (this.selectedFid) {
            try { this.policy.selectFurnitureItem?.(this.selectedFid); } catch {}
          }
          const gm = this.NS.GizmoMode?.[this.gizmoMode];
          if (gm !== undefined) this.policy.setGizmoMode?.(gm);
        }
      } catch {}
    },

    _updateEditBar() {
      let fid = this.selectedFid;
      if (!fid && this.editMode && this.gizmoMode !== "PREVIEW" && this.policy?.getSelectedFurnitureItemId) {
        try { fid = String(this.policy.getSelectedFurnitureItemId() || ""); } catch {}
      }
      this.selectedFid = fid;
      const has = !!fid && fid !== "0";
      $("edit-furni-sel").value = has ? fid : "";
      $("edit-focus-btn").disabled = !has;
      $("edit-reset-btn").disabled = !has;
      $("edit-del-btn").disabled = !has;
      document.querySelectorAll("#edit-pad [data-move], #edit-pad [data-rot], #edit-pad [data-scl]").forEach(b => {
        b.disabled = !has;
      });
      this._renderEditCoords();
    },

    focusSelectedFurniture() {
      if (!this.selectedFid || !this.policy) return;
      try { this.policy.focusOnFurniture(this.selectedFid); } catch {}
    },

    resetSelectedFurniture() {
      if (!this.selectedFid || !this.policy) return;
      this.furniTransforms[this.selectedFid] = { x: 0, y: 0, z: 0, yaw: 0, pitch: 0, roll: 0, scale: 1 };
      this._applyFurniTransform(this.selectedFid);
    },

    deleteSelectedFurniture() {
      if (!this.selectedFid || !this.policy || !this.NS) return;
      const fid = this.selectedFid;
      try {
        const cb = this.NS.AsyncResultParticipantOnSeatList.implement({
          onSuccess: () => {}, onFailure: () => {}
        }).deleteLater();
        this.policy.removeFurnitureItem(fid, cb);
        delete this.furniTransforms[fid];
        delete this.furniParents[fid];
        this.localFurnis = this.localFurnis.filter(x => x !== fid);
        this.syncDelta({ kind: 'furni_remove', fid });
        this.roomFurnis = this.roomFurnis.filter(x => x.fid !== fid);
        this.selectedFid = "";
        this.rebuildFurniSelect();
        this._updateEditBar();
      } catch {}
    },

    addLocalFurniture(prod, forcedFid = '', forcedNode = '', broadcast = true) {
      if (!this.policy || !this.NS || !prod || !prod.asset_url) return;
      const fid = String(forcedFid || ("loc-f-" + this._clientId.slice(2, 6) + "-" + (++this.furniSeq) + "-" + Date.now().toString(36).slice(-4)));
      if (this.localFurnis.includes(fid)) return;
      let node = "";
      const wantNode = String(prod.parent_bone || "").trim();
      const wantFloor = wantNode ? wantNode.toLowerCase().includes("floor") : String(prod.asset_url || "").includes("/classic/");
      if (forcedNode) {
        node = String(forcedNode);
      } else {
        try { node = this.policy.getNearestTargetFurnitureNodeIdWithoutAsset(prod.asset_url) || ""; } catch {}
        if (wantFloor && node && !node.toLowerCase().includes("floor")) node = "";
      }
      if (!node) node = wantNode || "furniture.Floor.01";
      this.furniParents[fid] = node;
      this.furniTransforms[fid] = { x: 0, y: 0, z: 0, yaw: 0, pitch: 0, roll: 0, rotOrder: 0, scale: 1, pFid: "", pFan: node };
      const comp = this.NS.AsyncCompletion.implement({
        onSuccess: () => {
          const pend = this._pendingFurniTransforms[fid];
          if (pend) {
            delete this._pendingFurniTransforms[fid];
            const prevRem = this._applyingRemote;
            this._applyingRemote = true;
            try {
              this.furniTransforms[fid] = { ...pend };
              if (pend.pFan) this.furniParents[fid] = pend.pFan;
              this._applyFurniTransform(fid, false);
            } catch {} finally { this._applyingRemote = prevRem; }
          } else {
            const live = this._readLiveFurniState(fid);
            if (live) this._editorSyncHashes[fid] = this._furniStateSig(live);
          }
          if (broadcast !== false) this.selectedFid = fid;
          this.rebuildFurniSelect();
          if (this.editMode) this._updateEditBar();
        },
        onFailure: (c, s, m) => { appendChat({ ts: "--:--", kind: "error", text: `addFurni FAIL (${prod.name || fid}): ${m || s || c || "err"}` }); },
      }).deleteLater();
      this.policy.addFurnitureItem(prod.asset_url, fid, "", node, Number(prod.category_id || 0), null, false, false, true, true, comp);
      this.localFurnis.push(fid);
      this.roomFurnis.unshift({ fid, label: prod.name || ("#" + (prod.pid || fid)), isPose: true });
      if (broadcast !== false) this.selectedFid = fid;
      this.rebuildFurniSelect();
      if (this.editMode) this._updateEditBar();
      if (broadcast !== false) {
        this.syncDelta({
          kind: "furni_add",
          fid,
          node,
          prod: {
            pid: String(prod.pid || ""),
            name: String(prod.name || ""),
            asset_url: String(prod.asset_url || ""),
            category_id: Number(prod.category_id || 0),
          },
        });
      }
    },

    clearLocalFurniture() {
      if (!this.policy || !this.NS) return;
      for (const fid of this.localFurnis) {
        try {
          const cb = this.NS.AsyncResultParticipantOnSeatList.implement({ onSuccess:()=>{}, onFailure:()=>{} }).deleteLater();
          this.policy.removeFurnitureItem(fid, cb);
        } catch {}
        delete this.furniTransforms[fid];
        delete this.furniParents[fid];
        delete this._pendingFurniTransforms[fid];
        delete this._editorSyncHashes[fid];
      }
      this.roomFurnis = this.roomFurnis.filter(x => !this.localFurnis.includes(x.fid));
      const oldFids = [...this.localFurnis];
      this.localFurnis = [];
      if (oldFids.length) this.syncDelta({ kind: 'furni_clear_local', fids: oldFids });
      this.rebuildFurniSelect();
    },

    swapRoomShell(roomAssetUrl, label) {
      if (!this.lastSceneData || !this.policy || !roomAssetUrl) return;
      clearTimeout(this._spawnTimer); this._spawnTimer = null;
      this.sceneEstablished = false; this.inhabited = {}; this.inhabitedAsset = {};
      this.localFurnis = []; this.roomFurnis = []; this.customRoom = true;
      this.currentRoomAssetUrl = roomAssetUrl;
      this.furniTransforms = {}; this.furniParents = {};
      this._pendingFurniTransforms = {}; this._editorSyncHashes = {};
      this.rebuildFurniSelect();
      const spec = { ...this.lastSceneData.scene_spec, roomAssetUrl, furnitureSpecs: [], participantSpecs: [] };
      this._establish(spec, this.lastSceneData.avatar_lights);
      this.syncDelta({ kind: "room_shell", asset_url: roomAssetUrl, name: label || "" });
    },

    restoreOriginalRoom() {
      if (!this.customRoom || !this.lastSceneData || !this.policy) return;
      clearTimeout(this._spawnTimer); this._spawnTimer = null;
      this.sceneEstablished = false; this.inhabited = {}; this.inhabitedAsset = {};
      this.localFurnis = []; this.customRoom = false;
      this.currentRoomAssetUrl = this.lastSceneData.scene_spec.roomAssetUrl || "";
      this.furniTransforms = {}; this.furniParents = {};
      this._pendingFurniTransforms = {}; this._editorSyncHashes = {};
      this.roomFurnis = (this.lastSceneData.scene_spec.furnitureSpecs || []).map(s => ({
        fid: String(s.instanceId),
        label: (s.isPoseProduct ? "Поза #" : "Мебель #") + s.instanceId,
        isPose: !!s.isPoseProduct,
      }));
      this.rebuildFurniSelect();
      this._establish(this.lastSceneData.scene_spec, this.lastSceneData.avatar_lights);
      this.syncDelta({ kind: "room_shell_reset" });
    },

    syncDelta(delta) {
      if (this._applyingRemote || !delta || !delta.kind) return;
      const rid = (this.lastSceneData && this.lastSceneData.room_id) || roomId || "";
      if (!rid) return;
      fetch("/api/room_sync", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ room_id: String(rid), client_id: this._clientId, delta }),
      }).catch(() => {});
    },

    _removeFurniRemote(fid) {
      if (!fid || !this.policy || !this.NS) return;
      try {
        const cb = this.NS.AsyncResultParticipantOnSeatList.implement({ onSuccess: () => {}, onFailure: () => {} }).deleteLater();
        this.policy.removeFurnitureItem(String(fid), cb);
      } catch {}
      this.roomFurnis = this.roomFurnis.filter(x => String(x.fid) !== String(fid));
      this.localFurnis = this.localFurnis.filter(x => String(x) !== String(fid));
      delete this.furniTransforms[fid];
      delete this.furniParents[fid];
      delete this._pendingFurniTransforms[fid];
      delete this._editorSyncHashes[fid];
      if (this.selectedFid === String(fid)) this.selectedFid = "";
      this.rebuildFurniSelect();
      if (this.editMode) this._updateEditBar();
    },

    _applyRemoteFurniTransform(fid, trData, deferIfMissing = false) {
      if (!fid || !trData || typeof trData !== "object") return;
      const st = {
        x: Number(trData.x || 0), y: Number(trData.y || 0), z: Number(trData.z || 0),
        yaw: Number(trData.yaw || 0), pitch: Number(trData.pitch || 0), roll: Number(trData.roll || 0),
        rotOrder: Number(trData.rotOrder || 0),
        scale: Number(trData.scale || 1),
        pFid: trData.pFid !== undefined && trData.pFid !== null ? String(trData.pFid) : "",
        pFan: trData.pFan ? String(trData.pFan) : (this.furniParents[fid] || "furniture.Floor.01"),
      };
      this.furniTransforms[fid] = st;
      if (st.pFan) this.furniParents[fid] = st.pFan;
      const existsNow = !deferIfMissing && !!this._readLiveFurniState(fid);
      if (!existsNow) {
        this._pendingFurniTransforms[fid] = { ...st };
      }
      try { this._applyFurniTransform(fid, false); } catch {}
      this._editorSyncHashes[fid] = this._furniStateSig(st);
    },

    applyRoomSyncSnapshot(snap) {
      if (!snap || typeof snap !== "object" || !this.running || !this.policy) return;
      this._applyingRemote = true;
      try {
        const curUrl = this.currentRoomAssetUrl || this.lastSceneData?.scene_spec?.roomAssetUrl || "";
        if (snap.room_shell && snap.room_shell.asset_url && curUrl !== snap.room_shell.asset_url) {
          this.pendingRoomSync = { ...snap, room_shell: null };
          this.swapRoomShell(snap.room_shell.asset_url, snap.room_shell.name || "");
          return;
        }
        if (Array.isArray(snap.furni_removed)) {
          for (const fid of snap.furni_removed) this._removeFurniRemote(fid);
        }
        const newlyAdded = new Set();
        if (Array.isArray(snap.furni_added)) {
          for (const item of snap.furni_added) {
            if (!item) continue;
            const fid = String(item.fid || item.instanceId || "");
            if (fid && this.localFurnis.includes(fid)) continue;
            const prod = item.prod || {
              pid: item.pid || "",
              name: item.name || "",
              asset_url: item.asset_url || "",
              category_id: item.category_id || 0,
            };
            if (prod.asset_url) {
              if (fid) newlyAdded.add(fid);
              this.addLocalFurniture(prod, fid, item.node || "", false);
            }
          }
        }
        if (snap.furni_modified && typeof snap.furni_modified === "object") {
          for (const [fid, trData] of Object.entries(snap.furni_modified)) {
            this._applyRemoteFurniTransform(fid, trData, newlyAdded.has(String(fid)));
          }
        }
        if (snap.ghosts && typeof snap.ghosts === "object") {
          let gChanged = false;
          for (const [uid, g] of Object.entries(snap.ghosts)) {
            if (!g || !uid || String(uid) === String(myUid)) continue;
            if (!participants[uid] || participants[uid].isGhost) {
              participants[uid] = { ...g, uid: String(uid), isGhost: true };
              this.upsertAvatar(participants[uid], false);
              gChanged = true;
            }
          }
          if (gChanged) renderPeople();
        }
        if (snap.avatar_looks && typeof snap.avatar_looks === "object") {
          for (const [uid, look] of Object.entries(snap.avatar_looks)) {
            if (!look || !look.asset_url) continue;
            customLooks[uid] = look.asset_url;
            if (Array.isArray(look.pids)) activePids[uid] = look.pids;
            if (participants[uid]) this.upsertAvatar(participants[uid], false, look.asset_url);
          }
        }
        if (snap.seat_assignments && typeof snap.seat_assignments === "object") {
          for (const [uid, seat] of Object.entries(snap.seat_assignments)) {
            if (!seat || !participants[uid]) continue;
            participants[uid].seat_furni_id = String(seat.seat_furni_id ?? seat.fid ?? "0");
            participants[uid].seat_number = Number(seat.seat_number ?? seat.seat ?? 1);
            this.upsertAvatar(participants[uid], false);
          }
        }
        if (snap.last_triggers && typeof snap.last_triggers === "object") {
          for (const [uid, trig] of Object.entries(snap.last_triggers)) {
            if (trig) this.playTrigger(uid, trig);
          }
        }
      } finally {
        this._applyingRemote = false;
      }
    },

    handleRemoteSync(delta) {
      if (!delta || typeof delta !== "object") return;
      const k = delta.kind;
      if (k === "ghost_chat" && delta.text) {
        if (String(delta.uid || "") !== String(myUid)) {
          appendChat({ ts: delta.ts || "--:--", kind: "chat", text: `${delta.who || "Ghost"}|${delta.text}` });
        }
        return;
      }
      if (k === "ghost_join" && delta.participant && delta.participant.uid) {
        const g = delta.participant;
        const uid = String(g.uid);
        if (uid && uid !== String(myUid) && (!participants[uid] || participants[uid].isGhost)) {
          participants[uid] = { ...g, uid, isGhost: true };
          renderPeople();
          if (this.running && this.policy && this.sceneEstablished) {
            this.upsertAvatar(participants[uid], false);
          }
          appendChat({ ts: "--:--", kind: "enter", text: `👻 Вошёл (Ghost): ${g.dname || g.uname || uid}` });
        }
        return;
      }
      if (k === "ghost_leave" && delta.uid) {
        const uid = String(delta.uid);
        if (uid && uid !== String(myUid) && participants[uid]?.isGhost) {
          const who = participants[uid].dname || participants[uid].uname || uid;
          delete participants[uid];
          delete customLooks[uid];
          delete activePids[uid];
          if (this.running && this.policy) this.removeAvatar(uid);
          if (controlledUid === uid) setControlled(myUid);
          else renderPeople();
          appendChat({ ts: "--:--", kind: "leave", text: `👻 Вышел (Ghost): ${who}` });
        }
        return;
      }
      if (!this.running || !this.policy) return;
      if (!this.sceneEstablished && k !== "room_shell" && k !== "room_shell_reset") {
        this._queuedRemoteDeltas.push(delta);
        return;
      }
      this._applyingRemote = true;
      try {
        if (k === "avatar_look" && delta.uid && delta.asset_url) {
          const uid = String(delta.uid);
          customLooks[uid] = delta.asset_url;
          if (Array.isArray(delta.pids)) activePids[uid] = delta.pids;
          if (participants[uid]) this.upsertAvatar(participants[uid], false, delta.asset_url);
          if (uid === controlledUid) refreshAvatarDetails(true);
        } else if (k === "avatar_look_reset" && delta.uid) {
          const uid = String(delta.uid);
          delete customLooks[uid];
          delete activePids[uid];
          if (participants[uid]) this.upsertAvatar(participants[uid], false);
        } else if (k === "trigger" && delta.uid && delta.trigger) {
          this.playTrigger(String(delta.uid), String(delta.trigger));
        } else if ((k === "seat" || k === "seat_change") && delta.uid) {
          const uid = String(delta.uid);
          if (participants[uid]) {
            participants[uid].seat_furni_id = String(delta.seat_furni_id ?? delta.fid ?? "0");
            participants[uid].seat_number = Number(delta.seat_number ?? delta.seat ?? 1);
            this.upsertAvatar(participants[uid], false);
            renderPeople();
          }
        } else if (k === "furni_add") {
          const fid = String(delta.fid || delta.instanceId || "");
          if (!fid || !this.localFurnis.includes(fid)) {
            const prod = delta.prod || {
              pid: delta.pid || "",
              name: delta.name || "",
              asset_url: delta.asset_url || "",
              category_id: delta.category_id || 0,
            };
            if (prod.asset_url) this.addLocalFurniture(prod, fid, delta.node || "", false);
          }
        } else if (k === "furni_modify" && delta.fid && delta.transform) {
          this._applyRemoteFurniTransform(String(delta.fid), delta.transform, false);
        } else if (k === "furni_batch_modify" && delta.transforms && typeof delta.transforms === "object") {
          for (const [fid, trData] of Object.entries(delta.transforms)) {
            this._applyRemoteFurniTransform(String(fid), trData, false);
          }
        } else if (k === "furni_remove" && delta.fid) {
          this._removeFurniRemote(String(delta.fid));
        } else if (k === "furni_clear_local" && Array.isArray(delta.fids)) {
          for (const fid of delta.fids) this._removeFurniRemote(String(fid));
        } else if (k === "room_shell" && delta.asset_url) {
          this._queuedRemoteDeltas = [];
          this.swapRoomShell(delta.asset_url, delta.name || "");
        } else if (k === "room_shell_reset") {
          this._queuedRemoteDeltas = [];
          this.restoreOriginalRoom();
        }
      } finally {
        this._applyingRemote = false;
      }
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
      clearTimeout(this._progTimer); this._progTimer = null;
      clearTimeout(this._progHardTimer); this._progHardTimer = null;
      this._stopEditorSync(false);
      this.starting = false; this.running = false; this.sceneEstablished = false;
      this.editMode = false; this.selectedFid = "";
      $("edit-btn").classList.remove("active");
      $("edit-bar").classList.remove("open");
      $("seats-btn").classList.toggle("active", this.showSeats);
      this.inhabited = {}; this.inhabitedAsset = {};
      this.localFurnis = []; this.roomFurnis = []; this.customRoom = false; this.furniTransforms = {}; this.furniParents = {}; this._modMode = null;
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
  $("edit-step-btn").addEventListener("click", () => viewer3D.cycleStep());

  function bindHold(btn, fn) {
    let t1 = null, t2 = null;
    const stop = () => { clearTimeout(t1); clearInterval(t2); t1 = t2 = null; };
    btn.addEventListener("pointerdown", e => {
      if (btn.disabled) return;
      e.preventDefault();
      fn();
      stop();
      t1 = setTimeout(() => { t2 = setInterval(fn, 85); }, 260);
    });
    btn.addEventListener("pointerup", stop);
    btn.addEventListener("pointerleave", stop);
    btn.addEventListener("pointercancel", stop);
  }
  document.querySelectorAll("#edit-pad [data-move]").forEach(btn => {
    const [axis, dir] = btn.dataset.move.split(":");
    bindHold(btn, () => viewer3D.nudgeSelected(axis, Number(dir)));
  });
  document.querySelectorAll("#edit-pad [data-rot]").forEach(btn => {
    const parts = btn.dataset.rot.split(":");
    if (parts.length === 2) bindHold(btn, () => viewer3D.rotateSelected(parts[0], Number(parts[1])));
    else bindHold(btn, () => viewer3D.rotateSelected("yaw", Number(parts[0])));
  });
  document.querySelectorAll("#edit-pad [data-scl]").forEach(btn => {
    const dir = Number(btn.dataset.scl);
    bindHold(btn, () => viewer3D.scaleSelected(dir));
  });

  // --- Чат, комната, логин ---
  function sendChat() {
    const inp = $("chat-input"), txt = inp.value.trim();
    if (!txt) return;
    inp.value = "";
    apiPost("/api/action", { action: "send_chat", text: txt });
  }
  $("chat-send").addEventListener("click", sendChat);
  $("chat-input").addEventListener("keydown", e => { if (e.key === "Enter") sendChat(); });

  // --- Браузер комнат ---
  let roomTab = "public";
  let roomsList = [];
  let roomsNextUrl = "";
  let roomsLoading = false;
  let roomsLoadedOnce = false;

  function enterRoomById(rid) {
    const val = String(rid || "").trim();
    if (!val) return;
    $("room-input").value = val;
    apiPost("/api/action", { action: "enter_room", room: val });
    toggleDrawer(false);
  }

  async function loadRooms(tab, reset = true) {
    if (roomsLoading) return;
    roomTab = tab || roomTab;
    roomsLoading = true;
    roomsLoadedOnce = true;
    document.querySelectorAll(".r-tab").forEach(b => b.classList.toggle("active", b.dataset.rtab === roomTab));
    const isPub = roomTab === "public";
    $("rooms-search-bar").style.display = "flex";
    $("rooms-lang").style.display = isPub ? "block" : "none";
    $("rooms-go-btn").style.display = isPub ? "inline-flex" : "none";
    $("rooms-q").placeholder = isPub ? tr("rooms_q_pub") : tr("rooms_q_filt");
    if (reset) {
      roomsList = [];
      roomsNextUrl = "";
      $("rooms-list").innerHTML = "";
    }
    $("rooms-status").textContent = tr("rooms_loading");
    $("rooms-more-btn").disabled = true;
    try {
      let url = `/api/rooms?tab=${encodeURIComponent(roomTab)}`;
      if (!reset && roomsNextUrl) {
        url += `&next=${encodeURIComponent(roomsNextUrl)}`;
      } else if (isPub) {
        const q = ($("rooms-q").value || "").trim();
        const lang = $("rooms-lang").value || "";
        if (q) url += `&q=${encodeURIComponent(q)}`;
        if (lang) url += `&lang=${encodeURIComponent(lang)}`;
      }
      const data = await (await fetch(url, { cache: "no-store" })).json();
      if (!data.ok) throw new Error(data.error || "Ошибка");
      const seen = new Set(roomsList.map(x => x.room_id));
      for (const r of (data.rooms || [])) {
        if (!seen.has(r.room_id)) {
          seen.add(r.room_id);
          roomsList.push(r);
        }
      }
      roomsNextUrl = data.next_url || "";
      renderRooms(data.note || "");
    } catch (e) {
      $("rooms-status").textContent = "Ошибка: " + e.message;
    } finally {
      roomsLoading = false;
      $("rooms-more-btn").disabled = false;
    }
  }

  function renderRooms(note = "") {
    const box = $("rooms-list");
    box.innerHTML = "";
    const q = roomTab !== "public" ? ($("rooms-q").value || "").trim().toLowerCase() : "";
    const list = q
      ? roomsList.filter(r =>
          (r.name || "").toLowerCase().includes(q) ||
          (r.owner || "").toLowerCase().includes(q) ||
          (r.room_id || "").includes(q))
      : roomsList;
    const baseTxt = list.length
      ? tr("rooms_count", `${list.length}${roomsNextUrl && !q ? "+" : ""}`)
      : tr("rooms_none");
    const noteTxt = (curLang === "en" && note === "IMVU ограничил поиск, показан список Explore")
      ? "IMVU throttled search, showing Explore"
      : note;
    $("rooms-status").textContent = noteTxt ? `${baseTxt} (${noteTxt})` : baseTxt;
    $("rooms-more-btn").style.display = (roomsNextUrl && !q) ? "block" : "none";

    for (const r of list) {
      const card = document.createElement("div");
      card.className = "room-card";
      if (r.image) {
        const img = document.createElement("img");
        img.className = "room-thumb";
        img.loading = "lazy";
        img.src = proxyImgUrl(r.image);
        card.appendChild(img);
      } else {
        const ph = document.createElement("div");
        ph.className = "room-thumb";
        ph.textContent = r.is_private ? "🔒" : "🏠";
        card.appendChild(ph);
      }
      const tags = [];
      if (r.is_private) tags.push(tr("priv_room"));
      tags.push(`👥 ${r.occupancy}/${r.capacity}`);
      if (r.language) tags.push(r.language);
      if (r.rating === "AP") tags.push("AP");
      if (r.owner) tags.push(r.owner);
      card.appendChild(makeInfoNode(r.name, tags.join(" • ")));
      card.title = `ID: ${r.room_id}`;
      card.addEventListener("click", () => enterRoomById(r.room_id));
      box.appendChild(card);
    }
  }

  document.querySelectorAll(".r-tab").forEach(btn => {
    btn.addEventListener("click", () => loadRooms(btn.dataset.rtab, true));
  });
  $("rooms-go-btn").addEventListener("click", () => loadRooms("public", true));
  $("rooms-q").addEventListener("keydown", e => { if (e.key === "Enter" && roomTab === "public") loadRooms("public", true); });
  $("rooms-q").addEventListener("input", () => { if (roomTab !== "public") renderRooms(); });
  $("rooms-lang").addEventListener("change", () => loadRooms("public", true));
  $("rooms-more-btn").addEventListener("click", () => loadRooms(roomTab, false));


  // --- Друзья и онлайн-статус ---
  let friendsList = [];
  let friendsLoaded = false;

  async function loadFriends(force = true) {
    if (!force && friendsLoaded) { renderFriends(); return; }
    $("friends-status").textContent = tr("friends_loading");
    try {
      const data = await (await fetch("/api/friends", { cache: "no-store" })).json();
      if (!data.ok) throw new Error(data.error || "Error");
      friendsList = data.friends || [];
      friendsLoaded = true;
      renderFriends();
    } catch (e) {
      $("friends-status").textContent = tr("err_prefix") + e.message;
    }
  }

  function renderFriends() {
    const q = ($("friends-filter").value || "").trim().toLowerCase();
    const list = q
      ? friendsList.filter(f => (f.name || "").toLowerCase().includes(q) || String(f.uid || "").includes(q))
      : friendsList;
    const onlineCnt = friendsList.filter(f => f.online).length;
    $("friends-status").textContent = list.length
      ? tr("friends_count", list.length, onlineCnt)
      : tr("friends_none");
    const box = $("friends-list");
    box.innerHTML = "";
    for (const f of list) {
      const card = document.createElement("div");
      card.className = "item-card";
      if (f.avatar) {
        const img = document.createElement("img");
        img.className = "thumb";
        img.loading = "lazy";
        img.src = proxyImgUrl(f.avatar);
        card.appendChild(img);
      }
      const stateTxt = f.online ? tr("online_lbl") : tr("offline_lbl");
      const sub = f.room_id ? `${stateTxt} • ${f.room_id}` : (f.status ? `${stateTxt} • ${f.status}` : stateTxt);
      card.appendChild(makeInfoNode(f.name, sub));
      if (f.room_id) {
        const goBtn = document.createElement("button");
        goBtn.className = "btn sm primary";
        goBtn.textContent = "🚪";
        goBtn.title = tr("join_friend_room");
        goBtn.addEventListener("click", () => enterRoomById(f.room_id));
        card.appendChild(goBtn);
      }
      box.appendChild(card);
    }
  }


  let friendsTimer = null;

  function isFriendsTabActive() {
    const drawerOpen = $("drawer")?.classList.contains("open");
    const paneActive = $("pane-friends")?.classList.contains("active");
    const gateHidden = $("gate-overlay")?.classList.contains("hidden");
    return Boolean(drawerOpen && paneActive && gateHidden && document.visibilityState === "visible");
  }

  function syncFriendsAutoRefresh() {
    if (isFriendsTabActive()) {
      if (!friendsTimer) {
        friendsTimer = setInterval(() => {
          if (isFriendsTabActive()) loadFriends(true);
        }, 60000);
      }
    } else if (friendsTimer) {
      clearInterval(friendsTimer);
      friendsTimer = null;
    }
  }

  document.addEventListener("visibilitychange", syncFriendsAutoRefresh);

  $("friends-reload-btn").addEventListener("click", () => loadFriends(true));
  $("friends-filter").addEventListener("input", renderFriends);

  $("enter-btn").addEventListener("click", () => enterRoomById($("room-input").value));
  $("leave-btn").addEventListener("click", () => apiPost("/api/action", { action: "leave_room" }));
  $("login-btn").addEventListener("click", () => {
    $("auth-status").textContent = tr("sending");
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
    $("enter-btn").disabled = false;
    $("leave-btn").disabled = !conn;
    $("drawer-room").textContent = conn ? `${tr("in_room")} ${rid}` : tr("not_in_room");
    if (viewer3D.running && (!conn || (prev && rid !== prev))) viewer3D.stop();
    viewer3D.updateUI();
  }

  // --- Локализация RU / EN ---
  const I18N = {
    ru: {
      gate_title: "🔐 Доступ к IMVU 3D",
      gate_hint: "Введите 10-значный ключ из терминала для входа.",
      gate_btn: "Войти",
      gate_empty: "Введите 10-значный ключ.",
      gate_bad: "Неверный ключ доступа.",
      gate_err_net: "Ошибка соединения с сервером.",
      you: "Вы",
      menu: "Меню",
      focus: "Камера на управляемого",
      seats: "Показать/скрыть места",
      edit: "Редактор мебели и поз",
      fs: "Полный экран",
      stop3d: "Выключить 3D",
      scale: "Масштаб:",
      sound: "Звуки",
      start3d: "▶ Запустить 3D",
      idle_need_room: "Откройте меню ☰ → «⚙ Вход», чтобы войти в комнату.",
      idle_ready: "Комната {0} готова. Нажмите «Запустить 3D».",
      not_in_room: "⚪ Не в комнате",
      in_room: "🟢 Комната",
      tab_people: "👥 Люди",
      tab_worn: "🧥 Надето",
      tab_triggers: "⚡ Триггеры",
      tab_imvu: "👔 Наряды",
      tab_inv: "📦 Вещи",
      tab_mine: "🎒 Заметки",
      tab_friends: "👥 Друзья",
      tab_room: "⚙ Вход",
      npc_ph: "Имя нового NPC…",
      people_hint: "Нажмите «🎮», чтобы управлять персонажем, смотреть его триггеры/вещи и переодевать.",
      seat: "Место",
      controlled: "Управляется",
      control: "Управлять",
      worn_default: "Предметы на управляемом персонаже",
      worn_count: "Надето ({0}) на {1}:",
      worn_none: "Предметы не найдены.",
      worn_loading: "Загружаю надетые предметы…",
      worn_no_av: "Нет активного аватара.",
      worn_base_err: "Базовый скелет (#80/#191) снять нельзя.",
      worn_rm: "Снять предмет",
      worn_removing: "Снимаю #{0}…",
      trig_ph: "Поиск триггера…",
      trig_hint: "Анимации текущего персонажа (для себя также отправляется *imvu:trigger в чат).",
      trig_loading: "Загружаю триггеры…",
      trig_count: "Триггеров: {0} ({1})",
      trig_none: "Триггеры не найдены.",
      imvu_reload: "🔄 Загрузить наряды с IMVU",
      imvu_hint: "Наряды надеваются на текущего управляемого персонажа.",
      imvu_loading: "Загружаю наряды с IMVU…",
      imvu_found: "Найдено: {0}. Клик наденет на управляемого.",
      imvu_wearing: "Надеваю «{0}»…",
      imvu_worn: "Надето: {0}",
      start3d_first: "Сначала запустите 3D.",
      inv_ph: "Поиск по названию или PID…",
      inv_all: "Все категории",
      inv_avatar: "👕 Одежда и аксессуары",
      inv_male: "♂ Мужское",
      inv_female: "♀ Женское",
      inv_furniture: "🪑 Мебель и позы",
      inv_room: "🏠 Комнаты",
      inv_hint: "Клик надевает/снимает вещь на управляемого персонажа.",
      inv_loading: "Загружаю весь инвентарь…",
      inv_refreshing: "Обновляю весь инвентарь с IMVU…",
      inv_count: "Вещей: {0} из {1}",
      cache_tag: " (кэш)",
      placed: "Поставлено: {0}",
      room_shell: "Коробка: {0}",
      removing_name: "Снимаю «{0}»…",
      wearing_name: "Надеваю «{0}»…",
      mine_name_ph: "Название (необязательно)",
      mine_pids_ph: "PID или ссылка (можно несколько через пробел)",
      base_cur: "База: Текущий",
      base_m: "♂ Чистый (191)",
      base_f: "♀ Чистый (80)",
      kind_auto: "Тип: Авто",
      kind_av: "👕 Аватар",
      kind_furn: "🪑 Мебель/Поза",
      kind_room: "🏠 Коробка",
      apply: "Применить",
      save: "💾 Сохранить",
      reset_btn: "↩ Сбросить образ / комнату",
      mine_hint: "Локальные наборы (работают без покупки).",
      enter_pid: "Введите PID или ссылку.",
      enter_pid_save: "Введите PID для сохранения.",
      applying: "Применяю…",
      saved_mine: "Сохранено в «Заметки».",
      reset_done: "Сброшено.",
      worn_on: "Надето на {0}",
      manual_room: "Ручной вход (ID или ссылка)",
      room_ph: "Ссылка или ID (211802880-163)",
      enter: "Войти",
      leave: "Выйти",
      rtab_pub: "🌐 Публ.",
      rtab_my: "🔒 Мои",
      rtab_rec: "🕒 Нед.",
      rtab_fav: "⭐ Избр.",
      rooms_q_pub: "Поиск публичных комнат…",
      rooms_q_filt: "Фильтр по названию…",
      lang_all: "Все",
      rooms_hint: "Нажмите на комнату для входа.",
      rooms_loading: "Загружаю комнаты…",
      rooms_count: "Комнат: {0}",
      rooms_none: "Комнаты не найдены.",
      load_more: "⬇ Загрузить ещё",
      priv_room: "🔒 Приватная",
      imvu_acc: "🔑 Аккаунт IMVU",
      login_u: "Логин",
      login_p: "Пароль",
      login_2fa: "2FA код (если нужен)",
      login_btn: "Авторизоваться",
      sending: "Отправляю…",
      furni_none: "— Мебель / Поза —",
      pose_lbl: "Поза #",
      furni_lbl: "Мебель #",
      chat_ph: "Сообщение…",
      err_prefix: "Ошибка: ",
      lock_title: "Заблокировать доступ",
      join_friend_room: "Войти в комнату",
      offline_lbl: "⚪ Оффлайн",
      online_lbl: "🟢 Онлайн",
      friends_none: "Друзья не найдены.",
      friends_count: "Друзей: {0} • Онлайн: {1}",
      friends_loading: "Загружаю друзей…",
      friends_hint: "Нажмите «🔄», чтобы загрузить список друзей.",
      friends_ph: "Поиск друга…",
      admin_title: "👑 Ключи доступа",
      admin_hint: "Создайте ключ для другого пользователя. У него будет отдельный профиль без ваших данных и без админки.",
      admin_label_ph: "Имя / заметка (необязательно)",
      admin_create: "+ Ключ",
      admin_empty: "Пользовательских ключей пока нет.",
      admin_copied: "Ключ скопирован: {0}",
      admin_created: "Создан ключ: {0}",
      admin_deleted: "Ключ удалён.",
      admin_online: "В комнате {0}",
      admin_offline: "Оффлайн",
    },
    en: {
      gate_title: "🔐 IMVU 3D Access",
      gate_hint: "Enter the 10-character key from the terminal.",
      gate_btn: "Unlock",
      gate_empty: "Enter the 10-character key.",
      gate_bad: "Invalid access key.",
      gate_err_net: "Server connection error.",
      you: "You",
      menu: "Menu",
      focus: "Focus controlled avatar",
      seats: "Toggle seat nodes",
      edit: "Furniture & pose editor",
      fs: "Fullscreen",
      stop3d: "Stop 3D",
      scale: "Scale:",
      sound: "Sound",
      start3d: "▶ Start 3D",
      idle_need_room: "Open menu ☰ → '⚙ Rooms' to join a room.",
      idle_ready: "Room {0} is ready. Click 'Start 3D'.",
      not_in_room: "⚪ Not in room",
      in_room: "🟢 Room",
      tab_people: "👥 People",
      tab_worn: "🧥 Worn",
      tab_triggers: "⚡ Triggers",
      tab_imvu: "👔 Outfits",
      tab_inv: "📦 Inventory",
      tab_mine: "🎒 Notes",
      tab_friends: "👥 Friends",
      tab_room: "⚙ Rooms",
      npc_ph: "New NPC name…",
      people_hint: "Click '🎮' to control an avatar, view its items/triggers and change outfits.",
      seat: "Seat",
      controlled: "Controlled",
      control: "Control",
      worn_default: "Items worn by controlled avatar",
      worn_count: "Worn ({0}) on {1}:",
      worn_none: "No items found.",
      worn_loading: "Loading worn items…",
      worn_no_av: "No active avatar.",
      worn_base_err: "Base body (#80/#191) cannot be removed.",
      worn_rm: "Remove item",
      worn_removing: "Removing #{0}…",
      trig_ph: "Search trigger…",
      trig_hint: "Current avatar actions (also sends *imvu:trigger to chat for yourself).",
      trig_loading: "Loading triggers…",
      trig_count: "Triggers: {0} ({1})",
      trig_none: "No triggers found.",
      imvu_reload: "🔄 Load IMVU Outfits",
      imvu_hint: "Outfits are equipped onto the currently controlled avatar.",
      imvu_loading: "Loading outfits from IMVU…",
      imvu_found: "Found: {0}. Click to equip.",
      imvu_wearing: "Equipping '{0}'…",
      imvu_worn: "Equipped: {0}",
      start3d_first: "Start 3D first.",
      inv_ph: "Search by name or PID…",
      inv_all: "All categories",
      inv_avatar: "👕 Clothing & Accessories",
      inv_male: "♂ Male",
      inv_female: "♀ Female",
      inv_furniture: "🪑 Furniture & Poses",
      inv_room: "🏠 Rooms",
      inv_hint: "Click to equip/unequip item on the controlled avatar.",
      inv_loading: "Loading full inventory…",
      inv_refreshing: "Refreshing full inventory from IMVU…",
      inv_count: "Items: {0} of {1}",
      cache_tag: " (cached)",
      placed: "Placed: {0}",
      room_shell: "Room shell: {0}",
      removing_name: "Removing '{0}'…",
      wearing_name: "Equipping '{0}'…",
      mine_name_ph: "Name (optional)",
      mine_pids_ph: "PID or URL (space-separated for multiple)",
      base_cur: "Base: Current",
      base_m: "♂ Clean (191)",
      base_f: "♀ Clean (80)",
      kind_auto: "Type: Auto",
      kind_av: "👕 Avatar",
      kind_furn: "🪑 Furniture/Pose",
      kind_room: "🏠 Room Shell",
      apply: "Apply",
      save: "💾 Save",
      reset_btn: "↩ Reset look / room",
      mine_hint: "Local sets (work without owning).",
      enter_pid: "Enter a PID or URL.",
      enter_pid_save: "Enter a PID to save.",
      applying: "Applying…",
      saved_mine: "Saved to Notes.",
      reset_done: "Reset complete.",
      worn_on: "Equipped on {0}",
      manual_room: "Manual entry (ID or URL)",
      room_ph: "Room URL or ID (211802880-163)",
      enter: "Enter",
      leave: "Leave",
      rtab_pub: "🌐 Public",
      rtab_my: "🔒 My",
      rtab_rec: "🕒 Recent",
      rtab_fav: "⭐ Fav",
      rooms_q_pub: "Search public rooms…",
      rooms_q_filt: "Filter by name…",
      lang_all: "All",
      rooms_hint: "Click a room to enter.",
      rooms_loading: "Loading rooms…",
      rooms_count: "Rooms: {0}",
      rooms_none: "No rooms found.",
      load_more: "⬇ Load more",
      priv_room: "🔒 Private",
      imvu_acc: "🔑 IMVU Account",
      login_u: "Username",
      login_p: "Password",
      login_2fa: "2FA code (if needed)",
      login_btn: "Sign In",
      sending: "Sending…",
      furni_none: "— Furniture / Pose —",
      pose_lbl: "Pose #",
      furni_lbl: "Furniture #",
      chat_ph: "Message…",
      err_prefix: "Error: ",
      lock_title: "Lock access",
      join_friend_room: "Join room",
      offline_lbl: "⚪ Offline",
      online_lbl: "🟢 Online",
      friends_none: "No friends found.",
      friends_count: "Friends: {0} • Online: {1}",
      friends_loading: "Loading friends…",
      friends_hint: "Click «🔄» to load friends.",
      friends_ph: "Search friend…",
      admin_title: "👑 Access Keys",
      admin_hint: "Create a key for another user. They get an isolated session without your cookies or admin panel.",
      admin_label_ph: "Name / note (optional)",
      admin_create: "+ Key",
      admin_empty: "No user keys yet.",
      admin_copied: "Key copied: {0}",
      admin_created: "Created key: {0}",
      admin_deleted: "Key revoked.",
      admin_online: "In room {0}",
      admin_offline: "Offline",
    },
  };

  let curLang = localStorage.getItem("imvu_lang") === "en" ? "en" : "ru";
  let eventSource = null;
  let appInitialized = false;
  let isAdmin = false;

  function tr(key, ...args) {
    let s = (I18N[curLang] && I18N[curLang][key]) || I18N.ru[key] || key;
    args.forEach((a, i) => { s = s.replace(`{${i}}`, String(a ?? "")); });
    return s;
  }
  function translateChatText(kind, text) {
    const s = String(text || "");
    if (curLang !== "en" || kind === "chat" || kind === "self") return s;
    const exact = {
      "Вы вышли из комнаты.": "You left the room.",
      "Вы не в комнате.": "You are not in a room.",
      "Переподключение через 5 сек…": "Reconnecting in 5s…",
      "Неверный ID комнаты (пример: 211802880-163).": "Invalid room ID (example: 211802880-163).",
      "Сначала авторизуйтесь в меню ☰ → ⚙ Вход.": "Sign in first via ☰ → ⚙ Rooms.",
    };
    if (exact[s]) return exact[s];
    const rules = [
      [/^Вхожу в комнату (.+?)…$/, "Joining room $1…"],
      [/^Вы вошли в комнату (.+?)\.$/, "Joined room $1."],
      [/^➡ Вошёл: (.+)$/, "➡ Joined: $1"],
      [/^⬅ Вышел: (.+)$/, "⬅ Left: $1"],
      [/^🔄 Обновил образ: (.+)$/, "🔄 Updated outfit: $1"],
      [/^Ошибка входа: (.+)$/, "Join error: $1"],
      [/^Ошибка смены места: (.+)$/, "Seat change error: $1"],
      [/^REST ошибка: (.+)$/, "REST error: $1"],
      [/^WS ошибка: (.+)$/, "WS error: $1"],
      [/^3D ошибка: (.+)$/, "3D error: $1"],
      [/^Редактор: (.+)$/, "Editor: $1"],
    ];
    for (const [re, rep] of rules) {
      if (re.test(s)) return s.replace(re, rep);
    }
    return s;
  }

  function translateAuthText(text) {
    const s = String(text || "");
    if (curLang !== "en") return s;
    if (s === "Не авторизован") return "Not signed in";
    const rules = [
      [/^Авторизован \(ID: (\d+)\)$/, "Signed in (ID: $1)"],
      [/^Вход выполнен \(ID: (\d+)\)$/, "Signed in (ID: $1)"],
      [/^Код 2FA отправлен на (.+)$/, "2FA code sent to $1"],
      [/^Ошибка авторизации: (.+)$/, "Auth error: $1"],
      [/^Не удалось извлечь данные сессии\.$/, "Failed to extract session data."],
    ];
    for (const [re, rep] of rules) {
      if (re.test(s)) return s.replace(re, rep);
    }
    return s;
  }

  function setAuthStatusText(raw) {
    const el = $("auth-status");
    if (!el) return;
    el.dataset.rawAuth = raw || "";
    el.textContent = translateAuthText(raw || "");
  }


  function applyLang(lang) {
    curLang = lang === "en" ? "en" : "ru";
    localStorage.setItem("imvu_lang", curLang);
    document.documentElement.lang = curLang;

    document.querySelectorAll(".lang-btn").forEach(b => b.classList.toggle("active", b.dataset.lang === curLang));
    if ($("lang-toggle-btn")) $("lang-toggle-btn").textContent = curLang.toUpperCase();
    if ($("lock-btn")) $("lock-btn").title = tr("lock_title");
    if ($("admin-title")) $("admin-title").textContent = tr("admin_title");
    if ($("admin-hint")) $("admin-hint").textContent = tr("admin_hint");
    if ($("admin-label")) $("admin-label").placeholder = tr("admin_label_ph");
    if ($("admin-create-btn")) $("admin-create-btn").textContent = tr("admin_create");


    // Экран ключа
    $("gate-title").textContent = tr("gate_title");
    $("gate-hint").textContent = tr("gate_hint");
    $("gate-submit").textContent = tr("gate_btn");

    // Верхняя панель и 3D-экран
    $("burger-btn").title = tr("menu");
    $("focus-btn").title = tr("focus");
    $("seats-btn").title = tr("seats");
    $("edit-btn").title = tr("edit");
    $("fs-btn").title = tr("fs");
    $("stop3d-btn").title = tr("stop3d");
    $("lbl-scale").textContent = tr("scale");
    $("lbl-sound").textContent = tr("sound");
    $("start3d-btn").textContent = tr("start3d");

    // Вкладки меню
    const tabMap = {
      people: "tab_people", worn: "tab_worn", triggers: "tab_triggers",
      imvu: "tab_imvu", inv: "tab_inv", mine: "tab_mine", friends: "tab_friends", room: "tab_room",
    };
    document.querySelectorAll(".d-tab").forEach(b => {
      const k = tabMap[b.dataset.pane];
      if (k) b.textContent = tr(k);
    });

    // Поля и подписи вкладок
    $("npc-name").placeholder = tr("npc_ph");
    if ($("lbl-people-hint")) $("lbl-people-hint").textContent = tr("people_hint");
    $("trig-filter").placeholder = tr("trig_ph");
    $("imvu-reload-btn").textContent = tr("imvu_reload");
    $("inv-search").placeholder = tr("inv_ph");
    const invOptMap = { all: "inv_all", avatar: "inv_avatar", male: "inv_male", female: "inv_female", furniture: "inv_furniture", room: "inv_room" };
    [...$("inv-filter").options].forEach(o => { if (invOptMap[o.value]) o.textContent = tr(invOptMap[o.value]); });

    $("mine-name").placeholder = tr("mine_name_ph");
    $("mine-pids").placeholder = tr("mine_pids_ph");
    const mgMap = { auto: "base_cur", male: "base_m", female: "base_f" };
    [...$("mine-gender").options].forEach(o => { if (mgMap[o.value]) o.textContent = tr(mgMap[o.value]); });
    const mkMap = { auto: "kind_auto", avatar: "kind_av", furniture: "kind_furn", room: "kind_room" };
    [...$("mine-kind").options].forEach(o => { if (mkMap[o.value]) o.textContent = tr(mkMap[o.value]); });
    $("mine-apply-btn").textContent = tr("apply");
    $("mine-save-btn").textContent = tr("save");
    $("mine-reset-btn").textContent = tr("reset_btn");

    if ($("lbl-manual-room")) $("lbl-manual-room").textContent = tr("manual_room");
    $("friends-filter").placeholder = tr("friends_ph");
    $("room-input").placeholder = tr("room_ph");
    $("enter-btn").textContent = tr("enter");
    $("leave-btn").textContent = tr("leave");
    const rtabMap = { public: "rtab_pub", my: "rtab_my", recent: "rtab_rec", fav: "rtab_fav" };
    document.querySelectorAll(".r-tab").forEach(b => {
      const k = rtabMap[b.dataset.rtab];
      if (k) b.textContent = tr(k);
    });
    const allLangOpt = $("rooms-lang").querySelector('option[value=""]');
    if (allLangOpt) allLangOpt.textContent = tr("lang_all");
    $("rooms-q").placeholder = roomTab === "public" ? tr("rooms_q_pub") : tr("rooms_q_filt");
    $("rooms-more-btn").textContent = tr("load_more");
    const authSum = document.querySelector("#auth-details summary");
    if (authSum) authSum.textContent = tr("imvu_acc");
    $("login-user").placeholder = tr("login_u");
    $("login-pass").placeholder = tr("login_p");
    $("login-2fa").placeholder = tr("login_2fa");
    $("login-btn").textContent = tr("login_btn");
    $("chat-input").placeholder = tr("chat_ph");

    if (!lastInfoKey) {
      $("worn-status").textContent = tr("worn_default");
      $("trig-status").textContent = tr("trig_hint");
    }
    if (!imvuOutfits.length) $("imvu-status").textContent = tr("imvu_hint");
    if (!invItems.length) $("inv-status").textContent = tr("inv_hint");
    $("mine-status").textContent = tr("mine_hint");
    if (!roomsList.length) $("rooms-status").textContent = tr("rooms_hint");

    document.querySelectorAll("#chat-feed span[data-raw-text]").forEach(el => {
      el.textContent = translateChatText(el.dataset.kind, el.dataset.rawText);
    });
    if ($("auth-status")?.dataset.rawAuth) {
      $("auth-status").textContent = translateAuthText($("auth-status").dataset.rawAuth);
    }
    if (appInitialized) {
      updateTargetBadge();
      applyState(connected, roomId);
      renderPeople();
      viewer3D.rebuildFurniSelect();
      if (lastInfoKey) { renderWornItems(); renderTriggers(); }
      if (invItems.length) renderInventory();
      if (roomsList.length) renderRooms();
    } else {
      viewer3D.updateUI();
    }
  }

  function showGate(msg = "") {
    if (eventSource) { try { eventSource.close(); } catch {} eventSource = null; }
    if (viewer3D.running) viewer3D.stop();
    myUid = ""; controlledUid = ""; participants = {};
    customLooks = {}; activePids = {}; lastInfoKey = "";
    imvuOutfits = []; invItems = []; friendsLoaded = false; roomsLoadedOnce = false;
    setAdminMode(false);
    toggleDrawer(false);
    syncFriendsAutoRefresh();
    $("gate-err").textContent = msg;
    $("gate-overlay").classList.remove("hidden");
    setTimeout(() => $("gate-key").focus(), 50);
  }

  async function submitGateKey() {
    const key = ($("gate-key").value || "").trim().toUpperCase();
    if (!key) { $("gate-err").textContent = tr("gate_empty"); return; }
    $("gate-submit").disabled = true;
    $("gate-err").textContent = "";
    try {
      const r = await fetch("/api/unlock", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ key }),
      });
      const data = await r.json();
      if (!r.ok || !data.ok) {
        $("gate-err").textContent = tr("gate_bad");
        $("gate-key").select();
        return;
      }
      $("gate-key").value = "";
      setAdminMode(!!data.is_admin);
      $("gate-overlay").classList.add("hidden");
      await init();
    } catch {
      $("gate-err").textContent = tr("gate_err_net");
    } finally {
      $("gate-submit").disabled = false;
    }
  }

  document.querySelectorAll(".lang-btn").forEach(btn => {
    btn.addEventListener("click", () => applyLang(btn.dataset.lang));
  });
  $("lang-toggle-btn").addEventListener("click", () => applyLang(curLang === "ru" ? "en" : "ru"));
  $("lock-btn").addEventListener("click", async () => {
    try { await fetch("/api/lock", { method: "POST", headers: { "Content-Type": "application/json" }, body: "{}" }); } catch {}
    showGate("");
  });

  function setAdminMode(flag) {
    isAdmin = !!flag;
    if ($("admin-btn")) $("admin-btn").style.display = isAdmin ? "inline-flex" : "none";
    if (!isAdmin && $("admin-modal")) $("admin-modal").classList.remove("open");
  }

  async function loadAdminKeys() {
    if (!isAdmin) return;
    $("admin-status").textContent = "";
    try {
      const r = await fetch("/api/admin/keys", { cache: "no-store" });
      if (!r.ok) return;
      const data = await r.json();
      const list = data.keys || [];
      const box = $("admin-list");
      box.innerHTML = "";
      if (!list.length) {
        box.innerHTML = `<div class="hint">${tr("admin_empty")}</div>`;
        return;
      }
      for (const k of list) {
        const card = document.createElement("div");
        card.className = "item-card";
        const info = document.createElement("div");
        info.className = "item-info";
        const t = document.createElement("div");
        t.className = "item-title";
        t.innerHTML = `<span class="key-code">${k.key}</span>${k.label ? " — " + k.label.replace(/</g, "&lt;") : ""}`;
        const s = document.createElement("div");
        s.className = "item-sub";
        const stTxt = k.connected ? tr("admin_online", k.room_id) : tr("admin_offline");
        s.textContent = `${stTxt}${k.imvu_uid ? " • IMVU:" + k.imvu_uid : ""}`;
        info.appendChild(t);
        info.appendChild(s);
        card.appendChild(info);

        const cpBtn = document.createElement("button");
        cpBtn.className = "btn sm";
        cpBtn.textContent = "📋";
        cpBtn.addEventListener("click", () => {
          navigator.clipboard?.writeText(k.key).catch(() => {});
          $("admin-status").textContent = tr("admin_copied", k.key);
        });
        card.appendChild(cpBtn);

        const delBtn = document.createElement("button");
        delBtn.className = "btn sm danger";
        delBtn.textContent = "✕";
        delBtn.addEventListener("click", async () => {
          const res = await apiPost("/api/admin/keys", { op: "delete", key: k.key });
          if (res.ok) {
            $("admin-status").textContent = tr("admin_deleted");
            loadAdminKeys();
          }
        });
        card.appendChild(delBtn);
        box.appendChild(card);
      }
    } catch {}
  }

  $("admin-btn").addEventListener("click", () => {
    toggleDrawer(false);
    $("admin-modal").classList.add("open");
    loadAdminKeys();
  });
  $("admin-close").addEventListener("click", () => $("admin-modal").classList.remove("open"));
  $("admin-modal").addEventListener("click", e => { if (e.target === $("admin-modal")) $("admin-modal").classList.remove("open"); });
  $("admin-create-btn").addEventListener("click", async () => {
    const label = ($("admin-label").value || "").trim();
    const res = await apiPost("/api/admin/keys", { op: "create", label });
    if (res.ok && res.key) {
      $("admin-label").value = "";
      navigator.clipboard?.writeText(res.key).catch(() => {});
      $("admin-status").textContent = tr("admin_created", res.key);
      loadAdminKeys();
    }
  });

  $("gate-submit").addEventListener("click", submitGateKey);
  $("gate-key").addEventListener("keydown", e => { if (e.key === "Enter") submitGateKey(); });

  async function boot() {
    applyLang(curLang);
    try {
      const r = await fetch("/api/gate_status", { cache: "no-store" });
      const data = await r.json();
      if (data.authorized) {
        setAdminMode(!!data.is_admin);
        $("gate-overlay").classList.add("hidden");
        await init();
      } else {
        showGate("");
      }
    } catch {
      showGate(tr("gate_err_net"));
    }
  }

  async function init() {
    const r = await fetch("/api/state", { cache: "no-store" });
    if (r.status === 401) { showGate(""); return; }
    const st = await r.json();
    appInitialized = true;
    myUid = st.user_id || "";
    if (!controlledUid) controlledUid = myUid;
    if (st.last_room) $("room-input").value = st.last_room;
    setAuthStatusText(st.auth_status || "");
    if (!myUid && $("auth-details")) $("auth-details").open = true;
    localOutfits = st.local_outfits || [];
    renderLocalOutfits();
    participants = st.participants || {};
    renderPeople(); updateTargetBadge();
    $("chat-feed").innerHTML = "";
    (st.chat_history || []).forEach(appendChat);
    applyState(!!st.connected, st.room_id);

    if (eventSource) { try { eventSource.close(); } catch {} }
    const es = new EventSource("/api/events?cid=" + encodeURIComponent(viewer3D._clientId));
    eventSource = es;
    es.addEventListener("chat", e => appendChat(JSON.parse(e.data)));
    es.addEventListener("state", e => { const d = JSON.parse(e.data); applyState(!!d.connected, d.room_id); });
    es.addEventListener("auth", e => {
      const d = JSON.parse(e.data);
      setAuthStatusText(d.message || "");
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
      const prev = participants[p.uid];
      if (prev && String(prev.seat_furni_id || "").startsWith("loc-f-")) {
        p.seat_furni_id = prev.seat_furni_id;
        p.seat_number = prev.seat_number;
      }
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
        if (String(participants[d.uid].seat_furni_id || "").startsWith("loc-f-")) return;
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
    es.addEventListener("room_sync", e => {
      const d = JSON.parse(e.data);
      viewer3D.handleRemoteSync(d.delta);
    });
  }

  window.addEventListener("beforeunload", () => { if (friendsTimer) clearInterval(friendsTimer); viewer3D.stop(); });
  boot();
})();
</script>
</body>
</html>
"""


class ReusableServer(ThreadingHTTPServer):
    allow_reuse_address = True
    daemon_threads = True


class UserSession:
    def __init__(self, owner_id: str, is_admin: bool, host_finder=None, room_hub=None):
        self.owner_id = owner_id
        self.is_admin = is_admin
        if is_admin:
            self.config_path = CONFIG_PATH
            self.outfits_path = OUTFITS_PATH
            self.inv_cache_path = INVENTORY_CACHE_PATH
        else:
            udir = USERS_DIR / owner_id
            udir.mkdir(parents=True, exist_ok=True)
            self.config_path = udir / "config.json"
            self.outfits_path = udir / "outfits.json"
            self.inv_cache_path = udir / "inventory_cache.json"
        self.state = AppState(config_path=self.config_path, outfits_path=self.outfits_path)
        self.client = ImvuClient(
            self.state,
            config_path=self.config_path,
            inv_cache_path=self.inv_cache_path,
            host_finder=host_finder,
            room_hub=room_hub,
            owner_id=owner_id,
        )


class RoomSyncHub:
    """Общее состояние и живая рассылка 3D-изменений между пользователями в одной комнате."""

    def __init__(self):
        self._lock = threading.Lock()
        self._rooms: dict[str, dict] = {}

    @staticmethod
    def _norm_rid(room_id: str) -> str:
        rid = str(room_id or "").strip()
        if rid.startswith("room-"):
            rid = rid[5:]
        return rid

    def _get_room(self, room_id: str) -> dict:
        rid = self._norm_rid(room_id)
        rec = self._rooms.get(rid)
        if rec is None:
            rec = {
                "room_shell": None,
                "furni_added": {},
                "furni_removed": set(),
                "furni_modified": {},
                "avatar_looks": {},
                "seat_assignments": {},
                "last_triggers": {},
                "ghosts": {},
                "subs": set(),  # (client_id, Queue)
            }
            self._rooms[rid] = rec
        return rec

    def subscribe(self, room_id: str, session_id: str) -> queue.Queue:
        q: queue.Queue = queue.Queue(maxsize=200)
        rid = self._norm_rid(room_id)
        if not rid:
            return q
        with self._lock:
            rec = self._get_room(rid)
            rec["subs"].add((session_id, q))
        return q

    def unsubscribe(self, room_id: str, session_id: str, q: queue.Queue):
        rid = self._norm_rid(room_id)
        if not rid:
            return
        with self._lock:
            rec = self._rooms.get(rid)
            if not rec:
                return
            rec["subs"].discard((session_id, q))
            if not rec["subs"] and not rec["furni_added"] and not rec["furni_modified"] and not rec["avatar_looks"] and not rec["seat_assignments"] and not rec["last_triggers"] and not rec["ghosts"] and rec["room_shell"] is None:
                self._rooms.pop(rid, None)

    def snapshot(self, room_id: str) -> dict:
        rid = self._norm_rid(room_id)
        if not rid:
            return {"ok": True, "room_id": "", "deltas": []}
        with self._lock:
            rec = self._rooms.get(rid)
            if not rec:
                return {
                    "ok": True,
                    "room_id": rid,
                    "room_shell": None,
                    "furni_added": [],
                    "furni_removed": [],
                    "furni_modified": {},
                    "avatar_looks": {},
                    "seat_assignments": {},
                    "last_triggers": {},
                    "ghosts": {},
                }
            return {
                "ok": True,
                "room_id": rid,
                "room_shell": dict(rec["room_shell"]) if rec["room_shell"] else None,
                "furni_added": list(rec["furni_added"].values()),
                "furni_removed": list(rec["furni_removed"]),
                "furni_modified": {k: dict(v) for k, v in rec["furni_modified"].items()},
                "avatar_looks": {k: dict(v) for k, v in rec["avatar_looks"].items()},
                "seat_assignments": {k: dict(v) for k, v in rec["seat_assignments"].items()},
                "last_triggers": dict(rec["last_triggers"]),
                "ghosts": {k: dict(v) for k, v in rec["ghosts"].items()},
            }

    def publish(self, room_id: str, sender_session_id: str, delta: dict) -> dict:
        rid = self._norm_rid(room_id)
        if not rid or not isinstance(delta, dict):
            return {"ok": False, "error": "No room"}
        kind = str(delta.get("kind") or "")
        subs_copy = []
        with self._lock:
            rec = self._get_room(rid)
            if kind == "room_shell":
                rec["room_shell"] = {
                    "asset_url": str(delta.get("asset_url") or ""),
                    "name": str(delta.get("name") or ""),
                }
                rec["furni_added"].clear()
                rec["furni_removed"].clear()
                rec["furni_modified"].clear()
            elif kind == "room_shell_reset":
                rec["room_shell"] = None
                rec["furni_added"].clear()
                rec["furni_removed"].clear()
                rec["furni_modified"].clear()
            elif kind == "furni_add":
                prod = delta.get("prod") or {}
                fid = str(delta.get("fid") or prod.get("fid") or "")
                if fid:
                    entry = {
                        "fid": fid,
                        "pid": str(prod.get("pid") or ""),
                        "name": str(prod.get("name") or fid),
                        "asset_url": str(prod.get("asset_url") or ""),
                        "category_id": _safe_int(prod.get("category_id", 0), 0),
                        "node": str(delta.get("node") or "furniture.Floor.01"),
                    }
                    rec["furni_added"][fid] = entry
                    rec["furni_removed"].discard(fid)
            elif kind == "furni_remove":
                fid = str(delta.get("fid") or "")
                if fid:
                    rec["furni_added"].pop(fid, None)
                    rec["furni_modified"].pop(fid, None)
                    rec["furni_removed"].add(fid)
            elif kind == "furni_clear_local":
                for fid in (delta.get("fids") or []):
                    sfid = str(fid)
                    rec["furni_added"].pop(sfid, None)
                    rec["furni_modified"].pop(sfid, None)
            elif kind == "furni_modify":
                fid = str(delta.get("fid") or "")
                tr = delta.get("transform") or {}
                if fid and isinstance(tr, dict):
                    rec["furni_modified"][fid] = {
                        "x": _safe_float(tr.get("x", 0.0)),
                        "y": _safe_float(tr.get("y", 0.0)),
                        "z": _safe_float(tr.get("z", 0.0)),
                        "yaw": _safe_float(tr.get("yaw", 0.0)),
                        "pitch": _safe_float(tr.get("pitch", 0.0)),
                        "roll": _safe_float(tr.get("roll", 0.0)),
                        "rotOrder": _safe_float(tr.get("rotOrder", 0.0)),
                        "scale": _safe_float(tr.get("scale", 1.0), 1.0),
                        "pFid": str(tr.get("pFid") or ""),
                        "pFan": str(tr.get("pFan") or "furniture.Floor.01"),
                    }
            elif kind == "furni_batch_modify":
                transforms = delta.get("transforms") or {}
                if isinstance(transforms, dict):
                    for raw_fid, tr in transforms.items():
                        fid = str(raw_fid or "")
                        if not fid or not isinstance(tr, dict):
                            continue
                        rec["furni_modified"][fid] = {
                            "x": _safe_float(tr.get("x", 0.0)),
                            "y": _safe_float(tr.get("y", 0.0)),
                            "z": _safe_float(tr.get("z", 0.0)),
                            "yaw": _safe_float(tr.get("yaw", 0.0)),
                            "pitch": _safe_float(tr.get("pitch", 0.0)),
                            "roll": _safe_float(tr.get("roll", 0.0)),
                            "rotOrder": _safe_float(tr.get("rotOrder", 0.0)),
                            "scale": _safe_float(tr.get("scale", 1.0), 1.0),
                            "pFid": str(tr.get("pFid") or ""),
                            "pFan": str(tr.get("pFan") or "furniture.Floor.01"),
                        }
            elif kind == "avatar_look":
                uid = str(delta.get("uid") or "")
                if uid:
                    rec["avatar_looks"][uid] = {
                        "asset_url": str(delta.get("asset_url") or ""),
                        "pids": [str(x) for x in (delta.get("pids") or []) if str(x).strip()],
                    }
                    if uid in rec["ghosts"] and delta.get("asset_url"):
                        rec["ghosts"][uid]["asset_url"] = str(delta.get("asset_url"))
            elif kind == "avatar_look_reset":
                uid = str(delta.get("uid") or "")
                if uid:
                    rec["avatar_looks"].pop(uid, None)
            elif kind in ("seat", "seat_change"):
                uid = str(delta.get("uid") or "")
                if uid:
                    rec["seat_assignments"][uid] = {
                        "seat_furni_id": str(delta.get("seat_furni_id") or "0"),
                        "seat_number": _safe_int(delta.get("seat_number", 1), 1),
                    }
                    if uid in rec["ghosts"]:
                        rec["ghosts"][uid]["seat_furni_id"] = str(delta.get("seat_furni_id") or "0")
                        rec["ghosts"][uid]["seat_number"] = _safe_int(delta.get("seat_number", 1), 1)
            elif kind == "trigger":
                uid = str(delta.get("uid") or "")
                trig = str(delta.get("trigger") or "")
                if uid and trig:
                    rec["last_triggers"][uid] = trig
            elif kind == "ghost_join":
                g = delta.get("participant")
                if isinstance(g, dict) and g.get("uid"):
                    gid = str(g["uid"])
                    entry = dict(g)
                    entry["uid"] = gid
                    entry["isGhost"] = True
                    rec["ghosts"][gid] = entry
            elif kind == "ghost_leave":
                gid = str(delta.get("uid") or "")
                if gid:
                    rec["ghosts"].pop(gid, None)
                    rec["seat_assignments"].pop(gid, None)
                    rec["avatar_looks"].pop(gid, None)
                    rec["last_triggers"].pop(gid, None)
            elif kind == "ghost_chat":
                pass
            subs_copy = [(sid, q) for sid, q in rec["subs"] if sid != sender_session_id]

        payload = {"sender": sender_session_id, "delta": delta}
        for _, q in subs_copy:
            try:
                q.put_nowait(("room_sync", payload))
            except queue.Full:
                try:
                    q.get_nowait()
                    q.put_nowait(("room_sync", payload))
                except Exception:
                    pass
        return {"ok": True}


class SessionManager:
    def __init__(self, room_hub: RoomSyncHub | None = None):
        self._lock = threading.Lock()
        self.room_hub = room_hub
        self.admin_key = "".join(secrets.choice(string.ascii_uppercase + string.digits) for _ in range(10))
        self.user_keys: dict[str, dict] = self._load_keys()
        self.tokens: dict[str, str] = {}
        self.sessions: dict[str, UserSession] = {}

    def find_room_host(self, room_id: str, exclude_owner: str = "") -> UserSession | None:
        rid = RoomSyncHub._norm_rid(room_id)
        if not rid:
            return None
        with self._lock:
            cands = [
                s for s in self.sessions.values()
                if s.owner_id != exclude_owner
                and s.client.is_connected
                and not s.client.ghost_mode
                and RoomSyncHub._norm_rid(s.client.target_chat_id or "") == rid
            ]
        if not cands:
            return None
        cands.sort(key=lambda s: (not s.is_admin, s.owner_id))
        return cands[0]

    def _load_keys(self) -> dict[str, dict]:
        if not KEYS_PATH.is_file():
            return {}
        try:
            raw = json.loads(KEYS_PATH.read_text(encoding="utf-8"))
            if isinstance(raw, dict):
                return raw
        except Exception:
            pass
        return {}

    def _save_keys(self):
        try:
            tmp = KEYS_PATH.with_suffix(".tmp")
            tmp.write_text(json.dumps(self.user_keys, indent=2, ensure_ascii=False), encoding="utf-8")
            tmp.replace(KEYS_PATH)
        except Exception:
            pass

    def _get_or_create_session(self, owner_id: str, is_admin: bool) -> UserSession:
        with self._lock:
            sess = self.sessions.get(owner_id)
            if sess is None:
                sess = UserSession(
                    owner_id,
                    is_admin,
                    host_finder=lambda rid, oid=owner_id: self.find_room_host(rid, exclude_owner=oid),
                    room_hub=self.room_hub,
                )
                self.sessions[owner_id] = sess
            return sess

    def unlock(self, key_try: str) -> tuple[str | None, bool]:
        k = (key_try or "").strip().upper()
        if not k:
            return None, False
        with self._lock:
            if secrets.compare_digest(k, self.admin_key):
                owner_id, is_admin = "admin", True
            elif k in self.user_keys:
                owner_id, is_admin = str(self.user_keys[k]["id"]), False
            else:
                return None, False
            tok = secrets.token_hex(24)
            self.tokens[tok] = owner_id
        self._get_or_create_session(owner_id, is_admin)
        return tok, is_admin

    def revoke_token(self, cookie_hdr: str):
        tok = self._extract_token(cookie_hdr)
        if tok:
            with self._lock:
                self.tokens.pop(tok, None)

    def _extract_token(self, cookie_hdr: str) -> str:
        for part in (cookie_hdr or "").split(";"):
            k, sep, v = part.strip().partition("=")
            if sep and k == "imvu_bot_auth":
                return v.strip()
        return ""

    def get_session(self, cookie_hdr: str) -> UserSession | None:
        tok = self._extract_token(cookie_hdr)
        if not tok:
            return None
        with self._lock:
            owner_id = self.tokens.get(tok)
            if not owner_id:
                return None
            if owner_id != "admin":
                still_valid = any(str(v.get("id")) == owner_id for v in self.user_keys.values())
                if not still_valid:
                    self.tokens.pop(tok, None)
                    return None
            sess = self.sessions.get(owner_id)
        if sess is None:
            sess = self._get_or_create_session(owner_id, owner_id == "admin")
        return sess

    def create_user_key(self, label: str = "") -> str:
        with self._lock:
            while True:
                k = "".join(secrets.choice(string.ascii_uppercase + string.digits) for _ in range(10))
                if k != self.admin_key and k not in self.user_keys:
                    break
            uid_slug = "u_" + secrets.token_hex(6)
            self.user_keys[k] = {
                "id": uid_slug,
                "label": (label or "").strip()[:40],
                "created_at": datetime.now().strftime("%Y-%m-%d %H:%M"),
            }
            self._save_keys()
            return k

    def delete_user_key(self, key: str) -> bool:
        k = (key or "").strip().upper()
        sess_to_stop = None
        with self._lock:
            rec = self.user_keys.pop(k, None)
            if not rec:
                return False
            owner_id = str(rec["id"])
            for tok in [t for t, oid in self.tokens.items() if oid == owner_id]:
                self.tokens.pop(tok, None)
            sess_to_stop = self.sessions.pop(owner_id, None)
            self._save_keys()
        if sess_to_stop:
            try:
                sess_to_stop.client.leave_room()
            except Exception:
                pass
        return True

    def list_user_keys(self) -> list[dict]:
        out = []
        with self._lock:
            for k, rec in self.user_keys.items():
                oid = str(rec["id"])
                sess = self.sessions.get(oid)
                out.append({
                    "key": k,
                    "id": oid,
                    "label": rec.get("label", ""),
                    "created_at": rec.get("created_at", ""),
                    "connected": bool(sess and sess.state.connected),
                    "room_id": sess.state.room_id if sess else "",
                    "imvu_uid": sess.state.user_id if sess else "",
                })
        return out

    def shutdown_all(self):
        with self._lock:
            all_sess = list(self.sessions.values())
        for s in all_sess:
            try:
                s.client.leave_room()
            except Exception:
                pass


def run_server(port: int = DEFAULT_PORT):
    room_hub = RoomSyncHub()
    mgr = SessionManager(room_hub=room_hub)
    proxy = AssetProxyCache()

    _GZ_CACHE: dict[str, bytes] = {}
    _GZ_LOCK = threading.Lock()
    _GZ_TYPES = (
        "text/", "application/json", "application/javascript",
        "application/wasm", "model/", "image/svg", "application/octet-stream",
    )

    class Handler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"
        disable_nagle_algorithm = True

        def log_message(self, fmt, *args):
            pass

        def _send(self, code: int, ctype: str, body: bytes, extra: dict | None = None, cc: str = "no-store", gz_key: str = ""):
            try:
                has_ce = bool(extra and any(k.lower() == "content-encoding" for k in extra))
                ae = (self.headers.get("Accept-Encoding") or "").lower()
                ct_low = (ctype or "").lower()
                is_packed = (
                    body[:4] in (b"\x89PNG", b"OggS", b"GIF8", b"RIFF")
                    or body[:2] in (b"\x1f\x8b", b"\xff\xd8")
                )
                use_gz = (
                    not has_ce
                    and "gzip" in ae
                    and len(body) >= 1024
                    and not is_packed
                    and ct_low.startswith(_GZ_TYPES)
                )
                payload = body
                if use_gz:
                    if gz_key:
                        with _GZ_LOCK:
                            cached_gz = _GZ_CACHE.get(gz_key)
                        if cached_gz is None:
                            cached_gz = gzip.compress(body, compresslevel=5)
                            with _GZ_LOCK:
                                _GZ_CACHE[gz_key] = cached_gz
                        payload = cached_gz
                    else:
                        payload = gzip.compress(body, compresslevel=4)

                self.send_response(code)
                self.send_header("Content-Type", ctype)
                self.send_header("Content-Length", str(len(payload)))
                self.send_header("Cache-Control", cc)
                if use_gz:
                    self.send_header("Content-Encoding", "gzip")
                    self.send_header("Vary", "Accept-Encoding")
                if extra:
                    skip = {"content-type", "content-length", "cache-control"}
                    if use_gz:
                        skip.update({"content-encoding", "vary"})
                    for k, v in extra.items():
                        if k.lower() not in skip:
                            self.send_header(k, v)
                self.end_headers()
                self.wfile.write(payload)
            except OSError:
                pass

        def _send_json(self, obj: dict, code: int = 200):
            self._send(code, "application/json; charset=utf-8", json.dumps(obj, ensure_ascii=False).encode("utf-8"))

        def _read_json(self) -> dict:
            n = int(self.headers.get("Content-Length", "0"))
            raw = self.rfile.read(n) if n > 0 else b"{}"
            return json.loads(raw.decode("utf-8"))

        def _session(self) -> UserSession | None:
            return mgr.get_session(self.headers.get("Cookie", ""))

        def do_GET(self):
            parsed = urlparse(self.path)
            path = parsed.path
            if path in ("/", "/index.html"):
                self._send(200, "text/html; charset=utf-8", WEB_HTML.encode("utf-8"))
                return
            if path == "/api/gate_status":
                sess = self._session()
                self._send_json({"authorized": sess is not None, "is_admin": bool(sess and sess.is_admin)})
                return

            sess = self._session()
            if sess is None:
                self._send_json({"ok": False, "error": "Unauthorized"}, 401)
                return

            if path == "/api/admin/keys":
                if not sess.is_admin:
                    self._send_json({"ok": False, "error": "Forbidden"}, 403)
                    return
                self._send_json({"ok": True, "keys": mgr.list_user_keys()})
            elif path == "/api/state":
                self._send_json(sess.state.snapshot())
            elif path == "/api/scene3d":
                self._send_json(sess.client.fetch_scene3d_sync())
            elif path == "/api/imvu_outfits":
                self._send_json(sess.client.fetch_imvu_outfits_sync())
            elif path == "/api/room_sync":
                rid = sess.state.room_id or (parse_qs(parsed.query).get("room_id") or [""])[0]
                self._send_json(room_hub.snapshot(rid))
            elif path == "/api/friends":
                self._send_json(sess.client.fetch_friends_sync())
            elif path == "/api/rooms":
                qs = parse_qs(parsed.query)
                tab = (qs.get("tab") or ["public"])[0]
                q = (qs.get("q") or [""])[0]
                lang = (qs.get("lang") or [""])[0]
                nxt = (qs.get("next") or [""])[0]
                self._send_json(sess.client.fetch_rooms_sync(tab=tab, query=q, lang=lang, next_url=nxt))
            elif path == "/api/inventory":
                qs = parse_qs(parsed.query)
                force = (qs.get("force") or ["0"])[0] in ("1", "true", "yes")
                self._send_json(sess.client.fetch_inventory_sync(force=force))
            elif path.startswith("/engine/"):
                ef = path[len("/engine/"):]
                code, mime, body = proxy.get_engine_file(ef)
                self._send(
                    code, mime, body,
                    cc="public, max-age=604800, immutable" if code == 200 else "no-store",
                    gz_key=f"eng:{ef}:{len(body)}" if code == 200 else "",
                )
            elif path.startswith("/classic/"):
                code, hdrs, body = classic_converter.serve_classic_path(path)
                cc_val = "no-store"
                if code == 200:
                    cc_val = (
                        "public, max-age=3600"
                        if (path.endswith("/manifest.json") and "/avatar/" not in path)
                        else "public, max-age=604800, immutable"
                    )
                self._send(code, hdrs.get("Content-Type", "application/octet-stream"), body, extra=hdrs, cc=cc_val)
            elif path == "/api/proxy":
                qs = parse_qs(parsed.query)
                target = (qs.get("url") or [""])[0]
                acc = self.headers.get("X-Proxy-Accept") or self.headers.get("Accept", "")
                extra = {k: self.headers[k] for k in ("X-Mesh-Quality-Hint", "X-Imvu-Application") if self.headers.get(k)}
                cfg = sess.client.config or load_config(sess.client.config_path)
                fb_cfg = None
                if sess.client.ghost_mode and sess.client._ghost_host and sess.client._ghost_host.config:
                    fb_cfg = sess.client._ghost_host.config
                else:
                    fb_cfg = sess.client._ap_fallback_config()
                code, hdrs, body = proxy.proxy_get(target, acc, extra, config=cfg, fallback_config=fb_cfg)
                cc_val = "no-store"
                if code == 200:
                    tp = urlparse(target)
                    th = (tp.hostname or "").lower()
                    if th == "asset-server-akm.imvu.com" and tp.path.startswith("/classic/"):
                        cc_val = (
                            "public, max-age=3600"
                            if (tp.path.endswith("/manifest.json") and "/avatar/" not in tp.path)
                            else "public, max-age=604800, immutable"
                        )
                    elif th in proxy.CACHEABLE_HOSTS:
                        cc_val = "public, max-age=604800, immutable"
                    elif th == "api.imvu.com" and tp.path.startswith(("/bootstrap/", "/image_avatar/", "/rendered_image/")):
                        cc_val = "public, max-age=3600"
                self._send(code, hdrs.get("Content-Type", "application/octet-stream"), body, extra=hdrs, cc=cc_val)
            elif path == "/api/events":
                try:
                    self.send_response(200)
                    self.send_header("Content-Type", "text/event-stream; charset=utf-8")
                    self.send_header("Cache-Control", "no-cache")
                    self.send_header("Connection", "keep-alive")
                    self.end_headers()
                except OSError:
                    return
                qs_ev = parse_qs(parsed.query)
                sync_cid = (qs_ev.get("cid") or [""])[0].strip() or sess.owner_id
                q = sess.state.subscribe()
                sub_room = sess.state.room_id
                rq = room_hub.subscribe(sub_room, sync_cid) if sub_room else None
                last_ping = time.monotonic()
                try:
                    self.wfile.write(b": ok\n\n")
                    self.wfile.flush()
                    while True:
                        if sess.state.room_id != sub_room:
                            if rq is not None:
                                room_hub.unsubscribe(sub_room, sync_cid, rq)
                                rq = None
                            sub_room = sess.state.room_id
                            if sub_room:
                                rq = room_hub.subscribe(sub_room, sync_cid)
                        item = None
                        if rq is not None:
                            try:
                                item = rq.get_nowait()
                            except queue.Empty:
                                item = None
                        if item is None:
                            try:
                                item = q.get(timeout=0.2)
                            except queue.Empty:
                                if rq is not None:
                                    try:
                                        item = rq.get_nowait()
                                    except queue.Empty:
                                        item = None
                        if item is None:
                            now_m = time.monotonic()
                            if now_m - last_ping >= 15.0:
                                last_ping = now_m
                                self.wfile.write(b": ping\n\n")
                                self.wfile.flush()
                            continue
                        ev, payload = item
                        self.wfile.write(f"event: {ev}\ndata: {json.dumps(payload, ensure_ascii=False)}\n\n".encode("utf-8"))
                        self.wfile.flush()
                except OSError:
                    pass
                finally:
                    if rq is not None:
                        room_hub.unsubscribe(sub_room, sync_cid, rq)
                    sess.state.unsubscribe(q)
            else:
                self._send(404, "text/plain", b"Not Found")

        def do_POST(self):
            path = urlparse(self.path).path
            try:
                data = self._read_json()
            except Exception as e:
                self._send_json({"ok": False, "error": str(e)}, 400)
                return

            if path == "/api/unlock":
                tok, is_admin = mgr.unlock(str(data.get("key", "")))
                if tok:
                    self._send(
                        200,
                        "application/json; charset=utf-8",
                        json.dumps({"ok": True, "is_admin": is_admin}).encode("utf-8"),
                        extra={"Set-Cookie": f"imvu_bot_auth={tok}; Path=/; HttpOnly; SameSite=Lax"},
                    )
                else:
                    time.sleep(0.4)
                    self._send_json({"ok": False, "error": "Invalid key"}, 403)
                return

            if path == "/api/lock":
                mgr.revoke_token(self.headers.get("Cookie", ""))
                self._send(
                    200,
                    "application/json; charset=utf-8",
                    json.dumps({"ok": True}).encode("utf-8"),
                    extra={"Set-Cookie": "imvu_bot_auth=; Path=/; Max-Age=0; HttpOnly; SameSite=Lax"},
                )
                return

            sess = self._session()
            if sess is None:
                self._send_json({"ok": False, "error": "Unauthorized"}, 401)
                return

            if path == "/api/admin/keys":
                if not sess.is_admin:
                    self._send_json({"ok": False, "error": "Forbidden"}, 403)
                    return
                op = data.get("op")
                if op == "create":
                    k = mgr.create_user_key(str(data.get("label", "")))
                    self._send_json({"ok": True, "key": k})
                elif op == "delete":
                    ok = mgr.delete_user_key(str(data.get("key", "")))
                    self._send_json({"ok": ok})
                else:
                    self._send_json({"ok": False, "error": "Unknown op"}, 400)
                return

            if path == "/api/action":
                act = data.get("action")
                if act == "enter_room":
                    sess.client.enter_room(str(data.get("room", "")))
                elif act == "leave_room":
                    sess.client.leave_room()
                elif act == "send_chat":
                    sess.client.send_chat(str(data.get("text", "")))
                elif act == "send_trigger":
                    sess.client.send_trigger(str(data.get("trigger", "")))
                elif act == "broadcast_outfit":
                    sess.client.broadcast_outfit(data.get("pids") or [])
                elif act == "change_seat":
                    sfid = str(data.get("seat_furni_id", "0"))
                    snum = _safe_int(data.get("seat_number", 1), 1)
                    sess.client.change_seat_async(sfid, snum)
                    if sess.state.room_id and sess.state.user_id:
                        room_hub.publish(sess.state.room_id, sess.owner_id, {
                            "kind": "seat_change",
                            "uid": str(sess.state.user_id),
                            "seat_furni_id": sfid,
                            "seat_number": snum,
                        })
                elif act == "login":
                    def _login():
                        kind, msg, cfg = sync_login(
                            str(data.get("username", "")).strip(),
                            str(data.get("password", "")).strip(),
                            str(data.get("twofa", "")).strip() or None,
                        )
                        uid = None
                        if cfg:
                            save_config(cfg, sess.config_path)
                            sess.client.config = cfg
                            uid = str(cfg["user_id"])
                        sess.state.set_auth(kind, msg, uid)
                    threading.Thread(target=_login, daemon=True).start()
                self._send_json({"ok": True})

            elif path == "/api/room_sync":
                rid = sess.state.room_id or str(data.get("room_id") or "")
                delta = data.get("delta") if isinstance(data.get("delta"), dict) else data
                sync_cid = str(data.get("client_id") or "").strip() or sess.owner_id
                self._send_json(room_hub.publish(rid, sync_cid, delta))
            elif path == "/api/tryon":
                add_pids = parse_product_ids(" ".join(str(x) for x in (data.get("add") or [])))
                rem_pids = parse_product_ids(" ".join(str(x) for x in (data.get("remove") or [])))
                res = sess.client.try_on_sync(
                    add_pids,
                    gender=str(data.get("gender", "auto")),
                    target_uid=str(data.get("uid", "")),
                    replace=bool(data.get("replace", False)),
                    look_url=str(data.get("look_url", "")),
                    remove_pids=rem_pids or None,
                )
                self._send_json(res)

            elif path == "/api/avatar_info":
                self._send_json(sess.client.fetch_avatar_info_sync(
                    str(data.get("asset_url", "")),
                    proxy,
                    uid=str(data.get("uid", "")),
                    known_pids=data.get("pids") or None,
                ))

            elif path == "/api/product3d":
                self._send_json(sess.client.fetch_product_3d_sync(str(data.get("pid", ""))))

            elif path == "/api/local_outfits":
                items = load_local_outfits(sess.outfits_path)
                op = data.get("op")
                if op == "add":
                    items.insert(0, {
                        "id": uuid.uuid4().hex[:8],
                        "name": str(data.get("name", "Набор")),
                        "pids": parse_product_ids(" ".join(str(x) for x in (data.get("pids") or []))),
                        "gender": str(data.get("gender", "auto")),
                        "kind": str(data.get("kind", "auto")),
                    })
                    save_local_outfits(items, sess.outfits_path)
                elif op == "delete":
                    items = [x for x in items if x.get("id") != data.get("id")]
                    save_local_outfits(items, sess.outfits_path)
                self._send_json({"ok": True, "items": items})
            else:
                self._send(404, "text/plain", b"Not Found")

    srv = ReusableServer(("0.0.0.0", port), Handler)
    local_ip = get_local_ip()
    print("IMVU 3D Server запущен:")
    print(f"  ПК:      http://127.0.0.1:{port}")
    print(f"  Телефон: http://{local_ip}:{port}")
    print(f"  Ключ админа (Admin Key): {mgr.admin_key}")
    try:
        webbrowser.open(f"http://127.0.0.1:{port}")
    except Exception:
        pass
    try:
        srv.serve_forever()
    except KeyboardInterrupt:
        mgr.shutdown_all()
        srv.shutdown()


if __name__ == "__main__":
    if sys.platform == "win32":
        try:
            sys.stdout.reconfigure(encoding="utf-8")
        except Exception:
            pass
    run_server(DEFAULT_PORT)
