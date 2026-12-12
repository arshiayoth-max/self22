import asyncio
import contextvars
import logging
import secrets
import shutil
import tempfile
import zipfile
import json
import base64
import os
import re
import random
import time
import math
import mimetypes
import hashlib
import hmac
import urllib.parse
import uuid
import html
from html.parser import HTMLParser

from aiohttp import ClientSession, web
from datetime import datetime, timedelta, timezone
from pathlib import Path
from zoneinfo import ZoneInfo

try:
    from PIL import Image, ImageDraw, ImageFont
except Exception:
    Image = ImageDraw = ImageFont = None

from telethon import TelegramClient, events, connection, Button, utils, functions
from telethon.sessions import StringSession
from cryptography.fernet import Fernet

# خطاهای Handlerها در لاگ Railway دیده شوند
logging.basicConfig(level=logging.WARNING)
from telethon.errors import (
    SessionPasswordNeededError,
    PhoneCodeInvalidError,
    PhoneCodeExpiredError,
    PasswordHashInvalidError,
    PhoneNumberInvalidError,
    FloodWaitError
)



# ServiceWatch dependencies (integrated into this single file)
import aiohttp
import ipaddress
import socket
import sqlite3


# =========================================================
# SERVICEWATCH — پایش سلامت وب‌سایت‌ها و کانال‌های تحت مدیریت مالک
# =========================================================

DEFAULT_PROXY_CONFIG = {
    "enabled": True,
    "notify": True,
    "interval": 300,
    "sources": [],
    "publish_enabled": False,
    "publish_interval": 600,
    "publish_mode": "owner",
    "publish_targets": [],
    "last_publish": 0,
    "last_scan": 0,
    "auto_discovery": True,
    "last_discovery": 0,
    "managed_chats": {},
    "group_timezone": "Asia/Tehran",
    "activity_pause_below": 20,
    "activity_resume_at": 50,
}


def proxy_config(state):
    """Legacy function name retained so the rest of the bot needs minimal edits."""
    legacy = state.get("proxyhunter", {}) if isinstance(state.get("proxyhunter", {}), dict) else {}
    cfg = state.setdefault("servicewatch", {})
    for key, value in DEFAULT_PROXY_CONFIG.items():
        if key not in cfg:
            if key == "publish_targets" and legacy.get("publish_targets"):
                cfg[key] = list(legacy.get("publish_targets", []))
            elif key == "publish_mode" and legacy.get("publish_mode"):
                cfg[key] = legacy.get("publish_mode")
            elif key == "publish_interval" and legacy.get("publish_interval"):
                cfg[key] = legacy.get("publish_interval")
            else:
                cfg[key] = value.copy() if isinstance(value, list) else value
    cfg["interval"] = max(60, min(86400, int(cfg.get("interval", 300))))
    cfg["publish_interval"] = max(300, min(86400, int(cfg.get("publish_interval", 600))))
    cfg["sources"] = [
        x for x in cfg.get("sources", [])
        if isinstance(x, dict) and x.get("kind") in ("website", "telegram") and x.get("value")
    ]
    cfg.setdefault("managed_chats", {})
    if not isinstance(cfg.get("managed_chats"), dict):
        cfg["managed_chats"] = {}
    cfg.setdefault("group_timezone", "Asia/Tehran")
    cfg.setdefault("activity_pause_below", 20)
    cfg.setdefault("activity_resume_at", 50)
    normalized_targets = []
    seen_target_ids = set()
    for target in cfg.get("publish_targets", []):
        if not isinstance(target, dict) or not str(target.get("peer_id", "")).lstrip("-").isdigit():
            continue
        peer_id = int(target["peer_id"])
        if peer_id in seen_target_ids:
            continue
        seen_target_ids.add(peer_id)
        target["peer_id"] = peer_id
        normalized_targets.append(target)
        if len(normalized_targets) >= 30:
            break
    cfg["publish_targets"] = normalized_targets
    if cfg.get("publish_mode") not in ("owner", "targets", "both"):
        cfg["publish_mode"] = "owner"
    cfg["notify"] = bool(cfg.get("notify", True))
    cfg["enabled"] = bool(cfg.get("enabled", True))
    cfg["publish_enabled"] = bool(cfg.get("publish_enabled", False))
    cfg["last_publish"] = float(cfg.get("last_publish", 0) or 0)
    cfg["last_scan"] = float(cfg.get("last_scan", 0) or 0)
    cfg["auto_discovery"] = bool(cfg.get("auto_discovery", True))
    cfg["last_discovery"] = float(cfg.get("last_discovery", 0) or 0)
    return cfg


async def _public_source_url(url):
    """Allow only public HTTP(S) hosts; do not follow redirects during checks."""
    try:
        parsed = urllib.parse.urlparse(str(url).strip())
        if parsed.scheme not in ("http", "https") or not parsed.hostname or parsed.username or parsed.password:
            return False
        host = parsed.hostname.lower()
        if host in {"localhost", "metadata.google.internal", "metadata", "169.254.169.254"}:
            return False
        infos = await asyncio.get_running_loop().getaddrinfo(
            host, parsed.port or (443 if parsed.scheme == "https" else 80), type=socket.SOCK_STREAM
        )
        return bool(infos) and all(ipaddress.ip_address(info[4][0]).is_global for info in infos)
    except Exception:
        return False


async def validate_source_url(url):
    return await _public_source_url(url)


class ProxyHunter:
    """Service health monitor; class name retained for backwards-compatible wiring."""
    def __init__(self, data_dir, state, bot, owner_id):
        self.db_path = data_dir / "servicewatch.sqlite3"
        self.state, self.bot, self.owner_id = state, bot, int(owner_id)
        self.lock = asyncio.Lock()
        # One shared lock prevents scheduled and manual publication runs from overlapping.
        self.publish_lock = asyncio.Lock()
        con = sqlite3.connect(str(self.db_path), timeout=15)
        try:
            con.execute("PRAGMA journal_mode=WAL")
            con.execute("""CREATE TABLE IF NOT EXISTS source_checks (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                source_id TEXT NOT NULL,
                kind TEXT NOT NULL,
                value TEXT NOT NULL,
                title TEXT NOT NULL,
                checked_at REAL NOT NULL,
                status TEXT NOT NULL,
                latency_ms REAL,
                detail TEXT DEFAULT ''
            )""")
            con.execute("""CREATE TABLE IF NOT EXISTS source_state (
                source_id TEXT PRIMARY KEY,
                last_status TEXT NOT NULL,
                last_latency_ms REAL,
                last_checked REAL NOT NULL,
                fail_count INTEGER NOT NULL DEFAULT 0,
                detail TEXT DEFAULT ''
            )""")
            con.commit()
        finally:
            con.close()

    def cfg(self):
        return proxy_config(self.state)

    @staticmethod
    def source_id(kind, value):
        return hashlib.sha256(f"{kind}:{str(value).strip().lower()}".encode()).hexdigest()[:24]

    def add_source(self, kind, value, title=None):
        cfg = self.cfg()
        value = str(value).strip()
        if kind not in ("website", "telegram") or not value:
            raise ValueError("منبع نامعتبر است.")
        sid = self.source_id(kind, value)
        if any(self.source_id(x["kind"], x["value"]) == sid for x in cfg["sources"]):
            raise ValueError("این منبع قبلاً ثبت شده است.")
        if len(cfg["sources"]) >= 300:
            raise ValueError("حداکثر ۳۰۰ منبع قابل ثبت است.")
        cfg["sources"].append({"kind": kind, "value": value, "title": str(title or value)[:120], "enabled": True})
        self.state["servicewatch"] = cfg
        return sid

    async def _search_web_status_pages(self, session, query, limit=12):
        """Search public web results for official service-status pages only."""
        search_url = "https://html.duckduckgo.com/html/?q=" + urllib.parse.quote(query)
        try:
            async with session.get(search_url, allow_redirects=True) as response:
                if response.status != 200:
                    return []
                body = await response.text(errors="ignore")
        except Exception as exc:
            print("[SERVICEWATCH WEB DISCOVERY ERROR]", type(exc).__name__)
            return []

        # DDG result anchors use result__a. Parse href and visible title without
        # introducing an additional third-party HTML dependency.
        results = []
        pattern = re.compile(
            r'<a[^>]*class="[^"]*result__a[^"]*"[^>]*href="([^"]+)"[^>]*>(.*?)</a>',
            re.I | re.S,
        )
        for href, raw_title in pattern.findall(body):
            href = html.unescape(href.strip())
            title = re.sub(r"<[^>]+>", " ", raw_title)
            title = re.sub(r"\s+", " ", html.unescape(title)).strip()
            parsed = urllib.parse.urlparse(href)
            if "duckduckgo.com/l/?" in href:
                params = urllib.parse.parse_qs(parsed.query)
                href = params.get("uddg", [""])[0]
            href = urllib.parse.urldefrag(href)[0]
            if not title or not href:
                continue
            try:
                normalized = urllib.parse.urlparse(href)
                if normalized.scheme not in ("http", "https") or not normalized.hostname:
                    continue
                host = normalized.hostname.lower()
                if any(x in host for x in ("duckduckgo.com", "google.com", "bing.com")):
                    continue
                # Keep candidates whose result title or URL indicates a status
                # page, incident feed, service health page, or uptime dashboard.
                haystack = (title + " " + href).casefold()
                if not any(term in haystack for term in (
                    "status", "statuspage", "incident", "outage", "uptime", "service health",
                    "وضعیت", "اختلال", "قطعی", "سلامت سرویس", "پایداری"
                )):
                    continue
                results.append((href, title[:120]))
                if len(results) >= limit:
                    break
            except Exception:
                continue
        return results

    async def discover_public_status_sources(self):
        """Discover public multilingual status channels and service-status websites.

        This is a ServiceWatch feature: it only indexes status/outage information
        sources. It deliberately excludes proxy/VPN/configuration feeds and does
        not collect or test connection endpoints.
        """
        cfg = self.cfg()
        if len(cfg["sources"]) >= 300:
            return {"added": 0, "found": 0, "websites": 0, "telegram": 0, "reason": "capacity"}

        status_queries = (
            # Persian queries
            "وضعیت سرویس آنلاین", "صفحه وضعیت سرویس", "اطلاعیه اختلال سرویس",
            "وضعیت سامانه قطعی اختلال", "پایداری خدمات آنلاین",
            # English queries
            "official service status page", "service status dashboard",
            "official outage incident status page", "cloud service uptime status",
            "website API status incident page",
        )
        status_terms = (
            "status", "outage", "incident", "uptime", "service health", "service status",
            "وضعیت", "اختلال", "قطعی", "اطلاعیه", "پایداری", "سرویس", "سامانه", "شبکه",
        )
        excluded_terms = (
            "پروکسی", "فیلترشکن", "وی پی ان", "vpn", "proxy", "v2ray", "کانفیگ",
            "config", "تونل", "فیلتر شکن", "free proxy", "proxy list",
        )
        existing = {
            (str(x.get("kind", "")), str(x.get("value", "")).strip().lower())
            for x in cfg["sources"]
        }
        discovered = {}
        telegram_queries = (
            "وضعیت سرویس", "اختلال سرویس", "اطلاعیه اختلال", "قطعی سامانه",
            "وضعیت شبکه", "service status", "service outage", "status updates",
            "incident updates", "network status", "system status",
        )

        # Telegram public broadcast channels: Persian and non-Persian titles are
        # both eligible; requiring Persian text was the main cause of missed hits.
        for query in telegram_queries:
            try:
                result = await asyncio.wait_for(
                    self.bot(functions.contacts.SearchRequest(q=query, limit=50)), timeout=20
                )
            except Exception as exc:
                print("[SERVICEWATCH TELEGRAM DISCOVERY ERROR]", query, type(exc).__name__)
                continue
            for chat in getattr(result, "chats", []) or []:
                username = getattr(chat, "username", None)
                title = str(getattr(chat, "title", "") or "").strip()
                if not username or not title or not bool(getattr(chat, "broadcast", False)):
                    continue
                haystack = (title + " " + str(username)).casefold()
                if any(term.casefold() in haystack for term in excluded_terms):
                    continue
                if not any(term.casefold() in haystack for term in status_terms):
                    continue
                value = "@" + username
                key = ("telegram", value.lower())
                if key not in existing:
                    discovered[key] = {
                        "kind": "telegram", "value": value, "title": title[:120],
                        "enabled": True, "discovered_by": "auto_multilingual_status",
                    }

        # Public web search for Persian and international status pages.
        timeout = aiohttp.ClientTimeout(total=18, connect=7)
        headers = {"User-Agent": "Mozilla/5.0 (compatible; ServiceWatch/1.0)"}
        async with aiohttp.ClientSession(timeout=timeout, headers=headers) as session:
            for query in status_queries:
                for url, title in await self._search_web_status_pages(session, query, limit=10):
                    haystack = (title + " " + url).casefold()
                    if any(term.casefold() in haystack for term in excluded_terms):
                        continue
                    if not await _public_source_url(url):
                        continue
                    key = ("website", url.lower())
                    if key not in existing:
                        discovered[key] = {
                            "kind": "website", "value": url, "title": title[:120],
                            "enabled": True, "discovered_by": "auto_multilingual_status",
                        }

        added = websites_added = telegram_added = 0
        for key, item in discovered.items():
            if len(cfg["sources"]) >= 300:
                break
            if key in existing:
                continue
            cfg["sources"].append(item)
            existing.add(key)
            added += 1
            if item["kind"] == "website":
                websites_added += 1
            else:
                telegram_added += 1
        cfg["last_discovery"] = time.time()
        self.state["servicewatch"] = cfg
        return {
            "added": added, "found": len(discovered), "websites": websites_added,
            "telegram": telegram_added, "reason": None,
        }

    # Backwards-compatible alias for the previous Persian-only implementation.
    async def discover_public_persian_status_channels(self):
        return await self.discover_public_status_sources()

    def remove_source(self, index):
        cfg = self.cfg()
        if not 0 <= int(index) < len(cfg["sources"]):
            raise IndexError("منبع پیدا نشد.")
        item = cfg["sources"].pop(int(index))
        self.state["servicewatch"] = cfg
        return item

    async def _check_website(self, source, session):
        value = source["value"]
        if not await _public_source_url(value):
            return {"status": "INVALID", "latency": None, "detail": "آدرس عمومی معتبر نیست"}
        started = time.perf_counter()
        try:
            # Redirects are intentionally not followed, preventing redirect-based SSRF.
            async with session.get(value, allow_redirects=False) as response:
                latency = round((time.perf_counter() - started) * 1000, 1)
                status = "UP" if 200 <= response.status < 400 else "DOWN"
                detail = f"HTTP {response.status}"
                return {"status": status, "latency": latency, "detail": detail}
        except Exception as exc:
            return {"status": "DOWN", "latency": None, "detail": type(exc).__name__}

    async def _check_telegram(self, source):
        started = time.perf_counter()
        try:
            value = source["value"]
            peer = int(value) if str(value).lstrip("-").isdigit() else value
            entity = await asyncio.wait_for(self.bot.get_entity(peer), timeout=12)
            messages = await asyncio.wait_for(self.bot.get_messages(entity, limit=1), timeout=12)
            latency = round((time.perf_counter() - started) * 1000, 1)
            last = messages[0] if messages else None
            last_at = getattr(last, "date", None)
            detail = "دسترسی برقرار است"
            if last_at:
                detail += "؛ آخرین پیام: " + last_at.strftime("%Y-%m-%d %H:%M UTC")
            return {"status": "UP", "latency": latency, "detail": detail}
        except Exception as exc:
            return {"status": "DOWN", "latency": None, "detail": type(exc).__name__}

    async def scan(self, notify=True):
        if self.lock.locked():
            return {"busy": True}
        async with self.lock:
            cfg = self.cfg()
            sources = [x for x in cfg["sources"] if x.get("enabled", True)]
            timeout = aiohttp.ClientTimeout(total=12, connect=5)
            connector = aiohttp.TCPConnector(limit=20, ttl_dns_cache=120)
            headers = {"User-Agent": "MafiaEmpire-ServiceWatch/1.0"}
            results = []
            async with aiohttp.ClientSession(timeout=timeout, connector=connector, headers=headers) as session:
                sem = asyncio.Semaphore(12)
                async def run_one(source):
                    async with sem:
                        if source["kind"] == "website":
                            result = await self._check_website(source, session)
                        else:
                            result = await self._check_telegram(source)
                        return source, result
                results = await asyncio.gather(*(run_one(x) for x in sources), return_exceptions=False)

            now = time.time()
            up = down = changed = 0
            con = sqlite3.connect(str(self.db_path), timeout=15)
            try:
                for source, result in results:
                    sid = self.source_id(source["kind"], source["value"])
                    old = con.execute("SELECT last_status,fail_count FROM source_state WHERE source_id=?", (sid,)).fetchone()
                    previous = old[0] if old else None
                    status = result["status"]
                    if status == "UP":
                        up += 1
                        fail_count = 0
                    else:
                        down += 1
                        fail_count = (int(old[1]) + 1) if old else 1
                    if previous and previous != status:
                        changed += 1
                    detail = str(result.get("detail", ""))[:250]
                    con.execute("""INSERT INTO source_state(source_id,last_status,last_latency_ms,last_checked,fail_count,detail)
                        VALUES(?,?,?,?,?,?) ON CONFLICT(source_id) DO UPDATE SET
                        last_status=excluded.last_status,last_latency_ms=excluded.last_latency_ms,
                        last_checked=excluded.last_checked,fail_count=excluded.fail_count,detail=excluded.detail""",
                        (sid, status, result.get("latency"), now, fail_count, detail))
                    con.execute("""INSERT INTO source_checks(source_id,kind,value,title,checked_at,status,latency_ms,detail)
                        VALUES(?,?,?,?,?,?,?,?)""",
                        (sid, source["kind"], source["value"], source.get("title", source["value"]), now,
                         status, result.get("latency"), detail))
                con.execute("DELETE FROM source_checks WHERE checked_at < ?", (now - 90 * 86400,))
                con.commit()
            finally:
                con.close()
            cfg["last_scan"] = now
            self.state["servicewatch"] = cfg
            # Status-change alerts are intentionally not sent to the owner's private chat.
            if notify and cfg.get("notify") and changed:
                print("[SERVICEWATCH STATUS CHANGED]", {"changed": changed, "up": up, "down": down})
            return {"busy": False, "total": len(results), "up": up, "down": down, "changed": changed}

    def status_rows(self, limit=100):
        active = [self.source_id(x["kind"], x["value"]) for x in self.cfg()["sources"]]
        if not active:
            return []
        placeholders = ",".join("?" for _ in active)
        con = sqlite3.connect(str(self.db_path), timeout=15)
        con.row_factory = sqlite3.Row
        try:
            query = f"""SELECT s.source_id,s.last_status,s.last_latency_ms,s.last_checked,s.fail_count,s.detail,
                c.kind,c.value,c.title FROM source_state s JOIN (
                    SELECT source_id,kind,value,title,MAX(checked_at) AS latest FROM source_checks GROUP BY source_id
                ) c ON c.source_id=s.source_id WHERE s.source_id IN ({placeholders})
                ORDER BY CASE s.last_status WHEN 'DOWN' THEN 0 ELSE 1 END,s.last_latency_ms ASC LIMIT ?"""
            return [dict(x) for x in con.execute(query, (*active, int(limit))).fetchall()]
        finally:
            con.close()

    def history(self, limit=12):
        con = sqlite3.connect(str(self.db_path), timeout=15)
        con.row_factory = sqlite3.Row
        try:
            return [dict(x) for x in con.execute("SELECT * FROM source_checks ORDER BY id DESC LIMIT ?", (int(limit),)).fetchall()]
        finally:
            con.close()

    def stats(self):
        rows = self.status_rows(1000)
        up = sum(1 for x in rows if x["last_status"] == "UP")
        down = sum(1 for x in rows if x["last_status"] != "UP")
        latencies = [float(x["last_latency_ms"]) for x in rows if x["last_status"] == "UP" and x["last_latency_ms"] is not None]
        return {"total": len(rows), "up": up, "down": down, "avg": (sum(latencies) / len(latencies)) if latencies else None}

    def checkpoint(self):
        con = sqlite3.connect(str(self.db_path), timeout=15)
        try:
            con.execute("PRAGMA wal_checkpoint(FULL)")
        finally:
            con.close()

    def status_message(self, limit=50):
        rows = self.status_rows(limit)
        if not rows:
            return "📡 <b>ServiceWatch | گزارش سلامت سرویس‌ها</b>\n━━━━━━━━━━━━━━━━━━\nهنوز منبعی ثبت نشده است.", []
        stamp = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
        lines = ["📡 <b>ServiceWatch | گزارش سلامت سرویس‌ها</b>", "━━━━━━━━━━━━━━━━━━", f"🕒 <i>بررسی: {stamp}</i>", ""]
        for row in rows:
            icon = "🟢" if row["last_status"] == "UP" else "🔴"
            kind = "وب‌سایت" if row["kind"] == "website" else "کانال تلگرام"
            latency = f"{float(row['last_latency_ms']):.1f} ms" if row["last_latency_ms"] is not None else "—"
            lines.append(f"{icon} <b>{html.escape(str(row['title']))}</b>")
            lines.append(f"نوع: {kind} | وضعیت: <b>{row['last_status']}</b> | زمان پاسخ: <code>{latency}</code>")
            lines.append(f"جزئیات: {html.escape(str(row['detail'] or '—'))}")
            lines.append("━━━━━━━━━━━━━━━━━━")
        return "\n".join(lines), []

    async def publish_best(self, force=False):
        """Serialize manual and scheduled publication to prevent duplicate sends."""
        async with self.publish_lock:
            return await self._publish_best_locked(force=force)

    async def _publish_best_locked(self, force=False):
        """Publish two messages per destination: V2Ray configs, then Telegram proxies."""
        cfg = self.cfg()
        now = time.time()
        mode = cfg.get("publish_mode", "owner")
        timezone_name = str(cfg.get("group_timezone", "Asia/Tehran"))
        destinations = []
        if mode in ("owner", "both"):
            owner_interval = max(60, int(cfg.get("publish_interval", 900)))
            if force or now - float(cfg.get("owner_last_publish", 0) or 0) >= owner_interval:
                destinations.append({"peer_id": self.owner_id, "title": "پیوی مالک", "may_pin": False, "row": None})
        if mode in ("targets", "both"):
            registry = cfg.setdefault("managed_chats", {})
            seen_peer_ids = set()
            for target in cfg.get("publish_targets", []):
                try:
                    peer_id = int(target["peer_id"])
                except Exception:
                    continue
                # Duplicate entries in legacy state must never create duplicate sends.
                if peer_id in seen_peer_ids:
                    continue
                seen_peer_ids.add(peer_id)
                row = registry.get(str(peer_id))
                if row is None:
                    row = {
                        "peer_id": peer_id, "title": target.get("title", str(peer_id)), "username": "",
                        "kind": "group", "member_count": None, "first_seen": int(now), "last_seen": int(now),
                        "discovered_by": "legacy_target", "enabled": True, "owner_id": None,
                        "schedule_mode": "always", "start_time": "12:00", "end_time": "22:00",
                        "interval_seconds": int(cfg.get("publish_interval", 600)), "interval_custom": False, "last_publish": 0,
                        "last_pinned_id": None, "activity_paused": False, "activity_day": "",
                        "activity_count": 0, "previous_day_count": None, "activity_limit_exempt": False,
                    }
                    registry[str(peer_id)] = row
                # publish_targets is the selected-destination source of truth. Older
                # versions could leave enabled=False in the registry after a restore.
                row["enabled"] = True
                activity_exempt = bool(row.get("activity_limit_exempt", False))
                # Manual "publish now" is an explicit owner action: bypass local
                # activity pause and schedule window, but never Telegram permissions.
                if not force and row.get("activity_paused") and not activity_exempt:
                    continue
                if not force and not group_schedule_active(row, now, timezone_name):
                    continue
                stored_interval = int(row.get("interval_seconds", 0) or 0)
                legacy_custom = stored_interval not in (0, 3600) and "interval_custom" not in row
                use_custom = bool(row.get("interval_custom", False) or legacy_custom)
                interval = max(60, min(86400, stored_interval if use_custom and stored_interval else int(cfg.get("publish_interval", 600))))
                if not force and now - float(row.get("last_publish", 0) or 0) < interval:
                    continue
                destinations.append({"peer_id": peer_id, "title": row.get("title") or target.get("title") or str(peer_id), "may_pin": True, "row": row})
        if not destinations:
            has_destinations = bool((mode in ("owner", "both")) or (mode in ("targets", "both") and cfg.get("publish_targets")))
            return {"sent": 0, "failed": 0, "pinned": 0, "reason": "not_due" if has_destinations else "no_destinations"}

        # Gather the best newly discovered V2Ray/Xray configs. Never claim TCP reachability means secure.
        config_items = []
        if V2RAYFINDER is not None:
            config_items = V2RAYFINDER.best_unpublished(10)
            if not config_items:
                try:
                    await V2RAYFINDER.scan()
                    config_items = V2RAYFINDER.best_unpublished(10)
                except Exception as exc:
                    print("[V2RAY PUBLISH SCAN ERROR]", type(exc).__name__, str(exc)[:180])

        # The second message contains Telegram MTProto/SOCKS proxies only.
        proxy_items, proxy_info = ([], {"tested": 0})
        if PROXYFINDER is not None:
            proxy_items, proxy_info = await PROXYFINDER.retest_best(10)
            if proxy_info.get("busy"):
                return {"sent": 0, "failed": 0, "pinned": 0, "reason": "proxy_test_busy"}
        proxy_tested = int(proxy_info.get("tested", 0))
        try:
            local_now = datetime.now(ZoneInfo(timezone_name))
        except Exception:
            local_now = datetime.now()
        stamp = local_now.strftime("%Y-%m-%d  %H:%M")
        footer_cfg = cfg.setdefault("publish_footer", {})
        footer_cfg.setdefault("bot_enabled", True)
        footer_cfg.setdefault("owner_enabled", True)
        footer_cfg.setdefault("extra_ids", [])
        footer_parts = []
        if footer_cfg.get("bot_enabled", True):
            try:
                bot_me = await self.bot.get_me()
                bot_tag = "@" + str(bot_me.username) if getattr(bot_me, "username", None) else "بات"
                bot_numeric_id = str(getattr(bot_me, "id", "—"))
                footer_parts.append("🤖 " + html.escape(bot_tag) + " · ID: " + html.escape(bot_numeric_id))
            except Exception:
                footer_parts.append("🤖 ServiceWatch Bot")
        if footer_cfg.get("owner_enabled", True):
            footer_parts.append("👑 مالک: " + html.escape(str(self.owner_id)))
        for entry in footer_cfg.get("extra_ids", [])[:15]:
            if isinstance(entry, dict) and entry.get("enabled", True) and str(entry.get("value", "")).strip():
                footer_parts.append("👤 " + html.escape(str(entry["value"]).strip()))
        publish_footer = "\n\n━━━━━━━━━━━━━━━━━━━━━━\n" + "\n".join(footer_parts) if footer_parts else ""

        config_lines = [
            "╭━━━━━━━━━━━━━━━━━━━━━━╮", "      🚀 <b>V2RAY CONFIGS</b>",
            "   <b>بهترین کانفیگ‌های کشف‌شده</b>", "╰━━━━━━━━━━━━━━━━━━━━━━╯",
            f"🕒 <code>{stamp}</code>",
            f"🟢 کانفیگ‌های پاسخ‌گوی TCP: <b>{len(config_items)}</b>",
            "━━━━━━━━━━━━━━━━━━━━━━", ""
        ]
        config_buttons = []
        included_config_items = []
        for index, item in enumerate(config_items, 1):
            uri = str(item.get("uri") or "").strip()
            if not uri:
                continue
            scheme = html.escape(str(item.get("scheme") or uri.split(":", 1)[0]).upper())
            label = html.escape(str(item.get("label") or f"کانفیگ {index}")[:55])
            ping = float(item.get("latency_ms") or 0)
            # Keep the original share URI intact (e.g. vmess://, vless://, trojan://, ss://).
            config_lines.extend([
                f"<b>◆ {index:02d} · {scheme}</b>  ·  ⚡ <b>{ping:.1f} ms</b>",
                f"🏷 {label}",
                "📋 برای دریافت لینک دقیق همین کانفیگ، دکمهٔ کپی زیر پیام را بزن.",
                ""
            ])
            included_config_items.append(item)
            config_buttons.append([Button.inline(f"📋 کپی کانفیگ {index:02d}", data=f"v2ray_copy_one:{len(included_config_items)-1}".encode())])
            if len("\n".join(config_lines)) > 3450:
                config_lines = config_lines[:-4]
                included_config_items.pop()
                config_buttons.pop()
                break
        if not included_config_items:
            config_lines.append("در این نوبت کانفیگ تازه و پاسخ‌گوی TCP پیدا نشد.")
        config_lines.extend([
            "━━━━━━━━━━━━━━━━━━━━━━",
            "<i>پاسخ‌گویی TCP به‌تنهایی اتصال کامل یا امنیت کانفیگ را تضمین نمی‌کند.</i>"
        ])
        if publish_footer:
            config_lines.append(publish_footer)
        config_message = "\n".join(config_lines)
        copy_button = [Button.inline("📋 کپی کانفیگ‌ها", data=b"v2ray_copy_configs")]
        config_buttons.append(copy_button)

        proxy_lines = [
            "╭━━━━━━━━━━━━━━━━━━━━━━╮", "      🌐 <b>TELEGRAM PROXIES</b>",
            "   <b>پروکسی‌های منتخب تلگرام</b>", "╰━━━━━━━━━━━━━━━━━━━━━━╯",
            f"🕒 <code>{stamp}</code>",
            f"🧪 بررسی‌شده در این نوبت: <b>{proxy_tested}</b>",
            "━━━━━━━━━━━━━━━━━━━━━━", ""
        ]
        proxy_buttons = []
        included_proxy_items = []
        for index, item in enumerate(proxy_items, 1):
            host = html.escape(str(item.get("host") or "—"))
            port = int(item.get("port", 0) or 0)
            kind = html.escape(str(item.get("type") or "PROXY"))
            ping = float(item.get("latency_ms", 0) or 0)
            link = self._proxy_connection_link(item)
            proxy_lines.append(f"<b>◆ {index:02d}  {kind}</b>")
            proxy_lines.append(f"<code>{host}:{port}</code>   ·   ⚡ <b>{ping:.1f} ms</b>")
            if item.get("type") == "MTProto":
                proxy_lines.append("🔐 Secret: <code>" + html.escape(str(item.get("secret") or "—")) + "</code>")
            else:
                if item.get("username"):
                    proxy_lines.append("👤 User: <code>" + html.escape(str(item.get("username"))) + "</code>")
                if item.get("password"):
                    proxy_lines.append("🔐 Pass: <code>" + html.escape(str(item.get("password"))) + "</code>")
            proxy_lines.append(f'↗️ <a href="{html.escape(link, quote=True)}">اتصال به پروکسی</a>')
            proxy_lines.append("")
            if len("\n".join(proxy_lines)) > 3450:
                proxy_lines = proxy_lines[:-5]
                break
            included_proxy_items.append(item)
            proxy_buttons.append([Button.url(f"↗️ اتصال پروکسی {index:02d}", link)])
        if not included_proxy_items:
            proxy_lines.append("در این نوبت پروکسی تازه‌ای برای انتشار باقی نمانده است.")
        proxy_lines.extend(["━━━━━━━━━━━━━━━━━━━━━━", "<i>ترتیب بر اساس کمترین تأخیر پاسخ‌گویی TCP است.</i>"])
        if publish_footer:
            proxy_lines.append(publish_footer)
        proxy_message = "\n".join(proxy_lines)
        if len(config_message) > 4090 or len(proxy_message) > 4090:
            return {"sent": 0, "failed": 0, "pinned": 0, "reason": "report_too_long"}

        # The copy button sends every exact config URI as plain text for easy selection/copying.
        if V2RAYFINDER is not None:
            V2RAYFINDER.cfg()["last_copy_configs"] = "\n".join(str(x.get("uri") or "") for x in included_config_items)
            V2RAYFINDER.cfg()["last_copy_config_items"] = [str(x.get("uri") or "") for x in included_config_items]
        # Do not publish empty placeholder reports on every interval.
        if not included_config_items and not included_proxy_items:
            return {"sent": 0, "failed": 0, "pinned": 0, "reason": "no_new_items",
                    "chunks": 0, "configs_included": 0, "proxy_tested": proxy_tested,
                    "proxies_included": 0, "destinations_due": len(destinations)}

        sent = failed = pinned = chunks_sent = 0
        publish_errors = []
        configs_delivered = proxies_delivered = False
        for destination in destinations:
            peer_id = int(destination["peer_id"])
            title = str(destination["title"])
            row = destination.get("row")
            destination_sent = False
            sent_proxy = None

            if included_config_items:
                try:
                    await self.bot.send_message(peer_id, config_message,
                        buttons=config_buttons, parse_mode="html", link_preview=False)
                    destination_sent = True
                    chunks_sent += 1
                    configs_delivered = True
                except Exception as exc:
                    publish_errors.append({"peer_id": peer_id, "kind": "config", "error": f"{type(exc).__name__}: {str(exc)[:160]}"})
                    print("[SERVICEWATCH CONFIG PUBLISH ERROR]", peer_id, title, type(exc).__name__, str(exc)[:300])

            if included_proxy_items:
                try:
                    sent_proxy = await self.bot.send_message(peer_id, proxy_message,
                        buttons=proxy_buttons or None, parse_mode="html", link_preview=False)
                    destination_sent = True
                    chunks_sent += 1
                    proxies_delivered = True
                except Exception as exc:
                    publish_errors.append({"peer_id": peer_id, "kind": "proxy", "error": f"{type(exc).__name__}: {str(exc)[:160]}"})
                    print("[SERVICEWATCH PROXY PUBLISH ERROR]", peer_id, title, type(exc).__name__, str(exc)[:300])

            if destination_sent:
                sent += 1
                if row is None:
                    cfg["owner_last_publish"] = now
                else:
                    row["last_publish"] = now
            else:
                failed += 1

            if sent_proxy is not None and destination.get("may_pin"):
                try:
                    await self.bot.pin_message(peer_id, sent_proxy, notify=False)
                    pinned += 1
                    old_pin = row.get("last_pinned_id") if row else None
                    if old_pin and int(old_pin) != int(sent_proxy.id):
                        try: await self.bot.unpin_message(peer_id, int(old_pin))
                        except Exception as unpin_error: print("[SERVICEWATCH OLD PIN SKIPPED]", peer_id, type(unpin_error).__name__)
                    if row is not None: row["last_pinned_id"] = int(sent_proxy.id)
                except Exception as pin_error:
                    print("[SERVICEWATCH PIN SKIPPED]", peer_id, type(pin_error).__name__, str(pin_error)[:200])

        # Mark each category only if that exact message was delivered somewhere.
        # This prevents a partial-send failure from causing already-delivered content to repeat.
        if proxies_delivered and PROXYFINDER is not None and included_proxy_items:
            PROXYFINDER.mark_published(included_proxy_items)
        if configs_delivered and V2RAYFINDER is not None and included_config_items:
            V2RAYFINDER.mark_published(included_config_items)
        return {"sent": sent, "failed": failed, "pinned": pinned, "reason": None,
                "chunks": chunks_sent, "configs_included": len(included_config_items),
                "proxy_tested": proxy_tested, "proxies_included": len(included_proxy_items),
                "destinations_due": len(destinations), "errors": publish_errors[:10]}

    @staticmethod
    def _proxy_connection_link(item):
        host = str(item.get("host", ""))
        port = int(item.get("port", 0) or 0)
        if item.get("type") == "MTProto":
            query = urllib.parse.urlencode({"server": host, "port": port, "secret": str(item.get("secret", ""))})
            return "https://t.me/proxy?" + query
        query = {"server": host, "port": port}
        if item.get("username"):
            query["user"] = str(item["username"])
        if item.get("password"):
            query["pass"] = str(item["password"])
        return "tg://socks?" + urllib.parse.urlencode(query)



# =========================================================
# PROXY FINDER — فقط با سشن اکانت مالک
# =========================================================

PROXY_FINDER_QUERIES = (
    "mtproto proxy", "telegram proxy", "socks5 proxy", "proxy list",
    "free mtproto", "public mtproto proxy", "telegram mtproxy", "mtproxy list",
    "working telegram proxy", "telegram proxies", "socks5 list", "public socks5",
    "proxy channel", "telegram proxy channel", "mtproxy channel", "socks5 channel",
    "پروکسی تلگرام", "پروکسی MTProto", "فهرست پروکسی", "پروکسی رایگان تلگرام",
    "کانال پروکسی تلگرام", "کانال MTProto", "کانال پروکسی فعال", "پروکسی فعال",
    "لیست MTProto", "پروکسی socks5",
)


def get_owner_user_client():
    """Return only the explicitly registered owner user session; never a user self."""
    candidates = []
    for account_id, meta in accounts_meta.items():
        if meta.get("kind") != "owner":
            continue
        if int(meta.get("bot_user") or -1) != int(OWNER_ID):
            continue
        account = accounts.get(account_id)
        if account and account.authorized and account.client:
            candidates.append((account_id, account.client))
    return candidates[0][1] if candidates else None


class ProxyFinder:
    def __init__(self, state, bot=None, owner_id=None, engine=None):
        self.state = state
        self.bot = bot
        self.owner_id = int(owner_id) if owner_id is not None else None
        self.engine = engine
        self.lock = asyncio.Lock()

    def cfg(self):
        cfg = self.state.setdefault("proxy_finder", {})
        cfg.setdefault("results", [])
        cfg.setdefault("sources", [])
        cfg.setdefault("source_cursor", 0)
        cfg.setdefault("published_keys", [])
        cfg.setdefault("last_scan", 0)
        cfg.setdefault("last_auto_scan", 0)
        cfg.setdefault("scan_interval", 900)
        cfg.setdefault("last_error", "")
        cfg.setdefault("publish_enabled", False)
        cfg.setdefault("publish_interval", 900)
        cfg.setdefault("auto_connect_enabled", False)
        cfg.setdefault("last_publish", 0)
        cfg["scan_interval"] = max(600, min(21600, int(cfg.get("scan_interval", 900) or 900)))
        cfg["publish_interval"] = max(300, min(86400, int(cfg.get("publish_interval", 900) or 900)))
        cfg["publish_enabled"] = bool(cfg.get("publish_enabled", False))
        cfg["last_publish"] = float(cfg.get("last_publish", 0) or 0)
        cfg["results"] = cfg["results"][:500]
        cfg["sources"] = cfg["sources"][:500]
        return cfg

    @staticmethod
    def fingerprint(item):
        return "|".join((str(item.get("type", "")).upper(), str(item.get("host", "")).lower(),
                         str(int(item.get("port", 0) or 0)), str(item.get("secret", "")),
                         str(item.get("username", "")), str(item.get("password", ""))))

    def mark_published(self, items):
        cfg = self.cfg()
        keys = list(cfg.get("published_keys", []))
        for item in items:
            key = self.fingerprint(item)
            if key:
                keys = [old for old in keys if old != key]
                keys.append(key)
        cfg["published_keys"] = keys[-50:]

    @staticmethod
    def _extract(text):
        found = []
        text = html.unescape(str(text or ""))
        patterns = [
            r'(?:https?://)?t\.me/proxy\?[^\s<>"\']+',
            r'tg://proxy\?[^\s<>"\']+',
            r'socks5://[^\s<>"\']+',
            r'(?P<host>(?:\d{1,3}\.){3}\d{1,3}|[a-zA-Z0-9.-]+)\s*[:|]\s*(?P<port>\d{2,5})\s+(?:secret|رمز)\s*[:=]\s*(?P<secret>[0-9a-fA-F]{16,})',
        ]
        for pattern in patterns[:3]:
            found.extend(re.findall(pattern, text, flags=re.I))
        for match in re.finditer(patterns[3], text, flags=re.I):
            found.append(f"mtproto://{match.group('host')}:{match.group('port')}?secret={match.group('secret')}")
        parsed = []
        for raw in found:
            try:
                raw = raw.strip(".,);]}")
                if raw.startswith("t.me/proxy"):
                    raw = "https://" + raw
                if raw.startswith("https://t.me/proxy") or raw.startswith("tg://proxy"):
                    q = urllib.parse.parse_qs(urllib.parse.urlparse(raw).query)
                    host, port, secret = q.get("server", [""])[0], int(q.get("port", [0])[0]), q.get("secret", [""])[0]
                    kind = "MTProto"
                    username, password = "", ""
                elif raw.startswith("socks5://"):
                    u = urllib.parse.urlparse(raw)
                    host, port, secret, kind = u.hostname or "", u.port or 0, "", "SOCKS5"
                    username = urllib.parse.unquote(u.username or "")
                    password = urllib.parse.unquote(u.password or "")
                else:
                    u = urllib.parse.urlparse(raw)
                    host, port, secret, kind = u.hostname or "", u.port or 0, urllib.parse.parse_qs(u.query).get("secret", [""])[0], "MTProto"
                    username, password = "", ""
                if host and 1 <= port <= 65535:
                    parsed.append({"type": kind, "host": host, "port": port, "secret": secret,
                                   "username": username, "password": password, "source": "public"})
            except Exception:
                continue
        unique = {}
        for item in parsed:
            key = (item["type"], item["host"].lower(), item["port"], item["secret"], item.get("username", ""), item.get("password", ""))
            unique[key] = item
        return list(unique.values())

    async def _search_web(self, session, query):
        url = "https://html.duckduckgo.com/html/?q=" + urllib.parse.quote(query)
        try:
            async with session.get(url, timeout=15, allow_redirects=True) as resp:
                if resp.status != 200:
                    return []
                body = await resp.text(errors="ignore")
        except Exception as exc:
            print("[PROXY FINDER WEB SEARCH]", type(exc).__name__, str(exc)[:200])
            return []
        links = re.findall(r'<a[^>]+class="[^"]*result__a[^"]*"[^>]+href="([^"]+)"', body, re.I)
        pages = []
        for link in links[:8]:
            link = html.unescape(link)
            parsed = urllib.parse.urlparse(link)
            if "duckduckgo.com/l/" in link:
                link = urllib.parse.parse_qs(parsed.query).get("uddg", [""])[0]
            if link and await _public_source_url(link):
                pages.append(link)
        return pages

    async def _collect_web(self):
        timeout = aiohttp.ClientTimeout(total=18, connect=6)
        headers = {"User-Agent": "Mozilla/5.0 (compatible; ProxySourceResearch/1.0)"}
        results = []
        async with aiohttp.ClientSession(timeout=timeout, headers=headers) as session:
            for query in ("public MTProto proxy list", "public SOCKS5 proxy list", "لیست پروکسی تلگرام MTProto"):
                for page in await self._search_web(session, query):
                    try:
                        async with session.get(page, allow_redirects=False) as resp:
                            if resp.status != 200 or "text" not in resp.headers.get("Content-Type", "text/plain"):
                                continue
                            body = await resp.text(errors="ignore")
                            results.extend(self._extract(body))
                    except Exception as exc:
                        print("[PROXY FINDER PAGE]", type(exc).__name__)
        return results

    async def _collect_telegram(self):
        owner = get_owner_user_client()
        if owner is None:
            raise RuntimeError("سشن اکانت مالک متصل نیست؛ هیچ سشن دیگری استفاده نمی‌شود.")
        cfg = self.cfg()
        source_map = {}
        dialog_entities = {}
        for source in cfg.get("sources", []):
            if isinstance(source, dict) and source.get("id"):
                source_map[str(source["id"])] = source

        # Discover channels using a broader set of queries, then revisit saved sources.
        for query in PROXY_FINDER_QUERIES:
            try:
                found = await asyncio.wait_for(
                    owner(functions.contacts.SearchRequest(q=query, limit=40)), timeout=25
                )
                for chat in getattr(found, "chats", []) or []:
                    username = getattr(chat, "username", None)
                    chat_id = getattr(chat, "id", None)
                    # Only public broadcast channels are registered as extraction sources.
                    if not username or not chat_id or not bool(getattr(chat, "broadcast", False)):
                        continue
                    previous = source_map.get(str(chat_id), {})
                    source_map[str(chat_id)] = {
                        "id": int(chat_id), "username": str(username),
                        "title": str(getattr(chat, "title", "") or username),
                        "added_at": previous.get("added_at", int(time.time())),
                        "last_seen": int(time.time()),
                    }
            except Exception as exc:
                # Telegram flood limits are respected: do not retry/bypass them in a tight loop.
                if "FloodWait" in type(exc).__name__:
                    print("[PROXY FINDER FLOOD WAIT]", getattr(exc, "seconds", "unknown"))
                    break
                print("[PROXY FINDER SEARCH]", query, type(exc).__name__)

        # Also register public broadcast channels already visible in the owner's dialogs.
        # This provides a second discovery path when Telegram search returns few results.
        try:
            async for dialog in owner.iter_dialogs(limit=500):
                chat = getattr(dialog, "entity", None)
                username = getattr(chat, "username", None) if chat is not None else None
                chat_id = getattr(chat, "id", None) if chat is not None else None
                if not chat_id or not bool(getattr(chat, "broadcast", False)):
                    continue
                dialog_entities[str(chat_id)] = chat
                previous = source_map.get(str(chat_id), {})
                source_map[str(chat_id)] = {
                    "id": int(chat_id), "username": str(username or ""),
                    "title": str(getattr(chat, "title", "") or username or chat_id),
                    "added_at": previous.get("added_at", int(time.time())),
                    "last_seen": int(time.time()),
                }
        except Exception as exc:
            print("[PROXY FINDER DIALOG DISCOVERY]", type(exc).__name__, str(exc)[:180])

        cfg["sources"] = sorted(source_map.values(), key=lambda x: x.get("last_seen", 0), reverse=True)[:500]
        results = []
        checked = set()
        saved_sources = cfg["sources"]
        if saved_sources:
            cursor = int(cfg.get("source_cursor", 0) or 0) % len(saved_sources)
            batch = (saved_sources + saved_sources)[cursor:cursor + min(100, len(saved_sources))]
            cfg["source_cursor"] = (cursor + len(batch)) % len(saved_sources)
        else:
            batch = []
        for source in batch:
            chat_id = int(source["id"])
            if chat_id in checked:
                continue
            checked.add(chat_id)
            try:
                username = str(source.get("username", "") or "").lstrip("@")
                peer = ("@" + username) if username else dialog_entities.get(str(chat_id))
                if peer is None:
                    continue
                async for msg in owner.iter_messages(peer, limit=80):
                    results.extend(self._extract(getattr(msg, "message", "")))
                    for entity in getattr(msg, "entities", []) or []:
                        url = getattr(entity, "url", None)
                        if url:
                            results.extend(self._extract(url))
            except Exception as exc:
                if "FloodWait" in type(exc).__name__:
                    print("[PROXY FINDER CHANNEL FLOOD WAIT]", source.get("username"), getattr(exc, "seconds", "unknown"))
                    break
                print("[PROXY FINDER CHANNEL]", source.get("username"), type(exc).__name__)
        cfg["last_source_scan"] = int(time.time())
        return results

    async def _test_one(self, item):
        host, port = item["host"], int(item["port"])
        try:
            infos = await asyncio.get_running_loop().getaddrinfo(host, port, type=socket.SOCK_STREAM)
            if not infos or any(not ipaddress.ip_address(x[4][0]).is_global for x in infos):
                return None
            started = time.perf_counter()
            reader, writer = await asyncio.wait_for(asyncio.open_connection(host, port), timeout=3.5)
            latency = round((time.perf_counter() - started) * 1000, 1)
            writer.close()
            try:
                await writer.wait_closed()
            except Exception:
                pass
            return {**item, "latency_ms": latency, "status": "TCP_OK", "tested_at": int(time.time())}
        except Exception:
            return None

    @staticmethod
    def connection_url(item):
        host = str(item.get("host", ""))
        port = int(item.get("port", 0))
        if item.get("type") == "MTProto":
            query = urllib.parse.urlencode({"server": host, "port": port, "secret": str(item.get("secret", ""))})
            return "https://t.me/proxy?" + query
        query = {"server": host, "port": port}
        if item.get("username"):
            query["user"] = str(item["username"])
        if item.get("password"):
            query["pass"] = str(item["password"])
        return "tg://socks?" + urllib.parse.urlencode(query)

    async def retest_best(self, limit=15):
        """Re-test a bounded pool; rotate away from recently published items when possible."""
        cfg = self.cfg()
        if self.lock.locked():
            return [], {"busy": True, "tested": 0}
        candidates = list(cfg.get("results", []))
        if not candidates:
            scan_result = await self.scan()
            if scan_result.get("busy"):
                return [], {"busy": True, "tested": 0}
            cfg = self.cfg()
            candidates = list(cfg.get("results", []))
        # Test a bounded pool of the best-known candidates, including previously
        # published ones. A lifetime blacklist otherwise eventually prevents all
        # future scheduled reports when the public proxy pool stops changing.
        candidates.sort(key=lambda x: float(x.get("latency_ms") or 10**9))
        candidates = candidates[:max(50, min(200, int(limit) * 10))]
        semaphore = asyncio.Semaphore(25)

        async def guarded_test(item):
            async with semaphore:
                return await self._test_one(item)

        tested = await asyncio.gather(*(guarded_test(item) for item in candidates), return_exceptions=True)
        valid = [x for x in tested if isinstance(x, dict)]
        valid.sort(key=lambda x: float(x.get("latency_ms", 10**9)))
        recent = set(cfg.get("published_keys", [])[-50:])
        fresh = [x for x in valid if self.fingerprint(x) not in recent]
        count = max(1, min(15, int(limit)))
        # Prefer unseen/recently-unpublished proxies, but fall back to the best
        # reachable entries instead of silently disabling publication forever.
        fresh_keys = {self.fingerprint(x) for x in fresh}
        best = (fresh + [x for x in valid if self.fingerprint(x) not in fresh_keys])[:count]
        by_key = {self.fingerprint(x): x for x in cfg.get("results", [])}
        by_key.update({self.fingerprint(x): x for x in valid})
        cfg["results"] = sorted(by_key.values(), key=lambda x: float(x.get("latency_ms") or 10**9))[:500]
        cfg["last_retest"] = int(time.time())
        return best, {"busy": False, "tested": len(candidates), "available": len(valid)}

    async def scan(self):
        if self.lock.locked():
            return {"busy": True, "tested": 0, "found": 0}
        async with self.lock:
            cfg = self.cfg()
            cfg["last_error"] = ""
            telegram, web = [], []
            try:
                telegram = await self._collect_telegram()
            except Exception as exc:
                cfg["last_error"] = str(exc)[:250]
            try:
                web = await self._collect_web()
            except Exception as exc:
                print("[PROXY FINDER WEB]", type(exc).__name__, str(exc)[:200])
            unique = {}
            for item in list(cfg.get("results", [])) + telegram + web:
                unique[self.fingerprint(item)] = item
            candidates = list(unique.values())[:500]
            semaphore = asyncio.Semaphore(25)

            async def guarded_test(item):
                async with semaphore:
                    return await self._test_one(item)

            tested = await asyncio.gather(*(guarded_test(x) for x in candidates), return_exceptions=True)
            valid = [x for x in tested if isinstance(x, dict)]
            valid.sort(key=lambda x: x["latency_ms"])
            # Retain prior known candidates as well; unreachable ones may recover later.
            merged = {self.fingerprint(x): x for x in candidates}
            merged.update({self.fingerprint(x): x for x in valid})
            cfg["results"] = sorted(merged.values(), key=lambda x: float(x.get("latency_ms", 10**9)))[:500]
            cfg["last_scan"] = int(time.time())
            cfg["last_auto_scan"] = int(time.time())
            return {"busy": False, "found": len(candidates), "tested": len(valid),
                    "telegram": len(telegram), "web": len(web),
                    "sources": len(cfg.get("sources", []))}


# =========================================================
# V2RAY FINDER — جمع‌آوری خودکار کانفیگ‌های عمومی
# =========================================================

V2RAY_FINDER_QUERIES = (
    "public v2ray configs", "free vless vmess config", "vless config list",
    "vmess trojan shadowsocks configs", "کانفیگ V2Ray رایگان",
    "کانفیگ VLESS", "کانفیگ VMess", "کانفیگ های V2Ray",
)


class V2RayFinder:
    """Collect public V2Ray/Xray share links; only perform a TCP reachability check.

    TCP_OK is not a protocol handshake and does not establish privacy or trust.
    Configs are never executed locally.
    """
    SCHEMES = ("vless", "vmess", "trojan", "ss")

    def __init__(self, state):
        self.state = state
        self.lock = asyncio.Lock()

    def cfg(self):
        cfg = self.state.setdefault("v2ray_finder", {})
        cfg.setdefault("enabled", True)
        cfg.setdefault("results", [])
        cfg.setdefault("sources", [])
        cfg.setdefault("source_cursor", 0)
        cfg.setdefault("last_scan", 0)
        cfg.setdefault("last_auto_scan", 0)
        cfg.setdefault("scan_interval", 3600)
        cfg.setdefault("published_keys", [])
        cfg.setdefault("owned_configs", [])
        cfg.setdefault("last_error", "")
        cfg["results"] = cfg["results"][:300]
        cfg["sources"] = cfg["sources"][:300]
        cfg["scan_interval"] = max(1800, min(86400, int(cfg.get("scan_interval", 3600) or 3600)))
        cfg["enabled"] = bool(cfg.get("enabled", True))
        return cfg

    @staticmethod
    def _decode_b64(value):
        value = str(value or "").strip()
        if not value:
            return ""
        value += "=" * ((4 - len(value) % 4) % 4)
        try:
            return base64.urlsafe_b64decode(value.encode()).decode("utf-8", "ignore")
        except Exception:
            return ""

    @classmethod
    def _extract(cls, text, source="public"):
        text = html.unescape(str(text or ""))
        # Subscription responses are often base64-encoded lists of share links.
        if not re.search(r"(?:vless|vmess|trojan|ss)://", text, re.I) and len(text.strip()) < 2_000_000:
            decoded = cls._decode_b64(re.sub(r"\s+", "", text))
            if decoded and re.search(r"(?:vless|vmess|trojan|ss)://", decoded, re.I):
                text += "\n" + decoded
        pattern = r"(?:vless|vmess|trojan|ss)://[^\s<>\"']+"
        raw_links = re.findall(pattern, text, flags=re.I)
        items = {}
        for raw in raw_links:
            raw = raw.strip(".,;)]}\r\n\t")
            scheme = raw.split(":", 1)[0].lower()
            try:
                host = ""; port = 0; label = ""
                if scheme == "vmess":
                    payload = cls._decode_b64(raw.split("://", 1)[1].split("#", 1)[0])
                    obj = json.loads(payload) if payload else {}
                    host = str(obj.get("add") or obj.get("host") or "")
                    port = int(obj.get("port") or 0)
                    label = str(obj.get("ps") or urllib.parse.unquote(urllib.parse.urlparse(raw).fragment))
                elif scheme == "ss":
                    u = urllib.parse.urlsplit(raw)
                    if u.hostname and u.port:
                        host, port = u.hostname, int(u.port)
                    else:
                        payload = cls._decode_b64(u.netloc or u.path)
                        # legacy ss://base64(method:password@host:port)
                        if "@" in payload:
                            endpoint = urllib.parse.urlsplit("//" + payload.rsplit("@", 1)[1])
                            host, port = endpoint.hostname or "", endpoint.port or 0
                    label = urllib.parse.unquote(u.fragment or "")
                else:
                    u = urllib.parse.urlsplit(raw)
                    host, port = u.hostname or "", int(u.port or 0)
                    label = urllib.parse.unquote(u.fragment or "")
                if not host or not (1 <= int(port) <= 65535) or len(raw) > 5000:
                    continue
                # Reject local/private literals immediately; DNS is checked again before TCP.
                try:
                    ip = ipaddress.ip_address(host.strip("[]"))
                    if not ip.is_global:
                        continue
                except ValueError:
                    if not re.fullmatch(r"(?=.{1,253}$)(?:[A-Za-z0-9](?:[A-Za-z0-9-]{0,61}[A-Za-z0-9])?\.)*[A-Za-z0-9](?:[A-Za-z0-9-]{0,61}[A-Za-z0-9])?", host):
                        continue
                key = hashlib.sha256(raw.encode("utf-8", "ignore")).hexdigest()
                items[key] = {"scheme": scheme.upper(), "host": host, "port": int(port),
                              "uri": raw, "label": label[:100], "source": source[:180],
                              "status": "UNCHECKED", "latency_ms": None, "fingerprint": key}
            except Exception:
                continue
        return list(items.values())

    async def _search_web_pages(self, session, query, limit=12):
        """Find public pages that may contain share links or subscription text."""
        search_url = "https://html.duckduckgo.com/html/?q=" + urllib.parse.quote(query)
        try:
            async with session.get(search_url, allow_redirects=True) as response:
                if response.status != 200:
                    return []
                body = await response.text(errors="ignore")
        except Exception as exc:
            print("[V2RAY FINDER SEARCH WEB]", type(exc).__name__)
            return []

        links = re.findall(
            r'<a[^>]*class="[^"]*result__a[^"]*"[^>]*href="([^"]+)"',
            body, flags=re.I | re.S,
        )
        pages = []
        seen = set()
        for raw_link in links:
            link = html.unescape(raw_link.strip())
            parsed = urllib.parse.urlparse(link)
            if "duckduckgo.com/l/" in link:
                link = urllib.parse.parse_qs(parsed.query).get("uddg", [""])[0]
            link = urllib.parse.urldefrag(link)[0]
            if not link or link in seen or not await _public_source_url(link):
                continue
            seen.add(link)
            pages.append(link)
            if len(pages) >= limit:
                break
        return pages

    async def _collect_web(self):
        found = {}
        timeout = aiohttp.ClientTimeout(total=22, connect=7)
        headers = {"User-Agent": "Mozilla/5.0 (compatible; PublicConfigResearch/2.0)"}
        async with aiohttp.ClientSession(timeout=timeout, headers=headers) as session:
            # Search every query, including Persian and English, while bounding
            # total pages so one scan does not overwhelm public sites.
            page_budget = 100
            for query in V2RAY_FINDER_QUERIES:
                if page_budget <= 0:
                    break
                pages = await self._search_web_pages(session, query, limit=min(10, page_budget))
                for page in pages:
                    page_budget -= 1
                    try:
                        async with session.get(page, allow_redirects=True) as response:
                            if response.status != 200:
                                continue
                            content_type = response.headers.get("Content-Type", "").lower()
                            if not any(t in content_type for t in ("text", "json", "octet-stream")):
                                continue
                            body = await response.text(errors="ignore")
                            for item in self._extract(body, page):
                                found[item["fingerprint"]] = item
                    except Exception as exc:
                        print("[V2RAY FINDER PAGE]", type(exc).__name__)
                        continue
        return list(found.values())

    async def _collect_telegram(self):
        owner = get_owner_user_client()
        if owner is None:
            raise RuntimeError("برای جست‌وجوی خودکار کانال‌های عمومی، سشن اکانت مالک باید متصل باشد.")
        cfg = self.cfg(); sources = {str(x.get("id")): x for x in cfg["sources"] if isinstance(x, dict) and x.get("id")}
        dialog_entities = {}
        for query in V2RAY_FINDER_QUERIES:
            try:
                result = await asyncio.wait_for(owner(functions.contacts.SearchRequest(q=query, limit=30)), timeout=25)
                for chat in getattr(result, "chats", []) or []:
                    username = getattr(chat, "username", None); chat_id = getattr(chat, "id", None)
                    if username and chat_id:
                        sources[str(chat_id)] = {"id": int(chat_id), "username": str(username),
                            "title": str(getattr(chat, "title", "") or username), "last_seen": int(time.time())}
            except Exception as exc:
                if "FloodWait" in type(exc).__name__:
                    print("[V2RAY FINDER FLOOD WAIT]", getattr(exc, "seconds", "unknown")); break
                print("[V2RAY FINDER SEARCH]", type(exc).__name__)
        # Also include public channels/supergroups already present in the owner's dialogs.
        # Search above is independent, so discovered public channels need not be joined.
        try:
            async for dialog in owner.iter_dialogs(limit=500):
                chat = getattr(dialog, "entity", None)
                username = getattr(chat, "username", None) if chat is not None else None
                chat_id = getattr(chat, "id", None) if chat is not None else None
                is_public_channel = bool(chat is not None and (
                    getattr(chat, "broadcast", False) or getattr(chat, "megagroup", False)
                ))
                if not chat_id or not is_public_channel:
                    continue
                dialog_entities[str(chat_id)] = chat
                previous = sources.get(str(chat_id), {})
                sources[str(chat_id)] = {
                    "id": int(chat_id), "username": str(username or ""),
                    "title": str(getattr(chat, "title", "") or username or chat_id),
                    "last_seen": int(time.time()), "discovered_by": "owner_dialog",
                    "added_at": previous.get("added_at", int(time.time())),
                }
        except Exception as exc:
            print("[V2RAY FINDER DIALOG DISCOVERY]", type(exc).__name__, str(exc)[:180])
        cfg["sources"] = sorted(sources.values(), key=lambda x: x.get("last_seen", 0), reverse=True)[:300]
        collected = []
        # Rotate through all saved and joined public channels over successive scans.
        all_sources = cfg["sources"]
        if all_sources:
            cursor = int(cfg.get("source_cursor", 0) or 0) % len(all_sources)
            batch = (all_sources + all_sources)[cursor:cursor + min(60, len(all_sources))]
            cfg["source_cursor"] = (cursor + len(batch)) % len(all_sources)
        else:
            batch = []
        for src in batch:
            try:
                username = str(src.get("username") or "").lstrip("@")
                peer = ("@" + username) if username else dialog_entities.get(str(src.get("id")))
                if peer is None:
                    continue
                source_label = ("t.me/" + username) if username else str(src.get("title") or "private channel")
                async for msg in owner.iter_messages(peer, limit=50):
                    collected.extend(self._extract(getattr(msg, "message", ""), source_label))
                    for entity in getattr(msg, "entities", []) or []:
                        if getattr(entity, "url", None):
                            collected.extend(self._extract(entity.url, source_label))
            except Exception as exc:
                if "FloodWait" in type(exc).__name__:
                    print("[V2RAY FINDER CHANNEL FLOOD WAIT]", getattr(exc, "seconds", "unknown")); break
                continue
        return collected

    async def _test_one(self, item):
        try:
            infos = await asyncio.get_running_loop().getaddrinfo(item["host"], int(item["port"]), type=socket.SOCK_STREAM)
            if not infos or any(not ipaddress.ip_address(x[4][0]).is_global for x in infos):
                return None
            started = time.perf_counter()
            reader, writer = await asyncio.wait_for(asyncio.open_connection(item["host"], int(item["port"])), timeout=3.5)
            latency = round((time.perf_counter() - started) * 1000, 1)
            writer.close()
            try: await writer.wait_closed()
            except Exception: pass
            return {**item, "status": "TCP_OK", "latency_ms": latency, "tested_at": int(time.time())}
        except Exception:
            return None

    async def scan(self):
        if self.lock.locked(): return {"busy": True, "found": 0, "tested": 0}
        async with self.lock:
            cfg = self.cfg(); cfg["last_error"] = ""
            telegram = web_items = []
            try: telegram = await self._collect_telegram()
            except Exception as exc: cfg["last_error"] = str(exc)[:220]
            try: web_items = await self._collect_web()
            except Exception as exc: print("[V2RAY FINDER WEB]", type(exc).__name__)
            merged = {x.get("fingerprint") or hashlib.sha256(str(x.get("uri", "")).encode()).hexdigest(): x for x in cfg["results"]}
            for item in telegram + web_items:
                merged[item["fingerprint"]] = item
            fresh_keys = [x["fingerprint"] for x in telegram + web_items if x.get("fingerprint")]
            fresh_candidates = [merged[k] for k in dict.fromkeys(fresh_keys) if k in merged]
            old_candidates = [x for k, x in merged.items() if k not in set(fresh_keys)]
            candidates = (fresh_candidates + old_candidates)[:1000]
            sem = asyncio.Semaphore(15)
            async def test(item):
                async with sem: return await self._test_one(item)
            checked = await asyncio.gather(*(test(x) for x in candidates), return_exceptions=True)
            valid = [x for x in checked if isinstance(x, dict)]
            valid_keys = {x["fingerprint"] for x in valid}
            for item in candidates:
                if item["fingerprint"] not in valid_keys:
                    item["status"] = "TCP_FAILED"
                    item["latency_ms"] = None
            merged.update({x["fingerprint"]: x for x in valid})
            cfg["results"] = sorted(merged.values(), key=lambda x: (x.get("status") != "TCP_OK", x.get("latency_ms") or 999999))[:1000]
            cfg["last_scan"] = cfg["last_auto_scan"] = int(time.time())
            return {"busy": False, "found": len(telegram) + len(web_items), "tested": len(valid),
                    "telegram": len(telegram), "web": len(web_items), "sources": len(cfg["sources"])}


    async def add_owned_config(self, raw):
        """Validate and TCP-check a single owner-provided share link."""
        items = self._extract(raw, source="owner-managed")
        if len(items) != 1:
            raise ValueError("یک لینک معتبر VLESS/VMess/Trojan/Shadowsocks بفرست.")
        item = items[0]
        result = await self._test_one(item)
        if result is None:
            result = {**item, "status": "TCP_FAILED", "latency_ms": None, "tested_at": int(time.time())}
        cfg = self.cfg()
        rows = cfg.setdefault("owned_configs", [])
        rows = [x for x in rows if x.get("fingerprint") != item.get("fingerprint")]
        rows.insert(0, result)
        cfg["owned_configs"] = rows[:100]
        return result

    def best_unpublished(self, limit=5):
        cfg = self.cfg()
        recent = set(cfg.get("published_keys", [])[-50:])
        rows = [x for x in cfg["results"] if x.get("status") == "TCP_OK"]
        rows.sort(key=lambda x: float(x.get("latency_ms") or 999999))
        fresh = [x for x in rows if x.get("fingerprint") not in recent]
        return (fresh or rows)[:max(1, min(10, int(limit)))]

    def mark_published(self, items):
        cfg = self.cfg()
        keys = list(cfg.get("published_keys", []))
        for item in items:
            key = item.get("fingerprint")
            if key:
                keys = [old for old in keys if old != key]
                keys.append(key)
        cfg["published_keys"] = keys[-50:]


V2RAYFINDER = None


PROXYFINDER = None

def proxy_main_menu(engine):
    cfg = engine.cfg()
    stats = engine.stats()
    state = "🟢 روشن" if cfg["enabled"] else "🔴 خاموش"
    avg = f"{stats['avg']:.1f} ms" if stats["avg"] is not None else "—"
    websites = sum(1 for x in cfg["sources"] if x["kind"] == "website")
    channels = sum(1 for x in cfg["sources"] if x["kind"] == "telegram")
    last = time.strftime("%Y-%m-%d %H:%M", time.localtime(cfg["last_scan"])) if cfg["last_scan"] else "هنوز انجام نشده"
    text = (
        "📡 <b>ServiceWatch | پایش سلامت سرویس‌ها</b>\n━━━━━━━━━━━━━━━━━━\n"
        f"پایش خودکار: {state}\nفاصله بررسی: {cfg['interval'] // 60} دقیقه\n"
        f"🌐 وب‌سایت‌ها: {websites}\n📣 کانال‌ها/گروه‌های تلگرام: {channels}\n"
        f"🟢 سالم: {stats['up']} | 🔴 قطع/خطادار: {stats['down']}\n"
        f"میانگین زمان پاسخ: {avg}\nآخرین بررسی: {last}\n"
        f"اعلان تغییر وضعیت: {'فعال' if cfg['notify'] else 'غیرفعال'}"
    )
    rows = [
        [Button.inline("🔎 بررسی همه منابع", data=b"proxy_scan")],
        [Button.inline("📊 وضعیت سرویس‌ها", data=b"proxy_best"), Button.inline("📜 تاریخچه", data=b"proxy_history")],
        [Button.inline("🌐 مدیریت منابع", data=b"proxy_sources"), Button.inline("⚙️ تنظیمات", data=b"proxy_settings")],
        [Button.inline("📣 انتشار گزارش", data=b"proxy_publish")],
        [Button.inline("🛰️ کشف و تست پروکسی‌ها", data=b"proxy_finder")],
        [Button.inline("⏸ خاموش‌کردن پایش" if cfg["enabled"] else "▶️ روشن‌کردن پایش", data=b"proxy_toggle")],
        [Button.inline("⬅️ پنل مالک", data=b"menu")],
    ]
    return text, rows


def proxy_best_panel(engine):
    text, rows = engine.status_message(50)
    rows = [[Button.inline("🔄 تازه‌سازی", data=b"proxy_scan")], [Button.inline("⬅️ ServiceWatch", data=b"proxy_menu")]]
    return text, rows


def proxy_sources_panel(engine, page=0):
    cfg = engine.cfg()
    sources = cfg["sources"]
    websites = [x for x in sources if x["kind"] == "website"]
    channels = [x for x in sources if x["kind"] == "telegram"]
    page_size = 15
    max_page = max(0, (len(sources) - 1) // page_size)
    page = max(0, min(int(page), max_page))
    start = page * page_size
    visible = sources[start:start + page_size]
    lines = ["🌐 <b>منابع پایش ServiceWatch</b>", "━━━━━━━━━━━━━━━━━━",
             f"مجموع منابع: {len(sources)} / ۳۰۰", f"وب‌سایت‌ها: {len(websites)}",
             f"کانال‌ها/گروه‌های تلگرام: {len(channels)}", f"صفحه: {page + 1} از {max_page + 1}", ""]
    for offset, item in enumerate(visible):
        index = start + offset
        kind = "🌐 سایت" if item["kind"] == "website" else "📣 تلگرام"
        lines.append(f"{index + 1}. {kind} — <b>{html.escape(str(item.get('title') or item['value']))}</b>")
        lines.append(f"   <code>{html.escape(str(item['value'])[:140])}</code>")
    if not sources:
        lines.append("هنوز منبعی ثبت نشده است.")
    rows = [
        [Button.inline("➕ افزودن وب‌سایت", data=b"proxy_addsource"), Button.inline("➕ افزودن کانال تلگرام", data=b"proxy_addtelegram")],
        [Button.inline("🌍 کشف خودکار منابع فارسی و خارجی", data=b"proxy_discover_auto")],
        [Button.inline("🔎 بررسی همه منابع", data=b"proxy_scan")],
    ]
    for offset, item in enumerate(visible):
        index = start + offset
        title = str(item.get("title") or item["value"])[:18]
        rows.append([Button.inline(f"🗑 حذف {index + 1}: {title}", data=f"proxy_delsource:{index}".encode())])
    nav = []
    if page > 0:
        nav.append(Button.inline("⬅️ قبلی", data=f"proxy_sources:{page - 1}".encode()))
    if page < max_page:
        nav.append(Button.inline("بعدی ➡️", data=f"proxy_sources:{page + 1}".encode()))
    if nav:
        rows.append(nav)
    rows.append([Button.inline("⬅️ ServiceWatch", data=b"proxy_menu")])
    return "\n".join(lines), rows


def proxy_settings_panel(engine):
    cfg = engine.cfg()
    rows = [
        [Button.inline("۱ دقیقه", data=b"proxy_interval:60"), Button.inline("۵ دقیقه", data=b"proxy_interval:300"), Button.inline("۱۰ دقیقه", data=b"proxy_interval:600")],
        [Button.inline("۱۵ دقیقه", data=b"proxy_interval:900"), Button.inline("۳۰ دقیقه", data=b"proxy_interval:1800"), Button.inline("۱ ساعت", data=b"proxy_interval:3600")],
        [Button.inline("⬅️ ServiceWatch", data=b"proxy_menu")],
    ]
    text = ("⚙️ <b>تنظیمات ServiceWatch</b>\n━━━━━━━━━━━━━━━━━━\n"
            f"فاصله بررسی: هر {cfg['interval'] // 60} دقیقه\n"
            "اعلان تغییر وضعیت به پیوی مالک ارسال نمی‌شود.\n"
            "وب‌سایت‌ها با درخواست HTTP و کانال‌های تلگرام با بررسی دسترسی و آخرین پیام پایش می‌شوند.")
    return text, rows


def _servicewatch_cfg(engine):
    return engine.cfg()


def _group_record(cfg, peer_id):
    return cfg.setdefault("managed_chats", {}).get(str(int(peer_id)))


def register_managed_chat(chat, source="update"):
    """Persist a group/channel discovered from a real bot update or a dialog scan."""
    if PROXYHUNTER is None or chat is None:
        return None
    try:
        peer_id = int(utils.get_peer_id(chat))
    except Exception:
        return None
    title = str(getattr(chat, "title", None) or getattr(chat, "username", None) or peer_id)[:120]
    username = str(getattr(chat, "username", "") or "")
    broadcast = bool(getattr(chat, "broadcast", False))
    count = getattr(chat, "participants_count", None)
    cfg = PROXYHUNTER.cfg()
    registry = cfg.setdefault("managed_chats", {})
    old = registry.get(str(peer_id), {})
    now = int(time.time())
    row = {
        **old,
        "peer_id": peer_id,
        "title": title,
        "username": username,
        "kind": "channel" if broadcast else "group",
        "member_count": int(count) if count is not None else old.get("member_count"),
        "first_seen": int(old.get("first_seen", now)),
        "last_seen": now,
        "discovered_by": source,
        "membership_status": old.get("membership_status", "member"),
        "enabled": bool(old.get("enabled", any(int(x.get("peer_id", 0)) == peer_id for x in cfg.get("publish_targets", [])))),
        "owner_id": old.get("owner_id"),
        "schedule_mode": old.get("schedule_mode", "always"),
        "start_time": old.get("start_time", "12:00"),
        "end_time": old.get("end_time", "22:00"),
        "interval_seconds": int(old.get("interval_seconds", cfg.get("publish_interval", 600))),
        "interval_custom": bool(old.get("interval_custom", False)),
        "last_publish": float(old.get("last_publish", 0) or 0),
        "last_pinned_id": old.get("last_pinned_id"),
        "activity_paused": bool(old.get("activity_paused", False)),
        "activity_limit_exempt": bool(old.get("activity_limit_exempt", False)),
        "activity_day": old.get("activity_day", ""),
        "activity_count": int(old.get("activity_count", 0) or 0),
        "previous_day_count": old.get("previous_day_count"),
    }
    registry[str(peer_id)] = row
    return row



async def refresh_managed_chats_from_bot():
    """Best-effort inventory. Telegram may not expose historical dialogs to bot accounts."""
    if PROXYHUNTER is None:
        return {"added": 0, "checked": 0, "warning": "not_ready"}
    cfg = PROXYHUNTER.cfg()
    before = len(cfg.get("managed_chats", {}))
    checked = 0
    # Existing configured targets are always revalidated and imported.
    for target in cfg.get("publish_targets", []):
        try:
            entity = await bot.get_entity(int(target["peer_id"]))
            row = register_managed_chat(entity, source="saved_target")
            if row is not None:
                row["enabled"] = True
            checked += 1
        except Exception as exc:
            print("[GROUP RESTORE TARGET]", target.get("peer_id"), type(exc).__name__)
    # Some Telethon/Telegram combinations permit dialog enumeration for bots;
    # if not, live updates will rebuild the registry without losing saved rows.
    try:
        async for dialog in bot.iter_dialogs(limit=None):
            entity = getattr(dialog, "entity", None)
            if entity is not None and (getattr(entity, "megagroup", False) or getattr(entity, "broadcast", False)
                                       or getattr(entity, "gigagroup", False) or getattr(dialog, "is_group", False)
                                       or getattr(dialog, "is_channel", False)):
                row = register_managed_chat(entity, source="startup_dialog_scan")
                if row is not None:
                    row["membership_status"] = "member"
                checked += 1
    except Exception as exc:
        print("[GROUP DIALOG ENUMERATION UNAVAILABLE]", type(exc).__name__, str(exc)[:180])
    after = len(cfg.get("managed_chats", {}))
    return {"added": max(0, after-before), "checked": checked, "total": after}


async def refresh_one_group(peer_id):
    if PROXYHUNTER is None:
        return None
    entity = await bot.get_entity(int(peer_id))
    await bot.get_messages(entity, limit=1)
    row = register_managed_chat(entity, source="owner_refresh")
    row["membership_status"] = "member"
    try:
        participants = await bot.get_participants(entity, limit=1)
        total = getattr(participants, "total", None)
        if total is not None:
            row["member_count"] = int(total)
    except Exception:
        count = getattr(entity, "participants_count", None)
        if count is not None:
            row["member_count"] = int(count)
    return row


def _activity_local_day(timestamp=None):
    try:
        return datetime.fromtimestamp(timestamp or time.time(), ZoneInfo("Asia/Tehran")).strftime("%Y-%m-%d")
    except Exception:
        return datetime.fromtimestamp(timestamp or time.time()).strftime("%Y-%m-%d")


async def _notify_group_activity(row, enabled):
    try:
        if enabled:
            message = ("🟢 <b>انتشار خودکار دوباره فعال شد</b>\n"
                       "فعالیت گروه به حداقل ۵۰ پیام در یک روز رسید. انتشار طبق زمان‌بندی مالک از سر گرفته می‌شود.")
        else:
            message = ("⏸ <b>انتشار خودکار موقتاً متوقف شد</b>\n"
                       "فعالیت گروه در روز گذشته کمتر از ۲۰ پیام بود. برای فعال‌شدن دوباره، در یک روز حداقل ۵۰ پیام لازم است.")
        await bot.send_message(int(row["peer_id"]), message, parse_mode="html")
    except Exception as exc:
        print("[GROUP ACTIVITY NOTICE ERROR]", row.get("peer_id"), type(exc).__name__)


async def record_group_activity(event):
    if PROXYHUNTER is None:
        return
    try:
        chat = await event.get_chat()
        if chat is None:
            return
        row = register_managed_chat(chat, source="group_message")
        if not row or row.get("kind") != "group":
            return
        if row.get("activity_limit_exempt"):
            if row.get("activity_paused"):
                row["activity_paused"] = False
                save_bot_state()
            return
        if getattr(event, "out", False) or getattr(event.message, "action", None):
            return
        try:
            sender = await event.get_sender()
            if getattr(sender, "bot", False):
                return
        except Exception:
            pass
        cfg = PROXYHUNTER.cfg()
        today = _activity_local_day()
        previous_day = str(row.get("activity_day") or "")
        if not previous_day:
            row["activity_day"] = today
            row["activity_count"] = 1
            save_bot_state()
            return
        if previous_day != today:
            yesterday_count = int(row.get("activity_count", 0) or 0)
            row["previous_day_count"] = yesterday_count
            if not row.get("activity_paused") and yesterday_count < int(cfg.get("activity_pause_below", 20)):
                row["activity_paused"] = True
                row["activity_paused_at"] = int(time.time())
                await _notify_group_activity(row, False)
            row["activity_day"] = today
            row["activity_count"] = 1
        else:
            row["activity_count"] = int(row.get("activity_count", 0) or 0) + 1
        if row.get("activity_paused") and int(row["activity_count"]) >= int(cfg.get("activity_resume_at", 50)):
            row["activity_paused"] = False
            row["activity_resumed_at"] = int(time.time())
            await _notify_group_activity(row, True)
        save_bot_state()
    except Exception as exc:
        print("[GROUP ACTIVITY TRACK ERROR]", type(exc).__name__, str(exc)[:180])


async def evaluate_group_activity():
    if PROXYHUNTER is None:
        return
    cfg = PROXYHUNTER.cfg()
    today = _activity_local_day()
    for row in list(cfg.get("managed_chats", {}).values()):
        if row.get("activity_limit_exempt"):
            if row.get("activity_paused"):
                row["activity_paused"] = False
            continue
        previous_day = str(row.get("activity_day") or "")
        if previous_day and previous_day != today and not row.get("activity_paused"):
            yesterday_count = int(row.get("activity_count", 0) or 0)
            row["previous_day_count"] = yesterday_count
            if yesterday_count < int(cfg.get("activity_pause_below", 20)):
                row["activity_paused"] = True
                row["activity_paused_at"] = int(time.time())
                await _notify_group_activity(row, False)
            row["activity_day"] = today
            row["activity_count"] = 0
    save_bot_state()

def _time_value(value):
    try:
        hour, minute = str(value).strip().split(":", 1)
        hour, minute = int(hour), int(minute)
        if not (0 <= hour <= 23 and 0 <= minute <= 59):
            return None
        return hour * 60 + minute
    except Exception:
        return None


def group_schedule_active(row, now=None, timezone_name="Asia/Tehran"):
    if row.get("schedule_mode", "always") == "always":
        return True
    try:
        local_now = datetime.fromtimestamp(now or time.time(), ZoneInfo(timezone_name))
    except Exception:
        local_now = datetime.fromtimestamp(now or time.time())
    start = _time_value(row.get("start_time", "12:00"))
    end = _time_value(row.get("end_time", "22:00"))
    if start is None or end is None:
        return False
    current = local_now.hour * 60 + local_now.minute
    if start == end:
        return True
    if start < end:
        return start <= current < end
    return current >= start or current < end


def _render_report_card(title, stamp, up, down, proxy_items, destination_id):
    """Render a polished dark dashboard card with clear hierarchy and KPI tiles."""
    if Image is None:
        return None
    try:
        folder = DATA_DIR / "report_cards"
        folder.mkdir(parents=True, exist_ok=True)
        path = folder / f"report_{int(time.time())}_{int(destination_id)}_{uuid.uuid4().hex[:6]}.png"
        width, height = 1200, 675
        image = Image.new("RGB", (width, height))
        px = image.load()
        # Smooth midnight-blue vertical gradient.
        for y in range(height):
            t = y / max(1, height - 1)
            color = (int(7 + 7*t), int(14 + 10*t), int(27 + 17*t))
            for x in range(width): px[x, y] = color
        draw = ImageDraw.Draw(image)
        # Soft geometric accents and restrained cyan linework.
        draw.ellipse((875, -210, 1350, 270), fill=(15, 44, 66))
        draw.ellipse((970, -120, 1280, 190), fill=(18, 61, 82))
        draw.rounded_rectangle((38, 38, width-38, height-38), radius=34, outline=(43, 76, 105), width=2)
        draw.rounded_rectangle((66, 66, width-66, 242), radius=25, fill=(17, 31, 51), outline=(37, 61, 84), width=1)
        try:
            regular = ImageFont.truetype("/usr/share/fonts/truetype/dejavu/DejaVuSans.ttf", 24)
            small = ImageFont.truetype("/usr/share/fonts/truetype/dejavu/DejaVuSans.ttf", 19)
            medium = ImageFont.truetype("/usr/share/fonts/truetype/dejavu/DejaVuSans-Bold.ttf", 28)
            hero = ImageFont.truetype("/usr/share/fonts/truetype/dejavu/DejaVuSans-Bold.ttf", 40)
            big = ImageFont.truetype("/usr/share/fonts/truetype/dejavu/DejaVuSans-Bold.ttf", 58)
        except Exception:
            regular = small = medium = hero = big = ImageFont.load_default()
        draw.text((100, 91), "S W   /   SERVICEWATCH", font=medium, fill=(107, 218, 235))
        draw.text((100, 145), "NETWORK STATUS  •  LIVE REPORT", font=hero, fill=(241, 247, 252))
        draw.text((102, 207), str(title)[:54], font=regular, fill=(164, 188, 210))
        kpis = [
            ((68, 282, 408, 475), str(up), "SERVICES ONLINE", (64, 214, 166)),
            ((430, 282, 770, 475), str(down), "NEEDS ATTENTION", (255, 112, 119)),
            ((792, 282, 1132, 475), str(len(proxy_items)), "PROXIES TESTED", (81, 198, 232)),
        ]
        for rect, value, label, accent in kpis:
            draw.rounded_rectangle(rect, radius=23, fill=(18, 34, 55), outline=(45, 70, 96), width=2)
            x0, y0, _, _ = rect
            draw.rounded_rectangle((x0+22, y0+25, x0+29, y0+160), radius=3, fill=accent)
            draw.text((x0+52, y0+30), value, font=big, fill=accent)
            draw.text((x0+54, y0+126), label, font=small, fill=(177, 198, 218))
        best_ping = min((float(x.get("latency_ms", 999999)) for x in proxy_items), default=None)
        ping_text = f"BEST TCP RESPONSE   {best_ping:.1f} ms" if best_ping is not None else "NO PROXY RESPONSE DATA"
        draw.text((78, 526), ping_text, font=medium, fill=(208, 226, 239))
        draw.line((78, 572, 1120, 572), fill=(44, 72, 98), width=2)
        draw.text((80, 590), str(stamp), font=small, fill=(130, 157, 184))
        draw.text((820, 590), "AUTOMATED MONITORING", font=small, fill=(130, 157, 184))
        image.save(path, format="PNG", optimize=True)
        return path
    except Exception as exc:
        print("[REPORT CARD ERROR]", type(exc).__name__, str(exc)[:160])
        return None


def proxy_groups_panel(engine, page=0):
    cfg = engine.cfg()
    registry = list(cfg.get("managed_chats", {}).values())
    registry.sort(key=lambda x: (not bool(x.get("enabled")), str(x.get("title", "")).casefold()))
    page_size = 8
    max_page = max(0, (len(registry)-1)//page_size)
    page = max(0, min(int(page), max_page))
    start = page * page_size
    visible = registry[start:start+page_size]
    lines = ["🗂 <b>مدیریت گروه‌ها و کانال‌ها</b>", "━━━━━━━━━━━━━━━━━━━━━━",
             f"ثبت‌شده: <b>{len(registry)}</b> مقصد | انتخاب‌شده برای انتشار: <b>{sum(1 for x in registry if x.get('enabled'))}</b>",
             "گروه‌ها و کانال‌های ثبت‌شده، تنظیمات هر مقصد و انتخاب‌های انتشار در bot_state.json و فایل پشتیبان ذخیره می‌شوند.", ""]
    rows = []
    for i, item in enumerate(visible, start+1):
        status = "🟢 روشن" if item.get("enabled") else "⚫ خاموش"
        activity = "⏸ توقف به‌علت کم‌فعالیتی" if item.get("activity_paused") else "فعالیت عادی"
        members = item.get("member_count")
        member_text = str(members) if members is not None else "نامشخص"
        lines.append(f"{i}. <b>{html.escape(str(item.get('title') or item['peer_id']))}</b>")
        lines.append(f"   {status} · 👥 {member_text} عضو · {activity}")
        rows.append([Button.inline(f"⚙️ {str(item.get('title') or item['peer_id'])[:24]}", data=f"proxy_group:{item['peer_id']}".encode())])
    if not visible:
        lines.append("هنوز گروه یا کانالی از طریق بات شناسایی نشده است.")
    nav=[]
    if page: nav.append(Button.inline("⬅️ قبلی", data=f"proxy_groups:{page-1}".encode()))
    if page < max_page: nav.append(Button.inline("بعدی ➡️", data=f"proxy_groups:{page+1}".encode()))
    if nav: rows.append(nav)
    rows.extend([[Button.inline("🔄 تازه‌سازی اطلاعات عضویت", data=b"proxy_groups_refresh")],
                 [Button.inline("⬅️ انتشار گزارش", data=b"proxy_publish")]])
    return "\n".join(lines), rows


def proxy_group_detail_panel(engine, peer_id):
    cfg = engine.cfg()
    row = _group_record(cfg, peer_id)
    if not row:
        return "این گروه در فهرست منابع پیدا نشد.", [[Button.inline("⬅️ گروه‌ها", data=b"proxy_groups")]]
    state = "🟢 روشن" if row.get("enabled") else "🔴 خاموش"
    membership = "🟢 بات عضو است" if row.get("membership_status", "member") == "member" else "🔴 بات دیگر عضو نیست"
    schedule = "همیشه" if row.get("schedule_mode", "always") == "always" else f"روزانه {row.get('start_time','12:00')} تا {row.get('end_time','22:00')}"
    stored_interval = int(row.get("interval_seconds", 0) or 0)
    legacy_custom = stored_interval not in (0, 3600) and "interval_custom" not in row
    interval = max(60, stored_interval if (row.get("interval_custom") or legacy_custom) and stored_interval else int(engine.cfg().get("publish_interval", 600)))
    owner = row.get("owner_id") or "ثبت نشده"
    members = row.get("member_count") if row.get("member_count") is not None else "نامشخص"
    text = (f"⚙️ <b>{html.escape(str(row.get('title') or peer_id))}</b>\n━━━━━━━━━━━━━━━━━━━━━━\n"
            f"شناسه: <code>{peer_id}</code>\nنوع: {'کانال' if row.get('kind') == 'channel' else 'گروه'}\n"
            f"اعضا: <b>{members}</b>\nوضعیت عضویت: {membership}\nوضعیت انتشار: {state}\nمالک ثبت‌شده: <code>{owner}</code>\n"
            f"زمان فعالیت: <b>{schedule}</b>\nفاصله انتشار: <b>{interval//60} دقیقه</b>\n"
            f"فعالیت روزانه: {'معاف از محدودیت پیام' if row.get('activity_limit_exempt') else ('متوقف تا رسیدن به ۵۰ پیام' if row.get('activity_paused') else 'عادی')}\n\n"
            "قانون پیش‌فرض: کمتر از ۲۰ پیام در روز = توقف؛ رسیدن به ۵۰ پیام = فعال‌سازی مجدد. برای گروه مالک می‌توان این محدودیت را خاموش کرد.")
    rows = [
        [Button.inline("🟢 روشن" if not row.get("enabled") else "🔴 خاموش", data=f"proxy_group_toggle:{peer_id}".encode())],
        [Button.inline("♾ همیشه فعال", data=f"proxy_group_schedule:{peer_id}:always".encode()),
         Button.inline("🕒 بازه روزانه", data=f"proxy_group_schedule:{peer_id}:window".encode())],
        [Button.inline("🕛 شروع بازه", data=f"proxy_group_start:{peer_id}".encode()),
         Button.inline("🕙 پایان بازه", data=f"proxy_group_end:{peer_id}".encode())],
        [Button.inline("⏱ فاصله انتشار", data=f"proxy_group_interval:{peer_id}".encode())],
        [Button.inline("👤 ثبت آیدی مالک گروه", data=f"proxy_group_owner:{peer_id}".encode())],
        [Button.inline("🏠 گروه مالک: بدون محدودیت پیام" if not row.get("activity_limit_exempt") else "🔔 بازگرداندن محدودیت پیام", data=f"proxy_group_activity_exempt:{peer_id}".encode())],
        [Button.inline("🔄 به‌روزرسانی تعداد اعضا", data=f"proxy_group_refresh:{peer_id}".encode())],
        [Button.inline("⬅️ فهرست گروه‌ها", data=b"proxy_groups")],
    ]
    return text, rows


def proxy_footer_panel(engine):
    cfg = engine.cfg()
    footer = cfg.setdefault("publish_footer", {})
    footer.setdefault("bot_enabled", True)
    footer.setdefault("owner_enabled", True)
    footer.setdefault("extra_ids", [])
    lines = ["🪪 <b>شناسه‌های زیر پیام انتشار</b>", "━━━━━━━━━━━━━━━━━━━━━━",
             f"🤖 شناسه بات: {'🟢 روشن' if footer.get('bot_enabled', True) else '⚪ خاموش'}",
             f"👑 شناسه مالک: {'🟢 روشن' if footer.get('owner_enabled', True) else '⚪ خاموش'}", ""]
    rows = [
        [Button.inline("🤖 روشن/خاموش شناسه بات", data=b"proxy_footer_toggle:bot")],
        [Button.inline("👑 روشن/خاموش شناسه مالک", data=b"proxy_footer_toggle:owner")],
    ]
    for index, entry in enumerate(footer.get("extra_ids", [])[:15]):
        value = str(entry.get("value", ""))
        enabled = bool(entry.get("enabled", True))
        lines.append(f"{index+1}. {'🟢' if enabled else '⚪'} {html.escape(value)}")
        rows.append([Button.inline(f"{'🟢' if enabled else '⚪'} {value[:28]}", data=f"proxy_footer_toggle:{index}".encode()),
                     Button.inline("🗑", data=f"proxy_footer_remove:{index}".encode())])
    if not footer.get("extra_ids"):
        lines.append("شناسه اضافی ثبت نشده است.")
    rows.extend([[Button.inline("➕ افزودن شناسه", data=b"proxy_footer_add")],
                 [Button.inline("⬅️ بازگشت به انتشار", data=b"proxy_publish")]])
    return "\n".join(lines), rows


def _publish_target_schedule_status(cfg, target, now=None):
    try:
        peer_id = int(target.get("peer_id", 0))
    except (TypeError, ValueError):
        return False
    row = cfg.get("managed_chats", {}).get(str(peer_id), {})
    # The selected publish_targets list is authoritative. Legacy registry rows
    # can retain enabled=False after a restore even though the destination is selected.
    if row.get("activity_paused") and not row.get("activity_limit_exempt", False):
        return False
    return group_schedule_active(row, now, str(cfg.get("group_timezone", "Asia/Tehran")))


def proxy_publish_panel(engine):
    cfg = engine.cfg()
    mode_labels = {"owner": "فقط پیوی مالک", "targets": "فقط کانال‌ها و گروه‌ها", "both": "پیوی مالک + کانال‌ها و گروه‌ها"}
    targets = cfg.get("publish_targets", [])
    lines = ["📣 <b>انتشار خودکار گزارش سلامت</b>", "━━━━━━━━━━━━━━━━━━━━",
             f"وضعیت انتشار: {'🟢 فعال' if cfg['publish_enabled'] else '🔴 غیرفعال'}",
             f"فاصله انتشار: هر {cfg['publish_interval'] // 60} دقیقه",
             f"محل انتشار: {mode_labels.get(cfg['publish_mode'], cfg['publish_mode'])}",
             f"تعداد مقصدها: {len(targets)} | فعال در این لحظه: {sum(1 for x in targets if _publish_target_schedule_status(cfg, x))}",
             "پروکسی‌های گزارش: حداکثر ۱۰ مورد برتر با آزمایش مجدد قبل از هر انتشار",
             "", "<b>مقصدهای ثبت‌شده:</b>"]
    if targets:
        for i, item in enumerate(targets, 1):
            lines.append(f"{i}. {html.escape(str(item.get('title') or item['peer_id']))} — <code>{item['peer_id']}</code>")
    else:
        lines.append("هنوز مقصدی اضافه نشده است.")
    rows = [
        [Button.inline("🟢 فعال‌کردن انتشار" if not cfg["publish_enabled"] else "🔴 خاموش‌کردن انتشار", data=b"proxy_publish_toggle")],
        [Button.inline("👤 فقط پیوی مالک", data=b"proxy_publish_mode:owner"), Button.inline("👥 فقط کانال/گروه", data=b"proxy_publish_mode:targets")],
        [Button.inline("🔁 پیوی + کانال/گروه", data=b"proxy_publish_mode:both")],
        [Button.inline("🗂 مدیریت گروه‌ها و کانال‌ها", data=b"proxy_groups")],
        [Button.inline("🪪 تنظیم شناسه‌های زیر پیام", data=b"proxy_footer")],
        [Button.inline("➕ افزودن مقصد انتشار دستی", data=b"proxy_publish_add")],
    ]
    for i, item in enumerate(targets[:30]):
        rows.append([Button.inline(f"🗑 حذف {str(item.get('title') or item['peer_id'])[:24]}", data=f"proxy_publish_remove:{i}".encode())])
    rows.extend([
        [Button.inline("⏱ هر ۵ دقیقه", data=b"proxy_publish_interval:300"), Button.inline("⏱ هر ۱۰ دقیقه", data=b"proxy_publish_interval:600")],
        [Button.inline("⏱ هر ۱۵ دقیقه", data=b"proxy_publish_interval:900"), Button.inline("⏱ هر ۳۰ دقیقه", data=b"proxy_publish_interval:1800")],
        [Button.inline("🚀 انتشار گزارش همین الان", data=b"proxy_publish_now")],
        [Button.inline("⬅️ ServiceWatch", data=b"proxy_menu")],
    ])
    return "\n".join(lines), rows


async def proxy_owner_callback(event, user_id, action, argument, engine, state, owner_id, flows, clear_flow, show, save_state):
    if action == "proxy_copy_report":
        copy_text = str(engine.cfg().get("last_copy_report") or "گزارش قابل کپی هنوز تولید نشده است.")
        try:
            for offset in range(0, len(copy_text), 3800):
                await engine.bot.send_message(user_id, copy_text[offset:offset+3800])
        except Exception:
            await event.answer("برای دریافت متن در پیوی، ابتدا ربات را Start کن.", alert=True)
        return None
    if action == "v2ray_copy_one":
        try:
            index = int(argument)
            items = V2RAYFINDER.cfg().get("last_copy_config_items", []) if V2RAYFINDER else []
            uri = str(items[index]) if 0 <= index < len(items) else ""
        except (TypeError, ValueError, IndexError):
            uri = ""
        if not uri:
            await event.answer("این کانفیگ دیگر در فهرست کپی نیست؛ گزارش تازه‌ای منتشر کن.", alert=True)
            return None
        try:
            for offset in range(0, len(uri), 3500):
                chunk = uri[offset:offset+3500]
                prefix = "📋 کانفیگ انتخاب‌شده:\n" if offset == 0 else "ادامه کانفیگ:\n"
                await engine.bot.send_message(user_id, prefix + "<code>" + html.escape(chunk) + "</code>", parse_mode="html", link_preview=False)
        except Exception:
            await event.answer("برای دریافت کانفیگ در پیوی، ابتدا ربات را Start کن.", alert=True)
        return None
    if action == "v2ray_copy_configs":
        copy_text = str(V2RAYFINDER.cfg().get("last_copy_configs") or "") if V2RAYFINDER else ""
        if not copy_text:
            await event.answer("در این نوبت کانفیگی برای کپی وجود ندارد.", alert=True)
            return None
        try:
            for offset in range(0, len(copy_text), 3800):
                await engine.bot.send_message(user_id, copy_text[offset:offset+3800])
        except Exception:
            await event.answer("برای دریافت کانفیگ‌ها در پیوی، ابتدا ربات را Start کن.", alert=True)
        return None
    if int(user_id) != int(owner_id):
        return "⛔ این قابلیت فقط در اختیار مالک اصلی ربات است."
    cfg = engine.cfg()
    if action == "proxy_auto_global":
        if PROXYFINDER is None:
            return "Proxy Finder آماده نیست."
        pfcfg = PROXYFINDER.cfg()
        pfcfg["auto_connect_enabled"] = not pfcfg.get("auto_connect_enabled", False)
        save_state()
        result = await apply_auto_proxy_settings_to_accounts()
        state_label = "روشن" if pfcfg["auto_connect_enabled"] else "خاموش"
        await show(event,
            f"🔌 اتصال خودکار سراسری {state_label} شد.\nاکانت‌های به‌روزرسانی‌شده: {result['applied']}\nخطاها: {result['failed']}\n\nهر کاربر باید اتصال خودکار را جداگانه در پنل سلف خودش روشن کند؛ پیش‌فرض همه خاموش است.",
            [[Button.inline("⬅️ بازگشت به Proxy Finder", data=b"proxy_finder")]])
        return None
    if action == "proxy_footer":
        text, rows = proxy_footer_panel(engine); await show(event, text, rows); return None
    if action == "proxy_footer_toggle":
        footer = cfg.setdefault("publish_footer", {"bot_enabled": True, "owner_enabled": True, "extra_ids": []})
        if argument == "bot":
            footer["bot_enabled"] = not footer.get("bot_enabled", True)
        elif argument == "owner":
            footer["owner_enabled"] = not footer.get("owner_enabled", True)
        else:
            try: idx = int(argument)
            except (TypeError, ValueError): return "شناسه نامعتبر است."
            extras = footer.setdefault("extra_ids", [])
            if not 0 <= idx < len(extras): return "این شناسه وجود ندارد."
            extras[idx]["enabled"] = not extras[idx].get("enabled", True)
        save_state()
        text, rows = proxy_footer_panel(engine); await show(event, text, rows); return None
    if action == "proxy_footer_remove":
        try: idx = int(argument)
        except (TypeError, ValueError): return "شناسه نامعتبر است."
        extras = cfg.setdefault("publish_footer", {}).setdefault("extra_ids", [])
        if not 0 <= idx < len(extras): return "این شناسه وجود ندارد."
        extras.pop(idx); save_state()
        text, rows = proxy_footer_panel(engine); await show(event, "✅ شناسه حذف شد.\n\n" + text, rows); return None
    if action == "proxy_footer_add":
        await clear_flow(user_id); flows[user_id] = {"step": "proxy_footer_add_id"}
        await event.respond("شناسه عددی کاربر یا آیدی عمومی مثل @username را بفرست.\nلغو: /cancel")
        return None
    if action == "proxy_menu":
        text, rows = proxy_main_menu(engine); await show(event, text, rows); return None
    if action == "proxy_groups":
        try: page = int(argument or 0)
        except (TypeError, ValueError): page = 0
        text, rows = proxy_groups_panel(engine, page)
        await show(event, text, rows); return None
    if action == "proxy_groups_refresh":
        result = await refresh_managed_chats_from_bot()
        save_state()
        text, rows = proxy_groups_panel(engine)
        note = (f"🔄 بررسی انجام شد.\nگروه/کانال تازه: {result.get('added', 0)}\n"
                f"موارد بررسی‌شده: {result.get('checked', 0)}\nمجموع ثبت‌شده: {result.get('total', 0)}\n\n")
        await show(event, note + text, rows); return None
    if action == "proxy_group":
        try: peer_id = int(argument)
        except (TypeError, ValueError): return "شناسه گروه نامعتبر است."
        text, rows = proxy_group_detail_panel(engine, peer_id)
        await show(event, text, rows); return None
    if action == "proxy_group_toggle":
        try: peer_id = int(argument)
        except (TypeError, ValueError): return "شناسه گروه نامعتبر است."
        row = _group_record(cfg, peer_id)
        if not row: return "گروه در فهرست نیست."
        if row.get("membership_status") == "left" and not row.get("enabled"):
            return "بات دیگر عضو این گروه نیست؛ ابتدا دوباره آن را به گروه اضافه کن و سپس تازه‌سازی را بزن."
        row["enabled"] = not bool(row.get("enabled"))
        targets = cfg.setdefault("publish_targets", [])
        existing = next((x for x in targets if int(x.get("peer_id", 0)) == peer_id), None)
        if row["enabled"] and existing is None:
            targets.append({"peer_id": peer_id, "title": row.get("title", str(peer_id))})
            if cfg.get("publish_mode", "owner") == "owner":
                cfg["publish_mode"] = "both"
        elif not row["enabled"] and existing is not None:
            cfg["publish_targets"] = [x for x in targets if int(x.get("peer_id", 0)) != peer_id]
        state["servicewatch"] = cfg; save_state()
        text, rows = proxy_group_detail_panel(engine, peer_id)
        await show(event, "✅ وضعیت انتشار این مقصد ذخیره شد.\n\n" + text, rows); return None
    if action == "proxy_group_schedule":
        try: raw_id, mode = argument.split(":", 1); peer_id = int(raw_id)
        except Exception: return "تنظیم زمان‌بندی نامعتبر است."
        row = _group_record(cfg, peer_id)
        if not row or mode not in ("always", "window"): return "گروه یا حالت زمان‌بندی نامعتبر است."
        row["schedule_mode"] = mode
        state["servicewatch"] = cfg; save_state()
        text, rows = proxy_group_detail_panel(engine, peer_id)
        await show(event, "✅ زمان‌بندی ذخیره شد.\n\n" + text, rows); return None
    if action == "proxy_group_activity_exempt":
        try: peer_id = int(argument)
        except (TypeError, ValueError): return "شناسه گروه نامعتبر است."
        row = _group_record(cfg, peer_id)
        if not row: return "گروه در فهرست نیست."
        row["activity_limit_exempt"] = not bool(row.get("activity_limit_exempt", False))
        if row["activity_limit_exempt"]:
            row["activity_paused"] = False
        state["servicewatch"] = cfg; save_state()
        text, rows = proxy_group_detail_panel(engine, peer_id)
        status = "این گروه به حالت گروه مالک تنظیم شد؛ محدودیت حداقل پیام و توقف کم‌فعالیتی برایش اعمال نمی‌شود." if row["activity_limit_exempt"] else "این گروه از حالت مالک خارج شد و محدودیت فعالیت روزانه دوباره اعمال می‌شود."
        await show(event, "✅ " + status + "\n\n" + text, rows); return None
    if action in ("proxy_group_start", "proxy_group_end", "proxy_group_owner", "proxy_group_interval"):
        try: peer_id = int(argument)
        except (TypeError, ValueError): return "شناسه گروه نامعتبر است."
        row = _group_record(cfg, peer_id)
        if not row: return "گروه در فهرست نیست."
        await clear_flow(user_id)
        step_map = {
            "proxy_group_start": ("proxy_group_start_time", "زمان شروع را با قالب 24 ساعته بفرست؛ نمونه: 12:00"),
            "proxy_group_end": ("proxy_group_end_time", "زمان پایان را با قالب 24 ساعته بفرست؛ نمونه: 22:00"),
            "proxy_group_owner": ("proxy_group_owner_id", "آیدی عددی مالک گروه را بفرست؛ نمونه: 123456789"),
            "proxy_group_interval": ("proxy_group_interval_value", "فاصله انتشار را به دقیقه بفرست (از 1 تا 1440؛ یعنی 24 ساعت)."),
        }
        step, prompt = step_map[action]
        flows[user_id] = {"step": step, "peer_id": peer_id}
        await event.respond(prompt + "\nلغو: /cancel"); return None
    if action == "proxy_group_refresh":
        try: peer_id = int(argument)
        except (TypeError, ValueError): return "شناسه گروه نامعتبر است."
        try:
            await refresh_one_group(peer_id)
            save_state()
        except Exception as exc:
            return "به‌روزرسانی اطلاعات گروه انجام نشد: " + type(exc).__name__
        text, rows = proxy_group_detail_panel(engine, peer_id)
        await show(event, "🔄 اطلاعات گروه به‌روزرسانی شد.\n\n" + text, rows); return None
    if action == "proxy_finder":
        cfgf = PROXYFINDER.cfg() if PROXYFINDER else {}
        results = cfgf.get("results", [])
        last = time.strftime("%Y-%m-%d %H:%M", time.localtime(cfgf.get("last_scan", 0))) if cfgf.get("last_scan") else "هنوز اجرا نشده"
        owner_ready = get_owner_user_client() is not None
        text = ("🛰️ <b>کشف و آزمایش پروکسی‌ها</b>\n━━━━━━━━━━━━━━━━━━\n"
                f"اکانت جست‌وجو: {'🟢 اکانت مالک متصل' if owner_ready else '🔴 سشن مالک متصل نیست'}\n"
                f"پروکسی‌های ذخیره‌شده: {len(results)}\nمنابع تلگرامی ذخیره‌شده: {len(cfgf.get('sources', []))}\n"
                f"استخراج خودکار: هر {int(cfgf.get('scan_interval', 900)) // 60} دقیقه\nآخرین اجرا: {last}\n"
                f"اتصال خودکار به سلف‌ها: {'🟢 فعال' if cfgf.get('auto_connect_enabled', False) else '⚪ خاموش'}\n"
                "\nآزمایش فعلی، دسترسی TCP به میزبان و پورت را می‌سنجد؛ تضمین‌کنندهٔ کارکرد کامل پروتکل یا امنیت ارائه‌دهنده نیست.")
        if cfgf.get("last_error"):
            text += "\n\n⚠️ " + html.escape(cfgf["last_error"])
        text += "\n\n📣 پروکسی‌های برتر در همان <b>گزارش انتشار</b> قرار می‌گیرند؛ حداکثر ۱۰ مورد و با آزمایش مجدد پیش از هر انتشار."
        rows = [[Button.inline("🔎 جست‌وجو و آزمایش منابع", data=b"proxy_finder_scan")],
                [Button.inline("📚 نمایش کانال‌های ذخیره‌شده", data=b"proxy_finder_sources:0")],
                [Button.inline("📋 نمایش ۱۵ نتیجه برتر", data=b"proxy_finder_results")],
                [Button.inline("🔌 روشن/خاموش اتصال خودکار پروکسی به سلف‌ها", data=b"proxy_auto_global")],
                [Button.inline("🚀 V2Ray Finder | کانفیگ‌یاب خودکار", data=b"v2ray_finder")],
                [Button.inline("⚙️ تنظیمات انتشار گزارش", data=b"proxy_publish")],
                [Button.inline("🧹 پاک‌کردن نتایج", data=b"proxy_finder_clear")],
                [Button.inline("⬅️ ServiceWatch", data=b"proxy_menu")]]
        await show(event, text, rows); return None
    if action == "v2ray_finder":
        if V2RAYFINDER is None: return "ماژول V2Ray Finder آماده نیست."
        vcfg = V2RAYFINDER.cfg(); results = vcfg.get("results", [])
        good = sum(1 for x in results if x.get("status") == "TCP_OK")
        last = time.strftime("%Y-%m-%d %H:%M", time.localtime(vcfg.get("last_scan", 0))) if vcfg.get("last_scan") else "هنوز اجرا نشده"
        text = ("🚀 <b>V2Ray Finder | کانفیگ‌یاب خودکار</b>\n━━━━━━━━━━━━━━━━━━\n"
                f"وضعیت: {'🟢 فعال' if vcfg.get('enabled') else '🔴 خاموش'}\n"
                f"کانفیگ ذخیره‌شده: {len(results)} | TCP پاسخ‌گو: {good}\n"
                f"کانال‌های تلگرامی کشف‌شده: {len(vcfg.get('sources', []))}\n"
                f"بررسی خودکار: هر {vcfg.get('scan_interval', 3600)//60} دقیقه\nآخرین بررسی: {last}\n\n"
                "منابع: جست‌وجوی وب و کانال‌های عمومی تلگرام\n"
                "پروتکل‌ها: VLESS، VMess، Trojan و Shadowsocks\n"
                "⚠️ TCP_OK فقط پاسخ‌گویی پورت را نشان می‌دهد؛ اتصال واقعی پروتکل و امنیت ارائه‌دهنده تأیید نشده است.")
        if vcfg.get("last_error"): text += "\n\n⚠️ " + html.escape(vcfg["last_error"])
        rows = [[Button.inline("🔎 جست‌وجو و تست مجدد", data=b"v2ray_scan")],
                [Button.inline("📋 نمایش بهترین کانفیگ‌ها", data=b"v2ray_results")],
                [Button.inline("⏯ روشن/خاموش", data=b"v2ray_toggle")],
                [Button.inline("🧹 پاک‌کردن نتایج", data=b"v2ray_clear")],
                [Button.inline("⬅️ بازگشت به Proxy Finder", data=b"proxy_finder")]]
        await show(event, text, rows); return None
    if action == "v2ray_toggle":
        if V2RAYFINDER:
            V2RAYFINDER.cfg()["enabled"] = not V2RAYFINDER.cfg().get("enabled", True); save_state()
        return await proxy_owner_callback(event, user_id, "v2ray_finder", "", engine, state, owner_id, flows, clear_flow, show, save_state)
    if action == "v2ray_owned_add":
        await clear_flow(user_id)
        flows[user_id] = {"step": "v2ray_owned_config"}
        await event.respond("لینک کانفیگ سروری را که مالک آن هستی یا اجازه مدیریت آن را داری بفرست.\nپشتیبانی: VLESS / VMess / Trojan / Shadowsocks\nلغو: /cancel")
        return None
    if action == "v2ray_owned_results":
        owned = V2RAYFINDER.cfg().get("owned_configs", []) if V2RAYFINDER else []
        lines = ["🛡️ <b>کانفیگ‌های سرورهای تحت مدیریت مالک</b>", "━━━━━━━━━━━━━━━━━━"]
        for i, item in enumerate(owned[:20], 1):
            status = "🟢 TCP_OK" if item.get("status") == "TCP_OK" else "🔴 TCP ناموفق"
            ping = f"{float(item.get('latency_ms')):.1f} ms" if item.get("latency_ms") is not None else "—"
            lines.append(f"\n<b>{i}. {html.escape(item.get('scheme', 'V2RAY'))} · {status}</b> · {ping}")
            lines.append(f"<code>{html.escape(str(item.get('uri', ''))[:850])}</code>")
        if not owned: lines.append("هنوز کانفیگی توسط مالک ثبت نشده است.")
        await show(event, "\n".join(lines), [[Button.inline("🔄 بررسی مجدد", data=b"v2ray_scan")], [Button.inline("⬅️ بازگشت", data=b"v2ray_finder")]])
        return None
    if action == "v2ray_owned_clear":
        if V2RAYFINDER: V2RAYFINDER.cfg()["owned_configs"] = []; save_state()
        await show(event, "✅ کانفیگ‌های ثبت‌شده مالک پاک شدند.", [[Button.inline("⬅️ بازگشت", data=b"v2ray_finder")]])
        return None
    if action == "v2ray_scan":
        if V2RAYFINDER is None: return "ماژول V2Ray Finder آماده نیست."
        await event.answer("در حال جست‌وجوی وب و کانال‌های عمومی و آزمایش کانفیگ‌ها…", alert=False)
        result = await V2RAYFINDER.scan(); save_state(); vcfg = V2RAYFINDER.cfg()
        if result.get("busy"): note = "⏳ یک اسکن دیگر در حال اجراست."
        else: note = (f"✅ اسکن تمام شد\nکانفیگ‌های کشف‌شده: {result.get('found', 0)}\n"
                      f"پاسخ‌گو از نظر TCP: {result.get('tested', 0)}\n"
                      f"از تلگرام: {result.get('telegram', 0)} | از وب: {result.get('web', 0)}\n"
                      f"کانال‌های کشف‌شده: {result.get('sources', 0)}")
        if vcfg.get("last_error"): note += "\n⚠️ " + html.escape(vcfg["last_error"])
        await show(event, note, [[Button.inline("📋 نتایج", data=b"v2ray_results")], [Button.inline("⬅️ بازگشت", data=b"v2ray_finder")]])
        return None
    if action == "v2ray_results":
        items = V2RAYFINDER.cfg().get("results", []) if V2RAYFINDER else []
        items = sorted(items, key=lambda x: (x.get("status") != "TCP_OK", x.get("latency_ms") or 999999))[:12]
        lines = ["📋 <b>بهترین کانفیگ‌های کشف‌شده</b>", "━━━━━━━━━━━━━━━━━━"]
        for i, item in enumerate(items, 1):
            status = "🟢 TCP_OK" if item.get("status") == "TCP_OK" else "🔴 TCP ناموفق"
            ping = f"{float(item.get('latency_ms')):.1f} ms" if item.get("latency_ms") is not None else "—"
            lines.extend([f"\n<b>{i}. {html.escape(item.get('scheme', 'V2RAY'))} · {status}</b> · {ping}",
                          f"<code>{html.escape(str(item.get('uri', ''))[:900])}</code>",
                          f"منبع: {html.escape(str(item.get('source', 'عمومی'))[:100])}"])
        if not items: lines.append("هنوز کانفیگی پیدا نشده؛ اسکن را اجرا کن.")
        lines.append("\n⚠️ از کانفیگ ناشناس برای اطلاعات حساس استفاده نکن؛ TCP_OK به معنی امن یا کاملاً عملیاتی بودن نیست.")
        await show(event, "\n".join(lines), [[Button.inline("🔄 اسکن دوباره", data=b"v2ray_scan")], [Button.inline("⬅️ بازگشت", data=b"v2ray_finder")]])
        return None
    if action == "v2ray_clear":
        if V2RAYFINDER: V2RAYFINDER.cfg()["results"] = []; V2RAYFINDER.cfg()["published_keys"] = []; save_state()
        await show(event, "✅ نتایج V2Ray پاک شدند.", [[Button.inline("⬅️ بازگشت", data=b"v2ray_finder")]])
        return None

    if action == "proxy_finder_scan":
        if PROXYFINDER is None:
            return "ماژول کشف پروکسی آماده نیست."
        await event.answer("در حال جست‌وجو با اکانت مالک و آزمایش اتصال‌ها…", alert=False)
        result = await PROXYFINDER.scan()
        if PROXYFINDER.cfg().get("auto_connect_enabled", False):
            auto_result = await apply_auto_proxy_settings_to_accounts()
            result["auto_proxy_applied"] = auto_result.get("applied", 0)
            result["auto_proxy_failed"] = auto_result.get("failed", 0)
        save_state()
        cfgf = PROXYFINDER.cfg()
        note = ("⏳ یک جست‌وجوی دیگر در حال اجراست." if result.get("busy") else
                f"✅ بررسی تمام شد\nموارد بررسی‌شده: {result.get('found', 0)}\nپاسخ‌گو از نظر TCP: {result.get('tested', 0)}\n"
                f"از تلگرام: {result.get('telegram', 0)} | از وب: {result.get('web', 0)}\nکانال‌های ذخیره‌شده: {result.get('sources', len(cfgf.get('sources', [])))}\n"
                f"اکانت‌های متصل‌شده با پروکسی: {result.get('auto_proxy_applied', 0)} | خطا: {result.get('auto_proxy_failed', 0)}")
        if cfgf.get("last_error"):
            note += "\n⚠️ " + html.escape(cfgf["last_error"])
        await show(event, note, [[Button.inline("📋 نتایج", data=b"proxy_finder_results")], [Button.inline("⬅️ بازگشت", data=b"proxy_finder")]])
        return None
    if action == "proxy_finder_sources":
        sources = PROXYFINDER.cfg().get("sources", []) if PROXYFINDER else []
        try: page = max(0, int(argument or 0))
        except (TypeError, ValueError): page = 0
        page_size = 10
        max_page = max(0, (len(sources) - 1) // page_size)
        page = min(page, max_page)
        start = page * page_size
        visible = sources[start:start + page_size]
        lines = ["📚 <b>کانال‌های ذخیره‌شده برای استخراج پروکسی</b>", "━━━━━━━━━━━━━━━━━━",
                 f"مجموع منابع: <b>{len(sources)}</b> · صفحه {page + 1} از {max_page + 1}", ""]
        for i, source in enumerate(visible, start + 1):
            username = str(source.get("username", "")).lstrip("@")
            title = html.escape(str(source.get("title") or username or source.get("id")))
            link = f"https://t.me/{urllib.parse.quote(username)}" if username else ""
            lines.append(f"{i}. <b>{title}</b>" + (f' — <a href="{html.escape(link, quote=True)}">بازکردن</a>' if link else ""))
        if not sources:
            lines.append("هنوز کانالی کشف نشده است؛ جست‌وجو را اجرا کن.")
        nav = []
        if page > 0: nav.append(Button.inline("⬅️ قبلی", data=f"proxy_finder_sources:{page-1}".encode()))
        if page < max_page: nav.append(Button.inline("بعدی ➡️", data=f"proxy_finder_sources:{page+1}".encode()))
        buttons = [nav] if nav else []
        buttons.extend([[Button.inline("🔄 جست‌وجوی دوباره", data=b"proxy_finder_scan")],
                        [Button.inline("⬅️ بازگشت", data=b"proxy_finder")]])
        await show(event, "\n".join(lines), buttons)
        return None
    if action == "proxy_finder_results":
        items = PROXYFINDER.cfg().get("results", []) if PROXYFINDER else []
        lines = ["🛰️ <b>پروکسی‌های دارای پاسخ TCP</b>", "━━━━━━━━━━━━━━━━━━"]
        for i, item in enumerate(items[:15], 1):
            endpoint = f"{item['host']}:{item['port']}"
            lines.append(f"{i}. <b>{item['type']}</b> — <code>{html.escape(endpoint)}</code> — {float(item['latency_ms']):.1f} ms")
            if item.get("type") == "MTProto" and item.get("secret"):
                lines.append("   رمز: <code>" + html.escape(str(item["secret"])[:120]) + "</code>")
            elif item.get("type") == "SOCKS5":
                lines.append("   نام کاربری: <code>" + html.escape(str(item.get("username") or "—")) + "</code> | رمز: <code>" + html.escape(str(item.get("password") or "—")) + "</code>")
            lines.append(f'   <a href="{html.escape(PROXYFINDER.connection_url(item), quote=True)}">لینک اتصال</a>')
        if not items:
            lines.append("هنوز نتیجه‌ای نیست؛ ابتدا جست‌وجو را اجرا کن.")
        lines.append("\n⚠️ TCP_OK فقط یعنی پورت پاسخ داده؛ کیفیت، پایداری، حریم خصوصی و کارکرد واقعی پروکسی تأیید نشده است.")
        await show(event, "\n".join(lines), [[Button.inline("🔄 جست‌وجوی دوباره", data=b"proxy_finder_scan")], [Button.inline("⬅️ بازگشت", data=b"proxy_finder")]])
        return None
    if action in ("proxy_finder_publish_now", "proxy_finder_publish_toggle", "proxy_finder_publish_interval"):
        await show(event, "📣 انتشار پروکسی‌ها از این پس همراه گزارش اصلی انجام می‌شود. برای تنظیم مقصدها و زمان‌بندی، وارد بخش انتشار گزارش شو.",
                   [[Button.inline("⚙️ تنظیمات انتشار گزارش", data=b"proxy_publish")],
                    [Button.inline("⬅️ بازگشت", data=b"proxy_finder")]])
        return None
    if action == "proxy_finder_clear":
        if PROXYFINDER:
            PROXYFINDER.cfg()["results"] = []
            save_state()
        await show(event, "✅ نتایج پاک شد.", [[Button.inline("⬅️ بازگشت", data=b"proxy_finder")]])
        return None
    if action == "proxy_scan":
        await event.answer("در حال بررسی وب‌سایت‌ها و کانال‌های ثبت‌شده…")
        result = await engine.scan(notify=False)
        save_state()
        if result.get("busy"):
            await show(event, "یک بررسی دیگر در حال اجراست.", [[Button.inline("⬅️ بازگشت", data=b"proxy_menu")]])
        else:
            text, rows = proxy_main_menu(engine)
            await show(event, f"✅ بررسی تمام شد\nکل منابع: {result['total']}\n🟢 سالم: {result['up']}\n🔴 خطادار: {result['down']}\n🔄 تغییر وضعیت: {result['changed']}\n\n" + text, rows)
        return None
    if action == "proxy_best":
        text, rows = proxy_best_panel(engine); await show(event, text, rows); return None
    if action == "proxy_history":
        history = engine.history(15)
        lines = ["📜 <b>تاریخچه بررسی منابع</b>", "━━━━━━━━━━━━━━━━━━"]
        if not history:
            lines.append("هنوز بررسی ثبت نشده است.")
        for row in history:
            dt = time.strftime("%Y-%m-%d %H:%M:%S", time.localtime(row["checked_at"]))
            kind = "وب‌سایت" if row["kind"] == "website" else "تلگرام"
            ms = f"{row['latency_ms']:.1f} ms" if row["latency_ms"] is not None else "—"
            lines.append(f"\n{html.escape(row['title'])}\n{kind} | {row['status']} | {ms}\n{html.escape(row['detail'])}\n{dt}")
        await show(event, "\n".join(lines), [[Button.inline("⬅️ ServiceWatch", data=b"proxy_menu")]])
        return None
    if action == "proxy_sources":
        try: page = int(argument or 0)
        except (TypeError, ValueError): page = 0
        text, rows = proxy_sources_panel(engine, page); await show(event, text, rows); return None
    if action in ("proxy_discover_fa", "proxy_discover_auto"):
        await event.answer("در حال کشف منابع عمومی فارسی و بین‌المللیِ وضعیت سرویس‌ها…", alert=False)
        result = await engine.discover_public_status_sources()
        save_state()
        text, rows = proxy_sources_panel(engine)
        note = (
            f"🌍 کشف خودکار تمام شد\nنتایج واجد شرایط: {result['found']}\n"
            f"منابع تازه اضافه‌شده: {result['added']}\n"
            f"🌐 وب‌سایت‌ها: {result.get('websites', 0)} | 📣 تلگرام: {result.get('telegram', 0)}\n"
            "جست‌وجو شامل عبارت‌های فارسی و انگلیسی است؛ فقط منابع اطلاع‌رسانی وضعیت سرویس‌ها ثبت می‌شوند.\n\n"
        )
        await show(event, note + text, rows)
        return None
    if action == "proxy_discover":
        result = await engine.scan(notify=False); save_state()
        text, rows = proxy_sources_panel(engine)
        await show(event, f"✅ بررسی منابع انجام شد: سالم {result.get('up', 0)} | خطادار {result.get('down', 0)}\n\n" + text, rows)
        return None
    if action == "proxy_addsource":
        await clear_flow(user_id)
        flows[user_id] = {"step": "proxyhunter_add_source"}
        await event.respond("🌐 آدرس کامل وب‌سایت تحت مدیریتت را بفرست؛ نمونه: https://status.example.com\nفقط HTTP/HTTPS عمومی پذیرفته می‌شود.\nلغو: /cancel")
        return None
    if action == "proxy_addtelegram":
        await clear_flow(user_id)
        flows[user_id] = {"step": "proxyhunter_add_telegram"}
        await event.respond("📣 آیدی کانال یا گروه تلگرامی که ربات به آن دسترسی دارد را بفرست؛ نمونه: @my_channel یا -1001234567890\nبرای کانال خصوصی، ابتدا ربات را به آن اضافه کن.\nلغو: /cancel")
        return None
    if action == "proxy_delsource":
        try: removed = engine.remove_source(int(argument))
        except Exception: return "شماره منبع نامعتبر است."
        save_state(); text, rows = proxy_sources_panel(engine)
        await show(event, f"✅ منبع حذف شد: {html.escape(str(removed.get('title') or removed['value']))}\n\n" + text, rows); return None
    if action == "proxy_toggle":
        cfg["enabled"] = not cfg["enabled"]; state["servicewatch"] = cfg; save_state()
        text, rows = proxy_main_menu(engine); await show(event, text, rows); return None
    if action == "proxy_notify":
        cfg["notify"] = not cfg["notify"]; state["servicewatch"] = cfg; save_state()
        text, rows = proxy_settings_panel(engine); await show(event, text, rows); return None
    if action == "proxy_interval":
        try: value = int(argument)
        except (TypeError, ValueError): return "فاصله بررسی نامعتبر است."
        if value not in (60, 300, 600, 900, 1800, 3600): return "این فاصله پشتیبانی نمی‌شود."
        cfg["interval"] = value; state["servicewatch"] = cfg; save_state()
        text, rows = proxy_settings_panel(engine); await show(event, "✅ فاصله بررسی ذخیره شد.\n\n" + text, rows); return None
    if action == "proxy_publish":
        text, rows = proxy_publish_panel(engine); await show(event, text, rows); return None
    if action == "proxy_publish_toggle":
        cfg["publish_enabled"] = not cfg.get("publish_enabled", False); state["servicewatch"] = cfg; save_state()
        text, rows = proxy_publish_panel(engine); await show(event, text, rows); return None
    if action == "proxy_publish_mode":
        if argument not in ("owner", "targets", "both"): return "حالت انتشار نامعتبر است."
        cfg["publish_mode"] = argument; state["servicewatch"] = cfg; save_state()
        text, rows = proxy_publish_panel(engine); await show(event, text, rows); return None
    if action == "proxy_publish_interval":
        try: value = int(argument)
        except (TypeError, ValueError): return "فاصله انتشار نامعتبر است."
        if value not in (300, 600, 900, 1800): return "این فاصله پشتیبانی نمی‌شود."
        cfg["publish_interval"] = value; state["servicewatch"] = cfg; save_state()
        text, rows = proxy_publish_panel(engine); await show(event, text, rows); return None
    if action == "proxy_publish_add":
        await clear_flow(user_id); flows[user_id] = {"step": "proxyhunter_add_target"}
        await event.respond("📨 آیدی عددی یا آیدی عمومی کانال/گروه مقصد گزارش را بفرست؛ نمونه: @my_channel یا -1001234567890\nبرای مقصد خصوصی، ربات باید عضو باشد. برای سنجاق گزارش، ربات باید اجازه Pin داشته باشد.\nلغو: /cancel")
        return None
    if action == "proxy_publish_remove":
        try: idx = int(argument)
        except (TypeError, ValueError): return "شماره مقصد نامعتبر است."
        targets = cfg.get("publish_targets", [])
        if not 0 <= idx < len(targets): return "این مقصد وجود ندارد."
        removed = targets.pop(idx); state["servicewatch"] = cfg; save_state()
        text, rows = proxy_publish_panel(engine)
        await show(event, f"✅ مقصد حذف شد: {html.escape(str(removed.get('title') or removed['peer_id']))}\n\n" + text, rows); return None
    if action == "proxy_publish_now":
        await event.answer("در حال انتشار گزارش سلامت…")
        result = await engine.publish_best(force=True)
        if result.get("sent"):
            cfg["last_publish"] = time.time()
            cfg["owner_last_publish"] = cfg.get("owner_last_publish") or cfg["last_publish"]
        state["servicewatch"] = cfg; save_state()
        text, rows = proxy_publish_panel(engine)
        if result.get("reason") == "proxy_test_busy": note = "⏳ آزمایش پروکسی‌ها در حال اجراست؛ کمی بعد دوباره انتشار را بزن."
        elif result.get("reason") == "report_too_long": note = "⚠️ گزارش از محدودیت یک پیام تلگرام بیشتر شد؛ تعداد منابع پایش را کمتر کن."
        elif result.get("reason") == "no_destinations": note = "⚠️ مقصدی برای انتشار انتخاب نشده است."
        elif result.get("reason") == "not_due": note = "⏱ در حال حاضر هیچ مقصد فعالی در زمان‌بندی انتشار نیست."
        elif result.get("reason") == "no_new_items":
            note = ("⚠️ هیچ پروکسی یا کانفیگ پاسخ‌گوی قابل انتشار پیدا نشد؛ بنابراین پیامی ارسال نشد.\n"
                    f"مقصدهای واجد شرایط: {result.get('destinations_due', 0)}\n"
                    f"پروکسی‌های آزمایش‌شده: {result.get('proxy_tested', 0)}\n"
                    f"کانفیگ‌های آماده: {result.get('configs_included', 0)} | پروکسی‌های آماده: {result.get('proxies_included', 0)}\n"
                    "ابتدا از بخش Proxy Finder گزینه «جست‌وجو و آزمایش منابع» را اجرا کن.")
        else:
            note = (f"✅ مقصدهای ارسال موفق: {result['sent']}\n📨 پیام‌های ارسال‌شده: {result.get('chunks', 0)}\n"
                    f"📌 سنجاق موفق: {result['pinned']}\n⚠️ ارسال ناموفق: {result['failed']}\n"
                    f"📍 مقصدهای واجد شرایط: {result.get('destinations_due', 0)}\n"
                    f"🧩 کانفیگ‌ها: {result.get('configs_included', 0)} | پروکسی‌ها: {result.get('proxies_included', 0)}\n"
                    f"🧪 پروکسی‌های آزمایش‌شده: {result.get('proxy_tested', 0)}")
            if result.get("errors"):
                note += "\n\n<b>جزئیات خطا:</b>\n" + "\n".join(
                    f"• <code>{html.escape(str(item.get('peer_id')))}</code> — {html.escape(str(item.get('error', 'خطا'))[:220])}"
                    for item in result["errors"][:5]
                )
        await show(event, note + "\n\n" + text, rows); return None
    if action == "proxy_settings":
        text, rows = proxy_settings_panel(engine); await show(event, text, rows); return None
    return None


async def proxy_background_loop(engine, state, save_state):
    last_scan = 0.0
    while True:
        cfg = engine.cfg()
        now = time.time()
        if cfg.get("auto_discovery", True) and now - cfg.get("last_discovery", 0) >= 6 * 3600:
            try:
                discovery = await engine.discover_public_status_sources()
                if discovery.get("added"):
                    print("[SERVICEWATCH MULTILINGUAL DISCOVERY]", discovery)
            except Exception as exc:
                print("[SERVICEWATCH DISCOVERY ERROR]", type(exc).__name__)
        cfg = engine.cfg()
        now = time.time()
        if cfg["enabled"] and cfg["sources"] and now - last_scan >= cfg["interval"]:
            try:
                result = await engine.scan(notify=True)
                print("[SERVICEWATCH SCAN]", result)
            except Exception as exc:
                print("[SERVICEWATCH ERROR]", type(exc).__name__)
            last_scan = time.time()
        if V2RAYFINDER is not None:
            vcfg = V2RAYFINDER.cfg()
            if vcfg.get("enabled") and now - float(vcfg.get("last_auto_scan", 0) or 0) >= vcfg["scan_interval"]:
                try:
                    vresult = await V2RAYFINDER.scan()
                    print("[V2RAY FINDER AUTO SCAN]", vresult)
                except Exception as exc:
                    print("[V2RAY FINDER AUTO SCAN ERROR]", type(exc).__name__, str(exc)[:180])
                vcfg["last_auto_scan"] = int(time.time())

        if PROXYFINDER is not None:
            pfcfg = PROXYFINDER.cfg()
            now = time.time()
            if now - float(pfcfg.get("last_auto_scan", 0) or 0) >= pfcfg["scan_interval"]:
                try:
                    scan_result = await PROXYFINDER.scan()
                    print("[PROXY FINDER AUTO SCAN]", scan_result)
                    if PROXYFINDER.cfg().get("auto_connect_enabled", False):
                        auto_result = await apply_auto_proxy_settings_to_accounts()
                        if auto_result.get("applied") or auto_result.get("failed"):
                            print("[AUTO PROXY APPLY]", auto_result)
                except Exception as exc:
                    print("[PROXY FINDER AUTO SCAN ERROR]", type(exc).__name__, str(exc)[:200])
                pfcfg["last_auto_scan"] = int(time.time())

        cfg = engine.cfg()
        now = time.time()
        if cfg.get("publish_enabled"):
            try:
                result = await engine.publish_best()
                if result.get("sent") or result.get("failed") or result.get("reason") not in (None, "not_due"):
                    print("[SERVICEWATCH PUBLISH]", result)
            except Exception as exc:
                print("[SERVICEWATCH PUBLISH ERROR]", type(exc).__name__, str(exc)[:180])
        try:
            await evaluate_group_activity()
        except Exception as exc:
            print("[GROUP ACTIVITY EVALUATION ERROR]", type(exc).__name__)
        state["servicewatch"] = cfg
        save_state()
        await asyncio.sleep(15)


# =========================================================
# 1. TELEGRAM ACCOUNT  (از Environment Variable خوانده می‌شود)
# =========================================================

def need(name):

    """متغیر محیطی را می‌خواند؛ اگر نبود، فقط «اسم»‌های موجود را در لاگ چاپ می‌کند (نه مقدارها)."""

    value = os.environ.get(name)

    if value is None or not value.strip():

        # تحمل اشتباه‌های کوچک مثل فاصله‌ی اضافه یا حروف کوچک در اسم متغیر
        for key, item in os.environ.items():

            if key.strip().upper() == name and item.strip():
                return item.strip()

        names = sorted(
            key for key in os.environ
            if not key.startswith("RAILWAY_")
            and key not in ("PATH", "HOME", "HOSTNAME", "PWD", "LANG", "SHLVL", "_")
        )

        print(f"[ENV ERROR] متغیر {name} برای این سرویس پیدا نشد.")
        print("[ENV ERROR] اسم متغیرهای دیده‌شده در این سرویس:", names)

        raise SystemExit(f"متغیر {name} تنظیم نشده است.")

    return value.strip()


API_ID = int(need("API_ID"))
API_HASH = need("API_HASH")
BOT_TOKEN = need("BOT_TOKEN")
OWNER_ID = int(need("OWNER_ID"))  # آیدی عددی خودت
# یوزرنیم تو که در بخش «خرید سلف» به کاربر نشان داده می‌شود.
# برای عوض کردنش فقط همین خط را ویرایش کن (با @ یا بدون @).
OWNER_USERNAME = "@Arshia25a"
MAX_ACCOUNTS = int(os.environ.get("MAX_ACCOUNTS", "20"))

# کلید رمزنگاری Sessionها. ساخت: python -c "from cryptography.fernet import Fernet;print(Fernet.generate_key().decode())"
_session_key = need("SESSION_KEY").strip().strip('"').strip("'")

try:
    FERNET = Fernet(_session_key.encode())
except Exception:
    print(
        f"[ENV ERROR] SESSION_KEY نامعتبر است: طول مقدار = {len(_session_key)} "
        "(باید دقیقاً ۴۴ کاراکتر باشد و آخرش علامت = بیاید)."
    )
    raise SystemExit("SESSION_KEY نامعتبر است.")

if OWNER_USERNAME and not OWNER_USERNAME.startswith("@"):
    OWNER_USERNAME = "@" + OWNER_USERNAME

# مسیر Volume در Railway
# اگر در Railway یک Volume وصل باشد، همیشه از مسیر خودِ آن استفاده می‌شود
DATA_DIR = Path(
    os.environ.get("RAILWAY_VOLUME_MOUNT_PATH")
    or os.environ.get("DATA_DIR", "/data")
)
DATA_DIR.mkdir(parents=True, exist_ok=True)

# پشتیبانی وب: فایل‌ها روی Railway Volume نگهداری می‌شوند.
SUPPORT_MEDIA_DIR = DATA_DIR / "support_media"
SUPPORT_MEDIA_DIR.mkdir(parents=True, exist_ok=True)
WEBAPP_URL = os.environ.get("WEBAPP_URL", "").strip().rstrip("/")
SUPPORT_MAX_UPLOAD = int(os.environ.get("SUPPORT_MAX_UPLOAD", str(25 * 1024 * 1024)))



# =========================================================
# 2. CLIENTS
# =========================================================

# اکانت فعلی در هر Handler / Task (هر اکانت کاملاً مستقل است)
CUR = contextvars.ContextVar("current_account")

ACCOUNTS_DIR = DATA_DIR / "accounts"
ACCOUNTS_FILE = DATA_DIR / "accounts.json"
ACCOUNTS_DIR.mkdir(parents=True, exist_ok=True)

accounts_meta = {}   # id -> {"name", "user_id", "enabled", "expires_at", "created"}
accounts = {}        # id -> Account


class Account:
    """همه‌ی وضعیت‌های یک اکانت (کلاینت، تنظیمات، تسک‌ها، تاریخچه قیمت، ...)."""

    def __init__(self, account_id, client=None):

        self.id = account_id
        self.dir = ACCOUNTS_DIR / account_id
        self.dir.mkdir(parents=True, exist_ok=True)

        self.client = client

        self.authorized = False
        self.handlers_attached = False

        self.settings = {}
        self.tasks = {}
        self.locks = {}
        self.interval_events = {}
        self.printshop_events = {}
        self.printshop_locks = {}
        self.price_history = {}
        self.price_learning_state = {}
        self.battle_settings = {}
        self.battle_tasks = {}
        self.energy_tasks = {}
        self.word_tasks = {}
        self.printshop_tasks = {}
        self.game_data_lock = asyncio.Lock()
        self.challenge_bank_command_ids = set()
        self.challenge_bank_request_active = 0
        self.battle_settings_loaded = False

    @property
    def meta(self):

        return accounts_meta.get(self.id, {})

    def is_active(self):

        meta = self.meta

        if STATE.get("global_off") or not meta.get("enabled", False):
            return False

        expires_at = meta.get("expires_at")

        return (not expires_at) or time.time() < expires_at

    def feature(self, name):

        """آیا این بخش از سلف برای این اکانت آزاد است؟ (مالک می‌تواند خاموشش کند)"""

        return bool(self.meta.get("features", {}).get(name, True))

    def stop_tasks(self):

        for group in (self.tasks, self.battle_tasks, self.energy_tasks, self.word_tasks, self.printshop_tasks):

            for task in list(group.values()):

                if not task.done():
                    task.cancel()


class _AccountDict:
    """دیکشنری‌ای که همیشه به اکانتِ فعلیِ همان Handler/Task اشاره می‌کند."""

    def __init__(self, attribute):

        self._attribute = attribute

    def _d(self):

        return getattr(CUR.get(), self._attribute)

    def __getitem__(self, key):
        return self._d()[key]

    def __setitem__(self, key, value):
        self._d()[key] = value

    def __contains__(self, key):
        return key in self._d()

    def __iter__(self):
        return iter(self._d())

    def __len__(self):
        return len(self._d())

    def __getattr__(self, name):
        return getattr(self._d(), name)


class _AccountClient:
    """کلاینت تلگرامِ اکانتِ فعلی؛ کدهای قبلی بدون تغییر از `client` استفاده می‌کنند."""

    def __getattr__(self, name):

        return getattr(CUR.get().client, name)


client = _AccountClient()

# ربات لاگین
bot = TelegramClient(
    str(DATA_DIR / "login_bot"),
    API_ID,
    API_HASH
)


# =========================================================
# 3. CONFIGURATION
# =========================================================

DEFAULT_SETTINGS = {
    "product": "نام محصول",
    "min_price": 300000,
    "warehouse_capacity": 350,   # حداقل موجودی انبار (این مقدار یا بیشتر)
    "interval": 1800,
    "check_mode": "both",        # both = انبار و قیمت | price = فقط قیمت | warehouse = فقط انبار
    "hourly": False,             # بررسی هر ساعت بر اساس وقت ایران
    "hourly_minute": 0,
    "energy": False,             # قابلیت «انرژی کافی نداری»
    "energy_delay": 20,          # دقیقه
    "energy_text": "انرژی 30",
    "timer_on": True,            # تایمر: هر N دقیقه
    "pre_on": False,             # قبل از ساعت (مثلاً X:59) فقط با شرط قیمت
    "pre_minute": 59,
    "w1_on": False, "w1_word": "", "w1_min": 300, "w1_max": 600,   # کلمه‌ی خودکار ۱
    "w2_on": False, "w2_word": "", "w2_min": 300, "w2_max": 600,   # سازگاری با نسخه‌های قدیمی
    "word_items": [],
    "group_enabled": True,
    "running": False,            # بعد از ری‌استارت/دیپلوی خودکار ادامه پیدا می‌کند
    "title": "",                  # اسم گروه (برای پنل)
    "printshop_enabled": False,
    "printshop_interval_min": 60,
    "printshop_target_rate": 0,
    "printshop_min_stock": 1,
    "printshop_capacity": 0,
    "printshop_last_check": 0,
    "printshop_next_check": 0,
    "printshop_last_status": "هنوز بررسی نشده",
}

settings = _AccountDict("settings")
tasks = _AccountDict("tasks")
locks = _AccountDict("locks")
interval_events = _AccountDict("interval_events")


def acc_file(name):

    return CUR.get().dir / name


def load_settings():

    account = CUR.get()
    config_file = acc_file("mafia_settings.json")

    if not config_file.exists():
        account.settings = {}
        return

    try:

        loaded = json.loads(
            config_file.read_text(encoding="utf-8")
        )

        account.settings = loaded if isinstance(loaded, dict) else {}

    except Exception as error:

        print("Config loading error:", repr(error))
        account.settings = {}


def save_settings():

    acc_file("mafia_settings.json").write_text(
        json.dumps(
            settings._d(),
            ensure_ascii=False,
            indent=4
        ),
        encoding="utf-8"
    )


def get_settings(chat_id):

    key = str(chat_id)

    if key not in settings:

        new_config = DEFAULT_SETTINGS.copy()
        new_config["word_items"] = []
        new_config["word_items_migrated"] = True
        settings[key] = new_config
        save_settings()

    else:

        current = settings[key]

        # مهاجرت: قبلاً «ساعتی» جایگزین تایمر بود؛ حالا مستقل‌اند
        if "timer_on" not in current and current.get("hourly"):
            current["timer_on"] = False

        for name, value in DEFAULT_SETTINGS.items():
            if name == "word_items":
                current.setdefault(name, [])
            else:
                current.setdefault(name, value)

    return settings[key]


def get_lock(chat_id):

    if chat_id not in locks:
        locks[chat_id] = asyncio.Lock()

    return locks[chat_id]


def get_interval_event(chat_id):

    if chat_id not in interval_events:
        interval_events[chat_id] = asyncio.Event()

    return interval_events[chat_id]


def get_printshop_event(chat_id):

    account = CUR.get()
    chat_id = int(chat_id)
    if chat_id not in account.printshop_events:
        account.printshop_events[chat_id] = asyncio.Event()
    return account.printshop_events[chat_id]


def get_printshop_lock(chat_id):

    account = CUR.get()
    chat_id = int(chat_id)
    if chat_id not in account.printshop_locks:
        account.printshop_locks[chat_id] = asyncio.Lock()
    return account.printshop_locks[chat_id]


# =========================================================
# PRINTSHOP AUTOMATION
# =========================================================

def printshop_number(text):
    """Extract the first integer from Persian/English formatted game text."""
    match = re.search(r"[0-9۰-۹٠-٩][0-9۰-۹٠-٩,٬٫.\s]*", normalize_digits(text or ""))
    if not match:
        return None
    digits = re.sub(r"\D", "", normalize_digits(match.group(0)))
    return int(digits) if digits else None


def printshop_rate(text):
    normalized = normalize_fa(text or "")
    match = re.search(r"نرخ\s*دلال\s*[:：]?\s*([0-9۰-۹٠-٩][0-9۰-۹٠-٩,٬٫.\s]*)", normalized)
    if not match:
        return None
    digits = re.sub(r"\D", "", normalize_digits(match.group(1)))
    return int(digits) if digits else None


def printshop_free_space(text):
    normalized = normalize_fa(text or "")
    match = re.search(r"فضای\s*خالی\s*[:：]?\s*([0-9۰-۹٠-٩][0-9۰-۹٠-٩,٬٫.\s]*)", normalized)
    if not match:
        return None
    digits = re.sub(r"\D", "", normalize_digits(match.group(1)))
    return int(digits) if digits else None


def printshop_stock(text):
    normalized = normalize_fa(text or "")
    match = re.search(r"انبار\s*[:：]?\s*([0-9۰-۹٠-٩][0-9۰-۹٠-٩,٬٫.\s]*)\s*از\s*([0-9۰-۹٠-٩][0-9۰-۹٠-٩,٬٫.\s]*)", normalized)
    if not match:
        return None
    values = []
    for part in match.groups():
        digits = re.sub(r"\D", "", normalize_digits(part))
        if not digits:
            return None
        values.append(int(digits))
    return tuple(values)


def printshop_rate_context(text):
    normalized = normalize_fa(text or "")
    status = re.search(r"وضعیت\s*[:：]\s*([^\n]+)", normalized)
    remaining = re.search(r"تغییر\s*نرخ\s*[:：]\s*([^\n]+)", normalized)
    recent = re.search(r"سه\s*نرخ\s*اخیر\s*[:：]\s*([^\n]+)", normalized)
    recent_values = []
    if recent:
        recent_values = [
            int(re.sub(r"\D", "", normalize_digits(item)))
            for item in re.findall(r"[0-9۰-۹٠-٩][0-9۰-۹٠-٩,٬٫.]*", recent.group(1))
        ]
    return {
        "status": status.group(1).strip() if status else "نامشخص",
        "remaining": remaining.group(1).strip() if remaining else "نامشخص",
        "recent": recent_values[-3:]
    }


def printshop_button_count(message):
    return sum(len(row) for row in (message.buttons or []))


def printshop_button_labels(message):
    return tuple(
        tuple(str(getattr(button, "text", "") or "") for button in row)
        for row in (message.buttons or [])
    )


def printshop_find_button(message, keywords=()):
    """Find the material-supply button by its visible caption; fallback to top-left."""
    for row_index, row in enumerate(message.buttons or []):
        for column_index, button in enumerate(row):
            label = normalize_fa(str(getattr(button, "text", "") or ""))
            if keywords and any(normalize_fa(word) in label for word in keywords):
                return row_index, column_index
    if message.buttons and message.buttons[0]:
        return 0, 0
    raise RuntimeError("دکمه سبز تأمین مواد اولیه در پیام چاپخانه پیدا نشد.")


async def wait_printshop_update(chat_id, after_id, predicate, timeout=45, check_recent=True):
    """Wait for a new/edit event; optionally ignore stale messages already in history."""
    loop = asyncio.get_running_loop()
    future = loop.create_future()

    def valid(message):
        if message is None or message.chat_id != chat_id:
            return False
        if int(message.id) < int(after_id):
            return False
        try:
            return bool(predicate(message))
        except Exception:
            return False

    async def check(event):
        if not future.done() and valid(event.message):
            future.set_result(event.message)

    new_builder = events.NewMessage(chats=chat_id)
    edit_builder = events.MessageEdited(chats=chat_id)
    client.add_event_handler(check, new_builder)
    client.add_event_handler(check, edit_builder)
    try:
        # Catch a reply/edit that arrived between the action and handler setup.
        if check_recent:
            recent = await client.get_messages(chat_id, limit=15)
            for item in recent:
                if valid(item):
                    future.set_result(item)
                    break
        return await asyncio.wait_for(future, timeout=timeout)
    finally:
        client.remove_event_handler(check, new_builder)
        client.remove_event_handler(check, edit_builder)


async def click_printshop_button(message, row, column, predicate, timeout=45):
    if not message.buttons or row >= len(message.buttons) or column >= len(message.buttons[row]):
        raise RuntimeError(f"دکمه موردنظر در پیام چاپخانه پیدا نشد (ردیف {row + 1}).")
    update_task = asyncio.create_task(
        wait_printshop_update(
            message.chat_id, message.id, predicate,
            timeout=timeout, check_recent=False
        )
    )
    await asyncio.sleep(0)
    try:
        await message.click(row, column)
        return await update_task
    except Exception:
        if not update_task.done():
            update_task.cancel()
        raise


async def _run_printshop_cycle_unlocked(chat_id, test=False):
    """Run the documented printshop navigation and validate rate/stock thresholds."""
    account = CUR.get()
    config = get_settings(chat_id)
    now = int(time.time())
    config["printshop_last_check"] = now
    config["printshop_next_check"] = (
        now + max(1, int(config.get("printshop_interval_min", 60))) * 60
        if config.get("printshop_enabled", False) else 0
    )
    save_settings()

    target_rate = int(config.get("printshop_target_rate", 0) or 0)
    min_stock = int(config.get("printshop_min_stock", 1) or 1)
    if target_rate <= 0:
        config["printshop_last_status"] = "نرخ هدف تنظیم نشده است"
        save_settings()
        await send_report(chat_id, "🖨 چاپخانه اجرا نشد؛ ابتدا نرخ هدف را در پنل مالک تنظیم کن.")
        return False

    try:
        command = await client.send_message(chat_id, "چاپخانه")
        rate_message = await wait_printshop_update(
            chat_id, command.id,
            lambda m: (
                printshop_rate(m.raw_text or "") is not None
                and printshop_stock(m.raw_text or "") is not None
            ), timeout=60
        )
        rate = printshop_rate(rate_message.raw_text or "")
        initial_stock = printshop_stock(rate_message.raw_text or "")
        rate_context = printshop_rate_context(rate_message.raw_text or "")
        recent_text = " ← ".join(f"{value:,}" for value in rate_context["recent"]) or "نامشخص"
        await send_report(
            chat_id,
            f"🖨 نرخ دلال: {rate:,} | هدف: {target_rate:,}\n"
            f"وضعیت نرخ: {rate_context['status']}\n"
            f"زمان تا تغییر نرخ: {rate_context['remaining']}\n"
            f"سه نرخ اخیر: {recent_text}\n"
            f"موجودی اولیه: {initial_stock[0]:,} از {initial_stock[1]:,} "
            f"(حداقل لازم: {min_stock:,})"
        )
        initial_current_stock, initial_total_stock = initial_stock
        if rate < target_rate or initial_current_stock < min_stock:
            reasons = []
            if rate < target_rate:
                reasons.append(f"نرخ {rate:,} کمتر از هدف {target_rate:,}")
            if initial_current_stock < min_stock:
                reasons.append(
                    f"موجودی {initial_current_stock:,} کمتر از حداقل {min_stock:,}"
                )
            config["printshop_last_status"] = "شرط فروش برقرار نیست: " + "؛ ".join(reasons)
            save_settings()
            await send_report(
                chat_id,
                "⏳ چاپخانه ادامه پیدا نکرد؛ هر دو شرط باید برقرار باشند.\n"
                f"نرخ: {rate:,} / {target_rate:,}\n"
                f"موجودی: {initial_current_stock:,} / {min_stock:,}"
            )
            return False

        # Stage 1: sell to the broker using the green top-row button.
        if not rate_message.buttons or not rate_message.buttons[0]:
            raise RuntimeError("دکمه سبز فروش به دلال در ردیف اول پیام چاپخانه پیدا نشد.")

        sold_message = await click_printshop_button(
            rate_message, 0, 0,
            lambda m: (
                printshop_button_labels(m) != printshop_button_labels(rate_message)
                or (m.raw_text or "") != (rate_message.raw_text or "")
            ),
            timeout=60
        )

        # Material-supply workflow has been removed completely.
        # The printshop cycle now ends after the broker sale action.
        config["printshop_last_status"] = (
            f"شرایط فروش تأیید شد؛ نرخ {rate:,}/{target_rate:,} و "
            f"موجودی {initial_current_stock:,}/{initial_total_stock:,}. "
            "دکمه فروش به دلال زده شد؛ بخش تأمین مواد اولیه غیرفعال است."
        )
        save_settings()
        await send_report(
            chat_id,
            "🖨 نتیجه بررسی چاپخانه\\n"
            f"نرخ دلال: {rate:,} (هدف: {target_rate:,})\\n"
            f"وضعیت نرخ: {rate_context['status']} | تغییر بعدی: {rate_context['remaining']}\\n"
            f"سه نرخ اخیر: {recent_text}\\n"
            f"موجودی: {initial_current_stock:,} از {initial_total_stock:,} "
            f"(حداقل: {min_stock:,})\\n"
            "✅ هر دو شرط برقرار بود و دکمه فروش به دلال اجرا شد.\\n"
            "ℹ️ بخش تأمین مواد اولیه از چرخه چاپخانه حذف شده است."
        )
        return passed

    except asyncio.CancelledError:
        raise
    except Exception as error:
        config["printshop_last_status"] = f"خطا: {type(error).__name__}: {error}"
        save_settings()
        print("[PRINTSHOP ERROR]", repr(error))
        await send_report(chat_id, f"❌ خطا در چرخه چاپخانه: {type(error).__name__}: {error}")
        return False


async def run_printshop_cycle(chat_id, test=False):
    """Serialize scheduled and manual runs so two printshop flows cannot overlap."""
    lock = get_printshop_lock(chat_id)
    async with lock:
        return await _run_printshop_cycle_unlocked(chat_id, test=test)


async def printshop_loop(chat_id, skip_first=False):
    account = CUR.get()
    config = get_settings(chat_id)
    if not account.feature("printshop"):
        return
    if not skip_first:
        await run_printshop_cycle(chat_id)
    while True:
        event = get_printshop_event(chat_id)
        event.clear()
        config = get_settings(chat_id)
        if not config.get("group_enabled", True) or not config.get("printshop_enabled", False):
            return
        interval = max(1, int(config.get("printshop_interval_min", 60))) * 60
        config["printshop_next_check"] = int(time.time()) + interval
        save_settings()
        try:
            await asyncio.wait_for(event.wait(), timeout=interval)
            # A changed interval takes effect immediately, not after the old wait.
            continue
        except asyncio.TimeoutError:
            pass
        await run_printshop_cycle(chat_id)


# =========================================================
# 4. TEXT UTILITIES
# =========================================================

def normalize_digits(text):

    table = str.maketrans(
        "۰۱۲۳۴۵۶۷۸۹٠١٢٣٤٥٦٧٨٩",
        "01234567890123456789"
    )

    return str(text).translate(table)


def clean_number(value):

    value = normalize_digits(str(value))

    digits = re.sub(r"\D", "", value)

    if not digits:
        raise ValueError("عدد معتبر نیست.")

    return int(digits)


def get_warehouse(text):

    text = normalize_digits(text or "")

    match = re.search(
        r"انبار\s*:\s*([\d,٬]+)\s*/\s*([\d,٬]+)",
        text
    )

    if not match:
        return None

    return (
        clean_number(match.group(1)),
        clean_number(match.group(2))
    )


def get_price(text):

    text = normalize_digits(text or "")

    match = re.search(
        r"قیمت\s*الان\s*[:：]\s*`?([\d,٬،]+)",
        text
    )

    if not match:
        return None

    return clean_number(match.group(1))


def normalize_market_line(text):

    text = normalize_digits(text or "")

    for character in (
        "\u200e",
        "\u200f",
        "\u200b",
        "\ufeff",
        "\u2060"
    ):
        text = text.replace(character, "")

    return text.replace("*", "").replace("`", "").strip()


def get_market_product_price(text, product):

    wanted_product = normalize_market_line(
        product
    ).casefold()

    if not wanted_product:
        return None

    lines = [
        normalize_market_line(line)
        for line in (text or "").splitlines()
    ]

    for index, line in enumerate(lines):

        if wanted_product not in line.casefold():
            continue

        for following_line in lines[index + 1:]:

            if not following_line:
                continue

            return get_price(following_line)

        return None

    return None


# =========================================================
# 4.1. ADAPTIVE ONLINE PRICE LEARNING
# =========================================================

PRICE_HISTORY_LIMIT = 1000
PRICE_INTERVAL_SECONDS = 3600
PRICE_MIN_SAMPLE_GAP = 3300
PRICE_RETURN_LIMIT = 0.08

price_history = _AccountDict("price_history")
price_learning_state = _AccountDict("price_learning_state")


def load_price_history():

    account = CUR.get()
    history_file = acc_file("mafia_price_history.json")
    state_file = acc_file("mafia_price_learning_state.json")

    try:
        if history_file.exists():
            loaded = json.loads(history_file.read_text(encoding="utf-8"))
            account.price_history = loaded if isinstance(loaded, dict) else {}
        else:
            account.price_history = {}
    except Exception as error:
        print("[PRICE HISTORY LOAD ERROR]", repr(error))
        account.price_history = {}

    try:
        if state_file.exists():
            loaded = json.loads(state_file.read_text(encoding="utf-8"))
            account.price_learning_state = loaded if isinstance(loaded, dict) else {}
        else:
            account.price_learning_state = {}
    except Exception as error:
        print("[PRICE STATE LOAD ERROR]", repr(error))
        account.price_learning_state = {}


def save_price_history():

    path = acc_file("mafia_price_history.json")
    temporary = path.with_suffix(".tmp")
    temporary.write_text(
        json.dumps(price_history._d(), ensure_ascii=False, indent=2),
        encoding="utf-8"
    )
    temporary.replace(path)


def save_price_learning_state():

    path = acc_file("mafia_price_learning_state.json")
    temporary = path.with_suffix(".tmp")
    temporary.write_text(
        json.dumps(price_learning_state._d(), ensure_ascii=False, indent=2),
        encoding="utf-8"
    )
    temporary.replace(path)


def get_price_history_key(chat_id, product):

    return f"{chat_id}:{str(product).strip().casefold()}"


def _valid_price_records(records):

    result = []
    for item in records:
        try:
            timestamp = int(item["timestamp"])
            price = int(item["price"])
            if timestamp > 0 and price > 0:
                result.append({"timestamp": timestamp, "price": price})
        except (KeyError, TypeError, ValueError):
            continue
    result.sort(key=lambda item: item["timestamp"])
    return result


def _median(values):

    if not values:
        return 0.0
    ordered = sorted(values)
    middle = len(ordered) // 2
    if len(ordered) % 2:
        return ordered[middle]
    return (ordered[middle - 1] + ordered[middle]) / 2.0


def _candidate_returns(prices):

    """Return several deliberately conservative one-hour forecast candidates."""

    if len(prices) < 2:
        return {"ثبات قیمت": 0.0}

    returns = [
        math.log(prices[index] / prices[index - 1])
        for index in range(1, len(prices))
        if prices[index - 1] > 0 and prices[index] > 0
    ]

    if not returns:
        return {"ثبات قیمت": 0.0}

    recent3 = returns[-3:]
    recent5 = returns[-5:]

    # Exponentially weighted recent movement.
    ewma = returns[0]
    alpha = 0.45
    for value in returns[1:]:
        ewma = alpha * value + (1.0 - alpha) * ewma

    # Robust short trend from the latest price levels.
    trend = 0.0
    if len(prices) >= 3:
        log_prices = [math.log(value) for value in prices[-8:]]
        x_mean = (len(log_prices) - 1) / 2.0
        y_mean = sum(log_prices) / len(log_prices)
        denominator = sum((i - x_mean) ** 2 for i in range(len(log_prices)))
        if denominator:
            trend = sum(
                (i - x_mean) * (value - y_mean)
                for i, value in enumerate(log_prices)
            ) / denominator

    return {
        "ثبات قیمت": 0.0,
        "میانه تغییرات اخیر": 0.60 * _median(recent5),
        "میانگین کوتاه‌مدت": 0.45 * (sum(recent3) / len(recent3)),
        "میانگین نمایی": 0.60 * ewma,
        "روند خطی تعدیل‌شده": 0.50 * trend,
    }


def _adaptive_forecast_return(prices):

    candidates = _candidate_returns(prices)
    names = list(candidates)

    # Walk-forward validation: each historical point is predicted only
    # from observations that would have been available at that time.
    errors = {name: [] for name in names}
    if len(prices) >= 5:
        for end in range(3, len(prices)):
            historical = prices[:end]
            actual_return = math.log(prices[end] / prices[end - 1])
            historical_candidates = _candidate_returns(historical)
            for name in names:
                predicted = historical_candidates.get(name, 0.0)
                errors[name].append(abs(predicted - actual_return))

    if any(errors.values()):
        # Lower historical error earns more weight; smoothing prevents
        # a single lucky forecast from dominating the ensemble.
        inverse = {
            name: 1.0 / (0.005 + (sum(values) / len(values) if values else 0.03))
            for name, values in errors.items()
        }
        total = sum(inverse.values()) or 1.0
        weights = {name: value / total for name, value in inverse.items()}
    else:
        weights = {name: 1.0 / len(names) for name in names}

    forecast = sum(candidates[name] * weights[name] for name in names)
    forecast = max(-PRICE_RETURN_LIMIT, min(PRICE_RETURN_LIMIT, forecast))

    all_errors = [value for values in errors.values() for value in values]
    validation_error = (sum(all_errors) / len(all_errors)) if all_errors else None

    return forecast, weights, validation_error


def predict_product_price_one_hour(chat_id, product, interval_seconds=3600):

    key = get_price_history_key(chat_id, product)
    records = _valid_price_records(price_history.get(key, []))
    prices = [item["price"] for item in records]

    if not prices:
        return {"ready": False, "samples": 0, "required": 1}

    current_price = prices[-1]
    predicted_return, weights, validation_error = _adaptive_forecast_return(prices)
    predicted_price = max(1, round(current_price * math.exp(predicted_return)))
    change_percent = ((predicted_price / current_price) - 1.0) * 100.0

    if change_percent > 0.15:
        trend = "صعودی"
    elif change_percent < -0.15:
        trend = "نزولی"
    else:
        trend = "تقریباً ثابت"

    if len(prices) == 1:
        confidence = "آغاز یادگیری؛ داده قبلی وجود ندارد"
    elif validation_error is None:
        confidence = "در حال یادگیری"
    elif validation_error < 0.01:
        confidence = "خطای تاریخی کم"
    elif validation_error < 0.03:
        confidence = "خطای تاریخی متوسط"
    else:
        confidence = "خطای تاریخی زیاد"

    return {
        "ready": True,
        "current": current_price,
        "predicted": predicted_price,
        "change_percent": change_percent,
        "trend": trend,
        "confidence": confidence,
        "samples": len(prices),
        "forecast_steps": 1,
        "weights": weights,
        "validation_error": validation_error,
    }


def format_price_prediction(chat_id, product, interval_seconds=3600):

    result = predict_product_price_one_hour(chat_id, product, interval_seconds)
    if not result["ready"]:
        return "🧠 مغز یادگیرنده قیمت\n━━━━━━━━━━━━━━━━━━\nهنوز اولین قیمت ثبت نشده است؛ با اولین بررسی واقعی، پیش‌بینی آغاز می‌شود."

    change_sign = "+" if result["change_percent"] >= 0 else ""
    return (
        "🧠 پیش‌بینی تطبیقی قیمت\n"
        "━━━━━━━━━━━━━━━━━━\n"
        f"محصول: {product}\n"
        f"قیمت مبنا: {result['current']:,}\n"
        f"پیش‌بینی یک ساعت آینده: {result['predicted']:,}\n"
        f"تغییر احتمالی: {change_sign}{result['change_percent']:.2f}%\n"
        f"روند تخمینی: {result['trend']}\n"
        f"وضعیت یادگیری: {result['confidence']}\n"
        f"نمونه‌های ساعتی: {result['samples']}\n"
        "مدل با خطاهای قبلی وزن پیش‌بینی‌کننده‌ها را تنظیم می‌کند.\n"
        "⚠️ پیش‌بینی تخمینی است و تضمین قیمت واقعی نیست."
    )


def update_price_learning_and_report(chat_id, product, price):

    """Score the due one-hour forecast, learn from the new hourly point,
    create the next forecast, persist everything, and return a DM report."""

    key = get_price_history_key(chat_id, product)
    now = int(time.time())
    records = _valid_price_records(price_history.get(key, []))
    state = price_learning_state.setdefault(key, {"pending": None, "evaluations": []})
    pending = state.get("pending")
    accuracy_text = "هنوز پیش‌بینی قبلی به افق یک‌ساعته نرسیده است."

    if pending and now >= int(pending.get("target_timestamp", now + 1)):
        predicted = int(pending.get("predicted_price", price))
        actual = int(price)
        accuracy = max(0.0, 100.0 * (1.0 - abs(predicted - actual) / max(actual, 1)))
        evaluation = {
            "timestamp": now,
            "predicted": predicted,
            "actual": actual,
            "accuracy": round(accuracy, 4),
            "absolute_error": abs(predicted - actual),
        }
        state.setdefault("evaluations", []).append(evaluation)
        state["evaluations"] = state["evaluations"][-500:]
        state["pending"] = None
        accuracy_text = (
            "📊 ارزیابی پیش‌بینی یک ساعت قبل\n"
            f"پیش‌بینی قبلی: {predicted:,}\n"
            f"قیمت واقعی: {actual:,}\n"
            f"درصد نزدیکی: {accuracy:.2f}%\n"
            f"اختلاف قیمت: {abs(predicted - actual):,}"
        )

    # The game price is hourly. Ignore repeated polling within the same hour
    # so 30-minute checks do not train the model on duplicate observations.
    should_add = (
        not records
        or now - records[-1]["timestamp"] >= PRICE_MIN_SAMPLE_GAP
    )

    # Migrate gracefully from the previous script version: if old history
    # exists but no pending forecast was saved, start forecasting immediately.
    if not pending and records and not should_add:
        result = predict_product_price_one_hour(chat_id, product, 3600)
        predicted = result["predicted"] if result["ready"] else int(price)
        state["pending"] = {
            "issued_timestamp": now,
            "target_timestamp": now + PRICE_INTERVAL_SECONDS,
            "base_price": int(price),
            "predicted_price": int(predicted),
        }
        save_price_learning_state()
        pending = state["pending"]

    if should_add:
        records.append({"timestamp": now, "price": int(price)})
        price_history[key] = records[-PRICE_HISTORY_LIMIT:]
        save_price_history()

        result = predict_product_price_one_hour(chat_id, product, 3600)
        predicted = result["predicted"] if result["ready"] else int(price)
        state["pending"] = {
            "issued_timestamp": now,
            "target_timestamp": now + PRICE_INTERVAL_SECONDS,
            "base_price": int(price),
            "predicted_price": int(predicted),
        }
        save_price_learning_state()

        return (
            f"{accuracy_text}\n\n"
            "🧠 پیش‌بینی جدید برای یک ساعت آینده\n"
            "━━━━━━━━━━━━━━━━━━\n"
            f"محصول: {product}\n"
            f"قیمت فعلی: {int(price):,}\n"
            f"پیش‌بینی یک ساعت آینده: {int(predicted):,}\n"
            f"تعداد نمونه‌های ساعتی: {len(price_history[key])}\n"
            "مدل پس از دریافت قیمت واقعی بعدی، درصد نزدیکی را محاسبه و وزن‌هایش را به‌روزرسانی می‌کند."
        )

    # If the next one-hour observation has not arrived yet, keep the existing
    # forecast intact rather than resetting its evaluation deadline.
    save_price_learning_state()
    return (
        f"🧠 پایش قیمت محصول: {product}\n"
        f"قیمت مشاهده‌شده فعلی: {int(price):,}\n"
        f"پیش‌بینی فعال برای موعد یک‌ساعته: {int((pending or {}).get('predicted_price', price)):,}\n"
        f"{accuracy_text}\n"
        "هنوز یک ساعت کامل از آخرین نمونه نگذشته؛ پیش‌بینی فعال تغییر داده نشد."
    )


# =========================================================
# 5. FACTORY MESSAGE DETECTION
# =========================================================

def is_factory_message(text):

    if not text:
        return False

    text = normalize_digits(text)

    patterns = [
        r"مدیر\s*:",
        r"انبار\s*:",
        r"نیرو\s*:",
        r"دستگاه\s*:",
        r"سرکارگر\s*:"
    ]

    matched = sum(
        bool(re.search(pattern, text))
        for pattern in patterns
    )

    return (
        bool(re.search(r"انبار\s*:", text))
        and matched >= 3
    )


async def send_factory_and_wait(chat_id, timeout=60):

    loop = asyncio.get_running_loop()
    future = loop.create_future()

    command_message = None

    async def check_factory(event):

        if future.done():
            return

        if command_message is None:
            return

        message = event.message

        if message.chat_id != chat_id:
            return

        if message.reply_to_msg_id != command_message.id:
            return

        text = message.raw_text or ""

        if not is_factory_message(text):
            return

        if not message.buttons:
            return

        print("[FACTORY] Valid direct reply detected")
        print("[FACTORY] Reply ID:", message.id)

        future.set_result(message)

    new_builder = events.NewMessage(chats=chat_id)
    edit_builder = events.MessageEdited(chats=chat_id)

    client.add_event_handler(check_factory, new_builder)
    client.add_event_handler(check_factory, edit_builder)

    try:

        print("[1] Sending factory command...")

        command_message = await client.send_message(
            chat_id,
            "کارخونه"
        )

        print("[1] Factory command ID:", command_message.id)
        print("[1] Waiting for direct reply...")

        result = await asyncio.wait_for(
            future,
            timeout=timeout
        )

        return result

    finally:

        client.remove_event_handler(
            check_factory,
            new_builder
        )

        client.remove_event_handler(
            check_factory,
            edit_builder
        )


# =========================================================
# 6. MARKET MESSAGE DETECTION
# =========================================================




async def wait_for_market(
    chat_id,
    product,
    factory_message_id,
    timeout=60
):

    loop = asyncio.get_running_loop()
    future = loop.create_future()

    def is_valid_market(message):

        text = message.raw_text or ""

        if get_market_product_price(text, product) is None:
            return False

        if not message.buttons:
            return False

        return True

    async def check_market(event):

        if future.done():
            return

        message = event.message

        if message.chat_id != chat_id:
            return

        if message.id < factory_message_id:
            return

        if not is_valid_market(message):
            return

        if future.done():
            return

        print("[MARKET] Valid market panel detected")
        print("[MARKET] Message ID:", message.id)

        future.set_result(message)

    new_builder = events.NewMessage(chats=chat_id)
    edit_builder = events.MessageEdited(chats=chat_id)

    client.add_event_handler(check_market, new_builder)
    client.add_event_handler(check_market, edit_builder)

    try:

        print("[4] Waiting for market panel...")

        recent_messages = await client.get_messages(
            chat_id,
            limit=20
        )

        for message in recent_messages:

            # اگر رویداد تلگرام قبلاً پیام را پیدا کرده،
            # دیگر Future را دوباره تکمیل نکن.
            if future.done():
                break

            if message.id < factory_message_id:
                continue

            if is_valid_market(message):

                if not future.done():

                    print("[MARKET] Existing market panel detected")
                    print("[MARKET] Message ID:", message.id)

                    future.set_result(message)

                break

        result = await asyncio.wait_for(
            future,
            timeout=timeout
        )

        return result

    finally:

        client.remove_event_handler(
            check_market,
            new_builder
        )

        client.remove_event_handler(
            check_market,
            edit_builder
        )



# =========================================================
# 7. BUTTON UTILITIES
# =========================================================

def flatten_buttons(message):

    result = []

    if not message.buttons:
        return result

    for row_index, row in enumerate(message.buttons):

        for column_index, button in enumerate(row):

            result.append(
                (row_index, column_index, button)
            )

    return result


async def click_market_button(message):

    if not message.buttons:
        raise RuntimeError(
            "پیام کارخانه هیچ دکمه‌ای ندارد."
        )

    # اولین ردیف، آخرین ستون
    row = 0
    column = len(message.buttons[0]) - 1

    button = message.buttons[row][column]

    print(
        "[3] Market button:",
        getattr(button, "text", "Unknown")
    )

    await message.click(row, column)

    print("[3] Market button clicked successfully")

async def click_final_button(message):

    buttons = flatten_buttons(message)

    if len(buttons) < 3:
        raise RuntimeError(
            "کمتر از سه دکمه در پنل بازار وجود دارد."
        )

    # دقیقاً همان روش نسخه اولیه
    row, column, button = buttons[-3]

    print(
        "[6] Final button:",
        getattr(button, "text", "Unknown")
    )

    await message.click(row, column)

    print("[6] Final button clicked successfully")



# =========================================================
# 8. FACTORY CYCLE
# =========================================================

async def run_cycle(chat_id, test=False, trigger="timer"):

    config = get_settings(chat_id)
    if not config.get("group_enabled", True):
        return False

    async with get_lock(chat_id):

        print("\n" + "=" * 45)
        print("NEW CYCLE")
        print("TEST MODE:", test)
        print("=" * 45)

        if test:

            await send_report(
                chat_id,
                "🧪 تست کامل شروع شد.\n"
                "شرط انبار و قیمت نادیده گرفته می‌شوند.\n"
                "توجه: کلیک نهایی هم انجام خواهد شد."
            )

        # ---------------------------------------------
        # STEP 1 - FACTORY
        # ---------------------------------------------

        print("\n[1] FACTORY")

        factory_message = await send_factory_and_wait(
            chat_id,
            timeout=60
        )

        print("[OK] Factory message received")

        # ---------------------------------------------
        # STEP 2 - WAREHOUSE
        # ---------------------------------------------

        print("\n[2] WAREHOUSE")

        check_mode = config.get("check_mode", "both")

        # قبل از ساعت (مثلاً X:59): به انبار کاری ندارد، فقط قیمت
        if trigger == "pre":
            check_mode = "price"

        print("TRIGGER:", trigger, "| MODE:", check_mode)
        needs_warehouse = check_mode in ("both", "warehouse")
        needs_price = check_mode in ("both", "price")

        warehouse = get_warehouse(
            factory_message.raw_text or ""
        )

        if warehouse is None:

            if needs_warehouse:

                raise RuntimeError(
                    "اطلاعات انبار قابل استخراج نیست."
                )

            current, maximum = 0, 0

        else:

            current, maximum = warehouse

        print(
            f"Warehouse: {current}/{maximum}"
        )

        if not test and needs_warehouse:

            required = config["warehouse_capacity"]

            # حداقل موجودی: اگر انبار این مقدار یا بیشتر بود
            if current < required:

                await send_report(
                    chat_id,
                    f"⏸ موجودی انبار به حداقل نرسیده است.\n"
                    f"مقدار فعلی: {current}/{maximum}\n"
                    f"حداقل موجودی: {required}\n"
                    f"{next_check_text(config)} دوباره بررسی می‌کنم."
                )

                return False

        # ---------------------------------------------
        # STEP 3 - OPEN MARKET
        # ---------------------------------------------

        print("\n[3] OPEN MARKET")

        await click_market_button(
            factory_message
        )

        # ---------------------------------------------
        # STEP 4 - FIND PRODUCT
        # ---------------------------------------------

        product = str(config["product"]).strip()

        if not product:

            raise RuntimeError(
                "نام محصول در تنظیمات خالی است."
            )

        print("\n[4] FIND PRODUCT:", product)

        market_message = await wait_for_market(
            chat_id=chat_id,
            product=product,
            factory_message_id=factory_message.id,
            timeout=60
        )

        # ---------------------------------------------
        # STEP 5 - CHECK PRICE
        # ---------------------------------------------

        print("\n[5] CHECK PRICE")

        price = get_market_product_price(
            market_message.raw_text or "",
            product
        )

        if price is None:

            raise RuntimeError(
                "قیمت محصول قابل تشخیص نیست."
            )

        print(
            f"Current price: {price:,}"
        )

        # Test runs do not pollute the model's training history.
        if not test and needs_price:

            minimum = config["min_price"]

            if price < minimum:

                await send_report(
                    chat_id,
                    f"⏸ قیمت مناسب نیست.\n"
                    f"قیمت فعلی: {price:,}\n"
                    f"حداقل قیمت: {minimum:,}\n"
                    f"{next_check_text(config)} بررسی می‌کنم."
                )

                return False

        # ---------------------------------------------
        # STEP 6 - FINAL BUTTON
        # ---------------------------------------------

        print("\n[6] FINAL BUTTON")

        await click_final_button(
            market_message
        )

        # ---------------------------------------------
        # RESULT
        # ---------------------------------------------

        if test:

            await send_report(
                chat_id,
                "🧪 مراحل تست اجرا شدند.\n"
                "کلیک نهایی نیز ارسال شد."
            )

        else:

            await send_report(
                chat_id,
                f"✅ عملیات انجام شد.\n"
                f"محصول: {product}\n"
                f"قیمت: {price:,}"
            )

        print("\nCYCLE COMPLETED")

        return True


# =========================================================
# 9. AUTOMATIC LOOP
# =========================================================

async def automatic_loop(chat_id, skip_first=False):

    print(
        f"[AUTO] Started for group {chat_id}"
    )

    if not CUR.get().feature("factory"):
        return

    timer_base = time.time()
    last_sale = 0.0

    # اولین بررسی بلافاصله بعد از /GO؛ بعد از ری‌استارت صبر می‌کند تا زمان‌بندی برسد
    trigger = None if skip_first else "first"

    while True:

        current_config = get_settings(chat_id)
        if not current_config.get("running", True) or not current_config.get("group_enabled", True):
            return

        if trigger is None:
            trigger = await wait_for_trigger(chat_id, timer_base)

        try:

            if trigger != "first" and time.time() - last_sale < 90:

                print("[AUTO] Skipped (just sold):", trigger)

            else:

                done = await run_cycle(
                    chat_id,
                    test=False,
                    trigger="timer" if trigger == "first" else trigger
                )

                if done:
                    last_sale = time.time()

        except asyncio.CancelledError:

            print("[AUTO] Stop requested")

            await send_report(
                chat_id,
                "⏹ مدیریت خودکار کارخانه متوقف شد."
            )

            raise

        except Exception as error:

            print(
                "[AUTO ERROR]",
                repr(error)
            )

            await send_report(
                chat_id,
                f"⚠️ خطا در اجرای عملیات:\n"
                f"{error}\n\n"
                f"در تلاش بعدی دوباره بررسی می‌کنم."
            )

        if trigger in ("first", "timer"):
            timer_base = time.time()

        trigger = None


# =========================================================
# 10. TEST
# =========================================================

async def test_once(chat_id):

    try:

        await run_cycle(
            chat_id,
            test=True
        )

    except asyncio.CancelledError:

        raise

    except Exception as error:

        print(
            "[TEST ERROR]",
            repr(error)
        )

        await send_report(
            chat_id,
            f"❌ تست ناموفق بود:\n{error}"
        )


# =========================================================
# COMMAND UTILITIES
# =========================================================

async def send_report(chat_id, message):

    try:

        await client.send_message(
            "me",
            f"📍 گروه: `{chat_id}`\n"
            f"━━━━━━━━━━━━━━━━━━\n\n"
            f"{message}"
        )

    except Exception as error:

        print(
            "[REPORT ERROR]",
            repr(error)
        )


def schedule_command_delete(event):

    async def delete_command():

        await asyncio.sleep(0.5)

        try:

            await event.delete()

        except Exception as error:

            print(
                "[COMMAND DELETE ERROR]",
                repr(error)
            )

    asyncio.create_task(delete_command())


# =========================================================
# 11. COMMAND HANDLER
# =========================================================

FACTORY_COMMANDS = {
    "/START", "/STOP", "/TEST", "/STATUS", "/PRODUCT", "/PRICE",
    "/CAPACITY", "/INTERVAL", "/MODE", "/HOURLY"
}

COMMAND_PATTERN = (
    r"(?i)^/(GO|OFF|TEST|INFO|P|MIN|CAP|TIME|HELP|START|STOP|STATUS|PRODUCT|PRICE|CAPACITY|INTERVAL|HOURLY|H|MODE|M|ENERGY|E|PANEL)(?:\s+.*)?$"
)


async def command_handler(event):

    if not event.is_group:
        return

    raw_text = (event.raw_text or "").strip()

    if not raw_text:
        return

    parts = raw_text.split(maxsplit=1)

    command = parts[0].upper()

    argument = (
        parts[1].strip()
        if len(parts) > 1
        else ""
    )

    aliases = {
        "/GO": "/START",
        "/OFF": "/STOP",
        "/INFO": "/STATUS",
        "/P": "/PRODUCT",
        "/MIN": "/PRICE",
        "/CAP": "/CAPACITY",
        "/TIME": "/INTERVAL",
        "/H": "/HOURLY",
        "/M": "/MODE",
        "/E": "/ENERGY"
    }

    command = aliases.get(command, command)

    valid_commands = {
        "/START",
        "/STOP",
        "/TEST",
        "/STATUS",
        "/PRODUCT",
        "/PRICE",
        "/CAPACITY",
        "/INTERVAL",
        "/HELP",
        "/HOURLY",
        "/MODE",
        "/ENERGY",
        "/PANEL"
    }

    if command not in valid_commands:
        return

    chat_id = event.chat_id

    schedule_command_delete(event)

    needed_account = CUR.get()

    if command in FACTORY_COMMANDS and not needed_account.feature("factory"):

        await send_report(chat_id, "⛔ بخش کارخونه برای اکانت تو غیرفعال است (توسط مالک).")
        return

    if command == "/ENERGY" and not (
        needed_account.feature("factory") or needed_account.feature("battle")
    ):

        await send_report(chat_id, "⛔ این بخش برای اکانت تو غیرفعال است (توسط مالک).")
        return

    config = get_settings(chat_id)
    if not config.get("group_enabled", True) and command != "/PANEL":
        return

    # -----------------------------------------------------
    # START
    # -----------------------------------------------------

    if command == "/START":

        task = tasks.get(chat_id)

        if task and not task.done():

            await send_report(
                chat_id,
                "⚠️ مدیریت خودکار از قبل فعال است."
            )

            return

        tasks[chat_id] = asyncio.create_task(
            automatic_loop(chat_id)
        )

        config["running"] = True
        save_settings()

        await send_report(
            chat_id,
            "🚀 مدیریت خودکار فعال شد."
        )

    # -----------------------------------------------------
    # STOP
    # -----------------------------------------------------

    elif command == "/STOP":

        was_running = bool(config.get("running")) or bool(tasks.get(chat_id) and not tasks[chat_id].done())
        await stop_factory_task(CUR.get(), chat_id, report=False)
        await send_report(
            chat_id,
            "⏹ مدیریت خودکار کارخانه متوقف شد." if was_running else "مدیریت خودکار فعال نبود."
        )

    # -----------------------------------------------------
    # TEST
    # -----------------------------------------------------

    elif command == "/TEST":

        task = tasks.get(chat_id)

        if task and not task.done():

            await send_report(
                chat_id,
                "⚠️ ابتدا /OFF را اجرا کن."
            )

            return

        tasks[chat_id] = asyncio.create_task(
            test_once(chat_id)
        )

        await send_report(
            chat_id,
            "🧪 تست کامل آغاز شد.\n"
            "توجه: این تست کلیک نهایی را هم انجام می‌دهد."
        )

    # -----------------------------------------------------
    # STATUS
    # -----------------------------------------------------

    elif command == "/STATUS":

        task = tasks.get(chat_id)

        running = (
            task is not None
            and not task.done()
        )

        await send_report(
            chat_id,
            f"📊 وضعیت: "
            f"{'فعال' if running else 'متوقف'}\n\n"
            f"محصول: {config['product']}\n"
            f"حداقل قیمت: {config['min_price']:,}\n"
            f"حداقل موجودی انبار: "
            f"{config['warehouse_capacity']}\n"
            f"حالت بررسی: {MODE_LABELS.get(config.get('check_mode', 'both'))}\n"
            f"زمان‌بندی: {schedule_text(config)}\n"
            f"قابلیت انرژی: "
            f"{'فعال' if config.get('energy') else 'خاموش'}"
        )

    # -----------------------------------------------------
    # PRODUCT
    # -----------------------------------------------------

    elif command == "/PRODUCT":

        if not argument:

            await send_report(
                chat_id,
                "فرمت صحیح:\n/P نام محصول"
            )

            return

        config["product"] = argument

        save_settings()

        await send_report(
            chat_id,
            f"✅ محصول تنظیم شد:\n{argument}"
        )

    # -----------------------------------------------------
    # PRICE
    # -----------------------------------------------------

    elif command == "/PRICE":

        try:

            value = clean_number(argument)

            if value < 0:
                raise ValueError

            config["min_price"] = value

            save_settings()

            await send_report(
                chat_id,
                f"✅ حداقل قیمت تنظیم شد:\n{value:,}"
            )

        except ValueError:

            await send_report(
                chat_id,
                "فرمت صحیح:\n/MIN 393400"
            )

    # -----------------------------------------------------
    # CAPACITY
    # -----------------------------------------------------

    elif command == "/CAPACITY":

        try:

            value = clean_number(argument)

            if value <= 0:
                raise ValueError

            config["warehouse_capacity"] = value

            save_settings()

            await send_report(
                chat_id,
                f"✅ حداقل موجودی انبار تنظیم شد:\n{value}"
            )

        except ValueError:

            await send_report(
                chat_id,
                "فرمت صحیح:\n/CAP 350"
            )

    # -----------------------------------------------------
    # INTERVAL
    # -----------------------------------------------------

    elif command == "/INTERVAL":

        try:

            value = clean_number(argument)

            if value <= 0:
                raise ValueError

            config["interval"] = value * 60

            save_settings()

            get_interval_event(chat_id).set()

            await send_report(
                chat_id,
                f"✅ فاصله بررسی تنظیم شد:\n"
                f"{value} دقیقه"
            )

        except ValueError:

            await send_report(
                chat_id,
                "فرمت صحیح:\n/TIME 30"
            )

    # -----------------------------------------------------
    # HELP
    # -----------------------------------------------------

    # -----------------------------------------------------
    # MODE  (1 = انبار و قیمت | 2 = فقط قیمت | 3 = فقط انبار)
    # -----------------------------------------------------

    elif command == "/MODE":

        choice = normalize_digits(argument).strip().lower()

        modes = {
            "1": "both", "both": "both", "هردو": "both",
            "2": "price", "price": "price", "قیمت": "price",
            "3": "warehouse", "warehouse": "warehouse", "انبار": "warehouse"
        }

        if choice not in modes:

            await send_report(
                chat_id,
                "فرمت صحیح:\n"
                "/MODE 1 ← توجه به انبار و قیمت\n"
                "/MODE 2 ← توجه فقط به قیمت\n"
                "/MODE 3 ← توجه فقط به انبار\n\n"
                f"حالت فعلی: {MODE_LABELS.get(config.get('check_mode', 'both'))}"
            )

            return

        config["check_mode"] = modes[choice]

        save_settings()

        await send_report(
            chat_id,
            f"✅ حالت بررسی تنظیم شد:\n{MODE_LABELS[modes[choice]]}"
        )

    # -----------------------------------------------------
    # HOURLY  (بررسی هر ساعت بر اساس وقت ایران)
    # -----------------------------------------------------

    elif command == "/HOURLY":

        parts_h = normalize_digits(argument).split()
        word = parts_h[0].lower() if parts_h else ""

        if word in ("on", "1", "روشن"):

            minute = 0

            if len(parts_h) > 1 and parts_h[1].isdigit():
                minute = min(59, int(parts_h[1]))

            config["hourly"] = True
            config["hourly_minute"] = minute
            config["timer_on"] = False

            save_settings()

            get_interval_event(chat_id).set()

            await send_report(
                chat_id,
                "✅ بررسی ساعتی فعال شد.\n"
                f"هر ساعت، دقیقه {minute:02d} به وقت ایران بررسی می‌کنم.\n"
                f"بررسی بعدی: {next_check_text(config)}"
            )

        elif word in ("off", "0", "خاموش"):

            config["hourly"] = False
            config["timer_on"] = True

            save_settings()

            get_interval_event(chat_id).set()

            await send_report(
                chat_id,
                "✅ بررسی ساعتی خاموش شد.\n"
                f"از حالا هر {config['interval'] // 60} دقیقه بررسی می‌کنم."
            )

        else:

            await send_report(
                chat_id,
                "فرمت صحیح:\n"
                "/H on ← هر ساعت (مثلاً 6:00 و 7:00 و ...) به وقت ایران\n"
                "/H on 5 ← هر ساعت در دقیقه ۵ (مثلاً 6:05 و 7:05)\n"
                "/H off ← خاموش\n\n"
                f"وضعیت فعلی: {schedule_text(config)}"
            )

    # -----------------------------------------------------
    # ENERGY  (انرژی کافی نداری -> بعد از N دقیقه متن)
    # -----------------------------------------------------

    elif command == "/ENERGY":

        text_e = normalize_digits(argument).strip()
        word = text_e.lower()
        match = re.match(r"^(\d+)\s+(.+)$", text_e)

        if word in ("on", "1", "روشن"):

            config["energy"] = True
            save_settings()

            await send_report(
                chat_id,
                "✅ قابلیت انرژی فعال شد.\n"
                f"اگر پیامی (در پاسخ به پیام خودت) شامل «{ENERGY_PHRASE}» ببینم، "
                f"بعد از {config['energy_delay']} دقیقه «{config['energy_text']}» می‌نویسم."
            )

        elif word in ("off", "0", "خاموش"):

            config["energy"] = False
            save_settings()

            await send_report(chat_id, "✅ قابلیت انرژی خاموش شد.")

        elif match:

            config["energy_delay"] = int(match.group(1))
            config["energy_text"] = match.group(2).strip()
            save_settings()

            await send_report(
                chat_id,
                "✅ تنظیم شد:\n"
                f"تاخیر: {config['energy_delay']} دقیقه\n"
                f"متن: {config['energy_text']}"
            )

        else:

            await send_report(
                chat_id,
                "فرمت صحیح:\n"
                "/E on ← روشن\n"
                "/E off ← خاموش\n"
                "/E 20 انرژی 30 ← تاخیر (دقیقه) و متن\n\n"
                f"وضعیت: {'فعال' if config.get('energy') else 'خاموش'}\n"
                f"تاخیر: {config['energy_delay']} دقیقه\n"
                f"متن: {config['energy_text']}"
            )

    # -----------------------------------------------------
    # PANEL  (پنل دکمه‌ای در پیوی ربات باز می‌شود)
    # -----------------------------------------------------

    elif command == "/PANEL":

        account = CUR.get()
        holder = account.meta.get("bot_user", OWNER_ID)

        try:

            chat = await event.get_chat()
            title = getattr(chat, "title", "") or ""

        except Exception:

            title = ""

        if title and config.get("title") != title:

            config["title"] = title
            save_settings()

        panel_text, rows = group_panel(account.id, str(chat_id))

        try:

            await bot.send_message(holder, panel_text, buttons=rows)

        except Exception as error:

            print("[PANEL SEND ERROR]", repr(error))

            await send_report(
                chat_id,
                "⚠️ نتوانستم پنل را در ربات بفرستم.\n"
                "ابتدا ربات را باز کن و /start بزن، بعد دوباره /panel را بنویس."
            )

    # -----------------------------------------------------
    # HELP
    # -----------------------------------------------------

    elif command == "/HELP":

        await send_report(
            chat_id,
            """
📋 راهنمای سلف
━━━━━━━━━━━━━━━━━━

⚙️ /panel
پنل تنظیمات با دکمه (داخل ربات باز می‌شود): حالت بررسی، حداقل انبار و قیمت، ساعت ایران، ریپلای، انرژی و ...

▶️ /GO ← شروع
⏹ /OFF ← توقف
📊 /INFO ← وضعیت

⚔️ Auto Battle
روی پیام شخص Reply کن و /N بزن (شروع)؛ /NX برای توقف.

همه‌ی گزارش‌ها در Saved Messages می‌آیند.
(دستورهای قدیمی مثل /MODE و /H و /E و /D هم هنوز کار می‌کنند.)
"""
        )


# =========================================================
# 12. AUTO BATTLE SYSTEM
# =========================================================

battle_settings = _AccountDict("battle_settings")
battle_tasks = _AccountDict("battle_tasks")


# ---------------------------------------------------------
# SETTINGS
# ---------------------------------------------------------

def load_battle_settings():

    account = CUR.get()

    if account.battle_settings_loaded:
        return

    account.battle_settings_loaded = True

    battle_file = acc_file("mafia_battle_settings.json")

    if not battle_file.exists():
        account.battle_settings = {}
        return

    try:

        data = json.loads(
            battle_file.read_text(
                encoding="utf-8"
            )
        )

        account.battle_settings = (
            data if isinstance(data, dict) else {}
        )

    except Exception as error:

        print("[BATTLE SETTINGS ERROR]", repr(error))
        account.battle_settings = {}


def save_battle_settings():

    acc_file("mafia_battle_settings.json").write_text(
        json.dumps(
            battle_settings._d(),
            ensure_ascii=False,
            indent=4
        ),
        encoding="utf-8"
    )


def get_battle_word(chat_id):

    load_battle_settings()

    return battle_settings.get(str(chat_id), {}).get(
        "word", ""
    )


def set_battle_word(chat_id, word):

    load_battle_settings()

    key = str(chat_id)

    if key not in battle_settings:
        battle_settings[key] = {}

    battle_settings[key]["word"] = word

    save_battle_settings()


async def ensure_user_entity(chat_id, user_id):

    """بعد از ری‌استارت، کش Telegram خالی است؛ شخص هدف را دوباره پیدا می‌کند."""

    try:

        await client.get_input_entity(user_id)
        return

    except Exception:

        pass

    info = battle_settings.get(str(chat_id), {}).get("info", {}).get(str(user_id), {})
    username = info.get("username")

    if username:

        try:

            await client.get_entity(username)
            return

        except Exception:

            pass

    try:

        async for participant in client.iter_participants(chat_id, limit=5000):

            if participant.id == user_id:
                return

    except Exception as error:

        print("[ENSURE ENTITY ERROR]", repr(error))


def get_battle_delay(chat_id):

    load_battle_settings()

    data = battle_settings.get(str(chat_id), {})

    low = int(data.get("delay_min", 360))
    high = int(data.get("delay_max", 600))

    if high <= low:
        return low

    # ثانیه‌ی تصادفی هم حفظ می‌شود
    return random.randint(low, high)


def set_battle_delay(chat_id, low, high):

    load_battle_settings()

    key = str(chat_id)

    if key not in battle_settings:
        battle_settings[key] = {}

    battle_settings[key]["delay_min"] = int(low)
    battle_settings[key]["delay_max"] = int(high)

    save_battle_settings()


def add_battle_target(chat_id, target_user_id, name=None, username=None):

    load_battle_settings()

    key = str(chat_id)

    if key not in battle_settings:
        battle_settings[key] = {}

    targets = battle_settings[key].setdefault("targets", [])

    if target_user_id not in targets:
        targets.append(target_user_id)

    if name or username:

        info = battle_settings[key].setdefault("info", {})
        info[str(target_user_id)] = {"name": name or "", "username": username or ""}

    save_battle_settings()


def remove_battle_target(chat_id, target_user_id):

    load_battle_settings()

    data = battle_settings.get(str(chat_id), {})

    targets = data.get("targets", [])

    if target_user_id in targets:

        targets.remove(target_user_id)
        save_battle_settings()


# ---------------------------------------------------------
# FIND LAST ACCOUNT MESSAGE
# ---------------------------------------------------------

async def get_last_account_message(
    chat_id,
    target_user_id,
    before_id=None
):

    await ensure_user_entity(chat_id, target_user_id)

    kwargs = {}

    if before_id is not None:
        kwargs["max_id"] = before_id

    async for message in client.iter_messages(
        chat_id,
        limit=100,
        from_user=target_user_id,
        **kwargs
    ):

        text = (message.raw_text or "").strip()

        if re.match(
            r"^/(?:N|NX|W|NSTOP|WORD)\b",
            text,
            re.IGNORECASE
        ):
            continue

        return message

    return None


# ---------------------------------------------------------
# EXTRACT WIN PERCENTAGE
# ---------------------------------------------------------

def get_battle_percentage(text):

    text = normalize_market_line(text or "")

    text = normalize_digits(text)

    match = re.search(
        r"برآورد\s*برد\s*[:：]\s*(\d{1,3})\s*(?:٪|%)?",
        text
    )

    if not match:
        return None

    percentage = int(match.group(1))

    if not 0 <= percentage <= 100:
        return None

    return percentage


# ---------------------------------------------------------
# WAIT FOR GAME REPLY
# ---------------------------------------------------------

async def wait_for_battle_reply(
    chat_id,
    sent_message_id,
    timeout=90
):

    loop = asyncio.get_running_loop()

    future = loop.create_future()

    async def check_reply(event):

        if future.done():
            return

        message = event.message

        if message.chat_id != chat_id:
            return

        if message.reply_to_msg_id != sent_message_id:
            return

        text = message.raw_text or ""

        # بازی گفته انرژی کافی نیست؛ این هم یک پاسخ معتبر است
        if ENERGY_PHRASE in normalize_fa(text):

            print("[BATTLE] Energy message detected")

            future.set_result(message)
            return

        percentage = get_battle_percentage(text)

        if percentage is None:
            return

        # A game reply is valid even when its action buttons are absent.
        # The battle loop will skip the click and continue on its normal timer.
        print("[BATTLE] Game reply detected")
        print("[BATTLE] Percentage:", percentage)

        future.set_result(message)

    new_builder = events.NewMessage(chats=chat_id)

    edit_builder = events.MessageEdited(chats=chat_id)

    client.add_event_handler(
        check_reply,
        new_builder
    )

    client.add_event_handler(
        check_reply,
        edit_builder
    )

    try:

        result = await asyncio.wait_for(
            future,
            timeout=timeout
        )

        return result

    finally:

        client.remove_event_handler(
            check_reply,
            new_builder
        )

        client.remove_event_handler(
            check_reply,
            edit_builder
        )


# ---------------------------------------------------------
# CLICK LEFT / RIGHT BUTTON
# ---------------------------------------------------------

async def click_battle_button(message, side):

    buttons = message.buttons

    if not buttons or len(buttons[0]) < 2:

        raise RuntimeError(
            "دکمه چپ و راست به‌صورت مجزا پیدا نشد."
        )

    if side == "LEFT":

        row = 0
        column = 0

    elif side == "RIGHT":

        row = 0
        column = len(buttons[0]) - 1

    else:

        raise ValueError("Invalid button side")

    button = buttons[row][column]

    print(
        "[BATTLE] Clicking:",
        side,
        getattr(button, "text", "Unknown")
    )

    await message.click(row, column)


# ---------------------------------------------------------
# ONE BATTLE CYCLE
# ---------------------------------------------------------

async def run_battle_cycle(
    chat_id,
    target_user_id,
    before_id=None
):

    word = get_battle_word(chat_id)

    if not word:

        raise RuntimeError(
            "ابتدا با دستور /W کلمه را تعیین کن."
        )

    last_message = await get_last_account_message(
        chat_id,
        target_user_id=target_user_id,
        before_id=before_id
    )

    if last_message is None:

        raise RuntimeError(
            "پیام قبلی اکانت فیک پیدا نشد."
        )

    print(
        "[BATTLE] Replying to message:",
        last_message.id
    )

    sent_message = await client.send_message(
        chat_id,
        word,
        reply_to=last_message.id
    )

    print("[BATTLE] Word sent:", word)

    game_message = await wait_for_battle_reply(
        chat_id,
        sent_message.id,
        timeout=90
    )

    if ENERGY_PHRASE in normalize_fa(game_message.raw_text or ""):

        return "ENERGY"

    # Missing or incomplete action buttons are not a battle failure.
    # Skip this action and let automatic_battle_loop wait for the next timer.
    buttons = game_message.buttons
    if not buttons or not buttons[0] or len(buttons[0]) < 2:
        print("[BATTLE] Action buttons unavailable; skipping click")
        return "NO_BUTTON"

    percentage = get_battle_percentage(
        game_message.raw_text or ""
    )

    if percentage is None:

        raise RuntimeError(
            "درصد برد قابل تشخیص نیست."
        )

    print(
        "[BATTLE] Win percentage:",
        percentage
    )

    if percentage >= 50:

        print("[BATTLE] Result: 50% OR HIGHER")

        await click_battle_button(
            game_message,
            "LEFT"
        )

        return True

    else:

        print("[BATTLE] Result: BELOW 50%")

        await click_battle_button(
            game_message,
            "RIGHT"
        )

        return False


# ---------------------------------------------------------
# AUTOMATIC BATTLE LOOP
# ---------------------------------------------------------

async def automatic_battle_loop(
    chat_id,
    command_message_id,
    target_user_id
):
    """
    Auto Battle stays active until the user explicitly sends /NX.
    Recoverable game/API/parsing errors never terminate the loop.
    """
    print("\\n[BATTLE] AUTOMATIC SYSTEM STARTED")
    print("[BATTLE] TARGET:", target_user_id)

    first_cycle = True

    try:
        while True:
            before_id = command_message_id if first_cycle else None
            first_cycle = False

            try:
                result = await run_battle_cycle(
                    chat_id,
                    target_user_id=target_user_id,
                    before_id=before_id
                )

                if result == "ENERGY":
                    # Energy recovery is part of the active operation.
                    try:
                        await wait_for_energy(chat_id)
                    except asyncio.CancelledError:
                        raise
                    except Exception as error:
                        print("[BATTLE ENERGY WAIT ERROR]", repr(error))
                        await send_report(
                            chat_id,
                            f"⚠️ بررسی انرژی با خطا روبه‌رو شد؛ عملیات متوقف نمی‌شود و دوباره تلاش می‌کنم.\\n{error}"
                        )
                        await asyncio.sleep(30)

                    await asyncio.sleep(random.randint(5, 15))
                    continue

                if result == "NO_BUTTON":
                    delay = get_battle_delay(chat_id)
                    print(
                        f"[BATTLE] No action button; next cycle in "
                        f"{delay} seconds"
                    )
                    await asyncio.sleep(delay)
                    continue

                if result is False:
                    # A low win percentage is not a stop condition.
                    # No button is clicked by run_battle_cycle for this result;
                    # continue normally after the configured timer.
                    try:
                        await send_report(
                            chat_id,
                            "ℹ️ درصد برد کمتر از ۵۰٪ بود؛ دکمه‌ای زده نشد. "
                            "عملیات فعال می‌ماند و طبق تایمر ادامه پیدا می‌کند."
                        )
                    except Exception as report_error:
                        print("[BATTLE REPORT ERROR]", repr(report_error))

                delay = get_battle_delay(chat_id)
                print(
                    f"[BATTLE] Next cycle in {delay} seconds"
                )
                await asyncio.sleep(delay)

            except asyncio.TimeoutError:
                # A missing game reply only delays this cycle; it never stops Auto Battle.
                try:
                    await send_report(
                        chat_id,
                        "⏳ بازی هنوز پاسخ نداده؛ عملیات متوقف نمی‌شود و طبق زمان‌بندی دوباره تلاش می‌کنم."
                    )
                except Exception as report_error:
                    print("[BATTLE REPORT ERROR]", repr(report_error))
                await asyncio.sleep(60)

            except asyncio.CancelledError:
                raise

            except Exception as error:
                # Any runtime/API/game parsing error is recoverable.
                print("[BATTLE CYCLE ERROR]", repr(error))
                try:
                    await send_report(
                        chat_id,
                        f"⚠️ در این چرخه خطا رخ داد، اما عملیات متوقف نمی‌شود. "
                        f"۶۰ ثانیه بعد دوباره تلاش می‌کنم.\\nخطا: {error}"
                    )
                except Exception as report_error:
                    print("[BATTLE REPORT ERROR]", repr(report_error))

                await asyncio.sleep(60)

    except asyncio.CancelledError:
        # /NX cancels this task; account shutdown/restart can also cancel it.
        print("[BATTLE] STOP REQUESTED")
        raise


# ---------------------------------------------------------
# BATTLE COMMAND HANDLER
# ---------------------------------------------------------

BATTLE_PATTERN = r"(?i)^/(?:NX|N|W|DELAY|D)(?:\s+.*)?$"


async def battle_command_handler(event):

    if not event.is_group:
        return

    raw_text = (event.raw_text or "").strip()

    parts = raw_text.split(maxsplit=1)

    command = parts[0].upper()

    argument = (
        parts[1].strip()
        if len(parts) > 1
        else ""
    )

    chat_id = event.chat_id

    if not get_settings(chat_id).get("group_enabled", True):
        return

    if not CUR.get().feature("battle"):

        await send_report(chat_id, "⛔ بخش ریپلای خودکار برای اکانت تو غیرفعال است (توسط مالک).")
        return

    # -----------------------------------------------------
    # W - CHANGE WORD
    # -----------------------------------------------------

    if command == "/W":

        if not argument:

            await send_report(
                chat_id,
                "فرمت صحیح:\n/W کلمه"
            )

            return

        set_battle_word(
            chat_id,
            argument
        )

        await send_report(
            chat_id,
            f"✅ کلمه عملیات تنظیم شد:\n{argument}"
        )

        return

    # -----------------------------------------------------
    # D - REPLY DELAY RANGE
    # -----------------------------------------------------

    if command in ("/D", "/DELAY"):

        numbers = re.findall(
            r"\d+(?:[.,٫]\d+)?",
            normalize_digits(argument)
        )

        if not numbers:

            await send_report(
                chat_id,
                "فرمت صحیح:\n"
                "/D 2 5 ← بین ۲ تا ۵ دقیقه (ثانیه‌ها تصادفی)\n"
                "/D 2 ← دقیقاً ۲ دقیقه"
            )

            return

        values = [
            float(item.replace(",", ".").replace("٫", "."))
            for item in numbers[:2]
        ]

        low = int(min(values) * 60)
        high = int(max(values) * 60)

        if low < 10:

            await send_report(
                chat_id,
                "⚠️ حداقل زمان ریپلای ۱۰ ثانیه است."
            )

            return

        set_battle_delay(chat_id, low, high)

        if low == high:

            await send_report(
                chat_id,
                f"✅ زمان ریپلای تنظیم شد:\nدقیقاً {low / 60:g} دقیقه"
            )

        else:

            await send_report(
                chat_id,
                "✅ بازه‌ی زمان ریپلای تنظیم شد:\n"
                f"بین {low / 60:g} تا {high / 60:g} دقیقه (ثانیه‌ها تصادفی)"
            )

        return

    # -----------------------------------------------------
    # N / NX REQUIRE REPLY
    # -----------------------------------------------------

    reply_message = await event.get_reply_message()

    if not reply_message:

        await send_report(
            chat_id,
            "⚠️ این دستور باید روی پیام شخص موردنظر Reply شود."
        )

        return

    target_user_id = reply_message.sender_id

    if not target_user_id:

        await send_report(
            chat_id,
            "شناسه فرستنده پیام قابل تشخیص نیست."
        )

        return

    # کلید مستقل برای هر شخص در هر گروه
    task_key = (chat_id, target_user_id)

    # -----------------------------------------------------
    # N - START
    # -----------------------------------------------------

    if command == "/N":

        task = battle_tasks.get(task_key)

        if task and not task.done():

            await send_report(
                chat_id,
                f"⚠️ عملیات Auto Battle برای این شخص از قبل فعال است.\n"
                f"شناسه: `{target_user_id}`"
            )

            return

        word = get_battle_word(chat_id)

        if not word:

            await send_report(
                chat_id,
                "⚠️ ابتدا کلمه را تعیین کن:\n"
                "/W کلمه"
            )

            return

        battle_tasks[task_key] = asyncio.create_task(
            automatic_battle_loop(
                chat_id,
                event.id,
                target_user_id
            )
        )

        add_battle_target(chat_id, target_user_id)

        await send_report(
            chat_id,
            "🚀 سیستم Auto Battle فعال شد.\n"
            f"شناسه شخص هدف: `{target_user_id}`\n"
            f"کلمه: {word}\n"
            "در انتظار پاسخ Mafia Empire..."
        )

    # -----------------------------------------------------
    # NX - STOP
    # -----------------------------------------------------

    elif command == "/NX":

        remove_battle_target(chat_id, target_user_id)

        task = battle_tasks.get(task_key)

        if task and not task.done():

            task.cancel()

            await send_report(
                chat_id,
                "⏹ درخواست توقف Auto Battle ارسال شد.\n"
                f"شخص هدف: `{target_user_id}`"
            )

        else:

            await send_report(
                chat_id,
                "سیستم Auto Battle برای این شخص فعال نیست.\n"
                f"شناسه: `{target_user_id}`"
            )


# =========================================================
# 12.1. IRAN TIME / MODES / ENERGY
# =========================================================

# ایران از سال ۱۴۰۱ ساعت تابستانی ندارد؛ پس اختلاف ثابت +3:30 است
IRAN_TZ = timezone(timedelta(hours=3, minutes=30))

MODE_LABELS = {
    "both": "توجه به انبار و قیمت",
    "price": "توجه فقط به قیمت",
    "warehouse": "توجه فقط به انبار"
}


def iran_now():

    return datetime.now(IRAN_TZ)


def next_hour_datetime(minute=0):

    now = iran_now()

    target = now.replace(minute=minute, second=0, microsecond=0)

    if target <= now:
        target += timedelta(hours=1)

    return target


def seconds_until_next_hour(minute=0):

    return max(
        1.0,
        (next_hour_datetime(minute) - iran_now()).total_seconds()
    )


def next_check_text(config):

    parts = []

    if config.get("timer_on", True):
        parts.append(f"{config['interval'] // 60} دقیقه دیگر")

    if config.get("hourly"):

        target = next_hour_datetime(int(config.get("hourly_minute", 0)))
        parts.append(f"ساعت {target.strftime('%H:%M')} به وقت ایران")

    if config.get("pre_on"):

        target = next_hour_datetime(int(config.get("pre_minute", 59)))
        parts.append(f"ساعت {target.strftime('%H:%M')} (فقط قیمت)")

    return " یا ".join(parts) if parts else "هر وقت یک زمان‌بندی را روشن کنی"


def schedule_text(config):

    parts = []

    if config.get("timer_on", True):
        parts.append(f"تایمر هر {config['interval'] // 60} دقیقه")

    if config.get("hourly"):
        parts.append(f"هر ساعت دقیقه {int(config.get('hourly_minute', 0)):02d} (وقت ایران)")

    if config.get("pre_on"):
        parts.append(f"دقیقه {int(config.get('pre_minute', 59)):02d} هر ساعت (فقط قیمت)")

    return " + ".join(parts) if parts else "هیچ زمان‌بندی روشن نیست"


def trigger_candidates(config, timer_base):

    """همه‌ی زمان‌بندی‌های روشن را با زمان بعدیشان (epoch) برمی‌گرداند."""

    candidates = []

    if config.get("timer_on", True):
        candidates.append(("timer", timer_base + int(config["interval"])))

    if config.get("hourly"):

        candidates.append((
            "hourly",
            next_hour_datetime(int(config.get("hourly_minute", 0))).timestamp()
        ))

    if config.get("pre_on"):

        candidates.append((
            "pre",
            next_hour_datetime(int(config.get("pre_minute", 59))).timestamp()
        ))

    return candidates


async def wait_for_trigger(chat_id, timer_base):

    """تا نزدیک‌ترین زمان‌بندی روشن صبر می‌کند و اسمش را برمی‌گرداند."""

    interval_event = get_interval_event(chat_id)

    while True:

        interval_event.clear()

        candidates = trigger_candidates(get_settings(chat_id), timer_base)

        if not candidates:

            # هیچ زمان‌بندی‌ای روشن نیست؛ تا تغییر تنظیمات صبر می‌کند
            await interval_event.wait()
            continue

        name, when = min(candidates, key=lambda item: item[1])

        print(
            f"[AUTO] Next: {name} in {int(max(0.0, when - time.time()) // 60)} minutes"
        )

        try:

            await asyncio.wait_for(
                interval_event.wait(),
                timeout=max(0.0, when - time.time())
            )

            print("[AUTO] Settings changed; recalculating")

            continue

        except asyncio.TimeoutError:

            pass

        # اگر چند میلی‌ثانیه زودتر بیدار شدیم، تا لحظه‌ی دقیق صبر کن
        while time.time() < when:
            await asyncio.sleep(0.05)

        return name


# ---------------------------------------------------------
# کلمه‌های خودکار (تعداد نامحدود، هرکدام با تایمر مستقل)
# ---------------------------------------------------------

def get_word_items(config):

    """Return independently identified automatic words, migrating legacy slots once."""
    items = config.get("word_items")
    if not isinstance(items, list):
        items = []
        config["word_items"] = items

    # Legacy w1/w2 values are imported once only. Without this marker, deleting
    # the last new-style word could cause old values to reappear on the next view.
    if not config.get("word_items_migrated", False):
        if not items:
            for slot in (1, 2):
                old_word = str(config.get(f"w{slot}_word", "") or "").strip()
                old_on = bool(config.get(f"w{slot}_on", False))
                if old_word or old_on:
                    items.append({
                        "id": f"legacy-{slot}-{secrets.token_hex(3)}",
                        "word": old_word,
                        "min": int(config.get(f"w{slot}_min", 300)),
                        "max": int(config.get(f"w{slot}_max", 600)),
                        "on": old_on
                    })
        config["word_items_migrated"] = True

    # Repair duplicate/missing IDs so each word owns a distinct asyncio task
    # and timer. Normalize malformed timing values without sharing state.
    seen_ids = set()
    for item in items:
        if not isinstance(item, dict):
            continue
        word_id = str(item.get("id") or "").strip()
        if not word_id or word_id in seen_ids:
            word_id = secrets.token_hex(4)
            item["id"] = word_id
        seen_ids.add(word_id)
        item.setdefault("word", "")
        item.setdefault("min", 300)
        item.setdefault("max", 600)
        item.setdefault("on", False)
        try:
            low = max(10, int(item.get("min", 300)))
        except (TypeError, ValueError):
            low = 300
        try:
            high = max(low, int(item.get("max", low)))
        except (TypeError, ValueError):
            high = low
        item["min"], item["max"] = low, high

    # Remove malformed entries rather than allowing one bad JSON item to
    # interrupt every word loop in this account.
    config["word_items"] = [item for item in items if isinstance(item, dict)]
    return config["word_items"]


def find_word_item(config, word_id):

    return next((item for item in get_word_items(config) if str(item.get("id")) == str(word_id)), None)


def word_line(item):

    word = item.get("word") or "—"
    low = int(item.get("min", 300))
    high = int(item.get("max", 600))
    span = f"{low / 60:g} دقیقه" if high <= low else f"{low / 60:g} تا {high / 60:g} دقیقه"
    return f"{word} | هر {span} | {'روشن' if item.get('on') else 'خاموش'}"


async def word_loop(chat_id, word_id):

    account = CUR.get()
    print(f"[WORD] Started id={word_id} chat={chat_id} account={account.id}")
    try:
        while True:
            config = get_settings(chat_id)
            item = find_word_item(config, word_id)
            if (
                not item or not item.get("on")
                or not config.get("group_enabled", True)
                or not account.feature("words")
                or not account.is_active()
            ):
                return

            low = max(10, int(item.get("min", 300)))
            high = max(low, int(item.get("max", low)))
            delay = low if high <= low else random.randint(low, high)
            await asyncio.sleep(delay)

            # Re-read this exact word after sleeping. Editing/deleting/toggling
            # another word cannot alter this task's text or timing.
            config = get_settings(chat_id)
            item = find_word_item(config, word_id)
            if (
                not item or not item.get("on")
                or not config.get("group_enabled", True)
                or not account.feature("words")
                or not account.is_active()
            ):
                return

            message_text = str(item.get("word") or "").strip()
            if message_text:
                try:
                    await account.client.send_message(chat_id, message_text)
                except asyncio.CancelledError:
                    raise
                except Exception as error:
                    print(f"[WORD ERROR] account={account.id} chat={chat_id} id={word_id}: {error!r}")
    except asyncio.CancelledError:
        print(f"[WORD] Stopped id={word_id} chat={chat_id} account={account.id}")
        raise


def start_word_loop(chat_id, word_id):

    account = CUR.get()
    config = account.settings.get(str(chat_id), {})
    item = find_word_item(config, word_id)
    if (
        item is None or not item.get("on") or not str(item.get("word") or "").strip()
        or not config.get("group_enabled", True)
        or not account.authorized or not account.is_active()
        or not account.feature("words")
    ):
        return

    key = (int(chat_id), str(word_id))
    task = account.word_tasks.get(key)
    if task is None or task.done():
        # Task inherits this account's context; each (group, word ID) is unique.
        account.word_tasks[key] = asyncio.create_task(word_loop(int(chat_id), str(word_id)))


async def stop_factory_task(account, chat_id, report=False):

    """Stop only this group's factory loop and persist the stopped state."""
    chat_id = int(chat_id)
    config = account.settings.get(str(chat_id), {})
    config["running"] = False
    account.settings[str(chat_id)] = config

    token = CUR.set(account)
    try:
        # Wake a task waiting for the next timer, then cancel it so an in-flight
        # factory operation is also interrupted and its event handlers are cleaned.
        get_interval_event(chat_id).set()
        save_settings()
    finally:
        CUR.reset(token)

    task = account.tasks.get(chat_id)
    if task is not None and not task.done():
        task.cancel()
        try:
            await task
        except asyncio.CancelledError:
            pass
        except Exception as error:
            print("[FACTORY STOP ERROR]", repr(error))
    account.tasks.pop(chat_id, None)

    if report:
        token = CUR.set(account)
        try:
            await send_report(chat_id, "⏹ مدیریت خودکار کارخانه متوقف شد.")
        finally:
            CUR.reset(token)


async def pause_group_tasks(account, chat_id):

    chat_id = int(chat_id)
    pending = []
    for group in (account.tasks, account.battle_tasks, account.energy_tasks, account.word_tasks, account.printshop_tasks):
        for key, task in list(group.items()):
            key_chat = key[0] if isinstance(key, tuple) else key
            if int(key_chat) == chat_id and task is not None and not task.done():
                task.cancel()
                pending.append(task)
    if pending:
        await asyncio.gather(*pending, return_exceptions=True)


async def resume_group_tasks(account, chat_id):

    chat_id = int(chat_id)
    config = account.settings.get(str(chat_id), {})
    if not config.get("group_enabled", True) or not account.authorized or not account.is_active():
        return
    token = CUR.set(account)
    try:
        if config.get("running") and account.feature("factory"):
            task = account.tasks.get(chat_id)
            if task is None or task.done():
                account.tasks[chat_id] = asyncio.create_task(automatic_loop(chat_id, skip_first=True))
        if account.feature("printshop") and config.get("printshop_enabled"):
            task = account.printshop_tasks.get(chat_id)
            if task is None or task.done():
                account.printshop_tasks[chat_id] = asyncio.create_task(printshop_loop(chat_id, skip_first=True))
        if account.feature("words"):
            for item in get_word_items(config):
                if item.get("on"):
                    start_word_loop(chat_id, str(item.get("id")))
        if account.feature("battle"):
            battle = account.battle_settings.get(str(chat_id), {})
            for target in list(battle.get("targets", [])):
                key = (chat_id, target)
                task = account.battle_tasks.get(key)
                if task is None or task.done():
                    account.battle_tasks[key] = asyncio.create_task(automatic_battle_loop(chat_id, None, target))
    finally:
        CUR.reset(token)


ENERGY_PHRASE = "انرژی کافی نداری"


def normalize_fa(text):

    text = normalize_market_line(text or "")

    return (
        text.replace("ي", "ی")
        .replace("ك", "ک")
        .replace("\u200c", " ")
    )


async def energy_send_later(chat_id, delay_seconds, text):

    try:

        await asyncio.sleep(delay_seconds)

        account = CUR.get()

        if not account.is_active():
            return

        if not get_settings(chat_id).get("energy"):
            return

        await client.send_message(chat_id, text)

        print("[ENERGY] Sent:", text)

    except asyncio.CancelledError:

        raise

    except Exception as error:

        print("[ENERGY ERROR]", repr(error))


def schedule_energy(chat_id):

    """ارسال متن انرژی را بعد از تاخیر برنامه‌ریزی می‌کند. خروجی: (تسک، تازه ساخته شد؟)"""

    account = CUR.get()
    config = get_settings(chat_id)

    existing = account.energy_tasks.get(chat_id)

    if existing is not None and not existing.done():
        return existing, False

    delay_minutes = max(0, int(config.get("energy_delay", 20)))
    text = config.get("energy_text", "انرژی 30")

    task = asyncio.create_task(
        energy_send_later(chat_id, delay_minutes * 60, text)
    )

    account.energy_tasks[chat_id] = task

    return task, True


async def wait_for_energy(chat_id):

    """Auto Battle را تا ارسال متن انرژی (یا گذشتن تاخیر) نگه می‌دارد."""

    config = get_settings(chat_id)

    delay_minutes = max(0, int(config.get("energy_delay", 20)))

    await send_report(
        chat_id,
        "🕹 انرژی کافی نبود؛ Auto Battle متوقف نشد.\n"
        f"بعد از {delay_minutes} دقیقه ادامه می‌دهد."
    )

    if config.get("energy"):

        task, _ = schedule_energy(chat_id)

        await task

        return

    await asyncio.sleep(delay_minutes * 60)


async def energy_watch_handler(event):

    if not event.is_group:
        return

    chat_id = event.chat_id

    # فقط گروه‌هایی که قبلاً تنظیم شده‌اند
    if str(chat_id) not in settings:
        return

    config = get_settings(chat_id)
    if not config.get("group_enabled", True):
        return

    if not config.get("energy"):
        return

    gate_account = CUR.get()

    if not (gate_account.feature("factory") or gate_account.feature("battle")):
        return

    if ENERGY_PHRASE not in normalize_fa(event.raw_text):
        return

    # فقط وقتی بازی به پیام خودِ این اکانت جواب داده است
    reply = await event.get_reply_message()

    if reply is None or not reply.out:
        return

    task, created = schedule_energy(chat_id)

    if not created:
        return

    text = config.get("energy_text", "انرژی 30")
    delay_minutes = max(0, int(config.get("energy_delay", 20)))

    await send_report(
        chat_id,
        f"⚡ انرژی کافی نبود؛ بعد از {delay_minutes} دقیقه «{text}» ارسال می‌شود."
    )


# =========================================================
# GAME DATA EXTRACTOR (silent group listener -> private report)
# =========================================================

GAME_DATA_FILE = "mafia_game_observations.json"
GAME_DATA_HISTORY_LIMIT = 2000
BANK_REPLY_TIMEOUT = 45


def game_data_state_path():
    return acc_file(GAME_DATA_FILE)


def load_game_data_state():
    path = game_data_state_path()
    if not path.exists():
        return {"version": 1, "observations": [], "game_bots": {}}
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
        if not isinstance(data, dict):
            raise ValueError("invalid game data state")
        data.setdefault("version", 1)
        data.setdefault("observations", [])
        data.setdefault("game_bots", {})
        if not isinstance(data["observations"], list):
            data["observations"] = []
        if not isinstance(data["game_bots"], dict):
            data["game_bots"] = {}
        return data
    except Exception as error:
        print("[GAME DATA LOAD ERROR]", repr(error))
        return {"version": 1, "observations": [], "game_bots": {}}


def save_game_data_state(data):
    path = game_data_state_path()
    tmp = path.with_suffix(".tmp")
    tmp.write_text(json.dumps(data, ensure_ascii=False, indent=2), encoding="utf-8")
    tmp.replace(path)


def _game_data_numbers(text):
    values = []
    for match in re.findall(r"[0-9۰-۹٠-٩][0-9۰-۹٠-٩,٬،٫.]*", normalize_digits(text or "")):
        digits = re.sub(r"\D", "", normalize_digits(match))
        if digits:
            try:
                values.append(int(digits))
            except ValueError:
                pass
    return values


def _parse_bank_snapshot(text):
    """Parse the exact bank fields used by the wealth challenge."""
    normalized = (normalize_digits(normalize_fa(text or ""))
                  .replace("\u200f", "").replace("\u200e", "")
                  .replace("`", "").replace("*", ""))
    lines = [line.strip() for line in normalized.splitlines() if line.strip()]

    def first_number(pattern):
        for line in lines:
            if re.search(pattern, line, re.IGNORECASE):
                values = _game_data_numbers(line)
                if values:
                    return int(values[0])
        return None

    cash = first_number(r"^\s*(?:💵\s*)?نقد\s*[:：]")
    bank_assets = first_number(r"جمع\s*دارایی\s*بانکی\s*[:：]")
    free_account = first_number(r"حساب\s*آزاد\s*[:：]")

    deposit = None
    deposit_line = next((line for line in lines if re.search(r"سپرده\s*فعال\s*[:：]", line)), None)
    if deposit_line:
        m_amount = re.search(r"سپرده\s*فعال\s*[:：]\s*([0-9][0-9,٬،]*)", deposit_line)
        m_level = re.search(r"لول\s*([0-9]+)", deposit_line)
        m_rate = re.search(r"سود\s*([0-9]+(?:[.,][0-9]+)?)\s*٪?\s*%?", deposit_line)
        m_release = re.search(r"آزادسازی\s*[:：]\s*([0-9]+)\s*(دقیقه|ساعت|روز)", deposit_line)
        if m_amount:
            amount = int(re.sub(r"\D", "", m_amount.group(1)))
            level = int(m_level.group(1)) if m_level else None
            rate = float(m_rate.group(1).replace(',', '.')) if m_rate else None
            release_hours = None
            if m_release:
                count = int(m_release.group(1))
                unit = m_release.group(2)
                release_hours = count / 60 if unit == "دقیقه" else count if unit == "ساعت" else count * 24
            deposit = {
                "amount": amount,
                "level": level,
                "interest_percent": rate,
                "release_hours": release_hours,
                "raw_line": deposit_line[:500],
            }

    # The game's "جمع دارایی بانکی" and "نقد" are separate balances.
    # The challenge's total wealth is their sum; "حساب آزاد" is informational only.
    total_wealth = (cash + bank_assets) if cash is not None and bank_assets is not None else None
    return {
        "cash": cash,
        "bank_assets": bank_assets,
        "free_account": free_account,
        "total_wealth": total_wealth,
        "active_deposit": deposit,
    }


def extract_game_data_fields(text, chat_id=None):
    """Extract only values explicitly present in a Mafia Empire bot message."""
    raw = (text or "").strip()
    normalized = normalize_fa(raw)
    normalized_digits = normalize_digits(normalized)
    fields = {}

    # General labeled values. Preserve source line and all numbers; do not infer missing values.
    label_groups = {
        "finance": (r"موجودی\s*بانک|پول\s*نقد|موجودی\s*نقدی|موجودی\s*حساب|موجودی|ارزش\s*دارایی|دارایی(?:\s*کل)?|سرمایه(?:\s*کل)?|ثروت|پول|بانک",),
        "level_power_rank": (r"سطح|لول|قدرت|رتبه|رتبه\s*بندی|تجربه|انرژی|اعتبار",),
        "wins_losses": (r"تعداد\s*برد|برد(?:های)?|پیروزی(?:ها)?|تعداد\s*باخت|باخت(?:های)?|شکست(?:ها)?",),
        "members": (r"تعداد\s*اعضا|اعضا|اعضای\s*گروه|عضو",),
        "factory": (r"مدیر|نیرو|دستگاه|سرکارگر|انبار",),
        "market": (r"قیمت\s*الان|قیمت",),
        "printshop": (r"نرخ\s*دلال|وضعیت|تغییر\s*نرخ|سه\s*نرخ\s*اخیر",),
    }
    for line in normalized_digits.splitlines():
        line = line.strip().strip("•●▪▫- ")
        if not line:
            continue
        for category, patterns in label_groups.items():
            if any(re.search(pattern, line, re.IGNORECASE) for pattern in patterns):
                # Avoid classifying estimates as actual win/loss statistics.
                if category == "wins_losses" and "برآورد" in line:
                    continue
                # Avoid classifying warehouse stock/capacity or product prices as personal wealth.
                if category == "finance" and re.search(r"انبار|ظرفیت|قیمت|نرخ", line):
                    continue
                nums = _game_data_numbers(line)
                fields.setdefault(category, []).append({
                    "line": line[:500],
                    "numbers": nums,
                })
                break

    # Existing, domain-specific parsers from the automation.
    warehouse = get_warehouse(normalized_digits)
    if warehouse:
        fields["warehouse"] = {"current": warehouse[0], "capacity": warehouse[1]}

    market_price = get_price(normalized_digits)
    if market_price is not None:
        fields["market_price"] = market_price

    battle_estimate = get_battle_percentage(normalized_digits)
    if battle_estimate is not None:
        # Explicitly an estimate, never counted as a real win/loss.
        fields["estimated_battle_win_percent"] = battle_estimate

    rate = printshop_rate(normalized_digits)
    if rate is not None:
        fields["printshop_rate"] = rate
    stock = printshop_stock(normalized_digits)
    if stock:
        fields["printshop_stock"] = {"current": stock[0], "capacity": stock[1]}
    if rate is not None or "وضعیت" in normalized:
        fields["printshop_context"] = printshop_rate_context(normalized_digits)

    # Factory labels may contain non-numeric names too; retain those exact lines.
    if is_factory_message(normalized_digits):
        factory_lines = {}
        for key in ("مدیر", "انبار", "نیرو", "دستگاه", "سرکارگر"):
            match = re.search(rf"{key}\s*[:：]\s*([^\n]+)", normalized_digits)
            if match:
                factory_lines[key] = match.group(1).strip()[:300]
        if factory_lines:
            fields["factory_details"] = factory_lines

    bank_snapshot = _parse_bank_snapshot(raw)
    if any(bank_snapshot.get(key) is not None for key in ("cash", "bank_assets", "free_account")) or bank_snapshot.get("active_deposit"):
        fields["bank"] = bank_snapshot

    return fields


def _game_data_has_finance(fields):
    return bool(fields.get("finance"))


async def _game_data_sender_is_bot(message):
    try:
        sender = await message.get_sender()
        return bool(getattr(sender, "bot", False)), sender
    except Exception:
        return False, None


async def _game_data_group_title(event):
    try:
        chat = await event.get_chat()
        return getattr(chat, "title", None) or str(event.chat_id)
    except Exception:
        return str(event.chat_id)


def _game_data_render_notice(source_kind, group_title, fields, raw_text):
    heading = "💰 اطلاعات بانکی بازی" if source_kind == "bank" else "📥 اطلاعات استخراج‌شده از پیام بازی"
    lines = [heading, f"گروه: {group_title}", "━━━━━━━━━━━━━━━━━━"]

    if fields.get("finance"):
        lines.append("💳 اطلاعات مالی:")
        for item in fields["finance"]:
            numbers = "، ".join(f"{n:,}" for n in item.get("numbers", [])) or "عدد قابل تشخیص نیست"
            lines.append(f"• {item['line']}  →  {numbers}")
    bank = fields.get("bank") or {}
    if bank:
        lines.append("🏦 خلاصه بانک:")
        for key, label in (("cash", "نقد"), ("bank_assets", "جمع دارایی بانکی"), ("total_wealth", "مجموع نقد + دارایی بانکی")):
            if bank.get(key) is not None:
                lines.append(f"• {label}: {int(bank[key]):,}")
        deposit = bank.get("active_deposit")
        if deposit:
            lines.append(f"• سپرده فعال: {int(deposit.get('amount', 0)):,}")
            if deposit.get("level") is not None:
                lines.append(f"• لول سپرده: {deposit['level']}")
            if deposit.get("interest_percent") is not None:
                lines.append(f"• سود سپرده: {deposit['interest_percent']}٪")
            if deposit.get("release_hours") is not None:
                lines.append(f"• زمان آزادسازی: {deposit['release_hours']:g} ساعت")

    if fields.get("level_power_rank"):
        lines.append("📊 سطح / قدرت / رتبه:")
        for item in fields["level_power_rank"]:
            lines.append(f"• {item['line']}")

    if fields.get("wins_losses"):
        lines.append("🏆 آمار برد و باختِ درج‌شده در پیام:")
        for item in fields["wins_losses"]:
            lines.append(f"• {item['line']}")

    if fields.get("members"):
        lines.append("👥 اطلاعات اعضا:")
        for item in fields["members"]:
            lines.append(f"• {item['line']}")

    if fields.get("factory_details"):
        lines.append("🏭 کارخانه:")
        for key, value in fields["factory_details"].items():
            lines.append(f"• {key}: {value}")

    if "warehouse" in fields:
        item = fields["warehouse"]
        lines.append(f"📦 انبار: {item['current']:,} از {item['capacity']:,}")

    if "market_price" in fields:
        lines.append(f"🛒 قیمت بازار: {fields['market_price']:,}")

    if "printshop_rate" in fields:
        lines.append(f"🖨 نرخ دلال: {fields['printshop_rate']:,}")
    if "printshop_context" in fields:
        context = fields["printshop_context"]
        if context.get("status") and context.get("status") != "نامشخص":
            lines.append(f"• وضعیت چاپخانه: {context['status']}")
        if context.get("remaining") and context.get("remaining") != "نامشخص":
            lines.append(f"• زمان تغییر نرخ: {context['remaining']}")
        if context.get("recent"):
            lines.append("• سه نرخ اخیر: " + "، ".join(f"{n:,}" for n in context["recent"]))
    if "printshop_stock" in fields:
        item = fields["printshop_stock"]
        lines.append(f"📦 موجودی چاپخانه: {item['current']:,} از {item['capacity']:,}")

    if "estimated_battle_win_percent" in fields:
        lines.append(f"⚔️ برآورد برد بازی: {fields['estimated_battle_win_percent']}٪ (تخمین است، نتیجه واقعی نیست)")

    if not fields:
        lines.append("⚠️ پیام دریافت و ذخیره شد، اما فعلاً فیلد ساختاری قابل تشخیصی در آن پیدا نشد.")

    lines.append("\n🧾 متن اصلی پیام برای بررسی دقیق:")
    lines.append((raw_text or "[بدون متن]")[:2500])
    lines.append("\n🔒 این گزارش فقط در پیوی ربات مدیریتی ارسال شده است؛ در گروه هیچ پیامی از طرف سیستم ارسال نشد.")
    return "\n".join(lines)[:3900]


async def _save_game_observation(account, *, chat_id, group_title, source_kind, message, sender, fields):
    async with account.game_data_lock:
        data = load_game_data_state()
        group_key = str(chat_id)
        if sender is not None and getattr(sender, "id", None):
            data["game_bots"][group_key] = {
                "id": int(sender.id),
                "username": getattr(sender, "username", None),
                "name": " ".join(x for x in [getattr(sender, "first_name", None), getattr(sender, "last_name", None)] if x),
            }
        record = {
            "timestamp": int(time.time()),
            "chat_id": int(chat_id),
            "chat_title": group_title,
            "player_user_id": int(account.meta.get("bot_user", 0) or 0),
            "source": source_kind,
            "game_bot_id": int(getattr(sender, "id", 0) or 0),
            "message_id": int(message.id),
            "reply_to_message_id": int(getattr(message, "reply_to_msg_id", 0) or 0),
            "fields": fields,
            "raw_text": (message.raw_text or "")[:5000],
        }
        data["observations"].append(record)
        data["observations"] = data["observations"][-GAME_DATA_HISTORY_LIMIT:]
        save_game_data_state(data)
    return record


async def _notify_game_data(account, report):
    # bot_user is the owner of this self-account in the management bot.
    recipient = int(account.meta.get("bot_user", OWNER_ID) or OWNER_ID)
    await notify(recipient, report)


async def wait_for_bank_game_reply(account, chat_id, command_message, timeout=BANK_REPLY_TIMEOUT, require_exact_reply=False):
    loop = asyncio.get_running_loop()
    future = loop.create_future()

    def looks_like_bank_reply(message):
        bank = _parse_bank_snapshot(message.raw_text or "")
        return bank.get("cash") is not None and bank.get("bank_assets") is not None and bank.get("total_wealth") is not None

    async def check(event):
        if future.done():
            return
        message = event.message
        if message is None or message.chat_id != chat_id or message.id <= command_message.id:
            return
        is_bot, sender = await _game_data_sender_is_bot(message)
        if not is_bot:
            return
        # Accept only a clearly parsed bank snapshot sent after this command.
        exact_reply = int(getattr(message, "reply_to_msg_id", 0) or 0) == int(command_message.id)
        if require_exact_reply and not exact_reply:
            return
        if not looks_like_bank_reply(message):
            return
        if not future.done():
            future.set_result((message, sender))

    new_builder = events.NewMessage(chats=chat_id)
    edit_builder = events.MessageEdited(chats=chat_id)
    account.client.add_event_handler(check, new_builder)
    account.client.add_event_handler(check, edit_builder)
    try:
        # The game bot may answer very quickly; inspect messages sent after the
        # command as well as listening for future updates to avoid a lost reply.
        try:
            recent = await account.client.get_messages(chat_id, min_id=int(command_message.id), limit=12)
            for candidate in reversed(list(recent or [])):
                if future.done():
                    break
                is_bot, sender = await _game_data_sender_is_bot(candidate)
                if not is_bot:
                    continue
                exact_reply = int(getattr(candidate, "reply_to_msg_id", 0) or 0) == int(command_message.id)
                if require_exact_reply and not exact_reply:
                    continue
                if looks_like_bank_reply(candidate):
                    future.set_result((candidate, sender))
                    break
        except Exception as history_error:
            print("[BANK REPLY HISTORY CHECK]", repr(history_error))
        return await asyncio.wait_for(future, timeout=timeout)
    finally:
        account.client.remove_event_handler(check, new_builder)
        account.client.remove_event_handler(check, edit_builder)


async def game_data_watch_handler(event):
    """Observe the user's own group messages; never write into the group."""
    if not event.is_group:
        return

    account = CUR.get()
    if not account.is_active():
        return

    chat_id = int(event.chat_id)
    raw_text = (event.raw_text or "").strip()
    normalized_text = normalize_fa(raw_text).strip(" .،!؟:؛")

    # Incoming game-bot messages are watched only for anti-self warnings.
    # The extractor still never posts a reply or acknowledgement in the group.
    if not getattr(event.message, "out", False):
        is_bot, _sender = await _game_data_sender_is_bot(event.message)
        if is_bot:
            await _challenge_flag_self_detection(account, chat_id, raw_text)
        return

    # Bank is a manual command: the user sends exactly «بانک» in a group
    # where this self-account is enabled. The response is captured privately.
    if normalized_text == "بانک":
        if account.challenge_bank_request_active or int(getattr(event.message, "id", 0) or 0) in account.challenge_bank_command_ids:
            return
        if str(chat_id) not in account.settings:
            return
        config = get_settings(chat_id)
        if not config.get("group_enabled", True):
            return
        try:
            result = await wait_for_bank_game_reply(account, chat_id, event.message)
            if not result:
                return
            game_message, sender = result
            fields = {"bank": _parse_bank_snapshot(game_message.raw_text or "")}
            group_title = await _game_data_group_title(event)
            record = await _save_game_observation(
                account, chat_id=chat_id, group_title=group_title,
                source_kind="bank", message=game_message, sender=sender, fields=fields,
            )
            await _notify_game_data(
                account,
                _game_data_render_notice("bank", group_title, fields, game_message.raw_text or ""),
            )
        except asyncio.TimeoutError:
            # No group response, no group error message; only a private notice.
            await _notify_game_data(
                account,
                f"⏳ برای دستور «بانک» در گروه {await _game_data_group_title(event)} تا {BANK_REPLY_TIMEOUT} ثانیه پاسخی از بات بازی دریافت نشد.\nهیچ پیامی در گروه ارسال نشد.",
            )
        except Exception as error:
            print("[GAME DATA BANK ERROR]", repr(error))
            await _notify_game_data(account, "⚠️ هنگام دریافت اطلاعات بانک خطای داخلی رخ داد؛ در گروه هیچ پیامی ارسال نشد.")
        return

    # No reply-based extraction: the challenge only consumes bank snapshots.
    # Incoming game-bot messages are inspected solely for explicit anti-self warnings.
    return


# =========================================================
# 13. MULTI-ACCOUNT MANAGER
# =========================================================
# هر اکانت: Session (رمزنگاری‌شده)، تنظیمات، تسک‌ها و تاریخچه‌ی قیمت جداگانه دارد.
# پنل‌ها فقط «سلف» را کنترل می‌کنند (روشن/خاموش/مدت)، نه پیام‌ها و چت‌های اکانت‌ها.

STATE_FILE = DATA_DIR / "bot_state.json"


def default_state():

    return {
        "admins": [],
        "global_off": False,
        "users": {},
        "codes": {},
        "invite_codes": {},
        "invites": {},
        "support_tickets": {},
        "admin_permissions": {},
        "invite_settings": {"inviter_days": 2, "invitee_days": 1},
        "requests": {},
        "piu_piu": {
            "enabled": False,
            "chat_id": None,
            "chat_title": "",
            "treasury_interval_minutes": 60,
            "last_dungeon": 0,
            "last_treasury": 0,
            "last_error": ""
        },
        "shop": {
            "enabled": True,
            "card": "",
            "holder": "",
            "plans": {},
            "orders": {}
        }
    }


STATE = default_state()
PROXYHUNTER = None  # ServiceWatch؛ فقط برای OWNER_ID ثابت راه‌اندازی می‌شود.
BOT_USER_ID = None


def get_max_accounts():
    try:
        return max(1, min(500, int(STATE.get("max_accounts", MAX_ACCOUNTS))))
    except (TypeError, ValueError):
        return MAX_ACCOUNTS


flows = {}  # شناسه‌ی کاربر ربات -> وضعیت مرحله‌ی فعلی او


def load_bot_state():

    # Keep the STATE dictionary identity stable. Background workers and the
    # ServiceWatch/ProxyFinder engines keep references to this object; replacing
    # it during restore would leave those workers reading stale pre-restore data.
    STATE.clear()
    STATE.update(default_state())

    try:

        if STATE_FILE.exists():

            data = json.loads(STATE_FILE.read_text(encoding="utf-8"))

            if isinstance(data, dict):

                STATE.update(data)
                STATE.setdefault("invite_settings", {"inviter_days": INVITE_INVITER_DAYS, "invitee_days": INVITE_JOINER_DAYS})
                STATE.setdefault("admin_permissions", {})
                STATE.setdefault("support_tickets", {})
                STATE.setdefault("max_accounts", MAX_ACCOUNTS)

    except Exception as error:

        print("[STATE LOAD ERROR]", repr(error))


def save_bot_state():

    temporary = STATE_FILE.with_suffix(".tmp")

    temporary.write_text(
        json.dumps(STATE, ensure_ascii=False, indent=2),
        encoding="utf-8"
    )

    temporary.replace(STATE_FILE)


# ---------------------------------------------------------
# SESSION ENCRYPTION
# ---------------------------------------------------------

def save_session_string(account_id, value):

    folder = ACCOUNTS_DIR / account_id
    folder.mkdir(parents=True, exist_ok=True)

    path = folder / "session.enc"
    temporary = path.with_suffix(".tmp")

    temporary.write_bytes(FERNET.encrypt(value.encode("utf-8")))
    temporary.replace(path)


async def load_session_string(account_id):

    folder = ACCOUNTS_DIR / account_id
    encrypted = folder / "session.enc"

    if encrypted.exists():

        return FERNET.decrypt(encrypted.read_bytes()).decode("utf-8")

    # Session قدیمی (SQLite) -> تبدیل به نسخه‌ی رمزنگاری‌شده
    legacy = folder / "session.session"

    if not legacy.exists():
        return ""

    old_client = TelegramClient(str(folder / "session"), API_ID, API_HASH)

    try:

        await old_client.connect()

        if not await old_client.is_user_authorized():
            return ""

        value = StringSession.save(old_client.session)

    finally:

        await old_client.disconnect()

    save_session_string(account_id, value)

    for suffix in ("session.session", "session.session-journal"):

        try:
            (folder / suffix).unlink()
        except FileNotFoundError:
            pass

    print(f"[SESSION] {account_id}: legacy session encrypted")

    return value


# ---------------------------------------------------------
# ROLES / USERS
# ---------------------------------------------------------

# حالت تست عمداً فقط در حافظه نگهداری می‌شود؛ با ری‌استارت ربات خاموش می‌شود.
# این حالت نقش مدیریتی را برای همان کاربر موقتاً به کاربر عادی تبدیل می‌کند.
TEST_MODE_USERS = set()


def role_of(user_id):

    user_id = int(user_id)

    if user_id in TEST_MODE_USERS:
        return "user"

    if user_id == OWNER_ID:
        return "owner"

    if user_id in [int(x) for x in STATE.get("admins", [])]:
        permissions = STATE.setdefault("admin_permissions", {}).get(str(user_id), {})
        if bool(permissions.get("owner_full", False)):
            return "owner"
        return "admin"

    return "user"


def get_user(user_id):

    key = str(user_id)

    if key not in STATE["users"]:

        STATE["users"][key] = {
            "name": "",
            "username": "",
            "trial_used": False,
            "entitled_days": 0,
            "joined": int(time.time()),
            "invite_used": False,
            "invite_last_created": 0,
            "invite_code": None,
            "invited_by": None,
            "invite_code_used": None,
            "invite_record_id": None
        }

    user = STATE["users"][key]
    user.setdefault("invite_used", False)
    user.setdefault("invite_last_created", 0)
    user.setdefault("invite_code", None)
    user.setdefault("invited_by", None)
    user.setdefault("invite_code_used", None)
    user.setdefault("invite_record_id", None)
    return user


async def touch_user(event):

    try:

        sender = await event.get_sender()

        user = get_user(event.sender_id)

        name = getattr(sender, "first_name", "") or ""
        username = getattr(sender, "username", "") or ""

        if user.get("name") != name or user.get("username") != username:

            user["name"] = name
            user["username"] = username

        save_bot_state()

    except Exception as error:

        print("[TOUCH USER ERROR]", repr(error))


def user_label(user_id):

    user = STATE["users"].get(str(user_id), {})

    name = user.get("name") or str(user_id)
    username = user.get("username")

    return f"{name} (@{username})" if username else f"{name} [{user_id}]"


def invite_store():

    STATE.setdefault("invite_codes", {})
    STATE.setdefault("invites", {})
    return STATE["invite_codes"], STATE["invites"]


INVITE_CREATE_INTERVAL = 14 * 86400
INVITE_MAX_USES = 3
INVITE_INVITER_DAYS = 2
INVITE_JOINER_DAYS = 1
INVITE_ACTIVITY_WINDOW = 7 * 86400


def create_user_invite_code(user_id):

    codes, _ = invite_store()
    user = get_user(user_id)
    now = int(time.time())
    last_created = int(user.get("invite_last_created", 0) or 0)

    if last_created and now - last_created < INVITE_CREATE_INTERVAL:
        current = user.get("invite_code")
        if current and current in codes:
            return current, max(0, INVITE_CREATE_INTERVAL - (now - last_created))
        return None, max(0, INVITE_CREATE_INTERVAL - (now - last_created))

    code = make_code()
    while code in codes or code in STATE.get("codes", {}):
        code = make_code()

    codes[code] = {
        "owner": int(user_id),
        "created": now,
        "uses": 0,
        "used_by": []
    }
    user["invite_last_created"] = now
    user["invite_code"] = code
    save_bot_state()
    return code, 0


def validate_invite_code(user_id, raw_code):

    codes, _ = invite_store()
    code = normalize_code(raw_code)
    found = next((key for key in codes if normalize_code(key) == code), None)
    if not found:
        return None, "❌ این کد دعوت معتبر نیست."

    info = codes[found]
    inviter = int(info.get("owner", 0))
    used_by = info.setdefault("used_by", [])

    if inviter == int(user_id):
        return None, "❌ نمی‌توانی کد دعوت خودت را وارد کنی."
    if get_user(user_id).get("invite_used"):
        return None, "❌ قبلاً از سیستم دعوت استفاده کرده‌ای."
    if int(info.get("uses", len(used_by))) >= INVITE_MAX_USES:
        return None, "❌ ظرفیت استفاده از این کد تکمیل شده است."
    if int(user_id) in [int(x) for x in used_by]:
        return None, "❌ این کد را قبلاً وارد کرده‌ای."

    return found, None


def add_days_to_user_or_account(user_id, days, preferred_account_id=None):

    """Award days to an authorized account, or keep them as activatable credit."""
    days = int(days)
    if days <= 0:
        return

    account_id = preferred_account_id or find_user_account(user_id)
    if account_id and account_id in accounts_meta:
        account = accounts.get(account_id)
        if account is not None and account.authorized:
            apply_grant(account_id, days)
            return

    user = get_user(user_id)
    user["entitled_days"] = int(user.get("entitled_days", 0)) + days
    save_bot_state()


async def complete_invitation(invitee_id, invite_code, invitee_account_id):

    """Consume a referral once, then award both parties after account connection."""
    codes, invites = invite_store()
    code_key, error = validate_invite_code(invitee_id, invite_code)
    if error:
        raise ValueError(error)

    info = codes[code_key]
    inviter_id = int(info["owner"])
    invitee_id = int(invitee_id)
    invite_id = new_numeric_id(invites)
    now = int(time.time())

    info.setdefault("used_by", []).append(invitee_id)
    info["uses"] = len(info["used_by"])
    info["last_used"] = now

    invite_settings = STATE.setdefault("invite_settings", {"inviter_days": INVITE_INVITER_DAYS, "invitee_days": INVITE_JOINER_DAYS})
    inviter_days = int(invite_settings.get("inviter_days", INVITE_INVITER_DAYS))
    invitee_days = int(invite_settings.get("invitee_days", INVITE_JOINER_DAYS))

    # Award the invitee on the newly connected account.
    add_days_to_user_or_account(invitee_id, invitee_days, invitee_account_id)
    # Record whether the inviter's reward became account time or an activatable credit,
    # so an invalid referral can revoke the correct balance later.
    inviter_account_id = find_user_account(inviter_id)
    inviter_account = accounts.get(inviter_account_id) if inviter_account_id else None
    inviter_reward_account_id = (
        inviter_account_id if inviter_account_id and inviter_account is not None and inviter_account.authorized else None
    )
    add_days_to_user_or_account(inviter_id, inviter_days)

    invites[invite_id] = {
        "id": invite_id,
        "code": code_key,
        "inviter_id": inviter_id,
        "invitee_id": invitee_id,
        "invitee_account_id": invitee_account_id,
        "created": now,
        "connected_at": now,
        "inviter_bonus_days": inviter_days,
        "invitee_bonus_days": invitee_days,
        "inviter_reward_account_id": inviter_reward_account_id,
        "inviter_reward_was_credit": inviter_reward_account_id is None,
        "last_activity_at": 0,
        "activity_count": 0,
        "activity_days": [],
        "active": False,
        "inactivity_reported": False,
        "review_status": "watching",
        "reward_revoked": False
    }

    invitee_user = get_user(invitee_id)
    invitee_user["invite_used"] = True
    invitee_user["invited_by"] = inviter_id
    invitee_user["invite_code_used"] = code_key
    invitee_user["invite_record_id"] = invite_id
    save_bot_state()

    await notify(
        inviter_id,
        f"🎉 دعوتت با موفقیت ثبت شد!\nکاربر: {user_label(invitee_id)}\n"
        f"🎁 {inviter_days} روز اشتراک اضافه شد.\n"
        f"تعداد استفاده از کدت: {info['uses']}/{INVITE_MAX_USES}"
    )
    await notify(
        invitee_id,
        f"✅ کد دعوت پذیرفته شد و سلف متصل شد.\n🎁 {invitee_days} روز اشتراک اضافه دریافت کردی."
    )
    await notify(
        OWNER_ID,
        f"🆕 دعوت جدید ثبت شد (#{invite_id})\n"
        f"دعوت‌کننده: {user_label(inviter_id)} [{inviter_id}]\n"
        f"دعوت‌شونده: {user_label(invitee_id)} [{invitee_id}]\n"
        f"کد: {code_key}\nوضعیت فعالیت: در انتظار استفاده واقعی از سلف"
    )
    return invitee_days


def record_invite_activity(account, event):

    """Track repeated, real outgoing group commands for referral quality review."""
    try:
        if not event.is_group or not event.out:
            return
        command = (event.raw_text or "").strip().split(maxsplit=1)
        # bind() invokes this only after a recognized self command handler
        # completes. Count the full supported command set, not just /GO and /N.
        if not command or not command[0].startswith("/"):
            return
        group_config = account.settings.get(str(event.chat_id), {})
        if not group_config.get("group_enabled", True):
            return
        holder = int(account.meta.get("bot_user", 0) or 0)
        if not holder:
            return
        _, invites = invite_store()
        now = int(time.time())
        today = datetime.fromtimestamp(now).strftime("%Y-%m-%d")
        changed = False
        for invite in invites.values():
            if int(invite.get("invitee_id", 0)) != holder:
                continue
            if invite.get("review_status") in ("valid", "invalid"):
                continue
            invite["activity_count"] = int(invite.get("activity_count", 0)) + 1
            days = invite.setdefault("activity_days", [])
            if today not in days:
                days.append(today)
                days.sort()
            invite["last_activity_at"] = now
            invite["activity_chat_id"] = int(event.chat_id)
            invite["activity_command"] = (event.raw_text or "").split()[0][:32]
            invite["active"] = (
                int(invite.get("activity_count", 0)) >= 3
                and len(invite.get("activity_days", [])) >= 2
            )
            if invite["active"]:
                invite["review_status"] = "active"
            changed = True
            break
        if changed:
            save_bot_state()
    except Exception as error:
        print("[INVITE ACTIVITY ERROR]", repr(error))


ADMIN_PERMISSION_LABELS = {
    "accounts": "📋 مشاهده و مدیریت اکانت‌ها",
    "codes": "🎟 ساخت و مدیریت کدهای ویژه",
    "broadcast": "📢 پیام همگانی",
    "invites": "👥 بررسی دعوت‌ها و اعتبارسنجی",
    "support": "📨 پشتیبانی و گفت‌وگو با کاربران"
}


def admin_has_permission(user_id, permission):

    user_id = int(user_id)

    # در حالت تست، حتی مالک و ادمین هم از نظر دسترسی مانند کاربر عادی هستند.
    if user_id in TEST_MODE_USERS:
        return False
    if user_id == OWNER_ID:
        return True
    if user_id not in [int(x) for x in STATE.get("admins", [])]:
        return False

    configured = STATE.setdefault("admin_permissions", {}).get(str(user_id))
    # ادمین‌های قدیمی تنظیمات قبلی خود را حفظ می‌کنند؛ اما Full Owner به‌صورت پیش‌فرض خاموش است.
    if configured is None:
        return permission in ADMIN_PERMISSION_LABELS

    if bool(configured.get("owner_full", False)):
        return True
    if permission == "owner_full":
        return False
    return bool(configured.get(permission, False))


def admin_permissions_panel(admin_id):

    permissions = STATE.setdefault("admin_permissions", {}).get(str(admin_id))
    if permissions is None:
        permissions = {key: True for key in ADMIN_PERMISSION_LABELS}
        permissions["owner_full"] = False

    full_owner = bool(permissions.get("owner_full", False))
    lines = [
        "👮 مدیریت دسترسی ادمین",
        "━━━━━━━━━━━━━━━━━━",
        f"کاربر: {user_label(admin_id)}",
        f"دسترسی کامل مالک: {'✅ فعال' if full_owner else '⛔ غیرفعال'}",
        "",
        "با فعال‌کردن دسترسی کامل مالک، تمام امکانات پنل مالک در اختیار این ادمین قرار می‌گیرد.",
        "این گزینه مستقل است و با «فعال‌سازی همه دسترسی‌های معمول» تغییر نمی‌کند.",
        "",
        "دسترسی‌های جداگانه:"
    ]
    rows = [[Button.inline(
        f"{'👑 لغو دسترسی کامل مالک' if full_owner else '👑 اعطای دسترسی کامل مالک'}",
        data=f"admfull:{admin_id}".encode()
    )]]

    for key, label in ADMIN_PERMISSION_LABELS.items():
        enabled = bool(permissions.get(key, False))
        lines.append(f"{'✅' if enabled else '⛔'} {label}")
        rows.append([Button.inline(
            f"{'🟢 فعال' if enabled else '⚪ غیرفعال'} | {label}",
            data=f"admperm:{admin_id}:{key}".encode()
        )])

    rows.append([Button.inline("⬅️ بازگشت به مدیریت ادمین‌ها", data=b"admins")])
    return "\n".join(lines), rows


def users_panel():

    users = list(STATE.get("users", {}).items())[-25:]
    lines = ["👥 کاربران ربات", "━━━━━━━━━━━━━━━━━━"]
    rows = []
    if not users:
        lines.append("هنوز کاربری ثبت نشده است.")
    for uid, user in reversed(users):
        lines.append(f"• {user.get('name') or uid} | {uid}")
        rows.append([Button.inline(
            f"🔎 {user.get('name') or uid} ({uid})",
            data=f"userdet:{uid}".encode()
        )])
    rows.append(back_button())
    return "\n".join(lines), rows


def user_detail_panel(user_id):

    user = get_user(int(user_id))
    inviter = user.get("invited_by")
    invite_text = f"توضیحات: اضافه شده توسط {user_label(inviter)} [{inviter}]" if inviter else "توضیحات: ثبت‌نام مستقیم / بدون کد دعوت"
    ticket_count = sum(1 for item in STATE.get("support_tickets", {}).values() if int(item.get("user_id", 0)) == int(user_id))
    account_id = find_user_account(int(user_id))
    username = f"@{user.get('username')}" if user.get("username") else "—"
    text = (
        f"👤 اطلاعات کاربر\n━━━━━━━━━━━━━━━━━━\n"
        f"نام: {user.get('name') or '—'}\n"
        f"شناسه: {user_id}\n"
        f"یوزرنیم: {username}\n"
        f"{invite_text}\n"
        f"کد دعوت استفاده‌شده: {user.get('invite_code_used') or '—'}\n"
        f"تعداد تیکت‌ها: {ticket_count}\n"
        f"اکانت متصل: {accounts_meta.get(account_id, {}).get('name', account_id) if account_id else 'ندارد'}\n"
        f"اعتبار آماده فعال‌سازی: {int(user.get('entitled_days', 0))} روز"
    )
    return text, [[Button.inline("⬅️ بازگشت به کاربران", data=b"users")]]


def support_store():

    STATE.setdefault("support_tickets", {})
    return STATE["support_tickets"]


def support_list_panel():

    tickets = list(support_store().values())[-20:]
    lines = ["📨 صندوق باگ‌ها و پیشنهادها", "━━━━━━━━━━━━━━━━━━"]
    rows = [[Button.inline("💬 باز کردن پیام‌رسان وب", data=b"supportapp")]]
    if not tickets:
        lines.append("تیکتی ثبت نشده است.")
    for item in reversed(tickets):
        status = "🟢 باز" if item.get("status", "open") == "open" else "⚫ بسته"
        lines.append(f"#{item['id']} | {item.get('kind_label', 'پیام')} | {user_label(item['user_id'])} | {status}")
        rows.append([Button.inline(
            f"#{item['id']} • {item.get('kind_label', 'پیام')} • {item.get('user_id')}",
            data=f"ticket:{item['id']}".encode()
        )])
    rows.append(back_button())
    return "\n".join(lines), rows


def support_ticket_panel(ticket_id):

    item = support_store().get(str(ticket_id))
    if not item:
        return "این گفت‌وگو پیدا نشد.", [back_button(b"supportlist")]
    history = item.get("messages", [])[-8:]
    lines = [
        f"💬 گفت‌وگوی #{ticket_id}",
        f"{item.get('kind_label', 'پیام')}  •  {user_label(item['user_id'])}",
        f"وضعیت: {'🟢 باز' if item.get('status', 'open') == 'open' else '⚫ بسته'}",
        "━━━━━━━━━━━━━━━━━━"
    ]
    for msg in history:
        sender = "👤 کاربر" if msg.get("from") == "user" else "🛟 پشتیبانی"
        stamp = datetime.fromtimestamp(int(msg.get("time", 0) or 0)).strftime("%H:%M") if msg.get("time") else ""
        preview = msg.get("text") or ""
        attachments = msg.get("attachments") or []
        if attachments:
            preview += ("\n" if preview else "") + "📎 " + "، ".join(a.get("name", "فایل") for a in attachments)
        elif msg.get("media") and not attachments:
            preview += ("\n" if preview else "") + "📎 رسانه"
        lines.extend([f"{sender}  ·  {stamp}", f"❝ {preview[:350] or 'پیام رسانه‌ای'} ❞", "────────────"])
    rows = [[Button.inline("✍️ پاسخ / ادامه گفت‌وگو", data=f"ticketreply:{ticket_id}".encode())]]
    if item.get("status", "open") == "open":
        rows.append([Button.inline("🔒 بستن گفت‌وگو", data=f"ticketclose:{ticket_id}".encode())])
    rows.append([Button.inline("⬅️ صندوق پشتیبانی", data=b"supportlist")])
    return "\n".join(lines), rows



async def persist_support_telegram_media(message):
    """ذخیره نسخه قابل نمایش رسانه‌های ارسال‌شده از خود تلگرام برای تاریخچه مینی‌اپ."""
    if not getattr(message, "media", None):
        return []
    try:
        payload = await message.download_media(file=bytes)
        if not payload:
            return []
        file_obj = getattr(message, "file", None)
        original = getattr(file_obj, "name", None) or "telegram-media"
        mime = getattr(file_obj, "mime_type", None) or mimetypes.guess_type(original)[0] or "application/octet-stream"
        suffix = Path(original).suffix[:12]
        file_id = uuid.uuid4().hex
        path = SUPPORT_MEDIA_DIR / f"{file_id}{suffix}"
        path.write_bytes(payload)
        return [{"id": file_id, "name": original, "mime": mime, "size": len(payload), "path": str(path)}]
    except Exception as error:
        print("[SUPPORT MEDIA SAVE ERROR]", repr(error))
        return []


async def relay_ticket_message(event, target_id, header=""):

    message = event.message
    body = (message.message or "").strip()
    caption = (header + ("\n" if header and body else "") + body).strip()
    if message.media:
        try:
            payload = await message.download_media(file=bytes)
            if payload:
                document = getattr(message, "document", None)
                attributes = getattr(document, "attributes", None) if document else None
                mime_type = getattr(document, "mime_type", None) if document else None
                await bot.send_file(
                    int(target_id), payload,
                    caption=caption or None,
                    attributes=attributes,
                    mime_type=mime_type,
                    force_document=False
                )
                return
        except Exception as error:
            print("[TICKET MEDIA RELAY ERROR]", repr(error))
        try:
            await message.forward_to(int(target_id))
            return
        except Exception as error:
            print("[TICKET FORWARD ERROR]", repr(error))
            await bot.send_message(int(target_id), caption or "⚠️ دریافت رسانه ناموفق بود.")
            return
    await bot.send_message(int(target_id), caption or "[پیام خالی]")



# =========================================================
# SUPPORT MINI APP API (Telegram WebApp + aiohttp)
# =========================================================

def verify_webapp_init_data(init_data):
    """اعتبارسنجی امن initData تلگرام؛ هرگز به user_id ارسالی کلاینت اعتماد نمی‌کنیم."""
    if not init_data or len(init_data) > 8192:
        return None
    try:
        pairs = dict(urllib.parse.parse_qsl(init_data, keep_blank_values=True))
        received_hash = pairs.pop("hash", "")
        auth_date = int(pairs.get("auth_date", "0"))
        if not received_hash or abs(int(time.time()) - auth_date) > 86400:
            return None
        data_check = "\n".join(f"{k}={v}" for k, v in sorted(pairs.items()))
        secret = hmac.new(b"WebAppData", BOT_TOKEN.encode(), hashlib.sha256).digest()
        expected = hmac.new(secret, data_check.encode(), hashlib.sha256).hexdigest()
        if not hmac.compare_digest(expected, received_hash):
            return None
        user = json.loads(pairs.get("user", "{}"))
        if not user.get("id"):
            return None
        return user
    except Exception:
        return None


def webapp_user(request):
    auth = request.headers.get("Authorization", "")
    raw = auth[4:].strip() if auth.lower().startswith("tma ") else request.headers.get("X-Telegram-Init-Data", "")
    user = verify_webapp_init_data(raw)
    if not user:
        raise web.HTTPUnauthorized(text="Telegram session invalid or expired")
    return user


def webapp_is_staff(user_id):
    return admin_has_permission(int(user_id), "support")


def webapp_message_view(ticket_id, msg):
    media = msg.get("attachments") or []
    return {
        "id": msg.get("id", ""),
        "from": msg.get("from", "user"),
        "sender_id": int(msg.get("sender_id", 0) or 0),
        "text": msg.get("text", ""),
        "time": int(msg.get("time", 0) or 0),
        "attachments": [
            {"id": a.get("id"), "name": a.get("name", "file"), "mime": a.get("mime", "application/octet-stream"),
             "size": int(a.get("size", 0)), "url": f"/api/media/{ticket_id}/{a.get('id')}"}
            for a in media if a.get("id")
        ]
    }


async def support_api_me(request):
    user = webapp_user(request)
    uid = int(user["id"])
    await touch_user_id(uid, user)
    return web.json_response({"id": uid, "name": user.get("first_name", "کاربر"), "username": user.get("username", ""), "staff": webapp_is_staff(uid)})


async def touch_user_id(uid, tg_user):
    users = STATE.setdefault("users", {})
    item = users.setdefault(str(uid), {})
    full_name = " ".join(x for x in [tg_user.get("first_name", ""), tg_user.get("last_name", "")] if x).strip()
    item["name"] = full_name or item.get("name") or str(uid)
    if tg_user.get("username"):
        item["username"] = tg_user["username"]
    save_bot_state()


async def support_api_tickets(request):
    user = webapp_user(request)
    uid = int(user["id"])
    staff = webapp_is_staff(uid)
    result = []
    tickets = support_store()
    for item in tickets.values():
        if not staff and int(item.get("user_id", 0)) != uid:
            continue
        msgs = item.get("messages", [])
        last = msgs[-1] if msgs else {}
        result.append({"id": str(item.get("id")), "kind": item.get("kind_label", "گفت‌وگو"),
                       "status": item.get("status", "open"), "created": int(item.get("created", 0)),
                       "user": user_label(item.get("user_id", 0)),
                       "last": (last.get("text") or ("📎 فایل پیوست" if last.get("attachments") or last.get("media") else "گفت‌وگو آغاز شد"))[:120],
                       "last_time": int(last.get("time", 0) or item.get("created", 0))})
    result.sort(key=lambda x: x["last_time"], reverse=True)
    return web.json_response({"tickets": result})


async def support_api_create_ticket(request):
    user = webapp_user(request)
    uid = int(user["id"])
    data = await request.json()
    kind = "suggestion" if data.get("kind") == "suggestion" else "bug"
    label = "پیشنهاد بروزرسانی" if kind == "suggestion" else "گزارش باگ"
    tickets = support_store()
    ticket_id = new_numeric_id(tickets)
    item = {"id": ticket_id, "user_id": uid, "kind": kind, "kind_label": label,
            "status": "open", "created": int(time.time()), "messages": []}
    tickets[ticket_id] = item
    save_bot_state()
    return web.json_response({"id": ticket_id, "status": "open"}, status=201)


async def support_api_messages(request):
    user = webapp_user(request)
    uid = int(user["id"])
    ticket_id = request.match_info["ticket_id"]
    item = support_store().get(ticket_id)
    if not item:
        raise web.HTTPNotFound(text="Conversation not found")
    if int(item.get("user_id", 0)) != uid and not webapp_is_staff(uid):
        raise web.HTTPForbidden(text="Access denied")
    return web.json_response({"ticket": {"id": ticket_id, "kind": item.get("kind_label", "گفت‌وگو"), "status": item.get("status", "open")},
                              "messages": [webapp_message_view(ticket_id, m) for m in item.get("messages", [])]})


async def support_api_send_message(request):
    user = webapp_user(request)
    uid = int(user["id"])
    ticket_id = request.match_info["ticket_id"]
    item = support_store().get(ticket_id)
    if not item:
        raise web.HTTPNotFound(text="Conversation not found")
    staff = webapp_is_staff(uid)
    if int(item.get("user_id", 0)) != uid and not staff:
        raise web.HTTPForbidden(text="Access denied")
    if item.get("status", "open") != "open":
        raise web.HTTPConflict(text="Conversation is closed")

    reader = await request.multipart()
    body = ""
    attachments = []
    total_upload_bytes = 0
    while True:
        part = await reader.next()
        if part is None:
            break
        if part.name == "text":
            body = (await part.text()).strip()[:4000]
        elif part.name == "file":
            original = Path(part.filename or "attachment").name[:160]
            data = await part.read(decode=False)
            if not data:
                continue
            if len(data) > SUPPORT_MAX_UPLOAD:
                raise web.HTTPRequestEntityTooLarge(max_size=SUPPORT_MAX_UPLOAD, actual_size=len(data))
            total_upload_bytes += len(data)
            if total_upload_bytes > SUPPORT_MAX_UPLOAD * 2 or len(attachments) >= 10:
                raise web.HTTPRequestEntityTooLarge(max_size=SUPPORT_MAX_UPLOAD * 2, actual_size=total_upload_bytes)
            file_id = uuid.uuid4().hex
            suffix = Path(original).suffix[:12]
            path = SUPPORT_MEDIA_DIR / f"{file_id}{suffix}"
            path.write_bytes(data)
            attachments.append({"id": file_id, "name": original, "mime": part.headers.get("Content-Type") or mimetypes.guess_type(original)[0] or "application/octet-stream", "size": len(data), "path": str(path)})
    if not body and not attachments:
        raise web.HTTPBadRequest(text="Empty message")

    msg = {"id": uuid.uuid4().hex, "from": "staff" if staff else "user", "sender_id": uid,
           "text": body, "attachments": attachments, "media": bool(attachments), "time": int(time.time())}
    item.setdefault("messages", []).append(msg)
    save_bot_state()

    if staff:
        target = int(item["user_id"])
        try:
            await bot.send_message(target, f"💬 پاسخ تازه پشتیبانی — گفت‌وگوی #{ticket_id}\n{body}" if body else f"💬 فایل تازه از پشتیبانی — گفت‌وگوی #{ticket_id}")
            for a in attachments:
                await bot.send_file(target, a["path"], caption=a["name"])
        except Exception as e:
            print("[WEB SUPPORT USER NOTIFY ERROR]", repr(e))
    else:
        staff_targets = set([OWNER_ID] + [int(x) for x in STATE.get("admins", []) if admin_has_permission(int(x), "support")])
        for target in staff_targets:
            try:
                await bot.send_message(target, f"📨 پیام تازه در گفت‌وگوی #{ticket_id} از {user_label(uid)}\n{body or '📎 فایل پیوست'}",
                    buttons=[[Button.inline("باز کردن گفت‌وگو", data=f"ticket:{ticket_id}".encode())]])
                for a in attachments:
                    await bot.send_file(target, a["path"], caption=a["name"])
            except Exception as e:
                print("[WEB SUPPORT STAFF NOTIFY ERROR]", repr(e))
    return web.json_response({"message": webapp_message_view(ticket_id, msg)}, status=201)


async def support_api_media(request):
    user = webapp_user(request)
    uid = int(user["id"])
    ticket_id = request.match_info["ticket_id"]
    file_id = request.match_info["file_id"]
    item = support_store().get(ticket_id)
    if not item or (int(item.get("user_id", 0)) != uid and not webapp_is_staff(uid)):
        raise web.HTTPForbidden(text="Access denied")
    for msg in item.get("messages", []):
        for a in msg.get("attachments", []):
            if a.get("id") == file_id:
                path = Path(a.get("path", ""))
                if not path.is_file():
                    raise web.HTTPNotFound(text="File missing")
                mime = a.get("mime", "application/octet-stream")
                inline = mime in ("image/jpeg", "image/png", "image/gif", "image/webp", "image/avif") or mime.startswith(("audio/", "video/"))
                original_name = next((x.get("name") for m in item.get("messages", []) for x in m.get("attachments", []) if x.get("id") == file_id), path.name)
                disposition = "inline" if inline else "attachment"
                safe_name = urllib.parse.quote(str(original_name or path.name))
                return web.FileResponse(path, headers={"Content-Type": mime,
                    "Content-Disposition": f"{disposition}; filename*=UTF-8''{safe_name}",
                    "X-Content-Type-Options": "nosniff"})
    raise web.HTTPNotFound(text="File not found")


async def support_webapp_page(request):
    return web.FileResponse(Path(__file__).parent / "webapp" / "index.html")


async def start_support_web_server():
    app = web.Application(client_max_size=SUPPORT_MAX_UPLOAD * 2 + 1024 * 1024)
    app.router.add_get("/", support_webapp_page)
    app.router.add_get("/api/me", support_api_me)
    app.router.add_get("/api/tickets", support_api_tickets)
    app.router.add_post("/api/tickets", support_api_create_ticket)
    app.router.add_get("/api/tickets/{ticket_id}", support_api_messages)
    app.router.add_post("/api/tickets/{ticket_id}/messages", support_api_send_message)
    app.router.add_get("/api/media/{ticket_id}/{file_id}", support_api_media)
    runner = web.AppRunner(app, access_log=None)
    await runner.setup()
    port = int(os.environ.get("PORT", "8080"))
    site = web.TCPSite(runner, "0.0.0.0", port)
    await site.start()
    print(f"[SUPPORT WEBAPP] listening on 0.0.0.0:{port}; WEBAPP_URL configured={bool(WEBAPP_URL)}")
    return runner


async def send_support_webapp_button(user_id):
    if not WEBAPP_URL:
        await bot.send_message(user_id, "برای فعال‌سازی مینی‌اپ، متغیر WEBAPP_URL را در Railway روی دامنه HTTPS سرویس تنظیم کن.")
        return
    url = f"https://api.telegram.org/bot{BOT_TOKEN}/sendMessage"
    payload = {"chat_id": int(user_id), "text": "📨 مرکز گفت‌وگو با پشتیبانی\nبرای ورود به پیام‌رسان، دکمه زیر را بزن:",
               "reply_markup": {"inline_keyboard": [[{"text": "💬 باز کردن پیام‌رسان", "web_app": {"url": WEBAPP_URL}}]]}}
    async with ClientSession() as session:
        async with session.post(url, json=payload, timeout=20) as response:
            if response.status >= 300:
                print("[WEBAPP BUTTON ERROR]", response.status, (await response.text())[:500])
                await bot.send_message(user_id, "ساخت دکمه مینی‌اپ ناموفق بود؛ تنظیم WEBAPP_URL و دامنه Railway را بررسی کن.")


def invite_user_panel(user_id):

    user = get_user(user_id)
    codes, invites = invite_store()
    code = user.get("invite_code")
    info = codes.get(code) if code else None
    last_created = int(user.get("invite_last_created", 0) or 0)
    remaining = max(0, INVITE_CREATE_INTERVAL - (int(time.time()) - last_created)) if last_created else 0
    used = int(info.get("uses", 0)) if info else 0
    successful = sum(1 for item in invites.values() if int(item.get("inviter_id", 0)) == int(user_id))
    left = max(0, INVITE_MAX_USES - used)

    lines = [
        "🎟 کد دعوت",
        "━━━━━━━━━━━━━━━━━━",
        f"دعوت‌های ثبت‌شده: {successful}",
        f"ظرفیت مصرف کد فعلی: {used}/{INVITE_MAX_USES}",
        f"دفعات باقی‌مانده کد فعلی: {left}",
        "هر کد حداکثر ۳ بار استفاده می‌شود.",
        "هر کاربر فقط یک‌بار می‌تواند از سیستم دعوت استفاده کند.",
        "ساخت کد جدید: هر ۱۴ روز یک‌بار.",
        f"جایزه فعلی: دعوت‌کننده {int(STATE.get('invite_settings', {}).get('inviter_days', INVITE_INVITER_DAYS))} روز؛ دعوت‌شونده {int(STATE.get('invite_settings', {}).get('invitee_days', INVITE_JOINER_DAYS))} روز.",
        ""
    ]
    rows = []
    if info:
        lines.append(f"کد فعلی: `{code}`")
        if left == 0:
            lines.append("⚠️ ظرفیت این کد تکمیل شده است.")
        rows.append([Button.inline("📋 نمایش کد دعوت من", data=b"invshow")])
    else:
        lines.append("هنوز کد دعوتی نساخته‌ای.")

    if remaining > 0:
        days = remaining // 86400
        hours = (remaining % 86400) // 3600
        minutes = (remaining % 3600) // 60
        lines.append(f"⏳ زمان باقی‌مانده تا امکان ساخت کد بعدی: {days} روز و {hours} ساعت و {minutes} دقیقه")
        rows.append([Button.inline("⏳ زمان ساخت کد بعدی", data=b"invshow")])
    else:
        rows.append([Button.inline("➕ ساخت کد دعوت", data=b"invmake")])

    rows.append([Button.inline("✍️ وارد کردن کد دعوت", data=b"inventer")])
    rows.append(back_button())
    return "\n".join(lines), rows


def owner_invites_panel():

    _, invites = invite_store()
    items = list(invites.values())[-15:]
    lines = ["👥 کاربران دعوت‌شده", "━━━━━━━━━━━━━━━━━━"]
    rows = []
    if not items:
        lines.append("هنوز دعوتی ثبت نشده است.")
    for item in reversed(items):
        state = {
            "watching": "🟡 در حال پایش", "active": "🟢 فعال",
            "pending": "🟠 نیازمند بررسی", "valid": "✅ معتبر",
            "invalid": "❌ نامعتبر"
        }.get(item.get("review_status", "active" if item.get("active") else "watching"), "—")
        lines.append(
            f"#{item['id']} | {user_label(item['invitee_id'])}\n"
            f"دعوت‌کننده: {user_label(item['inviter_id'])}\nوضعیت: {state}"
        )
        rows.append([Button.inline(
            f"🔎 جزئیات دعوت #{item['id']}",
            data=f"invdet:{item['id']}".encode()
        )])
    rows.append(back_button())
    return "\n".join(lines), rows


def owner_invite_detail(invite_id):

    _, invites = invite_store()
    item = invites.get(str(invite_id))
    if not item:
        return "این دعوت پیدا نشد.", [back_button(b"invlist")]
    review = item.get("review_status", "active" if item.get("active") else "watching")
    review_text = {
        "watching": "🟡 در حال پایش",
        "active": "🟢 فعال",
        "pending": "🟠 نیازمند بررسی ادمین/مالک",
        "valid": "✅ معتبر تأیید شد",
        "invalid": "❌ نامعتبر؛ جایزه دعوت‌کننده لغو شد"
    }.get(review, review)
    text = (
        f"👥 جزئیات دعوت #{invite_id}\n━━━━━━━━━━━━━━━━━━\n"
        f"دعوت‌کننده: {user_label(item['inviter_id'])} [{item['inviter_id']}]\n"
        f"دعوت‌شونده: {user_label(item['invitee_id'])} [{item['invitee_id']}]\n"
        f"کد: {item.get('code', '—')}\n"
        f"وضعیت: {review_text}\n"
        f"تعداد فعالیت ثبت‌شده: {int(item.get('activity_count', 0))}\n"
        f"روزهای فعال: {len(item.get('activity_days', []))}\n"
        f"آخرین فعالیت: {datetime.fromtimestamp(int(item.get('last_activity_at', 0))).strftime('%Y-%m-%d %H:%M') if item.get('last_activity_at') else 'ثبت نشده'}\n"
        f"جایزه دعوت‌کننده: {item.get('inviter_bonus_days', INVITE_INVITER_DAYS)} روز\n"
        f"جایزه دعوت‌شونده: {item.get('invitee_bonus_days', INVITE_JOINER_DAYS)} روز\n"
        f"تاریخ ثبت: {datetime.fromtimestamp(int(item.get('created', 0))).strftime('%Y-%m-%d %H:%M')}"
    )
    rows = [
        [Button.inline("✏️ تغییر جایزه دعوت‌کننده", data=f"invedit:{invite_id}:inviter".encode())],
        [Button.inline("✏️ تغییر جایزه دعوت‌شونده", data=f"invedit:{invite_id}:invitee".encode())]
    ]
    if review == "pending":
        rows.append([
            Button.inline("✅ معتبر است", data=f"invvalid:{invite_id}".encode()),
            Button.inline("❌ نامعتبر؛ لغو جایزه دعوت‌کننده", data=f"invinvalid:{invite_id}".encode())
        ])
    rows.append([Button.inline("⬅️ بازگشت به دعوت‌ها", data=b"invlist")])
    return text, rows


def find_user_account(user_id):

    for account_id, meta in accounts_meta.items():

        if meta.get("kind") == "user" and meta.get("bot_user") == user_id:
            return account_id

    return None


# ---------------------------------------------------------
# ACCOUNT HELPERS
# ---------------------------------------------------------

def load_accounts_meta():

    global accounts_meta

    try:

        if ACCOUNTS_FILE.exists():

            data = json.loads(ACCOUNTS_FILE.read_text(encoding="utf-8"))
            accounts_meta = data if isinstance(data, dict) else {}

        else:

            accounts_meta = {}

    except Exception as error:

        print("[ACCOUNTS LOAD ERROR]", repr(error))
        accounts_meta = {}


def save_accounts_meta():

    temporary = ACCOUNTS_FILE.with_suffix(".tmp")

    temporary.write_text(
        json.dumps(accounts_meta, ensure_ascii=False, indent=2),
        encoding="utf-8"
    )

    temporary.replace(ACCOUNTS_FILE)


def migrate_legacy():

    """اگر قبلاً با نسخه‌ی تک‌اکانتی وارد شده‌ای، همان اکانت به‌عنوان a1 منتقل می‌شود."""

    old_session = DATA_DIR / "mafia_auto_manager.session"

    if accounts_meta or not old_session.exists():
        return

    folder = ACCOUNTS_DIR / "a1"
    folder.mkdir(parents=True, exist_ok=True)

    moves = [
        ("mafia_auto_manager.session", "session.session"),
        ("mafia_settings.json", "mafia_settings.json"),
        ("mafia_price_history.json", "mafia_price_history.json"),
        ("mafia_price_learning_state.json", "mafia_price_learning_state.json"),
        ("mafia_battle_settings.json", "mafia_battle_settings.json"),
    ]

    for old_name, new_name in moves:

        source = DATA_DIR / old_name

        if source.exists():
            source.replace(folder / new_name)

    accounts_meta["a1"] = {
        "name": "اکانت اصلی",
        "user_id": None,
        "kind": "owner",
        "bot_user": OWNER_ID,
        "enabled": True,
        "expires_at": None,
        "created": int(time.time())
    }

    save_accounts_meta()

    print("[MIGRATE] Legacy session moved to account a1")


def new_account_id():

    numbers = [
        int(key[1:])
        for key in accounts_meta
        if key[1:].isdigit()
    ]

    return f"a{max(numbers, default=0) + 1}"


def load_account_state(account):

    token = CUR.set(account)

    try:

        load_settings()
        load_price_history()
        load_battle_settings()

    finally:

        CUR.reset(token)


def _auto_proxy_candidate(account_id):
    """Choose a recently TCP-verified proxy only when both master and account switches are ON."""
    if PROXYFINDER is None:
        return None
    pfcfg = PROXYFINDER.cfg()
    meta = accounts_meta.get(account_id, {})
    if not pfcfg.get("auto_connect_enabled", False) or not meta.get("auto_proxy_enabled", False):
        return None
    candidates = []
    for item in pfcfg.get("results", []):
        if not isinstance(item, dict) or item.get("status") != "TCP_OK" or not item.get("host"):
            continue
        try:
            port = int(item.get("port", 0) or 0)
            latency = float(item.get("latency_ms") or 10**9)
        except (TypeError, ValueError):
            continue
        if 1 <= port <= 65535:
            candidates.append((latency, item))
    if not candidates:
        return None
    candidates.sort(key=lambda pair: pair[0])
    candidates = [item for _, item in candidates]
    opted = sorted(k for k, v in accounts_meta.items() if v.get("auto_proxy_enabled", False))
    try:
        slot = opted.index(account_id)
    except ValueError:
        slot = 0
    return candidates[slot % len(candidates)]


def _new_account_telegram_client(session_string, proxy_item=None):
    kwargs = {}
    if proxy_item:
        host = str(proxy_item.get("host") or "")
        port = int(proxy_item.get("port") or 0)
        if not host or not (1 <= port <= 65535):
            raise ValueError("اطلاعات پروکسی نامعتبر است.")
        if str(proxy_item.get("type", "")).upper() == "MTPROTO":
            mtproxy_module = getattr(connection, "tcpmtproxy", None)
            mtproxy_class = getattr(mtproxy_module, "ConnectionTcpMTProxyRandomizedIntermediate", None)
            if mtproxy_class is None:
                raise RuntimeError("نسخه Telethon از MTProto proxy پشتیبانی لازم را ندارد.")
            secret = str(proxy_item.get("secret") or "")
            if not secret:
                raise ValueError("Secret پروکسی MTProto خالی است.")
            kwargs["connection"] = mtproxy_class
            kwargs["proxy"] = (host, port, secret)
        elif str(proxy_item.get("type", "")).upper() == "SOCKS5":
            try:
                import socks
            except Exception as exc:
                raise RuntimeError("کتابخانه PySocks نصب نیست؛ اتصال SOCKS5 ممکن نیست.") from exc
            kwargs["proxy"] = (socks.SOCKS5, host, port, True,
                               proxy_item.get("username") or None,
                               proxy_item.get("password") or None)
        else:
            raise ValueError("نوع پروکسی برای اتصال سلف پشتیبانی نمی‌شود.")
    return TelegramClient(StringSession(session_string), API_ID, API_HASH, **kwargs)


async def configure_account_auto_proxy(account_id, enabled=None):
    """Apply a user's explicit proxy preference by safely rebuilding only that account client."""
    meta = accounts_meta.get(account_id)
    if meta is None:
        return {"ok": False, "message": "اکانت پیدا نشد."}
    previous = bool(meta.get("auto_proxy_enabled", False))
    if enabled is not None:
        meta["auto_proxy_enabled"] = bool(enabled)
    desired = bool(meta.get("auto_proxy_enabled", False))
    global_enabled = bool(PROXYFINDER and PROXYFINDER.cfg().get("auto_connect_enabled", False))
    proxy_item = _auto_proxy_candidate(account_id) if global_enabled and desired else None
    if global_enabled and desired and proxy_item is None:
        meta["auto_proxy_enabled"] = previous
        return {"ok": False, "message": "پروکسی سالم و آزمایش‌شده‌ای موجود نیست؛ ابتدا جست‌وجو و تست را اجرا کن."}

    account = accounts.get(account_id)
    if account is None or account.client is None:
        save_accounts_meta()
        return {"ok": True, "message": "تنظیم ذخیره شد و هنگام اتصال بعدی اعمال می‌شود."}

    new_fingerprint = PROXYFINDER.fingerprint(proxy_item) if proxy_item and PROXYFINDER else ""
    current_fingerprint = str(meta.get("auto_proxy_fingerprint") or "")
    if new_fingerprint == current_fingerprint and account.client.is_connected():
        save_accounts_meta()
        return {"ok": True, "message": "این پروکسی از قبل روی اکانت فعال است."}
    if not proxy_item and not current_fingerprint and account.client.is_connected():
        save_accounts_meta()
        return {"ok": True, "message": "اکانت از قبل اتصال مستقیم دارد."}

    old_client = account.client
    try:
        session_string = old_client.session.save()
    except Exception as exc:
        meta["auto_proxy_enabled"] = previous
        return {"ok": False, "message": "ذخیره نشست فعلی ممکن نشد: " + type(exc).__name__}

    pending_tasks = []
    for group in (account.tasks, account.battle_tasks, account.energy_tasks,
                  account.word_tasks, account.printshop_tasks):
        pending_tasks.extend(t for t in group.values() if t and not t.done())
    account.stop_tasks()
    if pending_tasks:
        await asyncio.gather(*pending_tasks, return_exceptions=True)
    try:
        await old_client.disconnect()
    except Exception:
        pass

    account.handlers_attached = False
    try:
        new_client = _new_account_telegram_client(session_string, proxy_item)
        await new_client.connect()
        authorized = await new_client.is_user_authorized()
        if not authorized:
            raise RuntimeError("تلگرام نشست را روی اتصال جدید تأیید نکرد.")
        account.client = new_client
        account.authorized = True
        meta["auto_proxy_fingerprint"] = new_fingerprint
        meta["auto_proxy_last_error"] = ""
        attach_handlers(account)
        resume_account(account)
        save_accounts_meta()
        return {"ok": True, "message": ("پروکسی به اکانت وصل شد." if proxy_item else "اتصال مستقیم اکانت فعال شد.")}
    except Exception as exc:
        try:
            if "new_client" in locals():
                await new_client.disconnect()
        except Exception:
            pass
        # Roll back to a direct connection so a bad public proxy cannot strand the session.
        try:
            direct_client = _new_account_telegram_client(session_string, None)
            await direct_client.connect()
            authorized = await direct_client.is_user_authorized()
            account.client = direct_client
            account.authorized = bool(authorized)
            account.handlers_attached = False
            if authorized:
                attach_handlers(account)
                resume_account(account)
            meta["auto_proxy_fingerprint"] = ""
            meta["auto_proxy_last_error"] = type(exc).__name__ + ": " + str(exc)[:180]
            if proxy_item:
                meta["auto_proxy_enabled"] = False
            save_accounts_meta()
            return {"ok": False, "message": "اتصال با پروکسی شکست خورد؛ اکانت به اتصال مستقیم برگشت. " + type(exc).__name__}
        except Exception as rollback_exc:
            account.authorized = False
            meta["auto_proxy_fingerprint"] = ""
            meta["auto_proxy_last_error"] = type(rollback_exc).__name__
            meta["auto_proxy_enabled"] = False
            save_accounts_meta()
            return {"ok": False, "message": "پروکسی و بازگشت مستقیم هر دو شکست خوردند: " + type(rollback_exc).__name__}


async def apply_auto_proxy_settings_to_accounts():
    """Apply master switch changes and newly discovered proxies to opted-in accounts."""
    result = {"applied": 0, "failed": 0}
    if not PROXYFINDER:
        return result
    for account_id, meta in list(accounts_meta.items()):
        account = accounts.get(account_id)
        if account is None or not account.authorized:
            continue
        if not PROXYFINDER.cfg().get("auto_connect_enabled", False) or not meta.get("auto_proxy_enabled", False):
            if meta.get("auto_proxy_fingerprint"):
                outcome = await configure_account_auto_proxy(account_id, False)
                # Preserve the user's preference when only the global switch is OFF.
                if not PROXYFINDER.cfg().get("auto_connect_enabled", False):
                    meta["auto_proxy_enabled"] = True
                    save_accounts_meta()
                if outcome.get("ok"): result["applied"] += 1
                else: result["failed"] += 1
            continue
        candidate = _auto_proxy_candidate(account_id)
        fingerprint = PROXYFINDER.fingerprint(candidate) if candidate else ""
        if candidate and fingerprint != str(meta.get("auto_proxy_fingerprint") or ""):
            outcome = await configure_account_auto_proxy(account_id, True)
            if outcome.get("ok"): result["applied"] += 1
            else: result["failed"] += 1
    return result


async def start_account(account_id, account_client=None):

    proxy_item = None
    session_string = None
    if account_client is None:
        session_string = await load_session_string(account_id)
        proxy_item = _auto_proxy_candidate(account_id)
        try:
            account_client = _new_account_telegram_client(session_string, proxy_item)
        except Exception as proxy_exc:
            print("[AUTO PROXY CLIENT BUILD ERROR]", account_id, type(proxy_exc).__name__)
            account_client = _new_account_telegram_client(session_string, None)
            proxy_item = None
            accounts_meta.get(account_id, {})["auto_proxy_enabled"] = False
            save_accounts_meta()

    account = Account(account_id, account_client)
    accounts[account_id] = account
    load_account_state(account)

    try:
        if not account.client.is_connected():
            await account.client.connect()
    except Exception as connect_exc:
        if proxy_item is None or session_string is None:
            raise
        print("[AUTO PROXY CONNECT ERROR]", account_id, type(connect_exc).__name__)
        try:
            await account.client.disconnect()
        except Exception:
            pass
        account.client = _new_account_telegram_client(session_string, None)
        await account.client.connect()
        accounts_meta.get(account_id, {})["auto_proxy_enabled"] = False
        accounts_meta.get(account_id, {})["auto_proxy_fingerprint"] = ""
        save_accounts_meta()
        proxy_item = None

    account.authorized = await account.client.is_user_authorized()
    if account.authorized:
        if proxy_item and PROXYFINDER:
            accounts_meta.get(account_id, {})["auto_proxy_fingerprint"] = PROXYFINDER.fingerprint(proxy_item)
            save_accounts_meta()
        elif accounts_meta.get(account_id, {}).get("auto_proxy_fingerprint"):
            accounts_meta.get(account_id, {})["auto_proxy_fingerprint"] = ""
            save_accounts_meta()
        attach_handlers(account)
        resume_account(account)
    return account


def resume_account(account):

    """کارهایی که قبل از ری‌استارت/خاموشی در حال اجرا بودند، دوباره ادامه پیدا می‌کنند."""

    if not account.authorized or not account.is_active():
        return

    token = CUR.set(account)

    try:

        for key, config in list(account.settings.items()):

            if isinstance(config, dict) and config.get("running") and config.get("group_enabled", True) and account.feature("factory"):

                chat_id = int(key)
                task = account.tasks.get(chat_id)

                if task is None or task.done():

                    account.tasks[chat_id] = asyncio.create_task(
                        automatic_loop(chat_id, skip_first=True)
                    )

                    print(f"[RESUME] factory {account.id} chat={chat_id}")

        for key, config in list(account.settings.items()):

            if isinstance(config, dict) and config.get("group_enabled", True):

                if account.feature("printshop") and config.get("printshop_enabled"):
                    chat_id = int(key)
                    task = account.printshop_tasks.get(chat_id)
                    if task is None or task.done():
                        account.printshop_tasks[chat_id] = asyncio.create_task(
                            printshop_loop(chat_id, skip_first=True)
                        )
                        print(f"[RESUME] printshop {account.id} chat={chat_id}")

                if account.feature("words"):
                    for item in get_word_items(config):
                        if item.get("on"):
                            start_word_loop(int(key), str(item.get("id")))

        for key, data in list(account.battle_settings.items()):

            if not isinstance(data, dict) or not account.feature("battle"):
                continue

            for target in list(data.get("targets", [])):

                chat_id = int(key)
                task_key = (chat_id, target)
                task = account.battle_tasks.get(task_key)

                if task is None or task.done():

                    account.battle_tasks[task_key] = asyncio.create_task(
                        automatic_battle_loop(chat_id, None, target)
                    )

                    print(f"[RESUME] battle {account.id} chat={chat_id} target={target}")

    finally:

        CUR.reset(token)


async def remove_account(account_id):

    account = accounts.pop(account_id, None)

    if account is not None:

        account.stop_tasks()

        try:
            if await account.client.is_user_authorized():
                await account.client.log_out()
        except Exception as error:
            print("[REMOVE LOGOUT ERROR]", repr(error))

        try:
            await account.client.disconnect()
        except Exception:
            pass

    accounts_meta.pop(account_id, None)
    save_accounts_meta()

    shutil.rmtree(ACCOUNTS_DIR / account_id, ignore_errors=True)


def bind(account, handler):

    async def wrapper(event):

        token = CUR.set(account)

        try:

            # سلف خاموش، مدت تمام‌شده یا خاموشی کلی: هیچ دستوری اجرا نمی‌شود
            if not account.is_active():
                return

            await handler(event)
            record_invite_activity(account, event)

        finally:
            CUR.reset(token)

    return wrapper


def attach_handlers(account):

    if account.handlers_attached:
        return

    account.client.add_event_handler(
        bind(account, command_handler),
        events.NewMessage(outgoing=True, pattern=COMMAND_PATTERN)
    )

    account.client.add_event_handler(
        bind(account, battle_command_handler),
        events.NewMessage(outgoing=True, pattern=BATTLE_PATTERN)
    )

    account.client.add_event_handler(
        bind(account, energy_watch_handler),
        events.NewMessage(incoming=True)
    )

    account.client.add_event_handler(
        bind(account, energy_watch_handler),
        events.MessageEdited(incoming=True)
    )

    # Silent game-data extraction: bank-command responses only; reply-based extraction is disabled.
    account.client.add_event_handler(
        bind(account, game_data_watch_handler),
        events.NewMessage(outgoing=True)
    )
    # Incoming messages are watched only for explicit anti-self warnings; no reply extraction.
    account.client.add_event_handler(
        bind(account, game_data_watch_handler),
        events.NewMessage(incoming=True)
    )
    account.client.add_event_handler(
        bind(account, game_data_watch_handler),
        events.MessageEdited(incoming=True)
    )

    account.handlers_attached = True


def remaining_text(meta):

    expires_at = meta.get("expires_at")

    if not expires_at:
        return "نامحدود"

    remaining = expires_at - time.time()

    if remaining <= 0:
        return "منقضی"

    days = remaining / 86400

    if days < 1:
        return f"{math.ceil(remaining / 3600)} ساعت"

    return f"{math.ceil(days)} روز"


def status_icon(account_id):

    account = accounts.get(account_id)

    if account is None:
        return "⚪"

    if not account.authorized:
        return "⚠️"

    return "🟢" if account.is_active() else "🔴"


def status_text(account_id):

    account = accounts.get(account_id)
    meta = accounts_meta.get(account_id, {})

    if account is not None and not account.authorized:
        return "⚠️ نیاز به ورود مجدد"

    if STATE.get("global_off"):
        return "⛔ خاموشی کلی توسط مالک"

    if account is not None and account.is_active():
        return "🟢 فعال"

    if meta.get("enabled"):
        return "⏰ منقضی شده"

    return "🔴 خاموش"


def disable_account(account_id):

    meta = accounts_meta.get(account_id)

    if meta is None:
        return

    meta["enabled"] = False
    save_accounts_meta()

    account = accounts.get(account_id)

    if account is not None:
        account.stop_tasks()


def apply_grant(account_id, days):

    """days روز به سلف اکانت اضافه می‌کند و آن را روشن می‌کند."""

    meta = accounts_meta[account_id]
    now = time.time()
    expires_at = meta.get("expires_at")

    if meta.get("enabled") and expires_at and expires_at > now:
        base = expires_at
    else:
        base = now

    meta["expires_at"] = int(base + days * 86400)
    meta["enabled"] = True

    save_accounts_meta()

    account = accounts.get(account_id)

    if account is not None:
        resume_account(account)


async def notify(user_id, text, buttons=None):

    try:

        await bot.send_message(user_id, text, buttons=buttons)

    except Exception as error:

        print("[NOTIFY ERROR]", user_id, repr(error))


async def expiry_watcher():

    while True:

        await asyncio.sleep(60)

        try:

            now = time.time()

            # دعوت‌هایی که تا ۷ روز پس از اتصال هیچ دستور گروهی واقعی اجرا نکرده‌اند، گزارش می‌شوند.
            _, invite_records = invite_store()
            for invite in invite_records.values():
                if invite.get("review_status") in ("active", "valid", "invalid", "pending") or invite.get("inactivity_reported"):
                    continue
                connected_at = int(invite.get("connected_at", invite.get("created", now)))
                if now - connected_at >= INVITE_ACTIVITY_WINDOW:
                    invite["inactivity_reported"] = True
                    invite["review_status"] = "pending"
                    save_bot_state()
                    report = (
                        f"⚠️ بررسی اعتبار دعوت (#{invite.get('id')})\n"
                        f"دعوت‌کننده: {user_label(invite.get('inviter_id'))} [{invite.get('inviter_id')}]\n"
                        f"دعوت‌شونده: {user_label(invite.get('invitee_id'))} [{invite.get('invitee_id')}]\n"
                        f"فعالیت ثبت‌شده: {int(invite.get('activity_count', 0))} دستور در {len(invite.get('activity_days', []))} روز\n"
                        "فعالیت کافی در ۷ روز نخست دیده نشده؛ درباره معتبر بودن دعوت تصمیم بگیرید."
                    )
                    buttons = [[
                        Button.inline("✅ معتبر", data=f"invvalid:{invite.get('id')}".encode()),
                        Button.inline("❌ نامعتبر؛ لغو جایزه دعوت‌کننده", data=f"invinvalid:{invite.get('id')}".encode())
                    ]]
                    await notify(OWNER_ID, report, buttons=buttons)
                    for admin_id in list(STATE.get("admins", [])):
                        if admin_has_permission(int(admin_id), "invites"):
                            await notify(int(admin_id), report, buttons=buttons)

            for account_id, meta in list(accounts_meta.items()):

                expires_at = meta.get("expires_at")

                if meta.get("enabled") and expires_at and now >= expires_at:

                    disable_account(account_id)

                    name = meta.get("name", account_id)

                    await notify(
                        OWNER_ID,
                        f"⏰ مدت اکانت «{name}» تمام شد و سلفش خاموش شد."
                    )

                    holder = meta.get("bot_user")

                    if meta.get("kind") == "user" and holder:

                        await notify(
                            holder,
                            "⏰ مدت سلف تو تمام شد.\n"
                            "برای ادامه از /start «خرید سلف» یا «کد ویژه» را بزن."
                        )

        except Exception as error:

            print("[EXPIRY WATCHER ERROR]", repr(error))


# ---------------------------------------------------------
# SPECIAL CODES / PURPOSES
# ---------------------------------------------------------

def normalize_code(text):

    return re.sub(r"[^A-Z0-9]", "", normalize_digits(text or "").upper())


def make_code():

    raw = secrets.token_hex(4).upper()

    return f"{raw[:4]}-{raw[4:]}"


def find_code(text):

    wanted = normalize_code(text)

    for code, info in STATE["codes"].items():

        if normalize_code(code) == wanted:
            return code, info

    return None, None


def validate_purpose(user_id, purpose):

    """(days, خطا) را برمی‌گرداند. هیچ چیزی را مصرف نمی‌کند."""

    kind = purpose["kind"]

    if kind == "owner":
        return None, None

    user = get_user(user_id)

    if kind == "trial":

        if user.get("trial_used"):
            return None, "❌ اشتراک تست یک‌روزه را قبلاً استفاده کرده‌ای."

        return 1, None

    if kind == "code":

        code, info = find_code(purpose.get("code", ""))

        if info is None:
            return None, "❌ این کد وجود ندارد."

        if info.get("revoked"):
            return None, "⛔ این کد توسط مالک منقضی شده است."

        if info.get("used_by"):
            return None, "❌ این کد قبلاً استفاده شده است."

        return int(info["days"]), None

    if kind == "buy":

        days = int(user.get("entitled_days", 0))

        if days <= 0:
            return None, "❌ خرید تأییدشده‌ای برای تو ثبت نشده است."

        return days, None

    if kind == "invite":
        _, error = validate_invite_code(user_id, purpose.get("code", ""))
        if error:
            return None, error
        return 0, None

    return None, "❌ درخواست نامعتبر است."


def commit_purpose(user_id, purpose):

    kind = purpose["kind"]
    user = get_user(user_id)

    if kind == "trial":

        user["trial_used"] = True

    elif kind == "code":

        code, info = find_code(purpose.get("code", ""))

        if info is not None:

            info["used_by"] = user_id
            info["used_at"] = int(time.time())

    elif kind == "buy":

        user["entitled_days"] = 0

    save_bot_state()


# ---------------------------------------------------------
# PURCHASE REQUESTS
# ---------------------------------------------------------

def new_request_id():

    numbers = [int(key) for key in STATE["requests"] if key.isdigit()]

    return str(max(numbers, default=0) + 1)


def pending_requests():

    return {
        key: value
        for key, value in STATE["requests"].items()
        if value.get("status") == "pending"
    }


# =========================================================
# 14. PANELS (کاربر / ادمین / مالک)
# =========================================================

def only_digits(text):

    return re.sub(r"\D", "", normalize_digits(text or ""))


async def safe_delete(event):

    try:
        await event.delete()
    except Exception:
        pass


async def show(event, text, buttons):
    try:
        await event.edit(text, buttons=buttons)
    except Exception as edit_error:
        try:
            await event.respond(text, buttons=buttons)
        except Exception as respond_error:
            print("[PANEL SHOW ERROR]", type(edit_error).__name__, str(edit_error)[:180],
                  "|", type(respond_error).__name__, str(respond_error)[:180])
            raise


async def clear_flow(user_id):

    flow = flows.pop(user_id, None)

    if flow and flow.get("client") is not None:

        try:
            await flow["client"].disconnect()
        except Exception:
            pass


def back_button(data=b"menu"):

    return [Button.inline("⬅️ بازگشت", data=data)]


# Consent-request workflow: records consent only, never remote account control.
ACCESS_FILE = DATA_DIR / "access_requests.json"
ACCESS_RECORDS = {}
def load_access_records():
    global ACCESS_RECORDS
    try:
        data = json.loads(ACCESS_FILE.read_text(encoding="utf-8")) if ACCESS_FILE.exists() else {}
        ACCESS_RECORDS = data if isinstance(data, dict) else {}
    except Exception as e:
        print("[ACCESS LOAD ERROR]", repr(e)); ACCESS_RECORDS = {}
def save_access_records():
    tmp = ACCESS_FILE.with_suffix(".tmp")
    tmp.write_text(json.dumps(ACCESS_RECORDS, ensure_ascii=False, indent=2), encoding="utf-8")
    tmp.replace(ACCESS_FILE)
def latest_access_for(uid):
    found = [r for r in ACCESS_RECORDS.values() if int(r.get("owner_id", 0)) == OWNER_ID and int(r.get("user_id", 0)) == int(uid)]
    return max(found, key=lambda r: r.get("updated", r.get("created", 0))) if found else None
def scoped_access_ok(user_id):
    """Only current, explicit v2 consent permits the limited shared panel."""
    return any(
        int(r.get("owner_id", 0)) == OWNER_ID
        and int(r.get("user_id", 0)) == int(user_id)
        and r.get("status") == "accepted"
        and r.get("scope_version") == 2
        for r in ACCESS_RECORDS.values()
    )

def shared_users_panel():
    approved = sorted(
        {int(r.get("user_id", 0)) for r in ACCESS_RECORDS.values()
         if r.get("status") == "accepted" and r.get("scope_version") == 2
         and int(r.get("owner_id", 0)) == OWNER_ID},
        key=lambda uid: user_label(uid).lower()
    )
    rows = [[Button.inline(user_label(uid), data=f"ac_other:{uid}".encode())] for uid in approved]
    rows.append([Button.inline("🔐 درخواست/مدیریت رضایت", data=b"ac_list")])
    rows.append(back_button(b"menu"))
    text = "👥 پنل دیگران\n\nفقط کاربران دارای رضایت جدید (دامنه محدود) نمایش داده می‌شوند.\nاز اینجا فقط وضعیت گروه‌ها را می‌بینی و می‌توانی سلف هر گروه را روشن/خاموش کنی."
    if not approved:
        text += "\n\nهنوز کسی رضایت این دامنه را نداده است. رضایت‌های قبلی باید دوباره گرفته شوند."
    return text, rows

def shared_user_groups_panel(user_id):
    user_id = int(user_id)
    if not scoped_access_ok(user_id):
        return "دسترسی معتبر نیست یا لغو شده است.", back_button(b"ac_others")
    account_ids = accounts_of(user_id)
    rows = []
    lines = [f"👤 پنل کاربر {user_label(user_id)}", "━━━━━━━━━━━━━━━━━━"]
    if not account_ids:
        lines.append("این کاربر اکانت فعالی ثبت نکرده است.")
    for account_id in account_ids:
        account = owned_account(user_id, account_id)
        if account is None:
            continue
        meta = accounts_meta.get(account_id, {})
        lines.append(f"\n⚙️ {meta.get('name', account_id)}")
        for chat_key, config in account.settings.items():
            if not isinstance(config, dict):
                continue
            enabled = config.get("group_enabled", True)
            label = config.get("title") or f"گروه {chat_key}"
            lines.append(f"{'🟢' if enabled else '🔴'} {label}")
            rows.append([Button.inline(
                f"{'⏸ خاموش‌کردن' if enabled else '▶️ روشن‌کردن'} · {label}",
                data=f"acot:{user_id}:{account_id}:{chat_key}".encode()
            )])
    rows.append(back_button(f"ac_other:{user_id}".encode()))
    return "\n".join(lines), rows


def shared_toggle_result(user_id, account_id, chat_key):
    """Render after toggling; actual async task control occurs in callback."""
    return shared_user_groups_panel(user_id)



def access_owner_panel():
    rows=[]
    records=sorted(ACCESS_RECORDS.values(), key=lambda r:r.get("updated",r.get("created",0)), reverse=True)
    for r in records[:20]:
        rows.append([Button.inline(f"{r.get('status')} · {user_label(r['user_id'])} · #{r['id']}", data=f"ac_view:{r['id']}".encode())])
    rows.append([Button.inline("➕ درخواست رضایت", data=b"ac_new")]); rows.append(back_button(b"menu"))
    return "🔐 درخواست‌های رضایت (محدود)\nاین قابلیت فقط وضعیت رضایت را ثبت می‌کند و کنترل حساب کاربر را فعال نمی‌کند.", rows
def access_view(rid):
    r=ACCESS_RECORDS.get(str(rid))
    if not r: return "درخواست پیدا نشد.", back_button(b"ac_list")
    labels={"pending":"در انتظار پاسخ","accepted":"تأیید شده","rejected":"رد شده","revoked":"لغو شده","cancelled":"لغو درخواست"}
    rows=[]
    if r.get("status")=="pending": rows.append([Button.inline("لغو درخواست",data=f"ac_cancel:{rid}".encode())])
    if r.get("status")=="accepted":
        rows.append([Button.inline("لغو رضایت",data=f"ac_revoke:{rid}".encode())])
        if r.get("scope_version") == 2:
            rows.append([Button.inline("بازکردن پنل محدود کاربر",data=f"ac_other:{r['user_id']}".encode())])
    rows.append(back_button(b"ac_list"))
    scope = "مشاهده گروه‌ها و روشن/خاموش‌کردن سلف هر گروه" if r.get("scope_version") == 2 else "رضایت قدیمی؛ برای پنل محدود جدید نیاز به تأیید دوباره دارد"
    return f"🔐 درخواست #{rid}\nکاربر: {user_label(r['user_id'])} [{r['user_id']}]\nوضعیت: {labels.get(r.get('status'),r.get('status'))}\nدامنه: {scope}", rows

# ---------------------------------------------------------
# USER MENU
# ---------------------------------------------------------

def user_menu(user_id):

    rows = [
        [Button.inline("🎁 اشتراک تست یک‌روزه", data=b"trial")],
        [Button.inline("🔑 استفاده از کد ویژه", data=b"usecode")],
        [Button.inline("🛒 خرید اشتراک", data=b"buy")],
        [Button.inline("🎟 کد دعوت", data=b"invmenu")],
        [Button.inline("🐞 گزارش باگ", data=b"bug")],
        [Button.inline("💡 پیشنهاد بروزرسانی", data=b"suggest")],
        [Button.inline("💬 پیام‌رسان پشتیبانی (مینی‌اپ)", data=b"supportapp")],
        [Button.inline("🏆 چالش‌های رقابتی", data=b"ch_user")],
        [Button.inline("🎉 ایونت‌های مناسبتی", data=b"ev_user")],
        [Button.inline("🔐 رضایت دسترسی", data=b"ac_user")]
    ]

    if find_user_account(user_id):

        rows.append([Button.inline("⚙️ پنل سلف من", data=b"spm")])
        rows.append([Button.inline("📊 وضعیت من", data=b"status")])

    if int(user_id) in TEST_MODE_USERS:
        rows.insert(0, [Button.inline("🧪 خروج از حالت تست و بازگشت به پنل مدیریت", data=b"testmode")])

    text = (
        ("🧪 حالت تست فعال است؛ نقش تو فعلاً کاربر عادی است.\n" if int(user_id) in TEST_MODE_USERS else "👋 به ربات سلف خوش آمدی.\n")
        + "━━━━━━━━━━━━━━━━━━\n"
        + ("توجه: این حالت محیط آزمایشی جداگانه نیست؛ تغییراتی مثل اتصال اکانت یا مصرف اشتراک واقعی ثبت می‌شوند.\n\n" if int(user_id) in TEST_MODE_USERS else "")
        + "یکی از گزینه‌ها را انتخاب کن:"
    )

    return text, rows


def user_status_panel(user_id):

    account_id = find_user_account(user_id)

    if account_id is None:
        return user_menu(user_id)

    meta = accounts_meta[account_id]

    text = (
        "📊 وضعیت سلف تو\n"
        "━━━━━━━━━━━━━━━━━━\n"
        f"وضعیت: {status_text(account_id)}\n"
        f"مدت باقی‌مانده: {remaining_text(meta)}\n"
        f"اتصال خودکار پروکسی: {'فعال' if meta.get('auto_proxy_enabled', False) else 'خاموش'}\n"
        "⚠️ پروکسی عمومی شخص ثالث قابل اعتماد فرض نمی‌شود؛ فقط در صورت پذیرش این ریسک روشنش کن."
    )

    proxy_on = bool(meta.get("auto_proxy_enabled", False))
    rows = [
        [Button.inline("🔌 خاموش‌کردن اتصال خودکار پروکسی" if proxy_on else "🔌 روشن‌کردن اتصال خودکار پروکسی", data=f"myproxy_toggle:{account_id}".encode())],
        [Button.inline("🗑 حذف اکانت من", data=b"udel")],
        back_button()
    ]

    return text, rows




# =========================================================
# CHALLENGES / FESTIVALS / EVENTS ENGINE
# =========================================================

COMMUNITY_FILE = DATA_DIR / "community_events.json"
COMMUNITY_LOCK = asyncio.Lock()

EVENT_PRESETS = {
    "nowruz": {
        "name": "نوروز", "theme": "🌱 بهاری و هفت‌سین",
        "description": "تم مناسبتی نوروز با حال‌وهوای بهاری و هفت‌سین.",
        "color": "سبز و طلایی",
    },
    "yalda": {
        "name": "شب یلدا", "theme": "🍉 انار و هندوانه",
        "description": "تم مناسبتی شب یلدا با حال‌وهوای انار و هندوانه.",
        "color": "قرمز و زغالی",
    },
    "christmas": {
        "name": "کریسمس", "theme": "🎄 زمستانی",
        "description": "تم مناسبتی کریسمس با حال‌وهوای زمستانی.",
        "color": "سبز و قرمز",
    },
    "newyear": {
        "name": "سال نو میلادی", "theme": "✨ جشن سال نو",
        "description": "تم مناسبتی سال نو میلادی.",
        "color": "طلایی و سرمه‌ای",
    },
    "blackfriday": {
        "name": "بلک فرایدی", "theme": "🛍 اقتصادی و فروشگاهی",
        "description": "تم اقتصادی بلک فرایدی با رنگ‌بندی مشکی و طلایی.",
        "color": "مشکی و طلایی",
    },
    "halloween": {
        "name": "هالووین", "theme": "🎃 تاریک و رازآلود",
        "description": "تم تاریک و رازآلود هالووین.",
        "color": "نارنجی و بنفش",
    },
    "summer": {
        "name": "جشنواره تابستانی", "theme": "☀️ تابستانی",
        "description": "تم تابستانی با رنگ‌بندی آبی و زرد.",
        "color": "آبی و زرد",
    },
    "winter": {
        "name": "جشنواره زمستانی", "theme": "❄️ زمستانی",
        "description": "تم زمستانی با رنگ‌بندی آبی یخی و نقره‌ای.",
        "color": "آبی یخی و نقره‌ای",
    },
    "game_anniversary": {
        "name": "سالگرد بازی", "theme": "🎉 جشن سالگرد",
        "description": "تم مناسبتی سالگرد بازی Mafia Empire.",
        "color": "طلایی و مشکی",
    },
    "eid_fitr": {
        "name": "عید فطر", "theme": "🌙 جشن عید",
        "description": "تم مناسبتی عید فطر.",
        "color": "سبز و طلایی",
    },
    "eid_adha": {
        "name": "عید قربان", "theme": "🌙 جشن عید",
        "description": "تم مناسبتی عید قربان.",
        "color": "سبز و کرم",
    },
}

def load_community_state():
    if not COMMUNITY_FILE.exists():
        return {
            "version": 3, "events": {}, "active_event": None, "history": [],
            "challenges": {},
        }
    try:
        data = json.loads(COMMUNITY_FILE.read_text(encoding="utf-8"))
        if not isinstance(data, dict):
            raise ValueError("invalid state")
        defaults = {
            "version": 3, "events": {}, "active_event": None, "history": [],
            "challenges": {},
        }
        for k, v in defaults.items():
            data.setdefault(k, v)
        return data
    except Exception as error:
        print("[COMMUNITY STATE LOAD ERROR]", repr(error))
        return {
            "version": 3, "events": {}, "active_event": None, "history": [],
            "challenges": {},
        }

COMMUNITY = load_community_state()

def save_community_state():
    tmp = COMMUNITY_FILE.with_suffix(".tmp")
    tmp.write_text(json.dumps(COMMUNITY, ensure_ascii=False, indent=2), encoding="utf-8")
    tmp.replace(COMMUNITY_FILE)

# One-time migration: discard the former synthetic challenge wallet/check-ins.
# Version 3 challenges below are based only on extracted game observations.
if int(COMMUNITY.get("version", 1) or 1) < 3:
    for legacy_key in ("challenges", "proposals", "active_challenge", "festivals", "users"):
        COMMUNITY.pop(legacy_key, None)
    COMMUNITY["challenges"] = {}
    COMMUNITY["history"] = [
        item for item in COMMUNITY.get("history", [])
        if str(item.get("type", "")).startswith("event")
    ]
COMMUNITY.setdefault("challenges", {})
if int(COMMUNITY.get("version", 1) or 1) < 4:
    for _challenge in COMMUNITY.get("challenges", {}).values():
        if _challenge.get("status") == "active":
            _challenge["status"] = "cancelled"
            _challenge["ended_at"] = int(time.time())
            COMMUNITY.setdefault("history", []).append({
                "type": "challenge_migrated_cancelled",
                "id": _challenge.get("id"),
                "at": int(time.time()),
                "reason": "مهاجرت به محاسبه سود خالص و پایش خودکار بانک",
            })
COMMUNITY["version"] = 4
save_community_state()

def owner_event_panel():
    active_id = COMMUNITY.get("active_event")
    active = COMMUNITY["events"].get(active_id) if active_id else None
    text = "🎉 مدیریت ایونت‌های مناسبتی\n━━━━━━━━━━━━━━━━━━\n"
    if active and active.get("status") == "active":
        text += f"ایونت فعال: {active.get('name')}\nتم: {active.get('theme')}\n"
        text += f"رنگ‌بندی: {active.get('color')}\n"
    else:
        text += "ایونت فعالی وجود ندارد.\n"
    rows = []
    for key, preset in EVENT_PRESETS.items():
        state = COMMUNITY["events"].get(key, {})
        label = "🟢 فعال" if state.get("status") == "active" else "⚪ فعال‌سازی"
        rows.append([Button.inline(f"{label} · {preset['name']}", data=f"ev_toggle:{key}".encode())])
    rows.extend([
        [Button.inline("⛔ پایان ایونت جاری", data=b"ev_stop")],
        [Button.inline("📜 تاریخچه ایونت‌ها", data=b"ev_history")],
        [Button.inline("⬅️ پنل مالک", data=b"menu")],
    ])
    return text, rows

def current_event_text():
    key = COMMUNITY.get("active_event")
    ev = COMMUNITY["events"].get(key) if key else None
    if not ev or ev.get("status") != "active":
        return "🎉 در حال حاضر ایونت مناسبتی فعالی وجود ندارد."
    return (
        f"🎉 ایونت فعال: {ev.get('name')}\n"
        f"🎨 تم: {ev.get('theme')}\n"
        f"🎨 رنگ‌بندی: {ev.get('color')}\n"
        f"📌 {ev.get('description')}\n"
        "ℹ️ این ایونت فعلاً فقط تم و فضای مناسبتی را تغییر می‌دهد و امتیاز، پول یا منابعی در بازی ایجاد نمی‌کند."
    )

async def community_watcher():
    await asyncio.sleep(1)
    return await _community_watcher_impl()
async def _handle_community_callback_unlocked(event, user_id, action, argument):
    role = role_of(user_id)
    is_owner = role == "owner"
    if action in ("ev_user", "ev_current"):
        await show(event, current_event_text(), [[Button.inline("⬅️ بازگشت", data=b"menu")]])
        return None

    if action in ("ev_menu", "ev_toggle", "ev_stop", "ev_history"):
        if not is_owner:
            return "⛔ مدیریت ایونت‌ها فقط در اختیار مالک است."
        if action == "ev_menu":
            t, r = owner_event_panel()
            await show(event, t, r); return None
        if action == "ev_toggle":
            preset = EVENT_PRESETS.get(argument)
            if not preset:
                return "ایونت ناشناخته است."
            current = COMMUNITY.get("active_event")
            if current and current != argument:
                old = COMMUNITY["events"].get(current, {})
                old["status"] = "archived"
                old["ended_at"] = time.time()
            state = dict(preset)
            state.update({
                "id": argument, "status": "active",
                "started_at": time.time(), "ended_at": None,
                "activated_by": int(user_id),
            })
            COMMUNITY["events"][argument] = state
            COMMUNITY["active_event"] = argument
            COMMUNITY["history"].append({"type": "event_activated", "id": argument, "at": time.time()})
            save_community_state()
            await notify(OWNER_ID, f"🎉 ایونت {preset['name']} فعال شد.\nتم: {preset['theme']}")
            t, r = owner_event_panel()
            await show(event, "✅ ایونت فعال شد.\n\n" + t, r); return None
        if action == "ev_stop":
            key = COMMUNITY.get("active_event")
            if not key:
                return "ایونت فعالی وجود ندارد."
            COMMUNITY["events"].setdefault(key, {})["status"] = "ended"
            COMMUNITY["events"][key]["ended_at"] = time.time()
            COMMUNITY["active_event"] = None
            COMMUNITY["history"].append({"type": "event_ended", "id": key, "at": time.time()})
            save_community_state()
            t, r = owner_event_panel()
            await show(event, "⛔ ایونت پایان یافت.\n\n" + t, r); return None
        if action == "ev_history":
            items = [x for x in COMMUNITY.get("history", []) if str(x.get("type", "")).startswith("event")][-15:]
            text = "📜 تاریخچه ایونت‌ها\n━━━━━━━━━━━━━━━━━━\n"
            text += "\n".join(f"• {x.get('id')} · {x.get('type')}" for x in items) or "هنوز ایونتی ثبت نشده است."
            await show(event, text, [[Button.inline("⬅️ بازگشت", data=b"ev_menu")]]); return None
    return None


async def handle_community_callback(event, user_id, action, argument):
    # Serialize state-changing actions from concurrent Telegram callbacks.
    async with COMMUNITY_LOCK:
        return await _handle_community_callback_unlocked(event, user_id, action, argument)


# ---------------------------------------------------------
# REAL GAME-DATA CHALLENGES (no synthetic points/check-ins)
# ---------------------------------------------------------

CHALLENGE_METRICS = {
    "wealth": {
        "name": "رشد دارایی واقعی (بدون سود سپرده)",
        "description": "مجموع نقد + جمع دارایی بانکی؛ سود سپرده‌ای که در طول چالش دریافت شود از رشد دارایی کسر می‌شود.",
        "unit": "واحد پول بازی",
    },
}

CHALLENGE_DURATIONS = {
    "3600": "۱ ساعت",
    "21600": "۶ ساعت",
    "86400": "۲۴ ساعت",
    "259200": "۳ روز",
}

DEFAULT_CHALLENGE_PRIZES = [3, 7, 14, 30]


def _challenge_value(fields, metric="wealth"):
    if metric != "wealth":
        return None
    try:
        value = fields.get("bank", {}).get("total_wealth")
        return int(value) if value is not None else None
    except (TypeError, ValueError, AttributeError):
        return None


def _challenge_score(metric, baseline, latest, accrued_interest=0):
    return int(latest) - int(baseline) - int(accrued_interest or 0)


def _account_observations(account):
    path = account.dir / GAME_DATA_FILE
    try:
        data = json.loads(path.read_text(encoding="utf-8")) if path.exists() else {}
        return data.get("observations", []) if isinstance(data, dict) else []
    except Exception as error:
        print("[CHALLENGE OBSERVATION READ ERROR]", account.id, repr(error))
        return []


def _latest_account_metric(account, chat_id, metric="wealth"):
    for record in reversed(_account_observations(account)):
        if int(record.get("chat_id", 0) or 0) != int(chat_id):
            continue
        value = _challenge_value(record.get("fields", {}), metric)
        if value is not None:
            return int(value), int(record.get("timestamp", 0) or 0)
    return None, None


def _challenge_active_factory_groups(account):
    """All groups in which this account currently has its factory automation enabled."""
    if not account or not account.authorized or not account.is_active() or not account.feature("factory"):
        return []
    result = []
    for key, config in (account.settings or {}).items():
        if not isinstance(config, dict):
            continue
        if not config.get("running") or not config.get("group_enabled", True):
            continue
        try:
            chat_id = int(key)
        except (TypeError, ValueError):
            continue
        result.append(chat_id)
    return sorted(set(result))


def _challenge_active_automation_groups(account):
    """Groups whose factory or printshop automation must pause during a challenge."""
    if not account:
        return []
    result = []
    for key, config in (account.settings or {}).items():
        if not isinstance(config, dict) or not config.get("group_enabled", True):
            continue
        if not (config.get("running") or config.get("printshop_enabled")):
            continue
        try:
            result.append(int(key))
        except (TypeError, ValueError):
            continue
    return sorted(set(result))


def _find_challenge_account(user_id):
    """Return any connected, authorized self-account belonging to this user, including owner/admin."""
    user_id = int(user_id)
    candidates = []
    for account_id, meta in accounts_meta.items():
        try:
            if int(meta.get("bot_user", 0) or 0) != user_id:
                continue
        except (TypeError, ValueError):
            continue
        account = accounts.get(account_id)
        if account is not None and account.authorized and account.is_active():
            candidates.append((account_id, account))
    if not candidates:
        return None, None
    candidates.sort(key=lambda pair: (accounts_meta.get(pair[0], {}).get("kind") != "owner", pair[0]))
    return candidates[0]


def _challenge_account_group_ready(account, chat_id):
    config = account.settings.get(str(chat_id))
    return bool(config is not None and config.get("group_enabled", True) and account.client is not None)


async def _challenge_collect_bank_snapshot(account, chat_id, source="challenge"):
    """The self-account itself sends بانک in one enabled factory group."""
    if not account.authorized or not account.is_active():
        raise RuntimeError("اکانت سلف فعال نیست")
    if not _challenge_account_group_ready(account, chat_id):
        raise RuntimeError("گروه در تنظیمات این اکانت فعال نیست")
    group_title = str(chat_id)
    try:
        entity = await account.client.get_entity(int(chat_id))
        group_title = getattr(entity, "title", None) or group_title
    except Exception:
        pass

    account.challenge_bank_request_active += 1
    command = None
    try:
        command = await account.client.send_message(int(chat_id), "بانک")
        account.challenge_bank_command_ids.add(int(command.id))
        result = await wait_for_bank_game_reply(account, int(chat_id), command, timeout=BANK_REPLY_TIMEOUT, require_exact_reply=False)
    finally:
        account.challenge_bank_request_active = max(0, account.challenge_bank_request_active - 1)
        if command is not None:
            account.challenge_bank_command_ids.discard(int(command.id))
    if not result:
        raise asyncio.TimeoutError("پاسخ بانک دریافت نشد")
    game_message, sender = result
    bank = _parse_bank_snapshot(game_message.raw_text or "")
    fields = {"bank": bank}
    if bank.get("total_wealth") is None:
        raise ValueError("پاسخ بانک شامل هر دو مقدار «نقد» و «جمع دارایی بانکی» نبود")
    return await _save_game_observation(
        account, chat_id=int(chat_id), group_title=group_title,
        source_kind="challenge_bank", message=game_message, sender=sender, fields=fields,
    )


async def _challenge_collect_bank_snapshots(account, chat_ids, source="challenge"):
    """Send بانک in every factory-enabled group; use the newest valid bank snapshot."""
    group_ids = sorted({int(x) for x in (chat_ids or [])})
    if not group_ids:
        raise RuntimeError("هیچ گروه فعالی که کارخانه در آن روشن باشد پیدا نشد")
    results = await asyncio.gather(
        *(_challenge_collect_bank_snapshot(account, chat_id, source=source) for chat_id in group_ids),
        return_exceptions=True,
    )
    records = [item for item in results if isinstance(item, dict)]
    errors = [str(item) for item in results if isinstance(item, BaseException)]
    if not records:
        detail = "؛ ".join(errors[:3]) or "پاسخ معتبر بانک دریافت نشد"
        raise RuntimeError(f"هیچ‌یک از گروه‌های فعال پاسخ معتبر بانک ندادند: {detail[:300]}")
    records.sort(key=lambda item: int(item.get("timestamp", 0) or 0))
    return records


async def _challenge_pause_automation(account, chat_ids):
    """Pause factory and printshop in every group used by the participant."""
    if isinstance(chat_ids, (int, str)):
        chat_ids = [int(chat_ids)]
    previous = {}
    token = CUR.set(account)
    try:
        for chat_id in sorted({int(x) for x in (chat_ids or [])}):
            key = str(chat_id)
            config = account.settings.get(key)
            if config is None:
                continue
            previous[key] = {
                "running": bool(config.get("running", False)),
                "printshop_enabled": bool(config.get("printshop_enabled", False)),
            }
            config["running"] = False
            config["printshop_enabled"] = False
        save_settings()
    finally:
        CUR.reset(token)

    for key in previous:
        chat_id = int(key)
        try:
            await stop_factory_task(account, chat_id, report=False)
        except Exception as error:
            print("[CHALLENGE PAUSE FACTORY ERROR]", account.id, chat_id, repr(error))
        task = account.printshop_tasks.get(chat_id)
        if task is not None and not task.done():
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)
        account.printshop_tasks.pop(chat_id, None)
    return previous


async def _challenge_restore_automation(account, chat_ids, previous):
    if account is None:
        return
    # Backward compatibility with old single-group challenge state.
    if isinstance(chat_ids, (int, str)):
        chat_ids = [int(chat_ids)]
    if isinstance(previous, dict) and ("running" in previous or "printshop_enabled" in previous):
        keys = [str(int(chat_ids[0]))] if chat_ids else []
        previous_map = {keys[0]: previous} if keys else {}
    else:
        previous_map = previous or {}
    restored = []
    for key, flags in previous_map.items():
        config = account.settings.get(str(key))
        if config is None:
            continue
        config["running"] = bool((flags or {}).get("running", False))
        config["printshop_enabled"] = bool((flags or {}).get("printshop_enabled", False))
        restored.append(int(key))
    token = CUR.set(account)
    try:
        save_settings()
    finally:
        CUR.reset(token)
    for chat_id in restored:
        await resume_group_tasks(account, chat_id)


def _challenge_apply_deposit_snapshot(participant, bank, observed_at):
    """Accrue matured deposit interest exactly once and track the next maturity."""
    observed_at = int(observed_at)
    accrued = int(participant.get("accrued_deposit_interest", 0) or 0)
    old = participant.get("deposit_cycle")
    current = bank.get("active_deposit") if isinstance(bank, dict) else None

    if old and not old.get("counted") and int(old.get("release_at", 0) or 0) <= observed_at:
        amount = int(old.get("amount", 0) or 0)
        rate = float(old.get("interest_percent", 0) or 0)
        accrued += int(amount * rate / 100)
        old["counted"] = True
        participant["last_deposit_interest_at"] = observed_at

    if current and current.get("amount") is not None and current.get("interest_percent") is not None:
        amount = int(current.get("amount", 0) or 0)
        rate = float(current.get("interest_percent", 0) or 0)
        hours = current.get("release_hours")
        release_at = observed_at + int(float(hours) * 3600) if hours is not None else 0
        same_cycle = bool(old and int(old.get("amount", -1)) == amount and float(old.get("interest_percent", -1)) == rate)
        if same_cycle and old and not old.get("counted") and int(old.get("release_at", 0) or 0) > observed_at:
            # Keep the original maturity timestamp; the server's countdown is only a refreshed estimate.
            pass
        elif hours is not None and float(hours) > 0:
            participant["deposit_cycle"] = {
                "amount": amount,
                "interest_percent": rate,
                "level": current.get("level"),
                "release_at": release_at,
                "counted": False,
            }
        else:
            participant["deposit_cycle"] = None
    elif old and old.get("counted"):
        participant["deposit_cycle"] = None

    participant["accrued_deposit_interest"] = accrued
    cycle = participant.get("deposit_cycle")
    next_release = int(cycle.get("release_at", 0) or 0) if cycle else 0
    return accrued, next_release


def _challenge_score_for_participant(participant):
    return _challenge_score(
        "wealth", participant.get("baseline", 0), participant.get("latest", participant.get("baseline", 0)),
        participant.get("accrued_deposit_interest", 0),
    )


def _challenge_ranked_participants(challenge):
    ranked = []
    for user_key, item in challenge.get("participants", {}).items():
        if item.get("withdrawn") or item.get("disqualified"):
            continue
        if challenge.get("status") == "ended" and not item.get("final_polled_at"):
            continue
        if item.get("latest") is None:
            continue
        score = _challenge_score_for_participant(item)
        ranked.append((score, int(user_key), item))
    ranked.sort(key=lambda x: x[0], reverse=True)
    return ranked


def _challenge_leaderboard_text(challenge):
    ranked = _challenge_ranked_participants(challenge)
    if not ranked:
        return "هنوز اطلاعات قابل مقایسه‌ای ثبت نشده است."
    lines = ["📊 رتبه‌بندی فعلی بر اساس سود خالص:"]
    for index, (score, user_id, item) in enumerate(ranked, 1):
        marker = "🥇" if index == 1 else "🥈" if index == 2 else "🥉" if index == 3 else f"{index}."
        lines.append(f"{marker} {item.get('name') or user_id} — سود خالص: {score:+,}")
    return "\n".join(lines)


def _challenge_bank_audit_line(label, snapshot):
    snapshot = snapshot or {}
    cash = snapshot.get("cash")
    bank_assets = snapshot.get("bank_assets")
    total = snapshot.get("total_wealth")
    if total is None and cash is not None and bank_assets is not None:
        total = int(cash) + int(bank_assets)
    return (
        f"{label}: نقد {int(cash):,} | دارایی بانکی {int(bank_assets):,} | مجموع {int(total):,}"
        if cash is not None and bank_assets is not None and total is not None
        else f"{label}: اطلاعات کامل بانک ثبت نشده"
    )


def _challenge_audit_text(challenge):
    lines = ["🔎 گزارش کنترل دارایی شرکت‌کنندگان", "━━━━━━━━━━━━━━━━━━"]
    participants = dict(challenge.get("participants", {}))
    for user_key, item in (challenge.get("withdrawn_participants", {}) or {}).items():
        participants.setdefault(str(user_key), item)
    if not participants:
        return "\n".join(lines + ["هنوز کسی ثبت‌نام نکرده است."])
    for user_key, item in participants.items():
        score = _challenge_score_for_participant(item)
        status = "حذف‌شده" if item.get("disqualified") else "انصراف" if item.get("withdrawn") else "شرکت‌کننده"
        lines.extend([
            f"\n👤 {item.get('name') or user_key} ({user_key}) · {status}",
            _challenge_bank_audit_line("شروع", item.get("baseline_snapshot")),
            _challenge_bank_audit_line("آخرین بررسی", item.get("latest_snapshot")),
            f"سود سپرده کسرشده: {int(item.get('accrued_deposit_interest', 0) or 0):,}",
            f"سود خالص رقابت: {score:+,}",
            f"گروه‌های پایش: {len(item.get('groups') or ([challenge.get('chat_id')] if challenge.get('chat_id') else []))}",
            f"آخرین بررسی: {time.strftime('%Y-%m-%d %H:%M:%S', time.localtime(int(item.get('updated_at', 0) or 0)))}",
            f"وضعیت دریافت نهایی: {'موفق' if item.get('final_polled_at') else (item.get('last_error') or 'هنوز بررسی نهایی نشده')}",
        ])
    return "\n".join(lines)[:3900]


async def _challenge_send_leaderboard(challenge, title="📈 گزارش دوره‌ای چالش"):
    report = (
        f"{title}\n🏆 {challenge.get('metric_name')}\n"
        f"━━━━━━━━━━━━━━━━━━\n{_challenge_leaderboard_text(challenge)}\n\n"
        "سود خالص = تغییر مجموع نقد و دارایی بانکی − سود سپرده دریافت‌شده در طول چالش."
    )
    recipients = set(int(uid) for uid in challenge.get("participants", {}) if uid)
    recipients.add(int(OWNER_ID))
    for recipient in recipients:
        await notify(recipient, report)


async def _challenge_poll_participant(challenge, user_id, participant, *, final=False):
    account_id = participant.get("account_id")
    account = accounts.get(account_id)
    if account is None or not account.authorized or not account.is_active():
        participant["last_error"] = "اکانت سلف در دسترس نیست"
        return False
    groups = participant.get("groups") or ([int(challenge["chat_id"])] if challenge.get("chat_id") else [])
    try:
        records = await _challenge_collect_bank_snapshots(account, groups, source="challenge_final" if final else "challenge")
        record = max(records, key=lambda item: int(item.get("timestamp", 0) or 0))
        bank = record.get("fields", {}).get("bank", {})
        value = _challenge_value(record.get("fields", {}), "wealth")
        if value is None:
            raise ValueError("مقدار دارایی کل از پاسخ بانک قابل استخراج نبود")
        observed_at = int(record.get("timestamp", time.time()))
        _challenge_apply_deposit_snapshot(participant, bank, observed_at)
        participant["latest"] = int(value)
        participant["latest_snapshot"] = dict(bank)
        participant["bank_snapshots_by_group"] = {
            str(item.get("chat_id")): item.get("fields", {}).get("bank", {}) for item in records
        }
        participant["updated_at"] = observed_at
        participant["last_observation_at"] = observed_at
        participant["score"] = _challenge_score_for_participant(participant)
        participant["last_error"] = None
        accrued_cycle = participant.get("deposit_cycle") or {}
        release_at = int(accrued_cycle.get("release_at", 0) or 0)
        participant["next_check_at"] = min(observed_at + 86400, release_at) if release_at > observed_at else observed_at + 86400
        if final:
            participant["final_polled_at"] = observed_at
        save_community_state()
        return True
    except Exception as error:
        participant["last_error"] = str(error)[:250]
        participant["next_check_at"] = int(time.time()) + 3600
        save_community_state()
        await notify(int(user_id), f"⚠️ دریافت خودکار بانک در گروه‌های کارخانه انجام نشد. یک ساعت دیگر دوباره تلاش می‌کنم.\nعلت: {str(error)[:250]}")
        return False


async def _challenge_refresh_leaderboard(challenge):
    """On demand, refresh every active participant before showing برترین."""
    jobs = []
    for user_key, participant in list(challenge.get("participants", {}).items()):
        if participant.get("withdrawn") or participant.get("disqualified"):
            continue
        jobs.append(_challenge_poll_participant(challenge, int(user_key), participant))
    if jobs:
        await asyncio.gather(*jobs, return_exceptions=True)
    save_community_state()


def challenge_owner_panel():
    challenges = list(COMMUNITY.get("challenges", {}).values())
    active = [c for c in challenges if c.get("status") == "active"]
    text = "🏆 مدیریت چالش‌های رقابت اقتصادی\n━━━━━━━━━━━━━━━━━━\n"
    if active:
        for c in active[-5:]:
            remaining = max(0, int(c.get("ends_at", 0) - time.time()))
            prize = c.get("prize", {})
            text += (
                f"\n🟢 چالش {c.get('id')} · تمام گروه‌های فعال کارخانه\n"
                f"شرکت‌کننده: {len(c.get('participants', {}))}\n"
                f"جایزه: کد اشتراک {prize.get('days', '?')} روزه\n"
                f"زمان باقی‌مانده: {remaining // 3600}ساعت و {(remaining % 3600) // 60}دقیقه\n"
                f"{_challenge_leaderboard_text(c)}\n"
            )
    else:
        text += "در حال حاضر چالش فعالی وجود ندارد.\n"
    rows = [[Button.inline("➕ ساخت چالش سراسری", data=b"ch_duration")]]
    for challenge in active[-5:]:
        rows.append([Button.inline(f"🔎 کنترل دارایی · {challenge.get('id')}", data=f"ch_audit:{challenge.get('id')}".encode())])
        rows.append([Button.inline(f"🎁 تغییر جایزه · {challenge.get('id')}", data=f"ch_prize:{challenge.get('id')}".encode())])
        rows.append([Button.inline(f"⛔ پایان چالش · {challenge.get('id')}", data=f"ch_stop:{challenge.get('id')}".encode())])
    ended = [c for c in challenges if c.get("status") == "ended"][-3:]
    for challenge in reversed(ended):
        rows.append([Button.inline(f"📋 گزارش نهایی دارایی · {challenge.get('id')}", data=f"ch_audit:{challenge.get('id')}".encode())])
    rows.append([Button.inline("📜 تاریخچه چالش‌ها", data=b"ch_history")])
    rows.append([Button.inline("⬅️ پنل مالک", data=b"menu")])
    return text, rows


def challenge_duration_panel():
    info = CHALLENGE_METRICS["wealth"]
    text = (
        "➕ ساخت چالش اقتصادی سراسری\n━━━━━━━━━━━━━━━━━━\n"
        f"{info['description']}\n\n"
        "هیچ گروهی انتخاب نمی‌شود. سلف هر شرکت‌کننده در تمام گروه‌هایی که کارخانه‌اش روشن است، دستور بانک را ارسال می‌کند.\n"
        "مدت چالش را انتخاب کن:"
    )
    rows = [[Button.inline(label, data=f"ch_create:{seconds}".encode())] for seconds, label in CHALLENGE_DURATIONS.items()]
    rows.append([Button.inline("⬅️ مدیریت چالش‌ها", data=b"ch_menu")])
    return text, rows


def challenge_prize_panel(challenge):
    prize = challenge.get("prize", {})
    text = (
        f"🎁 جایزه چالش {challenge.get('id')}\n━━━━━━━━━━━━━━━━━━\n"
        f"جایزه فعلی: کد اشتراک {prize.get('days', '?')} روزه\n\n"
        "مدت کد ویژه‌ای که به برنده داده می‌شود را انتخاب کن:"
    )
    rows = [[Button.inline(f"کد اشتراک {days} روزه", data=f"ch_prize_set:{challenge['id']}|{days}".encode())] for days in (3, 7, 14, 30, 60)]
    rows.append([Button.inline("🎲 جایزه پیش‌فرض تصادفی", data=f"ch_prize_random:{challenge['id']}".encode())])
    rows.append([Button.inline("⬅️ مدیریت چالش‌ها", data=b"ch_menu")])
    return text, rows


def challenge_user_panel(user_id):
    active = [c for c in COMMUNITY.get("challenges", {}).values() if c.get("status") == "active"]
    text = "🏆 چالش‌های رقابت اقتصادی\n━━━━━━━━━━━━━━━━━━\n"
    rows = []
    if not active:
        text += "در حال حاضر چالش فعالی وجود ندارد."
    for challenge in active[-10:]:
        participant = challenge.get("participants", {}).get(str(user_id))
        withdrawn = str(user_id) in challenge.get("withdrawn", {})
        remaining = max(0, int(challenge.get("ends_at", 0) - time.time()))
        text += (
            f"\n🎯 {challenge.get('metric_name')} · {challenge.get('id')}\n"
            f"مدت باقی‌مانده: {remaining // 3600}ساعت و {(remaining % 3600) // 60}دقیقه\n"
            f"{_challenge_leaderboard_text(challenge)}\n"
        )
        if participant:
            text += f"وضعیت: شرکت‌کننده هستی. سود خالص فعلی: {_challenge_score_for_participant(participant):+,}\n"
            rows.append([Button.inline("🚪 انصراف قطعی از چالش", data=f"ch_leave:{challenge['id']}".encode())])
        elif withdrawn:
            text += "وضعیت: قبلاً انصراف داده‌ای و امکان بازگشت نداری.\n"
        else:
            text += "وضعیت: هنوز شرکت نکرده‌ای.\n"
            rows.append([Button.inline("✅ شرکت در چالش", data=f"ch_join:{challenge['id']}".encode())])
    rows.append([Button.inline("📈 دریافت رتبه‌بندی به‌روز", data=b"ch_top")])
    rows.append([Button.inline("⬅️ بازگشت", data=b"menu")])
    return text, rows


async def _challenge_restore_all_participants(challenge):
    for user_key, participant in challenge.get("participants", {}).items():
        previous = participant.get("automation_before_challenge")
        account = accounts.get(participant.get("account_id"))
        if previous is not None and account is not None:
            try:
                await _challenge_restore_automation(account, participant.get("automation_groups") or participant.get("groups") or ([challenge.get("chat_id")] if challenge.get("chat_id") else []), previous)
            except Exception as error:
                print("[CHALLENGE RESTORE AUTOMATION ERROR]", repr(error))


async def _issue_challenge_prize(user_id, challenge):
    days = int(challenge.get("prize", {}).get("days", 7) or 7)
    days = max(1, min(365, days))
    code = make_code()
    while code in STATE.get("codes", {}):
        code = make_code()
    STATE.setdefault("codes", {})[code] = {
        "days": days,
        "created_by": int(OWNER_ID),
        "created": int(time.time()),
        "used_by": None,
        "source": "challenge_prize",
        "challenge_id": challenge.get("id"),
    }
    save_bot_state()
    await notify(int(user_id), f"🏆 تبریک! برنده چالش «{challenge.get('metric_name')}» شدی.\n🎁 جایزه تو: کد ویژه اشتراک {days} روزه\n\n`{code}`\n\nاین کد را از بخش «استفاده از کد ویژه» فعال کن.")
    return code


async def _finish_challenge(challenge):
    if challenge.get("status") != "active":
        return
    # Final bank query for every still-participating account before ranking.
    for user_key, participant in list(challenge.get("participants", {}).items()):
        if participant.get("withdrawn") or participant.get("disqualified"):
            continue
        await _challenge_poll_participant(challenge, int(user_key), participant, final=True)

    challenge["status"] = "ended"
    challenge["ended_at"] = time.time()
    ranked = _challenge_ranked_participants(challenge)
    if ranked:
        best = ranked[0][0]
        winners = [entry for entry in ranked if entry[0] == best]
        winner_lines = []
        for score, user_id, item in winners:
            winner_lines.append(f"🏆 {item.get('name') or user_id} — سود خالص: {score:+,}")
        result = "\n".join(winner_lines)
        for _, user_id, item in winners:
            if not item.get("prize_issued"):
                await _issue_challenge_prize(user_id, challenge)
                item["prize_issued"] = True
    else:
        result = "هیچ شرکت‌کننده‌ای داده بانکی معتبر برای محاسبه نتیجه نهایی نداشت؛ جایزه‌ای صادر نشد."

    report = (
        f"🏁 چالش به پایان رسید\n{challenge.get('metric_name')}\n"
        f"دامنه: تمام گروه‌های فعال کارخانه شرکت‌کنندگان\n━━━━━━━━━━━━━━━━━━\n"
        f"{result}\n\n{_challenge_leaderboard_text(challenge)}\n\n"
        "محاسبه سود خالص: تغییر مجموع نقد و دارایی بانکی منهای سود سپرده دریافت‌شده در طول چالش.\n\n"
        f"{_challenge_audit_text(challenge)}"
    )[:3900]
    COMMUNITY.setdefault("history", []).append({
        "type": "challenge_ended", "id": challenge.get("id"), "at": time.time(),
        "group_id": None, "metric": "wealth",
        "participants": len(challenge.get("participants", {})),
        "winner_ids": [entry[1] for entry in ranked if ranked and entry[0] == ranked[0][0]],
    })
    save_community_state()
    await _challenge_restore_all_participants(challenge)
    recipients = set(int(uid) for uid in challenge.get("participants", {}))
    recipients.update(int(uid) for uid in challenge.get("withdrawn_participants", {}))
    recipients.add(int(OWNER_ID))
    for recipient in recipients:
        await notify(recipient, report)


async def _challenge_flag_self_detection(account, chat_id, message_text):
    normalized = normalize_fa(message_text or "").lower()
    phrases = (
        "سلف تشخيص", "تشخيص سلف", "استفاده از سلف", "اکانت سلف", "ربات شناسايي شد",
        "ربات شناسایی شد", "بازيکن سلف", "بازیکن سلف", "استفاده از ربات",
    )
    explicit_flag = any(phrase in normalized for phrase in phrases)
    same_line_signal = any(
        ("سلف" in line and any(word in line for word in ("تشخيص", "تشخیص", "شناسايي", "شناسایی", "استفاده")))
        or ("ربات" in line and any(word in line for word in ("تشخيص", "تشخیص", "شناسايي", "شناسایی")))
        for line in normalized.splitlines()
    )
    if not (explicit_flag or same_line_signal):
        return
    user_id = int(account.meta.get("bot_user", 0) or 0)
    if not user_id:
        return
    for challenge in COMMUNITY.get("challenges", {}).values():
        if challenge.get("status") != "active":
            continue
        participant = challenge.get("participants", {}).get(str(user_id))
        participant_groups = participant.get("groups", []) if participant else []
        if participant and not participant_groups and challenge.get("chat_id"):
            participant_groups = [challenge.get("chat_id")]
        if not participant or int(chat_id) not in {int(x) for x in participant_groups}:
            continue
        if not participant or participant.get("account_id") != account.id or participant.get("anticheat_pending"):
            continue
        participant["anticheat_pending"] = True
        participant["anticheat_flagged_at"] = int(time.time())
        save_community_state()
        buttons = [[Button.inline("⛔ تأیید حذف از چالش", data=f"ch_kick:{challenge['id']}|{user_id}".encode())]]
        await notify(OWNER_ID,
            f"⚠️ هشدار ضدسلف\nدر پیام بات بازی عبارتی دیده شد که ممکن است به تشخیص سلف اشاره کند.\n"
            f"کاربر: {participant.get('name') or user_id} ({user_id})\nگروه: {challenge.get('group_title')}\n"
            "این فقط هشدار است؛ حذف کاربر تا تأیید مالک انجام نمی‌شود.", buttons=buttons)


async def _community_watcher_impl():
    """Periodic challenge bank polling, leaderboard reports, and event expiry."""
    while True:
        try:
            now = int(time.time())
            async with COMMUNITY_LOCK:
                key = COMMUNITY.get("active_event")
                ev = COMMUNITY.get("events", {}).get(key) if key else None
                if ev and ev.get("status") == "active" and ev.get("ends_at") and now >= int(ev["ends_at"]):
                    ev["status"] = "ended"; ev["ended_at"] = now; COMMUNITY["active_event"] = None
                    COMMUNITY["history"].append({"type": "event_auto_ended", "id": key, "at": now})
                    save_community_state()
                    await notify(OWNER_ID, f"⏰ ایونت {ev.get('name')} به پایان رسید.")
                due = []
                ending = []
                for challenge in list(COMMUNITY.get("challenges", {}).values()):
                    if challenge.get("status") != "active":
                        continue
                    if now >= int(challenge.get("ends_at", now + 1)):
                        ending.append(challenge)
                        continue
                    for user_key, participant in challenge.get("participants", {}).items():
                        if participant.get("withdrawn") or participant.get("disqualified"):
                            continue
                        if now >= int(participant.get("next_check_at", challenge.get("ends_at", now + 1))):
                            due.append((challenge, int(user_key), participant))
            # Do not hold COMMUNITY_LOCK while talking to Telegram.
            updated_challenges = {}
            for challenge, user_id, participant in due:
                ok = await _challenge_poll_participant(challenge, user_id, participant)
                if ok:
                    updated_challenges[str(challenge.get("id"))] = challenge
            # Send one combined ranking report per challenge, not one per participant.
            for challenge in updated_challenges.values():
                await _challenge_send_leaderboard(challenge)
            for challenge in ending:
                await _finish_challenge(challenge)
        except asyncio.CancelledError:
            raise
        except Exception as error:
            print("[COMMUNITY WATCHER ERROR]", repr(error))
        await asyncio.sleep(20)


async def _handle_challenge_callback_unlocked(event, user_id, action, argument):
    role = role_of(user_id)
    is_owner = role == "owner"

    if action == "ch_user":
        text, rows = challenge_user_panel(user_id)
        await show(event, text, rows)
        return None

    owner_actions = ("ch_menu", "ch_duration", "ch_create", "ch_history", "ch_stop", "ch_prize", "ch_prize_set", "ch_prize_random", "ch_kick", "ch_audit")
    if action in owner_actions and not is_owner:
        return "⛔ مدیریت چالش فقط در اختیار مالک است."

    if action == "ch_menu":
        text, rows = challenge_owner_panel(); await show(event, text, rows); return None
    if action == "ch_duration":
        text, rows = challenge_duration_panel(); await show(event, text, rows); return None
    if action == "ch_create":
        try:
            duration = int(argument)
        except ValueError:
            return "مدت چالش نامعتبر است."
        if duration not in [int(x) for x in CHALLENGE_DURATIONS]:
            return "مدت چالش معتبر نیست."
        if any(c.get("status") == "active" for c in COMMUNITY.get("challenges", {}).values()):
            return "در حال حاضر یک چالش سراسری فعال وجود دارد؛ ابتدا آن را تمام کن."
        challenge_id = uuid.uuid4().hex[:8]
        prize_days = random.choice(DEFAULT_CHALLENGE_PRIZES)
        now = int(time.time())
        challenge = {
            "id": challenge_id, "status": "active", "chat_id": None,
            "group_title": "تمام گروه‌های فعال کارخانه شرکت‌کنندگان", "metric": "wealth",
            "metric_name": CHALLENGE_METRICS["wealth"]["name"],
            "description": CHALLENGE_METRICS["wealth"]["description"],
            "duration": duration, "created_at": now, "ends_at": now + duration,
            "created_by": int(user_id), "participants": {}, "withdrawn": {}, "withdrawn_participants": {},
            "prize": {"type": "subscription_code", "days": prize_days, "default_random": True},
        }
        COMMUNITY.setdefault("challenges", {})[challenge_id] = challenge
        save_community_state()
        await notify(OWNER_ID, f"🏆 چالش اقتصادی سراسری فعال شد.\nمدت: {CHALLENGE_DURATIONS[str(duration)]}\nجایزه پیش‌فرض تصادفی: کد اشتراک {prize_days} روزه.")
        text, rows = challenge_owner_panel(); await show(event, "✅ چالش سراسری فعال شد؛ هر شرکت‌کننده از تمام گروه‌های فعال کارخانه خودش پایش می‌شود.\n\n" + text, rows); return None
    if action == "ch_audit":
        challenge = COMMUNITY.get("challenges", {}).get(argument)
        if not challenge:
            return "چالش پیدا نشد."
        await show(event, _challenge_audit_text(challenge), [[Button.inline("⬅️ مدیریت چالش‌ها", data=b"ch_menu")]])
        return None
    if action == "ch_top":
        active = [c for c in COMMUNITY.get("challenges", {}).values() if c.get("status") == "active"]
        challenge = active[-1] if active else None
        if challenge is None:
            return "چالش فعالی وجود ندارد. برای رتبه‌بندی نهایی دستور «برترین» را در پیوی بفرست."
        await _challenge_refresh_leaderboard(challenge)
        await show(event, _challenge_leaderboard_text(challenge), [[Button.inline("⬅️ چالش‌ها", data=b"ch_user")]])
        return None
    if action == "ch_prize":
        challenge = COMMUNITY.get("challenges", {}).get(argument)
        if not challenge or challenge.get("status") != "active": return "این چالش فعال نیست."
        text, rows = challenge_prize_panel(challenge); await show(event, text, rows); return None
    if action == "ch_prize_set":
        try: challenge_id, days_raw = argument.split("|", 1); days = int(days_raw)
        except ValueError: return "اطلاعات جایزه نامعتبر است."
        challenge = COMMUNITY.get("challenges", {}).get(challenge_id)
        if not challenge or challenge.get("status") != "active": return "این چالش فعال نیست."
        if days not in (3, 7, 14, 30, 60): return "مدت جایزه معتبر نیست."
        challenge["prize"] = {"type": "subscription_code", "days": days, "default_random": False}
        save_community_state()
        text, rows = challenge_prize_panel(challenge); await show(event, "✅ جایزه تغییر کرد.\n\n" + text, rows); return None
    if action == "ch_prize_random":
        challenge = COMMUNITY.get("challenges", {}).get(argument)
        if not challenge or challenge.get("status") != "active": return "این چالش فعال نیست."
        days = random.choice(DEFAULT_CHALLENGE_PRIZES)
        challenge["prize"] = {"type": "subscription_code", "days": days, "default_random": True}
        save_community_state()
        text, rows = challenge_prize_panel(challenge); await show(event, f"🎲 جایزه تصادفی جدید: کد اشتراک {days} روزه.\n\n" + text, rows); return None
    if action == "ch_join":
        challenge = COMMUNITY.get("challenges", {}).get(argument)
        if not challenge or challenge.get("status") != "active": return "این چالش فعال نیست."
        if time.time() >= float(challenge.get("ends_at", 0)): return "زمان این چالش تمام شده است."
        if str(user_id) in challenge.get("withdrawn", {}): return "قبلاً از این چالش انصراف داده‌ای و امکان بازگشت نداری."
        if str(user_id) in challenge.get("participants", {}): return "از قبل در این چالش شرکت کرده‌ای."
        account_id, account = _find_challenge_account(user_id)
        if account is None: return "برای شرکت باید ابتدا سلف خودت را متصل و فعال کنی. مالک و ادمین‌ها نیز با اکانت متصل خود می‌توانند شرکت کنند."
        groups = _challenge_active_factory_groups(account)
        if not groups:
            return "برای شرکت باید حداقل در یک گروه کارخانه‌ات روشن و فعال باشد."
        try:
            records = await _challenge_collect_bank_snapshots(account, groups)
        except Exception as error:
            return f"ثبت‌نام انجام نشد؛ سلف نتوانست از گروه‌های فعال کارخانه اطلاعات بانک معتبر بگیرد.\nعلت: {str(error)[:250]}"
        record = max(records, key=lambda item: int(item.get("timestamp", 0) or 0))
        baseline = _challenge_value(record.get("fields", {}), "wealth")
        bank = record.get("fields", {}).get("bank", {})
        if baseline is None:
            return "پاسخ بانک ناقص بود؛ مقدار نقد و جمع دارایی بانکی باید هر دو مشخص باشند."
        automation_groups = _challenge_active_automation_groups(account) or groups
        previous = await _challenge_pause_automation(account, automation_groups)
        participant = {
            "user_id": int(user_id), "name": account.meta.get("name") or f"کاربر {user_id}",
            "account_id": account.id, "groups": groups,
            "automation_groups": automation_groups,
            "baseline": int(baseline), "latest": int(baseline),
            "baseline_snapshot": dict(bank), "latest_snapshot": dict(bank),
            "joined_at": int(time.time()), "baseline_observed_at": int(record.get("timestamp", time.time())),
            "updated_at": int(record.get("timestamp", time.time())), "accrued_deposit_interest": 0,
            "deposit_cycle": None, "automation_before_challenge": previous,
            "next_check_at": int(time.time()) + 86400,
        }
        _, release_at = _challenge_apply_deposit_snapshot(participant, bank, participant["baseline_observed_at"])
        if release_at > time.time():
            participant["next_check_at"] = min(participant["next_check_at"], int(release_at))
        challenge.setdefault("participants", {})[str(user_id)] = participant
        save_community_state()
        await notify(OWNER_ID,
            f"🆕 شرکت‌کننده جدید در چالش {challenge.get('id')}\n"
            f"کاربر: {participant['name']} ({user_id})\n"
            f"{_challenge_bank_audit_line('دارایی شروع', bank)}\n"
            f"گروه‌های پایش: {len(groups)}"
        )
        await notify(user_id,
            f"✅ ثبت‌نامت در چالش انجام شد.\n{_challenge_bank_audit_line('دارایی شروع', bank)}\n"
            f"گروه‌های پایش: {len(groups)}\n"
            "سلفت خودش در تمام گروه‌هایی که کارخانه‌ات فعال بوده دستور بانک را می‌فرستد.\n"
            "کارخانه و چاپخانه تا پایان یا انصراف از چالش متوقف می‌مانند."
        )
        text, rows = challenge_user_panel(user_id); await show(event, text, rows); return None
    if action == "ch_leave":
        challenge = COMMUNITY.get("challenges", {}).get(argument)
        if not challenge or challenge.get("status") != "active": return "این چالش فعال نیست."
        participant = challenge.get("participants", {}).pop(str(user_id), None)
        if participant is None: return "در این چالش شرکت نکرده‌ای."
        participant["withdrawn"] = True
        participant["withdrawn_at"] = int(time.time())
        challenge.setdefault("withdrawn_participants", {})[str(user_id)] = participant
        challenge.setdefault("withdrawn", {})[str(user_id)] = int(time.time())
        account = accounts.get(participant.get("account_id"))
        if account is not None:
            await _challenge_restore_automation(account, participant.get("automation_groups") or participant.get("groups") or ([challenge.get("chat_id")] if challenge.get("chat_id") else []), participant.get("automation_before_challenge"))
        save_community_state()
        text, rows = challenge_user_panel(user_id); await show(event, "از چالش انصراف دادی؛ امکان ثبت‌نام مجدد در همین چالش وجود ندارد.\n\n" + text, rows); return None
    if action == "ch_kick":
        try: challenge_id, target_raw = argument.split("|", 1); target = int(target_raw)
        except ValueError: return "اطلاعات حذف نامعتبر است."
        challenge = COMMUNITY.get("challenges", {}).get(challenge_id)
        if not challenge or challenge.get("status") != "active": return "چالش فعال نیست."
        participant = challenge.get("participants", {}).pop(str(target), None)
        if participant is None: return "این کاربر دیگر شرکت‌کننده نیست."
        participant["disqualified"] = True
        participant["disqualified_at"] = int(time.time())
        challenge.setdefault("withdrawn_participants", {})[str(target)] = participant
        challenge.setdefault("withdrawn", {})[str(target)] = int(time.time())
        account = accounts.get(participant.get("account_id"))
        if account is not None:
            await _challenge_restore_automation(account, participant.get("automation_groups") or participant.get("groups") or ([challenge.get("chat_id")] if challenge.get("chat_id") else []), participant.get("automation_before_challenge"))
        save_community_state()
        await notify(target, "⛔ مالک پس از بررسی هشدار ضدسلف، تو را از چالش حذف کرد.")
        text, rows = challenge_owner_panel(); await show(event, "✅ شرکت‌کننده از چالش حذف شد.\n\n" + text, rows); return None
    if action == "ch_stop":
        challenge = COMMUNITY.get("challenges", {}).get(argument)
        if not challenge or challenge.get("status") != "active": return "این چالش فعال نیست."
        await _finish_challenge(challenge)
        text, rows = challenge_owner_panel(); await show(event, "⛔ چالش پایان یافت.\n\n" + text, rows); return None
    if action == "ch_history":
        items = [x for x in COMMUNITY.get("history", []) if str(x.get("type", "")).startswith("challenge")][-15:]
        text = "📜 تاریخچه چالش‌ها\n━━━━━━━━━━━━━━━━━━\n"
        text += "\n".join(f"• {x.get('metric')} · {x.get('id')} · {x.get('type')}" for x in items) or "هنوز چالشی به پایان نرسیده است."
        await show(event, text, [[Button.inline("⬅️ مدیریت چالش‌ها", data=b"ch_menu")]]); return None
    return None


async def handle_challenge_callback(event, user_id, action, argument):
    async with COMMUNITY_LOCK:
        return await _handle_challenge_callback_unlocked(event, user_id, action, argument)


# ---------------------------------------------------------
# ADMIN / OWNER MENUS
# ---------------------------------------------------------

def admin_menu(user_id=None):

    rows = []
    if admin_has_permission(user_id, "accounts"):
        rows.append([Button.inline(f"📋 اکانت‌ها  ·  {len(accounts_meta)}/{get_max_accounts()}", data=b"accs")])
    if admin_has_permission(user_id, "codes"):
        rows.append([Button.inline("🎟 ساخت کد ویژه", data=b"newcode")])
    if admin_has_permission(user_id, "broadcast"):
        rows.append([Button.inline("📢 پیام همگانی", data=b"bc")])
    if admin_has_permission(user_id, "invites"):
        rows.append([Button.inline("👥 بررسی دعوت‌ها", data=b"invlist")])
    if admin_has_permission(user_id, "support"):
        rows.append([Button.inline("📨 صندوق باگ‌ها و پیشنهادها", data=b"supportlist")])

    rows.append([Button.inline("⚙️ پنل سلف من", data=b"spm")])
    rows.append([Button.inline("🏆 شرکت در چالش اقتصادی", data=b"ch_user")])
    rows.append([Button.inline("🧪 فعال‌کردن حالت تست کاربر عادی", data=b"testmode")])

    own_line = ""
    own_id = find_user_account(user_id) if user_id else None
    if own_id is not None:
        own_meta = accounts_meta[own_id]
        rows.append([Button.inline(
            "🔌 خاموش‌کردن اتصال خودکار پروکسی" if own_meta.get("auto_proxy_enabled", False) else "🔌 روشن‌کردن اتصال خودکار پروکسی",
            data=f"myproxy_toggle:{own_id}".encode()
        )])
        own_line = (
            f"\n👤 سلف متصل: {own_meta.get('name', '?')}\n"
            f"وضعیت: {status_text(own_id)}  ·  اعتبار: {remaining_text(own_meta)}\n"
        )

    text = (
        "🛡 پنل مدیریت\n"
        "━━━━━━━━━━━━━━━━━━\n"
        f"{own_line}\n"
        "از بخش‌های مجاز زیر استفاده کن. دسترسی‌ها توسط مالک تنظیم می‌شوند."
    )
    return text, rows



# =========================================================
# PIU PIU — owner-only game automation (owner user session)
# =========================================================

PIU_DUNGEON_INTERVAL = 3 * 60 * 60
PIU_TASKS = {}
PIU_LOCKS = {"dungeon": asyncio.Lock(), "treasury": asyncio.Lock()}


def piu_config():
    cfg = STATE.setdefault("piu_piu", {})
    defaults = {
        "enabled": False, "chat_id": None, "chat_title": "",
        "treasury_interval_minutes": 60, "last_dungeon": 0,
        "last_treasury": 0, "last_error": ""
    }
    for key, value in defaults.items():
        cfg.setdefault(key, value)
    try:
        cfg["treasury_interval_minutes"] = max(1, min(1440, int(cfg.get("treasury_interval_minutes", 60))))
    except (TypeError, ValueError):
        cfg["treasury_interval_minutes"] = 60
    cfg["enabled"] = bool(cfg.get("enabled", False))
    return cfg


def piu_owner_allowed(user_id):
    try:
        return int(user_id) == int(OWNER_ID)
    except (TypeError, ValueError):
        return False


async def piu_group_choices():
    client = get_owner_user_client()
    if client is None:
        return [], "سلف مالک متصل یا مجاز نیست."
    try:
        dialogs = await client.get_dialogs(limit=300)
        choices = []
        for dialog in dialogs:
            entity = getattr(dialog, "entity", None)
            if not (getattr(dialog, "is_group", False) or getattr(entity, "megagroup", False)):
                continue
            peer_id = int(getattr(dialog, "id", 0) or 0)
            if not peer_id:
                continue
            title = str(getattr(dialog, "title", None) or getattr(entity, "title", None) or peer_id)
            choices.append((peer_id, title[:48]))
        return choices[:80], None
    except Exception as exc:
        return [], f"خطا در دریافت گروه‌ها: {type(exc).__name__}: {str(exc)[:120]}"


def piu_panel():
    cfg = piu_config()
    status = "🟢 فعال" if cfg["enabled"] else "🔴 غیرفعال"
    group = cfg.get("chat_title") or "انتخاب نشده"
    interval = int(cfg.get("treasury_interval_minutes", 60))
    dungeon_last = datetime.fromtimestamp(cfg["last_dungeon"]).strftime("%Y-%m-%d %H:%M:%S") if cfg.get("last_dungeon") else "هنوز اجرا نشده"
    treasury_last = datetime.fromtimestamp(cfg["last_treasury"]).strftime("%Y-%m-%d %H:%M:%S") if cfg.get("last_treasury") else "هنوز اجرا نشده"
    rows = [
        [Button.inline("🟢 فعال‌سازی" if not cfg["enabled"] else "🔴 غیرفعال‌سازی", data=b"pp_toggle")],
        [Button.inline("🎯 انتخاب گروه بازی", data=b"pp_groups")],
        [Button.inline(f"⏱ فاصله خزانه: {interval} دقیقه", data=b"pp_intervals")],
        [Button.inline("🔄 تازه‌سازی وضعیت", data=b"pp_menu")],
        [Button.inline("⬅️ پنل مالک", data=b"menu")]
    ]
    text = (
        "🎮 پیو پیو\n━━━━━━━━━━━━━━━━━━\n"
        f"وضعیت: {status}\n"
        f"گروه بازی: {group}\n"
        "دانجن: هر ۳ ساعت یک‌بار\n"
        f"خزانه: هر {interval} دقیقه\n\n"
        f"آخرین اجرای دانجن: {dungeon_last}\n"
        f"آخرین اجرای خزانه: {treasury_last}"
    )
    if cfg.get("last_error"):
        text += "\n\n⚠️ آخرین خطا: " + str(cfg["last_error"])[:300]
    return text, rows


def _piu_message_text(message):
    return str(getattr(message, "raw_text", None) or getattr(message, "message", None) or "")


def _piu_button_rows(message):
    markup = getattr(message, "buttons", None)
    if not markup:
        return []
    return [[button for button in row] for row in markup]


async def _piu_wait_message(client, chat_id, after_id, predicate, timeout=90, interval=2, bot_only=True):
    deadline = asyncio.get_running_loop().time() + timeout
    while asyncio.get_running_loop().time() < deadline:
        try:
            messages = await client.get_messages(chat_id, limit=30)
            for msg in reversed(list(messages or [])):
                if int(getattr(msg, "id", 0) or 0) <= int(after_id or 0):
                    continue
                if not predicate(_piu_message_text(msg)):
                    continue
                if bot_only:
                    is_bot, _sender = await _game_data_sender_is_bot(msg)
                    if not is_bot:
                        continue
                return msg
        except Exception as exc:
            print("[PIU WAIT MESSAGE]", type(exc).__name__, str(exc)[:160])
        await asyncio.sleep(interval)
    return None


async def _piu_wait_edit(client, chat_id, message_id, predicate, timeout=60, interval=2):
    deadline = asyncio.get_running_loop().time() + timeout
    while asyncio.get_running_loop().time() < deadline:
        try:
            msg = await client.get_messages(chat_id, ids=message_id)
            if msg and predicate(_piu_message_text(msg)):
                return msg
        except Exception as exc:
            print("[PIU WAIT EDIT]", type(exc).__name__, str(exc)[:140])
        await asyncio.sleep(interval)
    return None


async def _piu_click_first(message):
    rows = _piu_button_rows(message)
    for ri, row in enumerate(rows):
        if row:
            await message.click(ri, 0)
            return True
    return False


async def piu_run_dungeon():
    async with PIU_LOCKS["dungeon"]:
        cfg = piu_config()
        client = get_owner_user_client()
        chat_id = cfg.get("chat_id")
        if client is None or not chat_id:
            raise RuntimeError("سلف مالک یا گروه بازی تنظیم نشده است")
        command = await client.send_message(int(chat_id), "پیو دانجن")
        created = await _piu_wait_message(
            client, int(chat_id), command.id,
            lambda t: "دانجن جدید" in t and "باز کرد" in t,
            timeout=100
        )
        if not created:
            raise RuntimeError("پیام باز شدن دانجن پیدا نشد")
        if not await _piu_click_first(created):
            raise RuntimeError("دکمه ورود اولیه دانجن پیدا نشد")

        level_msg = await _piu_wait_edit(
            client, int(chat_id), created.id,
            lambda t: "دانجن سطح" in t,
            timeout=70
        )
        if not level_msg:
            # Some game versions post a new message instead of editing.
            level_msg = await _piu_wait_message(client, int(chat_id), created.id,
                                                lambda t: "دانجن سطح" in t, timeout=20)
        if not level_msg:
            raise RuntimeError("سطح دانجن دریافت نشد")
        match = re.search(r"دانجن\s*سطح\s*(\d+)", _piu_message_text(level_msg), re.I)
        if not match or int(match.group(1)) not in (4, 5):
            print("[PIU DUNGEON] level not eligible; will retry next cycle")
            return False
        if not await _piu_click_first(level_msg):
            raise RuntimeError("دکمه تأیید دانجن پیدا نشد")

        fanart = await _piu_wait_message(
            client, int(chat_id), int(level_msg.id),
            lambda t: "فن‌آرت" in t and "انتخاب" in t,
            timeout=90
        )
        if not fanart:
            raise RuntimeError("پیام انتخاب فن‌آرت پس از تأیید دانجن پیدا نشد")

        # Record the markup size so the final green action is not clicked early.
        initial_rows = _piu_button_rows(fanart)
        initial_button_count = sum(len(row) for row in initial_rows)

        # Select the first button in rows 1, 2, 5 and 6 (zero-based: 0,1,4,5).
        for row_index in (0, 1, 4, 5):
            current = await client.get_messages(int(chat_id), ids=fanart.id)
            rows = _piu_button_rows(current)
            if row_index >= len(rows) or not rows[row_index]:
                raise RuntimeError(f"ردیف فن‌آرت {row_index + 1} موجود نیست")
            await current.click(row_index, 0)
            await asyncio.sleep(1.2)

        # The final confirmation button appears only after all four selections.
        deadline = asyncio.get_running_loop().time() + 60
        confirmed = False
        while asyncio.get_running_loop().time() < deadline:
            current = await client.get_messages(int(chat_id), ids=fanart.id)
            rows = _piu_button_rows(current)
            button_count = sum(len(row) for row in rows)
            if button_count > initial_button_count and rows and rows[-1]:
                # The additional button appears only after all four selections.
                try:
                    await current.click(len(rows) - 1, len(rows[-1]) - 1)
                    confirmed = True
                    break
                except Exception:
                    pass
            await asyncio.sleep(2)
        if not confirmed:
            raise RuntimeError("دکمه نهایی پس از انتخاب چهار فن‌آرت ظاهر نشد")
        cfg["last_dungeon"] = time.time()
        cfg["last_error"] = ""
        save_bot_state()
        return True


async def piu_run_treasury():
    async with PIU_LOCKS["treasury"]:
        cfg = piu_config()
        client = get_owner_user_client()
        chat_id = cfg.get("chat_id")
        if client is None or not chat_id:
            raise RuntimeError("سلف مالک یا گروه بازی تنظیم نشده است")
        command = await client.send_message(int(chat_id), "پیو خزانه")
        response = await _piu_wait_message(
            client, int(chat_id), command.id,
            lambda t: bool(t.strip()), timeout=45
        )
        if not response:
            raise RuntimeError("پاسخ دستور پیو خزانه دریافت نشد")
        rows = _piu_button_rows(response)
        if len(rows) < 2 or not rows[1]:
            raise RuntimeError("دکمه سمت چپ ردیف دوم خزانه پیدا نشد")
        await response.click(1, 0)
        cfg["last_treasury"] = time.time()
        cfg["last_error"] = ""
        save_bot_state()
        return True


async def _piu_loop(kind):
    interval = PIU_DUNGEON_INTERVAL if kind == "dungeon" else None
    while True:
        cfg = piu_config()
        if not cfg.get("enabled") or not cfg.get("chat_id"):
            await asyncio.sleep(5)
            continue
        try:
            if kind == "dungeon":
                completed = await piu_run_dungeon()
                # An ineligible dungeon level is retried after roughly two minutes.
                interval = PIU_DUNGEON_INTERVAL if completed else 120
            else:
                await piu_run_treasury()
                interval = int(piu_config().get("treasury_interval_minutes", 60)) * 60
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            cfg["last_error"] = f"{kind}: {type(exc).__name__}: {str(exc)[:220]}"
            save_bot_state()
            print("[PIU LOOP ERROR]", kind, type(exc).__name__, str(exc)[:220])
            interval = PIU_DUNGEON_INTERVAL if kind == "dungeon" else int(cfg.get("treasury_interval_minutes", 60)) * 60
        await asyncio.sleep(max(30, int(interval or 60)) + random.randint(0, 25))


def piu_start_tasks():
    for kind in ("dungeon", "treasury"):
        task = PIU_TASKS.get(kind)
        if task is None or task.done():
            PIU_TASKS[kind] = asyncio.create_task(_piu_loop(kind), name=f"piu-{kind}")


def piu_stop_tasks():
    for task in PIU_TASKS.values():
        if task and not task.done():
            task.cancel()
    PIU_TASKS.clear()


def owner_menu(user_id=None):

    pending = shop_pending_count()
    global_label = (
        "🟢 روشن‌کردن سلف در همه اکانت‌ها"
        if STATE.get("global_off")
        else "🔴 خاموش‌کردن سلف در همه اکانت‌ها"
    )

    rows = [
        [
            Button.inline(f"📋 اکانت‌ها · {len(accounts_meta)}/{get_max_accounts()}", data=b"accs"),
            Button.inline("➕ افزودن اکانت", data=b"addown")
        ],
        [
            Button.inline(f"🏪 فروشگاه · {pending} در انتظار", data=b"shop"),
            Button.inline("🎟 ساخت کد ویژه", data=b"newcode")
        ],
        [
            Button.inline(f"👮 ادمین‌ها · {len(STATE['admins'])}", data=b"admins"),
            Button.inline("📜 کدهای ویژه", data=b"codes")
        ],
        [
            Button.inline("👥 کاربران", data=b"users"),
            Button.inline("👥 کاربران دعوت‌شده", data=b"invlist")
        ],
        [
            Button.inline("🎁 تنظیم پاداش دعوت", data=b"invreward"),
            Button.inline("📨 پشتیبانی", data=b"supportlist")
        ],
        [
            Button.inline("📢 پیام همگانی", data=b"bc"),
            Button.inline("📦 پشتیبان‌گیری", data=b"backup")
        ],
        [Button.inline("♻️ بازیابی از پشتیبان", data=b"restore")],
        [Button.inline("⚙️ پنل سلف من", data=b"spm")],
        [Button.inline("🔐 درخواست‌های رضایت", data=b"ac_list")],
        [Button.inline("👥 پنل دیگران", data=b"ac_others")],
        [Button.inline("🏆 مدیریت چالش‌های واقعی", data=b"ch_menu")],
        [Button.inline("🏆 شرکت مالک در چالش", data=b"ch_user")],
        [Button.inline(f"👥 ظرفیت اتصال سلف‌ها · {len(accounts_meta)}/{get_max_accounts()}", data=b"maxacc")],
        [Button.inline("🎉 ایونت‌های مناسبتی", data=b"ev_menu")],
        [Button.inline("🧪 فعال‌کردن حالت تست کاربر عادی", data=b"testmode")],
        [Button.inline(global_label, data=b"gtog")]
    ]

    # ServiceWatch is displayed only to the immutable OWNER_ID, never owner_full admins.
    if user_id is not None and int(user_id) == int(OWNER_ID):
        rows.insert(-1, [Button.inline("🎮 پیو پیو", data=b"pp_menu")])
        rows.insert(-1, [Button.inline("📡 ServiceWatch | پایش سرویس‌ها", data=b"proxy_menu")])

    text = (
        "👑 پنل مالک\n"
        "━━━━━━━━━━━━━━━━━━\n"
        f"وضعیت سلف سراسری: {'⛔ خاموش' if STATE.get('global_off') else '🟢 روشن'}\n"
        f"اکانت‌های ثبت‌شده: {len(accounts_meta)} از {get_max_accounts()}\n"
        f"رسیدهای در انتظار: {pending}\n\n"
        "مدیریت اکانت‌ها، کاربران، اشتراک‌ها و تنظیمات ربات"
    )
    return text, rows


def menu_for(user_id):

    if int(user_id) in TEST_MODE_USERS:
        return user_menu(user_id)

    role = role_of(user_id)

    if role == "owner":
        return owner_menu(user_id)

    if role == "admin":
        return admin_menu(user_id)

    text, rows = user_menu(user_id)
    if COMMUNITY.get("active_event"):
        active_event = COMMUNITY["events"].get(COMMUNITY["active_event"], {})
        if active_event.get("status") == "active":
            text += f"\n\n🎉 ایونت فعال: {active_event.get('name')} {active_event.get('theme', '')}"
    return text, rows


def accounts_panel():

    lines = [
        "📋 اکانت‌ها",
        "━━━━━━━━━━━━━━━━━━",
        f"ظرفیت: {len(accounts_meta)}/{get_max_accounts()}",
        "🟢 فعال   🔴 خاموش   ⚠️ نیاز به ورود مجدد"
    ]

    if not accounts_meta:
        lines.append("\nهنوز اکانتی وصل نشده است.")

    rows = []

    for account_id, meta in accounts_meta.items():

        rows.append([
            Button.inline(
                f"{status_icon(account_id)} {meta.get('name', '?')} • {remaining_text(meta)}",
                data=f"acc:{account_id}".encode()
            )
        ])

    rows.append(back_button())

    return "\n".join(lines), rows


def account_panel(account_id, role):

    meta = accounts_meta.get(account_id)

    if meta is None:
        return accounts_panel()

    account = accounts.get(account_id)

    running = 0

    if account is not None:

        running = sum(
            1
            for group in (account.tasks, account.battle_tasks)
            for task in group.values()
            if not task.done()
        )

    expires_at = meta.get("expires_at")

    end_text = (
        time.strftime("%Y-%m-%d %H:%M UTC", time.gmtime(expires_at))
        if expires_at
        else "—"
    )

    text = (
        f"👤 {meta.get('name', '?')}\n"
        "━━━━━━━━━━━━━━━━━━\n"
        f"شناسه داخلی: {account_id}\n"
        f"نوع: {'مالک' if meta.get('kind', 'owner') == 'owner' else 'کاربر'}\n"
        f"وضعیت سلف: {status_text(account_id)}\n"
        f"مدت باقی‌مانده: {remaining_text(meta)}\n"
        f"اتصال خودکار پروکسی: {'روشن' if meta.get('auto_proxy_enabled', False) else 'خاموش'}\n"
        f"پایان مدت: {end_text}\n"
        f"عملیات در حال اجرا: {running}"
    )

    toggle_label = (
        "🔴 خاموش کردن سلف"
        if meta.get("enabled")
        else "🟢 روشن کردن سلف"
    )

    rows = [[Button.inline(toggle_label, data=f"tog:{account_id}".encode())]]

    if role == "owner":
        rows.append([Button.inline("🔌 خاموش‌کردن اتصال خودکار پروکسی" if meta.get("auto_proxy_enabled", False) else "🔌 روشن‌کردن اتصال خودکار پروکسی", data=f"auto_proxy_toggle:{account_id}".encode())])

        rows.append([
            Button.inline("⏳ تنظیم مدت", data=f"days:{account_id}".encode()),
            Button.inline("➕ تمدید", data=f"ext:{account_id}".encode())
        ])

        for feature_key, feature_label in FEATURES.items():

            enabled = meta.get("features", {}).get(feature_key, True)

            rows.append([
                Button.inline(
                    f"{'✅' if enabled else '⛔'} {feature_label}",
                    data=f"ft:{feature_key}:{account_id}".encode()
                )
            ])

        rows.append([
            Button.inline("🗑 حذف اکانت", data=f"del:{account_id}".encode())
        ])

    rows.append(back_button(b"accs"))

    return text, rows


def requests_panel():

    pending = pending_requests()

    lines = [
        "🛒 درخواست‌های خرید",
        "━━━━━━━━━━━━━━━━━━"
    ]

    if not pending:
        lines.append("درخواستی در انتظار نیست.")

    rows = []

    for request_id, info in pending.items():

        rows.append([
            Button.inline(
                f"#{request_id} • {user_label(info['uid'])}",
                data=f"rq:{request_id}".encode()
            )
        ])

    rows.append(back_button())

    return "\n".join(lines), rows


def request_panel(request_id):

    info = STATE["requests"].get(request_id)

    if info is None:
        return requests_panel()

    text = (
        f"🛒 درخواست خرید #{request_id}\n"
        "━━━━━━━━━━━━━━━━━━\n"
        f"کاربر: {user_label(info['uid'])}\n"
        f"آیدی عددی: {info['uid']}\n"
        f"زمان: {time.strftime('%Y-%m-%d %H:%M UTC', time.gmtime(info['time']))}\n"
        f"وضعیت: {info['status']}"
    )

    rows = []

    if info["status"] == "pending":

        rows.append([
            Button.inline("✅ تایید و تعیین مدت", data=f"rq_ok:{request_id}".encode()),
            Button.inline("❌ رد", data=f"rq_no:{request_id}".encode())
        ])

    rows.append(back_button(b"rqlist"))

    return text, rows


def admins_panel():

    lines = [
        "👮 مدیریت ادمین‌ها",
        "━━━━━━━━━━━━━━━━━━",
        "برای هر ادمین می‌توانی دسترسی‌ها را جداگانه تنظیم کنی."
    ]
    rows = []
    if not STATE["admins"]:
        lines.append("\nهنوز ادمینی تعیین نشده است.")
    for admin_id in STATE["admins"]:
        full_access = bool(STATE.setdefault("admin_permissions", {}).get(str(admin_id), {}).get("owner_full", False))
        rows.append([Button.inline(
            f"{'👑 دسترسی کامل مالک' if full_access else '⚙️ دسترسی‌ها'}: {user_label(admin_id)}",
            data=f"admmanage:{admin_id}".encode()
        )])
        rows.append([Button.inline(
            f"❌ عزل {user_label(admin_id)}",
            data=f"adm_rm:{admin_id}".encode()
        )])
    rows.append([Button.inline("➕ افزودن ادمین", data=b"adm_add")])
    if STATE["admins"]:
        rows.append([Button.inline("🌐 تنظیم دسترسی‌ها برای همه ادمین‌ها", data=b"admglobalmenu")])
        rows.append([
            Button.inline("✅ فعال‌سازی همه دسترسی‌ها", data=b"adm_all_on"),
            Button.inline("⛔ قطع همه دسترسی‌ها", data=b"adm_all_off")
        ])
    rows.append(back_button())
    return "\n".join(lines), rows


def admin_global_permissions_panel():

    lines = ["🌐 دسترسی‌های عمومی ادمین‌ها", "━━━━━━━━━━━━━━━━━━", "با هر دکمه، همان دسترسی برای همه ادمین‌ها فعال یا غیرفعال می‌شود."]
    rows = []
    admin_ids = [int(x) for x in STATE.get("admins", [])]
    for key, label in ADMIN_PERMISSION_LABELS.items():
        enabled = bool(admin_ids) and all(admin_has_permission(admin_id, key) for admin_id in admin_ids)
        rows.append([Button.inline(
            f"{'🟢 فعال برای همه' if enabled else '⚪ غیرفعال برای بعضی/همه'} | {label}",
            data=f"admglobal:{key}".encode()
        )])
    rows.append([Button.inline("⬅️ بازگشت", data=b"admins")])
    return "\n".join(lines), rows


def codes_panel():

    codes = list(STATE["codes"].items())[-15:]

    lines = [
        "📜 مدیریت کدهای ویژه",
        "━━━━━━━━━━━━━━━━━━",
        "برای قطع کد و اشتراک فعال‌شده با آن، دکمه انقضای همان کد را بزن."
    ]
    rows = []

    if not codes:
        lines.append("\nهنوز کدی ساخته نشده است.")

    for code, info in reversed(codes):

        if info.get("revoked"):
            state = "⛔ منقضی‌شده توسط مالک"
        elif info.get("used_by"):
            state = f"✅ مصرف شد ({user_label(info['used_by'])})"
        else:
            state = "🟡 مصرف‌نشده"

        lines.append(f"\n🎟 {code} • {info['days']} روز\n{state}")

        if not info.get("revoked"):
            rows.append([Button.inline(
                f"⛔ منقضی‌کردن {code}",
                data=f"codeexpire:{code}".encode()
            )])

    rows.append(back_button())
    return "\n".join(lines), rows


# ---------------------------------------------------------
# LOGIN FLOW (شماره -> کد ورود -> رمز دومرحله‌ای؛ هیچ‌کدام ذخیره نمی‌شوند)
# ---------------------------------------------------------

DISCLOSURE = (
    "🔐 قبل از اتصال بخوان:\n\n"
    "• سلف با اجازه‌ی تو روی اکانتت اجرا می‌شود و فقط در گروه‌هایی که خودت دستور بدهی فعال است.\n"
    "• شماره، کد ورود و رمز دومرحله‌ای فقط برای ورود استفاده می‌شوند و ذخیره نمی‌شوند.\n"
    "• نشست (Session) اکانت رمزنگاری‌شده نگهداری می‌شود.\n"
    "• هر زمان با «حذف اکانت من» نشست بسته و داده‌ها پاک می‌شود. "
    "از تلگرام ← Devices هم می‌توانی آن را ببندی.\n\n"
    "با زدن «موافقم» ادامه می‌دهی."
)


async def start_purpose(event, user_id, purpose):

    days, error = validate_purpose(user_id, purpose)

    if error:

        await event.respond(error, buttons=[back_button()])
        return

    is_owner_account = purpose["kind"] == "owner"

    # اکانتی که قبلاً وصل شده: بدون شماره و کد، فقط فعال/تمدید می‌شود
    if not is_owner_account:

        existing = find_user_account(user_id)

        if existing is not None:

            if accounts[existing].authorized:

                if purpose.get("kind") == "invite":
                    try:
                        shown_days = await complete_invitation(user_id, purpose.get("code", ""), existing)
                    except ValueError as error:
                        await event.respond(str(error), buttons=[back_button()])
                        return
                else:
                    commit_purpose(user_id, purpose)
                    if days:
                        apply_grant(existing, days)
                    shown_days = days

                text, rows = user_status_panel(user_id)
                await event.respond(
                    f"✅ سلف روی اکانت قبلی‌ات فعال شد ({shown_days} روز).\n\n{text}",
                    buttons=rows
                )

                return

            # Session باطل‌شده؛ باید دوباره وارد شود
            await remove_account(existing)

    if len(accounts_meta) >= get_max_accounts():

        await event.respond(
            f"⚠️ ظرفیت اکانت‌ها ({get_max_accounts()}) تکمیل است. بعداً دوباره امتحان کن.",
            buttons=[back_button()]
        )

        return

    await clear_flow(user_id)

    if is_owner_account:

        flows[user_id] = {"step": "phone", "purpose": purpose}

        await event.respond(
            "📱 شماره اکانت را با کد کشور بفرست.\n"
            "مثال: +989121234567\n\nبرای لغو: /cancel"
        )

        return

    flows[user_id] = {"step": "consent", "purpose": purpose}

    await event.respond(
        DISCLOSURE,
        buttons=[
            [Button.inline("✅ موافقم، ادامه", data=b"consent")],
            [Button.inline("❌ انصراف", data=b"menu")]
        ]
    )


async def finish_login(event, user_id):

    flow = flows[user_id]
    temporary = flow["client"]
    purpose = flow["purpose"]

    await safe_delete(event)  # پاک کردن پیام حاوی کد/رمز

    async def abort(message):

        try:
            await temporary.log_out()
        except Exception:
            pass

        flow["client"] = None
        flows.pop(user_id, None)

        await event.respond(message, buttons=[back_button()])

    me = await temporary.get_me()

    if any(
        meta.get("user_id") and meta.get("user_id") == me.id
        for meta in accounts_meta.values()
    ):

        await abort("⚠️ این اکانت قبلاً در ربات ثبت شده است.")
        return

    if len(accounts_meta) >= get_max_accounts():

        await abort(f"⚠️ ظرفیت اکانت‌ها ({get_max_accounts()}) تکمیل شد.")
        return

    # برای کاربر عادی، مصرف‌شدنِ تست/کد/خرید دوباره بررسی می‌شود
    days, error = validate_purpose(user_id, purpose)

    if error:

        await abort(error)
        return

    is_owner_account = purpose["kind"] == "owner"
    account_id = new_account_id()

    accounts_meta[account_id] = {
        "name": me.first_name or me.username or account_id,
        "user_id": me.id,
        "kind": "owner" if is_owner_account else "user",
        "bot_user": user_id,
        "enabled": True,
        "expires_at": None,
        "created": int(time.time()),
        "auto_proxy_enabled": False,
        "auto_proxy_fingerprint": ""
    }

    save_session_string(account_id, temporary.session.save())

    await start_account(account_id, temporary)

    flow["client"] = None  # دیگر نباید قطع شود؛ حالا مالکش Account است
    flows.pop(user_id, None)

    if is_owner_account:

        save_accounts_meta()

        text, rows = account_panel(account_id, "owner")

        await event.respond(
            f"✅ اکانت وصل شد. مدت: نامحدود (از پنل می‌توانی مدت بگذاری).\n\n{text}",
            buttons=rows
        )

        return

    if purpose.get("kind") == "invite":
        try:
            shown_days = await complete_invitation(user_id, purpose.get("code", ""), account_id)
        except ValueError as error:
            # A code may reach its final use while another person is completing
            # login. Do not leave a newly connected account without a referral.
            await remove_account(account_id)
            await event.respond(
                f"{error}\nاتصال این اکانت لغو شد؛ از دعوت‌کننده کد دیگری بگیر.",
                buttons=[back_button()]
            )
            return
    else:
        commit_purpose(user_id, purpose)
        if days:
            apply_grant(account_id, days)
        shown_days = days

    text, rows = user_status_panel(user_id)
    await event.respond(
        f"✅ سلف روی اکانتت وصل و فعال شد ({shown_days} روز).\n\n{text}",
        buttons=rows
    )

    await notify(
        OWNER_ID,
        f"👤 {user_label(user_id)} سلف را وصل کرد.\n"
        f"نوع: {purpose['kind']} • مدت: {shown_days} روز"
    )


# ---------------------------------------------------------
# BUY
# ---------------------------------------------------------

def shop():

    data = STATE.setdefault("shop", {})

    data.setdefault("enabled", True)
    data.setdefault("card", "")
    data.setdefault("holder", "")
    data.setdefault("plans", {})
    data.setdefault("orders", {})

    return data


def new_numeric_id(mapping):

    numbers = [int(key) for key in mapping if str(key).isdigit()]

    return str(max(numbers, default=0) + 1)


def shop_pending_count():

    return sum(
        1
        for order in shop()["orders"].values()
        if order.get("status") == "receipt"
    )


def money(value):

    return f"{int(value):,} تومان"


def format_card(number):

    digits = re.sub(r"\D", "", number or "")

    return " ".join(digits[i:i + 4] for i in range(0, len(digits), 4))


def find_open_order(user_id):

    for order_id, order in shop()["orders"].items():

        if order.get("uid") == user_id and order.get("status") == "awaiting_receipt":
            return order_id

    return None


def shop_menu(user_id):

    data = shop()

    lines = ["🛒 خرید اشتراک", "━━━━━━━━━━━━━━━━━━"]
    rows = []

    if not data["enabled"]:

        lines.append("فروشگاه فعلاً بسته است.")

    elif not data["plans"]:

        lines.append("هنوز اشتراکی تعریف نشده است.")

    else:

        lines.append("یکی از اشتراک‌ها را انتخاب کن:")

        for plan_id, plan in data["plans"].items():

            rows.append([
                Button.inline(
                    f"{plan['name']} • {plan['days']} روز • {money(plan['price'])}",
                    data=f"plan:{plan_id}".encode()
                )
            ])

    entitled = int(get_user(user_id).get("entitled_days", 0))

    if entitled > 0:

        rows.append([
            Button.inline(
                f"🔌 فعال‌سازی اشتراک خریداری‌شده ({entitled} روز)",
                data=b"activate"
            )
        ])

    open_order = find_open_order(user_id)

    if open_order:

        rows.append([
            Button.inline(
                f"📄 ارسال رسید سفارش #{open_order}",
                data=f"porder:{open_order}".encode()
            )
        ])

    rows.append(back_button())

    return "\n".join(lines), rows


async def handle_buy(event, user_id):

    text, rows = shop_menu(user_id)

    await show(event, text, rows)


def payment_text(order):

    data = shop()

    return (
        f"💳 پرداخت سفارش #{order['id']}\n"
        "━━━━━━━━━━━━━━━━━━\n"
        f"اشتراک: {order['plan_name']} ({order['days']} روز)\n"
        f"مبلغ: {money(order['price'])}\n\n"
        f"شماره کارت:\n`{format_card(data['card'])}`\n"
        + (f"به نام: {data['holder']}\n" if data.get("holder") else "")
        + "\nبعد از واریز، «عکس رسید» یا «شماره پیگیری» را همین‌جا بفرست."
    )


async def grant_order(order):

    """بعد از تایید مالک، اشتراک را برای خریدار فعال می‌کند."""

    user_id = order["uid"]
    days = int(order["days"])

    existing = find_user_account(user_id)

    if existing is not None and accounts[existing].authorized:

        apply_grant(existing, days)

        text, rows = user_status_panel(user_id)

        await notify(
            user_id,
            f"✅ پرداختت تایید شد؛ اشتراک «{order['plan_name']}» ({days} روز) فعال شد.\n\n{text}",
            buttons=rows
        )

        return

    user = get_user(user_id)
    user["entitled_days"] = int(user.get("entitled_days", 0)) + days
    save_bot_state()

    await notify(
        user_id,
        f"✅ پرداختت تایید شد؛ اشتراک «{order['plan_name']}» ({days} روز) برایت ثبت شد.\n"
        "برای فعال‌شدن، اکانتت را وصل کن:",
        buttons=[[Button.inline("🔌 اتصال اکانت و فعال‌سازی", data=b"activate")]]
    )


# ---------------------------------------------------------
# CALLBACKS
# ---------------------------------------------------------

# ---------------------------------------------------------
# پنل دکمه‌ای سلف (در پیوی ربات)
# ---------------------------------------------------------

FEATURES = {
    "factory": "🏭 کارخونه",
    "printshop": "🖨 چاپخانه",
    "battle": "🕹 ریپلای خودکار",
    "words": "🗣 کلمه خودکار"
}

PANEL_OP_FEATURES = {}

for _op in ("go", "off", "mode", "cap", "price", "product", "timer", "hourly",
            "pre", "interval", "minute", "pminute"):
    PANEL_OP_FEATURES[_op] = ("factory",)

for _op in ("ph_test", "ph_toggle", "ph_interval", "ph_target", "ph_stock", "ph_capacity"):
    PANEL_OP_FEATURES[_op] = ("printshop",)


for _op in ("w1", "w2", "w1word", "w1time", "w2word", "w2time",
            "wordadd", "wordtoggle", "wordtext", "wordtime", "worddel",
            "word_add", "word_text", "word_time"):
    PANEL_OP_FEATURES[_op] = ("words",)

for _op in ("bdelay", "bword", "btarget", "bx"):
    PANEL_OP_FEATURES[_op] = ("battle",)

for _op in ("energy", "edelay", "etext"):
    PANEL_OP_FEATURES[_op] = ("factory", "battle")

MODE_ORDER = ["both", "price", "warehouse"]

MODE_SHORT = {
    "both": "انبار + قیمت",
    "price": "فقط قیمت",
    "warehouse": "فقط انبار"
}

PANEL_PROMPTS = {
    "price": "💰 حداقل قیمت را بفرست (فقط عدد).",
    "cap": "🏭 حداقل موجودی انبار را بفرست (فقط عدد).",
    "interval": "⏱ فاصله‌ی بررسی را به دقیقه بفرست (فقط عدد).",
    "minute": "🕐 دقیقه‌ی بررسی در هر ساعت را بفرست (۰ تا ۵۹).",
    "product": "📦 اسم محصول را بفرست.",
    "edelay": "⏳ تاخیر قابلیت انرژی را به دقیقه بفرست.",
    "etext": "✏️ متنی که بعد از «انرژی کافی نداری» ارسال شود را بفرست.",
    "bdelay": "🕹 زمان ریپلای را به دقیقه بفرست.\nمثال: 2 5 ← بین ۲ تا ۵ دقیقه | 2 ← دقیقاً ۲ دقیقه",
    "bword": "💬 کلمه‌ی عملیات (Auto Battle) را بفرست.",
    "pminute": "🕘 دقیقه‌ی بررسی قبل از ساعت را بفرست (۰ تا ۵۹). مثلاً 59 یعنی ۵:۵۹ و ۶:۵۹ و ...",
    "ph_interval": "⏱ فاصله بررسی چاپخانه را به دقیقه بفرست (حداقل ۱ دقیقه).",
    "ph_target": "💰 نرخ هدف دلال را به‌صورت عدد بفرست.",
    "ph_stock": "📦 حداقل موجودی لازم را به‌صورت عدد بفرست.",
    "ph_capacity": "🏚 سقف ظرفیت انبار مواد را به‌صورت عدد بفرست.",
    "btarget": "⚔️ یوزرنیم (مثل @name) یا آیدی عددی شخص هدف را بفرست.\nسلف آخرین پیام او در همین گروه را ریپلای می‌کند.",
    "w1word": "✏️ کلمه‌ی ۱ را بفرست؛ همین متن داخل گروه نوشته می‌شود.",
    "w2word": "✏️ کلمه‌ی ۲ را بفرست؛ همین متن داخل گروه نوشته می‌شود.",
    "w1time": "⏱ زمان کلمه‌ی ۱ را به دقیقه بفرست.\nمثال: 5 10 ← هر بار بین ۵ تا ۱۰ دقیقه | 5 ← دقیقاً ۵ دقیقه",
    "w2time": "⏱ زمان کلمه‌ی ۲ را به دقیقه بفرست.\nمثال: 5 10 ← هر بار بین ۵ تا ۱۰ دقیقه | 5 ← دقیقاً ۵ دقیقه",
    "wordadd": "✏️ متن کلمه جدید را بفرست؛ بعداً می‌توانی زمان و وضعیتش را جداگانه تنظیم کنی.",
}


def accounts_of(user_id):

    return [
        account_id
        for account_id, meta in accounts_meta.items()
        if meta.get("bot_user", OWNER_ID) == user_id
    ]


def owned_account(user_id, account_id):

    meta = accounts_meta.get(account_id)

    if meta is None or meta.get("bot_user", OWNER_ID) != user_id:
        return None

    return accounts.get(account_id)


def group_title(account, chat_key):

    config = account.settings.get(chat_key, {})

    return config.get("title") or f"گروه {chat_key}"


def groups_panel(account_id):

    account = accounts.get(account_id)
    meta = accounts_meta.get(account_id, {})

    lines = [
        f"⚙️ پنل سلف — {meta.get('name', account_id)}",
        "━━━━━━━━━━━━━━━━━━"
    ]

    rows = []

    if account is not None:

        for chat_key, config in account.settings.items():

            if isinstance(config, dict):

                rows.append([
                    Button.inline(
                        f"{'🟢' if config.get('group_enabled', True) else '🔴'} {'▶️' if config.get('running') else '👥'} {group_title(account, chat_key)}",
                        data=f"spg:{account_id}:{chat_key}".encode()
                    )
                ])

    if rows:

        lines.append("یک گروه را انتخاب کن:")
        lines.append("\nبرای افزودن گروه جدید، داخل همان گروه (با همین اکانت) بنویس /panel")

    else:

        lines.append(
            "هنوز گروهی ثبت نشده است.\n"
            "داخل گروه بازی (با همین اکانت) بنویس /panel تا گروه اینجا اضافه شود."
        )

    rows.append(back_button())

    return "\n".join(lines), rows


def group_panel(account_id, chat_key):

    account = accounts.get(account_id)

    if account is None or chat_key not in account.settings:
        return groups_panel(account_id)

    config = account.settings[chat_key]
    chat_id = int(chat_key)

    battle = account.battle_settings.get(chat_key, {})
    low = int(battle.get("delay_min", 360))
    high = int(battle.get("delay_max", 600))

    delay_text = (
        f"{low / 60:g} دقیقه"
        if high <= low
        else f"{low / 60:g} تا {high / 60:g} دقیقه"
    )

    task = account.tasks.get(chat_id)
    running = task is not None and not task.done()

    mode = config.get("check_mode", "both")

    factory_on = account.feature("factory")
    battle_on = account.feature("battle")
    words_on = account.feature("words")
    printshop_on = account.feature("printshop")
    group_enabled = config.get("group_enabled", True)
    word_items = get_word_items(config)

    lock = "🔒 غیرفعال (توسط مالک)"

    lines = [
        f"⚙️ {group_title(account, chat_key)}",
        "━━━━━━━━━━━━━━━━━━",
        f"وضعیت سلف: {status_text(account_id)}",
        f"وضعیت این گروه: {'🟢 روشن' if group_enabled else '🔴 خاموش'}",
        ""
    ]

    if factory_on:

        lines += [
            f"🏭 کارخونه: {'▶️ در حال اجرا' if running else '⏹ متوقف'}",
            f"🎯 حالت بررسی: {MODE_SHORT.get(mode)}",
            f"🏭 حداقل انبار: {config.get('warehouse_capacity')}",
            f"💰 حداقل قیمت: {int(config.get('min_price', 0)):,}",
            f"📦 محصول: {config.get('product')}",
            f"⏰ زمان‌بندی: {schedule_text(config)}"
        ]

    else:

        lines.append(f"🏭 کارخونه: {lock}")

    if printshop_on:
        lines.append(f"🖨 چاپخانه: {'🟢 فعال' if config.get('printshop_enabled', False) else '⚪ غیرفعال'}")
    else:
        lines.append(f"🖨 چاپخانه: {lock}")

    if factory_on or battle_on:

        lines.append(
            f"⚡ انرژی: {'روشن' if config.get('energy') else 'خاموش'} "
            f"({config.get('energy_delay')} دقیقه ← «{config.get('energy_text')}»)"
        )

    if words_on:

        if word_items:
            lines.append(f"🗣 کلمه‌های خودکار ({len(word_items)} مورد):")
            for index, item in enumerate(word_items, 1):
                lines.append(f"{index}. {word_line(item)}")
        else:
            lines.append("🗣 هنوز کلمه خودکاری اضافه نشده است.")

    else:

        lines.append(f"🗣 کلمه خودکار: {lock}")

    targets = list(battle.get("targets", []))
    info = battle.get("info", {})

    def target_name(target):
        return info.get(str(target), {}).get("name") or str(target)

    if battle_on:

        lines.append(f"🕹 ریپلای: {delay_text} | کلمه: {battle.get('word') or '—'}")

        if targets:

            alive = []

            for target in targets:

                target_task = account.battle_tasks.get((chat_id, target))
                state = "▶️" if target_task is not None and not target_task.done() else "⏸"
                alive.append(f"{state} {target_name(target)}")

            lines.append("⚔️ اهداف حمله: " + "، ".join(alive))

        else:

            lines.append("⚔️ اهداف حمله: —")

    else:

        lines.append(f"🕹 ریپلای خودکار: {lock}")

    def key(label, op, extra=""):

        data = f"spo:{op}:{account_id}:{chat_key}"

        if extra:
            data += f":{extra}"

        return Button.inline(label, data=data.encode())

    def dot(flag):
        return "🟢" if flag else "⚪"

    rows = [
        [key("🔴 خاموش‌کردن سلف در این گروه" if group_enabled else "🟢 روشن‌کردن سلف در این گروه", "grouptoggle"),
         key("🗑 حذف سلف از این گروه", "groupleave")]
    ]

    if printshop_on:
        ph_running = bool(config.get("printshop_enabled", False))
        ph_task = account.printshop_tasks.get(chat_id)
        ph_active = ph_task is not None and not ph_task.done()
        last_check = int(config.get("printshop_last_check", 0) or 0)
        next_check = int(config.get("printshop_next_check", 0) or 0)
        last_text = datetime.fromtimestamp(last_check).strftime("%Y-%m-%d %H:%M:%S") if last_check else "—"
        next_text = datetime.fromtimestamp(next_check).strftime("%Y-%m-%d %H:%M:%S") if next_check else "—"
        lines += [
            "",
            "━━━━━━━━━━━━━━━━━━",
            "🖨 تنظیمات بخش چاپخانه",
            f"⚙️ وضعیت: {'🟢 روشن و در حال اجرا' if ph_running and ph_active else ('🟡 روشن؛ منتظر نوبت' if ph_running else '🔴 خاموش')}",
            f"⏱ فاصله بررسی خودکار: {int(config.get('printshop_interval_min', 60))} دقیقه",
            f"💰 شرط فروش — حداقل نرخ دلال: {int(config.get('printshop_target_rate', 0)):,}",
            f"📦 شرط فروش — حداقل موجودی: {int(config.get('printshop_min_stock', 1)):,} بسته",
            f"🏚 ظرفیت انبار مواد: {int(config.get('printshop_capacity', 0)):,} بسته",
            f"🕘 آخرین بررسی چاپخانه: {last_text}",
            f"⏭ زمان بررسی بعدی: {next_text}",
            f"📋 آخرین گزارش چاپخانه: {config.get('printshop_last_status', 'هنوز بررسی نشده')}"
        ]
        rows += [
            [key("🔴 خاموش‌کردن چاپخانه" if ph_running else "🟢 روشن‌کردن چاپخانه", "ph_toggle")],
            [key("⏱ فاصله بررسی", "ph_interval"), key("💰 نرخ هدف", "ph_target")],
            [key("📦 حداقل موجودی", "ph_stock"), key("🏚 سقف انبار", "ph_capacity")],
            [key("🧪 تست چاپخانه — اجرای فوری", "ph_test")]
        ]
    if factory_on:

        rows += [
            [key("▶️ شروع", "go"), key("⏹ توقف", "off")],
            [key(f"🎯 حالت: {MODE_SHORT.get(mode)}", "mode")],
            [
                key(f"🏭 حداقل انبار: {config.get('warehouse_capacity')}", "cap"),
                key(f"💰 حداقل قیمت: {int(config.get('min_price', 0)):,}", "price")
            ],
            [key(f"📦 محصول: {config.get('product')}", "product")],
            [
                key(f"⏱ تایمر {dot(config.get('timer_on', True))}", "timer"),
                key(f"فاصله: {config.get('interval', 1800) // 60} دقیقه", "interval")
            ],
            [
                key(f"🕐 راس ساعت {dot(config.get('hourly'))}", "hourly"),
                key(f"دقیقه: {int(config.get('hourly_minute', 0)):02d}", "minute")
            ],
            [
                key(f"🕘 قبل ساعت، فقط قیمت {dot(config.get('pre_on'))}", "pre"),
                key(f"دقیقه: {int(config.get('pre_minute', 59)):02d}", "pminute")
            ]
        ]

    if factory_on or battle_on:

        rows.append([
            key(f"⚡ انرژی: {'روشن' if config.get('energy') else 'خاموش'}", "energy"),
            key("⏳ تاخیر", "edelay"),
            key("✏️ متن", "etext")
        ])

    if words_on:

        rows.append([key("➕ افزودن کلمه جدید", "wordadd")])
        for index, item in enumerate(word_items, 1):
            word_id = str(item.get("id"))
            rows.append([
                key(f"{dot(bool(item.get('on')))} کلمه {index}", "wordtoggle", word_id),
                key("✏️ متن", "wordtext", word_id),
                key("⏱ زمان", "wordtime", word_id)
            ])
            rows.append([key(f"🗑 حذف کلمه {index}", "worddel", word_id)])

    if battle_on:

        rows.append([key("🕹 زمان ریپلای", "bdelay"), key("💬 کلمه عملیات", "bword")])
        rows.append([key("⚔️ افزودن هدف (یوزرنیم/آیدی)", "btarget")])

        for target in targets[:6]:
            rows.append([key(f"⏹ توقف: {target_name(target)}", "bx", extra=str(target))])

    text = "\n".join(lines)

    rows.append([
        key("🔄 به‌روزرسانی", "refresh"),
        Button.inline("⬅️ بازگشت", data=f"spa:{account_id}".encode())
    ])

    return text, rows


async def resolve_battle_target(account, chat_id, value):

    """یوزرنیم یا آیدی عددی را به (آیدی، نام، یوزرنیم) تبدیل می‌کند."""

    value = (value or "").strip()
    digits = normalize_digits(value).strip()

    entity = None

    try:

        if re.fullmatch(r"\d+", digits):

            user_id = int(digits)

            try:

                entity = await account.client.get_entity(user_id)

            except Exception:

                async for participant in account.client.iter_participants(chat_id, limit=5000):

                    if participant.id == user_id:
                        entity = participant
                        break

        else:

            username = value.replace("https://t.me/", "").replace("t.me/", "").lstrip("@").strip("/")

            if not username:
                return None

            entity = await account.client.get_entity(username)

    except Exception as error:

        print("[RESOLVE TARGET ERROR]", repr(error))
        return None

    if entity is None or not hasattr(entity, "id"):
        return None

    name = " ".join(
        part
        for part in (getattr(entity, "first_name", None), getattr(entity, "last_name", None))
        if part
    ) or getattr(entity, "username", None) or str(entity.id)

    return entity.id, name, getattr(entity, "username", None)


def apply_word_panel_input(account, chat_key, field, text, word_id=None):

    config = account.settings[str(chat_key)]
    items = get_word_items(config)
    value = (text or "").strip()
    if field == "word_add":
        if not value:
            return False, "❌ متن کلمه خالی است."
        word_id = secrets.token_hex(3)
        items.append({"id": word_id, "word": value, "min": 300, "max": 600, "on": False})
        save_settings()
        return True, f"✅ کلمه جدید اضافه شد (شناسه {word_id}). زمان پیش‌فرض: ۵ تا ۱۰ دقیقه؛ در صورت نیاز تغییرش بده."
    item = find_word_item(config, word_id)
    if item is None:
        return False, "❌ این کلمه دیگر وجود ندارد."
    if field == "word_text":
        if not value:
            return False, "❌ متن کلمه خالی است."
        item["word"] = value
    elif field == "word_time":
        raw = normalize_digits(value)
        numbers = re.findall(r"\d+(?:[.,٫]\d+)?", raw)
        if not numbers:
            return False, "❌ یک یا دو عدد دقیقه بفرست؛ مثال: 5 10"
        values = [float(x.replace(",", ".").replace("٫", ".")) for x in numbers[:2]]
        low, high = sorted(values[:2]) if len(values) > 1 else (values[0], values[0])
        if low <= 0:
            return False, "❌ زمان باید بیشتر از صفر باشد."
        item["min"] = max(10, int(low * 60))
        item["max"] = max(item["min"], int(high * 60))
    else:
        return False, "❌ گزینه نامعتبر است."
    save_settings()
    return True, "✅ تنظیمات کلمه ذخیره شد."


def apply_panel_input(account, chat_key, field, text):

    """مقدار تایپ‌شده در پنل را اعمال می‌کند. خروجی: (موفق؟، پیام)"""

    chat_id = int(chat_key)
    raw = normalize_digits(text or "").strip()

    token = CUR.set(account)

    try:

        config = get_settings(chat_id)

        if field in ("price", "cap"):

            try:
                value = clean_number(raw)
            except ValueError:
                return False, "❌ فقط یک عدد بفرست."

            if field == "cap" and value <= 0:
                return False, "❌ عدد باید بزرگ‌تر از صفر باشد."

            config["min_price" if field == "price" else "warehouse_capacity"] = value

        elif field in ("ph_interval", "ph_target", "ph_stock", "ph_capacity"):

            try:
                value = clean_number(raw)
            except ValueError:
                return False, "❌ فقط یک عدد معتبر بفرست."

            if field == "ph_interval":
                if value < 1:
                    return False, "❌ فاصله بررسی حداقل ۱ دقیقه است."
                config["printshop_interval_min"] = value
                config["printshop_next_check"] = int(time.time()) + value * 60
                get_printshop_event(chat_id).set()
            elif field == "ph_target":
                if value <= 0:
                    return False, "❌ نرخ هدف باید بیشتر از صفر باشد."
                config["printshop_target_rate"] = value
            elif field == "ph_stock":
                if value < 0:
                    return False, "❌ حداقل موجودی نمی‌تواند منفی باشد."
                config["printshop_min_stock"] = value
            else:
                if value < 0:
                    return False, "❌ ظرفیت نمی‌تواند منفی باشد."
                config["printshop_capacity"] = value

        elif field in ("interval", "minute", "pminute", "edelay"):

            numbers = re.findall(r"\d+", raw)

            if not numbers:
                return False, "❌ فقط یک عدد بفرست."

            value = int(numbers[0])

            if field == "interval":

                if value <= 0:
                    return False, "❌ عدد باید بزرگ‌تر از صفر باشد."

                config["interval"] = value * 60
                get_interval_event(chat_id).set()

            elif field in ("minute", "pminute"):

                if value > 59:
                    return False, "❌ عدد باید بین ۰ تا ۵۹ باشد."

                config["hourly_minute" if field == "minute" else "pre_minute"] = value
                get_interval_event(chat_id).set()

            else:

                config["energy_delay"] = value

        elif field in ("product", "etext", "bword"):

            value = (text or "").strip()

            if not value:
                return False, "❌ متن خالی است."

            if field == "product":
                config["product"] = value
            elif field == "etext":
                config["energy_text"] = value
            else:
                set_battle_word(chat_id, value)
                return True, "✅ ذخیره شد."

        elif field == "bdelay":

            numbers = re.findall(r"\d+(?:[.,٫]\d+)?", raw)

            if not numbers:
                return False, "❌ یک یا دو عدد بفرست؛ مثلاً: 2 5"

            values = [
                float(item.replace(",", ".").replace("٫", "."))
                for item in numbers[:2]
            ]

            low = int(min(values) * 60)
            high = int(max(values) * 60)

            if low < 10:
                return False, "❌ حداقل زمان ریپلای ۱۰ ثانیه است."

            set_battle_delay(chat_id, low, high)

            return True, "✅ ذخیره شد."

        elif field in ("w1word", "w2word"):

            value = (text or "").strip()

            if not value:
                return False, "❌ متن خالی است."

            config[f"w{field[1]}_word"] = value

        elif field in ("w1time", "w2time"):

            numbers = re.findall(r"\d+(?:[.,٫]\d+)?", raw)

            if not numbers:
                return False, "❌ یک یا دو عدد بفرست؛ مثلاً: 5 10"

            values = [
                float(item.replace(",", ".").replace("٫", "."))
                for item in numbers[:2]
            ]

            low = int(min(values) * 60)
            high = int(max(values) * 60)

            if low < 10:
                return False, "❌ حداقل زمان ۱۰ ثانیه است."

            config[f"w{field[1]}_min"] = low
            config[f"w{field[1]}_max"] = high

        else:

            return False, "❌ گزینه نامعتبر."

        save_settings()

        return True, "✅ ذخیره شد."

    finally:

        CUR.reset(token)


def shop_admin_panel():

    data = shop()

    text = (
        "🏪 مدیریت فروشگاه\n"
        "━━━━━━━━━━━━━━━━━━\n"
        f"وضعیت: {'🟢 باز' if data['enabled'] else '🔴 بسته'}\n"
        f"شماره کارت: {format_card(data['card']) or '—'}"
        + (f" ({data['holder']})" if data.get("holder") else "")
        + f"\nتعداد اشتراک‌ها: {len(data['plans'])}\n"
        f"رسید در انتظار تایید: {shop_pending_count()}"
    )

    rows = [
        [Button.inline(
            "🔴 بستن فروشگاه" if data["enabled"] else "🟢 باز کردن فروشگاه",
            data=b"shoptog"
        )],
        [Button.inline("💳 شماره کارت", data=b"shopcard")],
        [Button.inline(f"📦 اشتراک‌ها ({len(data['plans'])})", data=b"plans")],
        [Button.inline(f"🧾 رسیدها و سفارش‌ها ({shop_pending_count()})", data=b"orders")],
        back_button()
    ]

    return text, rows


def plans_panel():

    data = shop()

    lines = ["📦 اشتراک‌ها", "━━━━━━━━━━━━━━━━━━"]

    if not data["plans"]:
        lines.append("هنوز اشتراکی نساخته‌ای.")

    rows = []

    for plan_id, plan in data["plans"].items():

        rows.append([
            Button.inline(
                f"{plan['name']} • {plan['days']} روز • {money(plan['price'])}",
                data=f"pl:{plan_id}".encode()
            )
        ])

    rows.append([Button.inline("➕ افزودن اشتراک", data=b"pladd")])
    rows.append(back_button(b"shop"))

    return "\n".join(lines), rows


def plan_panel(plan_id):

    plan = shop()["plans"].get(plan_id)

    if plan is None:
        return plans_panel()

    text = (
        f"📦 {plan['name']}\n"
        "━━━━━━━━━━━━━━━━━━\n"
        f"⏳ مدت: {plan['days']} روز\n"
        f"💰 قیمت: {money(plan['price'])}\n\n"
        f"📝 توضیحات:\n{plan.get('desc') or '—'}"
    )

    def key(label, field):
        return Button.inline(label, data=f"ple:{field}:{plan_id}".encode())

    rows = [
        [key("✏️ اسم", "name"), key("⏳ مدت", "days")],
        [key("💰 قیمت", "price"), key("📝 توضیحات", "desc")],
        [Button.inline("🗑 حذف اشتراک", data=f"pldel:{plan_id}".encode())],
        back_button(b"plans")
    ]

    return text, rows


def orders_panel():

    orders = shop()["orders"]

    waiting = [
        (order_id, order)
        for order_id, order in orders.items()
        if order.get("status") == "receipt"
    ]

    lines = ["🧾 رسیدها و سفارش‌ها", "━━━━━━━━━━━━━━━━━━"]

    if not waiting:
        lines.append("رسیدی در انتظار تایید نیست.")

    rows = []

    for order_id, order in waiting:

        rows.append([
            Button.inline(
                f"#{order_id} • {user_label(order['uid'])} • {order['plan_name']}",
                data=f"so:{order_id}".encode()
            )
        ])

    recent = list(orders.items())[-5:]

    if recent:

        lines.append("\nآخرین سفارش‌ها:")

        labels = {
            "awaiting_receipt": "⏳ منتظر رسید",
            "receipt": "🧾 رسید رسیده",
            "approved": "✅ تایید شد",
            "rejected": "❌ رد شد",
            "canceled": "🚫 لغو شد"
        }

        for order_id, order in reversed(recent):
            lines.append(
                f"#{order_id} • {user_label(order['uid'])} • {order['plan_name']} • "
                f"{labels.get(order.get('status'), order.get('status'))}"
            )

    rows.append(back_button(b"shop"))

    return "\n".join(lines), rows


def order_panel(order_id):

    order = shop()["orders"].get(order_id)

    if order is None:
        return orders_panel()

    text = (
        f"🧾 سفارش #{order_id}\n"
        "━━━━━━━━━━━━━━━━━━\n"
        f"کاربر: {user_label(order['uid'])}\n"
        f"آیدی عددی: {order['uid']}\n"
        f"اشتراک: {order['plan_name']} ({order['days']} روز)\n"
        f"مبلغ: {money(order['price'])}\n"
        f"وضعیت: {order.get('status')}"
    )

    rows = []

    if order.get("status") in ("receipt", "awaiting_receipt"):

        rows.append([
            Button.inline("✅ تایید و فعال‌سازی", data=f"so_ok:{order_id}".encode()),
            Button.inline("❌ رد", data=f"so_no:{order_id}".encode())
        ])

    rows.append(back_button(b"orders"))

    return text, rows


BACKGROUND_TASKS = set()

# هر چند ساعت یک‌بار پشتیبان خودکار برای مالک فرستاده شود (۰ = خاموش)
AUTO_BACKUP_HOURS = 24


async def run_broadcast(sender_id, message, recipients):

    sent = 0
    failed = 0

    for recipient in recipients:

        try:

            await bot.send_message(recipient, message)
            sent += 1

        except FloodWaitError as error:

            await asyncio.sleep(error.seconds + 1)

            try:
                await bot.send_message(recipient, message)
                sent += 1
            except Exception:
                failed += 1

        except Exception:

            failed += 1

        await asyncio.sleep(0.06)

    await notify(
        sender_id,
        "📢 ارسال همگانی تمام شد.\n"
        f"✅ موفق: {sent}\n"
        f"❌ ناموفق: {failed} (مثلاً کاربرانی که ربات را مسدود کرده‌اند)"
    )


def make_backup_zip():

    # Flush every in-memory setting before archiving. All of these sections live
    # in bot_state.json, but naming them in the manifest makes the backup scope
    # explicit and allows future versions to validate migrations.
    if PROXYHUNTER is not None:
        PROXYHUNTER.checkpoint()
        PROXYHUNTER.cfg()
    if PROXYFINDER is not None:
        PROXYFINDER.cfg()
    if V2RAYFINDER is not None:
        V2RAYFINDER.cfg()
    save_bot_state()
    save_accounts_meta()

    path = Path(tempfile.gettempdir()) / f"backup_{time.strftime('%Y%m%d_%H%M%S')}.zip"
    manifest = {
        "format": "mafia-empire-backup",
        "version": 2,
        "created_at": int(time.time()),
        "includes": [
            "bot_state.json (including piu_piu, servicewatch, proxy_finder, v2ray_finder)",
            "servicewatch.sqlite3 and SQLite sidecar data after checkpoint",
            "accounts.json and encrypted account sessions",
            "managed group/channel registry and publishing destinations",
            "support media and other files stored under DATA_DIR",
        ],
    }

    with zipfile.ZipFile(path, "w", zipfile.ZIP_DEFLATED) as archive:

        # Explicit manifest first; then archive the complete persistent data
        # directory so newly-added modules are included automatically.
        archive.writestr("backup_manifest.json", json.dumps(manifest, ensure_ascii=False, indent=2))
        for item in DATA_DIR.rglob("*"):
            if (
                item.is_file()
                and not item.name.startswith("login_bot")
                and item.suffix != ".tmp"
                and item.resolve() != path.resolve()
            ):
                archive.write(item, item.relative_to(DATA_DIR).as_posix())

    return path


async def send_backup(user_id, automatic=False):

    path = make_backup_zip()

    try:

        await bot.send_file(
            user_id,
            str(path),
            caption=(
                ("🕒 پشتیبان خودکار" if automatic else "📦 پشتیبان")
                + "\nشامل تنظیمات پیو پیو، ServiceWatch، پروکسی‌یاب، کانفیگ‌یاب، "
                "گروه‌ها و کانال‌های انتخاب‌شده برای انتشار، اکانت‌ها، Sessionهای رمزنگاری‌شده، "
                "تاریخچه و فایل‌های ذخیره‌شده است. SESSION_KEY را جدا و امن نگه دار.\n"
                "برای بازیابی: پنل مالک ← ♻️ بازیابی"
            )
        )

    finally:

        try:
            path.unlink()
        except Exception:
            pass


def restore_backup_zip(path):

    if not zipfile.is_zipfile(path):
        return False, "این فایل zip معتبر نیست."

    root = DATA_DIR.resolve()

    with zipfile.ZipFile(path) as archive:

        names = [name for name in archive.namelist() if not name.endswith("/")]

        if "accounts.json" not in names and "bot_state.json" not in names:
            return False, "این فایل، پشتیبان این ربات به نظر نمی‌رسد."

        for name in names:

            target = (DATA_DIR / name).resolve()

            if root not in target.parents:
                return False, "مسیر نامعتبر در فایل."

        for name in names:

            if Path(name).name.startswith("login_bot"):
                continue

            target = DATA_DIR / name
            target.parent.mkdir(parents=True, exist_ok=True)

            with archive.open(name) as source, open(target, "wb") as output:
                shutil.copyfileobj(source, output)

    return True, "OK"


async def reload_from_disk():

    for account in list(accounts.values()):

        account.stop_tasks()

        try:
            await account.client.disconnect()
        except Exception:
            pass

    accounts.clear()

    load_bot_state()
    load_accounts_meta()

    broken = []

    for account_id in list(accounts_meta):

        try:

            account = await start_account(account_id)

            if not account.authorized:
                broken.append(accounts_meta[account_id].get("name", account_id))

        except Exception as error:

            print("[RELOAD ERROR]", account_id, repr(error))
            broken.append(accounts_meta[account_id].get("name", account_id))

    return broken


async def auto_backup_loop():

    if AUTO_BACKUP_HOURS <= 0:
        return

    while True:

        await asyncio.sleep(AUTO_BACKUP_HOURS * 3600)

        try:
            await send_backup(OWNER_ID, automatic=True)
        except Exception as error:
            print("[AUTO BACKUP ERROR]", repr(error))


def keypad_text(flow, header=None):

    length = flow.get("code_len") or 5
    digits = flow.get("digits", "")

    slots = max(length, len(digits))

    mask = " ".join(
        ["●"] * len(digits) + ["○"] * (slots - len(digits))
    )

    return (
        f"{header or '🔢 کد ورود'}\n\n"
        "کد را با دکمه‌های زیر وارد کن:\n\n"
        f"🔢  {mask}\n\n"
        "برای لغو: /cancel"
    )


def keypad_buttons():

    def key(label, data):
        return Button.inline(label, data=data.encode())

    return [
        [key("1", "kp:1"), key("2", "kp:2"), key("3", "kp:3")],
        [key("4", "kp:4"), key("5", "kp:5"), key("6", "kp:6")],
        [key("7", "kp:7"), key("8", "kp:8"), key("9", "kp:9")],
        [key("⌫", "kp:del"), key("0", "kp:0"), key("✅", "kp:ok")],
        [key("❌ انصراف", "kp:cancel")]
    ]


async def attempt_code(event, user_id, code):

    flow = flows.get(user_id)

    if not flow or flow.get("step") != "code":
        return

    temporary = flow["client"]
    flow["digits"] = ""

    try:

        await temporary.sign_in(
            phone=flow["phone"],
            code=code,
            phone_code_hash=flow["hash"]
        )

    except SessionPasswordNeededError:

        flow["step"] = "password"

        await event.respond("🔐 رمز تأیید دومرحله‌ای را بفرست.")
        return

    except PhoneCodeInvalidError:

        await event.respond(
            keypad_text(flow, "❌ کد اشتباه بود. دوباره وارد کن."),
            buttons=keypad_buttons()
        )
        return

    except PhoneCodeExpiredError:

        await clear_flow(user_id)
        await event.respond("⌛ کد منقضی شد. دوباره از /start شروع کن.")
        return

    except Exception as error:

        await event.respond(f"❌ خطا: {error}")
        return

    await finish_login(event, user_id)


async def dispatch_callback(event, user_id, action, argument):

    """اگر رشته‌ای برگرداند، به‌صورت هشدار به کاربر نشان داده می‌شود."""

    if action.startswith("pp_"):
        if not piu_owner_allowed(user_id):
            return "⛔ این بخش فقط برای مالک اصلی ربات است."
        cfg = piu_config()
        if action == "pp_menu":
            text, rows = piu_panel()
            await show(event, text, rows)
            return None
        if action == "pp_groups":
            choices, error = await piu_group_choices()
            if error:
                return error
            if not choices:
                return "هیچ گروه قابل‌دسترسی برای سلف مالک پیدا نشد."
            rows = [[Button.inline(title, data=f"pp_group:{peer_id}".encode())] for peer_id, title in choices]
            rows.append([Button.inline("⬅️ بازگشت", data=b"pp_menu")])
            await show(event, "🎯 گروه بازی را انتخاب کن:\n━━━━━━━━━━━━━━━━━━\nفقط گروه‌هایی نمایش داده می‌شوند که سلف مالک به آن‌ها دسترسی دارد.", rows)
            return None
        if action == "pp_group":
            try:
                peer_id = int(argument)
            except (TypeError, ValueError):
                return "شناسه گروه نامعتبر است."
            choices, error = await piu_group_choices()
            selected = next(((pid, title) for pid, title in choices if pid == peer_id), None)
            if not selected:
                return error or "گروه در فهرست سلف مالک پیدا نشد."
            cfg["chat_id"], cfg["chat_title"] = selected
            save_bot_state()
            text, rows = piu_panel()
            await show(event, "✅ گروه بازی ذخیره شد.\n\n" + text, rows)
            return None
        if action == "pp_toggle":
            if not cfg.get("chat_id"):
                return "ابتدا گروه بازی را انتخاب کن."
            cfg["enabled"] = not bool(cfg.get("enabled"))
            cfg["last_error"] = ""
            save_bot_state()
            if cfg["enabled"]:
                piu_start_tasks()  # Each loop performs its first run immediately.
            else:
                piu_stop_tasks()
            text, rows = piu_panel()
            await show(event, text, rows)
            return None
        if action == "pp_intervals":
            values = (1, 5, 10, 15, 30, 60, 120, 180, 360, 720, 1440)
            rows = [[Button.inline(f"{v} دقیقه", data=f"pp_interval:{v}".encode()) for v in values[i:i+3]] for i in range(0, len(values), 3)]
            rows.append([Button.inline("✍️ مقدار دلخواه", data=b"pp_interval_custom")])
            rows.append([Button.inline("⬅️ بازگشت", data=b"pp_menu")])
            await show(event, "⏱ فاصله اجرای خزانه را برحسب دقیقه انتخاب کن (۱ تا ۱۴۴۰ دقیقه):", rows)
            return None
        if action == "pp_interval":
            try:
                minutes = int(argument)
            except (TypeError, ValueError):
                return "عدد فاصله معتبر نیست."
            if not 1 <= minutes <= 1440:
                return "فاصله باید بین ۱ تا ۱۴۴۰ دقیقه باشد."
            cfg["treasury_interval_minutes"] = minutes
            save_bot_state()
            text, rows = piu_panel()
            await show(event, text, rows)
            return None
        if action == "pp_interval_custom":
            flows[user_id] = {"step": "piu_interval"}
            await show(event, "✍️ فاصله خزانه را برحسب دقیقه بفرست (عدد ۱ تا ۱۴۴۰).", back_button(b"pp_menu"))
            return None

    if action in ("myproxy_toggle", "auto_proxy_toggle"):
        account_id = str(argument or "")
        meta = accounts_meta.get(account_id)
        if meta is None:
            return "اکانت پیدا نشد."
        is_owner = int(user_id) == int(OWNER_ID) or role_of(user_id) == "owner"
        is_self = int(meta.get("bot_user", -1) or -1) == int(user_id)
        if not (is_owner or is_self):
            return "⛔ فقط مالک یا صاحب همین اکانت می‌تواند این تنظیم را تغییر دهد."
        desired = not bool(meta.get("auto_proxy_enabled", False))
        if desired and (not PROXYFINDER or not PROXYFINDER.cfg().get("auto_connect_enabled", False)):
            return "مالک باید ابتدا اتصال خودکار را از پنل Proxy Finder فعال کند."
        outcome = await configure_account_auto_proxy(account_id, desired)
        save_bot_state()
        if is_owner:
            text, rows = account_panel(account_id, "owner")
        else:
            text, rows = user_status_panel(user_id)
        await show(event, ("✅ " if outcome.get("ok") else "⚠️ ") + outcome.get("message", "") + "\n\n" + text, rows)
        return None

    if action.startswith(("proxy_", "v2ray_")):
        if PROXYHUNTER is None:
            return "ServiceWatch هنوز راه‌اندازی نشده است."
        return await proxy_owner_callback(
            event, user_id, action, argument, PROXYHUNTER, STATE, OWNER_ID,
            flows, clear_flow, show, save_bot_state
        )

    if action.startswith("ch_"):
        return await handle_challenge_callback(event, user_id, action, argument)

    if action.startswith("ev_"):
        result = await handle_community_callback(event, user_id, action, argument)
        return result

    if action == "maxacc":
        if role_of(user_id) != "owner":
            return "⛔ فقط مالک می‌تواند ظرفیت اتصال سلف‌ها را تغییر دهد."
        current = get_max_accounts()
        rows = [
            [Button.inline("➖ ۱", data=f"maxacc_set:{max(1, current-1)}".encode()), Button.inline("➕ ۱", data=f"maxacc_set:{min(500, current+1)}".encode())],
            [Button.inline("۱۰", data=b"maxacc_set:10"), Button.inline("۲۰", data=b"maxacc_set:20"), Button.inline("۵۰", data=b"maxacc_set:50")],
            [Button.inline("۱۰۰", data=b"maxacc_set:100"), Button.inline("۲۰۰", data=b"maxacc_set:200"), Button.inline("۵۰۰", data=b"maxacc_set:500")],
            [Button.inline("⬅️ پنل مالک", data=b"menu")],
        ]
        await show(event, f"👥 تنظیم ظرفیت اتصال سلف‌ها\n━━━━━━━━━━━━━━━━━━\nظرفیت فعلی: {current}\nاکانت‌های متصل: {len(accounts_meta)}\n\nحداکثر تعداد اکانت‌های قابل اتصال را انتخاب کن:", rows)
        return None
    if action == "maxacc_set":
        if role_of(user_id) != "owner":
            return "⛔ فقط مالک مجاز است."
        try:
            value = max(1, min(500, int(argument)))
        except (TypeError, ValueError):
            return "عدد ظرفیت معتبر نیست."
        if value < len(accounts_meta):
            return f"ظرفیت نمی‌تواند کمتر از تعداد اکانت‌های متصل فعلی ({len(accounts_meta)}) باشد."
        STATE["max_accounts"] = value
        save_bot_state()
        rows = [[Button.inline("⬅️ بازگشت به تنظیم ظرفیت", data=b"maxacc")], [Button.inline("پنل مالک", data=b"menu")]]
        await show(event, f"✅ ظرفیت اتصال سلف‌ها روی {value} اکانت تنظیم شد.", rows)
        return None

    if action == "supportapp":
        await send_support_webapp_button(user_id)
        return None

    # تغییر حالت تست باید حتی وقتی کاربر در حال تست است قابل دسترسی بماند.
    if action == "testmode":
        if int(user_id) in TEST_MODE_USERS:
            TEST_MODE_USERS.discard(int(user_id))
            await clear_flow(user_id)
            text, rows = menu_for(user_id)
            await show(event, "✅ حالت تست خاموش شد؛ دسترسی‌های قبلی تو برگشت.\n\n" + text, rows)
        else:
            if role_of(user_id) not in ("owner", "admin"):
                return "⛔ این گزینه فقط برای مالک و ادمین است."
            TEST_MODE_USERS.add(int(user_id))
            await clear_flow(user_id)
            text, rows = user_menu(user_id)
            await show(
                event,
                "🧪 حالت تست فعال شد.\n\nاکنون ربات با تو مانند یک کاربر عادی رفتار می‌کند و دکمه‌های مدیریتی پنهان و مسدود هستند.\nبرای بازگشت، «خروج از حالت تست» را بزن.\n\n" + text,
                rows
            )
        return None

    role = role_of(user_id)
    is_owner = role == "owner"
    is_staff = role in ("owner", "admin")

    if action == "ac_user":
        r=latest_access_for(user_id)
        if not r: await show(event,"درخواستی برای رضایت دسترسی ثبت نشده است.",[[Button.inline("بازگشت",data=b"menu")]])
        else:
            rows=[]
            if r.get("status")=="pending": rows.append([Button.inline("رد درخواست",data=f"ac_reject:{r['id']}".encode())])
            if r.get("status")=="accepted": rows.append([Button.inline("لغو رضایت",data=f"ac_revoke_user:{r['id']}".encode())])
            rows.append(back_button(b"menu"))
            await show(event,f"درخواست #{r['id']}\nوضعیت: {r['status']}\nدامنه: مشاهده گروه‌ها و روشن/خاموش‌کردن سلف هر گروه (تنظیمات دیگر در دسترس نیست)",rows)
        return None
    if action == "ac_list":
        if role != "owner": return "این بخش فقط برای مالک است."
        t,rs=access_owner_panel(); await show(event,t,rs); return None
    if action == "ac_others":
        if role != "owner": return "این بخش فقط برای مالک است."
        t,rs=shared_users_panel(); await show(event,t,rs); return None
    if action == "ac_other":
        if role != "owner": return "این بخش فقط برای مالک است."
        try: target=int(argument)
        except ValueError: return "شناسه کاربر نامعتبر است."
        t,rs=shared_user_groups_panel(target); await show(event,t,rs); return None
    if action == "acot":
        if role != "owner": return "این بخش فقط برای مالک است."
        try: target, account_id, chat_key = argument.split(":", 2); target=int(target); chat_id=int(chat_key)
        except (ValueError, TypeError): return "اطلاعات گروه نامعتبر است."
        if not scoped_access_ok(target): return "رضایت معتبر وجود ندارد یا لغو شده است."
        account=owned_account(target, account_id)
        if account is None or chat_key not in account.settings: return "اکانت یا گروه در دسترس نیست."
        config=account.settings[chat_key]
        config["group_enabled"]=not config.get("group_enabled", True)
        token=CUR.set(account)
        try: save_settings()
        finally: CUR.reset(token)
        if config["group_enabled"]:
            await resume_group_tasks(account, chat_id)
        else:
            await pause_group_tasks(account, chat_id)
        t,rs=shared_user_groups_panel(target); await show(event,t,rs); return None
    if action == "ac_new":
        if role != "owner": return "فقط مالک مجاز است."
        await clear_flow(user_id); flows[user_id]={"step":"ac_target"}
        await event.respond("آیدی عددی کاربر را بفرست. لغو: /cancel"); return None
    if action == "ac_view":
        if role != "owner": return "فقط مالک مجاز است."
        t,rs=access_view(argument); await show(event,t,rs); return None
    if action in ("ac_cancel","ac_revoke"):
        if role != "owner": return "فقط مالک مجاز است."
        r=ACCESS_RECORDS.get(argument)
        if not r or int(r.get("owner_id",0))!=OWNER_ID: return "درخواست یافت نشد."
        expected="pending" if action=="ac_cancel" else "accepted"
        if r.get("status")!=expected: return "وضعیت فعلی اجازه این تغییر را نمی‌دهد."
        r["status"]="cancelled" if action=="ac_cancel" else "revoked"; r["updated"]=int(time.time()); save_access_records()
        await notify(int(r["user_id"]),"درخواست رضایت لغو شد." if action=="ac_cancel" else "رضایت دسترسی لغو شد.")
        t,rs=access_view(argument); await show(event,t,rs); return None
    if action in ("ac_reject","ac_revoke_user","ac_accept"):
        r=ACCESS_RECORDS.get(argument)
        if not r or int(r.get("user_id",0))!=int(user_id): return "درخواست متعلق به تو نیست."
        exp="pending" if action in ("ac_reject","ac_accept") else "accepted"
        if r.get("status")!=exp: return "درخواست در وضعیت قابل تغییر نیست."
        r["status"]={"ac_reject":"rejected","ac_accept":"accepted","ac_revoke_user":"revoked"}[action]
        r["updated"]=int(time.time()); save_access_records()
        await notify(OWNER_ID,f"وضعیت درخواست رضایت #{r['id']} توسط کاربر به {r['status']} تغییر کرد.")
        await show(event,"وضعیت ثبت شد.",[[Button.inline("بازگشت",data=b"menu")]]); return None


    # ---------- همه ----------

    if action == "menu":

        await clear_flow(user_id)

        text, rows = menu_for(user_id)
        await show(event, text, rows)
        return None

    # ---------- کاربر عادی ----------

    if action == "trial":

        await start_purpose(event, user_id, {"kind": "trial"})
        return None

    if action == "usecode":

        await clear_flow(user_id)
        flows[user_id] = {"step": "enter_code"}

        await event.respond(
            "🔑 کد ویژه را بفرست.\nبرای لغو: /cancel"
        )
        return None

    if action == "invmenu":

        text, rows = invite_user_panel(user_id)
        await show(event, text, rows)
        return None

    if action == "invshow":

        user = get_user(user_id)
        code = user.get("invite_code")
        if not code or code not in invite_store()[0]:
            return "هنوز کد دعوتی نداری."
        info = invite_store()[0].get(code, {})
        used = int(info.get("uses", 0))
        left = max(0, INVITE_MAX_USES - used)
        await show(
            event,
            f"🎟 کد دعوت تو\\n━━━━━━━━━━━━━━━━━━\\n`{code}`\\n\\nاستفاده‌شده: {used}/{INVITE_MAX_USES}\\nدفعات باقی‌مانده: {left}\\nهر کاربر فقط یک‌بار می‌تواند از سیستم دعوت استفاده کند.",
            [[Button.inline("⬅️ بازگشت", data=b"invmenu")]]
        )
        return None

    if action == "invmake":

        code, wait_seconds = create_user_invite_code(user_id)
        if code is None:
            days = wait_seconds // 86400
            hours = (wait_seconds % 86400) // 3600
            minutes = (wait_seconds % 3600) // 60
            return f"⏳ کد جدید هنوز قابل ساخت نیست؛ {days} روز و {hours} ساعت و {minutes} دقیقه دیگر دوباره تلاش کن."
        text, rows = invite_user_panel(user_id)
        if wait_seconds > 0:
            await show(
                event,
                f"ℹ️ قبلاً در این بازه کد ساخته‌ای؛ کد فعلی تو همچنان قابل استفاده است:\n`{code}`\n\n{text}",
                rows
            )
        else:
            await show(event, f"✅ کد دعوت جدید ساخته شد:\n`{code}`\n\n{text}", rows)
        return None

    if action == "inventer":

        await clear_flow(user_id)
        flows[user_id] = {"step": "invite_code"}
        await event.respond("✍️ کد دعوت را بفرست.\\nبرای لغو: /cancel")
        return None

    if action in ("bug", "suggest"):

        await clear_flow(user_id)
        kind_label = "گزارش باگ" if action == "bug" else "پیشنهاد بروزرسانی"
        flows[user_id] = {"step": "support_new", "kind": action, "kind_label": kind_label}
        await event.respond(
            f"{ '🐞' if action == 'bug' else '💡' } {kind_label}\n"
            "پیام، عکس، ویدیو، فایل، ویس، گیف یا استیکر را بفرست.\n"
            "بعد از ثبت، از همین گفت‌وگو می‌توانی با پشتیبانی ادامه بدهی.\nبرای لغو: /cancel"
        )
        return None

    if action == "buy":

        await handle_buy(event, user_id)
        return None

    if action == "status":

        text, rows = user_status_panel(user_id)
        await show(event, text, rows)
        return None

    if action == "consent":

        flow = flows.get(user_id)

        if not flow or flow.get("step") != "consent":
            return "این مرحله منقضی شده؛ دوباره از /start شروع کن."

        flow["step"] = "phone"

        await event.respond(
            "📱 شماره اکانت را با کد کشور بفرست.\n"
            "مثال: +989121234567\n\nبرای لغو: /cancel"
        )
        return None

    if action == "plan":

        data = shop()
        plan = data["plans"].get(argument)

        if not data["enabled"]:
            return "فروشگاه فعلاً بسته است."

        if plan is None:
            return "این اشتراک دیگر وجود ندارد."

        text = (
            f"📦 {plan['name']}\n"
            "━━━━━━━━━━━━━━━━━━\n"
            f"⏳ مدت: {plan['days']} روز\n"
            f"💰 قیمت: {money(plan['price'])}\n\n"
            f"{plan.get('desc') or '—'}"
        )

        await show(
            event,
            text,
            [
                [
                    Button.inline("✅ تایید خرید", data=f"pbuy:{argument}".encode()),
                    Button.inline("❌ انصراف", data=b"buy")
                ]
            ]
        )
        return None

    if action == "pbuy":

        data = shop()
        plan = data["plans"].get(argument)

        if not data["enabled"]:
            return "فروشگاه فعلاً بسته است."

        if plan is None:
            return "این اشتراک دیگر وجود ندارد."

        if not data.get("card"):
            return "شماره کارت هنوز تنظیم نشده؛ به مالک پیام بده."

        # سفارش باز قبلی همین کاربر لغو می‌شود
        for old in data["orders"].values():

            if old.get("uid") == user_id and old.get("status") == "awaiting_receipt":
                old["status"] = "canceled"

        order_id = new_numeric_id(data["orders"])

        order = {
            "id": order_id,
            "uid": user_id,
            "plan_id": argument,
            "plan_name": plan["name"],
            "days": int(plan["days"]),
            "price": int(plan["price"]),
            "status": "awaiting_receipt",
            "created": int(time.time())
        }

        data["orders"][order_id] = order
        save_bot_state()

        await notify(
            OWNER_ID,
            f"🛍 سفارش جدید #{order_id}\n"
            f"کاربر: {user_label(user_id)}\n"
            f"اشتراک: {plan['name']} ({plan['days']} روز) • {money(plan['price'])}\n"
            "منتظر واریز و ارسال رسید است."
        )

        await clear_flow(user_id)
        flows[user_id] = {"step": "receipt", "order_id": order_id}

        await show(
            event,
            payment_text(order),
            [[Button.inline("❌ لغو سفارش", data=f"pcancel:{order_id}".encode())]]
        )
        return None

    if action == "pcancel":

        order = shop()["orders"].get(argument)

        if order is not None and order.get("uid") == user_id and order.get("status") == "awaiting_receipt":

            order["status"] = "canceled"
            save_bot_state()

        await clear_flow(user_id)

        text, rows = shop_menu(user_id)
        await show(event, text, rows)
        return None

    if action == "porder":

        order = shop()["orders"].get(argument)

        if order is None or order.get("uid") != user_id or order.get("status") != "awaiting_receipt":
            return "این سفارش دیگر در انتظار رسید نیست."

        await clear_flow(user_id)
        flows[user_id] = {"step": "receipt", "order_id": argument}

        await show(
            event,
            payment_text(order),
            [[Button.inline("❌ لغو سفارش", data=f"pcancel:{argument}".encode())]]
        )
        return None

    if action == "activate":

        await start_purpose(event, user_id, {"kind": "buy"})
        return None

    if action == "spm":

        owned = accounts_of(user_id)

        if not owned:
            return "هنوز اکانتی وصل نکرده‌ای."

        if len(owned) == 1:

            text, rows = groups_panel(owned[0])

        else:

            text = "⚙️ پنل سلف\n\nیکی از اکانت‌هایت را انتخاب کن:"

            rows = [
                [Button.inline(
                    f"👤 {accounts_meta[item].get('name', item)}",
                    data=f"spa:{item}".encode()
                )]
                for item in owned
            ] + [back_button()]

        await show(event, text, rows)
        return None

    if action == "spa":

        if owned_account(user_id, argument) is None:
            return "این اکانت مال تو نیست یا وجود ندارد."

        text, rows = groups_panel(argument)
        await show(event, text, rows)
        return None

    if action == "spg":

        account_id, _, chat_key = argument.partition(":")

        if owned_account(user_id, account_id) is None:
            return "این اکانت مال تو نیست یا وجود ندارد."

        text, rows = group_panel(account_id, chat_key)
        await show(event, text, rows)
        return None

    if action == "spremoveok":
        account_id, _, chat_key = argument.partition(":")
        account = owned_account(user_id, account_id)
        if account is None:
            return "این اکانت مال تو نیست یا وجود ندارد."
        if chat_key not in account.settings:
            return "این گروه دیگر ثبت نشده است."
        chat_id = int(chat_key)
        await pause_group_tasks(account, chat_id)
        try:
            await account.client.delete_dialog(chat_id)
        except Exception as error:
            print("[GROUP LEAVE ERROR]", repr(error))
            return "❌ خروج از گروه انجام نشد. مطمئن شو سلف هنوز عضو گروه است و دسترسی تلگرام دارد."
        account.settings.pop(chat_key, None)
        account.battle_settings.pop(chat_key, None)
        token = CUR.set(account)
        try:
            save_settings()
            save_battle_settings()
        finally:
            CUR.reset(token)
        await event.respond("✅ سلف از گروه خارج شد و تنظیمات آن گروه حذف شد.")
        text, rows = groups_panel(account_id)
        await show(event, text, rows)
        return None

    if action == "spo":

        op, _, rest = argument.partition(":")
        account_id, _, chat_key = rest.partition(":")

        chat_key, _, extra = chat_key.partition(":")

        account = owned_account(user_id, account_id)

        if account is None:
            return "این اکانت مال تو نیست یا وجود ندارد."

        needed = PANEL_OP_FEATURES.get(op)

        if needed and not any(account.feature(item) for item in needed):
            return "⛔ این بخش توسط مالک برای اکانت تو غیرفعال شده است."

        if chat_key not in account.settings:
            return "این گروه دیگر وجود ندارد."

        chat_id = int(chat_key)

        if op in ("wordtext", "wordtime"):
            await clear_flow(user_id)
            flows[user_id] = {
                "step": "pset", "account_id": account_id,
                "chat_key": chat_key, "field": "word_text" if op == "wordtext" else "word_time",
                "word_id": extra
            }
            prompt = "✏️ متن جدید این کلمه را بفرست." if op == "wordtext" else "⏱ زمان را به دقیقه بفرست؛ مثال 5 یا 5 10 (برای همین کلمه مستقل است)."
            await event.respond(prompt + "\n\nبرای لغو: /cancel")
            return None

        if op in PANEL_PROMPTS:

            await clear_flow(user_id)

            flows[user_id] = {
                "step": "pset",
                "account_id": account_id,
                "chat_key": chat_key,
                "field": "word_add" if op == "wordadd" else op
            }

            await event.respond(PANEL_PROMPTS[op] + "\n\nبرای لغو: /cancel")
            return None

        token = CUR.set(account)

        try:

            config = get_settings(chat_id)

            if op == "ph_toggle":
                config["printshop_enabled"] = not bool(config.get("printshop_enabled", False))
                save_settings()
                task = account.printshop_tasks.get(chat_id)
                if config["printshop_enabled"] and config.get("group_enabled", True) and account.authorized and account.is_active():
                    if task is None or task.done():
                        account.printshop_tasks[chat_id] = asyncio.create_task(printshop_loop(chat_id))
                elif task is not None and not task.done():
                    task.cancel()
                text, rows = group_panel(account_id, chat_key)
                await show(event, text, rows)
                return None

            if op == "ph_test":
                await event.respond("🧪 تست فوری چاپخانه شروع شد؛ نتیجه در Saved Messages گزارش می‌شود.")
                asyncio.create_task(run_printshop_cycle(chat_id, test=True))
                text, rows = group_panel(account_id, chat_key)
                await show(event, text, rows)
                return None


            elif op == "grouptoggle":
                config["group_enabled"] = not config.get("group_enabled", True)
                save_settings()
                if not config["group_enabled"]:
                    await pause_group_tasks(account, chat_id)
                else:
                    await resume_group_tasks(account, chat_id)

            elif op == "groupleave":
                await show(event, f"🗑 سلف «{group_title(account, chat_key)}» از این گروه خارج شود؟\nتنظیمات همین گروه نیز پاک می‌شود.", [
                    [Button.inline("✅ خروج و حذف گروه", data=f"spremoveok:{account_id}:{chat_key}".encode())],
                    [Button.inline("⬅️ انصراف", data=f"spg:{account_id}:{chat_key}".encode())]
                ])
                return None

            elif op == "wordtoggle":
                item = find_word_item(config, extra)
                if item is None:
                    return "این کلمه دیگر وجود ندارد."
                item["on"] = not item.get("on", False)
                save_settings()
                key_word = (chat_id, str(extra))
                word_task = account.word_tasks.get(key_word)
                if item["on"]:
                    if not item.get("word"):
                        item["on"] = False
                        save_settings()
                        return "اول متن کلمه را تنظیم کن."
                    if config.get("group_enabled", True):
                        start_word_loop(chat_id, str(extra))
                elif word_task is not None and not word_task.done():
                    word_task.cancel()
                    try:
                        await word_task
                    except asyncio.CancelledError:
                        pass

            elif op == "worddel":
                item = find_word_item(config, extra)
                if item is None:
                    return "این کلمه دیگر وجود ندارد."
                item["on"] = False
                config["word_items"] = [x for x in get_word_items(config) if str(x.get("id")) != str(extra)]
                word_task = account.word_tasks.get((chat_id, str(extra)))
                if word_task is not None and not word_task.done():
                    word_task.cancel()
                    try:
                        await word_task
                    except asyncio.CancelledError:
                        pass
                save_settings()

            elif op == "go":

                if not config.get("group_enabled", True):
                    return "ابتدا سلف را در همین گروه روشن کن."

                if not account.authorized or not account.is_active():
                    return "سلف الان خاموش یا منقضی است."

                task = account.tasks.get(chat_id)

                if task is None or task.done():

                    account.tasks[chat_id] = asyncio.create_task(
                        automatic_loop(chat_id)
                    )

                config["running"] = True
                save_settings()

            elif op == "off":

                await stop_factory_task(account, chat_id, report=False)

            elif op == "mode":

                current = config.get("check_mode", "both")
                position = MODE_ORDER.index(current) if current in MODE_ORDER else 0

                config["check_mode"] = MODE_ORDER[(position + 1) % len(MODE_ORDER)]
                save_settings()

            elif op == "hourly":

                config["hourly"] = not config.get("hourly", False)
                save_settings()
                get_interval_event(chat_id).set()

            elif op == "energy":

                config["energy"] = not config.get("energy", False)
                save_settings()

            elif op == "bx":

                if extra.lstrip("-").isdigit():

                    target = int(extra)

                    battle_task = account.battle_tasks.get((chat_id, target))

                    if battle_task is not None and not battle_task.done():
                        battle_task.cancel()

                    remove_battle_target(chat_id, target)

            elif op == "timer":

                config["timer_on"] = not config.get("timer_on", True)
                save_settings()
                get_interval_event(chat_id).set()

            elif op == "pre":

                config["pre_on"] = not config.get("pre_on", False)
                save_settings()
                get_interval_event(chat_id).set()

            elif op in ("w1", "w2"):

                slot = op[1]
                item = find_word_item(config, slot)
                if item is None:
                    return "این کلمه در تنظیمات قدیمی وجود ندارد."
                item["on"] = not item.get("on", False)
                if item["on"] and item.get("word") and config.get("group_enabled", True):
                    start_word_loop(chat_id, slot)
                else:
                    task_word = account.word_tasks.get((chat_id, slot))
                    if task_word is not None and not task_word.done():
                        task_word.cancel()
                save_settings()

        finally:

            CUR.reset(token)

        text, rows = group_panel(account_id, chat_key)
        await show(event, text, rows)
        return None

    if action == "kp":

        flow = flows.get(user_id)

        if not flow or flow.get("step") != "code":
            return "این مرحله منقضی شده؛ دوباره از /start شروع کن."

        digits = flow.get("digits", "")

        if argument == "cancel":

            await clear_flow(user_id)

            text, rows = menu_for(user_id)
            await show(event, text, rows)
            return None

        if argument == "ok":

            if not digits:
                return "اول کد را وارد کن."

            await attempt_code(event, user_id, digits)
            return None

        if argument == "del":

            if not digits:
                return None

            digits = digits[:-1]

        elif argument.isdigit() and len(argument) == 1:

            if len(digits) >= 8:
                return None

            digits += argument

        else:

            return None

        flow["digits"] = digits

        code_len = flow.get("code_len")

        # وقتی تعداد ارقام کد به طول واقعی رسید، خودکار ارسال می‌شود
        if code_len and len(digits) == code_len:

            await attempt_code(event, user_id, digits)
            return None

        await show(event, keypad_text(flow), keypad_buttons())
        return None

    if action == "udel":

        await show(
            event,
            "🗑 اکانتت حذف شود؟\n"
            "سلف خاموش می‌شود، نشست از تلگرام خارج می‌شود و داده‌هایت پاک می‌شود.",
            [
                [Button.inline("✅ بله، حذف کن", data=b"udelok")],
                [Button.inline("⬅️ نه", data=b"status")]
            ]
        )
        return None

    if action == "udelok":

        account_id = find_user_account(user_id)

        if account_id is not None:
            await remove_account(account_id)

        text, rows = user_menu(user_id)
        await show(event, "✅ اکانتت حذف شد.\n\n" + text, rows)
        return None

    if action == "ticketuser":
        item = support_store().get(argument)
        if item is None or int(item.get("user_id", 0)) != int(user_id) or item.get("status", "open") != "open":
            return "این گفت‌وگو در دسترس نیست یا بسته شده است."
        await clear_flow(user_id)
        flows[user_id] = {"step": "support_user_reply", "ticket_id": argument}
        await event.respond("✍️ پیام بعدی‌ات را برای پشتیبانی بفرست؛ رسانه هم قابل ارسال است.\nبرای لغو: /cancel")
        return None

    # ---------- ادمین و مالک ----------

    if not is_staff:
        return "⛔ دسترسی نداری."

    if role == "admin":
        required_permission = {
            "accs": "accounts", "acc": "accounts", "tog": "accounts",
            "newcode": "codes", "bc": "broadcast", "bc_ok": "broadcast",
            "bc_no": "broadcast", "invlist": "invites", "invdet": "invites",
            "invedit": "invites", "invvalid": "invites", "invinvalid": "invites",
            "supportlist": "support", "ticket": "support", "ticketreply": "support",
            "ticketclose": "support"
        }.get(action)
        if required_permission and not admin_has_permission(user_id, required_permission):
            return "⛔ مالک دسترسی این بخش را برای تو فعال نکرده است."

    if action == "supportlist":
        text, rows = support_list_panel()
        await show(event, text, rows)
        return None

    if action == "ticket":
        item = support_store().get(argument)
        if item is None:
            return "این گفت‌وگو پیدا نشد."
        text, rows = support_ticket_panel(argument)
        await show(event, text, rows)
        return None

    if action == "ticketreply":
        item = support_store().get(argument)
        if item is None or item.get("status", "open") != "open":
            return "این گفت‌وگو بسته شده یا وجود ندارد."
        await clear_flow(user_id)
        flows[user_id] = {"step": "support_reply", "ticket_id": argument}
        await event.respond("✍️ پاسخ خود را بفرست؛ متن، عکس، ویس، گیف، استیکر و فایل پشتیبانی می‌شود.\nبرای لغو: /cancel")
        return None

    if action == "ticketclose":
        item = support_store().get(argument)
        if item is None:
            return "این گفت‌وگو پیدا نشد."
        item["status"] = "closed"
        item["closed_at"] = int(time.time())
        save_bot_state()
        await notify(int(item["user_id"]), f"🔒 گفت‌وگوی پشتیبانی #{argument} بسته شد. اگر موضوع تازه‌ای داری از /start یک گزارش جدید ثبت کن.")
        text, rows = support_ticket_panel(argument)
        await show(event, text, rows)
        return None

    if action == "users" and is_owner:
        text, rows = users_panel()
        await show(event, text, rows)
        return None

    if action == "userdet" and is_owner:
        text, rows = user_detail_panel(argument)
        await show(event, text, rows)
        return None

    if action == "accs":

        text, rows = accounts_panel()
        await show(event, text, rows)
        return None

    if action == "acc":

        if argument not in accounts_meta:
            return "این اکانت وجود ندارد."

        text, rows = account_panel(argument, role)
        await show(event, text, rows)
        return None

    if action == "tog":

        meta = accounts_meta.get(argument)

        if meta is None:
            return "این اکانت وجود ندارد."

        if meta.get("enabled"):

            disable_account(argument)

        else:

            expires_at = meta.get("expires_at")

            if expires_at and time.time() >= expires_at:

                return (
                    "مدت این اکانت تمام شده؛ مالک باید مدت را تنظیم یا تمدید کند."
                )

            meta["enabled"] = True
            save_accounts_meta()

            if argument in accounts:
                resume_account(accounts[argument])

        text, rows = account_panel(argument, role)
        await show(event, text, rows)
        return None

    if action == "newcode":

        await clear_flow(user_id)
        flows[user_id] = {"step": "newcode"}

        await event.respond(
            "🎟 مدت کد را به روز بفرست.\n"
            "برای ساخت چند کد با همان مدت، عدد دوم را بده: مثلاً «10 5» = ۵ کد ۱۰ روزه (حداکثر ۲۰).\n"
            "هر کد یک‌بار مصرف است.\n\nبرای لغو: /cancel"
        )
        return None

    if action == "bc":

        await clear_flow(user_id)
        flows[user_id] = {"step": "broadcast"}

        await event.respond(
            "📢 پیام همگانی\n\n"
            "پیام یا فایل را بفرست (متن، عکس، ویدیو، فایل، ...).\n"
            f"برای همه‌ی کسانی که ربات را استارت کرده‌اند ({max(len(STATE['users']) - 1, 0)} نفر) ارسال می‌شود.\n"
            "برای لغو: /cancel"
        )
        return None

    if action == "bc_ok":

        flow = flows.get(user_id)

        if not flow or flow.get("step") != "broadcast_confirm":
            return "این مرحله منقضی شده؛ دوباره از پنل شروع کن."

        message = flow["message"]

        recipients = [
            int(key)
            for key in STATE["users"]
            if int(key) != user_id
        ]

        flows.pop(user_id, None)

        task = asyncio.create_task(run_broadcast(user_id, message, recipients))
        BACKGROUND_TASKS.add(task)
        task.add_done_callback(BACKGROUND_TASKS.discard)

        await show(
            event,
            f"📤 ارسال برای {len(recipients)} کاربر شروع شد. بعد از پایان گزارش می‌دهم.",
            [back_button()]
        )
        return None

    if action == "bc_no":

        await clear_flow(user_id)

        text, rows = menu_for(user_id)
        await show(event, text, rows)
        return None

    if action == "invlist":

        text, rows = owner_invites_panel()
        await show(event, text, rows)
        return None

    if action == "invdet":

        text, rows = owner_invite_detail(argument)
        await show(event, text, rows)
        return None

    if action in ("invvalid", "invinvalid"):
        invite_id = argument
        invite = invite_store()[1].get(str(invite_id))
        if invite is None:
            return "این دعوت پیدا نشد."
        if invite.get("review_status") not in ("pending", "watching", "active"):
            return "این دعوت قبلاً تعیین تکلیف شده است."
        if action == "invvalid":
            invite["review_status"] = "valid"
            invite["reviewed_by"] = user_id
            invite["reviewed_at"] = int(time.time())
            save_bot_state()
            await notify(int(invite["inviter_id"]), f"✅ دعوت ثبت‌شده توسط تو (#{invite_id}) معتبر تأیید شد.")
            result = "✅ دعوت معتبر تأیید شد."
        else:
            if invite.get("reward_revoked"):
                return "جایزه این دعوت قبلاً لغو شده است."
            inviter_id = int(invite["inviter_id"])
            days = int(invite.get("inviter_bonus_days", INVITE_INVITER_DAYS))
            if "inviter_reward_account_id" in invite:
                account_id = invite.get("inviter_reward_account_id")
            else:
                legacy_account_id = find_user_account(inviter_id)
                legacy_account = accounts.get(legacy_account_id) if legacy_account_id else None
                account_id = legacy_account_id if legacy_account is not None and legacy_account.authorized else None
            if account_id and account_id in accounts_meta:
                meta = accounts_meta[account_id]
                expires = meta.get("expires_at")
                if expires:
                    updated = max(int(time.time()), int(expires - days * 86400))
                    meta["expires_at"] = updated
                    if updated <= time.time():
                        meta["enabled"] = False
                        account_obj = accounts.get(account_id)
                        if account_obj:
                            account_obj.stop_tasks()
                    save_accounts_meta()
                else:
                    inviter_user = get_user(inviter_id)
                    inviter_user["entitled_days"] = max(0, int(inviter_user.get("entitled_days", 0)) - days)
                    save_bot_state()
            else:
                inviter_user = get_user(inviter_id)
                inviter_user["entitled_days"] = max(0, int(inviter_user.get("entitled_days", 0)) - days)
                save_bot_state()
            invite["review_status"] = "invalid"
            invite["reward_revoked"] = True
            invite["reviewed_by"] = user_id
            invite["reviewed_at"] = int(time.time())
            save_bot_state()
            await notify(inviter_id, f"⚠️ دعوت #{invite_id} نامعتبر تشخیص داده شد؛ جایزه {days} روزه دعوت‌کننده لغو شد.")
            result = f"❌ دعوت نامعتبر شد و {days} روز جایزه دعوت‌کننده لغو شد."
        detail, rows = owner_invite_detail(invite_id)
        await show(event, result + "\n\n" + detail, rows)
        return None


    # ---------- فقط مالک ----------

    if not is_owner:
        return "⛔ این بخش فقط برای مالک است."

    if action == "codeexpire":

        code, info = find_code(argument)

        if info is None:
            return "این کد پیدا نشد."

        if info.get("revoked"):
            text, rows = codes_panel()
            await show(event, "این کد قبلاً منقضی شده است.\n\n" + text, rows)
            return None

        now = int(time.time())
        info["revoked"] = True
        info["revoked_at"] = now
        info["revoked_by"] = int(user_id)

        affected_user = info.get("used_by")
        account_id = None

        if affected_user is not None:
            try:
                affected_user = int(affected_user)
                account_id = find_user_account(affected_user)
            except (TypeError, ValueError):
                affected_user = None

        if account_id and account_id in accounts_meta:
            meta = accounts_meta[account_id]
            meta["expires_at"] = now
            meta["enabled"] = False
            save_accounts_meta()

            account_obj = accounts.get(account_id)
            if account_obj is not None:
                account_obj.stop_tasks()

            await notify(
                affected_user,
                "⛔ کد ویژه‌ای که با آن اشتراک فعال کرده بودی، توسط مالک منقضی شد؛ "
                "بنابراین اشتراک و اجرای سلفت نیز متوقف شده است."
            )

        save_bot_state()

        result = "✅ کد ویژه منقضی شد."
        if account_id:
            result += "\n⛔ اشتراک کاربر استفاده‌کننده نیز فوراً پایان یافت و سلف او متوقف شد."
        elif affected_user is not None:
            result += "\nاین کد استفاده شده بود، اما اکانت فعالی برای آن کاربر پیدا نشد."
        else:
            result += "\nاین کد هنوز استفاده نشده بود و دیگر قابل استفاده نیست."

        text, rows = codes_panel()
        await show(event, result + "\n\n" + text, rows)
        return None

    if action == "invreward":
        if not is_owner:
            return "⛔ فقط مالک می‌تواند جایزه دعوت را تغییر دهد."
        current = STATE.setdefault("invite_settings", {"inviter_days": INVITE_INVITER_DAYS, "invitee_days": INVITE_JOINER_DAYS})
        await clear_flow(user_id)
        flows[user_id] = {"step": "invite_reward_settings"}
        await event.respond(
            f"🎁 تنظیم جایزه دعوت\nفعلی: دعوت‌کننده {current.get('inviter_days', 2)} روز، دعوت‌شونده {current.get('invitee_days', 1)} روز.\n"
            "دو عدد بفرست: روز دعوت‌کننده سپس روز دعوت‌شونده. مثال: 2 1\nبرای لغو: /cancel"
        )
        return None

    if action == "invedit":

        if not is_owner:
            return "⛔ تغییر روزهای جایزه فقط برای مالک است."
        invite_id, _, target = argument.partition(":")
        if invite_id not in invite_store()[1] or target not in ("inviter", "invitee"):
            return "اطلاعات دعوت معتبر نیست."
        await clear_flow(user_id)
        flows[user_id] = {
            "step": "invite_days",
            "invite_id": invite_id,
            "target": target
        }
        target_label = "دعوت‌کننده" if target == "inviter" else "دعوت‌شونده"
        await event.respond(
            f"⏳ مدت جایزه {target_label} را به روز بفرست.\\n"
            "عدد جدید را وارد کن؛ اختلاف آن با جایزه قبلی روی زمان اشتراک اعمال می‌شود.\\n"
            "برای لغو: /cancel"
        )
        return None


    if action == "addown":

        await start_purpose(event, user_id, {"kind": "owner"})
        return None

    if action == "shop":

        text, rows = shop_admin_panel()
        await show(event, text, rows)
        return None

    if action == "shoptog":

        shop()["enabled"] = not shop()["enabled"]
        save_bot_state()

        text, rows = shop_admin_panel()
        await show(event, text, rows)
        return None

    if action == "shopcard":

        await clear_flow(user_id)
        flows[user_id] = {"step": "shopcard"}

        await event.respond(
            "💳 شماره کارت را بفرست (۱۶ رقم). اگر خواستی، نام صاحب کارت را بعدش بنویس.\n"
            "مثال: 6037 9918 1234 5678 علی رضایی\n\nبرای لغو: /cancel"
        )
        return None

    if action == "plans":

        text, rows = plans_panel()
        await show(event, text, rows)
        return None

    if action == "pl":

        text, rows = plan_panel(argument)
        await show(event, text, rows)
        return None

    if action == "pladd":

        await clear_flow(user_id)
        flows[user_id] = {"step": "pladd", "stage": "name", "draft": {}}

        await event.respond(
            "➕ اشتراک جدید\n\n1️⃣ اسم اشتراک را بفرست. مثال: اشتراک پلاس\n\nبرای لغو: /cancel"
        )
        return None

    if action == "ple":

        field, _, plan_id = argument.partition(":")

        if plan_id not in shop()["plans"]:
            return "این اشتراک وجود ندارد."

        prompts = {
            "name": "✏️ اسم جدید اشتراک را بفرست.",
            "days": "⏳ مدت اشتراک را به روز بفرست (عدد).",
            "price": "💰 قیمت را به تومان بفرست (عدد).",
            "desc": "📝 توضیحات اشتراک را بفرست؛ همین متن به خریدار نشان داده می‌شود."
        }

        if field not in prompts:
            return None

        await clear_flow(user_id)
        flows[user_id] = {"step": "plset", "plan_id": plan_id, "field": field}

        await event.respond(prompts[field] + "\n\nبرای لغو: /cancel")
        return None

    if action == "pldel":

        plan = shop()["plans"].get(argument)

        if plan is None:
            return "این اشتراک وجود ندارد."

        await show(
            event,
            f"🗑 اشتراک «{plan['name']}» حذف شود؟",
            [
                [Button.inline("✅ بله، حذف کن", data=f"pldelok:{argument}".encode())],
                [Button.inline("⬅️ نه", data=f"pl:{argument}".encode())]
            ]
        )
        return None

    if action == "pldelok":

        shop()["plans"].pop(argument, None)
        save_bot_state()

        text, rows = plans_panel()
        await show(event, text, rows)
        return None

    if action == "orders":

        text, rows = orders_panel()
        await show(event, text, rows)
        return None

    if action == "so":

        text, rows = order_panel(argument)
        await show(event, text, rows)
        return None

    if action in ("so_ok", "so_no"):

        order = shop()["orders"].get(argument)

        if order is None or order.get("status") not in ("receipt", "awaiting_receipt"):
            return "این سفارش دیگر در انتظار تایید نیست."

        if action == "so_ok":

            order["status"] = "approved"
            order["approved_at"] = int(time.time())
            save_bot_state()

            await grant_order(order)

            note = f"✅ سفارش #{argument} تایید و برای خریدار فعال/ثبت شد."

        else:

            order["status"] = "rejected"
            save_bot_state()

            await notify(
                order["uid"],
                f"❌ رسید سفارش #{argument} تایید نشد. اگر اشتباه شده، به مالک پیام بده "
                f"({OWNER_USERNAME or 'پشتیبانی'}) یا دوباره از «خرید اشتراک» اقدام کن."
            )

            note = f"❌ سفارش #{argument} رد شد."

        text, rows = orders_panel()
        await show(event, f"{note}\n\n{text}", rows)
        return None

    if action == "ft":

        feature, _, account_id = argument.partition(":")

        meta = accounts_meta.get(account_id)

        if meta is None or feature not in FEATURES:
            return "این مورد وجود ندارد."

        features = meta.setdefault("features", {})
        features[feature] = not features.get(feature, True)

        save_accounts_meta()

        account = accounts.get(account_id)

        if account is not None:

            if not features[feature]:

                groups = {
                    "factory": [account.tasks],
                    "printshop": [account.printshop_tasks],
                    "battle": [account.battle_tasks],
                    "words": [account.word_tasks]
                }[feature]

                for group in groups:

                    for item in list(group.values()):

                        if not item.done():
                            item.cancel()

            else:

                resume_account(account)

        holder = meta.get("bot_user")

        if meta.get("kind") == "user" and holder:

            await notify(
                holder,
                f"{'🔓 بخش' if features[feature] else '🔒 بخش'} «{FEATURES[feature]}» "
                f"برای اکانت تو {'فعال شد' if features[feature] else 'غیرفعال شد'}."
            )

        text, rows = account_panel(account_id, "owner")
        await show(event, text, rows)
        return None

    if action == "backup":

        await send_backup(user_id)
        return None

    if action == "restore":

        await clear_flow(user_id)
        flows[user_id] = {"step": "restore"}

        await event.respond(
            "♻️ فایل پشتیبان (zip) را بفرست.\n"
            "⚠️ اطلاعات فعلی با محتوای فایل جایگزین می‌شود. "
            "SESSION_KEY باید همان کلید زمان پشتیبان باشد.\n"
            "برای لغو: /cancel"
        )
        return None

    if action == "gtog":

        STATE["global_off"] = not STATE.get("global_off", False)
        save_bot_state()

        if STATE["global_off"]:

            for account in accounts.values():
                account.stop_tasks()

        else:

            for account in accounts.values():
                resume_account(account)

        text, rows = owner_menu(user_id)
        await show(event, text, rows)
        return None

    if action in ("days", "ext"):

        if argument not in accounts_meta:
            return "این اکانت وجود ندارد."

        await clear_flow(user_id)

        flows[user_id] = {
            "step": "days",
            "account_id": argument,
            "mode": "set" if action == "days" else "ext"
        }

        if action == "days":

            await event.respond(
                "⏳ از همین الان چند روز فعال باشد؟\n"
                "یک عدد بفرست (۰ = نامحدود).\nبرای لغو: /cancel"
            )

        else:

            await event.respond(
                "➕ چند روز به مدت فعلی اضافه شود؟\n"
                "یک عدد بزرگ‌تر از صفر بفرست.\nبرای لغو: /cancel"
            )

        return None

    if action == "del":

        meta = accounts_meta.get(argument)

        if meta is None:
            return "این اکانت وجود ندارد."

        await show(
            event,
            f"🗑 اکانت «{meta.get('name', argument)}» حذف شود؟\n"
            "سلف خاموش، Session از تلگرام خارج و همه‌ی داده‌هایش پاک می‌شود.",
            [
                [Button.inline("✅ بله، حذف کن", data=f"delok:{argument}".encode())],
                [Button.inline("⬅️ نه", data=f"acc:{argument}".encode())]
            ]
        )
        return None

    if action == "delok":

        if argument in accounts_meta:
            await remove_account(argument)

        text, rows = accounts_panel()
        await show(event, text, rows)
        return None

    if action == "rqlist":

        text, rows = requests_panel()
        await show(event, text, rows)
        return None

    if action == "rq":

        text, rows = request_panel(argument)
        await show(event, text, rows)
        return None

    if action == "rq_ok":

        info = STATE["requests"].get(argument)

        if info is None or info["status"] != "pending":
            return "این درخواست دیگر در انتظار نیست."

        await clear_flow(user_id)
        flows[user_id] = {"step": "approve_days", "request_id": argument}

        await event.respond(
            f"✅ درخواست #{argument} ({user_label(info['uid'])})\n"
            "سلف چند روز روشن بماند؟ یک عدد بفرست.\nبرای لغو: /cancel"
        )
        return None

    if action == "rq_no":

        info = STATE["requests"].get(argument)

        if info is None or info["status"] != "pending":
            return "این درخواست دیگر در انتظار نیست."

        info["status"] = "rejected"
        save_bot_state()

        await notify(info["uid"], "❌ درخواست خرید تو تایید نشد. برای پیگیری به مالک پیام بده.")

        text, rows = requests_panel()
        await show(event, text, rows)
        return None

    if action == "admglobalmenu":
        text, rows = admin_global_permissions_panel()
        await show(event, text, rows)
        return None

    if action == "admglobal":
        permission = argument
        if permission not in ADMIN_PERMISSION_LABELS:
            return "دسترسی نامعتبر است."
        admin_ids = [int(x) for x in STATE.get("admins", [])]
        currently_all = bool(admin_ids) and all(admin_has_permission(admin_id, permission) for admin_id in admin_ids)
        enabled = not currently_all
        all_permissions = STATE.setdefault("admin_permissions", {})
        for admin_id in admin_ids:
            current = all_permissions.get(str(admin_id))
            if current is None:
                current = {key: True for key in ADMIN_PERMISSION_LABELS}
                current["owner_full"] = False
            current[permission] = enabled
            all_permissions[str(admin_id)] = current
        save_bot_state()
        text, rows = admin_global_permissions_panel()
        await show(event, text, rows)
        return None

    if action == "admmanage":
        if argument.isdigit() and int(argument) in [int(x) for x in STATE.get("admins", [])]:
            text, rows = admin_permissions_panel(int(argument))
            await show(event, text, rows)
            return None
        return "این ادمین وجود ندارد."

    if action == "admfull":
        if not argument.isdigit():
            return "شناسه ادمین نامعتبر است."
        admin_id = int(argument)
        if admin_id not in [int(x) for x in STATE.get("admins", [])]:
            return "این ادمین وجود ندارد."
        all_permissions = STATE.setdefault("admin_permissions", {})
        current = all_permissions.get(str(admin_id))
        if current is None:
            current = {key: True for key in ADMIN_PERMISSION_LABELS}
            current["owner_full"] = False
        current["owner_full"] = not bool(current.get("owner_full", False))
        all_permissions[str(admin_id)] = current
        save_bot_state()
        text, rows = admin_permissions_panel(admin_id)
        state_label = "فعال شد؛ این ادمین اکنون دسترسی کامل مالک دارد." if current["owner_full"] else "لغو شد؛ دسترسی‌های جداگانه باقی ماندند."
        await show(event, "✅ " + state_label + "\n\n" + text, rows)
        return None

    if action == "admperm":
        admin_text, _, permission = argument.partition(":")
        if not admin_text.isdigit() or permission not in ADMIN_PERMISSION_LABELS:
            return "دسترسی نامعتبر است."
        admin_id = int(admin_text)
        if admin_id not in [int(x) for x in STATE.get("admins", [])]:
            return "این ادمین وجود ندارد."
        all_permissions = STATE.setdefault("admin_permissions", {})
        current = all_permissions.get(str(admin_id))
        if current is None:
            current = {key: True for key in ADMIN_PERMISSION_LABELS}
            current["owner_full"] = False
        current[permission] = not bool(current.get(permission, False))
        all_permissions[str(admin_id)] = current
        save_bot_state()
        text, rows = admin_permissions_panel(admin_id)
        await show(event, text, rows)
        return None

    if action in ("adm_all_on", "adm_all_off"):
        enabled = action == "adm_all_on"
        all_permissions = STATE.setdefault("admin_permissions", {})
        for admin_id in STATE.get("admins", []):
            current = all_permissions.get(str(admin_id)) or {}
            current.update({key: enabled for key in ADMIN_PERMISSION_LABELS})
            current.setdefault("owner_full", False)
            all_permissions[str(admin_id)] = current
        save_bot_state()
        text, rows = admins_panel()
        await show(event, "✅ دسترسی‌ها برای همه ادمین‌ها به‌روزرسانی شد.\n\n" + text, rows)
        return None

    if action == "admins":

        text, rows = admins_panel()
        await show(event, text, rows)
        return None

    if action == "adm_add":

        await clear_flow(user_id)
        flows[user_id] = {"step": "admin_add"}

        await event.respond(
            "👮 آیدی عددی ادمین جدید را بفرست.\n"
            "(شخص باید حداقل یک‌بار ربات را /start کرده باشد.)\nبرای لغو: /cancel"
        )
        return None

    if action == "adm_rm":

        admin_id = int(argument) if argument.isdigit() else None

        if admin_id in STATE["admins"]:

            STATE["admins"].remove(admin_id)
            STATE.setdefault("admin_permissions", {}).pop(str(admin_id), None)
            save_bot_state()

            await notify(admin_id, "ℹ️ دسترسی ادمین تو توسط مالک برداشته شد.")

        text, rows = admins_panel()
        await show(event, text, rows)
        return None

    if action == "codes":

        text, rows = codes_panel()
        await show(event, text, rows)
        return None

    return None


@bot.on(events.NewMessage(incoming=True, func=lambda e: bool(e.is_group or e.is_channel)))
async def managed_group_message_handler(event):
    await record_group_activity(event)


@bot.on(events.ChatAction)
async def managed_group_action_handler(event):
    try:
        if not (event.is_group or event.is_channel):
            return
        chat = await event.get_chat()
        if chat is None:
            return
        row = register_managed_chat(chat, source="chat_action")
        actor_user_id = getattr(event, "user_id", None)
        bot_user_id = globals().get("BOT_USER_ID")
        if row is not None and bot_user_id and actor_user_id == bot_user_id and (event.user_left or event.user_kicked):
            row["membership_status"] = "left"
            row["enabled"] = False
            peer_id = int(row["peer_id"])
            cfg = PROXYHUNTER.cfg()
            cfg["publish_targets"] = [x for x in cfg.get("publish_targets", []) if int(x.get("peer_id", 0)) != peer_id]
            try:
                await bot.send_message(OWNER_ID, f"⚠️ بات از گروه/کانال «{html.escape(str(row.get('title') or peer_id))}» خارج شد یا حذف شد؛ انتشار آن مقصد غیرفعال شد.", parse_mode="html")
            except Exception:
                pass
        elif row is not None:
            row["membership_status"] = "member"
        save_bot_state()
    except Exception as exc:
        print("[GROUP CHAT ACTION ERROR]", type(exc).__name__, str(exc)[:160])


@bot.on(events.CallbackQuery)
async def panel_callback(event):

    user_id = event.sender_id

    data = (event.data or b"").decode()
    action, _, argument = data.partition(":")

    try:

        await touch_user(event)
        alert = await dispatch_callback(event, user_id, action, argument)

    except Exception as error:

        print("[CALLBACK ERROR]", repr(error))
        alert = "خطایی رخ داد. دوباره امتحان کن."

    try:

        await event.answer(alert or None, alert=bool(alert))

    except Exception:

        pass


# ---------------------------------------------------------
# MESSAGES
# ---------------------------------------------------------

@bot.on(events.NewMessage(incoming=True, func=lambda e: e.is_private))
async def bot_message_handler(event):

    user_id = event.sender_id
    text = (event.raw_text or "").strip()

    await touch_user(event)

    role = role_of(user_id)
    flow = flows.get(user_id) or {}
    step = flow.get("step")

    if step == "piu_interval":
        if not piu_owner_allowed(user_id):
            await clear_flow(user_id)
            await event.respond("⛔ این تنظیم فقط برای مالک اصلی است.")
            return
        try:
            minutes = int(text)
        except (TypeError, ValueError):
            await event.respond("فقط عدد بفرست؛ بازه مجاز ۱ تا ۱۴۴۰ دقیقه است.")
            return
        if not 1 <= minutes <= 1440:
            await event.respond("عدد باید بین ۱ تا ۱۴۴۰ دقیقه باشد.")
            return
        await clear_flow(user_id)
        cfg = piu_config()
        cfg["treasury_interval_minutes"] = minutes
        save_bot_state()
        panel_text, panel_rows = piu_panel()
        await event.respond("✅ فاصله خزانه ذخیره شد.\n\n" + panel_text, buttons=panel_rows)
        return

    if normalize_fa(text).strip().lower() in ("برترین", "/top"):
        active = [c for c in COMMUNITY.get("challenges", {}).values() if c.get("status") == "active"]
        if active:
            challenge = active[-1]
            await event.respond("⏳ در حال به‌روزرسانی بانک تمام شرکت‌کنندگان از گروه‌های فعال کارخانه...")
            await _challenge_refresh_leaderboard(challenge)
            await event.respond(
                f"🏆 رتبه‌بندی زنده چالش {challenge.get('id')}\n━━━━━━━━━━━━━━━━━━\n"
                f"{_challenge_leaderboard_text(challenge)}\n\n"
                "سود سپرده از سود خالص کسر شده است."
            )
            return
        completed = [c for c in COMMUNITY.get("challenges", {}).values() if c.get("status") == "ended"]
        if completed:
            challenge = max(completed, key=lambda item: int(item.get("ended_at", 0) or 0))
            await event.respond(
                f"🏁 رتبه‌بندی نهایی چالش {challenge.get('id')}\n━━━━━━━━━━━━━━━━━━\n"
                f"{_challenge_leaderboard_text(challenge)}\n\n"
                f"{_challenge_audit_text(challenge)}"
            )
        else:
            await event.respond("هنوز چالش فعالی یا نتیجه نهایی ثبت‌شده‌ای وجود ندارد.")
        return

    # فقط دستورهای /... در لاگ ثبت می‌شوند (شماره و کد ورود هرگز لاگ نمی‌شوند)
    if text.startswith("/"):
        print(f"[BOT CMD] from={user_id} role={role} cmd={text.split()[0][:20]}")

    # ---------- commands ----------

    if text.lower() == "/id":

        if user_id == OWNER_ID and user_id not in TEST_MODE_USERS:
            owner_note = "✅ تو مالک ربات هستی."
        else:
            owner_note = (
                "🧪 حالت تست: نقش مدیریتی موقتاً غیرفعال است."
                if user_id in TEST_MODE_USERS else
                "⚠️ تو مالک نیستی؛ اگر باید باشی، این عدد را در "
                "Variable به نام OWNER_ID بگذار و دوباره دیپلوی کن."
            )

        await event.respond(
            f"🆔 آیدی عددی تو: {user_id}\n"
            f"نقش: {role}\n{owner_note}"
        )
        return

    if text.lower() in ("/supportapp", "/chat"):
        await send_support_webapp_button(user_id)
        return

    if text.lower() in ("/start", "/panel", "/menu"):

        await clear_flow(user_id)

        menu_text, rows = menu_for(user_id)
        await event.respond(menu_text, buttons=rows)
        return

    if text.lower() == "/cancel":

        await clear_flow(user_id)
        await event.respond("لغو شد. برای منو: /start")
        return

    # ---------- تنظیمات مستقل گروه/کانال ----------

    if step in ("proxy_group_start_time", "proxy_group_end_time", "proxy_group_owner_id", "proxy_group_interval_value"):
        if int(user_id) != int(OWNER_ID):
            await clear_flow(user_id)
            await event.respond("⛔ فقط مالک اصلی مجاز است.")
            return
        try:
            peer_id = int(flow.get("peer_id"))
        except Exception:
            await clear_flow(user_id)
            await event.respond("گروه انتخاب‌شده معتبر نیست؛ دوباره از پنل انتخابش کن.")
            return
        row = _group_record(PROXYHUNTER.cfg(), peer_id) if PROXYHUNTER else None
        if not row:
            await clear_flow(user_id)
            await event.respond("این گروه دیگر در فهرست نیست.")
            return
        if step in ("proxy_group_start_time", "proxy_group_end_time"):
            value = text.strip()
            if _time_value(value) is None:
                await event.respond("❌ زمان معتبر نیست. با قالب HH:MM بفرست؛ نمونه 12:30")
                return
            key = "start_time" if step == "proxy_group_start_time" else "end_time"
            row[key] = value
            row["schedule_mode"] = "window"
            success = f"✅ {'زمان شروع' if key == 'start_time' else 'زمان پایان'} روی {value} تنظیم شد."
        elif step == "proxy_group_owner_id":
            digits = only_digits(text)
            if not digits:
                await event.respond("❌ آیدی عددی معتبر بفرست.")
                return
            row["owner_id"] = int(digits)
            success = f"✅ آیدی مالک گروه ثبت شد: <code>{digits}</code>"
        else:
            digits = only_digits(text)
            if not digits or not (1 <= int(digits) <= 1440):
                await event.respond("❌ فاصله باید بین ۱ تا ۱۴۴۰ دقیقه باشد.")
                return
            row["interval_seconds"] = int(digits) * 60
            row["interval_custom"] = True
            success = f"✅ فاصله اختصاصی انتشار روی {digits} دقیقه تنظیم شد."
        save_bot_state()
        await clear_flow(user_id)
        panel_text, rows = proxy_group_detail_panel(PROXYHUNTER, peer_id)
        await event.respond(success + "\n\n" + panel_text, buttons=rows, parse_mode="html")
        return

    # ---------- ServiceWatch: افزودن وب‌سایت تحت مدیریت مالک ----------

    if step == "v2ray_owned_config":
        if int(user_id) != int(OWNER_ID):
            await clear_flow(user_id)
            await event.respond("⛔ فقط مالک اصلی مجاز است.")
            return
        if V2RAYFINDER is None:
            await clear_flow(user_id)
            await event.respond("ماژول مدیریت V2Ray آماده نیست.")
            return
        try:
            result = await V2RAYFINDER.add_owned_config(text)
            save_bot_state()
            await clear_flow(user_id)
            status = "🟢 پاسخ TCP دریافت شد" if result.get("status") == "TCP_OK" else "🔴 پورت پاسخ نداد"
            ping = f"\nتأخیر: {result.get('latency_ms')} ms" if result.get("latency_ms") is not None else ""
            await event.respond(f"✅ کانفیگ سرور خودت ثبت شد.\nوضعیت: {status}{ping}\n\nتوجه: تست TCP، اتصال واقعی V2Ray یا امنیت سرور را تأیید نمی‌کند.")
        except Exception as exc:
            await event.respond("❌ " + html.escape(str(exc)) + "\nدوباره لینک را بفرست یا /cancel را بزن.", parse_mode="html")
        return

    if step == "proxyhunter_add_source":
        if int(user_id) != int(OWNER_ID):
            await clear_flow(user_id)
            await event.respond("⛔ فقط مالک اصلی مجاز است.")
            return
        source_url = text.strip()
        if len(source_url) > 500 or not await validate_source_url(source_url):
            await event.respond("❌ آدرس عمومی معتبر نیست. فقط URL عمومی http/https مجاز است. دوباره بفرست یا /cancel.")
            return
        try:
            PROXYHUNTER.add_source("website", source_url, source_url)
        except ValueError as exc:
            await event.respond("❌ " + str(exc))
            return
        save_bot_state()
        await clear_flow(user_id)
        panel_text, rows = proxy_sources_panel(PROXYHUNTER)
        await event.respond("✅ وب‌سایت برای پایش ثبت شد.\n\n" + panel_text, buttons=rows)
        return

    # ---------- ServiceWatch: افزودن کانال/گروه تلگرام ----------

    if step == "proxyhunter_add_telegram":
        if int(user_id) != int(OWNER_ID):
            await clear_flow(user_id)
            await event.respond("⛔ فقط مالک اصلی مجاز است.")
            return
        raw_peer = text.strip()
        try:
            if not raw_peer or len(raw_peer) > 100:
                raise ValueError("شناسه نامعتبر است.")
            peer_arg = int(raw_peer) if raw_peer.lstrip("-").isdigit() else raw_peer
            entity = await bot.get_entity(peer_arg)
            peer_id = int(utils.get_peer_id(entity))
            title = getattr(entity, "title", None) or getattr(entity, "username", None) or str(peer_id)
            # Confirm read access before saving; private channels require bot membership.
            await bot.get_messages(entity, limit=1)
            PROXYHUNTER.add_source("telegram", str(peer_id), str(title))
            save_bot_state()
            await clear_flow(user_id)
            panel_text, rows = proxy_sources_panel(PROXYHUNTER)
            await event.respond("✅ کانال/گروه تلگرام برای پایش ثبت شد.\n\n" + panel_text, buttons=rows)
        except Exception as exc:
            await event.respond("❌ ربات به این کانال/گروه دسترسی ندارد یا شناسه معتبر نیست. برای مقصد خصوصی ابتدا ربات را عضو کن و دوباره تلاش کن.\nلغو: /cancel\n" + html.escape(type(exc).__name__))
        return

    if step == "proxy_footer_add_id":
        if int(user_id) != int(OWNER_ID):
            await clear_flow(user_id)
            await event.respond("⛔ فقط مالک اصلی مجاز است.")
            return
        value = text.strip()
        if not (value.isdigit() or re.fullmatch(r"@[A-Za-z0-9_]{5,32}", value)):
            await event.respond("شناسه باید عددی یا به‌شکل @username باشد. دوباره بفرست یا /cancel.")
            return
        cfg = PROXYHUNTER.cfg()
        footer = cfg.setdefault("publish_footer", {"bot_enabled": True, "owner_enabled": True, "extra_ids": []})
        extras = footer.setdefault("extra_ids", [])
        if any(str(x.get("value", "")).lower() == value.lower() for x in extras if isinstance(x, dict)):
            await event.respond("این شناسه قبلاً ثبت شده است.")
            return
        if len(extras) >= 15:
            await event.respond("حداکثر ۱۵ شناسه اضافی می‌توانی ثبت کنی.")
            return
        extras.append({"value": value, "enabled": True})
        save_bot_state()
        await clear_flow(user_id)
        panel_text, rows = proxy_footer_panel(PROXYHUNTER)
        await event.respond("✅ شناسه اضافه شد.\n\n" + panel_text, buttons=rows, parse_mode="html")
        return

    if step == "proxyhunter_add_target":
        if int(user_id) != int(OWNER_ID):
            await clear_flow(user_id)
            await event.respond("⛔ فقط مالک اصلی مجاز است.")
            return
        raw_target = text.strip()
        try:
            if not raw_target or len(raw_target) > 100:
                raise ValueError("شناسه مقصد معتبر نیست.")
            target_arg = int(raw_target) if raw_target.lstrip("-").isdigit() else raw_target
            entity = await bot.get_entity(target_arg)
            peer_id = int(utils.get_peer_id(entity))
            title = getattr(entity, "title", None) or getattr(entity, "username", None) or str(peer_id)
            cfg = proxy_config(STATE)
            targets = cfg.setdefault("publish_targets", [])
            if any(int(item.get("peer_id", 0)) == peer_id for item in targets):
                await event.respond("این کانال یا گروه قبلاً ثبت شده است.")
                return
            if len(targets) >= 30:
                await event.respond("حداکثر ۳۰ مقصد می‌توانی ثبت کنی.")
                return
            targets.append({"peer_id": peer_id, "title": str(title)[:100]})
            managed_row = register_managed_chat(entity, source="manual_target")
            if managed_row is not None:
                managed_row["enabled"] = True
            if cfg.get("publish_mode", "owner") == "owner":
                cfg["publish_mode"] = "both"
            STATE["servicewatch"] = cfg
            save_bot_state()
            await clear_flow(user_id)
            panel_text, rows = proxy_publish_panel(PROXYHUNTER)
            await event.respond("✅ مقصد با موفقیت اضافه شد. مطمئن شو ربات در آن عضو و مجاز به ارسال پیام است.\n\n" + panel_text, buttons=rows)
        except Exception as exc:
            await event.respond(
                "❌ مقصد شناسایی نشد یا ربات به آن دسترسی ندارد. آیدی عمومی مثل @channel یا آیدی عددی -100... را بررسی کن و دوباره بفرست.\n"
                "برای لغو /cancel\n"
                f"<i>جزئیات: {html.escape(type(exc).__name__)}</i>",
                parse_mode="html"
            )
        return

    # ---------- سیستم دعوت کاربران ----------

    if step == "invite_code":

        code_key, error = validate_invite_code(user_id, text)
        if error:
            await event.respond(error + "\\nکد دیگری بفرست یا /cancel را بزن.")
            return

        a = random.randint(2, 9)
        b = random.randint(1, 9)
        flows[user_id] = {
            "step": "invite_captcha",
            "code": code_key,
            "answer": str(a + b),
            "attempts": 0
        }
        await event.respond(
            f"🧩 برای تأیید انسان بودن، حاصل {a} + {b} را بفرست.\\n"
            "این بررسی ساده جلوی ربات‌های خودکار را می‌گیرد."
        )
        return

    if step == "invite_captcha":

        if normalize_digits(text).strip() != flow.get("answer"):
            flow["attempts"] = int(flow.get("attempts", 0)) + 1
            if flow["attempts"] >= 3:
                await clear_flow(user_id)
                await event.respond("❌ آزمون ناموفق بود؛ دوباره از بخش دعوت کاربران شروع کن.")
            else:
                await event.respond("❌ پاسخ درست نیست؛ دوباره تلاش کن.")
            return

        code_key = flow.get("code")
        await clear_flow(user_id)
        await start_purpose(event, user_id, {"kind": "invite", "code": code_key})
        return

    if step == "invite_reward_settings" and role == "owner":
        numbers = re.findall(r"\d+", normalize_digits(text))
        if len(numbers) < 2:
            await event.respond("❌ دو عدد بفرست؛ مثال: 2 1")
            return
        inviter_days, invitee_days = int(numbers[0]), int(numbers[1])
        if inviter_days > 3650 or invitee_days > 3650:
            await event.respond("❌ هر مقدار باید حداکثر ۳۶۵۰ روز باشد.")
            return
        STATE["invite_settings"] = {"inviter_days": inviter_days, "invitee_days": invitee_days}
        save_bot_state()
        await clear_flow(user_id)
        await event.respond(f"✅ جایزه دعوت از این پس تنظیم شد: دعوت‌کننده {inviter_days} روز، دعوت‌شونده {invitee_days} روز. این تغییر روی دعوت‌های بعدی اعمال می‌شود.", buttons=[back_button()])
        return

    if step == "invite_days" and role == "owner":

        try:
            new_days = clean_number(text)
        except ValueError:
            await event.respond("❌ تعداد روز را فقط به‌صورت عدد بفرست.")
            return
        if new_days < 0 or new_days > 3650:
            await event.respond("❌ مقدار باید بین ۰ تا ۳۶۵۰ روز باشد.")
            return

        invite = invite_store()[1].get(str(flow.get("invite_id")))
        if invite is None:
            await clear_flow(user_id)
            await event.respond("این دعوت دیگر وجود ندارد.")
            return

        target = flow.get("target")
        field = "inviter_bonus_days" if target == "inviter" else "invitee_bonus_days"
        previous = int(invite.get(field, 0))
        delta = new_days - previous
        target_user = int(invite["inviter_id"] if target == "inviter" else invite["invitee_id"])
        target_account = None
        if target == "invitee":
            target_account = invite.get("invitee_account_id")
        else:
            target_account = find_user_account(target_user)

        if delta:
            if target_account and target_account in accounts_meta:
                meta = accounts_meta[target_account]
                expires = meta.get("expires_at")
                if expires:
                    now_ts = time.time()
                    if expires > now_ts:
                        updated = int(expires + delta * 86400)
                    elif delta > 0:
                        updated = int(now_ts + delta * 86400)
                    else:
                        updated = int(now_ts)
                    meta["expires_at"] = updated
                    if updated <= now_ts:
                        meta["enabled"] = False
                        account_obj = accounts.get(target_account)
                        if account_obj:
                            account_obj.stop_tasks()
                    else:
                        meta["enabled"] = True
                        account_obj = accounts.get(target_account)
                        if account_obj:
                            resume_account(account_obj)
                    save_accounts_meta()
                else:
                    # Unlimited or not-yet-activated account: preserve the difference as credit.
                    u = get_user(target_user)
                    u["entitled_days"] = max(0, int(u.get("entitled_days", 0)) + delta)
                    save_bot_state()
            else:
                u = get_user(target_user)
                u["entitled_days"] = max(0, int(u.get("entitled_days", 0)) + delta)
                save_bot_state()

        invite[field] = new_days
        save_bot_state()
        invite_id = str(invite["id"])
        await clear_flow(user_id)
        detail, rows = owner_invite_detail(invite_id)
        await event.respond(f"✅ جایزه به‌روزرسانی شد.\\n\\n{detail}", buttons=rows)
        await notify(target_user, f"ℹ️ مدت جایزه دعوت تو توسط مالک به {new_days} روز تغییر کرد.")
        return

    # ---------- پشتیبانی: ساخت تیکت و ادامه گفت‌وگو ----------

    if step == "support_new":
        tickets = support_store()
        ticket_id = new_numeric_id(tickets)
        kind = flow.get("kind", "bug")
        kind_label = flow.get("kind_label", "گزارش")
        first_message = {
            "id": uuid.uuid4().hex, "from": "user", "sender_id": int(user_id),
            "text": (event.raw_text or "")[:4000], "media": bool(event.message.media),
            "time": int(time.time())
        }
        if event.message.media:
            first_message["attachments"] = await persist_support_telegram_media(event.message)
        item = {
            "id": ticket_id, "user_id": int(user_id), "kind": kind,
            "kind_label": kind_label, "status": "open", "created": int(time.time()),
            "messages": [first_message]
        }
        tickets[ticket_id] = item
        save_bot_state()
        await clear_flow(user_id)
        header = f"🆕 تیکت #{ticket_id} — {kind_label}\nکاربر: {user_label(user_id)} [{user_id}]"
        for staff_id in [OWNER_ID] + [int(x) for x in STATE.get("admins", []) if admin_has_permission(int(x), "support")]:
            try:
                await relay_ticket_message(event, staff_id, header)
                await notify(staff_id, f"برای پاسخ به تیکت #{ticket_id} وارد صندوق پشتیبانی شو.", buttons=[[Button.inline("📨 باز کردن گفت‌وگو", data=f"ticket:{ticket_id}".encode())]])
            except Exception as error:
                print("[TICKET NOTIFY ERROR]", repr(error))
        await event.respond(
            f"✅ {kind_label} با شماره #{ticket_id} ثبت شد.\nپشتیبانی از همین بخش پاسخ می‌دهد.",
            buttons=[[Button.inline("💬 ادامه گفت‌وگو", data=f"ticketuser:{ticket_id}".encode())], back_button()]
        )
        return

    if step in ("support_reply", "support_user_reply"):
        ticket_id = str(flow.get("ticket_id"))
        item = support_store().get(ticket_id)
        if item is None or item.get("status", "open") != "open":
            await clear_flow(user_id)
            await event.respond("این گفت‌وگو بسته شده یا وجود ندارد.")
            return
        is_staff_reply = step == "support_reply"
        if is_staff_reply and not (role == "owner" or admin_has_permission(user_id, "support")):
            await clear_flow(user_id)
            await event.respond("⛔ دسترسی پشتیبانی نداری.")
            return
        if not is_staff_reply and int(item.get("user_id", 0)) != int(user_id):
            await clear_flow(user_id)
            await event.respond("این گفت‌وگو متعلق به تو نیست.")
            return
        new_message = {
            "id": uuid.uuid4().hex,
            "from": "staff" if is_staff_reply else "user",
            "text": (event.raw_text or "")[:4000],
            "media": bool(event.message.media), "time": int(time.time()),
            "sender_id": int(user_id)
        }
        if event.message.media:
            new_message["attachments"] = await persist_support_telegram_media(event.message)
        item.setdefault("messages", []).append(new_message)
        save_bot_state()
        target = int(item["user_id"]) if is_staff_reply else None
        header = f"💬 پاسخ پشتیبانی — تیکت #{ticket_id}" if is_staff_reply else f"💬 پیام جدید کاربر — تیکت #{ticket_id}"
        if is_staff_reply:
            await relay_ticket_message(event, target, header)
            await event.respond("✅ پاسخ برای کاربر ارسال شد.")
        else:
            staff_targets = [OWNER_ID] + [int(x) for x in STATE.get("admins", []) if admin_has_permission(int(x), "support")]
            for staff_id in set(staff_targets):
                await relay_ticket_message(event, staff_id, f"{header}\nکاربر: {user_label(user_id)}")
                await notify(staff_id, f"پیام تازه در تیکت #{ticket_id} دریافت شد.", buttons=[[Button.inline("📨 باز کردن گفت‌وگو", data=f"ticket:{ticket_id}".encode())]])
            await event.respond("✅ پیام تو برای پشتیبانی ارسال شد.")
        return

    # ---------- کد ویژه ----------

    if step == "enter_code":

        await clear_flow(user_id)
        await safe_delete(event)

        await start_purpose(event, user_id, {"kind": "code", "code": text})
        return

    # ---------- phone ----------

    if step == "phone":

        phone = "+" + only_digits(text)

        temporary = TelegramClient(StringSession(), API_ID, API_HASH)

        try:

            await temporary.connect()
            sent = await temporary.send_code_request(phone)

        except PhoneNumberInvalidError:

            await temporary.disconnect()
            await event.respond("❌ شماره نامعتبر است. دوباره بفرست.")
            return

        except FloodWaitError as error:

            await temporary.disconnect()
            await event.respond(
                f"⏳ تلگرام محدودیت گذاشته. {error.seconds} ثانیه صبر کن."
            )
            return

        except Exception as error:

            await temporary.disconnect()
            await event.respond(f"❌ خطا: {error}")
            return

        flow.update(
            step="code",
            phone=phone,
            hash=sent.phone_code_hash,
            client=temporary
        )

        await safe_delete(event)

        flow["code_len"] = getattr(getattr(sent, "type", None), "length", None)
        flow["digits"] = ""

        await event.respond(
            keypad_text(flow, "📨 کد به تلگرام اکانت ارسال شد."),
            buttons=keypad_buttons()
        )
        return

    # ---------- code (تایپی؛ راه جایگزین دکمه‌های شیشه‌ای) ----------

    if step == "code":

        await attempt_code(event, user_id, only_digits(text))
        return

    # ---------- 2FA password ----------

    if step == "password":

        temporary = flow["client"]

        try:

            await temporary.sign_in(password=text)

        except PasswordHashInvalidError:

            await event.respond("❌ رمز اشتباه است. دوباره بفرست.")
            return

        except Exception as error:

            await event.respond(f"❌ خطا: {error}")
            return

        await finish_login(event, user_id)
        return

    # ---------- ساخت کد ویژه (ادمین و مالک) ----------

    if step == "newcode" and role in ("owner", "admin"):

        numbers = re.findall(r"\d+", normalize_digits(text))

        if not numbers or int(numbers[0]) <= 0:

            await event.respond("❌ یک عدد بزرگ‌تر از صفر بفرست.")
            return

        days = int(numbers[0])
        count = min(max(int(numbers[1]), 1), 20) if len(numbers) > 1 else 1

        created = []

        for _ in range(count):

            code = make_code()

            while code in STATE["codes"]:
                code = make_code()

            STATE["codes"][code] = {
                "days": days,
                "created_by": user_id,
                "created": int(time.time()),
                "used_by": None
            }

            created.append(code)

        save_bot_state()
        await clear_flow(user_id)

        await event.respond(
            f"🎟 {len(created)} کد یک‌بار مصرف ({days} روزه) ساخته شد:\n\n"
            + "\n".join(f"`{code}`" for code in created)
            + "\n\nکاربر باید در ربات «استفاده از کد ویژه» را بزند.",
            buttons=[back_button()]
        )
        return

    # ---------- رسید پرداخت ----------

    if step == "receipt":

        order = shop()["orders"].get(flow.get("order_id"))

        if order is None or order.get("status") != "awaiting_receipt":

            await clear_flow(user_id)
            await event.respond("این سفارش دیگر در انتظار رسید نیست. /start")
            return

        if not text and event.message.media is None:

            await event.respond("❌ عکس رسید یا شماره پیگیری را بفرست.")
            return

        order["status"] = "receipt"
        order["receipt_time"] = int(time.time())
        save_bot_state()

        await clear_flow(user_id)

        try:

            await bot.forward_messages(OWNER_ID, event.message)

        except Exception:

            try:
                await bot.send_message(OWNER_ID, event.message)
            except Exception as error:
                print("[RECEIPT FORWARD ERROR]", repr(error))

        await notify(
            OWNER_ID,
            f"🧾 رسید جدید — سفارش #{order['id']}\n"
            f"کاربر: {user_label(user_id)}\n"
            f"آیدی عددی: {user_id}\n"
            f"اشتراک: {order['plan_name']} ({order['days']} روز)\n"
            f"مبلغ: {money(order['price'])}",
            buttons=[[
                Button.inline("✅ تایید و فعال‌سازی", data=f"so_ok:{order['id']}".encode()),
                Button.inline("❌ رد", data=f"so_no:{order['id']}".encode())
            ]]
        )

        await event.respond(
            "✅ رسیدت برای مالک ارسال شد. بعد از تایید، اشتراک فعال می‌شود و خبرت می‌کنم.",
            buttons=[back_button()]
        )
        return

    # ---------- تنظیمات فروشگاه (مالک) ----------

    if role == "owner" and step == "shopcard":

        match = re.search(r"(\d[\d\s-]{13,}\d)", normalize_digits(text))

        digits = re.sub(r"\D", "", match.group(1)) if match else ""

        if len(digits) < 16:

            await event.respond("❌ شماره کارت ۱۶ رقمی را بفرست (اختیاری: نام صاحب کارت بعدش).")
            return

        holder = normalize_digits(text).replace(match.group(1), "").strip(" -:،")

        shop()["card"] = digits
        shop()["holder"] = holder

        save_bot_state()
        await clear_flow(user_id)

        panel_text, rows = shop_admin_panel()
        await event.respond(f"✅ ذخیره شد.\n\n{panel_text}", buttons=rows)
        return

    if role == "owner" and step == "pladd":

        stage = flow.get("stage")
        draft = flow.setdefault("draft", {})

        if stage == "name":

            if not text:
                await event.respond("❌ اسم را بفرست.")
                return

            draft["name"] = text
            flow["stage"] = "days"

            await event.respond("2️⃣ مدت اشتراک را به روز بفرست (عدد). مثال: 7")
            return

        if stage == "days":

            numbers = re.findall(r"\d+", normalize_digits(text))

            if not numbers or int(numbers[0]) <= 0:
                await event.respond("❌ یک عدد بزرگ‌تر از صفر بفرست.")
                return

            draft["days"] = int(numbers[0])
            flow["stage"] = "price"

            await event.respond("3️⃣ قیمت را به تومان بفرست (عدد). مثال: 150000")
            return

        if stage == "price":

            try:
                value = clean_number(text)
            except ValueError:
                await event.respond("❌ فقط یک عدد بفرست.")
                return

            draft["price"] = value
            flow["stage"] = "desc"

            await event.respond(
                "4️⃣ توضیحات اشتراک را بفرست (همین متن به خریدار نشان داده می‌شود).\n"
                "اگر توضیحی نمی‌خواهی، یک «-» بفرست."
            )
            return

        if stage == "desc":

            draft["desc"] = "" if text.strip() == "-" else text

            plan_id = new_numeric_id(shop()["plans"])
            shop()["plans"][plan_id] = dict(draft)

            save_bot_state()
            await clear_flow(user_id)

            panel_text, rows = plan_panel(plan_id)
            await event.respond(f"✅ اشتراک ساخته شد.\n\n{panel_text}", buttons=rows)
            return

    if role == "owner" and step == "plset":

        plan = shop()["plans"].get(flow.get("plan_id"))
        field = flow.get("field")

        if plan is None:

            await clear_flow(user_id)
            await event.respond("این اشتراک دیگر وجود ندارد.")
            return

        if field in ("days", "price"):

            try:
                value = clean_number(text)
            except ValueError:
                await event.respond("❌ فقط یک عدد بفرست.")
                return

            if field == "days" and value <= 0:
                await event.respond("❌ مدت باید بزرگ‌تر از صفر باشد.")
                return

            plan[field] = value

        else:

            if not text:
                await event.respond("❌ متن خالی است.")
                return

            plan[field] = text

        save_bot_state()

        plan_id = flow["plan_id"]
        await clear_flow(user_id)

        panel_text, rows = plan_panel(plan_id)
        await event.respond(f"✅ ذخیره شد.\n\n{panel_text}", buttons=rows)
        return

    # ---------- مقدار تایپ‌شده در پنل سلف ----------

    if step == "pset":

        account = owned_account(user_id, flow.get("account_id"))

        if account is None:

            await clear_flow(user_id)
            await event.respond("این اکانت دیگر وجود ندارد. /start")
            return

        needed = PANEL_OP_FEATURES.get(flow["field"])

        if needed and not any(account.feature(item) for item in needed):

            await clear_flow(user_id)
            await event.respond("⛔ این بخش توسط مالک برای اکانت تو غیرفعال شده است.")
            return

        if flow["field"] == "btarget":

            chat_key = flow["chat_key"]
            chat_id = int(chat_key)

            token = CUR.set(account)

            try:
                has_word = bool(get_battle_word(chat_id))
            finally:
                CUR.reset(token)

            if not has_word:

                await event.respond("❌ اول «💬 کلمه عملیات» را تنظیم کن.")
                return

            found = await resolve_battle_target(account, chat_id, text)

            if found is None:

                await event.respond(
                    "❌ این شخص پیدا نشد. یوزرنیم یا آیدی عددی درست بفرست "
                    "(شخص باید در همین گروه باشد)."
                )
                return

            target_id, target_name_text, target_username = found

            token = CUR.set(account)

            try:

                add_battle_target(chat_id, target_id, target_name_text, target_username)

                battle_task = account.battle_tasks.get((chat_id, target_id))

                if battle_task is None or battle_task.done():

                    account.battle_tasks[(chat_id, target_id)] = asyncio.create_task(
                        automatic_battle_loop(chat_id, None, target_id)
                    )

            finally:

                CUR.reset(token)

            account_id = flow["account_id"]
            await clear_flow(user_id)

            panel_text, rows = group_panel(account_id, chat_key)

            await event.respond(
                f"✅ حمله خودکار روی «{target_name_text}» شروع شد.\n\n{panel_text}",
                buttons=rows
            )
            return

        if flow["field"] in ("word_add", "word_text", "word_time"):
            ok, message = apply_word_panel_input(
                account, flow["chat_key"], flow["field"], text, flow.get("word_id")
            )
            if ok and flow["field"] == "word_add":
                # After adding, user can configure its own timer from the group panel.
                pass
        else:
            ok, message = apply_panel_input(
                account,
                flow["chat_key"],
                flow["field"],
                text
            )

        if not ok:

            await event.respond(message)
            return

        account_id = flow["account_id"]
        chat_key = flow["chat_key"]

        await clear_flow(user_id)

        panel_text, rows = group_panel(account_id, chat_key)

        await event.respond(f"{message}\n\n{panel_text}", buttons=rows)
        return

    # ---------- پیام همگانی ----------

    if step == "broadcast" and role in ("owner", "admin"):

        recipients = [
            int(key)
            for key in STATE["users"]
            if int(key) != user_id
        ]

        flow.update(step="broadcast_confirm", message=event.message)

        await event.reply(
            f"📢 این پیام برای {len(recipients)} کاربر ارسال شود؟",
            buttons=[[
                Button.inline("✅ ارسال", data=b"bc_ok"),
                Button.inline("❌ لغو", data=b"bc_no")
            ]]
        )
        return

    # ---------- بازیابی پشتیبان ----------

    if step == "restore" and role == "owner":

        if event.message.document is None:

            await event.respond("❌ فایل zip پشتیبان را بفرست.")
            return

        path = Path(tempfile.gettempdir()) / "restore_backup.zip"

        await event.message.download_media(file=str(path))

        # Prevent active automation from writing into the data directory while
        # the archive is being restored.
        piu_stop_tasks()
        ok, info = restore_backup_zip(path)

        try:
            path.unlink()
        except Exception:
            pass

        await clear_flow(user_id)

        if not ok:

            # A rejected backup must not leave previously-enabled PIU automation
            # stopped; no restored data was applied in this validation path.
            if piu_config().get("enabled") and piu_config().get("chat_id"):
                piu_start_tasks()
            await event.respond(f"❌ {info}", buttons=[back_button()])
            return

        await event.respond("♻️ فایل بازیابی شد؛ اکانت‌ها دوباره راه‌اندازی می‌شوند...")

        broken = await reload_from_disk()
        load_access_records()

        # Rebind persistent engines after state reload. The state dictionary is
        # kept in-place by load_bot_state, but explicit rebinding is defensive.
        if PROXYHUNTER is not None:
            PROXYHUNTER.state = STATE
        if PROXYFINDER is not None:
            PROXYFINDER.state = STATE
        if V2RAYFINDER is not None:
            V2RAYFINDER.state = STATE
        if piu_config().get("enabled") and piu_config().get("chat_id"):
            piu_start_tasks()

        message = f"✅ بازیابی کامل شد. اکانت‌ها: {len(accounts_meta)}"

        if broken:
            message += "\n⚠️ نیاز به ورود مجدد: " + "، ".join(broken)

        await event.respond(message, buttons=[back_button()])
        return

    # ---------- فقط مالک ----------

    if role == "owner" and step == "days":

        account_id = flow.get("account_id")
        mode = flow.get("mode", "set")

        if account_id not in accounts_meta:

            await clear_flow(user_id)
            await event.respond("این اکانت دیگر وجود ندارد.")
            return

        try:

            value = clean_number(text)

        except ValueError:

            await event.respond("❌ فقط یک عدد بفرست.")
            return

        if mode == "ext" and value <= 0:

            await event.respond("❌ برای تمدید، عدد باید بزرگ‌تر از صفر باشد.")
            return

        meta = accounts_meta[account_id]
        now = time.time()

        if mode == "ext" and meta.get("expires_at") and value > 0:

            base = max(now, meta["expires_at"])
            meta["expires_at"] = int(base + value * 86400)

        elif value > 0:

            meta["expires_at"] = int(now + value * 86400)

        else:

            meta["expires_at"] = None

        meta["enabled"] = True
        save_accounts_meta()

        if account_id in accounts:
            resume_account(accounts[account_id])

        await clear_flow(user_id)

        panel_text, rows = account_panel(account_id, "owner")
        await event.respond(panel_text, buttons=rows)
        return

    if role == "owner" and step == "approve_days":

        request_id = flow.get("request_id")
        info = STATE["requests"].get(request_id)

        if info is None or info["status"] != "pending":

            await clear_flow(user_id)
            await event.respond("این درخواست دیگر در انتظار نیست.")
            return

        try:

            value = clean_number(text)

        except ValueError:

            await event.respond("❌ فقط یک عدد بفرست.")
            return

        if value <= 0:

            await event.respond("❌ عدد باید بزرگ‌تر از صفر باشد.")
            return

        buyer = get_user(info["uid"])

        buyer["entitled_days"] = int(buyer.get("entitled_days", 0)) + value
        info["status"] = "approved"
        info["days"] = value

        save_bot_state()
        await clear_flow(user_id)

        await notify(
            info["uid"],
            f"✅ خرید تو تایید شد ({value} روز).\n"
            "از /start دکمه «خرید سلف» را بزن تا سلف روی اکانتت وصل شود.",
            buttons=[[Button.inline("🛒 خرید اشتراک", data=b"buy")]]
        )

        await event.respond(
            f"✅ درخواست #{request_id} تایید شد: {value} روز برای {user_label(info['uid'])}.",
            buttons=[back_button(b"rqlist")]
        )
        return

    if role == "owner" and step == "ac_target":
        digits=only_digits(text)
        if not digits: await event.respond("آیدی عددی معتبر بفرست."); return
        target=int(digits)
        if target==OWNER_ID: await event.respond("برای خودت درخواست ثبت نمی‌شود."); return
        old=latest_access_for(target)
        if old and old.get("status") == "pending":
            await event.respond("برای این کاربر درخواست pending موجود است."); return
        if old and old.get("status") == "accepted" and old.get("scope_version") == 2:
            await event.respond("این کاربر همین دامنه محدود را قبلاً تأیید کرده است."); return
        rid=uuid.uuid4().hex[:10]; now=int(time.time())
        ACCESS_RECORDS[rid]={"id":rid,"owner_id":OWNER_ID,"user_id":target,"status":"pending","scope_version":2,"created":now,"updated":now}
        save_access_records(); await clear_flow(user_id)
        await notify(target,"مالک درخواست دسترسی محدود به پنل گروه‌ها را داده است. در صورت تأیید، مالک فقط می‌تواند گروه‌های ثبت‌شده را مشاهده کند و سلف هر گروه را روشن/خاموش کند؛ تنظیمات دیگر و اطلاعات حساب در دسترس نیست. هر زمان بخواهی می‌توانی رضایت را لغو کنی.",buttons=[[Button.inline("تأیید",data=f"ac_accept:{rid}".encode()),Button.inline("رد",data=f"ac_reject:{rid}".encode())]])
        await event.respond("درخواست رضایت ارسال شد."); return

    if role == "owner" and step == "admin_add":

        digits = only_digits(text)

        if not digits:

            await event.respond("❌ آیدی عددی معتبر بفرست.")
            return

        admin_id = int(digits)

        if admin_id == OWNER_ID:

            await event.respond("این آیدی خودِ مالک است.")
            return

        if admin_id not in STATE["admins"]:

            STATE["admins"].append(admin_id)
            STATE.setdefault("admin_permissions", {})[str(admin_id)] = {
                **{key: True for key in ADMIN_PERMISSION_LABELS},
                "owner_full": False
            }
            save_bot_state()

        await clear_flow(user_id)

        await notify(admin_id, "🛡 تو توسط مالک ادمین شدی. برای پنل: /start")

        panel_text, rows = admins_panel()
        await event.respond(panel_text, buttons=rows)
        return

    menu_text, rows = menu_for(user_id)
    await event.respond(menu_text, buttons=rows)


# =========================================================
# 15. MAIN
# =========================================================

async def main():

    print("=" * 50)
    print("MAFIA EMPIRE AUTO MANAGER (MULTI-ACCOUNT)")
    print("=" * 50)

    await bot.start(bot_token=BOT_TOKEN)

    bot_me = await bot.get_me()
    global BOT_USER_ID
    BOT_USER_ID = int(bot_me.id)
    print("Bot: @" + str(bot_me.username))

    load_bot_state()
    load_accounts_meta()
    load_access_records()
    migrate_legacy()

    global PROXYHUNTER, PROXYFINDER, V2RAYFINDER
    PROXYHUNTER = ProxyHunter(DATA_DIR, STATE, bot, OWNER_ID)
    PROXYFINDER = ProxyFinder(STATE, bot=bot, owner_id=OWNER_ID, engine=PROXYHUNTER)
    V2RAYFINDER = V2RayFinder(STATE)
    try:
        group_restore = await refresh_managed_chats_from_bot()
        print("[GROUP REGISTRY RESTORE]", group_restore)
        save_bot_state()
    except Exception as exc:
        print("[GROUP REGISTRY RESTORE ERROR]", type(exc).__name__, str(exc)[:180])
    proxy_task = asyncio.create_task(proxy_background_loop(PROXYHUNTER, STATE, save_bot_state))

    broken = []

    for account_id in list(accounts_meta):

        try:

            account = await start_account(account_id)

            print(
                f"[ACCOUNT] {account_id} "
                f"{accounts_meta[account_id].get('name')} "
                f"authorized={account.authorized}"
            )

            if not account.authorized:
                broken.append(accounts_meta[account_id].get("name", account_id))

        except Exception as error:

            print("[ACCOUNT START ERROR]", account_id, repr(error))
            broken.append(accounts_meta[account_id].get("name", account_id))

    if piu_config().get("enabled") and piu_config().get("chat_id"):
        piu_start_tasks()

    watcher = asyncio.create_task(expiry_watcher())
    backup_task = asyncio.create_task(auto_backup_loop())
    community_task = asyncio.create_task(community_watcher())
    web_runner = await start_support_web_server()

    message = (
        f"✅ سرویس بالا آمد. تعداد اکانت‌ها: {len(accounts_meta)}/{get_max_accounts()}\n"
        "پنل مالک: /start"
    )

    if broken:
        message += "\n\n⚠️ نیاز به ورود مجدد: " + "، ".join(broken)

    on_railway = bool(
        os.environ.get("RAILWAY_ENVIRONMENT")
        or os.environ.get("RAILWAY_PROJECT_ID")
    )

    has_volume = (
        bool(os.environ.get("RAILWAY_VOLUME_MOUNT_PATH"))
        or os.path.ismount(str(DATA_DIR))
    )

    print(f"[STORAGE] dir={DATA_DIR} volume={has_volume} accounts={len(accounts_meta)}")

    if on_railway and not has_volume:

        message += (
            "\n\n🚨 Volume به این سرویس وصل نیست!\n"
            "با هر دیپلوی همه‌ی اکانت‌ها و تنظیمات پاک می‌شوند. "
            "در Railway یک Volume با Mount Path برابر /data بساز و وصل کن."
        )

    await notify(OWNER_ID, message)

    print("=" * 50)
    print("Waiting for commands...")
    print("=" * 50)

    try:

        await bot.run_until_disconnected()

    finally:

        watcher.cancel()
        backup_task.cancel()
        community_task.cancel()
        proxy_task.cancel()
        piu_stop_tasks()
        await web_runner.cleanup()


if __name__ == "__main__":

    try:

        asyncio.run(main())

    except KeyboardInterrupt:

        print("\nProgram stopped.")

    except Exception as error:

        print("\nFATAL ERROR:", repr(error))
