# -*- coding: utf-8 -*-
"""Clean standalone Telegram automation bot: Piu Piu, Proxy Finder, Config Finder, ServiceWatch.
Only the four requested tools are included; unrelated game and commerce modules are excluded.
"""
import asyncio, base64, hashlib, html, ipaddress, json, os, random, re, secrets, socket, sqlite3, time, urllib.parse, uuid
import io, shutil, tempfile, zipfile, mimetypes, tarfile

try:
    import fcntl
except ImportError:  # Windows development environment
    fcntl = None
from datetime import datetime, timezone
from pathlib import Path
from zoneinfo import ZoneInfo
from html.parser import HTMLParser
from telethon import TelegramClient, events, Button, functions, utils
from telethon.sessions import StringSession
from telethon.errors import (
    FloodWaitError, PhoneNumberInvalidError, PhoneCodeInvalidError,
    PhoneCodeExpiredError, SessionPasswordNeededError,
)
from cryptography.fernet import Fernet
import aiohttp


# ==================== تنظیمات اصلی ربات ====================
# مقادیر شخصی خودت را فقط در همین قسمت وارد کن.
# نکته امنیتی: اگر مخزن GitHub عمومی باشد، این اطلاعات برای همه قابل مشاهده است.

API_ID = 36006348                      # عدد API ID از my.telegram.org
API_HASH = "caa664949252baecd0b18ce3bf589b91"                       # API HASH از my.telegram.org
BOT_TOKEN = "9077647903:AAHJXJcZbTUotjnkoATYB-4uVb6f6FsVcJA"                      # توکن ربات از @BotFather
OWNER_ID = 6646045908                       # آیدی عددی اکانت مالک تلگرام
SESSION_KEY = "IBdqwaPSDexzliykGR76Jw0WRqVmaYwm-2aCsKGsL0c="  # کلید Fernet
DATA_DIR = Path("/data")            # مسیر Volume در Railway؛ باید Volume روی همین مسیر وصل شود

# ===========================================================

try:
    from PIL import Image, ImageDraw, ImageFont
except Exception:
    Image = ImageDraw = ImageFont = None

try:
    import pytesseract
except Exception:
    pytesseract = None

try:
    import yaml
except Exception:
    yaml = None

try:
    from pyzbar.pyzbar import decode as decode_qr
except Exception:
    decode_qr = None

try:
    from dotenv import load_dotenv
    load_dotenv()
except Exception:
    pass


DEFAULT_PROXY_CONFIG = {
    "enabled": True,
    "notify": True,
    "interval": 300,
    "sources": [],
    "publish_enabled": False,
    "publish_interval": 600,
    "publish_mode": "owner_only",
    "publish_targets": [],
    "owner_destination": {},
    "last_publish": 0,
    "last_scan": 0,
    "auto_discovery": False,
    "auto_discovery_confirmed": False,
    "auto_discovery_interval": 21600,
    "last_discovery": 0,
    "managed_chats": {},
    "group_timezone": "Asia/Tehran",
    "activity_pause_below": 20,
    "activity_resume_at": 50,
}


PUBLISH_MODE_LABELS = {
    "owner_only": "فقط پیوی مالک",
    "groups_only": "فقط گروه‌های انتخاب‌شده",
    "channels_only": "فقط کانال‌های انتخاب‌شده",
    "owner_groups_only": "فقط گروه‌های مالک/مدیریت‌شده",
    "owner_groups_and_owner": "گروه‌های مالک/مدیریت‌شده + پیوی مالک",
    "groups_and_owner": "گروه‌ها + پیوی مالک",
    "channels_and_owner": "کانال‌ها + پیوی مالک",
    "groups_channels": "گروه‌ها و کانال‌ها",
    "all_selected": "همه مقصدهای انتخاب‌شده + پیوی مالک",
}

PUBLISH_MODE_ALIASES = {
    "owner": "owner_only",
    "targets": "groups_channels",
    "both": "all_selected",
    "groups": "groups_only",
    "channels": "channels_only",
}


def normalize_publish_mode(value):
    value = PUBLISH_MODE_ALIASES.get(str(value or "").strip().lower(), str(value or "").strip().lower())
    return value if value in PUBLISH_MODE_LABELS else "owner_only"


def ensure_destination_row(cfg, peer_id, title="", kind="group", owner_managed=False, owner_private=False):
    """Return a normalized, persistent configuration row for one destination."""
    peer_id = int(peer_id)
    registry = cfg.setdefault("managed_chats", {})
    if owner_private:
        row = cfg.setdefault("owner_destination", {})
    else:
        row = registry.setdefault(str(peer_id), {})
    defaults = {
        "peer_id": peer_id,
        "title": str(title or ("پیوی مالک" if owner_private else peer_id))[:100],
        "kind": "private" if owner_private else ("channel" if kind == "channel" else "group"),
        "owner_managed": bool(owner_managed),
        "enabled": True,
        "publish_proxy_config": True,
        "publish_status": True,
        "interval_seconds": int(cfg.get("publish_interval", 900) or 900),
        "status_interval_seconds": int(cfg.get("status_publish_interval", 900) or 900),
        "schedule_mode": "always",
        "start_time": "00:00",
        "end_time": "23:59",
        "timezone": str(cfg.get("group_timezone", "Europe/Berlin") or "Europe/Berlin"),
        "last_publish": 0,
        "last_status_publish": 0,
        "last_status_fingerprint": "",
        "published_config_keys": [],
        "published_proxy_keys": [],
        "pin_messages": False,
    }
    for key, value in defaults.items():
        row.setdefault(key, value.copy() if isinstance(value, list) else value)
    row["peer_id"] = peer_id
    if title:
        row["title"] = str(title)[:100]
    if not owner_private and kind in ("group", "channel"):
        row["kind"] = kind
    row["owner_managed"] = bool(row.get("owner_managed", owner_managed))
    row["enabled"] = bool(row.get("enabled", True))
    legacy_proxy_config = bool(row.get("publish_proxy_config", True))
    row.setdefault("publish_configs", legacy_proxy_config)
    row.setdefault("publish_proxies", legacy_proxy_config)
    row["publish_configs"] = bool(row.get("publish_configs", legacy_proxy_config))
    row["publish_proxies"] = bool(row.get("publish_proxies", legacy_proxy_config))
    row["publish_proxy_config"] = bool(row["publish_configs"] or row["publish_proxies"])
    row["publish_status"] = bool(row.get("publish_status", True))
    row["pin_messages"] = bool(row.get("pin_messages", False))
    row["interval_seconds"] = max(300, min(86400, int(row.get("interval_seconds", 900) or 900)))
    row["status_interval_seconds"] = max(300, min(86400, int(row.get("status_interval_seconds", 900) or 900)))
    row["schedule_mode"] = "window" if row.get("schedule_mode") == "window" else "always"
    row["published_config_keys"] = list(row.get("published_config_keys", []))[-1000:]
    row["published_proxy_keys"] = list(row.get("published_proxy_keys", []))[-1000:]
    row["timezone"] = str(row.get("timezone") or cfg.get("group_timezone") or "Europe/Berlin")[:80]
    return row


def destination_mode_allows(mode, row, owner_private=False):
    mode = normalize_publish_mode(mode)
    if owner_private:
        return mode in ("owner_only", "owner_groups_and_owner", "groups_and_owner", "channels_and_owner", "all_selected")
    kind = row.get("kind", "group")
    if mode == "owner_only":
        return False
    if mode == "groups_only":
        return kind == "group"
    if mode == "channels_only":
        return kind == "channel"
    if mode == "owner_groups_only":
        return kind == "group" and bool(row.get("owner_managed"))
    if mode == "owner_groups_and_owner":
        return kind == "group" and bool(row.get("owner_managed"))
    if mode == "groups_and_owner":
        return kind == "group"
    if mode == "channels_and_owner":
        return kind == "channel"
    if mode in ("groups_channels", "all_selected"):
        return kind in ("group", "channel")
    return False


def destination_is_due(row, purpose, now=None, force=False):
    now = float(time.time() if now is None else now)
    if not row.get("enabled", True):
        return False
    if purpose == "proxy_config":
        if not row.get("publish_proxy_config", True):
            return False
        last = float(row.get("last_publish", 0) or 0)
        interval = int(row.get("interval_seconds", 900) or 900)
    else:
        if not row.get("publish_status", True):
            return False
        last = float(row.get("last_status_publish", 0) or 0)
        interval = int(row.get("status_interval_seconds", 900) or 900)
    if force:
        return True
    if not group_schedule_active(row, now, str(row.get("timezone") or "Europe/Berlin")):
        return False
    return now - last >= max(300, min(86400, interval))


def eligible_publish_destinations(cfg, owner_id, purpose, force=False, now=None):
    """Build destinations only from verified bot membership; monitored sources are read-only."""
    now = float(time.time() if now is None else now)
    mode = normalize_publish_mode(cfg.get("publish_mode", "owner_only"))
    cfg["publish_mode"] = mode
    out = []
    owner_row = ensure_destination_row(cfg, int(owner_id), "پیوی مالک", "private", owner_private=True)
    if destination_mode_allows(mode, owner_row, owner_private=True) and destination_is_due(owner_row, purpose, now, force):
        out.append({"peer_id": int(owner_id), "title": "پیوی مالک", "row": owner_row, "owner_private": True, "may_pin": False})

    inventory = STATE.get("bot_chat_inventory", {}).get("items", [])
    inventory_by_id = {int(x.get("peer_id", 0)): x for x in inventory
                       if isinstance(x, dict) and str(x.get("peer_id", "")).lstrip("-").isdigit()}
    member_ids = globals().get("BOT_MEMBER_CHAT_IDS")
    if not isinstance(member_ids, set):
        member_ids = set()
    # Any chat registered as an extraction source is permanently read-only for publishing.
    source_ids = {int(pid) for pid, row in telegram_source_registry().get("items", {}).items()
                  if isinstance(row, dict) and str(pid).lstrip("-").isdigit()}

    seen = set()
    for target in cfg.get("publish_targets", []):
        try:
            peer_id = int(target.get("peer_id"))
        except (TypeError, ValueError, AttributeError):
            continue
        if peer_id in seen:
            continue
        seen.add(peer_id)
        if peer_id not in member_ids or peer_id in source_ids:
            continue
        if target.get("requires_manual_reenable", False):
            continue
        member_row = inventory_by_id.get(peer_id, {})
        if not member_row.get("membership_verified") or member_row.get("membership_status") != "active":
            continue
        if not member_row.get("can_post", False):
            continue
        kind = target.get("kind", member_row.get("kind", "group"))
        kind = "channel" if kind == "channel" else "group"
        row = ensure_destination_row(
            cfg, peer_id, target.get("title") or str(peer_id), kind,
            bool(target.get("owner_managed", False)), False
        )
        if not row.get("enabled", True):
            continue
        if not destination_mode_allows(mode, row, False):
            continue
        if not destination_is_due(row, purpose, now, force):
            continue
        out.append({"peer_id": peer_id, "title": row.get("title") or str(peer_id), "row": row,
                    "owner_private": False, "may_pin": bool(row.get("pin_messages", False))})
    return out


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
        if len(normalized_targets) >= 1000:
            break
    cfg["publish_targets"] = normalized_targets
    cfg["publish_mode"] = normalize_publish_mode(cfg.get("publish_mode", "owner_only"))
    cfg.setdefault("owner_destination", {})
    for target in cfg.get("publish_targets", []):
        row = ensure_destination_row(
            cfg, target["peer_id"], target.get("title") or str(target["peer_id"]),
            target.get("kind", "group"), bool(target.get("owner_managed", False)), False
        )
        target["kind"] = row["kind"]
        target["owner_managed"] = bool(row.get("owner_managed"))
    cfg["notify"] = bool(cfg.get("notify", True))
    cfg["enabled"] = bool(cfg.get("enabled", True))
    cfg["publish_enabled"] = bool(cfg.get("publish_enabled", False))
    cfg["last_publish"] = float(cfg.get("last_publish", 0) or 0)
    cfg["last_scan"] = float(cfg.get("last_scan", 0) or 0)
    # Older builds defaulted this to True. Require an explicit owner toggle once
    # before any automatic self-session discovery can run after an upgrade.
    if not cfg.get("auto_discovery_confirmed", False):
        cfg["auto_discovery"] = False
        cfg["auto_discovery_confirmed"] = True
    cfg["auto_discovery"] = bool(cfg.get("auto_discovery", False))
    cfg["auto_discovery_interval"] = max(3600, min(86400, int(cfg.get("auto_discovery_interval", 21600) or 21600)))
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


class DuplicatePublishSuppressed(RuntimeError):
    """An identical message was already sent or is being sent to this chat."""


class ProxyHunter:
    """Service health monitor; class name retained for backwards-compatible wiring."""
    def __init__(self, data_dir, state, bot, owner_id):
        self.db_path = data_dir / "servicewatch.sqlite3"
        self.state, self.bot, self.owner_id = state, bot, int(owner_id)
        self.lock = asyncio.Lock()
        # One shared lock prevents scheduled and manual publication runs from overlapping.
        self.publish_lock = asyncio.Lock()
        self.last_publish_send_monotonic = 0.0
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
            con.execute("""CREATE TABLE IF NOT EXISTS outgoing_message_dedupe (
                message_key TEXT PRIMARY KEY,
                peer_id INTEGER NOT NULL,
                claim_id TEXT NOT NULL,
                status TEXT NOT NULL,
                updated_at REAL NOT NULL
            )""")
            con.commit()
        finally:
            con.close()

    def cfg(self):
        return proxy_config(self.state)

    def _reserve_publish_message(self, peer_id, message, dedupe_seconds=300):
        """Atomically reserve an outgoing message so concurrent workers cannot duplicate it."""
        text = str(message or '')
        stable_lines = []
        for line in text.splitlines():
            # Generated timestamps differ between duplicate workers; ignore only timestamp rows.
            if '🕒' in line or re.search(r'20\d{2}-\d{2}-\d{2}\s+\d{2}:\d{2}', line):
                continue
            stable_lines.append(line.rstrip())
        stable_text = '\n'.join(stable_lines).strip()
        message_key = hashlib.sha256(f'{int(peer_id)}\0{stable_text}'.encode('utf-8')).hexdigest()
        claim_id = uuid.uuid4().hex
        now = time.time()
        con = sqlite3.connect(str(self.db_path), timeout=20)
        try:
            con.execute('BEGIN IMMEDIATE')
            existing = con.execute(
                'SELECT status, updated_at FROM outgoing_message_dedupe WHERE message_key=?',
                (message_key,)
            ).fetchone()
            if existing:
                status, updated_at = existing
                age = now - float(updated_at or 0)
                active_window = dedupe_seconds if status == 'sent' else 90
                if age < active_window:
                    con.rollback()
                    return None
                con.execute('DELETE FROM outgoing_message_dedupe WHERE message_key=?', (message_key,))
            con.execute(
                'INSERT INTO outgoing_message_dedupe(message_key,peer_id,claim_id,status,updated_at) VALUES(?,?,?,?,?)',
                (message_key, int(peer_id), claim_id, 'pending', now)
            )
            # Keep the table bounded while retaining a generous duplicate history.
            con.execute('DELETE FROM outgoing_message_dedupe WHERE updated_at < ?', (now - 86400,))
            con.commit()
            return message_key, claim_id
        except Exception:
            con.rollback()
            raise
        finally:
            con.close()

    def _finish_publish_reservation(self, reservation, sent):
        if not reservation:
            return
        message_key, claim_id = reservation
        con = sqlite3.connect(str(self.db_path), timeout=20)
        try:
            if sent:
                con.execute(
                    "UPDATE outgoing_message_dedupe SET status='sent', updated_at=? WHERE message_key=? AND claim_id=?",
                    (time.time(), message_key, claim_id)
                )
            else:
                con.execute(
                    'DELETE FROM outgoing_message_dedupe WHERE message_key=? AND claim_id=?',
                    (message_key, claim_id)
                )
            con.commit()
        finally:
            con.close()

    async def send_publish_message(self, peer_id, message, **kwargs):
        """Send once per destination and suppress identical concurrent/recent publications."""
        cfg = self.cfg()
        paused_until = float(cfg.get("publish_pause_until", 0) or 0)
        if paused_until > time.time():
            raise RuntimeError(f"انتشار تا {int(paused_until - time.time())} ثانیه به‌دلیل محدودیت تلگرام متوقف است.")

        reservation = self._reserve_publish_message(peer_id, message)
        if reservation is None:
            raise DuplicatePublishSuppressed('پیام یکسان قبلاً ارسال شده یا ارسال آن در حال انجام است.')

        spacing = max(2.0, min(8.0, float(cfg.get("send_spacing_seconds", 3) or 3)))
        wait = spacing - (time.monotonic() - self.last_publish_send_monotonic)
        try:
            if wait > 0:
                await asyncio.sleep(wait)
            result = await self.bot.send_message(peer_id, message, **kwargs)
            self.last_publish_send_monotonic = time.monotonic()
            self._finish_publish_reservation(reservation, sent=True)
            return result
        except FloodWaitError as exc:
            self._finish_publish_reservation(reservation, sent=False)
            seconds = max(60, int(getattr(exc, "seconds", 60) or 60))
            cfg["publish_pause_until"] = time.time() + seconds + 5
            self.state["servicewatch"] = cfg
            raise
        except BaseException:
            self._finish_publish_reservation(reservation, sent=False)
            raise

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
        owner_pause = owner_api_pause_remaining()
        if owner_pause > 0:
            return {"added": 0, "found": 0, "websites": 0, "telegram": 0,
                    "reason": "owner_flood_wait", "retry_after": owner_pause}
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
        search_client = get_owner_user_client()
        for query in telegram_queries:
            if search_client is None:
                break
            try:
                result = await asyncio.wait_for(
                    search_client(functions.contacts.SearchRequest(q=query, limit=50)), timeout=20
                )
            except Exception as exc:
                if isinstance(exc, FloodWaitError) or "FloodWait" in type(exc).__name__:
                    seconds = record_owner_floodwait(exc, "servicewatch_discovery")
                    return {"added": 0, "found": len(discovered), "websites": 0,
                            "telegram": 0, "reason": "owner_flood_wait", "retry_after": seconds}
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
            await asyncio.sleep(2.0)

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
            headers = {"User-Agent": "PiuPiu-ServiceWatch/1.0"}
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
        cfg = self.cfg()
        now = time.time()
        await refresh_bot_chat_inventory(force=False)
        paused_until = float(cfg.get("publish_pause_until", 0) or 0)
        if paused_until > now:
            return {"sent": 0, "failed": 0, "pinned": 0, "reason": "flood_wait_pause",
                    "retry_after": int(paused_until - now)}

        destinations = eligible_publish_destinations(cfg, self.owner_id, "proxy_config", force=force, now=now)
        if not destinations:
            any_enabled = bool(cfg.get("publish_targets")) or bool(cfg.get("owner_destination", {}).get("enabled", True))
            return {"sent": 0, "failed": 0, "pinned": 0,
                    "reason": "not_due" if any_enabled else "no_destinations"}

        # Load / refresh a bounded pool once. Destination history is independent,
        # so a later destination can receive the same item without duplicating it
        # in a destination that already received it.
        config_pool = []
        if V2RAYFINDER is not None:
            config_pool = [x for x in V2RAYFINDER.cfg().get("results", []) if x.get("status") == "TCP_OK"]
            config_pool.sort(key=lambda x: float(x.get("latency_ms") or 10**9))
            if not config_pool:
                try:
                    await V2RAYFINDER.scan()
                    config_pool = [x for x in V2RAYFINDER.cfg().get("results", []) if x.get("status") == "TCP_OK"]
                    config_pool.sort(key=lambda x: float(x.get("latency_ms") or 10**9))
                except Exception as exc:
                    print("[V2RAY PUBLISH SCAN ERROR]", type(exc).__name__, str(exc)[:180])

        proxy_pool, proxy_info = ([], {"tested": 0})
        if PROXYFINDER is not None:
            proxy_pool, proxy_info = await PROXYFINDER.retest_best(10, exclude_published=False)
            if proxy_info.get("busy"):
                return {"sent": 0, "failed": 0, "pinned": 0, "reason": "proxy_test_busy"}
        proxy_tested = int(proxy_info.get("tested", 0))

        try:
            timezone_name = str(cfg.get("group_timezone") or "Europe/Berlin")
            stamp = datetime.now(ZoneInfo(timezone_name)).strftime("%Y-%m-%d  %H:%M")
        except Exception:
            stamp = datetime.now().strftime("%Y-%m-%d  %H:%M")

        footer_cfg = cfg.setdefault("publish_footer", {})
        footer_cfg.setdefault("bot_enabled", True)
        footer_cfg.setdefault("owner_enabled", True)
        footer_cfg.setdefault("extra_ids", [])
        footer_parts = []
        if footer_cfg.get("bot_enabled", True):
            try:
                bot_me = await self.bot.get_me()
                bot_tag = "@" + str(bot_me.username) if getattr(bot_me, "username", None) else "بات"
                footer_parts.append("🤖 " + html.escape(bot_tag))
            except Exception:
                footer_parts.append("🤖 ServiceWatch Bot")
        if footer_cfg.get("owner_enabled", True):
            footer_parts.append("👑 مالک: " + html.escape(str(self.owner_id)))
        for entry in footer_cfg.get("extra_ids", [])[:15]:
            if isinstance(entry, dict) and entry.get("enabled", True) and str(entry.get("value", "")).strip():
                footer_parts.append("👤 " + html.escape(str(entry["value"]).strip()))
        footer = "\n\n━━━━━━━━━━━━━━━━━━━━━━\n" + "\n".join(footer_parts) if footer_parts else ""

        sent = failed = pinned = chunks_sent = config_count = proxy_count = 0
        errors = []
        for destination in destinations:
            peer_id = int(destination["peer_id"])
            title = str(destination.get("title") or peer_id)
            row = destination["row"]
            delivered_any = False
            duplicate_suppressed = False
            paused = False

            seen_config = set(row.get("published_config_keys", []))
            seen_proxy = set(row.get("published_proxy_keys", []))
            config_items = [x for x in config_pool if str(x.get("fingerprint") or hashlib.sha256(str(x.get("uri", "")).encode()).hexdigest()) not in seen_config][:10]
            proxy_items = [x for x in proxy_pool if PROXYFINDER.fingerprint(x) not in seen_proxy][:10] if PROXYFINDER else []
            if not row.get("publish_configs", True):
                config_items = []
            if not row.get("publish_proxies", True):
                proxy_items = []
            if not config_items and not proxy_items:
                continue

            # Create per-message copy tokens, so buttons from old messages never
            # accidentally point at a different destination's newest config batch.
            config_buttons = []
            config_lines = [
                "╭━━━━━━━━━━━━━━━━━━━━━━╮", "      🚀 <b>V2RAY CONFIGS</b>",
                "   <b>کانفیگ‌های تازهٔ این مقصد</b>", "╰━━━━━━━━━━━━━━━━━━━━━━╯",
                f"🕒 <code>{stamp}</code>", f"🟢 تعداد پاسخ‌گوی TCP: <b>{len(config_items)}</b>",
                "━━━━━━━━━━━━━━━━━━━━━━", ""
            ]
            included_config = []
            token = uuid.uuid4().hex[:16]
            for index, item in enumerate(config_items, 1):
                uri = str(item.get("uri") or "").strip()
                key = str(item.get("fingerprint") or hashlib.sha256(uri.encode()).hexdigest())
                if not uri:
                    continue
                label = html.escape(str(item.get("label") or f"کانفیگ {index}")[:55])
                scheme = html.escape(str(item.get("scheme") or uri.split(":", 1)[0]).upper())
                ping = float(item.get("latency_ms") or 0)
                candidate_lines = [
                    f"<b>◆ {index:02d} · {scheme}</b> · ⚡ <b>{ping:.1f} ms</b>",
                    f"🏷 {label}",
                    "📋 برای دریافت لینک، دکمهٔ کپی را بزن.", ""
                ]
                if len("\n".join(config_lines + candidate_lines)) > 3450:
                    break
                config_lines.extend(candidate_lines)
                included_config.append((item, key))
                config_buttons.append([Button.inline(f"📥 نمایش کانفیگ {index:02d} در همین گروه", data=f"v2ray_copy_one:{token}:{len(included_config)-1}".encode())])
            if included_config:
                config_lines.extend(["━━━━━━━━━━━━━━━━━━━━━━", "<i>TCP_OK فقط پاسخ‌گویی پورت را نشان می‌دهد و تضمین امنیت یا اتصال کامل نیست.</i>"])
                config_lines.append(f"\n🏷 مقصد: {html.escape(title)}")
                config_lines.append(footer)
                config_lines.append("\n<i>لینک‌های اصلی فقط با دکمهٔ کپی برای مالک ارسال می‌شوند.</i>")
                cache = V2RAYFINDER.cfg().setdefault("copy_cache", {})
                cache[token] = {"items": [str(x[0].get("uri") or "") for x in included_config],
                                "created": int(time.time()), "peer_id": int(peer_id),
                                "destination_title": str(title)[:100]}
                for old_token, old_row in list(cache.items()):
                    if int(old_row.get("created", 0) or 0) < time.time() - 7 * 86400:
                        cache.pop(old_token, None)
                config_buttons.append([Button.inline("📥 نمایش همه کانفیگ‌ها در همین گروه", data=f"v2ray_copy_all:{token}".encode())])
                try:
                    await self.send_publish_message(peer_id, "\n".join(config_lines), buttons=config_buttons,
                                                    parse_mode="html", link_preview=False)
                    delivered_any = True
                    chunks_sent += 1
                    config_count += len(included_config)
                    row["published_config_keys"] = (list(row.get("published_config_keys", [])) + [x[1] for x in included_config])[-1000:]
                    row["last_config_publish"] = now
                except DuplicatePublishSuppressed:
                    duplicate_suppressed = True
                    print("[PUBLISH DEDUPE] config already sent", peer_id, title)
                except FloodWaitError as exc:
                    paused = True
                    errors.append({"peer_id": peer_id, "kind": "config", "error": f"FloodWait {getattr(exc, 'seconds', '?')}s"})
                except Exception as exc:
                    errors.append({"peer_id": peer_id, "kind": "config", "error": f"{type(exc).__name__}: {str(exc)[:120]}"})
                    print("[PUBLISH CONFIG ERROR]", peer_id, title, type(exc).__name__, str(exc)[:180])

            if not paused and proxy_items:
                proxy_lines = [
                    "╭━━━━━━━━━━━━━━━━━━━━━━╮", "      🌐 <b>TELEGRAM PROXIES</b>",
                    "   <b>پروکسی‌های منتخب تلگرام</b>", "╰━━━━━━━━━━━━━━━━━━━━━━╯",
                    f"🕒 <code>{stamp}</code>", f"🧪 موارد بررسی‌شده: <b>{proxy_tested}</b>",
                    "━━━━━━━━━━━━━━━━━━━━━━", ""
                ]
                proxy_buttons = []
                included_proxy = []
                for index, item in enumerate(proxy_items, 1):
                    host = html.escape(str(item.get("host") or "—"))
                    port = int(item.get("port", 0) or 0)
                    kind = html.escape(str(item.get("type") or "PROXY"))
                    ping = float(item.get("latency_ms", 0) or 0)
                    link = self._proxy_connection_link(item)
                    lines = [f"<b>◆ {index:02d} · {kind}</b>", f"<code>{host}:{port}</code> · ⚡ <b>{ping:.1f} ms</b>"]
                    if item.get("type") == "MTProto":
                        lines.append("🔐 Secret: <code>" + html.escape(str(item.get("secret") or "—")) + "</code>")
                    else:
                        if item.get("username"):
                            lines.append("👤 User: <code>" + html.escape(str(item.get("username"))) + "</code>")
                        if item.get("password"):
                            lines.append("🔐 Pass: <code>" + html.escape(str(item.get("password"))) + "</code>")
                    lines.append(f'↗️ <a href="{html.escape(link, quote=True)}">اتصال به پروکسی</a>')
                    lines.append("")
                    if len("\n".join(proxy_lines + lines)) > 3450:
                        break
                    proxy_lines.extend(lines)
                    included_proxy.append(item)
                    if PROXYFINDER.cfg().get("connect_links_enabled", True):
                        proxy_buttons.append([Button.url(f"🔗 اتصال در تلگرام {index:02d}", link)])
                if included_proxy:
                    proxy_lines.extend([
                        "━━━━━━━━━━━━━━━━━━━━━━",
                        "<i>نتیجه بر اساس دسترسی TCP و زمان پاسخ مرتب شده است.</i>",
                        "<i>با لمس دکمه اتصال، صفحهٔ رسمی اتصال تلگرام باز می‌شود؛ تأیید نهایی را خود کاربر انجام می‌دهد.</i>",
                    ])
                    proxy_lines.append(f"\n🏷 مقصد: {html.escape(title)}")
                    proxy_lines.append(footer)
                    try:
                        sent_proxy = await self.send_publish_message(peer_id, "\n".join(proxy_lines),
                            buttons=proxy_buttons or None, parse_mode="html", link_preview=False)
                        delivered_any = True
                        chunks_sent += 1
                        proxy_count += len(included_proxy)
                        keys = [PROXYFINDER.fingerprint(x) for x in included_proxy]
                        row["published_proxy_keys"] = (list(row.get("published_proxy_keys", [])) + keys)[-1000:]
                        row["last_proxy_publish"] = now
                        if destination.get("may_pin") and sent_proxy is not None:
                            try:
                                await self.bot.pin_message(peer_id, sent_proxy, notify=False)
                                pinned += 1
                            except FloodWaitError as exc:
                                seconds = max(60, int(getattr(exc, "seconds", 60) or 60))
                                cfg["publish_pause_until"] = time.time() + seconds + 5
                                paused = True
                                errors.append({"peer_id": peer_id, "kind": "pin", "error": f"FloodWait {seconds}s"})
                            except Exception as exc:
                                print("[PUBLISH PIN SKIPPED]", peer_id, type(exc).__name__, str(exc)[:140])
                    except DuplicatePublishSuppressed:
                        duplicate_suppressed = True
                        print("[PUBLISH DEDUPE] proxy already sent", peer_id, title)
                    except FloodWaitError as exc:
                        paused = True
                        errors.append({"peer_id": peer_id, "kind": "proxy", "error": f"FloodWait {getattr(exc, 'seconds', '?')}s"})
                    except Exception as exc:
                        if _is_permission_or_membership_error(exc):
                            mark_bot_chat_unpublishable(peer_id, type(exc).__name__)
                        errors.append({"peer_id": peer_id, "kind": "proxy", "error": f"{type(exc).__name__}: {str(exc)[:120]}"})
                        print("[PUBLISH PROXY ERROR]", peer_id, title, type(exc).__name__, str(exc)[:180])

            if delivered_any:
                row["last_publish"] = now
                sent += 1
            elif not duplicate_suppressed:
                failed += 1
            if paused:
                break

        self.state["servicewatch"] = cfg
        if sent:
            save_state()
        return {"sent": sent, "failed": failed, "pinned": pinned, "chunks": chunks_sent,
                "configs_included": config_count, "proxy_tested": proxy_tested,
                "proxies_included": proxy_count, "destinations_due": len(destinations),
                "reason": "flood_wait_pause" if paused else (None if sent else "no_new_items"),
                "errors": errors[:15]}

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


def _time_value(value):
    try:
        hour, minute = str(value).strip().split(":", 1)
        hour, minute = int(hour), int(minute)
        if not (0 <= hour <= 23 and 0 <= minute <= 59):
            return None
        return hour * 60 + minute
    except Exception:
        return None


def group_schedule_active(row, now=None, timezone_name=None):
    if row.get("schedule_mode", "always") == "always":
        return True
    timezone_name = str(timezone_name or row.get("timezone") or "Europe/Berlin")
    stamp = time.time() if now is None else float(now)
    try:
        local_now = datetime.fromtimestamp(stamp, ZoneInfo(timezone_name))
    except Exception:
        local_now = datetime.fromtimestamp(stamp)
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


PROXY_FINDER_QUERIES = (
    "mtproto proxy", "telegram proxy", "socks5 proxy", "proxy list",
    "free mtproto", "public mtproto proxy", "telegram mtproxy", "mtproxy list",
    "working telegram proxy", "telegram proxies", "socks5 list", "public socks5",
    "proxy channel", "telegram proxy channel", "mtproxy channel", "socks5 channel",
    "پروکسی تلگرام", "پروکسی MTProto", "فهرست پروکسی", "پروکسی رایگان تلگرام",
    "کانال پروکسی تلگرام", "کانال MTProto", "کانال پروکسی فعال", "پروکسی فعال",
    "لیست MTProto", "پروکسی socks5",
)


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
        cfg.setdefault("auto_scan_enabled", False)
        cfg.setdefault("scan_interval", 3600)
        cfg.setdefault("last_error", "")
        cfg.setdefault("publish_enabled", False)
        cfg.setdefault("publish_interval", 900)
        cfg.setdefault("auto_connect_enabled", False)  # legacy key; no silent account connection is performed
        cfg.setdefault("connect_links_enabled", True)
        cfg.setdefault("last_publish", 0)
        cfg["auto_scan_enabled"] = bool(cfg.get("auto_scan_enabled", False))
        cfg["scan_interval"] = max(1800, min(86400, int(cfg.get("scan_interval", 3600) or 3600)))
        cfg["publish_interval"] = max(300, min(86400, int(cfg.get("publish_interval", 900) or 900)))
        cfg["publish_enabled"] = bool(cfg.get("publish_enabled", False))
        cfg["last_publish"] = float(cfg.get("last_publish", 0) or 0)
        cfg["results"] = cfg["results"][:2000]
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
        cfg["published_keys"] = keys[-500:]

    @staticmethod
    def _extract(text):
        """Extract common Telegram proxy representations from captions, text, and OCR output."""
        text = html.unescape(str(text or "")).replace("\\/", "/")
        if not re.search(r"(?:t\.me/proxy|tg://(?:proxy|socks)|(?:socks5|socks|mtproto)://)", text, re.I) and len(text.strip()) < 2_000_000:
            compact_b64 = re.sub(r"\s+", "", text)
            if re.fullmatch(r"[A-Za-z0-9_+/=-]{80,}", compact_b64):
                try:
                    decoded_b64 = base64.urlsafe_b64decode(compact_b64 + "=" * ((4 - len(compact_b64) % 4) % 4)).decode("utf-8", "ignore")
                    if re.search(r"(?:t\.me/proxy|tg://(?:proxy|socks)|(?:socks5|socks|mtproto)://)", decoded_b64, re.I):
                        text += "\n" + decoded_b64
                except Exception:
                    pass
        candidates = []
        patterns = (
            r'(?:https?://)?t\.me/proxy\?[^\s<>"\']+',
            r'tg://(?:proxy|socks)\?[^\s<>"\']+',
            r'(?:socks5|socks|mtproto)://[^\s<>"\']+',
        )
        for pattern in patterns:
            candidates.extend(re.findall(pattern, text, flags=re.I))

        parsed = []
        def add(kind, host, port, secret="", username="", password=""):
            try:
                host = str(host or "").strip().strip("[]")
                port = int(port or 0)
                if not host or not (1 <= port <= 65535) or len(host) > 253:
                    return
                parsed.append({"type": kind, "host": host, "port": port,
                               "secret": str(secret or ""), "username": str(username or ""),
                               "password": str(password or ""), "source": "telegram"})
            except Exception:
                return

        for raw in candidates:
            raw = raw.strip(".,;)]}>\r\n\t،؛")
            try:
                if raw.startswith("t.me/proxy"):
                    raw = "https://" + raw
                u = urllib.parse.urlsplit(raw)
                scheme = (u.scheme or "").lower()
                if "t.me/proxy" in raw or scheme in ("http", "https") and u.netloc.lower() == "t.me":
                    q = urllib.parse.parse_qs(u.query)
                    add("MTProto", q.get("server", [""])[0], q.get("port", [0])[0], q.get("secret", [""])[0])
                elif scheme == "tg" and u.netloc.lower() == "proxy":
                    q = urllib.parse.parse_qs(u.query)
                    add("MTProto", q.get("server", [""])[0], q.get("port", [0])[0], q.get("secret", [""])[0])
                elif scheme == "tg" and u.netloc.lower() == "socks":
                    q = urllib.parse.parse_qs(u.query)
                    add("SOCKS5", q.get("server", [""])[0], q.get("port", [0])[0],
                        username=q.get("user", [""])[0], password=q.get("pass", [""])[0])
                elif scheme in ("socks5", "socks"):
                    add("SOCKS5", u.hostname or "", u.port or 0,
                        username=urllib.parse.unquote(u.username or ""),
                        password=urllib.parse.unquote(u.password or ""))
                elif scheme == "mtproto":
                    add("MTProto", u.hostname or "", u.port or 0,
                        urllib.parse.parse_qs(u.query).get("secret", [""])[0])
            except Exception:
                continue

        # Labelled plain-text layouts: Server / Host / IP + Port + Secret, including
        # Persian labels and formats where the fields are on separate lines.
        host_re = r'(?:(?:\d{1,3}\.){3}\d{1,3}|(?:[A-Za-z0-9](?:[A-Za-z0-9-]{0,61}[A-Za-z0-9])?\.)+[A-Za-z]{2,})'
        labelled = re.compile(
            rf'(?is)(?:server|host|ip|آدرس|سرور)\s*[:=：]\s*(?P<host>{host_re})'
            rf'.{{0,180}}?(?:port|پورت)\s*[:=：]\s*(?P<port>\d{{2,5}})'
            rf'.{{0,180}}?(?:secret|رمز|کلید)\s*[:=：]\s*(?P<secret>[0-9a-fA-F]{{16,}})'
        )
        for match in labelled.finditer(text):
            add("MTProto", match.group("host"), match.group("port"), match.group("secret"))

        # Compact host:port secret forms, also common in pasted proxy lists.
        compact = re.compile(
            rf'(?i)(?P<host>{host_re})\s*[:|]\s*(?P<port>\d{{2,5}})\s+'
            rf'(?:secret|رمز|کلید)\s*[:=：]\s*(?P<secret>[0-9a-fA-F]{{16,}})'
        )
        for match in compact.finditer(text):
            add("MTProto", match.group("host"), match.group("port"), match.group("secret"))

        # JSON objects and key/value snippets used by proxy-list bots.
        for block in re.findall(r'\{[^{}]{0,3000}\}', text, flags=re.S):
            try:
                obj = json.loads(block)
            except Exception:
                continue
            if not isinstance(obj, dict):
                continue
            host = obj.get("server") or obj.get("host") or obj.get("ip")
            port = obj.get("port")
            secret = obj.get("secret") or obj.get("key")
            if host and port and secret:
                add("MTProto", host, port, secret)
            elif host and port and (obj.get("type") or obj.get("protocol")) in ("socks", "socks5"):
                add("SOCKS5", host, port, username=obj.get("username") or obj.get("user"),
                    password=obj.get("password") or obj.get("pass"))

        unique = {}
        for item in parsed:
            key = (item["type"], item["host"].lower(), item["port"], item["secret"], item["username"], item["password"])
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
        # Telegram source discovery and group/channel scanning are centralized in
        # scan_owner_source_batch(); global search is performed at most once per 24h.
        return []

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

    async def retest_best(self, limit=15, exclude_published=True):
        """Re-test a bounded pool; destination-specific history is applied by the publisher."""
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
        recent = set(cfg.get("published_keys", []))
        fresh = [x for x in valid if self.fingerprint(x) not in recent]
        count = max(1, min(15, int(limit)))
        # With per-destination history enabled, return the tested pool and let
        # each destination suppress only items it has already received.
        best = (fresh if exclude_published else valid)[:count]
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
        cfg.setdefault("enabled", False)
        cfg.setdefault("auto_scan_enabled", False)
        cfg.setdefault("results", [])
        cfg.setdefault("sources", [])
        cfg.setdefault("source_cursor", 0)
        cfg.setdefault("last_scan", 0)
        cfg.setdefault("last_auto_scan", 0)
        cfg.setdefault("scan_interval", 3600)
        cfg.setdefault("published_keys", [])
        cfg.setdefault("owned_configs", [])
        cfg.setdefault("last_error", "")
        cfg["results"] = cfg["results"][:3000]
        cfg["sources"] = cfg["sources"][:300]
        cfg["scan_interval"] = max(1800, min(86400, int(cfg.get("scan_interval", 3600) or 3600)))
        cfg["enabled"] = bool(cfg.get("enabled", False))
        cfg["auto_scan_enabled"] = bool(cfg.get("auto_scan_enabled", False))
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
        text = html.unescape(str(text or "")).replace("\\/", "/")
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

        # Clash-style YAML is common in channels and attached .yaml/.yml files.
        # Convert only the requested protocols to canonical share links for storage/testing.
        blocks = re.split(r'(?m)(?=^\s*-\s*(?:name|type|server)\s*:)', text)
        for block in blocks:
            if not re.search(r'(?im)^\s*(?:-\s*)?type\s*:\s*(?:vless|vmess|trojan|ss)\s*$', block):
                continue
            def field(name, default=""):
                m = re.search(rf'(?im)^\s*{re.escape(name)}\s*:\s*["\']?([^\r\n"\']+)', block)
                return m.group(1).strip().rstrip(",") if m else default
            protocol = field("type").lower()
            host = field("server")
            try: port = int(field("port", "0"))
            except Exception: port = 0
            if not host or not 1 <= port <= 65535:
                continue
            name = field("name", f"{protocol}-{host}")
            network = field("network", "tcp")
            tls = field("tls", "false").lower() in ("true", "yes", "1")
            if protocol == "vless":
                user = field("uuid")
                if not user: continue
                q = {"type": network, "security": "tls" if tls else "none", "encryption": "none"}
                sni = field("servername") or field("sni")
                if sni: q["sni"] = sni
                uri = f"vless://{urllib.parse.quote(user)}@{host}:{port}?{urllib.parse.urlencode(q)}#{urllib.parse.quote(name)}"
            elif protocol == "trojan":
                password = field("password")
                if not password: continue
                q = {"type": network, "security": "tls" if tls else "none"}
                sni = field("sni") or field("servername")
                if sni: q["sni"] = sni
                uri = f"trojan://{urllib.parse.quote(password)}@{host}:{port}?{urllib.parse.urlencode(q)}#{urllib.parse.quote(name)}"
            elif protocol == "vmess":
                obj = {"v": "2", "ps": name, "add": host, "port": str(port),
                       "id": field("uuid"), "aid": field("alterId", "0"),
                       "scy": field("cipher", "auto"), "net": network,
                       "tls": "tls" if tls else "", "host": field("ws-headers")}
                if not obj["id"]: continue
                payload = base64.b64encode(json.dumps(obj, separators=(",", ":")).encode()).decode()
                uri = "vmess://" + payload
            else:  # Shadowsocks
                method = field("cipher") or field("method")
                password = field("password")
                if not method or not password: continue
                token = base64.urlsafe_b64encode(f"{method}:{password}".encode()).decode().rstrip("=")
                uri = f"ss://{token}@{host}:{port}#{urllib.parse.quote(name)}"
            key = hashlib.sha256(uri.encode("utf-8", "ignore")).hexdigest()
            if key not in items:
                items[key] = {"scheme": protocol.upper(), "host": host, "port": port,
                              "uri": uri, "label": name[:100], "source": source[:180],
                              "status": "UNCHECKED", "latency_ms": None, "fingerprint": key}

        # Xray/sing-box style JSON documents: inspect outbound/proxy objects recursively.
        try:
            json_obj = json.loads(text)
            stack = [json_obj]
            while stack:
                node = stack.pop()
                if isinstance(node, dict):
                    stack.extend(v for v in node.values() if isinstance(v, (dict, list)))
                    protocol = str(node.get("protocol") or node.get("type") or "").lower()
                    settings = node.get("settings") if isinstance(node.get("settings"), dict) else {}
                    endpoints = settings.get("vnext") or settings.get("servers") or []
                    endpoint = endpoints[0] if endpoints and isinstance(endpoints[0], dict) else {}
                    server = node.get("address") or node.get("server") or node.get("add") or endpoint.get("address") or endpoint.get("server")
                    port_value = node.get("server_port") or node.get("port") or endpoint.get("port")
                    if protocol in ("vless", "vmess", "trojan", "shadowsocks", "ss") and server and port_value:
                        try: json_port = int(port_value)
                        except Exception: continue
                        if not 1 <= json_port <= 65535: continue
                        users = endpoints
                        user = (users[0].get("users", [{}])[0] if users and isinstance(users[0], dict) else {})
                        uuid_value = node.get("uuid") or user.get("id") or user.get("uuid")
                        password = node.get("password") or user.get("password")
                        name = str(node.get("tag") or node.get("name") or f"{protocol}-{server}")
                        if protocol == "vless" and uuid_value:
                            uri = f"vless://{urllib.parse.quote(str(uuid_value))}@{server}:{json_port}?encryption=none#{urllib.parse.quote(name)}"
                        elif protocol == "vmess" and uuid_value:
                            vm = {"v":"2", "ps":name, "add":server, "port":str(json_port), "id":str(uuid_value), "aid":"0", "net":"tcp", "tls":""}
                            uri = "vmess://" + base64.b64encode(json.dumps(vm,separators=(",",":")).encode()).decode()
                        elif protocol == "trojan" and password:
                            uri = f"trojan://{urllib.parse.quote(str(password))}@{server}:{json_port}#{urllib.parse.quote(name)}"
                        elif protocol in ("shadowsocks", "ss") and password:
                            method = str(node.get("method") or node.get("cipher") or "")
                            token = base64.urlsafe_b64encode(f"{method}:{password}".encode()).decode().rstrip("=")
                            uri = f"ss://{token}@{server}:{json_port}#{urllib.parse.quote(name)}"
                        else:
                            continue
                        json_key = hashlib.sha256(uri.encode("utf-8", "ignore")).hexdigest()
                        items.setdefault(json_key, {"scheme":protocol.upper(), "host":str(server), "port":json_port,
                            "uri":uri, "label":name[:100], "source":source[:180], "status":"UNCHECKED",
                            "latency_ms":None, "fingerprint":json_key})
                elif isinstance(node, list):
                    stack.extend(v for v in node if isinstance(v, (dict, list)))
        except Exception:
            pass

        # Clash-style YAML proxy lists and YAML multi-document exports.
        # safe_load_all avoids constructing arbitrary Python objects from untrusted posts.
        if yaml is not None and len(text) <= 2_000_000 and re.search(r"(?im)^\s*(?:proxies|outbounds|proxy-providers)\s*:", text):
            try:
                for document in yaml.safe_load_all(text):
                    stack = [document]
                    while stack:
                        node = stack.pop()
                        if isinstance(node, dict):
                            stack.extend(v for v in node.values() if isinstance(v, (dict, list)))
                            protocol = str(node.get("type") or node.get("protocol") or "").lower()
                            server = node.get("server") or node.get("address") or node.get("add")
                            port_value = node.get("port") or node.get("server_port")
                            if protocol not in ("vless", "vmess", "trojan", "ss", "shadowsocks") or not server or not port_value:
                                continue
                            try:
                                yaml_port = int(port_value)
                            except (TypeError, ValueError):
                                continue
                            if not 1 <= yaml_port <= 65535:
                                continue
                            name = str(node.get("name") or node.get("tag") or f"{protocol}-{server}")[:100]
                            network = str(node.get("network") or node.get("net") or "tcp")
                            tls_value = node.get("tls", False)
                            tls_enabled = bool(tls_value) and str(tls_value).lower() not in ("false", "0", "none", "")
                            sni = str(node.get("servername") or node.get("sni") or "")
                            if protocol == "vless":
                                user_id = node.get("uuid") or node.get("id")
                                if not user_id:
                                    continue
                                query = {"type": network, "security": "tls" if tls_enabled else "none", "encryption": "none"}
                                if sni:
                                    query["sni"] = sni
                                if node.get("flow"):
                                    query["flow"] = str(node.get("flow"))
                                uri = f"vless://{urllib.parse.quote(str(user_id))}@{server}:{yaml_port}?{urllib.parse.urlencode(query)}#{urllib.parse.quote(name)}"
                            elif protocol == "vmess":
                                user_id = node.get("uuid") or node.get("id")
                                if not user_id:
                                    continue
                                vmess_obj = {"v": "2", "ps": name, "add": str(server), "port": str(yaml_port),
                                             "id": str(user_id), "aid": str(node.get("alterId", 0)),
                                             "scy": str(node.get("cipher") or "auto"), "net": network,
                                             "tls": "tls" if tls_enabled else "", "host": ""}
                                uri = "vmess://" + base64.b64encode(json.dumps(vmess_obj, separators=(",", ":")).encode()).decode()
                            elif protocol == "trojan":
                                password = node.get("password")
                                if not password:
                                    continue
                                query = {"type": network, "security": "tls" if tls_enabled else "none"}
                                if sni:
                                    query["sni"] = sni
                                uri = f"trojan://{urllib.parse.quote(str(password))}@{server}:{yaml_port}?{urllib.parse.urlencode(query)}#{urllib.parse.quote(name)}"
                            else:
                                method = node.get("cipher") or node.get("method")
                                password = node.get("password")
                                if not method or not password:
                                    continue
                                token = base64.urlsafe_b64encode(f"{method}:{password}".encode()).decode().rstrip("=")
                                uri = f"ss://{token}@{server}:{yaml_port}#{urllib.parse.quote(name)}"
                            yaml_key = hashlib.sha256(uri.encode("utf-8", "ignore")).hexdigest()
                            items.setdefault(yaml_key, {"scheme": protocol.upper(), "host": str(server), "port": yaml_port,
                                "uri": uri, "label": name, "source": source[:180], "status": "UNCHECKED",
                                "latency_ms": None, "fingerprint": yaml_key})
                        elif isinstance(node, list):
                            stack.extend(v for v in node if isinstance(v, (dict, list)))
            except Exception:
                pass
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
        # Telegram source discovery and group/channel scanning are centralized in
        # scan_owner_source_batch(); global search is performed at most once per 24h.
        return []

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
        recent = set(cfg.get("published_keys", []))
        rows = [x for x in cfg["results"] if x.get("status") == "TCP_OK"]
        rows.sort(key=lambda x: float(x.get("latency_ms") or 999999))
        fresh = [x for x in rows if x.get("fingerprint") not in recent]
        return fresh[:max(1, min(10, int(limit)))]

    def mark_published(self, items):
        cfg = self.cfg()
        keys = list(cfg.get("published_keys", []))
        for item in items:
            key = item.get("fingerprint")
            if key:
                keys = [old for old in keys if old != key]
                keys.append(key)
        cfg["published_keys"] = keys[-1000:]





# -------------------- Owner source inventory, multi-format extraction, and backup --------------------
# A balanced daily global search. The short fixed query set keeps the number of
# Telegram SearchRequest calls bounded while covering both proxy and config sources.
TELEGRAM_SOURCE_SEARCH_QUERIES = (
    "mtproto proxy", "vless config", "telegram proxy", "vmess config",
    "socks5 proxy", "trojan config", "کانال پروکسی تلگرام", "کانال کانفیگ v2ray",
    "پروکسی MTProto", "کانفیگ VLESS", "shadowsocks config", "v2ray subscription",
)


def telegram_source_registry():
    root = STATE.setdefault("telegram_sources", {})
    root.setdefault("items", {})
    root.setdefault("last_global_search", 0)
    root.setdefault("last_global_search_attempt", 0)
    root.setdefault("last_owner_dialog_sync", 0)
    root.setdefault("last_owner_dialog_sync_attempt", 0)
    root.setdefault("owner_dialog_retry_at", 0)
    root.setdefault("global_search_retry_at", 0)
    root.setdefault("last_source_scan", 0)
    root.setdefault("last_source_scan_attempt", 0)
    root.setdefault("source_scan_cursor", 0)
    root.setdefault("scan_interval_seconds", 900)
    root.setdefault("batch_size", 100)
    root.setdefault("auto_scan_enabled", True)
    root.setdefault("last_scan_stats", {})
    root.setdefault("live_stats", {"messages": 0, "proxies": 0, "configs": 0})
    root["scan_interval_seconds"] = max(900, min(86400, int(root.get("scan_interval_seconds", 900) or 900)))
    root["batch_size"] = max(5, min(100, int(root.get("batch_size", 100) or 100)))
    if not isinstance(root["items"], dict):
        root["items"] = {}
    return root


def register_telegram_source(entity, discovered_by="owner_dialog", force_enabled=None):
    """Store group/channel inventory without sending any message to that chat."""
    try:
        peer_id = int(utils.get_peer_id(entity))
    except Exception:
        peer_id = int(getattr(entity, "id", 0) or 0)
    if not peer_id:
        return None
    megagroup = bool(getattr(entity, "megagroup", False))
    broadcast = bool(getattr(entity, "broadcast", False))
    if not (megagroup or broadcast or entity.__class__.__name__.lower() == "chat"):
        return None
    kind = "channel" if broadcast and not megagroup else "group"
    username = str(getattr(entity, "username", "") or "")
    title = str(getattr(entity, "title", None) or username or peer_id)[:120]
    root = telegram_source_registry()
    items = root["items"]
    key = str(peer_id)
    row = items.setdefault(key, {
        "peer_id": peer_id, "title": title, "kind": kind, "username": username,
        "enabled": True, "origins": [], "added_at": int(time.time()),
        "last_scan": 0, "last_message_id": 0, "history_cursor_id": 0,
        "history_complete": False, "last_error": "",
        "owner_member": False, "manual": False,
    })
    row["peer_id"] = peer_id
    row["title"] = title
    row["kind"] = kind
    row["username"] = username
    origins = row.setdefault("origins", [])
    if discovered_by not in origins:
        origins.append(discovered_by)
    if discovered_by in ("owner_dialog", "owner_live_event"):
        row["owner_member"] = True
    if discovered_by == "manual":
        row["manual"] = True
    if force_enabled is not None:
        row["enabled"] = bool(force_enabled)
    row["last_seen"] = int(time.time())
    return row


async def _sync_owner_dialog_sources_impl(force=False):
    """Index all groups/channels visible to the owner's user session for READ-ONLY scanning."""
    owner = get_owner_user_client()
    if owner is None:
        return {"groups": 0, "channels": 0, "error": "owner_session_not_connected"}
    root = telegram_source_registry()
    now = time.time()
    if not force and now < float(root.get("owner_dialog_retry_at", 0) or 0):
        return {"groups": 0, "channels": 0, "error": None, "reason": "retry_cooldown"}
    if not force and now - float(root.get("last_owner_dialog_sync", 0) or 0) < 86400:
        return {"groups": 0, "channels": 0, "error": None, "reason": "not_due"}
    owner_pause = owner_api_pause_remaining()
    if owner_pause > 0:
        root["owner_dialog_retry_at"] = now + max(60, owner_pause + 30)
        save_state()
        return {"groups": 0, "channels": 0, "error": "owner_flood_wait", "retry_after": owner_pause}
    root["last_owner_dialog_sync_attempt"] = int(now)
    save_state()
    groups = channels = 0
    try:
        async for dialog in owner.iter_dialogs(limit=10000):
            entity = getattr(dialog, "entity", None)
            if entity is None:
                continue
            row = register_telegram_source(entity, "owner_dialog")
            if row:
                if row["kind"] == "channel":
                    channels += 1
                else:
                    groups += 1
        root = telegram_source_registry()
        completed_at = int(time.time())
        root["last_owner_dialog_sync"] = completed_at
        root["owner_dialog_retry_at"] = completed_at + 86400
        save_state()
        return {"groups": groups, "channels": channels, "error": None}
    except Exception as exc:
        if isinstance(exc, FloodWaitError) or "FloodWait" in type(exc).__name__:
            seconds = record_owner_floodwait(exc, "owner_dialog_source_sync")
            retry_delay = max(3600, int(seconds) + 60)
        else:
            retry_delay = 6 * 3600
        root = telegram_source_registry()
        root["owner_dialog_retry_at"] = int(time.time()) + min(86400, retry_delay)
        save_state()
        return {"groups": groups, "channels": channels,
                "error": f"{type(exc).__name__}: {str(exc)[:140]}"}


async def sync_owner_dialog_sources(force=False):
    lock = OWNER_DIALOG_SYNC_LOCK
    if lock.locked():
        return {"groups": 0, "channels": 0, "error": None, "reason": "busy"}
    async with lock:
        return await _sync_owner_dialog_sources_impl(force=force)


async def _discover_public_telegram_sources_impl(force=False):
    """One bounded global public search per 24 hours; discovered chats become read-only sources."""
    owner = get_owner_user_client()
    if owner is None:
        return {"found": 0, "added": 0, "error": "owner_session_not_connected"}
    root = telegram_source_registry()
    now = time.time()
    if not force and now < float(root.get("global_search_retry_at", 0) or 0):
        return {"found": 0, "added": 0, "error": None, "reason": "retry_cooldown"}
    if not force and now - float(root.get("last_global_search", 0) or 0) < 86400:
        return {"found": 0, "added": 0, "error": None, "reason": "not_due"}
    owner_pause = owner_api_pause_remaining()
    if owner_pause > 0:
        root["global_search_retry_at"] = now + max(60, owner_pause + 30)
        save_state()
        return {"found": 0, "added": 0, "error": "owner_flood_wait", "retry_after": owner_pause}
    root["last_global_search_attempt"] = int(now)
    save_state()
    found = added = 0
    errors = []
    # Search query batch is performed once; there is no per-group posting or joining.
    for query in TELEGRAM_SOURCE_SEARCH_QUERIES[:12]:
        try:
            result = await asyncio.wait_for(
                owner(functions.contacts.SearchRequest(q=query, limit=40)), timeout=25
            )
            for entity in getattr(result, "chats", []) or []:
                username = getattr(entity, "username", None)
                if not username:
                    continue  # global search only adds publicly addressable sources
                try:
                    row_key = str(utils.get_peer_id(entity))
                except Exception:
                    row_key = str(getattr(entity, "id", ""))
                existed_before = row_key in root["items"]
                row = register_telegram_source(entity, "public_search")
                if row:
                    found += 1
                    if not existed_before:
                        added += 1
            await asyncio.sleep(1.7)
        except Exception as exc:
            if isinstance(exc, FloodWaitError) or "FloodWait" in type(exc).__name__:
                record_owner_floodwait(exc, "public_source_search")
                errors.append("FloodWait")
                break
            errors.append(type(exc).__name__)
    completed_at = int(time.time())
    if errors:
        # Do not mark an incomplete search as a successful daily run.
        pause_remaining = owner_api_pause_remaining()
        retry_delay = max(3600, int(pause_remaining) + 60) if pause_remaining else 6 * 3600
        root["global_search_retry_at"] = completed_at + min(86400, retry_delay)
    else:
        root["last_global_search"] = completed_at
        root["global_search_retry_at"] = completed_at + 86400
    save_state()
    return {"found": found, "added": added, "error": ", ".join(errors)[:160] or None}


async def discover_public_telegram_sources(force=False):
    lock = OWNER_GLOBAL_SEARCH_LOCK
    if lock.locked():
        return {"found": 0, "added": 0, "error": None, "reason": "busy"}
    async with lock:
        return await _discover_public_telegram_sources_impl(force=force)


async def _message_payload_text(owner, message):
    """Read text, hidden URLs, small text attachments, archives, QR codes and OCR where available."""
    pieces = []
    raw_text = getattr(message, "message", None) or getattr(message, "raw_text", None) or ""
    if raw_text:
        pieces.append(str(raw_text))
    for entity in getattr(message, "entities", []) or []:
        hidden_url = getattr(entity, "url", None)
        if hidden_url:
            pieces.append(str(hidden_url))
    file_info = getattr(message, "file", None)
    mime = str(getattr(file_info, "mime_type", "") or "").lower()
    filename = str(getattr(file_info, "name", "") or "").lower()
    size = int(getattr(file_info, "size", 0) or 0)
    has_photo = bool(getattr(message, "photo", None)) or mime.startswith("image/")
    text_exts = {".txt", ".conf", ".config", ".json", ".jsonc", ".json5", ".yaml", ".yml", ".ini", ".sub", ".list", ".log", ".csv", ".md", ".out", ".cfg", ".toml", ".xml", ".html", ".htm", ".dat", ".uri", ".url", ".js"}
    archive_exts = {".zip"}
    pdf_exts = {".pdf"}
    suffix = Path(filename).suffix
    is_tar_archive = filename.endswith((".tar", ".tar.gz", ".tgz", ".tar.bz2", ".tbz2", ".tar.xz", ".txz"))
    is_archive = suffix in archive_exts or is_tar_archive
    should_download = has_photo or is_archive or suffix in text_exts | pdf_exts or mime.startswith("text/") or "json" in mime
    if should_download and 0 < size <= 6 * 1024 * 1024:
        buffer = io.BytesIO()
        try:
            await owner_api_call(owner.download_media, message, file=buffer, source="owner_source_media_download")
            data = buffer.getvalue()
            if not data and isinstance(buffer, bytes):
                data = buffer
            if data:
                if has_photo:
                    if Image is not None:
                        try:
                            image = Image.open(io.BytesIO(data)).convert("RGB")
                            image.thumbnail((2200, 2200))
                            if decode_qr is not None:
                                try:
                                    for qr in decode_qr(image):
                                        try:
                                            pieces.append(qr.data.decode("utf-8", "ignore"))
                                        except Exception:
                                            pass
                                except Exception:
                                    pass
                            if pytesseract is not None:
                                try:
                                    lang = "eng+fas"
                                    ocr_text = await asyncio.to_thread(pytesseract.image_to_string, image, lang=lang)
                                except Exception:
                                    try:
                                        ocr_text = await asyncio.to_thread(pytesseract.image_to_string, image, lang="eng")
                                    except Exception:
                                        ocr_text = ""
                                if ocr_text.strip():
                                    pieces.append(ocr_text)
                        except Exception as exc:
                            print("[SOURCE IMAGE PARSE]", type(exc).__name__)
                elif data.startswith(bytes((0x50, 0x4B, 0x03, 0x04))) or suffix in archive_exts:
                    try:
                        with zipfile.ZipFile(io.BytesIO(data)) as archive:
                            members = [x for x in archive.infolist() if not x.is_dir() and Path(x.filename).suffix.lower() in text_exts]
                            for member in members[:30]:
                                if member.file_size > 2 * 1024 * 1024:
                                    continue
                                payload = archive.read(member)
                                pieces.append(payload.decode("utf-8-sig", "ignore"))
                    except Exception:
                        pass
                elif is_tar_archive:
                    try:
                        with tarfile.open(fileobj=io.BytesIO(data), mode="r:*") as archive:
                            members = [x for x in archive.getmembers() if x.isfile() and Path(x.name).suffix.lower() in text_exts]
                            for member in members[:30]:
                                if member.size > 2 * 1024 * 1024:
                                    continue
                                extracted = archive.extractfile(member)
                                if extracted is not None:
                                    pieces.append(extracted.read(2 * 1024 * 1024 + 1).decode("utf-8-sig", "ignore"))
                    except Exception:
                        pass
                elif suffix in pdf_exts or mime == "application/pdf":
                    try:
                        from pypdf import PdfReader
                        reader = PdfReader(io.BytesIO(data))
                        pieces.extend((page.extract_text() or "") for page in reader.pages[:30])
                    except Exception:
                        pass
                else:
                    decoded = None
                    for encoding in ("utf-8-sig", "utf-16", "cp1256", "latin-1"):
                        try:
                            decoded = data.decode(encoding)
                            break
                        except Exception:
                            continue
                    if decoded:
                        pieces.append(decoded[:2_000_000])
        except Exception as exc:
            print("[SOURCE MEDIA DOWNLOAD]", type(exc).__name__)
    return "\n".join(x for x in pieces if x)


def _merge_live_source_payload(source, message_id, payload):
    """Queue newly extracted source items immediately; scheduled workers test the backlog."""
    if not payload or PROXYFINDER is None or V2RAYFINDER is None:
        return {"proxies": 0, "configs": 0, "new_proxies": [], "new_configs": []}
    source_id = int(source.get("peer_id", 0) or 0)
    source_label = f"{source.get('title', 'source')} [{source_id}]"
    proxy_cfg = PROXYFINDER.cfg()
    config_cfg = V2RAYFINDER.cfg()
    proxy_map = {PROXYFINDER.fingerprint(x): x for x in proxy_cfg.get("results", [])}
    config_map = {x.get("fingerprint"): x for x in config_cfg.get("results", []) if x.get("fingerprint")}
    new_proxies, new_configs = [], []

    for item in ProxyFinder._extract(payload):
        key = PROXYFINDER.fingerprint(item)
        item.update({"source": source_label, "source_peer_id": source_id,
                     "source_message_id": int(message_id or 0)})
        if key and key not in proxy_map:
            queued = {**item, "status": "UNCHECKED", "latency_ms": None, "tested_at": 0}
            proxy_map[key] = queued
            new_proxies.append(queued)

    for item in V2RayFinder._extract(payload, source_label):
        item.update({"source_peer_id": source_id, "source_message_id": int(message_id or 0)})
        key = item.get("fingerprint")
        if key and key not in config_map:
            queued = {**item, "status": "UNCHECKED", "latency_ms": None, "tested_at": 0}
            config_map[key] = queued
            new_configs.append(queued)

    if new_proxies:
        proxy_cfg["results"] = sorted(
            proxy_map.values(),
            key=lambda x: (x.get("status") != "TCP_OK", x.get("latency_ms") or 999999)
        )[:2000]
    if new_configs:
        config_cfg["results"] = sorted(
            config_map.values(),
            key=lambda x: (x.get("status") != "TCP_OK", x.get("latency_ms") or 999999)
        )[:3000]

    source["last_live_event"] = int(time.time())
    source["live_messages_seen"] = int(source.get("live_messages_seen", 0) or 0) + 1
    root = telegram_source_registry()
    stats = root.setdefault("live_stats", {"messages": 0, "proxies": 0, "configs": 0})
    stats["messages"] = int(stats.get("messages", 0) or 0) + 1
    stats["proxies"] = int(stats.get("proxies", 0) or 0) + len(new_proxies)
    stats["configs"] = int(stats.get("configs", 0) or 0) + len(new_configs)
    return {"proxies": len(new_proxies), "configs": len(new_configs),
            "new_proxies": new_proxies, "new_configs": new_configs}


async def _test_live_source_candidates(result, max_per_kind=8):
    """Test a small immediate batch; remaining items stay queued for the normal scanner."""
    if not result or OWNER_SOURCE_LIVE_TEST_LOCK.locked():
        return {"proxies_tested": 0, "configs_tested": 0}
    async with OWNER_SOURCE_LIVE_TEST_LOCK:
        proxy_rows = list(result.get("new_proxies", []))[:max_per_kind]
        config_rows = list(result.get("new_configs", []))[:max_per_kind]
        tested_proxy = tested_config = 0
        for rows, checker, kind in (
            (proxy_rows, PROXYFINDER._test_one, "proxy"),
            (config_rows, V2RAYFINDER._test_one, "config"),
        ):
            for row in rows:
                try:
                    checked = await asyncio.wait_for(checker(row), timeout=5.0)
                except Exception:
                    checked = None
                if kind == "proxy":
                    key = PROXYFINDER.fingerprint(row)
                    cfg = PROXYFINDER.cfg()
                    if checked is None:
                        checked = {**row, "status": "TCP_FAILED", "latency_ms": None, "tested_at": int(time.time())}
                    current = {PROXYFINDER.fingerprint(x): x for x in cfg.get("results", [])}
                    current[key] = checked
                    cfg["results"] = sorted(current.values(), key=lambda x: (x.get("status") != "TCP_OK", x.get("latency_ms") or 999999))[:2000]
                    tested_proxy += 1
                else:
                    key = row.get("fingerprint")
                    cfg = V2RAYFINDER.cfg()
                    if checked is None:
                        checked = {**row, "status": "TCP_FAILED", "latency_ms": None, "tested_at": int(time.time())}
                    current = {x.get("fingerprint"): x for x in cfg.get("results", []) if x.get("fingerprint")}
                    if key:
                        current[key] = checked
                    cfg["results"] = sorted(current.values(), key=lambda x: (x.get("status") != "TCP_OK", x.get("latency_ms") or 999999))[:3000]
                    tested_config += 1
        if tested_proxy or tested_config:
            save_state()
        return {"proxies_tested": tested_proxy, "configs_tested": tested_config}


async def owner_source_live_handler(event):
    """Extract from new messages in the owner's groups/channels; never sends to those chats."""
    try:
        if not (bool(getattr(event, "is_group", False)) or bool(getattr(event, "is_channel", False))):
            return
        if bool(getattr(event, "out", False)):
            return
        owner = get_owner_user_client()
        if owner is None:
            return
        chat = await event.get_chat()
        source = register_telegram_source(chat, "owner_live_event")
        if not source or not source.get("enabled", True):
            return
        message = getattr(event, "message", None)
        if message is None:
            return
        payload = await _message_payload_text(owner, message)
        if not payload:
            return
        result = _merge_live_source_payload(source, getattr(message, "id", 0), payload)
        if result.get("proxies") or result.get("configs"):
            save_state()
            # Immediate checks are deliberately small; the periodic source worker tests all backlog.
            await _test_live_source_candidates(result, max_per_kind=8)
    except Exception as exc:
        if isinstance(exc, FloodWaitError) or "FloodWait" in type(exc).__name__:
            record_owner_floodwait(exc, "owner_source_live_event")
        else:
            print("[OWNER SOURCE LIVE EVENT]", type(exc).__name__, str(exc)[:160])


def attach_owner_source_live_handler(client=None):
    """Attach exactly one incoming-message listener to the active owner session."""
    global OWNER_SOURCE_EVENT_CLIENT, OWNER_SOURCE_EVENT_HANDLER
    client = client or get_owner_user_client()
    if client is None:
        return False
    if OWNER_SOURCE_EVENT_CLIENT is client and OWNER_SOURCE_EVENT_HANDLER is not None:
        return True
    if OWNER_SOURCE_EVENT_CLIENT is not None and OWNER_SOURCE_EVENT_HANDLER is not None:
        try:
            OWNER_SOURCE_EVENT_CLIENT.remove_event_handler(OWNER_SOURCE_EVENT_HANDLER)
        except Exception:
            pass
    handler = owner_source_live_handler
    client.add_event_handler(handler, events.NewMessage(incoming=True))
    OWNER_SOURCE_EVENT_CLIENT = client
    OWNER_SOURCE_EVENT_HANDLER = handler
    return True


def detach_owner_source_live_handler():
    global OWNER_SOURCE_EVENT_CLIENT, OWNER_SOURCE_EVENT_HANDLER
    if OWNER_SOURCE_EVENT_CLIENT is not None and OWNER_SOURCE_EVENT_HANDLER is not None:
        try:
            OWNER_SOURCE_EVENT_CLIENT.remove_event_handler(OWNER_SOURCE_EVENT_HANDLER)
        except Exception:
            pass
    OWNER_SOURCE_EVENT_CLIENT = None
    OWNER_SOURCE_EVENT_HANDLER = None


async def add_owner_source_manually(identifier, forwarded_message=None):
    owner = get_owner_user_client()
    if owner is None:
        raise RuntimeError("ابتدا سشن مالک را متصل کن.")
    entity = None
    if forwarded_message is not None:
        fwd = getattr(forwarded_message, "fwd_from", None)
        from_id = getattr(fwd, "from_id", None) if fwd else None
        if from_id is not None:
            try:
                entity = await owner.get_entity(from_id)
            except Exception:
                entity = None
    if entity is None:
        value = str(identifier or "").strip()
        value = re.sub(r"^https?://t\.me/", "", value, flags=re.I).strip("/")
        if value.startswith("t.me/"):
            value = value[5:]
        if value.startswith("@"):
            value = value[1:]
        if not value:
            raise ValueError("لینک، نام کاربری یا شناسه گروه را وارد کن.")
        if value.lstrip("-").isdigit():
            entity = await owner.get_entity(int(value))
        elif re.fullmatch(r"[A-Za-z0-9_]{5,64}", value):
            entity = await owner.get_entity("@" + value)
        else:
            raise ValueError("این لینک پشتیبانی نمی‌شود. نام کاربری عمومی یا شناسه عددی بفرست؛ برای گروه خصوصی یک پیام را فوروارد کن.")
    row = register_telegram_source(entity, "manual", force_enabled=True)
    if row is None:
        raise ValueError("این مقصد گروه یا کانال قابل خواندن نیست.")
    save_state()
    return row


async def _scan_owner_source_batch_impl(force=False):
    """Extract BOTH proxy and V2Ray configs from enabled owner/public groups without posting there."""
    owner = get_owner_user_client()
    if owner is None:
        return {"sources": 0, "proxies_found": 0, "configs_found": 0, "error": "owner_session_not_connected"}
    if owner_api_pause_remaining() > 0:
        return {"sources": 0, "proxies_found": 0, "configs_found": 0, "error": "owner_flood_wait"}
    root = telegram_source_registry()
    now = time.time()
    interval = int(root.get("scan_interval_seconds", 1800))
    if not force and now - float(root.get("last_source_scan", 0) or 0) < interval:
        return {"sources": 0, "proxies_found": 0, "configs_found": 0, "reason": "not_due"}
    if not force and now - float(root.get("last_source_scan_attempt", 0) or 0) < interval:
        return {"sources": 0, "proxies_found": 0, "configs_found": 0, "reason": "attempt_recent"}
    root["last_source_scan_attempt"] = int(now)
    save_state()
    sources = [x for x in root["items"].values() if isinstance(x, dict) and x.get("enabled", True)]
    # Oldest-scanned sources are always served first. Owner-membership is only a tie-breaker,
    # so a large set of owner chats cannot starve public/manual sources.
    sources.sort(key=lambda x: (x.get("last_scan", 0), not x.get("owner_member"), x.get("title", "").casefold()))
    if not sources:
        root["last_source_scan"] = int(time.time())
        save_state()
        return {"sources": 0, "proxies_found": 0, "configs_found": 0, "reason": "no_sources"}
    batch_size = min(len(sources), int(root.get("batch_size", 30)))
    batch = sources[:batch_size]
    proxy_candidates = {}
    config_candidates = {}
    scanned = 0
    errors = []
    for source in batch:
        peer_id = int(source.get("peer_id", 0) or 0)
        try:
            username = str(source.get("username") or "").strip().lstrip("@")
            peer = "@" + username if username else await owner.get_entity(peer_id)
            latest_message_id = int(source.get("last_message_id", 0) or 0)
            history_complete = bool(source.get("history_complete", False))
            history_cursor = int(source.get("history_cursor_id", 0) or 0)
            if not history_complete:
                message_iter = owner.iter_messages(peer, limit=35, offset_id=history_cursor)
            else:
                # reverse=True reads newly posted messages in ascending order, so a busy
                # channel cannot skip older unseen messages merely because the limit is hit.
                message_iter = owner.iter_messages(peer, limit=35, min_id=latest_message_id, reverse=True)
            message_ids = []
            newest_seen_id = latest_message_id
            async for message in message_iter:
                message_id = int(getattr(message, "id", 0) or 0)
                if message_id:
                    message_ids.append(message_id)
                    newest_seen_id = max(newest_seen_id, message_id)
                payload = await _message_payload_text(owner, message)
                if not payload:
                    continue
                source_label = f"{source.get('title','source')} [{peer_id}]"
                for item in ProxyFinder._extract(payload):
                    key = PROXYFINDER.fingerprint(item)
                    item.update({"source": source_label, "source_peer_id": peer_id,
                                 "source_message_id": message_id})
                    proxy_candidates[key] = item
                for item in V2RayFinder._extract(payload, source_label):
                    item.update({"source_peer_id": peer_id,
                                 "source_message_id": message_id})
                    config_candidates[item["fingerprint"]] = item
            if not history_complete:
                if message_ids:
                    source["history_cursor_id"] = min(message_ids)
                    if len(message_ids) < 35:
                        source["history_complete"] = True
                else:
                    source["history_complete"] = True
                source["last_message_id"] = newest_seen_id
            else:
                source["last_message_id"] = newest_seen_id
            source["last_scan"] = int(time.time())
            source["last_error"] = ""
            scanned += 1
            await asyncio.sleep(1.0)
        except Exception as exc:
            source["last_error"] = type(exc).__name__
            source["last_scan"] = int(time.time())
            errors.append(f"{source.get('title','?')}: {type(exc).__name__}")
            if isinstance(exc, FloodWaitError) or "FloodWait" in type(exc).__name__:
                record_owner_floodwait(exc, "owner_source_batch_scan")
                break
            continue

    proxy_cfg = PROXYFINDER.cfg()
    config_cfg = V2RAYFINDER.cfg()
    proxy_map = {PROXYFINDER.fingerprint(x): x for x in proxy_cfg.get("results", [])}
    config_map = {x.get("fingerprint"): x for x in config_cfg.get("results", []) if x.get("fingerprint")}
    for key, item in proxy_candidates.items():
        if key not in proxy_map:
            proxy_map[key] = {**item, "status": "UNCHECKED", "latency_ms": None, "tested_at": 0}
    for key, item in config_candidates.items():
        if key not in config_map:
            config_map[key] = {**item, "status": "UNCHECKED", "latency_ms": None, "tested_at": 0}

    # Test queued UNCHECKED entries in later batches too. Previously the code
    # added overflow entries to results, then treated them as old and never tested them.
    retest_after = 6 * 3600
    def needs_retest(item):
        status = str(item.get("status", "UNCHECKED")).upper()
        tested_at = float(item.get("tested_at", 0) or 0)
        return status in ("UNCHECKED", "PENDING") or (status in ("TCP_OK", "TCP_FAILED") and now - tested_at >= retest_after)

    proxy_queue = [x for x in proxy_map.values() if needs_retest(x)]
    config_queue = [x for x in config_map.values() if needs_retest(x)]
    proxy_queue.sort(key=lambda x: (0 if x.get("status") in ("UNCHECKED", "PENDING") else 1, float(x.get("tested_at", 0) or 0)))
    config_queue.sort(key=lambda x: (0 if x.get("status") in ("UNCHECKED", "PENDING") else 1, float(x.get("tested_at", 0) or 0)))

    async def run_checks(rows, checker, limit=100):
        semaphore = asyncio.Semaphore(12)
        async def one(row):
            async with semaphore:
                try:
                    return await checker(row)
                except Exception:
                    return None
        selected = rows[:limit]
        return await asyncio.gather(*(one(x) for x in selected), return_exceptions=True)

    checked_proxy = await run_checks(proxy_queue, PROXYFINDER._test_one, 100)
    checked_proxy_count = min(100, len(proxy_queue))
    for original, result in zip(proxy_queue[:100], checked_proxy):
        key = PROXYFINDER.fingerprint(original)
        if isinstance(result, dict):
            proxy_map[key] = result
        else:
            proxy_map[key] = {**original, "status": "TCP_FAILED", "latency_ms": None, "tested_at": int(time.time())}
    checked_configs = await run_checks(config_queue, V2RAYFINDER._test_one, 100)
    checked_config_count = min(100, len(config_queue))
    for original, result in zip(config_queue[:100], checked_configs):
        key = original["fingerprint"]
        if isinstance(result, dict):
            config_map[key] = result
        else:
            config_map[key] = {**original, "status": "TCP_FAILED", "latency_ms": None, "tested_at": int(time.time())}

    proxy_cfg["results"] = sorted(proxy_map.values(), key=lambda x: (x.get("status") != "TCP_OK", x.get("latency_ms") or 999999))[:2000]
    config_cfg["results"] = sorted(config_map.values(), key=lambda x: (x.get("status") != "TCP_OK", x.get("latency_ms") or 999999))[:3000]
    root["last_source_scan"] = int(time.time())
    root["last_scan_stats"] = {
        "scanned_sources": scanned, "batch_sources": len(batch),
        "proxies_found": len(proxy_candidates), "configs_found": len(config_candidates),
        "proxies_tested": checked_proxy_count, "configs_tested": checked_config_count,
        "proxy_test_queue": sum(1 for x in proxy_map.values() if needs_retest(x)),
        "config_test_queue": sum(1 for x in config_map.values() if needs_retest(x)),
        "errors": errors[:15], "ocr_available": bool(pytesseract is not None or decode_qr is not None),
    }
    save_state()
    return {"sources": scanned, "proxies_found": len(proxy_candidates),
            "configs_found": len(config_candidates), "proxies_tested": checked_proxy_count,
            "configs_tested": checked_config_count, "errors": errors[:15]}

async def scan_owner_source_batch(force=False):
    lock = OWNER_SOURCE_SCAN_LOCK
    if lock.locked():
        return {"busy": True, "sources": 0, "proxies_found": 0, "configs_found": 0}
    async with lock:
        return await _scan_owner_source_batch_impl(force=force)


# -------------------- Runtime configuration --------------------
if not isinstance(API_ID, int) or API_ID <= 0:
    raise RuntimeError('مقدار API_ID را در بخش تنظیمات ابتدای main.py وارد کن.')
if not str(API_HASH).strip():
    raise RuntimeError('مقدار API_HASH را در بخش تنظیمات ابتدای main.py وارد کن.')
if not str(BOT_TOKEN).strip():
    raise RuntimeError('مقدار BOT_TOKEN را در بخش تنظیمات ابتدای main.py وارد کن.')
if not isinstance(OWNER_ID, int) or OWNER_ID <= 0:
    raise RuntimeError('مقدار OWNER_ID را در بخش تنظیمات ابتدای main.py وارد کن.')
if not str(SESSION_KEY).strip():
    raise RuntimeError('مقدار SESSION_KEY را در بخش تنظیمات ابتدای main.py وارد کن. دستور ساخت کلید در راهنمای تنظیمات آمده است.')

API_HASH = str(API_HASH).strip()
BOT_TOKEN = str(BOT_TOKEN).strip()
SESSION_KEY = str(SESSION_KEY).strip().strip('"').strip("'")
DATA_DIR = Path(DATA_DIR).expanduser()
INSTANCE_LOCK_HANDLE = None


def acquire_single_instance_lock():
    """Allow only one running bot process per persistent DATA_DIR."""
    global INSTANCE_LOCK_HANDLE
    lock_path = DATA_DIR / '.bot_instance.lock'
    handle = lock_path.open('a+', encoding='utf-8')
    try:
        if fcntl is not None:
            fcntl.flock(handle.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        else:
            import msvcrt
            handle.seek(0, os.SEEK_END)
            if handle.tell() == 0:
                handle.write("0")
                handle.flush()
            handle.seek(0)
            msvcrt.locking(handle.fileno(), msvcrt.LK_NBLCK, 1)
    except (BlockingIOError, OSError):
        handle.close()
        print('[INSTANCE LOCK] Another bot process already owns this DATA_DIR; this replica will exit.')
        return False
    INSTANCE_LOCK_HANDLE = handle  # Keep the descriptor open while the process runs.
    return True


try:
    FERNET = Fernet(SESSION_KEY.encode())
except Exception as exc:
    raise RuntimeError('SESSION_KEY معتبر نیست؛ کلید Fernet باید دقیقاً یک کلید معتبر Fernet با طول ۴۴ کاراکتر باشد.') from exc
DATA_DIR.mkdir(parents=True, exist_ok=True)

# Persistent idempotency store for Telegram updates. The SQLite primary key and
# BEGIN IMMEDIATE make the claim atomic across concurrent handlers/processes that
# share the Railway Volume.
UPDATE_DEDUPE_DB = DATA_DIR / 'telegram_update_dedupe.sqlite3'

def claim_telegram_update(update_kind, chat_id, update_id, sender_id=None, retention_seconds=14 * 86400):
    """Return True only for the first processing attempt of a Telegram update."""
    if update_id is None or str(update_id).strip() == '':
        # Never suppress an event when Telegram did not expose a stable update ID.
        return True
    identity = f"{update_kind}|{chat_id}|{sender_id}|{update_id}"
    update_key = hashlib.sha256(identity.encode('utf-8')).hexdigest()
    now = time.time()
    con = sqlite3.connect(str(UPDATE_DEDUPE_DB), timeout=30)
    try:
        con.execute('PRAGMA busy_timeout=30000')
        con.execute("""CREATE TABLE IF NOT EXISTS processed_telegram_updates (
            update_key TEXT PRIMARY KEY,
            update_kind TEXT NOT NULL,
            created_at REAL NOT NULL
        )""")
        con.execute('BEGIN IMMEDIATE')
        cur = con.execute(
            'INSERT OR IGNORE INTO processed_telegram_updates(update_key, update_kind, created_at) VALUES(?,?,?)',
            (update_key, str(update_kind), now)
        )
        first_delivery = cur.rowcount == 1
        # Prune old IDs occasionally, keeping the database bounded.
        if first_delivery and int(now) % 100 < 2:
            con.execute('DELETE FROM processed_telegram_updates WHERE created_at < ?', (now - retention_seconds,))
        con.commit()
        return first_delivery
    except Exception as exc:
        con.rollback()
        # Fail closed: do not send duplicate replies if the dedupe store is unavailable.
        print('[UPDATE DEDUPE ERROR]', type(exc).__name__, str(exc)[:120])
        return False
    finally:
        con.close()

STATE_FILE = DATA_DIR / 'bot_state.json'
OWNER_SESSION_FILE = DATA_DIR / 'owner_session.enc'
BACKUP_DIR = DATA_DIR / 'backups'
BACKUP_DIR.mkdir(parents=True, exist_ok=True)
OWNER_LOGIN_TIMEOUT = 180
BOT_SESSION_FILE = DATA_DIR / 'service_bot'

DEFAULT_STATE = {
    'piu_piu': {'enabled': False, 'chat_id': None, 'chat_title': '', 'treasury_interval_minutes': 60,
                'last_dungeon': 0, 'last_treasury': 0, 'last_error': ''},
    'servicewatch': {'status_publish_enabled': False, 'status_publish_interval': 900, 'status_last_publish': 0, 'status_last_attempt': 0, 'status_last_fingerprint': '', 'last_scan_attempt': 0, 'last_discovery_attempt': 0, 'last_publish_attempt': 0, 'publish_pause_until': 0, 'send_spacing_seconds': 3}, 'proxy_finder': {}, 'v2ray_finder': {}, 'telegram_sources': {'items': {}, 'last_global_search': 0, 'last_global_search_attempt': 0, 'last_owner_dialog_sync': 0, 'last_source_scan': 0, 'source_scan_cursor': 0, 'scan_interval_seconds': 900, 'batch_size': 100}, 'bot_chat_inventory': {'items': [], 'last_refresh': 0, 'last_error': ''}, 'backup': {'last_created': 0, 'last_file': '', 'auto_enabled': False, 'interval_seconds': 86400}, 'owner_api_pause_until': 0, 'owner_session_disabled': False, 'owner_session_use_file': False
}
STATE = {}

def load_state():
    STATE.clear(); STATE.update(json.loads(json.dumps(DEFAULT_STATE)))
    try:
        if STATE_FILE.exists():
            loaded = json.loads(STATE_FILE.read_text(encoding='utf-8'))
            if isinstance(loaded, dict):
                for key, value in loaded.items():
                    if key not in DEFAULT_STATE:
                        continue
                    if isinstance(DEFAULT_STATE[key], dict):
                        if isinstance(value, dict):
                            STATE.setdefault(key, {}).update(value)
                    else:
                        STATE[key] = value
    except Exception as exc:
        print('[STATE LOAD ERROR]', type(exc).__name__, str(exc)[:180])

def save_state():
    tmp = STATE_FILE.with_suffix('.tmp')
    tmp.write_text(json.dumps(STATE, ensure_ascii=False, indent=2), encoding='utf-8')
    tmp.replace(STATE_FILE)


# -------------------- Encrypted full-data backups --------------------
def _sqlite_consistent_copy(source: Path, destination: Path):
    """Use SQLite backup API so WAL databases are captured consistently."""
    try:
        src = sqlite3.connect(f"file:{source}?mode=ro", uri=True, timeout=20)
        dst = sqlite3.connect(str(destination), timeout=20)
        try:
            src.backup(dst)
            dst.commit()
        finally:
            dst.close()
            src.close()
        return True
    except Exception:
        try:
            if destination.exists():
                destination.unlink()
        except Exception:
            pass
        shutil.copy2(source, destination)
        return False


def _sha256_file(path: Path):
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


async def create_full_backup_file():
    """Snapshot state, results, histories, owner source inventory, bot destinations and app data.

    The ZIP is encrypted with SESSION_KEY before it is written or sent to Telegram.
    Environment variables and raw bot tokens are never included.
    """
    BACKUP_DIR.mkdir(parents=True, exist_ok=True)
    try:
        await refresh_bot_chat_inventory(force=True)
    except Exception as exc:
        print("[BACKUP BOT INVENTORY]", type(exc).__name__)
    try:
        await sync_owner_dialog_sources(force=False)
    except Exception as exc:
        print("[BACKUP OWNER INVENTORY]", type(exc).__name__)
    save_state()
    if PROXYHUNTER is not None:
        try:
            PROXYHUNTER.checkpoint()
        except Exception as exc:
            print("[BACKUP SQLITE CHECKPOINT]", type(exc).__name__)

    created = datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S")
    with tempfile.TemporaryDirectory(prefix="ppbackup_", dir=str(BACKUP_DIR)) as temp_dir:
        stage = Path(temp_dir) / "payload"
        stage.mkdir(parents=True, exist_ok=True)
        included = []
        for source in DATA_DIR.rglob("*"):
            if not source.is_file():
                continue
            try:
                relative = source.relative_to(DATA_DIR)
            except ValueError:
                continue
            if not relative.parts or relative.parts[0] == "backups":
                continue
            if source.name in (".env", "env", "credentials.json") or source.name.endswith((".tmp", ".wal", ".shm")):
                continue
            target = stage / relative
            target.parent.mkdir(parents=True, exist_ok=True)
            if source.suffix.lower() in (".sqlite", ".sqlite3", ".session"):
                _sqlite_consistent_copy(source, target)
            else:
                shutil.copy2(source, target)
            included.append(str(relative).replace("\\", "/"))

        # Explicit inventory helps the owner identify chats missed by an earlier backup.
        inventory = {
            "created_utc": datetime.now(timezone.utc).isoformat(),
            "bot_member_chats": [x for x in STATE.get("bot_chat_inventory", {}).get("items", [])
                                 if isinstance(x, dict) and x.get("membership_verified") is True
                                 and x.get("membership_status") == "active"],
            "owner_sources": list(telegram_source_registry().get("items", {}).values()),
            "selected_publish_targets": PROXYHUNTER.cfg().get("publish_targets", []) if PROXYHUNTER else [],
            "note": "Backup saves inventory/settings only; Telegram membership itself is controlled by Telegram and is not recreated by restore.",
        }
        (stage / "backup_inventory.json").write_text(json.dumps(inventory, ensure_ascii=False, indent=2), encoding="utf-8")
        included.append("backup_inventory.json")
        file_hashes = {}
        for name in included:
            path = stage / name
            if path.exists():
                file_hashes[name] = {"size": path.stat().st_size, "sha256": _sha256_file(path)}
        manifest = {
            "format": "PIUPIU_FULL_BACKUP", "version": 1,
            "created_utc": datetime.now(timezone.utc).isoformat(),
            "file_count": len(file_hashes), "files": file_hashes,
        }
        (stage / "manifest.json").write_text(json.dumps(manifest, ensure_ascii=False, indent=2), encoding="utf-8")

        zip_buffer = io.BytesIO()
        with zipfile.ZipFile(zip_buffer, "w", compression=zipfile.ZIP_DEFLATED, compresslevel=6) as archive:
            for path in stage.rglob("*"):
                if path.is_file():
                    archive.write(path, path.relative_to(stage).as_posix())
        encrypted = FERNET.encrypt(zip_buffer.getvalue())
        backup_path = BACKUP_DIR / f"PiuPiu_Full_Backup_{created}.ppbackup"
        temp_output = backup_path.with_suffix(".tmp")
        temp_output.write_bytes(encrypted)
        try:
            temp_output.chmod(0o600)
        except OSError:
            pass
        temp_output.replace(backup_path)

    backup_cfg = STATE.setdefault("backup", {})
    backup_cfg["last_created"] = int(time.time())
    backup_cfg["last_file"] = backup_path.name
    save_state()
    # Keep a rolling history of the latest 10 encrypted backup files.
    backups = sorted(BACKUP_DIR.glob("*.ppbackup"), key=lambda x: x.stat().st_mtime, reverse=True)
    for old in backups[10:]:
        try:
            old.unlink()
        except OSError:
            pass
    return backup_path, len(included)


async def add_bot_publish_destination_manually(identifier, forwarded_message=None):
    """Add a publish destination only after confirming the BOT account is a member."""
    if bot is None:
        raise RuntimeError("اتصال بات در دسترس نیست.")
    entity = None
    if forwarded_message is not None:
        fwd = getattr(forwarded_message, "fwd_from", None)
        from_id = getattr(fwd, "from_id", None) if fwd else None
        if from_id is not None:
            try:
                entity = await bot.get_entity(from_id)
            except Exception:
                entity = None
    if entity is None:
        value = str(identifier or "").strip()
        value = re.sub(r"^https?://t\.me/", "", value, flags=re.I).strip("/")
        if value.startswith("t.me/"):
            value = value[5:]
        if value.startswith("@"):
            value = value[1:]
        if not value:
            raise ValueError("لینک عمومی، @username یا شناسه عددی را بفرست.")
        if value.lstrip("-").isdigit():
            entity = await bot.get_entity(int(value))
        elif re.fullmatch(r"[A-Za-z0-9_]{5,64}", value):
            entity = await bot.get_entity("@" + value)
        else:
            raise ValueError("قالب ورودی معتبر نیست. برای مقصد خصوصی یک پیام از همان گروه را فوروارد کن.")
    peer_id = int(utils.get_peer_id(entity))
    items = await refresh_bot_chat_inventory(force=True)
    inventory_row = next((x for x in items if int(x.get("peer_id", 0)) == peer_id), None)
    if inventory_row is None:
        raise ValueError("عضویت بات هنوز با دریافت رویداد تلگرام تأیید نشده است. بات را به مقصد اضافه کن؛ سپس در گروه یک پیام/دستور بفرست یا در کانال یک پست جدید منتشر کن و دوباره همگام‌سازی کن.")
    if not inventory_row.get("can_post", False):
        raise ValueError("عضویت دیده شده، اما مجوز ارسال پیام برای بات تأیید نشده است. در کانال، مجوز Post Messages لازم است.")
    if peer_id in {int(pid) for pid in telegram_source_registry().get("items", {}) if str(pid).lstrip("-").isdigit()}:
        raise ValueError("این چت در فهرست منابع استخراج است و فقط‌خواندنی محسوب می‌شود؛ برای جلوگیری از ارسال در منابع، مقصد انتشار نمی‌شود.")
    cfg = PROXYHUNTER.cfg()
    kind = inventory_row.get("kind", "group")
    target = {"peer_id": peer_id, "title": inventory_row.get("title") or str(peer_id),
              "kind": kind, "owner_managed": False}
    targets = cfg.setdefault("publish_targets", [])
    targets = [x for x in targets if int(x.get("peer_id", 0) or 0) != peer_id]
    targets.append(target)
    cfg["publish_targets"] = targets[-1000:]
    row = ensure_destination_row(cfg, peer_id, target["title"], kind, False, False)
    row["selected_for_publish"] = True
    save_state()
    return target


async def send_full_backup_to_owner():
    path, file_count = await create_full_backup_file()
    await bot.send_file(OWNER_ID, str(path), caption=(
        "📦 <b>پشتیبان کامل ساخته شد</b>\n"
        f"فایل‌ها و پایگاه‌های داده: {file_count}\n"
        "محتوا شامل نتایج Proxy/Config، تنظیمات، سوابق ServiceWatch، فهرست منابع مالک، "
        "مقصدهای فعلی بات و سشن‌های رمزنگاری‌شده است.\n"
        "فایل با SESSION_KEY رمزنگاری شده؛ کلید آن را گم نکن."
    ), parse_mode="html")
    return path


async def restore_full_backup_bytes(encrypted_data: bytes):
    """Restore a validated encrypted backup. The active bot session is staged for next restart."""
    if not encrypted_data or len(encrypted_data) > 100 * 1024 * 1024:
        raise ValueError("حجم فایل بکاپ نامعتبر یا بیش از ۱۰۰ مگابایت است.")
    try:
        plain = FERNET.decrypt(encrypted_data)
    except Exception as exc:
        raise ValueError("رمزگشایی ناموفق؛ SESSION_KEY باید همان کلید زمان ساخت بکاپ باشد.") from exc
    with zipfile.ZipFile(io.BytesIO(plain), "r") as archive:
        names = archive.namelist()
        if "manifest.json" not in names:
            raise ValueError("فایل بکاپ معتبر نیست؛ manifest پیدا نشد.")
        manifest = json.loads(archive.read("manifest.json").decode("utf-8"))
        if manifest.get("format") != "PIUPIU_FULL_BACKUP" or int(manifest.get("version", 0)) != 1:
            raise ValueError("نسخه یا قالب بکاپ پشتیبانی نمی‌شود.")
        declared = manifest.get("files", {})
        total_size = sum(int(v.get("size", 0)) for v in declared.values() if isinstance(v, dict))
        if total_size > 250 * 1024 * 1024 or len(declared) > 10000:
            raise ValueError("محتوای بکاپ از محدودهٔ مجاز بیشتر است.")
        with tempfile.TemporaryDirectory(prefix="pprestore_", dir=str(BACKUP_DIR)) as tmpdir:
            stage = Path(tmpdir)
            verified = []
            for name, metadata in declared.items():
                relative = Path(name)
                if relative.is_absolute() or ".." in relative.parts or name.startswith(("/", "\\")):
                    raise ValueError("مسیر نامعتبر داخل بکاپ شناسایی شد.")
                if name not in names or name in ("manifest.json",):
                    continue
                data = archive.read(name)
                if len(data) != int(metadata.get("size", -1)):
                    raise ValueError(f"اندازه فایل داخل بکاپ درست نیست: {name}")
                if hashlib.sha256(data).hexdigest() != str(metadata.get("sha256", "")):
                    raise ValueError(f"بررسی صحت فایل ناموفق بود: {name}")
                dest = stage / relative
                dest.parent.mkdir(parents=True, exist_ok=True)
                dest.write_bytes(data)
                verified.append((name, dest))
            if not verified:
                raise ValueError("بکاپ هیچ فایل قابل‌بازیابی ندارد.")
            # Preserve the old state and DB in a rollback folder before replacing anything.
            rollback = BACKUP_DIR / ("pre_restore_" + datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S"))
            rollback.mkdir(parents=True, exist_ok=True)
            restored = []
            for name, staged in verified:
                rel = Path(name)
                if not rel.parts or rel.parts[0] in ("backups",) or name == "backup_inventory.json" or rel.suffix.lower() in (".wal", ".shm"):
                    continue
                target = DATA_DIR / rel
                target.parent.mkdir(parents=True, exist_ok=True)
                if target.exists():
                    old = rollback / rel
                    old.parent.mkdir(parents=True, exist_ok=True)
                    shutil.copy2(target, old)
                # Never replace the live SQLite session while Telethon has it open.
                if target.name == "service_bot.session":
                    pending = DATA_DIR / "service_bot.session.pending_restore"
                    shutil.copy2(staged, pending)
                    restored.append("service_bot.session (برای راه‌اندازی بعدی آماده شد)")
                    continue
                temp_target = target.with_name(target.name + ".restore_tmp")
                shutil.copy2(staged, temp_target)
                temp_target.replace(target)
                restored.append(name)
            inventory_path = stage / "backup_inventory.json"
            inventory = {}
            if inventory_path.exists():
                inventory = json.loads(inventory_path.read_text(encoding="utf-8"))
            load_state()
            if inventory:
                old_bot_inventory = inventory.get("bot_member_chats", [])
                STATE.setdefault("backup", {})["last_restored_bot_inventory"] = old_bot_inventory
                STATE.setdefault("backup", {})["last_restored_owner_sources"] = inventory.get("owner_sources", [])
                STATE.setdefault("backup", {})["last_restored_publish_targets"] = inventory.get("selected_publish_targets", [])
                # Historical membership in a backup is a recovery hint, not proof of present membership.
                restored_inv = STATE.setdefault("bot_chat_inventory", {})
                restored_inv["items"] = [dict(x, membership_verified=False, membership_status="needs_reconfirm", can_post=False)
                                          for x in old_bot_inventory if isinstance(x, dict)]
                restored_servicewatch = STATE.setdefault("servicewatch", {})
                for target in restored_servicewatch.get("publish_targets", []):
                    if isinstance(target, dict):
                        target["requires_manual_reenable"] = True
            STATE.setdefault("backup", {})["last_restore_at"] = int(time.time())
            STATE.setdefault("backup", {})["last_restore_files"] = restored[:500]
            save_state()
    # Refresh the live owner session from restored encrypted data, if present.
    global owner_client, BOT_MEMBER_CHAT_IDS, BOT_MEMBER_LAST_REFRESH
    if owner_client is not None:
        try:
            await owner_client.disconnect()
        except Exception:
            pass
        owner_client = None
    BOT_MEMBER_CHAT_IDS = set()
    BOT_MEMBER_LAST_REFRESH = 0.0
    if OWNER_SESSION_FILE.exists():
        STATE["owner_session_disabled"] = False
        STATE["owner_session_use_file"] = True
        await load_owner_session()
    save_state()
    return {"restored": len(restored), "files": restored[:30], "rollback": str(rollback)}


def apply_pending_bot_session_restore():
    """Install the backed-up Telethon bot session before a process reconnects."""
    pending = DATA_DIR / "service_bot.session.pending_restore"
    current = Path(str(BOT_SESSION_FILE) + ".session")
    if not pending.exists():
        return False
    try:
        if current.exists():
            current.replace(current.with_suffix(current.suffix + ".pre_restore"))
        pending.replace(current)
        return True
    except Exception as exc:
        print("[BOT SESSION RESTORE ERROR]", type(exc).__name__)
        return False


# Compatibility name used by the extracted Piu Piu task functions.
save_bot_state = save_state

bot = None
owner_client = None
PROXYHUNTER = None
PROXYFINDER = None
V2RAYFINDER = None
BOT_USER_ID = None
BOT_MEMBER_CHAT_IDS = set()
BOT_MEMBER_LAST_REFRESH = 0.0
PIU_DUNGEON_INTERVAL = 3 * 60 * 60
PIU_TASKS = {}
PIU_LOCKS = {'dungeon': asyncio.Lock(), 'treasury': asyncio.Lock()}
FLOWS = {}
BACKGROUND_TASK = None
OWNER_LOGIN_CLIENT = None  # temporary Telethon client during in-bot login; memory only
OWNER_LOGIN_LOCK = asyncio.Lock()
OWNER_LOGIN_TIMER_TASK = None
OWNER_DIALOG_SYNC_LOCK = asyncio.Lock()
OWNER_GLOBAL_SEARCH_LOCK = asyncio.Lock()
OWNER_SOURCE_SCAN_LOCK = asyncio.Lock()
OWNER_SOURCE_LIVE_TEST_LOCK = asyncio.Lock()
OWNER_SOURCE_EVENT_CLIENT = None
OWNER_SOURCE_EVENT_HANDLER = None
OWNER_NOTIFY_LOCK = asyncio.Lock()
OWNER_NOTIFY_DEDUPE_SECONDS = 300


def get_owner_user_client():
    global owner_client
    if owner_client is not None and owner_client.is_connected():
        return owner_client
    return None

async def owner_session_authorized():
    c = get_owner_user_client()
    if c is None:
        return False
    try:
        return bool(await c.is_user_authorized())
    except Exception:
        return False

async def load_owner_session():
    """Load only an encrypted owner session and verify its Telegram user ID."""
    global owner_client
    if STATE.get('owner_session_disabled'):
        print('[OWNER SESSION] disabled by owner')
        return False
    current = get_owner_user_client()
    if current is not None:
        try:
            if await current.is_user_authorized():
                return True
        except Exception:
            pass
    try:
        # A session created from the in-bot keypad takes precedence over an older
        # environment value. This choice is persisted in bot_state.json.
        if OWNER_SESSION_FILE.exists():
            encrypted = OWNER_SESSION_FILE.read_bytes()
        else:
            return False
        session_string = FERNET.decrypt(encrypted).decode('utf-8')
        candidate = TelegramClient(StringSession(session_string), API_ID, API_HASH)
        await candidate.connect()
        if not await candidate.is_user_authorized():
            await candidate.disconnect()
            return False
        me = await candidate.get_me()
        if int(me.id) != OWNER_ID:
            await candidate.disconnect()
            raise RuntimeError('سشن ذخیره‌شده متعلق به OWNER_ID نیست')
        old = owner_client
        owner_client = candidate
        if old is not None and old is not candidate:
            try:
                await old.disconnect()
            except Exception:
                pass
        print('[OWNER SESSION] authorized')
        return True
    except Exception as exc:
        print('[OWNER SESSION LOAD ERROR]', type(exc).__name__, str(exc)[:180])
        return False

async def save_owner_session(client=None):
    c = client or get_owner_user_client()
    if c is None:
        raise RuntimeError('سشن مالک متصل نیست')
    encrypted = FERNET.encrypt(c.session.save().encode('utf-8'))
    tmp = OWNER_SESSION_FILE.with_suffix('.tmp')
    tmp.write_bytes(encrypted)
    try:
        tmp.chmod(0o600)
    except OSError:
        pass
    tmp.replace(OWNER_SESSION_FILE)


# Piu Piu requests share one conservative self-session throttle. Telegram FloodWait
# is persisted and respected; no retries, account rotation, or bypass are attempted.
OWNER_API_LOCK = asyncio.Lock()
OWNER_API_LAST_CALL = 0.0
OWNER_API_MIN_SPACING = 1.4


def owner_api_pause_remaining():
    return max(0, int(float(STATE.get("owner_api_pause_until", 0) or 0) - time.time() + 0.999))


def record_owner_floodwait(exc, source="owner_session"):
    seconds = max(60, int(getattr(exc, "seconds", 60) or 60))
    until = time.time() + seconds + 5
    STATE["owner_api_pause_until"] = max(float(STATE.get("owner_api_pause_until", 0) or 0), until)
    print("[OWNER API FLOOD WAIT]", source, seconds)
    try:
        save_state()
    except Exception:
        pass
    return seconds


class OwnerApiPaused(RuntimeError):
    pass


async def owner_api_call(method, *args, source="piu", **kwargs):
    """Rate-limit a self-session API request and stop immediately on FloodWait."""
    global OWNER_API_LAST_CALL
    async with OWNER_API_LOCK:
        remaining = owner_api_pause_remaining()
        if remaining > 0:
            raise OwnerApiPaused(f"سشن مالک به احترام محدودیت تلگرام {remaining} ثانیه در مکث است.")
        delay = OWNER_API_MIN_SPACING - (time.monotonic() - OWNER_API_LAST_CALL)
        if delay > 0:
            await asyncio.sleep(delay)
        try:
            result = await method(*args, **kwargs)
            OWNER_API_LAST_CALL = time.monotonic()
            return result
        except FloodWaitError as exc:
            record_owner_floodwait(exc, source)
            raise

async def notify_owner(text, buttons=None):
    """Suppress identical owner DMs briefly so retries/restarts cannot flood the private chat."""
    stable_lines = []
    for line in str(text or '').splitlines():
        if '🕒' in line or re.search(r'20\d{2}-\d{2}-\d{2}\s+\d{2}:\d{2}', line):
            continue
        stable_lines.append(line.strip())
    digest = hashlib.sha256('\n'.join(stable_lines).encode('utf-8')).hexdigest()
    async with OWNER_NOTIFY_LOCK:
        now = time.time()
        history = STATE.setdefault('owner_notification_dedupe', {})
        previous = float(history.get(digest, 0) or 0)
        if now - previous < OWNER_NOTIFY_DEDUPE_SECONDS:
            print('[OWNER NOTIFY DEDUPE] repeated notification suppressed')
            return False
        history[digest] = now
        for key, stamp in list(history.items()):
            if now - float(stamp or 0) > 86400:
                history.pop(key, None)
        save_state()
        try:
            await bot.send_message(OWNER_ID, text, buttons=buttons, parse_mode='html', link_preview=False)
            return True
        except Exception as exc:
            history.pop(digest, None)
            save_state()
            print('[OWNER NOTIFY ERROR]', type(exc).__name__, str(exc)[:160])
            return False

async def show(event, text, buttons=None):
    """Edit the existing panel; never create a second message as an error fallback."""
    try:
        await event.edit(text, buttons=buttons, parse_mode='html', link_preview=False)
    except Exception as exc:
        # A failed edit must not turn into a fresh private message. In particular,
        # MessageNotModified and transient RPC failures used to create duplicates.
        print('[PANEL EDIT ERROR]', type(exc).__name__, str(exc)[:140])
        try:
            await event.answer('پنل به‌روزرسانی نشد؛ دوباره /start را بزن.', alert=True)
        except Exception:
            pass

def owner_login_pad_view(flow):
    """Show a glass-style inline keypad. OTP digits are masked in the message."""
    step = str(flow.get('step', ''))
    if step == 'owner_login_phone':
        title = '📱 شماره را با کد کشور وارد کن؛ نمونه: +491234567890'
        raw = str(flow.get('buffer', ''))
        shown = html.escape(raw) if raw else '—'
        note = 'شماره فقط در حافظهٔ موقت فرایند ورود نگه داشته می‌شود.'
        rows = [
            [Button.inline('1', data=b'loginpad:1'), Button.inline('2', data=b'loginpad:2'), Button.inline('3', data=b'loginpad:3')],
            [Button.inline('4', data=b'loginpad:4'), Button.inline('5', data=b'loginpad:5'), Button.inline('6', data=b'loginpad:6')],
            [Button.inline('7', data=b'loginpad:7'), Button.inline('8', data=b'loginpad:8'), Button.inline('9', data=b'loginpad:9')],
            [Button.inline('+', data=b'loginpad:plus'), Button.inline('0', data=b'loginpad:0'), Button.inline('⌫', data=b'loginpad:back')],
            [Button.inline('🧹 پاک‌کردن', data=b'loginpad:clear'), Button.inline('✅ ارسال شماره', data=b'loginpad:ok')],
            [Button.inline('❌ لغو اتصال', data=b'loginpad:cancel')],
        ]
    else:
        title = '🔢 کد ورود ارسال‌شده از طرف تلگرام را با دکمه‌ها وارد کن.'
        raw = str(flow.get('buffer', ''))
        shown = ('•' * len(raw)) if raw else '—'
        note = 'کد در پیام یا لاگ چاپ نمی‌شود و پس از پایان ورود از حافظه پاک می‌شود.'
        rows = [
            [Button.inline('1', data=b'loginpad:1'), Button.inline('2', data=b'loginpad:2'), Button.inline('3', data=b'loginpad:3')],
            [Button.inline('4', data=b'loginpad:4'), Button.inline('5', data=b'loginpad:5'), Button.inline('6', data=b'loginpad:6')],
            [Button.inline('7', data=b'loginpad:7'), Button.inline('8', data=b'loginpad:8'), Button.inline('9', data=b'loginpad:9')],
            [Button.inline('⌫', data=b'loginpad:back'), Button.inline('0', data=b'loginpad:0'), Button.inline('🧹', data=b'loginpad:clear')],
            [Button.inline('✅ تأیید کد', data=b'loginpad:ok')],
            [Button.inline('❌ لغو اتصال', data=b'loginpad:cancel')],
        ]
    text = (
        '🔐 <b>اتصال سشن مالک از داخل ربات</b>\n━━━━━━━━━━━━━━━━━━\n'
        + title + f'\n\n<b>ورودی:</b> <code>{shown}</code>\n\n'
        + note
    )
    return text, rows


async def owner_login_timeout_watch(user_id, flow_id):
    """Auto-close abandoned login attempts after the short in-memory TTL."""
    await asyncio.sleep(OWNER_LOGIN_TIMEOUT + 2)
    flow = FLOWS.get(int(user_id))
    if flow and flow.get('owner_login') and flow.get('flow_id') == flow_id:
        if float(flow.get('expires_at', 0) or 0) <= time.time():
            await owner_login_cleanup(user_id)
            await notify_owner('⌛ فرایند اتصال سشن به‌دلیل عدم تکمیل منقضی شد؛ هیچ کد یا سشن ناقصی ذخیره نشد.',
                               buttons=[[Button.inline('🔐 مدیریت اتصال', data=b'login_info')]])


def schedule_owner_login_timeout(user_id, flow):
    global OWNER_LOGIN_TIMER_TASK
    current = OWNER_LOGIN_TIMER_TASK
    if current is not None and not current.done():
        current.cancel()
    OWNER_LOGIN_TIMER_TASK = asyncio.create_task(
        owner_login_timeout_watch(int(user_id), str(flow.get('flow_id', ''))),
        name='owner-login-timeout'
    )


async def owner_login_cleanup(user_id=OWNER_ID, remove_flow=True):
    """Disconnect an incomplete login client and erase temporary OTP state."""
    global OWNER_LOGIN_CLIENT, OWNER_LOGIN_TIMER_TASK
    timer = OWNER_LOGIN_TIMER_TASK
    OWNER_LOGIN_TIMER_TASK = None
    if timer is not None and timer is not asyncio.current_task() and not timer.done():
        timer.cancel()
    client = OWNER_LOGIN_CLIENT
    OWNER_LOGIN_CLIENT = None
    if remove_flow:
        flow = FLOWS.get(int(user_id))
        if flow and flow.get('owner_login'):
            FLOWS.pop(int(user_id), None)
    if client is not None:
        try:
            await client.disconnect()
        except Exception:
            pass


async def owner_login_begin(event, user_id):
    """Open phone keypad; never start a second concurrent login attempt."""
    global OWNER_LOGIN_CLIENT
    if await owner_session_authorized():
        await show(event, '✅ سشن مالک از قبل متصل است.', [[Button.inline('🔌 مدیریت اتصال', data=b'login_info')]])
        return
    async with OWNER_LOGIN_LOCK:
        current = FLOWS.get(int(user_id))
        if current and current.get('owner_login'):
            text, rows = owner_login_pad_view(current)
            await show(event, 'یک فرایند اتصال از قبل باز است. همان را ادامه بده.\n\n' + text, rows)
            return
        if OWNER_LOGIN_CLIENT is not None:
            await owner_login_cleanup(user_id, remove_flow=False)
        FLOWS[int(user_id)] = {
            'owner_login': True, 'step': 'owner_login_phone', 'buffer': '',
            'expires_at': time.time() + OWNER_LOGIN_TIMEOUT,
            'message_id': getattr(event, 'message_id', None),
            'flow_id': uuid.uuid4().hex,
        }
        schedule_owner_login_timeout(user_id, FLOWS[int(user_id)])
        text, rows = owner_login_pad_view(FLOWS[int(user_id)])
        await show(event, text, rows)


async def owner_login_callback(event, user_id, action_arg):
    """Handle phone/OTP keypad callbacks; keep secrets in RAM only."""
    global OWNER_LOGIN_CLIENT, OWNER_LOGIN_TIMER_TASK, owner_client
    flow = FLOWS.get(int(user_id))
    if not flow or not flow.get('owner_login'):
        await event.answer('فرایند اتصال منقضی شده؛ دوباره شروع کن.', alert=True)
        return
    expected_message_id = flow.get('message_id')
    if expected_message_id and getattr(event, 'message_id', None) != expected_message_id:
        await event.answer('این صفحه‌کلید قدیمی است؛ از آخرین پیام اتصال استفاده کن.', alert=True)
        return
    if float(flow.get('expires_at', 0) or 0) < time.time():
        await owner_login_cleanup(user_id)
        await show(event, '⌛ زمان ورود تمام شد. برای امنیت، دوباره از پنل شروع کن.', [[Button.inline('🔐 شروع اتصال', data=b'login_start')]])
        return
    if flow.get('processing'):
        await event.answer('درخواست قبلی هنوز در حال انجام است؛ کمی صبر کن.', alert=True)
        return

    current = str(flow.get('buffer', ''))
    step = str(flow.get('step', ''))
    if action_arg.isdigit() and len(action_arg) == 1:
        max_len = 16 if step == 'owner_login_phone' else 8
        if len(current) >= max_len:
            await event.answer(f'حداکثر {max_len} رقم مجاز است.', alert=True)
            return
        flow['buffer'] = current + action_arg
    elif action_arg == 'plus' and step == 'owner_login_phone':
        if not current:
            flow['buffer'] = '+'
        else:
            await event.answer('علامت + فقط باید در ابتدای شماره باشد.', alert=True)
            return
    elif action_arg == 'back':
        flow['buffer'] = current[:-1]
    elif action_arg == 'clear':
        flow['buffer'] = ''
    elif action_arg == 'cancel':
        await owner_login_cleanup(user_id)
        await show(event, 'اتصال لغو شد؛ کد یا شماره‌ای ذخیره نشد.', [[Button.inline('🔐 مدیریت اتصال', data=b'login_info')]])
        return
    elif action_arg == 'ok':
        if step == 'owner_login_phone':
            phone = str(flow.get('buffer', '')).strip()
            if not re.fullmatch(r'\+[1-9]\d{7,14}', phone):
                await event.answer('شماره باید با + و کد کشور باشد؛ نمونه: +491234567890', alert=True)
                return
            flow['processing'] = True
            await event.answer('در حال درخواست کد از تلگرام…')
            temp = TelegramClient(StringSession(), API_ID, API_HASH)
            try:
                await temp.connect()
                if await temp.is_user_authorized():
                    await temp.disconnect()
                    await owner_login_cleanup(user_id)
                    await show(event, 'این نشست موقت از قبل مجاز بود؛ برای جلوگیری از ساخت نشست دوم، ورود تازه متوقف شد.', [[Button.inline('⬅️ مدیریت اتصال', data=b'login_info')]])
                    return
                sent = await temp.send_code_request(phone)
                OWNER_LOGIN_CLIENT = temp
                flow['phone'] = phone
                flow['phone_code_hash'] = sent.phone_code_hash
                flow['step'] = 'owner_login_code'
                flow['buffer'] = ''
                flow['processing'] = False
                flow['expires_at'] = time.time() + OWNER_LOGIN_TIMEOUT
                flow['delivery_type'] = type(getattr(sent, 'type', None)).__name__
                schedule_owner_login_timeout(user_id, flow)
                text, rows = owner_login_pad_view(flow)
                await show(event, '📨 درخواست کد فقط یک‌بار ارسال شد. کد تازهٔ تلگرام را وارد کن.\n\n' + text, rows)
                return
            except PhoneNumberInvalidError:
                try: await temp.disconnect()
                except Exception: pass
                await owner_login_cleanup(user_id)
                await show(event, 'شماره پذیرفته نشد. بررسی کن کد کشور و شماره درست باشند و تلاش‌های پیاپی انجام نده.', [[Button.inline('🔄 تلاش دوباره', data=b'login_start')], [Button.inline('لغو', data=b'login_info')]])
                return
            except FloodWaitError as exc:
                try: await temp.disconnect()
                except Exception: pass
                await owner_login_cleanup(user_id)
                seconds = max(1, int(getattr(exc, 'seconds', 0) or 0))
                await show(event, f'تلگرام درخواست مکث کرده است. تا {seconds} ثانیه تلاش دیگری نکن.', [[Button.inline('⬅️ مدیریت اتصال', data=b'login_info')]])
                return
            except Exception as exc:
                try: await temp.disconnect()
                except Exception: pass
                await owner_login_cleanup(user_id)
                print('[OWNER LOGIN REQUEST ERROR]', type(exc).__name__)
                await show(event, f'درخواست ورود انجام نشد ({type(exc).__name__}). کمی بعد وضعیت نشست‌ها را بررسی کن.', [[Button.inline('⬅️ مدیریت اتصال', data=b'login_info')]])
                return
        elif step == 'owner_login_code':
            code = str(flow.get('buffer', '')).strip()
            if not code.isdigit() or not 4 <= len(code) <= 8:
                await event.answer('کد باید ۴ تا ۸ رقم داشته باشد.', alert=True)
                return
            temp = OWNER_LOGIN_CLIENT
            if temp is None or not temp.is_connected():
                await owner_login_cleanup(user_id)
                await show(event, 'اتصال موقت از بین رفته است؛ ورود را دوباره از ابتدا شروع کن.', [[Button.inline('🔐 شروع اتصال', data=b'login_start')]])
                return
            flow['processing'] = True
            await event.answer('کد بررسی می‌شود…')
            try:
                await temp.sign_in(phone=flow['phone'], code=code, phone_code_hash=flow['phone_code_hash'])
                me = await temp.get_me()
                if int(me.id) != int(OWNER_ID):
                    await temp.log_out()
                    await owner_login_cleanup(user_id)
                    await show(event, 'این شماره با OWNER_ID تنظیم‌شده مطابقت ندارد؛ سشن ذخیره نشد.', [[Button.inline('🔐 شروع دوباره', data=b'login_start')]])
                    return
                await save_owner_session(temp)
                old = owner_client
                owner_client = temp
                attach_owner_source_live_handler(temp)
                OWNER_LOGIN_CLIENT = None
                STATE['owner_session_disabled'] = False
                STATE['owner_session_use_file'] = True
                save_state()
                FLOWS.pop(int(user_id), None)
                timer = OWNER_LOGIN_TIMER_TASK
                OWNER_LOGIN_TIMER_TASK = None
                if timer is not None and not timer.done(): timer.cancel()
                if old is not None and old is not temp:
                    try: await old.disconnect()
                    except Exception: pass
                if piu_config().get('enabled') and piu_config().get('chat_id'):
                    piu_start_tasks()
                await show(event, '✅ <b>سشن مالک با موفقیت متصل شد.</b>\nسشن به‌صورت رمزنگاری‌شده در فضای پایدار برنامه ذخیره شد؛ کد ورود در فایل یا گزارش ذخیره نشد.', [[Button.inline('🔄 بررسی اتصال', data=b'login_info')], [Button.inline('⬅️ منوی اصلی', data=b'menu')]])
                return
            except SessionPasswordNeededError:
                await owner_login_cleanup(user_id)
                await show(event, 'تلگرام رمز دومرحله‌ای درخواست کرده است. چون این ورود از پنل فعلی فقط کد عددی می‌پذیرد، برای امنیت متوقف شد؛ هیچ رمزی در ربات درخواست یا ذخیره نمی‌شود.', [[Button.inline('⬅️ مدیریت اتصال', data=b'login_info')]])
                return
            except PhoneCodeInvalidError:
                flow['buffer'] = ''
                flow['processing'] = False
                flow['invalid_tries'] = int(flow.get('invalid_tries', 0)) + 1
                if flow['invalid_tries'] >= 2:
                    await owner_login_cleanup(user_id)
                    await show(event, 'کد دو بار پذیرفته نشد؛ برای جلوگیری از محدودیت، این تلاش بسته شد. کد قدیمی را دوباره استفاده نکن.', [[Button.inline('⬅️ مدیریت اتصال', data=b'login_info')]])
                    return
                text, rows = owner_login_pad_view(flow)
                await show(event, 'کد پذیرفته نشد. کد را از همان پیام تازهٔ تلگرام بررسی کن؛ یک تلاش دیگر باقی مانده است.\n\n' + text, rows)
                return
            except PhoneCodeExpiredError:
                await owner_login_cleanup(user_id)
                await show(event, 'کد ورود منقضی شده است. این تلاش بسته شد؛ درخواست کدهای پشت‌سرهم نفرست.', [[Button.inline('⬅️ مدیریت اتصال', data=b'login_info')]])
                return
            except FloodWaitError as exc:
                seconds = max(1, int(getattr(exc, 'seconds', 0) or 0))
                await owner_login_cleanup(user_id)
                await show(event, f'تلگرام درخواست مکث کرده است. تا {seconds} ثانیه ورود دیگری انجام نده.', [[Button.inline('⬅️ مدیریت اتصال', data=b'login_info')]])
                return
            except Exception as exc:
                await owner_login_cleanup(user_id)
                print('[OWNER LOGIN SIGNIN ERROR]', type(exc).__name__)
                await show(event, f'ورود کامل نشد ({type(exc).__name__}). هیچ کدی در گزارش ثبت نشده است.', [[Button.inline('⬅️ مدیریت اتصال', data=b'login_info')]])
                return
        else:
            await event.answer('مرحلهٔ ورود معتبر نیست؛ دوباره شروع کن.', alert=True)
            return
    else:
        await event.answer('دکمه نامعتبر است.', alert=True)
        return

    text, rows = owner_login_pad_view(flow)
    await show(event, text, rows)


def numeric_pad_view(flow):
    """Render an inline numeric keypad; digits appear in this bot message."""
    step = str(flow.get('step', ''))
    prompts = {
        'piu_interval': 'فاصله خزانه Piu Piu را انتخاب کن؛ ۵ تا ۱۴۴۰ دقیقه.',
        'dest_interval': 'فاصله انتشار Proxy/Config برای این مقصد؛ ۵ تا ۱۴۴۰ دقیقه.',
        'dest_status_interval': 'فاصله گزارش سلامت برای این مقصد؛ ۵ تا ۱۴۴۰ دقیقه.',
    }
    value = str(flow.get('buffer', ''))
    shown = html.escape(value) if value else '—'
    text = (
        '🔢 <b>صفحه‌کلید عددی</b>\n━━━━━━━━━━━━━━━━━━\n'
        + prompts.get(step, 'عدد را وارد کن.')
        + f'\n\n<b>مقدار انتخاب‌شده:</b> <code>{shown}</code>'
        + '\n\nبا لمس هر رقم، همان رقم به مقدار بالا اضافه می‌شود.'
    )
    rows = [
        [Button.inline('1', data=b'np:1'), Button.inline('2', data=b'np:2'), Button.inline('3', data=b'np:3')],
        [Button.inline('4', data=b'np:4'), Button.inline('5', data=b'np:5'), Button.inline('6', data=b'np:6')],
        [Button.inline('7', data=b'np:7'), Button.inline('8', data=b'np:8'), Button.inline('9', data=b'np:9')],
        [Button.inline('⌫ حذف آخرین رقم', data=b'np:back'), Button.inline('0', data=b'np:0'), Button.inline('🧹 پاک‌کردن', data=b'np:clear')],
        [Button.inline('✅ تأیید عدد', data=b'np:ok'), Button.inline('❌ لغو', data=b'np:cancel')],
    ]
    return text, rows


async def open_numeric_pad(event, user_id, step, peer_id=None):
    flow = {'step': step, 'numeric_pad': True, 'buffer': ''}
    if peer_id is not None:
        flow['peer_id'] = str(peer_id)
    FLOWS[user_id] = flow
    text, rows = numeric_pad_view(flow)
    await show(event, text, rows)


async def finish_numeric_pad(event, user_id, flow):
    step = flow.get('step')
    raw_value = str(flow.get('buffer', '')).strip()
    if not raw_value.isdigit():
        await event.answer('ابتدا با دکمه‌های عددی مقدار را وارد کن.', alert=True)
        return
    value = int(raw_value)
    if not 5 <= value <= 1440:
        await event.answer('عدد باید بین ۵ تا ۱۴۴۰ دقیقه باشد.', alert=True)
        return

    if step == 'piu_interval':
        piu_config()['treasury_interval_minutes'] = value
        save_state()
        FLOWS.pop(user_id, None)
        text, rows = piu_panel()
        await show(event, f'✅ فاصله خزانه روی {value} دقیقه تنظیم شد.\n\n' + text, rows)
        return

    if step in ('dest_interval', 'dest_status_interval'):
        peer_key = str(flow.get('peer_id', ''))
        try:
            row = destination_row_for_ui(peer_key)
        except Exception:
            FLOWS.pop(user_id, None)
            await event.answer('مقصد دیگر در دسترس نیست؛ دوباره آن را انتخاب کن.', alert=True)
            return
        if step == 'dest_interval':
            row['interval_seconds'] = value * 60
            label = 'Proxy/Config'
        else:
            row['status_interval_seconds'] = value * 60
            label = 'گزارش سلامت'
        save_state()
        FLOWS.pop(user_id, None)
        text, rows = destination_settings_panel(peer_key)
        await show(event, f'✅ فاصله {label} برای این مقصد روی {value} دقیقه تنظیم شد.\n\n' + text, rows)
        return

    await event.answer('این نوع ورودی عددی دیگر فعال نیست.', alert=True)


async def _game_data_sender_is_bot(message):
    try:
        sender = await owner_api_call(message.get_sender, source='piu_message_sender')
        return bool(getattr(sender, 'bot', False)), sender
    except Exception:
        return False, None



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
        cfg["treasury_interval_minutes"] = max(5, min(1440, int(cfg.get("treasury_interval_minutes", 60))))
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
        dialogs = await owner_api_call(client.get_dialogs, limit=300, source="piu_group_choices")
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
        [Button.inline("▶️ اجرای فوری دانجن", data=b"pp_dungeon_now"), Button.inline("▶️ اجرای فوری خزانه", data=b"pp_treasury_now")],
        [Button.inline("🔄 تازه‌سازی وضعیت", data=b"pp_menu")],
        [Button.inline("⬅️ پنل مالک", data=b"menu")]
    ]
    text = (
        "🎮 پیو پیو\n━━━━━━━━━━━━━━━━━━\n"
        f"وضعیت: {status}\n"
        f"گروه بازی: {group}\n"
        "دانجن: هر ۳ ساعت یک‌بار\n"
        f"خزانه: هر {interval} دقیقه\n"
        f"مکث حفاظتی سشن: {owner_api_pause_remaining()} ثانیه\n\n"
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
            if owner_api_pause_remaining() > 0:
                return None
            messages = await owner_api_call(client.get_messages, chat_id, limit=30, source="piu_wait_message")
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
        except (FloodWaitError, OwnerApiPaused):
            return None
        except Exception as exc:
            print("[PIU WAIT MESSAGE]", type(exc).__name__, str(exc)[:160])
        await asyncio.sleep(interval)
    return None


async def _piu_wait_edit(client, chat_id, message_id, predicate, timeout=60, interval=2):
    deadline = asyncio.get_running_loop().time() + timeout
    while asyncio.get_running_loop().time() < deadline:
        try:
            if owner_api_pause_remaining() > 0:
                return None
            msg = await owner_api_call(client.get_messages, chat_id, ids=message_id, source="piu_wait_edit")
            if msg and predicate(_piu_message_text(msg)):
                return msg
        except (FloodWaitError, OwnerApiPaused):
            return None
        except Exception as exc:
            print("[PIU WAIT EDIT]", type(exc).__name__, str(exc)[:140])
        await asyncio.sleep(interval)
    return None


async def _piu_click_first(message):
    rows = _piu_button_rows(message)
    for ri, row in enumerate(rows):
        if row:
            await owner_api_call(message.click, ri, 0, source="piu_button_click")
            return True
    return False


def _piu_button_signature(message):
    rows = _piu_button_rows(message)
    return tuple(tuple(str(getattr(button, "text", "") or "") for button in row) for row in rows)


def _piu_button_positions(message):
    positions = []
    for row_index, row in enumerate(_piu_button_rows(message)):
        for column_index, button in enumerate(row):
            positions.append((row_index, column_index, str(getattr(button, "text", "") or "").strip()))
    return positions


def _piu_normalize_button_text(value):
    value = str(value or "").replace("ي", "ی").replace("ك", "ک")
    value = re.sub(r"\s+", " ", value).strip().casefold()
    return value


async def _piu_wait_ui_change(client, chat_id, base_message, after_id, predicate,
                              timeout=75, interval=1.8, source="piu_wait_ui_change"):
    """Wait for the same message to be edited or a new bot message to appear."""
    baseline_text = _piu_message_text(base_message)
    baseline_buttons = _piu_button_signature(base_message)
    base_id = int(getattr(base_message, "id", 0) or 0) if base_message is not None else 0
    deadline = asyncio.get_running_loop().time() + timeout
    while asyncio.get_running_loop().time() < deadline:
        try:
            if owner_api_pause_remaining() > 0:
                return None
            if base_id:
                current = await owner_api_call(client.get_messages, chat_id, ids=base_id, source=source + "_edit")
                if current:
                    changed = (_piu_message_text(current) != baseline_text or
                               _piu_button_signature(current) != baseline_buttons)
                    if changed and predicate(current):
                        return current
            messages = await owner_api_call(client.get_messages, chat_id, limit=20, source=source + "_new")
            for message in reversed(list(messages or [])):
                mid = int(getattr(message, "id", 0) or 0)
                if mid <= int(after_id or 0) or mid == base_id:
                    continue
                if not predicate(message):
                    continue
                is_bot, _sender = await _game_data_sender_is_bot(message)
                if is_bot:
                    return message
        except (FloodWaitError, OwnerApiPaused):
            return None
        except Exception as exc:
            print("[PIU UI CHANGE]", type(exc).__name__, str(exc)[:140])
        await asyncio.sleep(interval)
    return None


async def _piu_wait_new_button_message(client, chat_id, after_id, min_buttons=1,
                                       timeout=90, source="piu_wait_new_button"):
    deadline = asyncio.get_running_loop().time() + timeout
    while asyncio.get_running_loop().time() < deadline:
        try:
            if owner_api_pause_remaining() > 0:
                return None
            messages = await owner_api_call(client.get_messages, chat_id, limit=20, source=source)
            for message in reversed(list(messages or [])):
                if int(getattr(message, "id", 0) or 0) <= int(after_id or 0):
                    continue
                if sum(len(row) for row in _piu_button_rows(message)) < min_buttons:
                    continue
                is_bot, _sender = await _game_data_sender_is_bot(message)
                if is_bot:
                    return message
        except (FloodWaitError, OwnerApiPaused):
            return None
        except Exception as exc:
            print("[PIU NEW BUTTON MESSAGE]", type(exc).__name__, str(exc)[:140])
        await asyncio.sleep(1.8)
    return None


async def _piu_click_position(client, message, row_index, column_index, source):
    rows = _piu_button_rows(message)
    if row_index >= len(rows) or column_index >= len(rows[row_index]):
        raise RuntimeError("دکمه موردنظر در پیام فعلی وجود ندارد")
    await owner_api_call(message.click, row_index, column_index, source=source)
    return True


async def _piu_click_direction(client, message):
    positions = _piu_button_positions(message)
    if not positions:
        raise RuntimeError("دکمه انتخاب جهت دانجن پیدا نشد")
    # Prefer the direction named explicitly by the current game UI; accept both word orders.
    preferred = ("آخر از اول", "آخر به اول", "اول از آخر", "اول به آخر")
    normalized = [(r, c, _piu_normalize_button_text(label)) for r, c, label in positions]
    for phrase in preferred:
        for row_index, column_index, label in normalized:
            if phrase in label:
                await _piu_click_position(client, message, row_index, column_index, "piu_dungeon_direction")
                return True
    if len(positions) == 2:
        # If Telegram strips the visible label, keep the old deterministic first-choice behavior.
        await _piu_click_position(client, message, positions[0][0], positions[0][1], "piu_dungeon_direction_fallback")
        return True
    raise RuntimeError("دکمه «آخر از اول» یا «اول از آخر» در منوی دانجن تشخیص داده نشد")


async def _piu_click_four_choices(client, message):
    rows = _piu_button_rows(message)
    if len(rows) >= 6 and all(rows[index] for index in (0, 1, 4, 5)):
        positions = [(0, 0), (1, 0), (4, 0), (5, 0)]
    else:
        flat = [(r, c) for r, row in enumerate(rows) for c, _button in enumerate(row)]
        if len(flat) < 4:
            raise RuntimeError("چهار دکمه انتخاب دانجن پیدا نشد")
        positions = flat[:4]
    for row_index, column_index in positions:
        current = await owner_api_call(client.get_messages, int(message.chat_id), ids=message.id,
                                       source="piu_dungeon_four_choice_refresh")
        await _piu_click_position(client, current or message, row_index, column_index, "piu_dungeon_four_choice")
        await asyncio.sleep(1.0)
    return True


async def _piu_click_single_or_continue(client, chat_id, message, stage_index):
    positions = _piu_button_positions(message)
    if len(positions) == 1:
        await _piu_click_position(client, message, positions[0][0], positions[0][1],
                                  f"piu_dungeon_followup_{stage_index}")
        return True
    # In some revisions the next action is explicitly labelled, while unrelated options are also shown.
    action_words = ("ادامه", "تأیید", "تایید", "ورود", "دریافت", "شروع", "ثبت", "باز کردن")
    for row_index, column_index, label in positions:
        text = _piu_normalize_button_text(label)
        if any(word in text for word in action_words):
            await _piu_click_position(client, message, row_index, column_index,
                                      f"piu_dungeon_followup_named_{stage_index}")
            return True
    return False


async def piu_run_dungeon():
    async with PIU_LOCKS["dungeon"]:
        cfg = piu_config()
        client = get_owner_user_client()
        chat_id = cfg.get("chat_id")
        if client is None or not chat_id:
            raise RuntimeError("سلف مالک یا گروه بازی تنظیم نشده است")

        command = await owner_api_call(client.send_message, int(chat_id), "پیو دانجن", source="piu_dungeon_command")
        first = await _piu_wait_new_button_message(
            client, int(chat_id), command.id, min_buttons=1, timeout=100,
            source="piu_dungeon_direction_menu"
        )
        if not first:
            raise RuntimeError("منوی شروع دانجن و دکمه‌های جهت دریافت نشد")
        await _piu_click_direction(client, first)

        # First transition: the game edits the same message to one button, or posts a new one.
        one_button = await _piu_wait_ui_change(
            client, int(chat_id), first, first.id,
            lambda m: sum(len(row) for row in _piu_button_rows(m)) == 1,
            timeout=75, source="piu_dungeon_one_button_stage"
        )
        if not one_button:
            one_button = await _piu_wait_new_button_message(
                client, int(chat_id), first.id, min_buttons=1, timeout=20,
                source="piu_dungeon_one_button_new_message"
            )
        if not one_button:
            raise RuntimeError("پیام ویرایش‌شده با یک دکمه بعد از انتخاب جهت پیدا نشد")
        rows_one = _piu_button_rows(one_button)
        first_position = next(((ri, ci) for ri, row in enumerate(rows_one) for ci, _ in enumerate(row)), None)
        if first_position is None:
            raise RuntimeError("دکمه مرحله اول دانجن پیدا نشد")
        await _piu_click_position(client, one_button, first_position[0], first_position[1], "piu_dungeon_single_continue")

        # The four fan-art selection buttons can be shown by editing that message or by a new message.
        fanart = await _piu_wait_ui_change(
            client, int(chat_id), one_button, one_button.id,
            lambda m: sum(len(row) for row in _piu_button_rows(m)) >= 4,
            timeout=90, source="piu_dungeon_four_choice_stage"
        )
        if not fanart:
            fanart = await _piu_wait_new_button_message(
                client, int(chat_id), one_button.id, min_buttons=4, timeout=25,
                source="piu_dungeon_four_choice_new_message"
            )
        if not fanart:
            raise RuntimeError("پیام دارای چهار دکمه انتخاب دانجن دریافت نشد")

        # Retain the previous four-choice logic: rows 1, 2, 5, 6 when present;
        # otherwise use the first four visible controls in the new keyboard layout.
        initial_signature = _piu_button_signature(fanart)
        initial_count = sum(len(row) for row in _piu_button_rows(fanart))
        await _piu_click_four_choices(client, fanart)

        # After the four selections the game adds a final button; wait for its edit or a new message.
        final_button_msg = await _piu_wait_ui_change(
            client, int(chat_id), fanart, fanart.id,
            lambda m: (sum(len(row) for row in _piu_button_rows(m)) > initial_count
                       or (_piu_button_signature(m) != initial_signature and
                           any(any(word in _piu_normalize_button_text(label)
                                   for word in ("تأیید", "تایید", "ادامه", "ثبت", "شروع"))
                               for _r, _c, label in _piu_button_positions(m)))),
            timeout=75, source="piu_dungeon_final_button"
        )
        if not final_button_msg:
            final_button_msg = await _piu_wait_new_button_message(
                client, int(chat_id), fanart.id, min_buttons=1, timeout=30,
                source="piu_dungeon_final_button_new_message"
            )
        if not final_button_msg:
            raise RuntimeError("دکمه نهایی پس از انتخاب چهار گزینه ظاهر نشد")
        final_positions = _piu_button_positions(final_button_msg)
        if not final_positions:
            raise RuntimeError("دکمه تأیید نهایی دانجن خالی بود")
        # The game places the new confirmation at the end of the keyboard.
        last_row, last_column, _label = final_positions[-1]
        await _piu_click_position(client, final_button_msg, last_row, last_column, "piu_dungeon_final_confirm")

        # The next phase is a fresh message; later steps commonly edit that same message.
        # We only auto-advance single-button or explicitly labelled continue actions.
        current_message = await _piu_wait_ui_change(
            client, int(chat_id), final_button_msg, final_button_msg.id,
            lambda m: bool(_piu_button_positions(m)) or bool(re.search(
                r"(دانجن.*(?:تمام|پایان)|(?:پایان|اتمام).*دانجن|پاداش.*دریافت|عملیات.*موفق)",
                _piu_message_text(m), re.I)),
            timeout=100, source="piu_dungeon_after_confirmation"
        )
        if current_message is None:
            current_message = await _piu_wait_new_button_message(
                client, int(chat_id), final_button_msg.id, min_buttons=1, timeout=25,
                source="piu_dungeon_after_confirmation_new"
            )
        if current_message is not None:
            for stage_index in range(1, 9):
                current_text = _piu_message_text(current_message)
                if re.search(r"(دانجن.*(?:تمام|پایان)|(?:پایان|اتمام).*دانجن|پاداش.*دریافت|عملیات.*موفق)", current_text, re.I):
                    break
                if not _piu_click_single_or_continue(client, int(chat_id), current_message, stage_index):
                    # Do not guess among multiple game choices that the owner did not specify.
                    print("[PIU DUNGEON] remaining stage needs manual choice; stopped safely")
                    break
                next_message = await _piu_wait_ui_change(
                    client, int(chat_id), current_message, current_message.id,
                    lambda m: bool(_piu_button_positions(m)) or bool(re.search(
                        r"(دانجن.*(?:تمام|پایان)|(?:پایان|اتمام).*دانجن|پاداش.*دریافت|عملیات.*موفق)",
                        _piu_message_text(m), re.I)),
                    timeout=65, source=f"piu_dungeon_followup_wait_{stage_index}"
                )
                if next_message is None:
                    next_message = await _piu_wait_new_button_message(
                        client, int(chat_id), current_message.id, min_buttons=1, timeout=15,
                        source=f"piu_dungeon_followup_new_{stage_index}"
                    )
                if next_message is None:
                    break
                current_message = next_message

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
        command = await owner_api_call(client.send_message, int(chat_id), "پیو خزانه", source="piu_treasury_command")
        response = await _piu_wait_message(
            client, int(chat_id), command.id,
            lambda t: bool(t.strip()), timeout=45
        )
        if not response:
            raise RuntimeError("پاسخ دستور پیو خزانه دریافت نشد")
        rows = _piu_button_rows(response)
        # Only click the RIGHT button when the second row has exactly two buttons.
        # With any other layout, leave the response untouched.
        if len(rows) >= 2 and len(rows[1]) == 2:
            await owner_api_call(response.click, 1, 1, source="piu_treasury_button_right")
        else:
            print("[PIU TREASURY] second row does not contain exactly two buttons; no click performed")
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
        cooldown = owner_api_pause_remaining()
        if cooldown > 0:
            await asyncio.sleep(min(max(5, cooldown), 60))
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


# -------------------- Owner panels and callbacks --------------------
def main_panel():
    rows = [
        [Button.inline('🎮 Piu Piu', data=b'pp_menu')],
        [Button.inline('🌐 Proxy Finder', data=b'pf_menu'), Button.inline('🔧 Config Finder', data=b'cf_menu')],
        [Button.inline('📡 ServiceWatch', data=b'sw_menu')],
        [Button.inline('🔐 اتصال سشن مالک', data=b'login_info')],
    ]
    return 'پنل مدیریت ابزارها\n━━━━━━━━━━━━━━━━━━\nPiu Piu · Proxy Finder · Config Finder · ServiceWatch', rows

def servicewatch_panel():
    cfg = PROXYHUNTER.cfg()
    stats = PROXYHUNTER.stats()
    mode = normalize_publish_mode(cfg.get('publish_mode', 'owner_only'))
    selected_groups = sum(1 for x in cfg.get('publish_targets', []) if x.get('kind', 'group') == 'group')
    selected_channels = sum(1 for x in cfg.get('publish_targets', []) if x.get('kind') == 'channel')
    pause = int(max(0, float(cfg.get('publish_pause_until', 0) or 0) - time.time()))
    text = (
        f"📡 <b>ServiceWatch</b>\n━━━━━━━━━━━━━━━━━━\n"
        f"وضعیت پایش: {'🟢 فعال' if cfg['enabled'] else '🔴 خاموش'}\n"
        f"کشف خودکار منابع: {'🟢 فعال' if cfg.get('auto_discovery') else '🔴 خاموش'} · هر {int(cfg.get('auto_discovery_interval',21600))//3600} ساعت\n"
        f"منابع: {len(cfg['sources'])} | سالم: {stats['up']} | خطادار: {stats['down']}\n"
        f"فاصله بررسی: {cfg['interval']//60} دقیقه\n"
        f"انتشار Proxy/Config: {'🟢 فعال' if cfg.get('publish_enabled') else '🔴 خاموش'}\n"
        f"گزارش سلامت: {'🟢 فعال' if cfg.get('status_publish_enabled') else '🔴 خاموش'}\n"
        f"حالت انتشار: <b>{PUBLISH_MODE_LABELS[mode]}</b>\n"
        f"مقصدهای فعال: {selected_groups} گروه · {selected_channels} کانال\n"
        f"گروه/کانال بات: {len(STATE.get('bot_chat_inventory',{}).get('items',[]))} · منابع مالک/عمومی: {len(telegram_source_registry().get('items',{}))}\n"
        f"آخرین جست‌وجوی عمومی: {datetime.fromtimestamp(telegram_source_registry().get('last_global_search',0)).strftime('%Y-%m-%d %H:%M') if telegram_source_registry().get('last_global_search') else 'هنوز انجام نشده'}\n"
        f"توقف حفاظتی تلگرام: {pause//60} دقیقه باقی‌مانده\n"
        f"آخرین بررسی: {datetime.fromtimestamp(cfg['last_scan']).strftime('%Y-%m-%d %H:%M:%S') if cfg.get('last_scan') else '—'}"
    )
    rows = [
        [Button.inline('🔎 بررسی همه', data=b'sw_scan'), Button.inline('📊 نتایج', data=b'sw_results')],
        [Button.inline('➕ افزودن منبع', data=b'sw_add'), Button.inline('🧭 کشف فوری', data=b'sw_discover')],
        [Button.inline('▶️/⏸ کشف خودکار', data=b'sw_discover_toggle'), Button.inline('⏱ فاصله کشف', data=b'sw_discover_interval')],
        [Button.inline('🗂 مدیریت منابع', data=b'sw_sources')],
        [Button.inline('▶️/⏸ پایش ServiceWatch', data=b'sw_toggle')],
        [Button.inline('📣 انتشار Proxy/Config', data=b'sw_publish'), Button.inline('🚀 انتشار فوری', data=b'sw_pub_now')],
        [Button.inline('🩺 گزارش سلامت', data=b'sw_status_publish'), Button.inline('🚀 گزارش فوری', data=b'sw_status_now')],
        [Button.inline('🧭 حالت انتشار', data=b'sw_pubmode')],
        [Button.inline('🎯 انتخاب گروه/کانال', data=b'sw_targets')],
        [Button.inline('⚙️ تنظیم جداگانه هر مقصد', data=b'sw_dest_settings_list')],
        [Button.inline('🧭 منابع مالک و کشف‌شده', data=b'os_menu'), Button.inline('📦 پشتیبان‌گیری', data=b'bk_menu')],
        [Button.inline('⏱ فاصله پیش‌فرض انتشار', data=b'sw_pubinterval'), Button.inline('⏱ فاصله پیش‌فرض سلامت', data=b'sw_status_interval')],
        [Button.inline('⏱ فاصله بررسی منابع', data=b'sw_interval')],
        [Button.inline('⬅️ منوی اصلی', data=b'menu')],
    ]
    return text, rows

def proxy_finder_panel():
    cfg = PROXYFINDER.cfg()
    enabled = bool(cfg.get("auto_scan_enabled", False))
    interval = int(cfg.get("scan_interval", 3600)) // 60
    text = (
        f"🌐 <b>Proxy Finder</b>\n━━━━━━━━━━━━━━━━━━\n"
        f"پروکسی‌های ذخیره‌شده: {len(cfg['results'])}\n"
        f"منابع تلگرام: {len(cfg['sources'])}\n"
        f"اسکن خودکار: {'🟢 فعال' if enabled else '🔴 خاموش'} · هر {interval} دقیقه\n"
        f"آخرین اسکن: {datetime.fromtimestamp(cfg['last_scan']).strftime('%Y-%m-%d %H:%M') if cfg.get('last_scan') else '—'}\n"
        f"دکمه اتصال در تلگرام: {'🟢 فعال' if cfg.get('connect_links_enabled', True) else '🔴 خاموش'}\n"
        f"خطا: {html.escape(str(cfg.get('last_error') or '—')[:180])}"
    )
    rows = [
        [Button.inline('🔎 جست‌وجو و تست دستی', data=b'pf_scan')],
        [Button.inline('🔗 روشن/خاموش دکمه اتصال یک‌لمسی', data=b'pf_connect_toggle')],
        [Button.inline('▶️/⏸ اسکن خودکار', data=b'pf_auto_scan_toggle'), Button.inline('⏱ فاصله اسکن', data=b'pf_scan_interval')],
        [Button.inline('📋 نتایج', data=b'pf_results')],
        [Button.inline('⬅️ منوی اصلی', data=b'menu')],
    ]
    return text, rows


def config_finder_panel():
    cfg = V2RAYFINDER.cfg()
    enabled = bool(cfg.get("auto_scan_enabled", False))
    interval = int(cfg.get("scan_interval", 3600)) // 60
    text = (
        f"🔧 <b>Config Finder</b>\n━━━━━━━━━━━━━━━━━━\n"
        f"کانفیگ‌ها: {len(cfg['results'])}\n"
        f"منابع: {len(cfg['sources'])}\n"
        f"اسکن خودکار: {'🟢 فعال' if enabled else '🔴 خاموش'} · هر {interval} دقیقه\n"
        f"آخرین اسکن: {datetime.fromtimestamp(cfg['last_scan']).strftime('%Y-%m-%d %H:%M') if cfg.get('last_scan') else '—'}\n"
        f"خطا: {html.escape(str(cfg.get('last_error') or '—')[:180])}"
    )
    rows = [
        [Button.inline('🔎 جست‌وجو و تست دستی', data=b'cf_scan')],
        [Button.inline('▶️/⏸ اسکن خودکار', data=b'cf_auto_scan_toggle'), Button.inline('⏱ فاصله اسکن', data=b'cf_scan_interval')],
        [Button.inline('📋 نتایج', data=b'cf_results')],
        [Button.inline('⬅️ منوی اصلی', data=b'menu')],
    ]
    return text, rows




def _rebuild_bot_member_ids():
    """Rebuild the verified active membership set from persisted bot update evidence."""
    global BOT_MEMBER_CHAT_IDS
    items = STATE.setdefault("bot_chat_inventory", {}).get("items", [])
    BOT_MEMBER_CHAT_IDS = {
        int(row["peer_id"]) for row in items
        if isinstance(row, dict)
        and str(row.get("peer_id", "")).lstrip("-").isdigit()
        and row.get("membership_verified") is True
        and row.get("membership_status") == "active"
    }
    return BOT_MEMBER_CHAT_IDS


def register_bot_chat_membership(entity, confirmed_by="bot_update"):
    """Record a chat only after an update delivered to this bot proves it can access the chat."""
    if entity is None:
        return None
    try:
        peer_id = int(utils.get_peer_id(entity))
    except Exception:
        peer_id = int(getattr(entity, "id", 0) or 0)
    if not peer_id:
        return None
    class_name = entity.__class__.__name__.lower()
    megagroup = bool(getattr(entity, "megagroup", False))
    broadcast = bool(getattr(entity, "broadcast", False))
    is_group = megagroup or class_name == "chat" or bool(getattr(entity, "is_group", False))
    is_channel = broadcast and not megagroup
    if not (is_group or is_channel):
        return None
    kind = "channel" if is_channel else "group"
    title = str(getattr(entity, "title", None) or getattr(entity, "username", None) or peer_id)[:100]
    username = str(getattr(entity, "username", "") or "")[:64]
    rights = getattr(entity, "admin_rights", None)
    is_admin = bool(getattr(entity, "creator", False) or rights is not None)
    if kind == "channel":
        can_post = bool(getattr(entity, "creator", False) or getattr(rights, "post_messages", False))
    else:
        banned = getattr(entity, "default_banned_rights", None)
        # Admins/creators may send even when the group's default member rights are restricted.
        can_post = bool(getattr(entity, "creator", False) or rights is not None
                        or not getattr(banned, "send_messages", False))
    inv = STATE.setdefault("bot_chat_inventory", {})
    items = inv.setdefault("items", [])
    now = int(time.time())
    existing = next((x for x in items if isinstance(x, dict) and int(x.get("peer_id", 0) or 0) == peer_id), None)
    if existing is None:
        existing = {"peer_id": peer_id}
        items.append(existing)
    existing.update({
        "peer_id": peer_id, "title": title, "kind": kind, "username": username,
        "membership_verified": True, "membership_status": "active",
        "confirmed_by": str(confirmed_by)[:40], "confirmed_at": now,
        "last_update_at": now, "can_post": bool(can_post), "is_admin": bool(is_admin),
    })
    inv["items"] = sorted(items, key=lambda x: (x.get("kind") != "group", str(x.get("title", "")).casefold()))[-2000:]
    inv["last_refresh"] = now
    inv["last_error"] = ""
    inv["inventory_method"] = "bot_updates_only"
    _rebuild_bot_member_ids()
    save_state()
    return existing


def mark_bot_chat_left(peer_id, reason="left_update"):
    try:
        peer_id = int(peer_id)
    except (TypeError, ValueError):
        return False
    inv = STATE.setdefault("bot_chat_inventory", {})
    for row in inv.setdefault("items", []):
        if isinstance(row, dict) and int(row.get("peer_id", 0) or 0) == peer_id:
            row["membership_status"] = "left"
            row["membership_verified"] = False
            row["can_post"] = False
            row["last_update_at"] = int(time.time())
            row["left_reason"] = str(reason)[:40]
            break
    _rebuild_bot_member_ids()
    save_state()
    return True


def mark_bot_chat_unpublishable(peer_id, reason="send_permission_unknown"):
    """Stop retrying a destination after Telegram explicitly rejects bot posting rights."""
    try:
        peer_id = int(peer_id)
    except (TypeError, ValueError):
        return False
    inv = STATE.setdefault("bot_chat_inventory", {})
    for row in inv.setdefault("items", []):
        if isinstance(row, dict) and int(row.get("peer_id", 0) or 0) == peer_id:
            row["can_post"] = False
            row["last_permission_error"] = str(reason)[:80]
            row["last_update_at"] = int(time.time())
            reason_lower = str(reason).lower()
            if any(marker in reason_lower for marker in ("channelprivate", "userbannedinchannel", "chatidinvalid", "peeridinvalid")):
                row["membership_verified"] = False
                row["membership_status"] = "inaccessible"
            break
    _rebuild_bot_member_ids()
    save_state()
    return True


def _is_permission_or_membership_error(exc):
    name = type(exc).__name__.lower()
    markers = ("chatwriteforbidden", "chatadminrequired", "channelprivate", "userbannedinchannel",
               "chatidinvalid", "chatforbidden", "peeridinvalid", "notparticipant", "chatrestricted")
    return any(marker in name for marker in markers)


async def bot_chat_message_handler(event):
    """A group/channel update received by this bot is evidence of current access, not a publish request."""
    try:
        if not (bool(getattr(event, "is_group", False)) or bool(getattr(event, "is_channel", False))):
            return
        chat = await event.get_chat()
        register_bot_chat_membership(chat, "incoming_chat_update")
    except Exception as exc:
        print("[BOT CHAT INVENTORY UPDATE]", type(exc).__name__, str(exc)[:120])


async def bot_chat_action_handler(event):
    """Track only service actions where this bot itself was added or removed."""
    try:
        if not (bool(getattr(event, "is_group", False)) or bool(getattr(event, "is_channel", False))):
            return
        bot_user_id = int(BOT_USER_ID or 0)
        affected_ids = set()
        for affected_id in (getattr(event, "user_ids", None) or []):
            try:
                affected_ids.add(int(affected_id))
            except (TypeError, ValueError):
                pass
        user_id = getattr(event, "user_id", None)
        try:
            if user_id is not None:
                affected_ids.add(int(user_id))
        except (TypeError, ValueError):
            pass
        if not bot_user_id or bot_user_id not in affected_ids:
            return
        chat = await event.get_chat()
        if bool(getattr(event, "user_left", False)) or bool(getattr(event, "user_kicked", False)):
            try:
                peer_id = int(utils.get_peer_id(chat))
            except Exception:
                peer_id = int(getattr(chat, "id", 0) or 0)
            mark_bot_chat_left(peer_id, "bot_removed")
        elif bool(getattr(event, "user_added", False)) or bool(getattr(event, "user_joined", False)):
            register_bot_chat_membership(chat, "bot_added_service_update")
    except Exception as exc:
        print("[BOT CHAT ACTION INVENTORY]", type(exc).__name__, str(exc)[:120])


async def refresh_bot_chat_inventory(force=False):
    """Return membership proven by updates delivered to the bot; bots cannot enumerate user-style dialogs."""
    global BOT_MEMBER_LAST_REFRESH
    now = time.time()
    inv = STATE.setdefault("bot_chat_inventory", {})
    inv.setdefault("items", [])
    inv["inventory_method"] = "bot_updates_only"
    active = [x for x in inv["items"] if isinstance(x, dict)
              and x.get("membership_verified") is True
              and x.get("membership_status") == "active"]
    # Do not call iter_dialogs/get_dialogs with the bot account: Telegram does not expose
    # the user's dialog list to bot accounts. Membership is learned from bot updates only.
    BOT_MEMBER_LAST_REFRESH = now
    _rebuild_bot_member_ids()
    inv["last_refresh"] = int(now)
    inv["last_error"] = ""
    return active

async def group_choices():
    """Publishing destinations come only from chats where the bot itself is present."""
    if bot is None:
        return [], 'اتصال ربات در دسترس نیست.'
    items = await refresh_bot_chat_inventory(force=True)
    if not items:
        detail = STATE.get("bot_chat_inventory", {}).get("last_error") or "هنوز رویدادی از گروه یا کانال به بات نرسیده است."
        return [], detail + "\nبات‌ها فهرست گفت‌وگوهای مشابه حساب شخصی ندارند؛ پس از افزودن بات، در گروه یک پیام/دستور بفرست یا در کانال یک پست جدید ایجاد کن تا عضویت از روی رویداد واقعی ثبت شود."
    out = []
    read_only_ids = {int(pid) for pid, row in telegram_source_registry().get("items", {}).items()
                     if isinstance(row, dict) and str(pid).lstrip("-").isdigit()}
    for item in items:
        peer_id = int(item["peer_id"])
        if peer_id in read_only_ids or not item.get("can_post", False):
            continue
        target = next((x for x in PROXYHUNTER.cfg().get("publish_targets", [])
                       if int(x.get("peer_id", 0) or 0) == peer_id), {})
        stored = PROXYHUNTER.cfg().get("managed_chats", {}).get(str(peer_id), {})
        enabled = bool(target) or bool(stored.get("selected_for_publish", False))
        out.append((peer_id, item["title"], item["kind"], bool(stored.get("owner_managed", False)),
                    bool(item.get("is_admin", False)), enabled, bool(item.get("can_post", False))))
    out.sort(key=lambda x: (x[2] != 'group', x[1].casefold()))
    if not out:
        return [], "چت قابل‌انتشار پیدا نشد. منابع استخراج فقط‌خواندنی‌اند؛ مقصد باید عضویت تأییدشدهٔ خود بات و مجوز ارسال داشته باشد."
    return out, None

def destination_row_for_ui(peer_id):
    cfg = PROXYHUNTER.cfg()
    if str(peer_id) == 'owner':
        return ensure_destination_row(cfg, OWNER_ID, 'پیوی مالک', 'private', owner_private=True)
    target = next((x for x in cfg.get('publish_targets', []) if int(x.get('peer_id', 0)) == int(peer_id)), None)
    stored = cfg.get('managed_chats', {}).get(str(int(peer_id)), {})
    if not target and not stored:
        raise KeyError('مقصد انتخاب نشده است و تنظیم ذخیره‌شده‌ای برای آن وجود ندارد.')
    target = target or stored
    return ensure_destination_row(cfg, int(peer_id), target.get('title'), target.get('kind', 'group'),
                                  bool(target.get('owner_managed', False)), False)


def destination_settings_panel(peer_id):
    cfg = PROXYHUNTER.cfg()
    row = destination_row_for_ui(peer_id)
    is_owner = str(peer_id) == 'owner'
    kind_label = 'پیوی خصوصی مالک' if is_owner else ('کانال' if row.get('kind') == 'channel' else 'گروه')
    schedule = 'تمام ساعات' if row.get('schedule_mode') != 'window' else f"{row.get('start_time')} تا {row.get('end_time')}"
    text = (
        f"⚙️ <b>تنظیمات مقصد: {html.escape(str(row.get('title') or peer_id))}</b>\n"
        f"━━━━━━━━━━━━━━━━━━\nنوع: {kind_label}\n"
        f"وضعیت مقصد: {'🟢 فعال' if row.get('enabled', True) else '🔴 خاموش'}\n"
        f"Config: {'روشن' if row.get('publish_configs', True) else 'خاموش'} · Proxy: {'روشن' if row.get('publish_proxies', True) else 'خاموش'}\n"
        f"فاصله Proxy/Config: هر {int(row.get('interval_seconds', 900))//60} دقیقه\n"
        f"ServiceWatch: {'روشن' if row.get('publish_status', True) else 'خاموش'} · هر {int(row.get('status_interval_seconds', 900))//60} دقیقه\n"
        f"زمان انتشار: {schedule}\nمنطقه زمانی: <code>{html.escape(str(row.get('timezone') or 'Europe/Berlin'))}</code>\n"
        f"سنجاق پیام‌ها: {'روشن' if row.get('pin_messages') else 'خاموش'}\n"
    )
    if not is_owner:
        text += f"برچسب گروه مالک/مدیریت‌شده: {'فعال' if row.get('owner_managed') else 'خاموش'}\n"
    rows = [
        [Button.inline('🟢/🔴 فعال یا خاموش', data=f"sw_dest_toggle:{peer_id}".encode())],
        [Button.inline('🔧 روشن/خاموش Config', data=f"sw_dest_config_toggle:{peer_id}".encode()),
         Button.inline('🌐 روشن/خاموش Proxy', data=f"sw_dest_proxy_toggle:{peer_id}".encode())],
        [Button.inline('🩺 روشن/خاموش گزارش سلامت', data=f"sw_dest_status_toggle:{peer_id}".encode())],
        [Button.inline('⏱ زمان‌بندی Proxy/Config', data=f"sw_dest_interval:{peer_id}".encode()),
         Button.inline('⏱ زمان‌بندی سلامت', data=f"sw_dest_status_interval:{peer_id}".encode())],
        [Button.inline('🕒 تنظیم ساعت شروع/پایان', data=f"sw_dest_schedule:{peer_id}".encode()),
         Button.inline('♾ تمام ساعات', data=f"sw_dest_always:{peer_id}".encode())],
        [Button.inline('🌍 منطقه زمانی', data=f"sw_dest_timezone:{peer_id}".encode()),
         Button.inline('📌 سنجاق پیام', data=f"sw_dest_pin:{peer_id}".encode())],
    ]
    if not is_owner and row.get('kind') == 'group':
        rows.append([Button.inline('👑 روشن/خاموش گروه مالک/مدیریت‌شده', data=f"sw_dest_owner_group_toggle:{peer_id}".encode())])
    if not is_owner:
        rows.append([Button.inline('🗑 حذف مقصد از فهرست', data=f"sw_dest_remove:{peer_id}".encode())])
    rows.append([Button.inline('⬅️ فهرست مقصدها', data=b'sw_dest_settings_list')])
    return text, rows


def destination_settings_list_panel():
    cfg = PROXYHUNTER.cfg()
    rows = [[Button.inline('👑 تنظیمات پیوی مالک', data=b'sw_dest_settings:owner')]]
    text_lines = ['⚙️ <b>مدیریت تنظیمات هر مقصد</b>', '━━━━━━━━━━━━━━━━━━']
    for target in cfg.get('publish_targets', [])[:70]:
        pid = int(target['peer_id'])
        row = ensure_destination_row(cfg, pid, target.get('title'), target.get('kind', 'group'),
                                     bool(target.get('owner_managed', False)))
        icon = '📣' if row.get('kind') == 'channel' else ('👑' if row.get('owner_managed') else '👥')
        text_lines.append(f"{icon} {html.escape(str(row.get('title') or pid))} · {'فعال' if row.get('enabled') else 'خاموش'}")
        rows.append([Button.inline(f"⚙️ {icon} {str(row.get('title') or pid)[:34]}", data=f"sw_dest_settings:{pid}".encode())])
    if not cfg.get('publish_targets'):
        text_lines.append('هنوز گروه یا کانالی انتخاب نشده است.')
    rows.append([Button.inline('🎯 افزودن/حذف گروه و کانال', data=b'sw_targets')])
    rows.append([Button.inline('⬅️ ServiceWatch', data=b'sw_menu')])
    return '\n'.join(text_lines), rows


def owner_sources_panel(page=0):
    root = telegram_source_registry()
    sources = list(root.get("items", {}).values())
    sources.sort(key=lambda x: (not x.get("owner_member", False), x.get("kind") != "group", x.get("title", "").casefold()))
    page_size = 10
    page = max(0, int(page))
    start = page * page_size
    page_items = sources[start:start + page_size]
    enabled = sum(1 for x in sources if x.get("enabled", True))
    groups = sum(1 for x in sources if x.get("kind") == "group")
    channels = sum(1 for x in sources if x.get("kind") == "channel")
    text_lines = [
        "🧭 <b>منابع استخراج Proxy و Config</b>",
        "━━━━━━━━━━━━━━━━━━",
        f"کل منابع: {len(sources)} · روشن: {enabled}",
        f"گروه‌ها: {groups} · کانال‌ها: {channels}",
        f"جست‌وجوی عمومی: هر ۲۴ ساعت · آخرین: {datetime.fromtimestamp(root.get('last_global_search', 0)).strftime('%Y-%m-%d %H:%M') if root.get('last_global_search') else 'هنوز انجام نشده'}",
        f"آخرین دستهٔ استخراج: {datetime.fromtimestamp(root.get('last_source_scan', 0)).strftime('%Y-%m-%d %H:%M') if root.get('last_source_scan') else '—'}",
        f"استخراج پیوسته پیام‌های تازه: {'🟢 فعال' if OWNER_SOURCE_EVENT_HANDLER is not None and OWNER_SOURCE_EVENT_CLIENT is get_owner_user_client() else '🔴 سشن مالک متصل نیست'}",
        f"استخراج تاریخچه و تست دسته‌ای: {'🟢 فعال' if root.get('auto_scan_enabled', True) else '🔴 خاموش'} · هر {int(root.get('scan_interval_seconds', 900))//60} دقیقه",
        f"پیام‌های تازه دیده‌شده: {int(root.get('live_stats', {}).get('messages', 0) or 0)} · Proxy جدید: {int(root.get('live_stats', {}).get('proxies', 0) or 0)} · Config جدید: {int(root.get('live_stats', {}).get('configs', 0) or 0)}",
        "نکته: منابع مالک فقط خوانده و بررسی می‌شوند؛ هیچ پیامی داخل آن‌ها ارسال نمی‌شود. نتیجهٔ استخراج در صف تست قرار می‌گیرد.",
        "",
    ]
    rows = []
    for item in page_items:
        peer_id = int(item.get("peer_id", 0) or 0)
        status = "🟢" if item.get("enabled", True) else "🔴"
        icon = "📣" if item.get("kind") == "channel" else "👥"
        origin = "عضویت مالک" if item.get("owner_member") else ("کشف عمومی" if "public_search" in item.get("origins", []) else "افزوده‌شده دستی")
        text_lines.append(f"{status} {icon} <b>{html.escape(str(item.get('title') or peer_id))}</b> · {origin}")
        text_lines.append(f"<code>{html.escape(str(item.get('username') or peer_id))}</code> · آخرین بررسی: {datetime.fromtimestamp(item.get('last_scan', 0)).strftime('%m-%d %H:%M') if item.get('last_scan') else '—'}")
        rows.append([Button.inline(f"{status} {icon} {str(item.get('title') or peer_id)[:35]}", data=f"os_toggle:{peer_id}:{page}".encode())])
    if not sources:
        text_lines.append("هنوز منبعی ثبت نشده است؛ ابتدا فهرست گروه‌ها/کانال‌های مالک را همگام کن.")
    nav = []
    if page > 0:
        nav.append(Button.inline("⬅️ قبلی", data=f"os_page:{page-1}".encode()))
    if start + page_size < len(sources):
        nav.append(Button.inline("بعدی ➡️", data=f"os_page:{page+1}".encode()))
    if nav:
        rows.append(nav)
    rows.extend([
        [Button.inline("🔄 همگام‌سازی گروه‌های مالک", data=b"os_refresh"), Button.inline("🌐 جست‌وجوی عمومی الآن", data=b"os_search")],
        [Button.inline("🔎 استخراج و تست دسته بعدی", data=b"os_scan"), Button.inline("▶️/⏸ استخراج خودکار", data=b"os_auto_toggle")],
        [Button.inline("➕ افزودن منبع دستی", data=b"os_add")],
        [Button.inline("⬅️ ServiceWatch", data=b"sw_menu")],
    ])
    return "\n".join(text_lines), rows


def backup_panel():
    cfg = STATE.setdefault("backup", {})
    inv = STATE.get("bot_chat_inventory", {})
    item_count = sum(1 for x in inv.get("items", []) if isinstance(x, dict)
                     and x.get("membership_verified") is True and x.get("membership_status") == "active")
    last = int(cfg.get("last_created", 0) or 0)
    restored = len(cfg.get("last_restored_bot_inventory", []) or [])
    text = (
        "📦 <b>مرکز پشتیبان‌گیری و بازیابی</b>\n"
        "━━━━━━━━━━━━━━━━━━\n"
        f"آخرین بکاپ: {datetime.fromtimestamp(last).strftime('%Y-%m-%d %H:%M:%S') if last else 'هنوز ساخته نشده'}\n"
        f"گروه/کانال تأییدشدهٔ بات: {item_count}\n"
        f"مقصدهای ذخیره‌شده در بکاپ بازیابی‌شده: {restored}\n"
        f"بکاپ خودکار روزانه: {'🟢 فعال' if cfg.get('auto_enabled', False) else '🔴 خاموش'}\n\n"
        "بکاپ شامل تنظیمات، نتایج Proxy/Config، تاریخچه ServiceWatch، منابع مالک، "
        "فهرست مقصدهای بات و فایل‌های داده در پوشهٔ پایدار است. فایل خروجی با SESSION_KEY رمزنگاری می‌شود.\n"
        "بکاپ خودکار فقط روی Volume ذخیره می‌شود؛ بکاپ دستی به همین پیوی ارسال می‌شود.\n\n"
        "منابع مالک و گروه‌های استخراج فقط‌خواندنی هستند و هرگز مقصد انتشار نمی‌شوند. فهرست مقصدهای بات از رویدادهایی پر می‌شود که خود بات دریافت کرده؛ بات فهرست دیالوگ مانند حساب شخصی ندارد. عضویت واقعی در تلگرام با فایل بکاپ قابل ایجاد مجدد نیست."
    )
    rows = [
        [Button.inline("📦 ساخت بکاپ کامل دستی", data=b"bk_create")],
        [Button.inline("📤 بازیابی از فایل بکاپ", data=b"bk_restore")],
        [Button.inline("▶️/⏸ بکاپ خودکار روزانه", data=b"bk_auto_toggle")],
        [Button.inline("🧾 مقصدهای جاافتاده از بکاپ", data=b"bk_missing")],
        [Button.inline("🔄 تازه‌سازی فهرست رویدادهای بات", data=b"bk_sync_bot")],
        [Button.inline("➕ افزودن دستی مقصد بات", data=b"bk_add_destination")],
        [Button.inline("➕ افزودن دستی منبع مالک", data=b"os_add")],
        [Button.inline("⬅️ ServiceWatch", data=b"sw_menu")],
    ]
    return text, rows


def missing_destinations_panel():
    backup_cfg = STATE.setdefault("backup", {})
    old = backup_cfg.get("last_restored_bot_inventory", []) or []
    current = set(BOT_MEMBER_CHAT_IDS)
    missing = [x for x in old if int(x.get("peer_id", 0) or 0) not in current]
    targets = PROXYHUNTER.cfg().get("publish_targets", []) if PROXYHUNTER else []
    pending = [x for x in targets if isinstance(x, dict) and x.get("requires_manual_reenable")]
    lines = ["🧾 <b>بازیابی مقصدها از بکاپ</b>", "━━━━━━━━━━━━━━━━━━"]
    rows = []
    lines.append(f"عضویت‌هایی که بعد از Restore هنوز تأیید نشده‌اند: {len(missing)}")
    for item in missing[:30]:
        title = str(item.get("title") or item.get("peer_id"))
        link = "@" + str(item.get("username")) if item.get("username") else str(item.get("peer_id"))
        lines.append(f"• {html.escape(title)} · {html.escape(link)}")
    lines.append("")
    lines.append(f"مقصدهای انتخاب‌شدهٔ قبلی که برای جلوگیری از انتشار خودکار متوقف شده‌اند: {len(pending)}")
    for item in pending[:30]:
        title = str(item.get("title") or item.get("peer_id"))
        link = "@" + str(item.get("username")) if item.get("username") else str(item.get("peer_id"))
        lines.append(f"⏸ {html.escape(title)} · {html.escape(link)}")
    if not missing and not pending:
        lines.append("مقصد بازیابی‌نشده یا معلقی از بکاپ باقی نمانده است.")
    else:
        lines.append("۱) بات را دوباره به گروه اضافه کن؛ در کانال آن را ادمین کن و مجوز Post Messages بده.\n۲) پس از اضافه‌شدن، در گروه یک پیام/دستور ایجاد کن یا در کانال یک پست جدید منتشر کن تا رویداد واقعی به بات برسد.\n۳) از افزودن دستی مقصد استفاده کن تا مقصد انتخاب‌شده پس از تأیید دوباره فعال شود.\n۴) مقصدهای قدیمی بعد از Restore تا فعال‌سازی دستی منتشر نمی‌شوند.")
    rows.append([Button.inline("➕ افزودن/فعال‌سازی دستی مقصد", data=b"bk_add_destination")])
    rows.append([Button.inline("🔄 تازه‌سازی فهرست رویدادهای بات", data=b"bk_sync_bot")])
    rows.append([Button.inline("⬅️ بازگشت", data=b"bk_menu")])
    return "\n".join(lines), rows


async def publish_status_report(force=False):
    await refresh_bot_chat_inventory(force=False)
    cfg = PROXYHUNTER.cfg()
    rows = PROXYHUNTER.status_rows(100)
    if not rows:
        return {'sent': 0, 'reason': 'no_status_data'}
    report, _ = PROXYHUNTER.status_message(50)
    fingerprint = hashlib.sha256(json.dumps(
        [(x.get('source_id'), x.get('last_status'), x.get('detail')) for x in rows],
        ensure_ascii=False, sort_keys=True
    ).encode('utf-8')).hexdigest()
    paused_until = float(cfg.get('publish_pause_until', 0) or 0)
    if paused_until > time.time():
        return {'sent': 0, 'reason': 'flood_wait_pause', 'retry_after': int(paused_until-time.time())}
    destinations = eligible_publish_destinations(cfg, OWNER_ID, 'status', force=force, now=time.time())
    if not destinations:
        return {'sent': 0, 'reason': 'not_due'}
    chunks = []
    current = ''
    for line in report.splitlines():
        candidate = (current + '\n' if current else '') + line
        if len(candidate) > 3700 and current:
            chunks.append(current)
            current = line
        else:
            current = candidate
    if current:
        chunks.append(current)
    sent = failed = unchanged = 0
    errors = []
    async with PROXYHUNTER.publish_lock:
        for destination in destinations:
            peer_id = int(destination['peer_id'])
            row = destination['row']
            if not force and row.get('last_status_fingerprint') == fingerprint:
                row['last_status_publish'] = int(time.time())
                unchanged += 1
                continue
            try:
                for index, chunk in enumerate(chunks):
                    prefix = '' if index == 0 else f'<i>ادامه گزارش ({index+1}/{len(chunks)})</i>\n'
                    await PROXYHUNTER.send_publish_message(
                        peer_id, prefix + chunk, parse_mode='html', link_preview=False
                    )
                row['last_status_publish'] = int(time.time())
                row['last_status_fingerprint'] = fingerprint
                sent += 1
            except DuplicatePublishSuppressed:
                unchanged += 1
                print('[STATUS PUBLISH DEDUPE]', peer_id)
                continue
            except FloodWaitError as exc:
                seconds = max(60, int(getattr(exc, 'seconds', 60) or 60))
                cfg['publish_pause_until'] = time.time() + seconds + 5
                errors.append({'peer_id': peer_id, 'error': f'FloodWait {seconds}s'})
                failed += 1
                break
            except Exception as exc:
                if _is_permission_or_membership_error(exc):
                    mark_bot_chat_unpublishable(peer_id, type(exc).__name__)
                errors.append({'peer_id': peer_id, 'error': f'{type(exc).__name__}: {str(exc)[:120]}'})
                failed += 1
        save_state()
    return {'sent': sent, 'failed': failed, 'unchanged': unchanged,
            'reason': None if sent else ('unchanged' if unchanged else 'send_failed'), 'errors': errors[:10]}

async def handle_config_delivery_callback(event, user_id, action, argument):
    """Deliver a selected share link back into the exact chat where its button was published."""
    parts = str(argument or "").split(":")
    token = parts[0] if parts else ""
    cache = V2RAYFINDER.cfg().get("copy_cache", {}) if V2RAYFINDER is not None else {}
    item = cache.get(token)
    if not item or int(item.get("created", 0) or 0) < time.time() - 7 * 86400:
        await event.answer("لینک این پیام منقضی شده است.", alert=True)
        return
    target_peer = getattr(event, "chat_id", None)
    try:
        target_peer = int(target_peer)
        published_peer = int(item.get("peer_id", 0) or 0)
    except (TypeError, ValueError):
        await event.answer("این دکمه باید در همان گروه یا کانالی استفاده شود که پیام در آن منتشر شده است.", alert=True)
        return
    if not published_peer or target_peer != published_peer:
        await event.answer("برای جلوگیری از ارسال به گفت‌وگوی اشتباه، فقط در همان مقصد منتشرکننده قابل استفاده است.", alert=True)
        return

    if target_peer != int(OWNER_ID):
        inv_items = STATE.get("bot_chat_inventory", {}).get("items", [])
        inv = next((x for x in inv_items if isinstance(x, dict) and int(x.get("peer_id", 0) or 0) == target_peer), None)
        if (target_peer not in BOT_MEMBER_CHAT_IDS or not inv or not inv.get("membership_verified")
                or inv.get("membership_status") != "active" or not inv.get("can_post", False)):
            await event.answer("بات دیگر مجوز ارسال در این گروه/کانال را ندارد.", alert=True)
            return
        if str(target_peer) in telegram_source_registry().get("items", {}):
            await event.answer("این چت منبع استخراجِ فقط‌خواندنی است و مقصد انتشار نیست.", alert=True)
            return

    # Per-user pacing avoids turning one public button into repeated group spam.
    rate_store = STATE.setdefault("config_delivery_rate", {})
    rate_key = f"{target_peer}:{int(user_id)}"
    now = time.time()
    previous = float(rate_store.get(rate_key, 0) or 0)
    if now - previous < 4:
        await event.answer("برای دریافت بعدی چند ثانیه صبر کن.", alert=True)
        return
    rate_store[rate_key] = now
    for key, stamp in list(rate_store.items()):
        if now - float(stamp or 0) > 86400:
            rate_store.pop(key, None)

    if PROXYHUNTER is None:
        await event.answer("سامانهٔ ارسال هنوز آماده نیست؛ چند لحظه بعد دوباره امتحان کن.", alert=True)
        return
    uris = [str(x).strip() for x in item.get("items", []) if str(x).strip()]
    if action == "v2ray_copy_one":
        if len(parts) < 2 or not parts[1].isdigit():
            await event.answer("شماره لینک نامعتبر است.", alert=True)
            return
        index = int(parts[1])
        if not 0 <= index < len(uris):
            await event.answer("لینک پیدا نشد.", alert=True)
            return
        chunks = [uris[index]]
    else:
        if not uris:
            await event.answer("لینکی برای نمایش وجود ندارد.", alert=True)
            return
        chunks, current = [], ""
        for uri in uris:
            candidate = (current + "\n" if current else "") + uri
            if len(candidate) > 3400 and current:
                chunks.append(current)
                current = uri
            else:
                current = candidate
        if current:
            chunks.append(current)

    delivered = 0
    suppressed = 0
    for index, chunk in enumerate(chunks, 1):
        header = "🔧 <b>کانفیگ درخواستی</b>"
        if len(chunks) > 1:
            header += f" · بخش {index}/{len(chunks)}"
        body = header + "\n━━━━━━━━━━━━━━━━━━\n<code>" + html.escape(chunk) + "</code>"
        try:
            await PROXYHUNTER.send_publish_message(
                target_peer, body, parse_mode="html", link_preview=False
            )
            delivered += 1
        except DuplicatePublishSuppressed:
            suppressed += 1
        except FloodWaitError as exc:
            seconds = max(60, int(getattr(exc, "seconds", 60) or 60))
            PROXYHUNTER.cfg()["publish_pause_until"] = time.time() + seconds + 5
            save_state()
            await event.answer(f"تلگرام انتشار را موقتاً متوقف کرده است؛ {seconds} ثانیه بعد دوباره امتحان کن.", alert=True)
            return
        except Exception as exc:
            if _is_permission_or_membership_error(exc):
                mark_bot_chat_unpublishable(target_peer, type(exc).__name__)
            await event.answer(f"ارسال در همین گروه ممکن نشد: {type(exc).__name__}", alert=True)
            return
    save_state()
    if delivered:
        await event.answer("✅ کانفیگ در همین گروه نمایش داده شد.")
    elif suppressed:
        await event.answer("این کانفیگ قبلاً در همین گروه نمایش داده شده است.", alert=True)
    else:
        await event.answer("مورد تازه‌ای برای نمایش نیست.", alert=True)


async def callback_handler(event):
    user_id=int(event.sender_id)
    raw=(event.data or b'').decode('utf-8','ignore'); action,_,arg=raw.partition(':')
    public_config_action = action in ('v2ray_copy_one', 'v2ray_copy_all')
    if user_id != OWNER_ID and not public_config_action:
        await event.answer('این پنل فقط برای مالک است.', alert=True); return
    callback_query = getattr(event, 'query', None)
    callback_update_id = getattr(callback_query, 'query_id', None)
    if callback_update_id is None:
        callback_update_id = getattr(event, 'query_id', None)
    if callback_update_id is not None:
        update_kind = 'config_delivery_callback' if public_config_action else 'private_callback'
        if not claim_telegram_update(update_kind, getattr(event, 'chat_id', OWNER_ID), callback_update_id, user_id):
            try:
                await event.answer()
            except Exception:
                pass
            print('[UPDATE DEDUPE] duplicate callback ignored', callback_update_id)
            return
    try:
        if public_config_action:
            await handle_config_delivery_callback(event, user_id, action, arg)
            return
        if action == 'loginpad':
            await owner_login_callback(event, user_id, arg)
            return
        if action == 'np':
            flow = FLOWS.get(user_id)
            if not flow or not flow.get('numeric_pad'):
                await event.answer('این صفحه‌کلید منقضی شده است؛ دوباره از پنل بازش کن.', alert=True)
                return
            current = str(flow.get('buffer', ''))
            if arg.isdigit() and len(arg) == 1:
                if len(current) >= 4:
                    await event.answer('حداکثر ۴ رقم مجاز است.', alert=True)
                    return
                flow['buffer'] = current + arg
            elif arg == 'back':
                flow['buffer'] = current[:-1]
            elif arg == 'clear':
                flow['buffer'] = ''
            elif arg == 'cancel':
                step = flow.get('step')
                peer_key = flow.get('peer_id')
                FLOWS.pop(user_id, None)
                if step in ('dest_interval', 'dest_status_interval') and peer_key is not None:
                    text, rows = destination_settings_panel(str(peer_key))
                else:
                    text, rows = piu_panel()
                await show(event, 'ورود عددی لغو شد.\n\n' + text, rows)
                return
            elif arg == 'ok':
                await finish_numeric_pad(event, user_id, flow)
                return
            else:
                await event.answer('دکمه نامعتبر است.', alert=True)
                return
            text, rows = numeric_pad_view(flow)
            await show(event, text, rows)
            return
        if action=='menu':
            t,r=main_panel(); await show(event,t,r)
        elif action=='login_info':
            connected = await owner_session_authorized()
            state_text = '🟢 سشن مالک متصل و مجاز است.' if connected else '🔴 سشن مالک متصل نیست.'
            rows = []
            if connected:
                rows.append([Button.inline('🔌 قطع اتصال سشن', data=b'login_logout_confirm')])
            else:
                rows.append([Button.inline('🔢 اتصال با صفحه‌کلید شیشه‌ای', data=b'login_start')])
                rows.append([Button.inline('🔄 بارگذاری سشن ذخیره‌شده در تنظیمات', data=b'login_reload_env')])
            rows.append([Button.inline('⬅️ منوی اصلی', data=b'menu')])
            await show(event, '🔐 <b>مدیریت اتصال اکانت مالک</b>\n━━━━━━━━━━━━━━━━━━\n'+state_text+'\n\nشماره و کد ورود را با صفحه‌کلید شیشه‌ای همین ربات وارد می‌کنی. کد در حافظهٔ موقت پردازش می‌شود و در فایل وضعیت یا لاگ نوشته نمی‌شود. فقط مالک ربات اجازهٔ استفاده از این پنل را دارد.', rows)
        elif action=='login_start':
            await owner_login_begin(event, user_id)
        elif action=='login_reload_env':
            STATE['owner_session_disabled'] = False
            STATE['owner_session_use_file'] = False
            save_state()
            connected = await load_owner_session()
            if connected and piu_config().get('enabled') and piu_config().get('chat_id'):
                piu_start_tasks()
            msg = '✅ سشن مالک با موفقیت بارگذاری شد.' if connected else 'سشنی بارگذاری نشد. بخش تنظیمات ابتدای main.py و مقدار SESSION_KEY را بررسی کن.'
            await show(event, msg, [[Button.inline('⬅️ مدیریت اتصال', data=b'login_info')], [Button.inline('⬅️ منوی اصلی', data=b'menu')]])
        elif action=='login_logout_confirm':
            await show(event,'⚠️ با قطع اتصال، کارهای Piu Piu هم متوقف می‌شوند. مطمئنی؟',[[Button.inline('بله، قطع کن',data=b'login_logout'),Button.inline('انصراف',data=b'login_info')]])
        elif action=='login_logout':
            global owner_client
            await owner_login_cleanup(user_id)
            if owner_client:
                try: await owner_client.disconnect()
                finally: owner_client=None
            if OWNER_SESSION_FILE.exists(): OWNER_SESSION_FILE.unlink()
            STATE['owner_session_disabled'] = True
            STATE['owner_session_use_file'] = False
            piu_stop_tasks(); piu_config()['enabled']=False; save_state()
            await show(event,'✅ سشن از این ربات قطع شد. برای لغو کامل دسترسی، نشست را از Telegram → Settings → Devices نیز خارج کن.',[[Button.inline('⬅️ منوی اصلی',data=b'menu')]])
        elif action=='pp_menu':
            t,r=piu_panel(); await show(event,t,r)
        elif action=='pp_groups':
            choices,error=await piu_group_choices()
            if error: await event.answer(error,alert=True); return
            rows=[[Button.inline(title,data=f'pp_group:{pid}'.encode())] for pid,title in choices]
            rows.append([Button.inline('⬅️ بازگشت',data=b'pp_menu')])
            await show(event,'🎯 گروه بازی را انتخاب کن:',rows)
        elif action=='pp_group':
            pid=int(arg); choices,error=await piu_group_choices(); selected=next((x for x in choices if x[0]==pid),None)
            if not selected: await event.answer(error or 'گروه پیدا نشد.',alert=True); return
            cfg=piu_config(); cfg['chat_id'],cfg['chat_title']=selected; save_state(); t,r=piu_panel(); await show(event,'✅ گروه ذخیره شد.\n\n'+t,r)
        elif action=='pp_toggle':
            cfg=piu_config()
            if not cfg.get('chat_id'): await event.answer('ابتدا گروه بازی را انتخاب کن.',alert=True); return
            cfg['enabled']=not cfg['enabled']; cfg['last_error']=''; save_state()
            if cfg['enabled']:
                if not await owner_session_authorized(): cfg['enabled']=False; save_state(); await event.answer('سشن مالک متصل نیست.',alert=True); return
                piu_start_tasks()
            else: piu_stop_tasks()
            t,r=piu_panel(); await show(event,t,r)
        elif action=='pp_intervals':
            vals=(5,10,15,30,60,120,180,360,720,1440)
            rows=[[Button.inline(f'{v} دقیقه',data=f'pp_interval:{v}'.encode()) for v in vals[i:i+3]] for i in range(0,len(vals),3)]
            rows.append([Button.inline('✍️ مقدار دلخواه',data=b'pp_interval_custom')]); rows.append([Button.inline('⬅️ بازگشت',data=b'pp_menu')])
            await show(event,'فاصله خزانه را انتخاب کن (حداقل ۵ دقیقه برای کاهش درخواست‌های تکراری):',rows)
        elif action=='pp_interval':
            v=int(arg)
            if not 5<=v<=1440: raise ValueError('فاصله باید ۵ تا ۱۴۴۰ دقیقه باشد')
            piu_config()['treasury_interval_minutes']=v; save_state(); t,r=piu_panel(); await show(event,t,r)
        elif action=='pp_interval_custom':
            await open_numeric_pad(event, user_id, 'piu_interval')
        elif action=='pp_dungeon_now':
            await event.answer('در حال اجرای دانجن…'); ok=await piu_run_dungeon(); await event.respond('دانجن انجام شد.' if ok else 'سطح دانجن واجد شرایط نبود.')
        elif action=='pp_treasury_now':
            await event.answer('در حال اجرای خزانه…'); await piu_run_treasury(); await event.respond('خزانه انجام شد.')
        elif action=='pf_menu':
            t,r=proxy_finder_panel(); await show(event,t,r)
        elif action=='pf_auto_scan_toggle':
            cfg=PROXYFINDER.cfg(); cfg['auto_scan_enabled']=not cfg.get('auto_scan_enabled',False)
            if cfg['auto_scan_enabled']: cfg['last_auto_scan']=time.time()
            save_state(); t,r=proxy_finder_panel(); await show(event,t,r)
        elif action=='pf_connect_toggle':
            cfg=PROXYFINDER.cfg(); cfg['connect_links_enabled']=not bool(cfg.get('connect_links_enabled',True))
            save_state(); t,r=proxy_finder_panel(); await show(event, '✅ تنظیم دکمه‌های اتصال به‌روزرسانی شد.\n\n'+t, r)
        elif action=='pf_scan_interval':
            vals=(30,60,120,360,720,1440)
            rows=[[Button.inline(f'{v} دقیقه',data=f'pf_scan_interval_set:{v*60}'.encode()) for v in vals[i:i+3]] for i in range(0,len(vals),3)]
            rows.append([Button.inline('⬅️ بازگشت',data=b'pf_menu')]); await show(event,'فاصله اسکن خودکار Proxy Finder (حداقل ۳۰ دقیقه):',rows)
        elif action=='pf_scan_interval_set':
            seconds=int(arg)
            if not 1800<=seconds<=86400: await event.answer('فاصله باید ۳۰ دقیقه تا ۲۴ ساعت باشد.',alert=True); return
            PROXYFINDER.cfg()['scan_interval']=seconds; save_state(); t,r=proxy_finder_panel(); await show(event,t,r)
        elif action=='pf_scan':
            await event.answer('گروه‌ها و کانال‌های منبع خوانده می‌شوند؛ در آن‌ها پیامی ارسال نمی‌شود.')
            source_result=await scan_owner_source_batch(force=True)
            result=await PROXYFINDER.scan(); save_state()
            t,r=proxy_finder_panel()
            summary=(f"منابع بررسی‌شده: {source_result.get('sources',0)}\n"
                     f"پروکسی استخراج‌شده: {source_result.get('proxies_found',0)}\n"
                     f"کانفیگ استخراج‌شده: {source_result.get('configs_found',0)}\n"
                     f"نتایج وب: {result.get('web',0)}\n\n")
            await show(event,summary+t,r)
        elif action=='pf_results':
            items=sorted(PROXYFINDER.cfg().get('results',[]),key=lambda x:(x.get('status')!='TCP_OK',x.get('latency_ms') or 999999))[:10]
            lines=['📋 <b>۱۰ پروکسی برتر بر اساس تست TCP</b>','━━━━━━━━━━━━━━━━━━']
            for i,x in enumerate(items,1):
                lines.append(f"\n{i}. <b>{html.escape(str(x.get('type','PROXY')))} · {html.escape(str(x.get('status','UNKNOWN')))}</b> · {x.get('latency_ms') or '—'} ms")
                lines.append(f"<code>{html.escape(PROXYFINDER.connection_url(x))}</code>")
            if not items: lines.append('نتیجه‌ای وجود ندارد؛ اسکن را اجرا کن.')
            await show(event,'\n'.join(lines),[[Button.inline('⬅️ بازگشت',data=b'pf_menu')]])
        elif action=='cf_menu':
            t,r=config_finder_panel(); await show(event,t,r)
        elif action=='cf_auto_scan_toggle':
            cfg=V2RAYFINDER.cfg(); cfg['auto_scan_enabled']=not cfg.get('auto_scan_enabled',False)
            if cfg['auto_scan_enabled']: cfg['last_auto_scan']=time.time()
            save_state(); t,r=config_finder_panel(); await show(event,t,r)
        elif action=='cf_scan_interval':
            vals=(30,60,120,360,720,1440)
            rows=[[Button.inline(f'{v} دقیقه',data=f'cf_scan_interval_set:{v*60}'.encode()) for v in vals[i:i+3]] for i in range(0,len(vals),3)]
            rows.append([Button.inline('⬅️ بازگشت',data=b'cf_menu')]); await show(event,'فاصله اسکن خودکار Config Finder (حداقل ۳۰ دقیقه):',rows)
        elif action=='cf_scan_interval_set':
            seconds=int(arg)
            if not 1800<=seconds<=86400: await event.answer('فاصله باید ۳۰ دقیقه تا ۲۴ ساعت باشد.',alert=True); return
            V2RAYFINDER.cfg()['scan_interval']=seconds; save_state(); t,r=config_finder_panel(); await show(event,t,r)
        elif action=='cf_scan':
            await event.answer('گروه‌ها و کانال‌های منبع خوانده می‌شوند؛ در آن‌ها پیامی ارسال نمی‌شود.')
            source_result=await scan_owner_source_batch(force=True)
            result=await V2RAYFINDER.scan(); save_state()
            t,r=config_finder_panel()
            summary=(f"منابع بررسی‌شده: {source_result.get('sources',0)}\n"
                     f"پروکسی استخراج‌شده: {source_result.get('proxies_found',0)}\n"
                     f"کانفیگ استخراج‌شده: {source_result.get('configs_found',0)}\n"
                     f"نتایج وب: {result.get('web',0)}\n\n")
            await show(event,summary+t,r)
        elif action=='cf_results':
            items=sorted(V2RAYFINDER.cfg().get('results',[]),key=lambda x:(x.get('status')!='TCP_OK',x.get('latency_ms') or 999999))[:10]
            lines=['📋 <b>۱۰ کانفیگ برتر</b>','━━━━━━━━━━━━━━━━━━']
            for i,x in enumerate(items,1): lines.append(f"\n{i}. {html.escape(str(x.get('scheme','CONFIG')))} · {x.get('status')} · {x.get('latency_ms') or '—'} ms\n<code>{html.escape(str(x.get('uri',''))[:850])}</code>")
            if not items: lines.append('نتیجه‌ای وجود ندارد؛ اسکن را اجرا کن.')
            lines.append('\n⚠️ TCP_OK فقط دسترسی TCP را نشان می‌دهد، نه امنیت یا عملکرد کامل کانفیگ.')
            await show(event,'\n'.join(lines),[[Button.inline('⬅️ بازگشت',data=b'cf_menu')]])
        elif action=='sw_menu':
            t,r=servicewatch_panel(); await show(event,t,r)
        elif action=='sw_scan':
            await event.answer('بررسی منابع شروع شد.')
            result=await PROXYHUNTER.scan(); save_state(); t,r=servicewatch_panel()
            await show(event,f"بررسی تمام شد: {result.get('up',0)} سالم، {result.get('down',0)} خطادار، تغییر وضعیت: {result.get('changed',0)}\n\n"+t,r)
        elif action=='sw_results':
            t,r=PROXYHUNTER.status_message(50); await show(event,t,[[Button.inline('⬅️ بازگشت',data=b'sw_menu')]])
        elif action=='sw_add':
            FLOWS[user_id]={'step':'sw_add'}; await show(event,'آدرس وب‌سایت (https://...) یا آیدی/لینک کانال تلگرام را بفرست.\nلغو: /cancel')
        elif action=='sw_sources':
            cfg=PROXYHUNTER.cfg(); lines=['🗂 <b>منابع ServiceWatch</b>','━━━━━━━━━━━━━━━━━━']
            rows=[]
            for i,x in enumerate(cfg['sources'][:40]):
                lines.append(f"{i+1}. {'🌐' if x['kind']=='website' else '📣'} {html.escape(str(x.get('title') or x['value']))}\n<code>{html.escape(str(x['value'])[:100])}</code>")
                rows.append([Button.inline(f'🗑 حذف {i+1}',data=f'sw_del:{i}'.encode())])
            if not cfg['sources']: lines.append('منبعی ثبت نشده است.')
            rows.append([Button.inline('⬅️ بازگشت',data=b'sw_menu')]); await show(event,'\n'.join(lines),rows)
        elif action=='sw_del':
            i=int(arg); sources=PROXYHUNTER.cfg()['sources']
            if not 0<=i<len(sources): await event.answer('منبع پیدا نشد.',alert=True); return
            sources.pop(i); save_state(); t,r=servicewatch_panel(); await show(event,'منبع حذف شد.\n\n'+t,r)
        elif action=='sw_discover':
            await event.answer('کشف منابع عمومی وضعیت سرویس‌ها شروع شد.')
            result=await PROXYHUNTER.discover_public_status_sources(); save_state()
            await show(event,f"کشف تمام شد\nمنابع تازه: {result.get('added',0)}\nوب‌سایت: {result.get('websites',0)}\nتلگرام: {result.get('telegram',0)}",[[Button.inline('🗂 منابع',data=b'sw_sources')],[Button.inline('⬅️ بازگشت',data=b'sw_menu')]])
        elif action=='sw_discover_toggle':
            cfg=PROXYHUNTER.cfg(); cfg['auto_discovery']=not cfg.get('auto_discovery',False); cfg['auto_discovery_confirmed']=True
            if cfg['auto_discovery']: cfg['last_discovery_attempt']=time.time()
            save_state(); t,r=servicewatch_panel(); await show(event,t,r)
        elif action=='sw_discover_interval':
            vals=(1,3,6,12,24)
            rows=[[Button.inline(f'{v} ساعت',data=f'sw_discover_interval_set:{v*3600}'.encode()) for v in vals[i:i+3]] for i in range(0,len(vals),3)]
            rows.append([Button.inline('⬅️ بازگشت',data=b'sw_menu')]); await show(event,'فاصله کشف خودکار منابع (حداقل ۱ ساعت):',rows)
        elif action=='sw_discover_interval_set':
            seconds=int(arg)
            if not 3600<=seconds<=86400: await event.answer('فاصله باید ۱ تا ۲۴ ساعت باشد.',alert=True); return
            PROXYHUNTER.cfg()['auto_discovery_interval']=seconds; save_state(); t,r=servicewatch_panel(); await show(event,t,r)
        elif action=='sw_toggle':
            cfg=PROXYHUNTER.cfg(); cfg['enabled']=not cfg.get('enabled',True); save_state(); t,r=servicewatch_panel(); await show(event,t,r)
        elif action=='sw_publish':
            cfg=PROXYHUNTER.cfg(); cfg['publish_enabled']=not cfg.get('publish_enabled',False); save_state(); t,r=servicewatch_panel(); await show(event,t,r)
        elif action=='sw_pub_now':
            await event.answer('در حال انتشار موارد تازه…'); result=await PROXYHUNTER.publish_best(force=True); save_state()
            await event.respond(f"انتشار Proxy/Config: ارسال موفق {result.get('sent',0)}، ناموفق {result.get('failed',0)}، وضعیت {result.get('reason') or 'ok'}")
        elif action=='sw_status_publish':
            cfg=PROXYHUNTER.cfg(); cfg['status_publish_enabled']=not cfg.get('status_publish_enabled',False); save_state(); t,r=servicewatch_panel(); await show(event,t,r)
        elif action=='sw_status_now':
            await event.answer('در حال انتشار گزارش سلامت…'); result=await publish_status_report(force=True)
            await event.respond(f"گزارش سلامت: ارسال موفق {result.get('sent',0)}، ناموفق {result.get('failed',0)}، وضعیت {result.get('reason') or 'ok'}")
        elif action=='sw_pubmode':
            rows = []
            for key, label in PUBLISH_MODE_LABELS.items():
                mark = '✅ ' if normalize_publish_mode(PROXYHUNTER.cfg().get('publish_mode')) == key else ''
                rows.append([Button.inline(mark + label, data=f'sw_pubmode_set:{key}'.encode())])
            rows.append([Button.inline('⬅️ بازگشت', data=b'sw_menu')])
            await show(event, '🧭 حالت انتشار را انتخاب کن. این حالت فقط مقصدهای مجاز از فهرست انتخاب‌شده را در بر می‌گیرد:', rows)
        elif action=='sw_pubmode_set':
            if arg not in PUBLISH_MODE_LABELS:
                await event.answer('حالت انتشار نامعتبر است.', alert=True); return
            PROXYHUNTER.cfg()['publish_mode'] = arg
            save_state(); t,r=servicewatch_panel(); await show(event,'✅ حالت انتشار ذخیره شد.\n\n'+t,r)
        elif action in ('sw_targets', 'sw_targets_page'):
            page = int(arg or 0) if action == 'sw_targets_page' else 0
            choices,error=await group_choices()
            if error: await event.answer(error,alert=True); return
            cfg=PROXYHUNTER.cfg()
            selected={int(x.get('peer_id')) for x in cfg.get('publish_targets',[]) if str(x.get('peer_id','')).lstrip('-').isdigit()}
            page_size=12; start_index=max(0,page)*page_size; page_items=choices[start_index:start_index+page_size]
            rows=[]
            for pid,title,kind,owner_managed,is_admin,*_extra in page_items:
                mark='✅' if pid in selected else '➕'
                icon='📣' if kind=='channel' else ('👑' if owner_managed else '👥')
                suffix=' · مدیر' if is_admin and not owner_managed else ''
                rows.append([Button.inline(f'{mark} {icon} {title[:30]}{suffix}',data=f'sw_target:{pid}:{page}'.encode())])
            nav=[]
            if page>0: nav.append(Button.inline('⬅️ قبلی',data=f'sw_targets_page:{page-1}'.encode()))
            if start_index+page_size<len(choices): nav.append(Button.inline('بعدی ➡️',data=f'sw_targets_page:{page+1}'.encode()))
            if nav: rows.append(nav)
            rows.append([Button.inline('⚙️ تنظیم مقصدهای انتخاب‌شده',data=b'sw_dest_settings_list')])
            rows.append([Button.inline('⬅️ بازگشت',data=b'sw_menu')])
            await show(event,f'🎯 مقصدهای قابل‌دسترسی ربات\nصفحه {page+1} از {max(1,(len(choices)+page_size-1)//page_size)}\nفهرست فقط از گفتگوهای خودِ بات خوانده می‌شود؛ عضویت مالک کافی نیست و بات باید مجوز ارسال داشته باشد.',rows)
        elif action=='sw_target':
            target_parts=arg.split(':'); pid=int(target_parts[0]); page=int(target_parts[1]) if len(target_parts)>1 and target_parts[1].isdigit() else 0
            choices,error=await group_choices(); selected=next((x for x in choices if x[0]==pid),None)
            if not selected: await event.answer(error or 'گروه یا کانال در دسترس نیست.',alert=True); return
            _,title,kind,owner_managed,is_admin,*_extra=selected
            cfg=PROXYHUNTER.cfg(); targets=cfg.setdefault('publish_targets',[])
            existing=next((x for x in targets if int(x.get('peer_id',0))==pid),None)
            if existing:
                targets.remove(existing)  # Keep managed_chats settings for a future re-selection.
            else:
                target={'peer_id':pid,'title':title,'kind':kind,'owner_managed':bool(owner_managed),'admin':bool(is_admin)}
                targets.append(target)
                ensure_destination_row(cfg,pid,title,kind,owner_managed,False)
            save_state()
            choices,error=await group_choices()
            selected_ids={int(x.get('peer_id')) for x in cfg.get('publish_targets',[])}
            rows=[]
            page_size=12; page_items=choices[page*page_size:(page+1)*page_size]
            for gpid,gtitle,gkind,gowner,gadmin,*_extra in page_items:
                icon='📣' if gkind=='channel' else '👥'
                rows.append([Button.inline(('✅ ' if gpid in selected_ids else '➕ ')+icon+' '+gtitle[:30],data=f'sw_target:{gpid}:{page}'.encode())])
            nav=[]
            if page>0: nav.append(Button.inline('⬅️ قبلی',data=f'sw_targets_page:{page-1}'.encode()))
            if (page+1)*page_size<len(choices): nav.append(Button.inline('بعدی ➡️',data=f'sw_targets_page:{page+1}'.encode()))
            if nav: rows.append(nav)
            rows.append([Button.inline('⚙️ تنظیم جداگانه مقصدها',data=b'sw_dest_settings_list')])
            rows.append([Button.inline('⬅️ بازگشت',data=b'sw_menu')])
            await show(event,'✅ فهرست مقصدها به‌روزرسانی شد.\nبرای تعیین زمان و نوع پیام هر مقصد، وارد تنظیمات جداگانه شو.',rows)
        elif action=='sw_dest_settings_list':
            t,r=destination_settings_list_panel(); await show(event,t,r)
        elif action=='sw_dest_settings':
            if arg != 'owner' and not arg.lstrip('-').isdigit():
                await event.answer('شناسه مقصد نامعتبر است.',alert=True); return
            t,r=destination_settings_panel(arg); await show(event,t,r)
        elif action.startswith('sw_dest_'):
            parts=arg.split(':')
            if len(parts)<1: await event.answer('پارامتر مقصد نامعتبر است.',alert=True); return
            # All destination actions use peer IDs; "owner" represents the owner's private chat.
            peer_key=parts[0] if parts else ''
            if not peer_key or (peer_key!='owner' and not peer_key.lstrip('-').isdigit()):
                await event.answer('شناسه مقصد نامعتبر است.',alert=True); return
            row=destination_row_for_ui(peer_key)
            if action=='sw_dest_toggle': row['enabled']=not row.get('enabled',True)
            elif action=='sw_dest_pc_toggle':
                combined=not row.get('publish_proxy_config',True)
                row['publish_configs']=combined; row['publish_proxies']=combined; row['publish_proxy_config']=combined
            elif action=='sw_dest_config_toggle':
                row['publish_configs']=not row.get('publish_configs',True)
                row['publish_proxy_config']=bool(row.get('publish_configs') or row.get('publish_proxies'))
            elif action=='sw_dest_proxy_toggle':
                row['publish_proxies']=not row.get('publish_proxies',True)
                row['publish_proxy_config']=bool(row.get('publish_configs') or row.get('publish_proxies'))
            elif action=='sw_dest_status_toggle': row['publish_status']=not row.get('publish_status',True)
            elif action=='sw_dest_pin': row['pin_messages']=not row.get('pin_messages',False)
            elif action=='sw_dest_owner_group_toggle':
                if row.get('kind') != 'group': await event.answer('این گزینه فقط برای گروه‌هاست.',alert=True); return
                row['owner_managed']=not row.get('owner_managed',False)
                for target in PROXYHUNTER.cfg().get('publish_targets',[]):
                    if int(target.get('peer_id',0))==int(peer_key): target['owner_managed']=row['owner_managed']
            elif action=='sw_dest_always': row['schedule_mode']='always'
            elif action=='sw_dest_schedule':
                FLOWS[user_id]={'step':'dest_schedule_start','peer_id':peer_key}
                await show(event,'ساعت شروع را به قالب 24 ساعته بفرست؛ نمونه: 08:30\nلغو: /cancel')
                return
            elif action=='sw_dest_timezone':
                FLOWS[user_id]={'step':'dest_timezone','peer_id':peer_key}
                await show(event,'منطقه زمانی را با نام IANA بفرست؛ نمونه: Europe/Berlin یا Asia/Tehran\nلغو: /cancel')
                return
            elif action=='sw_dest_interval':
                vals=(5,10,15,30,60,120,360,720,1440)
                rows=[[Button.inline(f'{v} دقیقه',data=f'sw_dest_interval_set:{peer_key}:{v*60}'.encode()) for v in vals[i:i+3]] for i in range(0,len(vals),3)]
                rows.append([Button.inline('✍️ مقدار دلخواه',data=f'sw_dest_interval_custom:{peer_key}'.encode())])
                rows.append([Button.inline('⬅️ بازگشت',data=f'sw_dest_settings:{peer_key}'.encode())])
                await show(event,'فاصله انتشار Proxy/Config فقط برای این مقصد:',rows); return
            elif action=='sw_dest_status_interval':
                vals=(5,10,15,30,60,120,360,720,1440)
                rows=[[Button.inline(f'{v} دقیقه',data=f'sw_dest_status_interval_set:{peer_key}:{v*60}'.encode()) for v in vals[i:i+3]] for i in range(0,len(vals),3)]
                rows.append([Button.inline('✍️ مقدار دلخواه',data=f'sw_dest_status_interval_custom:{peer_key}'.encode())])
                rows.append([Button.inline('⬅️ بازگشت',data=f'sw_dest_settings:{peer_key}'.encode())])
                await show(event,'فاصله گزارش سلامت فقط برای این مقصد:',rows); return
            elif action in ('sw_dest_interval_set','sw_dest_status_interval_set'):
                try: seconds=int(parts[1]) if len(parts)>1 else 0
                except ValueError: seconds=0
                if not 300<=seconds<=86400: await event.answer('فاصله باید بین ۵ دقیقه تا ۲۴ ساعت باشد.',alert=True); return
                if action=='sw_dest_interval_set': row['interval_seconds']=seconds
                else: row['status_interval_seconds']=seconds
            elif action in ('sw_dest_interval_custom','sw_dest_status_interval_custom'):
                numeric_step = 'dest_interval' if action=='sw_dest_interval_custom' else 'dest_status_interval'
                await open_numeric_pad(event, user_id, numeric_step, peer_id=peer_key)
                return
            elif action=='sw_dest_remove':
                if peer_key=='owner': await event.answer('پیوی مالک را از این فهرست حذف نمی‌توان کرد.',alert=True); return
                pid=int(peer_key); cfg=PROXYHUNTER.cfg()
                cfg['publish_targets']=[x for x in cfg.get('publish_targets',[]) if int(x.get('peer_id',0))!=pid]
                cfg.setdefault('managed_chats',{}).pop(str(pid),None)
                save_state(); t,r=destination_settings_list_panel(); await show(event,'مقصد حذف شد.\n\n'+t,r); return
            save_state(); t,r=destination_settings_panel(peer_key); await show(event,'✅ تنظیم مقصد ذخیره شد.\n\n'+t,r)
        elif action=='os_menu':
            t,r=owner_sources_panel(0); await show(event,t,r)
        elif action=='os_page':
            t,r=owner_sources_panel(int(arg or 0)); await show(event,t,r)
        elif action=='os_toggle':
            parts=arg.split(':'); peer_key=parts[0]; page=int(parts[1]) if len(parts)>1 and parts[1].isdigit() else 0
            row=telegram_source_registry().get('items',{}).get(str(int(peer_key)))
            if row is None: await event.answer('منبع پیدا نشد.',alert=True); return
            row['enabled']=not bool(row.get('enabled',True)); save_state()
            t,r=owner_sources_panel(page); await show(event,'✅ وضعیت منبع تغییر کرد.\n\n'+t,r)
        elif action=='os_refresh':
            await event.answer('فهرست گروه‌ها و کانال‌های مالک همگام می‌شود…')
            result=await sync_owner_dialog_sources(force=True); save_state()
            t,r=owner_sources_panel(0)
            await show(event,f"همگام‌سازی انجام شد: {result.get('groups',0)} گروه، {result.get('channels',0)} کانال.\n{result.get('error') or ''}\n\n"+t,r)
        elif action=='os_search':
            await event.answer('جست‌وجوی عمومی تلگرام شروع شد؛ در گروه‌ها پیامی ارسال نمی‌شود.')
            await sync_owner_dialog_sources(force=True)
            result=await discover_public_telegram_sources(force=True); save_state()
            t,r=owner_sources_panel(0)
            await show(event,f"نتایج عمومی پیدا‌شده: {result.get('found',0)} · خطا: {result.get('error') or 'ندارد'}\n\n"+t,r)
        elif action=='os_scan':
            await event.answer('استخراج و تست دسته بعدی شروع شد…')
            result=await scan_owner_source_batch(force=True)
            save_state(); t,r=owner_sources_panel(0)
            await show(event,(f"منابع بررسی‌شده: {result.get('sources',0)}\n"
                              f"Proxy: {result.get('proxies_found',0)} استخراج · {result.get('proxies_tested',0)} تست\n"
                              f"Config: {result.get('configs_found',0)} استخراج · {result.get('configs_tested',0)} تست\n"
                              f"خطا: {', '.join(result.get('errors',[])[:3]) or 'ندارد'}\n\n")+t,r)
        elif action=='os_add':
            FLOWS[user_id]={'step':'owner_source_add'}
            await show(event,'➕ لینک عمومی، @username یا شناسه عددی گروه/کانال مالک را بفرست. برای گروه خصوصی می‌توانی یک پیام از همان گروه را فوروارد کنی.\nبات به هیچ گروهی خودکار ملحق نمی‌شود و در منبع پیام نمی‌فرستد.\nلغو: /cancel')
        elif action=='os_auto_toggle':
            root=telegram_source_registry(); root['auto_scan_enabled']=not bool(root.get('auto_scan_enabled',True)); save_state()
            t,r=owner_sources_panel(0); await show(event,('✅ استخراج خودکار فعال شد.' if root['auto_scan_enabled'] else '⏸ استخراج خودکار متوقف شد.')+'\n\n'+t,r)
        elif action=='bk_add_destination':
            FLOWS[user_id]={'step':'bot_destination_add'}
            await show(event,'➕ مقصد انتشار را وارد کن: @username یا شناسه عددی.\n\nابتدا خود بات را به مقصد اضافه کن؛ در گروه یک پیام/دستور یا در کانال یک پست تازه ایجاد شود تا عضویت واقعی بات ثبت شود. فقط چت‌هایی که بات در آن‌ها امکان ارسال دارد و منبع استخراجِ فقط‌خواندنی نیستند، قابل انتشارند. عضویت مالک کافی نیست.\nلغو: /cancel')
        elif action=='bk_menu':
            t,r=backup_panel(); await show(event,t,r)
        elif action=='bk_create':
            await event.answer('در حال ساخت بکاپ کامل رمزنگاری‌شده…')
            path=await send_full_backup_to_owner()
            t,r=backup_panel(); await show(event,'✅ فایل بکاپ کامل در همین گفت‌وگو ارسال شد.\n'+html.escape(path.name)+'\n\n'+t,r)
        elif action=='bk_auto_toggle':
            cfg=STATE.setdefault('backup',{}); cfg['auto_enabled']=not bool(cfg.get('auto_enabled',False)); save_state()
            t,r=backup_panel(); await show(event,('✅ بکاپ خودکار هر ۲۴ ساعت فعال شد.' if cfg['auto_enabled'] else '⏸ بکاپ خودکار خاموش شد.')+'\n\n'+t,r)
        elif action=='bk_restore':
            FLOWS[user_id]={'step':'backup_restore'}
            await show(event,'📤 فایل بکاپ رمزنگاری‌شده با پسوند <code>.ppbackup</code> را همین‌جا به‌صورت Document ارسال کن.\nبکاپ باید با همین SESSION_KEY ساخته شده باشد.\nلغو: /cancel')
        elif action=='bk_missing':
            await refresh_bot_chat_inventory(force=True)
            t,r=missing_destinations_panel(); await show(event,t,r)
        elif action=='bk_sync_bot':
            result=await refresh_bot_chat_inventory(force=True)
            t,r=backup_panel()
            await show(event,f"فهرست عضویت‌های واقعی بات تازه شد: {len(result)} گروه/کانال.\n\n"+t,r)
        elif action=='sw_status_interval':
            vals=(5,10,15,30,60,120,360,720,1440)
            rows=[[Button.inline(f'{v} دقیقه',data=f'sw_status_interval_set:{v*60}'.encode()) for v in vals[i:i+3]] for i in range(0,len(vals),3)]
            rows.append([Button.inline('⬅️ بازگشت',data=b'sw_menu')]); await show(event,'فاصله انتشار گزارش سلامت را انتخاب کن:',rows)
        elif action=='sw_status_interval_set':
            PROXYHUNTER.cfg()['status_publish_interval']=max(300,min(86400,int(arg))); save_state(); t,r=servicewatch_panel(); await show(event,t,r)
        elif action=='sw_pubinterval':
            vals=(5,10,15,30,60,120,360,720,1440)
            rows=[[Button.inline(f'{v} دقیقه',data=f'sw_pub_interval:{v*60}'.encode()) for v in vals[i:i+3]] for i in range(0,len(vals),3)]
            rows.append([Button.inline('⬅️ بازگشت',data=b'sw_menu')]); await show(event,'فاصله انتشار خودکار را انتخاب کن:',rows)
        elif action=='sw_interval':
            vals=(1,5,10,15,30,60)
            rows=[[Button.inline(f'{v} دقیقه',data=f'sw_setinterval:{v*60}'.encode()) for v in vals[i:i+3]] for i in range(0,len(vals),3)]
            rows.append([Button.inline('⬅️ بازگشت',data=b'sw_menu')]); await show(event,'فاصله بررسی ServiceWatch را انتخاب کن:',rows)
        elif action=='sw_setinterval':
            v=max(60,min(86400,int(arg))); PROXYHUNTER.cfg()['interval']=v; save_state(); t,r=servicewatch_panel(); await show(event,t,r)
        elif action=='sw_pub_interval':
            v=max(300,min(86400,int(arg))); PROXYHUNTER.cfg()['publish_interval']=v; save_state(); t,r=servicewatch_panel(); await show(event,t,r)
        else:
            await event.answer('عملیات ناشناخته است.',alert=True)
    except Exception as exc:
        print('[CALLBACK ERROR]',action,type(exc).__name__,str(exc)[:240])
        try: await event.answer(f'خطا: {type(exc).__name__}',alert=True)
        except Exception: pass

async def message_handler(event):
    uid=int(event.sender_id)
    if uid != OWNER_ID: return
    incoming_message = getattr(event, 'message', None)
    incoming_id = getattr(incoming_message, 'id', None)
    incoming_chat_id = getattr(event, 'chat_id', None) or uid
    if not claim_telegram_update('private_message', incoming_chat_id, incoming_id, uid):
        print('[UPDATE DEDUPE] duplicate private message ignored', incoming_chat_id, incoming_id)
        return
    text=(event.raw_text or '').strip()
    flow_now=FLOWS.get(uid,{})
    if flow_now.get('step')=='backup_restore' and getattr(event.message,'media',None) is not None:
        file_info=getattr(event.message,'file',None)
        filename=str(getattr(file_info,'name','') or '')
        size=int(getattr(file_info,'size',0) or 0)
        if not filename.lower().endswith('.ppbackup'):
            await event.respond('فقط فایل بکاپ با پسوند .ppbackup پذیرفته می‌شود.'); return
        if size and size>100*1024*1024:
            await event.respond('حجم بکاپ بیشتر از ۱۰۰ مگابایت است.'); return
        buffer=io.BytesIO()
        try:
            await event.download_media(file=buffer)
            result=await restore_full_backup_bytes(buffer.getvalue())
            FLOWS.pop(uid,None)
            await event.respond(f"✅ بازیابی انجام شد. فایل‌های بازیابی‌شده: {result.get('restored',0)}.\\nبرای اعمال کامل داده‌های پایگاه، برنامه را یک‌بار در Railway Restart کن.\\nگروه‌هایی که بات در آن‌ها عضو نیست از تلگرام دوباره به بات اضافه کن و سپس همگام‌سازی را بزن.")
        except Exception as exc:
            await event.respond(f"بازیابی انجام نشد: {type(exc).__name__}: {str(exc)[:180]}")
        return
    if text in ('/start','/menu'):
        t,r=main_panel(); await event.respond(t,buttons=r); return
    if text=='/status':
        await event.respond(f"Bot: online\nOwner session: {'connected' if await owner_session_authorized() else 'not connected'}\nPiu Piu: {'enabled' if piu_config()['enabled'] else 'disabled'}")
        return
    if text=='/login':
        t, r = main_panel()
        await event.respond('برای اتصال سشن، از پنل روی «اتصال سشن مالک» بزن؛ شماره و کد را با صفحه‌کلید شیشه‌ای داخل همین ربات وارد کن.', buttons=r)
        return
    if text=='/logoutsession':
        global owner_client
        await owner_login_cleanup(uid)
        if owner_client:
            await owner_client.disconnect(); owner_client=None
        if OWNER_SESSION_FILE.exists(): OWNER_SESSION_FILE.unlink()
        STATE['owner_session_disabled'] = True
        STATE['owner_session_use_file'] = False
        piu_stop_tasks(); piu_config()['enabled']=False; save_state()
        await event.respond('سشن از ربات قطع شد. برای لغو کامل، نشست را از Telegram → Settings → Devices خارج کن.'); return
    if text=='/cancel':
        flow = FLOWS.get(uid, {})
        if flow.get('owner_login'):
            await owner_login_cleanup(uid)
        else:
            FLOWS.pop(uid, None)
        await event.respond('عملیات جاری لغو شد.'); return
    flow=FLOWS.get(uid,{})
    step=flow.get('step')
    if step in ('dest_schedule_start','dest_schedule_end','dest_timezone','dest_interval','dest_status_interval'):
        peer_key=flow.get('peer_id','owner')
        try:
            row=destination_row_for_ui(peer_key)
        except Exception as exc:
            FLOWS.pop(uid,None); await event.respond(f'مقصد پیدا نشد: {type(exc).__name__}'); return
        if step in ('dest_schedule_start','dest_schedule_end'):
            parsed=_time_value(text)
            if parsed is None:
                await event.respond('قالب ساعت درست نیست. نمونه معتبر: 08:30'); return
            if step=='dest_schedule_start':
                flow['start_time']=text.strip()
                flow['step']='dest_schedule_end'
                await event.respond('حالا ساعت پایان را بفرست؛ نمونه: 22:00'); return
            row['start_time']=flow.get('start_time','00:00')
            row['end_time']=text.strip()
            row['schedule_mode']='window'
            FLOWS.pop(uid,None); save_state()
            t,r=destination_settings_panel(peer_key); await event.respond('✅ بازه زمانی مقصد ذخیره شد.\n\n'+t,buttons=r); return
        if step=='dest_timezone':
            try: ZoneInfo(text.strip())
            except Exception: await event.respond('نام منطقه زمانی معتبر نیست. نمونه: Europe/Berlin'); return
            row['timezone']=text.strip()
            FLOWS.pop(uid,None); save_state()
            t,r=destination_settings_panel(peer_key); await event.respond('✅ منطقه زمانی ذخیره شد.\n\n'+t,buttons=r); return
        try: minutes=int(text)
        except ValueError: await event.respond('فقط عدد صحیح بین ۵ تا ۱۴۴۰ بفرست.'); return
        if not 5<=minutes<=1440:
            await event.respond('فاصله باید بین ۵ تا ۱۴۴۰ دقیقه باشد.'); return
        if step=='dest_interval': row['interval_seconds']=minutes*60
        else: row['status_interval_seconds']=minutes*60
        FLOWS.pop(uid,None); save_state()
        t,r=destination_settings_panel(peer_key); await event.respond('✅ فاصله مقصد ذخیره شد.\n\n'+t,buttons=r); return
    if step=='owner_source_add':
        try:
            forwarded = event.message if getattr(event.message,'fwd_from',None) else None
            row=await add_owner_source_manually(text, forwarded_message=forwarded)
            FLOWS.pop(uid,None); save_state()
            t,r=owner_sources_panel(0)
            await event.respond(f"✅ منبع ثبت شد: {html.escape(row.get('title',''))}\\nهیچ پیامی به آن گروه/کانال ارسال نمی‌شود.\\n\\n"+t,buttons=r)
        except Exception as exc:
            await event.respond(f"ثبت منبع ناموفق بود: {type(exc).__name__}: {str(exc)[:180]}")
        return
    if step=='bot_destination_add':
        try:
            forwarded = event.message if getattr(event.message,'fwd_from',None) else None
            row=await add_bot_publish_destination_manually(text, forwarded_message=forwarded)
            FLOWS.pop(uid,None); save_state()
            t,r=backup_panel()
            await event.respond(f"✅ مقصد انتشار ثبت شد: {html.escape(row.get('title',''))}\nفقط چون خود بات عضو آن است به فهرست مقصدها اضافه شد.\n\n"+t,buttons=r)
        except Exception as exc:
            await event.respond(f"افزودن مقصد انجام نشد: {type(exc).__name__}: {str(exc)[:180]}")
        return
    if step=='piu_interval':
        try: v=int(text)
        except ValueError: await event.respond('فقط عدد صحیح بین ۵ تا ۱۴۴۰ بفرست.'); return
        if not 5<=v<=1440: await event.respond('عدد باید بین ۵ تا ۱۴۴۰ باشد.'); return
        piu_config()['treasury_interval_minutes']=v; save_state(); FLOWS.pop(uid,None); t,r=piu_panel(); await event.respond('فاصله ذخیره شد.\n\n'+t,buttons=r); return
    if step=='sw_add':
        value=text.strip(); kind='website' if value.lower().startswith(('http://','https://')) else 'telegram'
        try:
            if kind=='website' and not await _public_source_url(value): raise ValueError('آدرس وب‌سایت عمومی و معتبر نیست.')
            if kind=='telegram':
                value=re.sub(r'^https?://t\.me/','@',value,flags=re.I).strip()
                if value.startswith('t.me/'): value='@'+value[5:]
                if not value.startswith('@') and not value.lstrip('-').isdigit(): value='@'+value
            PROXYHUNTER.add_source(kind,value)
            FLOWS.pop(uid,None); save_state(); t,r=servicewatch_panel(); await event.respond('منبع اضافه شد.\n\n'+t,buttons=r)
        except Exception as exc: await event.respond(f'افزودن منبع ناموفق: {type(exc).__name__}: {str(exc)[:160]}')
        return
    await event.respond('از /start برای بازکردن پنل استفاده کن. دستورها: /login /status /cancel؛ اتصال سشن از طریق صفحه‌کلید شیشه‌ای پنل انجام می‌شود.')

# -------------------- Background workers --------------------
async def background_loop():
    while True:
        now=time.time()
        try:
            cfg=PROXYHUNTER.cfg()
            source_root=telegram_source_registry()
            owner_ready=get_owner_user_client() is not None
            if owner_ready:
                if (now >= float(source_root.get('owner_dialog_retry_at', 0) or 0)
                        and now - float(source_root.get('last_owner_dialog_sync', 0) or 0) >= 86400):
                    result=await sync_owner_dialog_sources(force=False)
                    if result.get('groups') or result.get('channels') or result.get('error'):
                        print('[OWNER SOURCE INVENTORY]',result)
                if (now >= float(source_root.get('global_search_retry_at', 0) or 0)
                        and now - float(source_root.get('last_global_search', 0) or 0) >= 86400):
                    result=await discover_public_telegram_sources(force=False)
                    if result.get('found') or result.get('error'):
                        print('[PUBLIC TELEGRAM SEARCH]',result)
                source_root=telegram_source_registry()
                if source_root.get('auto_scan_enabled',True) and now-float(source_root.get('last_source_scan_attempt',0) or 0)>=int(source_root.get('scan_interval_seconds',1800)) and owner_api_pause_remaining()<=0:
                    result=await scan_owner_source_batch(force=False)
                    if result.get('sources') or result.get('errors') or result.get('reason')=='no_sources':
                        print('[OWNER SOURCES SCAN]',result)
            backup_cfg=STATE.setdefault('backup',{})
            backup_interval=max(86400,int(backup_cfg.get('interval_seconds',86400) or 86400))
            if backup_cfg.get('auto_enabled',False) and now-float(backup_cfg.get('last_auto_attempt',0) or 0)>=backup_interval:
                backup_cfg['last_auto_attempt']=int(now); save_state()
                try:
                    backup_path,_=await create_full_backup_file()
                    if backup_cfg.get('auto_send_to_owner',False) and bot is not None:
                        await bot.send_file(OWNER_ID,str(backup_path),caption='📦 پشتیبان خودکار روزانه')
                    print('[AUTO BACKUP]',backup_path.name)
                except Exception as backup_exc:
                    print('[AUTO BACKUP ERROR]',type(backup_exc).__name__,str(backup_exc)[:160])
            if cfg.get('auto_discovery',False) and now-float(cfg.get('last_discovery_attempt',0) or 0)>=int(cfg.get('auto_discovery_interval',21600) or 21600):
                cfg['last_discovery_attempt']=int(now); save_state()
                result=await PROXYHUNTER.discover_public_status_sources()
                cfg['last_discovery']=int(time.time())
                if result.get('added'): print('[SERVICEWATCH DISCOVERY]',result)
            if cfg.get('enabled',True) and cfg.get('sources') and now-float(cfg.get('last_scan_attempt',0) or 0)>=int(cfg.get('interval',300)):
                cfg['last_scan_attempt']=int(now); save_state()
                print('[SERVICEWATCH SCAN]',await PROXYHUNTER.scan())
            owner_cooldown=float(STATE.get('owner_api_pause_until',0) or 0)
            vcfg=V2RAYFINDER.cfg()
            if vcfg.get('auto_scan_enabled',False) and now>=owner_cooldown and now-float(vcfg.get('last_auto_scan',0) or 0)>=int(vcfg.get('scan_interval',3600)):
                vcfg['last_auto_scan']=int(now); save_state()
                print('[CONFIG AUTO SCAN]',await V2RAYFINDER.scan())
            pcfg=PROXYFINDER.cfg()
            if pcfg.get('auto_scan_enabled',False) and now>=owner_cooldown and now-float(pcfg.get('last_auto_scan',0) or 0)>=int(pcfg.get('scan_interval',3600)):
                pcfg['last_auto_scan']=int(now); save_state()
                print('[PROXY AUTO SCAN]',await PROXYFINDER.scan())
            publish_retry=60
            if cfg.get('publish_enabled') and now-float(cfg.get('last_publish_attempt',0) or 0)>=publish_retry:
                cfg['last_publish_attempt']=int(now); save_state()
                result=await PROXYHUNTER.publish_best()
                if result.get('sent') or result.get('failed'): print('[AUTO PROXY/CONFIG PUBLISH]',result)
            status_retry=60
            if cfg.get('status_publish_enabled') and now-float(cfg.get('status_last_attempt',0) or 0)>=status_retry:
                cfg['status_last_attempt']=int(now); save_state()
                result=await publish_status_report(force=False)
                if result.get('sent') or result.get('failed'): print('[AUTO STATUS PUBLISH]',result)
            save_state()
        except Exception as exc:
            print('[BACKGROUND ERROR]',type(exc).__name__,str(exc)[:200])
        await asyncio.sleep(20)

async def main():
    global bot, PROXYHUNTER, PROXYFINDER, V2RAYFINDER, BOT_USER_ID, BACKGROUND_TASK
    if not acquire_single_instance_lock():
        return
    load_state()
    apply_pending_bot_session_restore()
    bot=TelegramClient(str(BOT_SESSION_FILE),API_ID,API_HASH)
    await bot.start(bot_token=BOT_TOKEN)
    me=await bot.get_me(); BOT_USER_ID=int(me.id)
    PROXYHUNTER=ProxyHunter(DATA_DIR,STATE,bot,OWNER_ID)
    PROXYFINDER=ProxyFinder(STATE,bot=bot,owner_id=OWNER_ID,engine=PROXYHUNTER)
    V2RAYFINDER=V2RayFinder(STATE)
    await refresh_bot_chat_inventory(force=True)
    bot.add_event_handler(callback_handler,events.CallbackQuery())
    bot.add_event_handler(message_handler,events.NewMessage(incoming=True,func=lambda e:e.is_private))
    # The bot cannot enumerate dialogs. Inventory is learned from updates it actually receives.
    bot.add_event_handler(bot_chat_message_handler,events.NewMessage(incoming=True,func=lambda e: bool(e.is_group or e.is_channel)))
    bot.add_event_handler(bot_chat_action_handler,events.ChatAction())
    authorized=await load_owner_session()
    if authorized:
        attach_owner_source_live_handler(get_owner_user_client())
    if authorized and piu_config().get('enabled') and piu_config().get('chat_id'):
        piu_start_tasks()
    BACKGROUND_TASK=asyncio.create_task(background_loop(),name='tools-background')
    await notify_owner('✅ ربات ابزارها فعال شد.\nسشن مالک: '+('متصل' if authorized else 'متصل نیست؛ از دکمه اتصال امن در پنل استفاده کن.'),buttons=main_panel()[1])
    print('[STARTED] clean tools bot; owner_session=',authorized,'data_dir=',DATA_DIR)
    try:
        await bot.run_until_disconnected()
    finally:
        piu_stop_tasks()
        if BACKGROUND_TASK: BACKGROUND_TASK.cancel()
        await owner_login_cleanup(OWNER_ID)
        if owner_client: await owner_client.disconnect()

if __name__=='__main__':
    try: asyncio.run(main())
    except KeyboardInterrupt: print('Stopped.')
