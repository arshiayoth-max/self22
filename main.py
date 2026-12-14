# -*- coding: utf-8 -*-
"""Clean standalone Telegram automation bot: Piu Piu, Proxy Finder, Config Finder, ServiceWatch.
Only the four requested tools are included; unrelated game and commerce modules are excluded.
"""
import asyncio, base64, hashlib, html, ipaddress, json, os, random, re, secrets, socket, sqlite3, time, urllib.parse, uuid, uuid
from datetime import datetime
from pathlib import Path
from zoneinfo import ZoneInfo
from html.parser import HTMLParser
from telethon import TelegramClient, events, Button, functions
from telethon.sessions import StringSession
from telethon.errors import SessionPasswordNeededError, PhoneCodeInvalidError, PhoneCodeExpiredError, PasswordHashInvalidError, FloodWaitError
from cryptography.fernet import Fernet
import aiohttp

try:
    from PIL import Image, ImageDraw, ImageFont
except Exception:
    Image = ImageDraw = ImageFont = None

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
        search_client = get_owner_user_client()
        for query in telegram_queries:
            if search_client is None:
                break
            try:
                result = await asyncio.wait_for(
                    search_client(functions.contacts.SearchRequest(q=query, limit=50)), timeout=20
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
        cfg["published_keys"] = keys[-500:]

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
        recent = set(cfg.get("published_keys", []))
        fresh = [x for x in valid if self.fingerprint(x) not in recent]
        count = max(1, min(15, int(limit)))
        # Prefer unseen/recently-unpublished proxies, but fall back to the best
        # reachable entries instead of silently disabling publication forever.
        best = fresh[:count]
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



# -------------------- Runtime configuration --------------------
def env_required(name):
    value = os.getenv(name, '').strip()
    if not value:
        raise RuntimeError(f"متغیر محیطی {name} تنظیم نشده است")
    return value

API_ID = int(env_required('API_ID'))
API_HASH = env_required('API_HASH')
BOT_TOKEN = env_required('BOT_TOKEN')
OWNER_ID = int(env_required('OWNER_ID'))
SESSION_KEY = env_required('SESSION_KEY').strip().strip('"').strip("'")
try:
    FERNET = Fernet(SESSION_KEY.encode())
except Exception as exc:
    raise RuntimeError('SESSION_KEY معتبر نیست؛ کلید Fernet با طول ۴۴ کاراکتر لازم است.') from exc
DATA_DIR = Path(os.getenv('RAILWAY_VOLUME_MOUNT_PATH') or os.getenv('DATA_DIR') or './data').expanduser()
DATA_DIR.mkdir(parents=True, exist_ok=True)
STATE_FILE = DATA_DIR / 'bot_state.json'
OWNER_SESSION_FILE = DATA_DIR / 'owner_session.enc'
BOT_SESSION_FILE = DATA_DIR / 'service_bot'

DEFAULT_STATE = {
    'piu_piu': {'enabled': False, 'chat_id': None, 'chat_title': '', 'treasury_interval_minutes': 60,
                'last_dungeon': 0, 'last_treasury': 0, 'last_error': ''},
    'servicewatch': {'status_publish_enabled': False, 'status_publish_interval': 900, 'status_last_publish': 0, 'status_last_attempt': 0, 'status_last_fingerprint': '', 'last_scan_attempt': 0, 'last_discovery_attempt': 0, 'last_publish_attempt': 0}, 'proxy_finder': {}, 'v2ray_finder': {}
}
STATE = {}

def load_state():
    STATE.clear(); STATE.update(json.loads(json.dumps(DEFAULT_STATE)))
    try:
        if STATE_FILE.exists():
            loaded = json.loads(STATE_FILE.read_text(encoding='utf-8'))
            if isinstance(loaded, dict):
                for key, value in loaded.items():
                    if key in DEFAULT_STATE and isinstance(value, dict):
                        STATE.setdefault(key, {}).update(value)
    except Exception as exc:
        print('[STATE LOAD ERROR]', type(exc).__name__, str(exc)[:180])

def save_state():
    tmp = STATE_FILE.with_suffix('.tmp')
    tmp.write_text(json.dumps(STATE, ensure_ascii=False, indent=2), encoding='utf-8')
    tmp.replace(STATE_FILE)

# Compatibility name used by the extracted Piu Piu task functions.
save_bot_state = save_state

bot = None
owner_client = None
PROXYHUNTER = None
PROXYFINDER = None
V2RAYFINDER = None
BOT_USER_ID = None
PIU_DUNGEON_INTERVAL = 3 * 60 * 60
PIU_TASKS = {}
PIU_LOCKS = {'dungeon': asyncio.Lock(), 'treasury': asyncio.Lock()}
FLOWS = {}
LOGIN_PENDING = {}
BACKGROUND_TASK = None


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
    global owner_client
    if not OWNER_SESSION_FILE.exists():
        return False
    try:
        encrypted = OWNER_SESSION_FILE.read_bytes()
        session_string = FERNET.decrypt(encrypted).decode('utf-8')
        candidate = TelegramClient(StringSession(session_string), API_ID, API_HASH)
        await candidate.connect()
        if not await candidate.is_user_authorized():
            await candidate.disconnect(); return False
        owner_client = candidate
        print('[OWNER SESSION] authorized')
        return True
    except Exception as exc:
        print('[OWNER SESSION LOAD ERROR]', type(exc).__name__, str(exc)[:180])
        return False

async def save_owner_session():
    c = get_owner_user_client()
    if c is None:
        raise RuntimeError('سشن مالک متصل نیست')
    encrypted = FERNET.encrypt(c.session.save().encode('utf-8'))
    tmp = OWNER_SESSION_FILE.with_suffix('.tmp')
    tmp.write_bytes(encrypted); tmp.replace(OWNER_SESSION_FILE)

async def notify_owner(text, buttons=None):
    try:
        await bot.send_message(OWNER_ID, text, buttons=buttons, parse_mode='html', link_preview=False)
    except Exception as exc:
        print('[OWNER NOTIFY ERROR]', type(exc).__name__, str(exc)[:160])

async def show(event, text, buttons=None):
    try:
        await event.edit(text, buttons=buttons, parse_mode='html', link_preview=False)
    except Exception:
        await event.respond(text, buttons=buttons, parse_mode='html', link_preview=False)

async def _game_data_sender_is_bot(message):
    try:
        sender = await message.get_sender()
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
        [Button.inline("▶️ اجرای فوری دانجن", data=b"pp_dungeon_now"), Button.inline("▶️ اجرای فوری خزانه", data=b"pp_treasury_now")],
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
    cfg = PROXYHUNTER.cfg(); stats = PROXYHUNTER.stats()
    return (f"📡 <b>ServiceWatch</b>\n━━━━━━━━━━━━━━━━━━\nوضعیت: {'🟢 فعال' if cfg['enabled'] else '🔴 خاموش'}\n"
            f"منابع: {len(cfg['sources'])} | سالم: {stats['up']} | خطادار: {stats['down']}\n"
            f"فاصله بررسی: {cfg['interval']//60} دقیقه\nانتشار Proxy/Config: {'فعال' if cfg.get('publish_enabled') else 'خاموش'}\n"
            f"انتشار گزارش سلامت: {'فعال' if cfg.get('status_publish_enabled') else 'خاموش'} هر {int(cfg.get('status_publish_interval',900))//60} دقیقه\n"
            f"حالت مقصد: {cfg.get('publish_mode','owner')} | مقصدهای گروهی: {len(cfg.get('publish_targets',[]))}\n"
            f"آخرین بررسی: {datetime.fromtimestamp(cfg['last_scan']).strftime('%Y-%m-%d %H:%M:%S') if cfg.get('last_scan') else '—'}",
            [[Button.inline('🔎 بررسی همه', data=b'sw_scan'), Button.inline('📊 نتایج', data=b'sw_results')],
             [Button.inline('➕ افزودن منبع', data=b'sw_add'), Button.inline('🧭 کشف خودکار', data=b'sw_discover')],
             [Button.inline('🗂 مدیریت منابع', data=b'sw_sources')],
             [Button.inline('▶️/⏸ پایش ServiceWatch', data=b'sw_toggle')],
             [Button.inline('📣 انتشار Proxy/Config', data=b'sw_publish'), Button.inline('🚀 انتشار فوری Proxy/Config', data=b'sw_pub_now')],
             [Button.inline('🩺 گزارش سلامت', data=b'sw_status_publish')],
             [Button.inline('🧭 حالت انتشار', data=b'sw_pubmode'), Button.inline('🚀 انتشار فوری سلامت', data=b'sw_status_now')],
             [Button.inline('🎯 مقصدهای انتشار', data=b'sw_targets'), Button.inline('⏱ تنظیم فاصله', data=b'sw_interval')],
             [Button.inline('⏱ فاصله انتشار Proxy/Config', data=b'sw_pubinterval'), Button.inline('⏱ فاصله گزارش سلامت', data=b'sw_status_interval')],
             [Button.inline('⬅️ منوی اصلی', data=b'menu')]])

def proxy_finder_panel():
    cfg=PROXYFINDER.cfg()
    return (f"🌐 <b>Proxy Finder</b>\n━━━━━━━━━━━━━━━━━━\nپروکسی‌های ذخیره‌شده: {len(cfg['results'])}\nمنابع: {len(cfg['sources'])}\nآخرین اسکن: {datetime.fromtimestamp(cfg['last_scan']).strftime('%Y-%m-%d %H:%M') if cfg.get('last_scan') else '—'}\nخطا: {html.escape(str(cfg.get('last_error') or '—')[:180])}",
            [[Button.inline('🔎 جست‌وجو و تست', data=b'pf_scan')], [Button.inline('📋 نتایج', data=b'pf_results')], [Button.inline('⬅️ منوی اصلی', data=b'menu')]])

def config_finder_panel():
    cfg=V2RAYFINDER.cfg()
    return (f"🔧 <b>Config Finder</b>\n━━━━━━━━━━━━━━━━━━\nکانفیگ‌ها: {len(cfg['results'])}\nمنابع: {len(cfg['sources'])}\nآخرین اسکن: {datetime.fromtimestamp(cfg['last_scan']).strftime('%Y-%m-%d %H:%M') if cfg.get('last_scan') else '—'}\nخطا: {html.escape(str(cfg.get('last_error') or '—')[:180])}",
            [[Button.inline('🔎 جست‌وجو و تست', data=b'cf_scan')], [Button.inline('📋 نتایج', data=b'cf_results')], [Button.inline('⬅️ منوی اصلی', data=b'menu')]])

async def group_choices():
    c=get_owner_user_client()
    if c is None: return [], 'ابتدا سشن مالک را متصل کن.'
    try:
        dialogs=await c.get_dialogs(limit=300); out=[]
        for d in dialogs:
            ent=getattr(d,'entity',None)
            if getattr(d,'is_group',False) or getattr(ent,'megagroup',False):
                pid=int(getattr(d,'id',0) or 0)
                if pid: out.append((pid,str(getattr(d,'title',None) or getattr(ent,'title',None) or pid)[:45]))
        return out[:80],None
    except Exception as exc: return [],f'{type(exc).__name__}: {str(exc)[:120]}'

async def publish_status_report(force=False):
    cfg=PROXYHUNTER.cfg()
    rows=PROXYHUNTER.status_rows(100)
    if not rows:
        return {'sent':0,'reason':'no_status_data'}
    report,_=PROXYHUNTER.status_message(50)
    fingerprint=hashlib.sha256(json.dumps([(x.get('source_id'),x.get('last_status'),x.get('detail')) for x in rows],ensure_ascii=False,sort_keys=True).encode('utf-8')).hexdigest()
    if not force and fingerprint==cfg.get('status_last_fingerprint'):
        return {'sent':0,'reason':'unchanged'}
    mode=cfg.get('publish_mode','owner')
    destinations=[]
    if mode in ('owner','both'):
        destinations.append(OWNER_ID)
    if mode in ('targets','both'):
        for item in cfg.get('publish_targets',[]):
            try: destinations.append(int(item['peer_id']))
            except Exception: continue
    destinations=list(dict.fromkeys(destinations))
    sent=failed=0
    chunks=[]; current=''
    for line in report.splitlines():
        candidate=(current+'\n' if current else '')+line
        if len(candidate)>3800 and current:
            chunks.append(current); current=line
        else: current=candidate
    if current: chunks.append(current)
    for peer_id in destinations:
        try:
            for index,chunk in enumerate(chunks):
                prefix='' if index==0 else f'<i>ادامه گزارش ({index+1}/{len(chunks)})</i>\n'
                await bot.send_message(peer_id,prefix+chunk,parse_mode='html',link_preview=False)
            sent+=1
        except Exception as exc:
            failed+=1
            print('[SERVICEWATCH STATUS PUBLISH ERROR]',peer_id,type(exc).__name__,str(exc)[:160])
    if sent:
        cfg['status_last_publish']=int(time.time())
        cfg['status_last_fingerprint']=fingerprint
        save_state()
    return {'sent':sent,'failed':failed,'reason':None if sent else 'send_failed'}

async def callback_handler(event):
    user_id=int(event.sender_id)
    if user_id != OWNER_ID:
        await event.answer('این پنل فقط برای مالک است.', alert=True); return
    raw=(event.data or b'').decode('utf-8','ignore'); action,_,arg=raw.partition(':')
    try:
        if action=='menu':
            t,r=main_panel(); await show(event,t,r)
        elif action=='login_info':
            await event.answer('برای اتصال سشن، در پیوی ربات دستور /login را بفرست.', alert=True)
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
            vals=(1,5,10,15,30,60,120,180,360,720,1440)
            rows=[[Button.inline(f'{v} دقیقه',data=f'pp_interval:{v}'.encode()) for v in vals[i:i+3]] for i in range(0,len(vals),3)]
            rows.append([Button.inline('✍️ مقدار دلخواه',data=b'pp_interval_custom')]); rows.append([Button.inline('⬅️ بازگشت',data=b'pp_menu')])
            await show(event,'فاصله خزانه را انتخاب کن:',rows)
        elif action=='pp_interval':
            v=int(arg)
            if not 1<=v<=1440: raise ValueError('فاصله باید ۱ تا ۱۴۴۰ دقیقه باشد')
            piu_config()['treasury_interval_minutes']=v; save_state(); t,r=piu_panel(); await show(event,t,r)
        elif action=='pp_interval_custom':
            FLOWS[user_id]={'step':'piu_interval'}; await show(event,'عدد فاصله خزانه را بفرست (۱ تا ۱۴۴۰ دقیقه).\nلغو: /cancel',[[Button.inline('لغو',data=b'pp_menu')]])
        elif action=='pp_dungeon_now':
            await event.answer('در حال اجرای دانجن…'); ok=await piu_run_dungeon(); await event.respond('دانجن انجام شد.' if ok else 'سطح دانجن واجد شرایط نبود.')
        elif action=='pp_treasury_now':
            await event.answer('در حال اجرای خزانه…'); await piu_run_treasury(); await event.respond('خزانه انجام شد.')
        elif action=='pf_menu':
            t,r=proxy_finder_panel(); await show(event,t,r)
        elif action=='pf_scan':
            await event.answer('جست‌وجو و آزمایش پروکسی‌ها شروع شد؛ ممکن است چند دقیقه طول بکشد.')
            result=await PROXYFINDER.scan(); save_state()
            await show(event,f"اسکن تمام شد\nکشف‌شده: {result.get('found',0)}\nتست‌شده: {result.get('tested',0)}\nتلگرام: {result.get('telegram',0)} | وب: {result.get('web',0)}\nمنابع: {result.get('sources',0)}\nخطا: {html.escape(str(PROXYFINDER.cfg().get('last_error') or '—')[:180])}",[[Button.inline('📋 نتایج',data=b'pf_results')],[Button.inline('⬅️ بازگشت',data=b'pf_menu')]])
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
        elif action=='cf_scan':
            await event.answer('جست‌وجوی کانفیگ‌ها و بررسی TCP شروع شد.')
            result=await V2RAYFINDER.scan(); save_state()
            await show(event,f"اسکن تمام شد\nکشف‌شده: {result.get('found',0)}\nتست TCP موفق: {result.get('tested',0)}\nتلگرام: {result.get('telegram',0)} | وب: {result.get('web',0)}\nمنابع: {result.get('sources',0)}",[[Button.inline('📋 نتایج',data=b'cf_results')],[Button.inline('⬅️ بازگشت',data=b'cf_menu')]])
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
            cfg=PROXYHUNTER.cfg(); modes=('owner','targets','both'); current=cfg.get('publish_mode','owner'); cfg['publish_mode']=modes[(modes.index(current)+1)%len(modes)] if current in modes else 'owner'; save_state(); t,r=servicewatch_panel(); await show(event,'حالت انتشار تغییر کرد.\n\n'+t,r)
        elif action=='sw_targets':
            choices,error=await group_choices()
            if error: await event.answer(error,alert=True); return
            selected={int(x.get('peer_id')) for x in PROXYHUNTER.cfg().get('publish_targets',[]) if str(x.get('peer_id','')).lstrip('-').isdigit()}
            rows=[]
            for pid,title in choices[:60]:
                mark='✅' if pid in selected else '➕'
                rows.append([Button.inline(f'{mark} {title[:35]}',data=f'sw_target:{pid}'.encode())])
            rows.append([Button.inline('⬅️ بازگشت',data=b'sw_menu')])
            await show(event,'🎯 مقصدهای انتشار گزارش را انتخاب کن. با زدن هر گروه، وضعیت انتخاب آن عوض می‌شود.',rows)
        elif action=='sw_target':
            pid=int(arg); choices,error=await group_choices(); selected=next((x for x in choices if x[0]==pid),None)
            if not selected: await event.answer(error or 'گروه در دسترس نیست.',alert=True); return
            cfg=PROXYHUNTER.cfg(); targets=cfg.setdefault('publish_targets',[]); existing=next((x for x in targets if int(x.get('peer_id',0))==pid),None)
            if existing: targets.remove(existing); cfg.setdefault('managed_chats',{}).pop(str(pid),None)
            else:
                title=selected[1]; targets.append({'peer_id':pid,'title':title})
                cfg.setdefault('managed_chats',{})[str(pid)]={'peer_id':pid,'title':title,'username':'','kind':'group','enabled':True,'owner_id':OWNER_ID,'schedule_mode':'always','start_time':'00:00','end_time':'23:59','interval_seconds':int(cfg.get('publish_interval',600)),'interval_custom':False,'last_publish':0,'last_pinned_id':None,'activity_paused':False,'activity_limit_exempt':True}
            save_state(); choices,error=await group_choices(); selected_ids={int(x.get('peer_id')) for x in cfg.get('publish_targets',[])}; rows=[]
            for gpid,title in choices[:60]: rows.append([Button.inline(('✅ ' if gpid in selected_ids else '➕ ')+title[:35],data=f'sw_target:{gpid}'.encode())])
            rows.append([Button.inline('⬅️ بازگشت',data=b'sw_menu')]); await show(event,'مقصدها به‌روزرسانی شدند.\nبا انتخاب هر گروه، آن را اضافه یا حذف می‌کنی.',rows)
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
    uid=int(event.sender_id); text=(event.raw_text or '').strip()
    if uid != OWNER_ID: return
    if text in ('/start','/menu'):
        t,r=main_panel(); await event.respond(t,buttons=r); return
    if text=='/status':
        await event.respond(f"Bot: online\nOwner session: {'connected' if await owner_session_authorized() else 'not connected'}\nPiu Piu: {'enabled' if piu_config()['enabled'] else 'disabled'}")
        return
    if text=='/login':
        if await owner_session_authorized(): await event.respond('سشن مالک همین حالا متصل است. برای جایگزینی ابتدا /logoutsession را بزن.'); return
        FLOWS[uid]={'step':'login_phone'}; await event.respond('شماره تلفن اکانت مالک را با کد کشور بفرست. این شماره فقط برای ورود تلگرام استفاده می‌شود.\nلغو: /cancel'); return
    if text=='/logoutsession':
        global owner_client
        if owner_client:
            await owner_client.disconnect(); owner_client=None
        if OWNER_SESSION_FILE.exists(): OWNER_SESSION_FILE.unlink()
        piu_stop_tasks(); piu_config()['enabled']=False; save_state()
        await event.respond('سشن محلی حذف شد و Piu Piu خاموش شد.'); return
    if text=='/cancel':
        pending=LOGIN_PENDING.pop(uid,None)
        if pending:
            try: await pending['client'].disconnect()
            except Exception: pass
        FLOWS.pop(uid,None); await event.respond('عملیات لغو شد.'); return
    flow=FLOWS.get(uid,{})
    step=flow.get('step')
    if step=='login_phone':
        phone=text
        candidate=TelegramClient(StringSession(),API_ID,API_HASH)
        try:
            await candidate.connect(); sent=await candidate.send_code_request(phone)
            LOGIN_PENDING[uid]={'client':candidate,'phone':phone,'phone_code_hash':sent.phone_code_hash}
            FLOWS[uid]={'step':'login_code'}
            await event.respond('کد ورود تلگرام را وارد کن. کد را با هیچ‌کس به اشتراک نگذار.\nلغو: /cancel')
        except Exception as exc:
            await candidate.disconnect(); await event.respond(f'خطا در ارسال کد: {type(exc).__name__}: {str(exc)[:150]}')
        return
    if step=='login_code':
        pending=LOGIN_PENDING.get(uid)
        if not pending: FLOWS.pop(uid,None); await event.respond('درخواست ورود منقضی شده؛ دوباره /login را بزن.'); return
        try:
            await pending['client'].sign_in(phone=pending['phone'],code=text,phone_code_hash=pending['phone_code_hash'])
            await _finish_owner_login(uid,pending['client']); return
        except SessionPasswordNeededError:
            FLOWS[uid]={'step':'login_password'}; await event.respond('رمز دومرحله‌ای تلگرام را وارد کن.'); return
        except (PhoneCodeInvalidError,PhoneCodeExpiredError) as exc:
            await event.respond(f'کد معتبر نیست یا منقضی شده: {type(exc).__name__}. دوباره کد را بفرست یا /cancel.'); return
        except Exception as exc:
            await event.respond(f'ورود ناموفق: {type(exc).__name__}: {str(exc)[:150]}'); return
    if step=='login_password':
        pending=LOGIN_PENDING.get(uid)
        if not pending: FLOWS.pop(uid,None); await event.respond('درخواست ورود منقضی شده.'); return
        try:
            await pending['client'].sign_in(password=text)
            await _finish_owner_login(uid,pending['client']); return
        except PasswordHashInvalidError:
            await event.respond('رمز دومرحله‌ای نادرست است؛ دوباره وارد کن.'); return
        except Exception as exc:
            await event.respond(f'ورود ناموفق: {type(exc).__name__}: {str(exc)[:150]}'); return
    if step=='piu_interval':
        try: v=int(text)
        except ValueError: await event.respond('فقط عدد ۱ تا ۱۴۴۰ بفرست.'); return
        if not 1<=v<=1440: await event.respond('عدد باید بین ۱ تا ۱۴۴۰ باشد.'); return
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
    await event.respond('از /start برای باز کردن پنل استفاده کن. دستورها: /login /status /cancel')

async def _finish_owner_login(uid, candidate):
    global owner_client
    try:
        me=await candidate.get_me()
        if int(me.id)!=OWNER_ID:
            await candidate.disconnect(); LOGIN_PENDING.pop(uid,None); FLOWS.pop(uid,None)
            await bot.send_message(uid,'این اکانت متعلق به OWNER_ID تنظیم‌شده نیست؛ سشن ذخیره نشد.'); return
        if owner_client and owner_client is not candidate: await owner_client.disconnect()
        owner_client=candidate
        await save_owner_session()
        LOGIN_PENDING.pop(uid,None); FLOWS.pop(uid,None)
        await bot.send_message(uid,'✅ سشن مالک با موفقیت و به‌صورت رمزنگاری‌شده ذخیره شد.')
        if piu_config().get('enabled') and piu_config().get('chat_id'): piu_start_tasks()
    except Exception as exc:
        await bot.send_message(uid,f'ذخیره سشن ناموفق بود: {type(exc).__name__}: {str(exc)[:150]}')



# -------------------- Background workers --------------------
async def background_loop():
    while True:
        now=time.time()
        try:
            cfg=PROXYHUNTER.cfg()
            if cfg.get('auto_discovery',True) and now-float(cfg.get('last_discovery_attempt',0) or 0)>=6*3600:
                cfg['last_discovery_attempt']=int(now); save_state()
                result=await PROXYHUNTER.discover_public_status_sources()
                cfg['last_discovery']=int(time.time())
                if result.get('added'): print('[SERVICEWATCH DISCOVERY]',result)
            if cfg.get('enabled',True) and cfg.get('sources') and now-float(cfg.get('last_scan_attempt',0) or 0)>=int(cfg.get('interval',300)):
                cfg['last_scan_attempt']=int(now); save_state()
                print('[SERVICEWATCH SCAN]',await PROXYHUNTER.scan())
            vcfg=V2RAYFINDER.cfg()
            if vcfg.get('enabled') and now-float(vcfg.get('last_auto_scan',0) or 0)>=int(vcfg.get('scan_interval',3600)):
                vcfg['last_auto_scan']=int(now); save_state()
                print('[CONFIG AUTO SCAN]',await V2RAYFINDER.scan())
            pcfg=PROXYFINDER.cfg()
            if now-float(pcfg.get('last_auto_scan',0) or 0)>=int(pcfg.get('scan_interval',900)):
                pcfg['last_auto_scan']=int(now); save_state()
                print('[PROXY AUTO SCAN]',await PROXYFINDER.scan())
            publish_retry=max(300,int(cfg.get('publish_interval',600) or 600))
            if cfg.get('publish_enabled') and now-float(cfg.get('last_publish_attempt',0) or 0)>=publish_retry:
                cfg['last_publish_attempt']=int(now); save_state()
                result=await PROXYHUNTER.publish_best()
                if result.get('sent') or result.get('failed'): print('[AUTO PROXY/CONFIG PUBLISH]',result)
            status_retry=max(300,int(cfg.get('status_publish_interval',900) or 900))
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
    load_state()
    bot=TelegramClient(str(BOT_SESSION_FILE),API_ID,API_HASH)
    await bot.start(bot_token=BOT_TOKEN)
    me=await bot.get_me(); BOT_USER_ID=int(me.id)
    PROXYHUNTER=ProxyHunter(DATA_DIR,STATE,bot,OWNER_ID)
    PROXYFINDER=ProxyFinder(STATE,bot=bot,owner_id=OWNER_ID,engine=PROXYHUNTER)
    V2RAYFINDER=V2RayFinder(STATE)
    bot.add_event_handler(callback_handler,events.CallbackQuery())
    bot.add_event_handler(message_handler,events.NewMessage(incoming=True,func=lambda e:e.is_private))
    authorized=await load_owner_session()
    if authorized and piu_config().get('enabled') and piu_config().get('chat_id'):
        piu_start_tasks()
    BACKGROUND_TASK=asyncio.create_task(background_loop(),name='tools-background')
    await notify_owner('✅ ربات ابزارها فعال شد.\nسشن مالک: '+('متصل' if authorized else 'متصل نیست؛ /login را بفرست.'),buttons=main_panel()[1])
    print('[STARTED] clean tools bot; owner_session=',authorized,'data_dir=',DATA_DIR)
    try:
        await bot.run_until_disconnected()
    finally:
        piu_stop_tasks()
        if BACKGROUND_TASK: BACKGROUND_TASK.cancel()
        if owner_client: await owner_client.disconnect()

if __name__=='__main__':
    try: asyncio.run(main())
    except KeyboardInterrupt: print('Stopped.')
