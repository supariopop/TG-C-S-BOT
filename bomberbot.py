iimport asyncio, json, os, time, logging, random, string, threading, sqlite3, gzip, re
from datetime import datetime, timedelta, timezone
import aiohttp
from keep_alive import keep_alive
from aiogram import Bot, Dispatcher, F, Router
from aiogram.types import (Message, CallbackQuery, InlineKeyboardMarkup, InlineKeyboardButton,
    ReplyKeyboardMarkup, KeyboardButton, FSInputFile)
from aiogram.filters import Command, CommandStart
from aiogram.fsm.context import FSMContext
from aiogram.fsm.state import State, StatesGroup
from aiogram.fsm.storage.memory import MemoryStorage
from aiogram.exceptions import TelegramBadRequest

logging.basicConfig(level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s — %(message)s", datefmt="%H:%M:%S")
log = logging.getLogger("BlastBot")

# ============ ENV ============
BOT_TOKEN = os.getenv("BOT_TOKEN")
if not BOT_TOKEN: raise ValueError("BOT_TOKEN env variable REQUIRED!")
LOG_CHANNEL_ID = int(os.getenv("LOG_CHANNEL_ID", "0"))
MAIN_OWNER = int(os.getenv("MAIN_OWNER", "0"))
if not MAIN_OWNER: raise ValueError("MAIN_OWNER env variable REQUIRED!")
SUPER_ADMINS = [int(x) for x in os.getenv("SUPER_ADMINS", "").split(",") if x.strip()]
SUPER_ADMIN_NAME = "CLOWN"
SUPER_ADMIN_LINK = "https://t.me/CLOWN_XD_OP"
IST = timezone(timedelta(hours=5, minutes=30))

# ============ EMOJIS ============
EMOJI_FIRE="5289722755871162900"; EMOJI_STAR="5372849966689566579"; EMOJI_ROCKET="5359664288241829619"
EMOJI_CROWN="6237927637906364256"; EMOJI_SHIELD="6235476345451716705"; EMOJI_MONEY="6244678063775289843"
EMOJI_PHONE="6239930832128056797"; EMOJI_CHECK="4958689671950369798"; EMOJI_CROSS="4958900559139570572"
EMOJI_WARNING="4958526153955476488"; EMOJI_LOCK="4956719506027185156"; EMOJI_GIFT="5084613633418199991"
EMOJI_BELL="5098265504796115765"; EMOJI_GEAR="5116414868357907335"; EMOJI_VIDEO="5372849966689566579"
FIRE_EFFECT_ID = "5104841245755180586"

SPEED_FAST=0.05; SPEED_MEDIUM=0.2; SPEED_SLOW=0.5; SPEED_DEFAULT=SPEED_MEDIUM
_DATA_FILE="blast_data.json"; _DATA_FILE_GZ="blast_data.json.gz"; _FB_DB_FILE="firebases.db"
_VERSION="v6.0"; _PROGRESS_UPDATE_INTERVAL=3.0; _PROMOTE_MAX=10000

_FB_LOCK = threading.Lock()
_HTTP_SESSION = None
_HTTP_HEADERS = {"Accept-Encoding":"gzip, deflate, br","User-Agent":"BlastBot/6.0","Connection":"keep-alive"}

async def get_http():
    global _HTTP_SESSION
    if _HTTP_SESSION is None or _HTTP_SESSION.closed:
        _HTTP_SESSION = aiohttp.ClientSession(
            connector=aiohttp.TCPConnector(limit=25, limit_per_host=8, ttl_dns_cache=600),
            headers=_HTTP_HEADERS, timeout=aiohttp.ClientTimeout(total=15, connect=8))
    return _HTTP_SESSION

async def close_http():
    global _HTTP_SESSION
    if _HTTP_SESSION and not _HTTP_SESSION.closed: await _HTTP_SESSION.close()

SMALL_CAPS_MAP = str.maketrans(
    "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789",
    "ᴀʙᴄᴅᴇғɢʜɪᴊᴋʟᴍɴᴏᴘǫʀsᴛᴜᴠᴡxʏᴢᴀʙᴄᴅᴇғɢʜɪᴊᴋʟᴍɴᴏᴘǫʀsᴛᴜᴠᴡxʏᴢ0123456789")

def sc(t): return t.translate(SMALL_CAPS_MAP)
def em(eid, fb="⭐"): return f'<tg-emoji emoji-id="{eid}">{fb}</tg-emoji>' if eid else fb

def btn(text, cb, eid=None, fe=""):
    label = f"{fe} {sc(text)}".strip() if (fe and not eid) else sc(text)
    return InlineKeyboardButton(text=label, callback_data=cb, icon_custom_emoji_id=eid) if eid \
        else InlineKeyboardButton(text=label, callback_data=cb)

def btn_url(text, url, eid=None, fe=""):
    label = f"{fe} {sc(text)}".strip() if (fe and not eid) else sc(text)
    return InlineKeyboardButton(text=label, url=url, icon_custom_emoji_id=eid) if eid \
        else InlineKeyboardButton(text=label, url=url)

def kb(*rows):
    return InlineKeyboardMarkup(inline_keyboard=[
        [InlineKeyboardButton(text=t, callback_data=c) for t, c in row] for row in rows])

def fmt_time(ts): return datetime.fromtimestamp(ts).strftime("%d/%m/%Y %H:%M")
def fmt_ist(dt): return dt.strftime("%d/%m/%Y %I:%M %p IST")
def fmt_dur(s):
    if s < 60: return f"{s}s"
    if s < 3600: return f"{s//60}m {s%60}s"
    return f"{s//3600}h {(s%3600)//60}m"
def mask_num(n): return n if len(n) <= 4 else n[:2] + "******" + n[-4:]

# ============ SQLITE ============
def _fb_conn():
    conn = sqlite3.connect(_FB_DB_FILE, check_same_thread=False)
    conn.execute("""CREATE TABLE IF NOT EXISTS firebases (id TEXT PRIMARY KEY, url TEXT NOT NULL,
        label TEXT DEFAULT '', secret TEXT DEFAULT '', created_at INTEGER DEFAULT 0)""")
    conn.execute("CREATE INDEX IF NOT EXISTS idx_fb ON firebases(created_at)")
    return conn

def load_firebases():
    with _FB_LOCK:
        conn = _fb_conn()
        try: rows = conn.execute("SELECT id,url,COALESCE(label,''),COALESCE(secret,'') FROM firebases ORDER BY created_at").fetchall()
        finally: conn.close()
    return [{"id":r[0],"url":r[1],"label":r[2],"secret":r[3]} for r in rows]

def upsert_fb(fb):
    with _FB_LOCK:
        conn = _fb_conn()
        try:
            conn.execute("INSERT INTO firebases (id,url,label,secret,created_at) VALUES (?,?,?,?,?) "
                "ON CONFLICT(id) DO UPDATE SET url=excluded.url,label=excluded.label,secret=excluded.secret",
                (fb["id"],fb["url"],fb.get("label",""),fb.get("secret",""),int(time.time())))
            conn.commit()
        finally: conn.close()

def bulk_import_fb(fbs):
    with _FB_LOCK:
        conn = _fb_conn()
        try:
            n = 0
            for fb in fbs:
                conn.execute("INSERT OR IGNORE INTO firebases (id,url,label,secret,created_at) VALUES (?,?,?,?,?)",
                    (fb["id"],fb["url"],fb.get("label",""),fb.get("secret",""),int(time.time())))
                n += 1
            conn.commit(); return n
        finally: conn.close()

def del_fb(fid):
    with _FB_LOCK:
        conn = _fb_conn()
        try:
            cur = conn.execute("DELETE FROM firebases WHERE id=?", (fid,))
            conn.commit(); return cur.rowcount > 0
        finally: conn.close()

# ============ DATA ============
def _default_data():
    return {"owners":[MAIN_OWNER],"admins":[],"banned":[],"free_mode":False,"approved":[],
        "users":{},"stats":{"total_sent":0,"total_failed":0,"api_usage":{}},
        "premium":{"ref_credits":3},"force_join":{"enabled":False,"channels":[]},
        "pricing":{"plans":[]},"redeem_codes":{},"settings":{"ref_credits":3,"max_owners":6},
        "sms_history":{},"activity_log":[],"protected_numbers":{},"videos":[],
        "promote":{"demo_number":"","message":"","example_prefix":"","amount":0,"speed":SPEED_MEDIUM},
        "promote_schedules":{}}

def load():
    path = _DATA_FILE_GZ if os.path.exists(_DATA_FILE_GZ) else _DATA_FILE
    if os.path.exists(path):
        try:
            if path.endswith(".gz"):
                with gzip.open(path, "rb") as f: data = json.loads(f.read().decode("utf-8"))
            else:
                with open(path, "r", encoding="utf-8") as f: data = json.load(f)
            old = data.pop("firebases", [])
            if old: bulk_import_fb(old)
            default = _default_data()
            for k, v in default.items():
                if k not in data: data[k] = v
            if MAIN_OWNER not in data.get("owners", []): data["owners"].insert(0, MAIN_OWNER)
            for uid_str, u in data.get("users", {}).items():
                u.setdefault("credits", 0); u.setdefault("sms_history", [])
            data["firebases"] = load_firebases()
            return data
        except Exception as e: log.error(f"Load: {e}")
    d = _default_data(); d["firebases"] = []; save(d); return d

def save(d):
    payload = {k:v for k,v in d.items() if k != "firebases"}
    with gzip.open(_DATA_FILE_GZ, "wb", compresslevel=6) as f:
        f.write(json.dumps(payload, separators=(",", ":"), ensure_ascii=False).encode("utf-8"))
    if os.path.exists(_DATA_FILE):
        try: os.remove(_DATA_FILE)
        except: pass

def reg_user(uid, name, d):
    k = str(uid)
    if k not in d["users"]:
        d["users"][k] = {"name":name,"uses":0,"credits":0,"joined_at":int(time.time()),
                         "refer_code":None,"referred_by":None,"sms_history":[]}
        return True
    return False

def log_act(d, action, uid, det=""):
    d.setdefault("activity_log", []).append({"timestamp":int(time.time()),"uid":uid,"action":action,"details":det})
    if len(d["activity_log"]) > 1000: d["activity_log"] = d["activity_log"][-1000:]

def is_main_owner(uid): return uid == MAIN_OWNER
def is_owner(uid, d): return uid in d.get("owners", [MAIN_OWNER]) or uid in SUPER_ADMINS
def is_admin(uid, d): return is_owner(uid, d) or uid in d.get("admins", [])
def is_banned(uid, d): return uid in d.get("banned", [])

def can_use(uid, d):
    if is_banned(uid, d): return False
    if is_admin(uid, d) or d.get("free_mode") or uid in d.get("approved", []): return True
    return False

def role_tag(uid, d):
    if is_main_owner(uid): return f"{em(EMOJI_CROWN, '👑')} ᴍᴀɪɴ ᴏᴡɴᴇʀ"
    if is_owner(uid, d): return f"{em(EMOJI_CROWN, '🔱')} ᴏᴡɴᴇʀ"
    if uid in d.get("admins", []): return f"{em(EMOJI_SHIELD, '🛡')} ᴀᴅᴍɪɴ"
    if uid in d.get("approved", []): return f"{em(EMOJI_CHECK, '✅')} ᴀᴘᴘʀᴏᴠᴇᴅ"
    if d.get("free_mode"): return f"{em(EMOJI_GIFT, '🆓')} ғʀᴇᴇ"
    return f"{em(EMOJI_CROSS, '❌')} ɴᴏ ᴀᴄᴄᴇss"

def get_credits(uid, d): return d.get("users", {}).get(str(uid), {}).get("credits", 0)
def add_credits(uid, amt, d):
    k = str(uid)
    if k not in d.get("users", {}): d["users"][k] = {"credits":0}
    d["users"][k]["credits"] = d["users"][k].get("credits", 0) + amt
def deduct_credits(uid, amt, d):
    k = str(uid)
    if k in d.get("users", {}) and d["users"][k].get("credits", 0) >= amt:
        d["users"][k]["credits"] -= amt; return True
    return False

def gen_ref_code(uid, d):
    k = str(uid)
    if k in d.get("users", {}) and d["users"][k].get("refer_code"): return d["users"][k]["refer_code"]
    while True:
        code = "REF" + "".join(random.choices(string.ascii_uppercase + string.digits, k=8))
        if not any(u.get("refer_code") == code for u in d.get("users", {}).values()): break
    if k in d.get("users", {}): d["users"][k]["refer_code"] = code
    return code

def process_ref(new_uid, code, d):
    ref_uid = None
    for uid_str, ud in d.get("users", {}).items():
        if ud.get("refer_code") == code: ref_uid = int(uid_str); break
    if not ref_uid: return False, "❌ Invalid code!", None
    if ref_uid == new_uid: return False, "❌ Apna code nahi!", None
    if d["users"].get(str(new_uid), {}).get("referred_by"): return False, "❌ Already referred!", None
    rc = d.get("settings", {}).get("ref_credits", 3)
    add_credits(new_uid, rc, d); add_credits(ref_uid, rc, d)
    d["users"][str(new_uid)]["referred_by"] = ref_uid; save(d)
    return True, f"🎉 +{rc} credits!", ref_uid

# ============ SESSIONS ============
class UserSession:
    __slots__ = ['uid','cancelled','sent','failed','task','start_time','lock','number']
    def __init__(self, uid):
        self.uid=uid; self.cancelled=False; self.sent=0; self.failed=0
        self.task=None; self.start_time=time.time(); self.lock=asyncio.Lock(); self.number=None

USER_SESSIONS = {}; SESSIONS_LOCK = asyncio.Lock()
CACHED_DEVICES = []; LAST_SCAN_TIME = 0
SCAN_STATUS = f"{em(EMOJI_CHECK, '🟢')} ᴍᴀɴᴜᴀʟ ʀᴇғʀᴇsʜ"
FB_DEVICE_COUNTS = {}; FB_TOTAL_DEVICES = {}; PROTECTED_NUMBERS = {}
_FB_ETAGS = {}; _FB_DEVICE_CACHE = {}; PROMOTE_SCHEDULE_TASKS = {}

class S(StatesGroup):
    send_number=State(); send_message=State(); send_speed=State(); send_count=State()
    owner_send_number=State(); owner_send_message=State(); owner_send_speed=State(); owner_send_count=State()
    admin_send_number=State(); admin_send_message=State(); admin_send_speed=State(); admin_send_count=State()
    redeem_code=State(); add_firebase=State(); add_firebase_file=State()
    add_owner=State(); add_admin=State(); ban_user=State(); broadcast=State()
    fj_add_channel=State(); fj_add_link=State()
    add_plan_name=State(); add_plan_price=State(); add_plan_credits=State(); add_plan_link=State()
    add_credits_uid=State(); add_credits_amount=State()
    deduct_credits_uid=State(); deduct_credits_amount=State()
    gen_redeem_credits=State(); gen_redeem_uses=State()
    protect_number=State(); track_number=State()
    transfer_credits_uid=State(); transfer_credits_amount=State()
    add_all_credits_amount=State(); deduct_all_credits_amount=State()
    add_video=State()
    promote_demo=State(); promote_msg=State(); promote_prefix=State(); promote_amount=State()
    promote_schedule_time=State()

# ============ FIREBASE HTTP ============
def _auth(url, sec):
    if not sec: return url
    sep = "&" if "?" in url else "?"
    return f"{url}{sep}auth={sec}"

async def fb_get(base, path, sec=""):
    url = _auth(base.rstrip("/") + path, sec)
    try:
        s = await get_http()
        async with s.get(url) as r:
            if r.status == 200:
                txt = (await r.text()).strip()
                if txt and txt != "null": return json.loads(txt)
    except Exception as e: log.warning(f"fb_get: {e}")
    return {}

async def fb_put(base, path, payload, sec=""):
    url = _auth(base.rstrip("/") + path, sec)
    s = await get_http()
    for attempt in range(3):
        try:
            async with s.put(url, json=payload) as r:
                if 200 <= r.status < 300: return True
        except Exception as e: log.warning(f"fb_put {attempt+1}: {e}")
        await asyncio.sleep(0.4 * (attempt + 1))
    return False

def dev_online(data):
    return any([data.get("isOnline"), data.get("online"), data.get("connected"),
                data.get("status") in ("online","active",True,1)])

async def fetch_fb_devices(fb):
    sec = fb.get("secret", "")
    url = _auth(fb["url"].rstrip("/") + "/clients.json", sec)
    s = await get_http()
    headers = {}
    old_etag = _FB_ETAGS.get(fb["id"])
    if old_etag: headers["If-None-Match"] = old_etag
    try:
        async with s.get(url, headers=headers) as r:
            if r.status == 304: return _FB_DEVICE_CACHE.get(fb["id"], [])
            if r.status != 200: return _FB_DEVICE_CACHE.get(fb["id"], [])
            new_etag = r.headers.get("ETag")
            if new_etag: _FB_ETAGS[fb["id"]] = new_etag
            data = await r.json(content_type=None)
            if not isinstance(data, dict): return []
            FB_TOTAL_DEVICES[fb["id"]] = len(data)
            out = []
            for dev_id, dev_data in data.items():
                if not isinstance(dev_data, dict) or not dev_online(dev_data): continue
                name = dev_data.get("deviceName") or dev_data.get("name") or dev_id[:16]
                sims = dev_data.get("sims", [])
                out.append({"fb_id":fb["id"],"fb_url":fb["url"],"fb_secret":sec,
                            "fb_label":fb.get("label",fb["url"][:30]),
                            "dev_id":dev_id,"dev_name":name,"sims":sims})
            _FB_DEVICE_CACHE[fb["id"]] = out
            return out
    except Exception as e:
        log.warning(f"fetch_fb: {e}")
        return _FB_DEVICE_CACHE.get(fb["id"], [])

async def get_devices(d, force=False):
    global CACHED_DEVICES, LAST_SCAN_TIME
    if not force: return CACHED_DEVICES
    fbs = d.get("firebases", [])
    if not fbs: CACHED_DEVICES = []; return []
    log.info(f"[SCAN] {len(fbs)} firebases")
    sem = asyncio.Semaphore(6)
    async def one(fb):
        async with sem: return await fetch_fb_devices(fb)
    results = []
    per_fb = await asyncio.gather(*(one(fb) for fb in fbs), return_exceptions=True)
    for devs in per_fb:
        if isinstance(devs, list): results.extend(devs)
    CACHED_DEVICES = results; LAST_SCAN_TIME = time.time()
    for fb in fbs:
        FB_DEVICE_COUNTS[fb["id"]] = {"label":fb.get("label",fb["url"][:30]),
            "online":sum(1 for dv in results if dv["fb_id"] == fb["id"]),
            "last_update":int(time.time())}
    current_ids = {fb["id"] for fb in fbs}
    for dead in [k for k in _FB_ETAGS if k not in current_ids]:
        _FB_ETAGS.pop(dead, None); _FB_DEVICE_CACHE.pop(dead, None); FB_TOTAL_DEVICES.pop(dead, None)
    log.info(f"[SCAN] {len(results)} online")
    return results

def get_cached_devices(): return CACHED_DEVICES

async def send_sms_dev(fb_url, dev_id, sim, to, msg, sec=""):
    for attempt in range(2):
        try:
            ok = await fb_put(fb_url, f"/clients/{dev_id}/webhookEvent/sendSms.json",
                {"from":sim,"to":to.strip(),"message":msg.strip(),
                 "isSended":False,"timestamp":int(time.time())}, sec)
            if ok: return True
        except Exception as e: log.warning(f"send_sms {attempt+1}: {e}")
        await asyncio.sleep(0.3)
    return False

async def send_via_random(target, message, devices, attempts=3):
    if not devices: return False, None
    tried = set()
    for _ in range(min(attempts, len(devices))):
        avail = [d for d in devices if d["dev_id"] not in tried]
        if not avail: break
        dev = random.choice(avail); tried.add(dev["dev_id"])
        sims = [s.get("simSlotIndex", 0) for s in dev.get("sims", [])] or [0]
        random.shuffle(sims)
        for sim in sims:
            ok = await send_sms_dev(dev["fb_url"], dev["dev_id"], sim, target, message, dev.get("fb_secret", ""))
            if ok: return True, dev
    return False, None

async def send_fire_effect(bot, chat_id):
    try:
        s = await get_http()
        url = f"https://api.telegram.org/bot{BOT_TOKEN}/sendMessage"
        async with s.post(url, json={"chat_id":chat_id,"text":"🔥","message_effect_id":FIRE_EFFECT_ID}) as resp:
            res = await resp.json()
            if res.get("ok"):
                mid = res["result"]["message_id"]
                await asyncio.sleep(2)
                await s.post(f"https://api.telegram.org/bot{BOT_TOKEN}/deleteMessage",
                             json={"chat_id":chat_id,"message_id":mid})
    except Exception as e: log.warning(f"Fire: {e}")

async def send_chan_log(bot, text):
    if not LOG_CHANNEL_ID: return
    try: await bot.send_message(LOG_CHANNEL_ID, text, parse_mode="HTML")
    except Exception as e: log.error(f"ChanLog: {e}")

async def send_rand_video(bot, chat_id, caption=""):
    d = load(); videos = d.get("videos", [])
    if videos:
        try: await bot.send_video(chat_id, video=random.choice(videos), caption=caption, parse_mode="HTML")
        except Exception as e: log.error(f"Video: {e}")

async def check_mem(bot, uid, ch_id):
    try:
        m = await bot.get_chat_member(int(str(ch_id).strip()), uid)
        return m.status in ("member","administrator","creator")
    except: return False

async def user_joined(bot, uid, d):
    if is_owner(uid, d): return True, []
    fj = d.get("force_join", {})
    if not fj.get("enabled"): return True, []
    missing = [ch for ch in fj.get("channels", []) if ch.get("required",True) and not await check_mem(bot, uid, ch["id"])]
    return len(missing) == 0, missing

def fj_text(missing):
    lines = [f"{em(EMOJI_CROSS, '⛔')} <b>{sc('join channels first')}</b>\n"]
    for ch in missing: lines.append(f"• <a href='{ch['link']}'>{ch.get('title','Channel')}</a>")
    lines.append(f"\n<i>{sc('after join, tap refresh.')}</i>")
    return "\n".join(lines)

def fj_kb(missing):
    rows = [[btn_url(f"ᴊᴏɪɴ {ch.get('title','Ch')}", ch["link"], EMOJI_BELL, "🔔")] for ch in missing]
    rows.append([btn("ʀᴇғʀᴇsʜ", "fj:check", EMOJI_GEAR, "🔄")])
    return InlineKeyboardMarkup(inline_keyboard=rows)

# ============ UI HELPERS ============
def pbar(cur, total, w=20):
    if total <= 0: return "░" * w
    filled = min(w, int(w * cur / total))
    return "█" * filled + "░" * (w - filled)

def ptext(sent, failed, total, credits=None, sp="⚡ MEDIUM"):
    bar = pbar(sent + failed, total)
    pct = int(((sent + failed) / total) * 100) if total > 0 else 0
    lines = [f"{em(EMOJI_WARNING, '⏳')} <b>{sc('sending sms...')}</b>\n",
        f"{bar} <b>{pct}%</b>\n",
        f"{em(EMOJI_CHECK, '✅')} sᴇɴᴛ: <b>{sent}</b>",
        f"{em(EMOJI_CROSS, '❌')} ғᴀɪʟᴇᴅ: <b>{failed}</b>",
        f"{em(EMOJI_STAR, '📊')} ᴘʀᴏɢʀᴇss: <b>{sent+failed}</b> / <b>{total}</b>",
        f"{em(EMOJI_ROCKET, '⚡')} sᴘᴇᴇᴅ: <b>{sp}</b>\n"]
    if credits is not None: lines.append(f"{em(EMOJI_MONEY, '💳')} ᴄʀᴇᴅɪᴛs: <b>{credits}</b>")
    lines.append(f"\n<i>{em(EMOJI_WARNING, '🛑')} stop button dabayen to rok do.</i>")
    return "\n".join(lines)

def stop_kb(): return InlineKeyboardMarkup(inline_keyboard=[
    [btn("sᴛᴏᴘ sᴇɴᴅɪɴɢ", "user:stop_send", EMOJI_CROSS, "🛑")]])

def speed_kb(prefix): return InlineKeyboardMarkup(inline_keyboard=[
    [btn("ғᴀsᴛ", f"{prefix}:speed:fast", EMOJI_ROCKET, "🚀"),
     btn("ᴍᴇᴅɪᴜᴍ", f"{prefix}:speed:medium", EMOJI_STAR, "⚡"),
     btn("sʟᴏᴡ", f"{prefix}:speed:slow", EMOJI_PHONE, "🐢")],
    [btn("ᴄᴀɴᴄᴇʟ", f"{prefix}:home", EMOJI_CROSS, "❌")]])

def fb_summary(max_lines=5):
    if not FB_DEVICE_COUNTS: return f"  {em(EMOJI_WARNING, '😴')} ɴᴏ ᴅᴀᴛᴀ"
    srt = sorted(FB_DEVICE_COUNTS.items(), key=lambda x:(x[1].get("online",0), x[1].get("last_update",0)), reverse=True)
    lines = []
    for _, fd in srt[:max_lines]:
        age = int(time.time() - fd.get("last_update", 0))
        st = em(EMOJI_CHECK,"🟢") if age < 60 else em(EMOJI_WARNING,"🟡") if age < 300 else em(EMOJI_CROSS,"🔴")
        lines.append(f"  {st} {fd['label'][:20]}: {fd['online']} ᴏɴ")
    extra = len(srt) - max_lines
    if extra > 0: lines.append(f"  <i>... +{extra} ᴍᴏʀᴇ</i>")
    return "\n".join(lines)

def device_banner():
    """ONLINE and OFFLINE only — no Total."""
    online = len(CACHED_DEVICES)
    total = sum(FB_TOTAL_DEVICES.values())
    offline = max(0, total - online)
    if total == 0 and online == 0:
        return (f"┏━━ 📱 ᴅᴇᴠɪᴄᴇ sᴛᴀᴛᴜs ━━┓\n"
                f"┃ {em(EMOJI_WARNING,'😴')} <i>no data — refresh</i>\n"
                f"┗━━━━━━━━━━━━━━━━━━━┛")
    online_pct = int((online / total) * 100) if total > 0 else 0
    bar = pbar(online, total, 15)
    return (f"┏━━ 📱 ᴅᴇᴠɪᴄᴇ sᴛᴀᴛᴜs ━━┓\n"
            f"┃ {em(EMOJI_CHECK,'🟢')} ᴏɴʟɪɴᴇ  : <b>{online}</b>\n"
            f"┃ {em(EMOJI_CROSS,'🔴')} ᴏғғʟɪɴᴇ : <b>{offline}</b>\n"
            f"┃ {bar} <b>{online_pct}%</b>\n"
            f"┗━━━━━━━━━━━━━━━━━━━┛")

def owner_text(d):
    active = len([s for s in USER_SESSIONS.values() if s.task and not s.task.done()])
    mode = f"{em(EMOJI_CHECK,'🟢')} ғʀᴇᴇ" if d.get("free_mode") else f"{em(EMOJI_CROSS,'🔴')} ᴀᴘᴘʀᴏᴠᴀʟ"
    fj = d.get("force_join", {})
    fj_st = f"{em(EMOJI_CHECK,'🟢')} ᴏɴ" if fj.get("enabled") else f"{em(EMOJI_CROSS,'🔴')} ᴏғғ"
    return (f"{em(EMOJI_CROWN,'👑')} <b>{sc('owner panel')}</b> — {_VERSION}\n"
        f"👤 Owner: {SUPER_ADMIN_NAME}\n"
        f"━━━━━━━━━━━━━━━━━━\n"
        f"{device_banner()}\n"
        f"━━━━━━━━━━━━━━━━━━\n"
        f"🔥 FBs: <b>{len(d.get('firebases',[]))}</b>\n"
        f"👑 Owners: <b>{len(d.get('owners',[]))}</b>/6\n"
        f"🛡 Admins: <b>{len(d.get('admins',[]))}</b>\n"
        f"👥 Users: <b>{len(d.get('users',{}))}</b>\n"
        f"📹 Videos: <b>{len(d.get('videos',[]))}</b>\n"
        f"📤 Sent: <b>{d['stats'].get('total_sent',0)}</b>\n"
        f"❌ Failed: <b>{d['stats'].get('total_failed',0)}</b>\n"
        f"🚀 Active: <b>{active}</b>\n"
        f"🔓 Mode: {mode}\n"
        f"📢 FJ: {fj_st}\n"
        f"💳 Plans: <b>{len(d.get('pricing',{}).get('plans',[]))}</b>\n"
        f"🔒 Protected: <b>{len(PROTECTED_NUMBERS)}</b>\n"
        f"🔄 Scan: {SCAN_STATUS}\n"
        f"━━━━━━━━━━━━━━━━━━")

def admin_text(d):
    active = len([s for s in USER_SESSIONS.values() if s.task and not s.task.done()])
    mode = f"{em(EMOJI_CHECK,'🟢')} ғʀᴇᴇ" if d.get("free_mode") else f"{em(EMOJI_CROSS,'🔴')} ᴀᴘᴘʀᴏᴠᴀʟ"
    return (f"{em(EMOJI_SHIELD,'🛡')} <b>{sc('admin panel')}</b> — {_VERSION}\n"
        f"━━━━━━━━━━━━━━━━━━\n"
        f"{device_banner()}\n"
        f"━━━━━━━━━━━━━━━━━━\n"
        f"👥 Users: <b>{len(d.get('users',{}))}</b>\n"
        f"📹 Videos: <b>{len(d.get('videos',[]))}</b>\n"
        f"🚫 Banned: <b>{len(d.get('banned',[]))}</b>\n"
        f"📤 Sent: <b>{d['stats'].get('total_sent',0)}</b>\n"
        f"❌ Failed: <b>{d['stats'].get('total_failed',0)}</b>\n"
        f"🚀 Active: <b>{active}</b>\n"
        f"🔥 FBs: <b>{len(d.get('firebases',[]))}</b>\n"
        f"🔓 Mode: {mode}\n"
        f"🔄 Scan: {SCAN_STATUS}\n"
        f"━━━━━━━━━━━━━━━━━━")

def user_text(uid, d):
    ud = d["users"].get(str(uid), {})
    return (f"{em(EMOJI_PHONE,'📱')} <b>SMS BLAST {_VERSION}</b>\nOwner: {SUPER_ADMIN_NAME}\n\n"
        f"👤 Role: {role_tag(uid,d)}\n"
        f"💰 Credits: <b>{ud.get('credits',0)}</b>\n"
        f"🔢 Uses: <b>{ud.get('uses',0)}</b>\n"
        f"🔥 APIs: <b>{len(d.get('firebases',[]))}</b>\n"
        f"🔄 Scan: {SCAN_STATUS}\n\nTap <b>Send SMS</b> 🚀")

def owner_kb(d):
    mode_btn = ("🔴 disable free mode","owner:free:off") if d.get("free_mode") else ("🟢 enable free mode","owner:free:on")
    return InlineKeyboardMarkup(inline_keyboard=[
        [btn("sᴇɴᴅ sᴍs","owner:send",EMOJI_ROCKET,"📤"),
         btn("ᴍᴀɴᴀɢᴇ ғɪʀᴇʙᴀsᴇ","owner:fb:menu:0",EMOJI_FIRE,"🔥")],
        [btn("ᴍᴀɴᴀɢᴇ ᴠɪᴅᴇᴏs","owner:videos:menu",EMOJI_VIDEO,"📹"),
         btn("sᴜᴘᴇʀ ᴀᴅᴍɪɴs","owner:owners:menu",EMOJI_CROWN,"👑")],
        [btn("ᴍᴀɴᴀɢᴇ ᴀᴅᴍɪɴs","owner:admins:menu",EMOJI_SHIELD,"🛡"),
         btn("ᴠɪᴇᴡ ᴜsᴇʀs","owner:users:list",EMOJI_STAR,"👥")],
        [btn("ʙᴀɴ ᴜsᴇʀ","owner:ban",EMOJI_CROSS,"🚫"),
         btn("ᴜɴʙᴀɴ","owner:unban:menu",EMOJI_CHECK,"✅")],
        [btn("ʙʀᴏᴀᴅᴄᴀsᴛ","owner:broadcast",EMOJI_BELL,"📢"),
         btn("ᴀᴘɪ sᴛᴀᴛs","owner:stats",EMOJI_STAR,"📊")],
        [btn("ᴀᴄᴛɪᴠɪᴛʏ","owner:activity",EMOJI_GEAR,"📜"),
         btn("ᴘʀɪᴄɪɴɢ","owner:pricing:menu",EMOJI_MONEY,"💳")],
        [btn("ʀᴇᴅᴇᴇᴍ","owner:redeem:menu",EMOJI_GIFT,"🎁"),
         btn("ᴀᴅᴅ ᴄʀᴇᴅɪᴛs","owner:credits:add",EMOJI_MONEY,"💰")],
        [btn("ᴅᴇᴅᴜᴄᴛ","owner:credits:deduct",EMOJI_CROSS,"💰"),
         btn("ᴀᴅᴅ ᴀʟʟ","owner:add_all_credits",EMOJI_MONEY,"💰")],
        [btn("ᴅᴇᴅᴜᴄᴛ ᴀʟʟ","owner:deduct_all_credits",EMOJI_CROSS,"💰"),
         btn("ғᴏʀᴄᴇ ᴊᴏɪɴ","owner:fj:menu",EMOJI_BELL,"🔗")],
        [btn("sᴇᴛᴛɪɴɢs","owner:settings",EMOJI_GEAR,"⚙️"),
         btn("sᴍs ʜɪsᴛᴏʀʏ","owner:sms_history",EMOJI_STAR,"📋")],
        [btn("ᴘʀᴏᴛᴇᴄᴛ #","owner:protect",EMOJI_LOCK,"🔒"),
         btn("ᴘʀᴏᴛᴇᴄᴛᴇᴅ","owner:protected_list",EMOJI_LOCK,"🔐")],
        [btn("🚀 ᴘʀᴏᴍᴏᴛᴇ ᴍᴏᴅᴇ","admin:promote:menu",EMOJI_ROCKET,"🚀")],
        [InlineKeyboardButton(text=mode_btn[0], callback_data=mode_btn[1])],
        [btn("ʀᴇғʀᴇsʜ","owner:refresh",EMOJI_GEAR,"🔄")]])

def admin_kb(d):
    return InlineKeyboardMarkup(inline_keyboard=[
        [btn("sᴇɴᴅ sᴍs","admin:send",EMOJI_ROCKET,"📤"),
         btn("ᴠɪᴅᴇᴏs","owner:videos:menu",EMOJI_VIDEO,"📹")],
        [btn("ᴠɪᴇᴡ ᴜsᴇʀs","admin:users:list",EMOJI_STAR,"👥"),
         btn("ᴀᴘɪ sᴛᴀᴛs","admin:stats",EMOJI_STAR,"📊")],
        [btn("ʙᴀɴ","admin:ban",EMOJI_CROSS,"🚫"),
         btn("ᴜɴʙᴀɴ","admin:unban:menu",EMOJI_CHECK,"✅")],
        [btn("ʙʀᴏᴀᴅᴄᴀsᴛ","admin:broadcast",EMOJI_BELL,"📢")],
        [btn("🚀 ᴘʀᴏᴍᴏᴛᴇ","admin:promote:menu",EMOJI_ROCKET,"🚀")],
        [btn("ʀᴇғʀᴇsʜ","admin:refresh",EMOJI_GEAR,"🔄")]])

def user_kb():
    return InlineKeyboardMarkup(inline_keyboard=[
        [btn("sᴇɴᴅ sᴍs","user:send",EMOJI_ROCKET,"📤")],
        [btn("📹 ᴠɪᴅᴇᴏs","user:random_video",EMOJI_VIDEO,"📹"),
         btn("ᴄʀᴇᴅɪᴛs","user:credits",EMOJI_MONEY,"💳")],
        [btn("ʀᴇᴅᴇᴇᴍ","user:redeem",EMOJI_GIFT,"🎁"),
         btn("ʀᴇғᴇʀ","user:refer",EMOJI_STAR,"👥")],
        [btn("sᴛᴀᴛs","user:stats",EMOJI_STAR,"📊"),
         btn("sᴍs ʜɪsᴛᴏʀʏ","user:sms_history",EMOJI_STAR,"📜")],
        [btn("ʙᴜʏ ᴄʀᴇᴅɪᴛs","user:pricing",EMOJI_MONEY,"💰")],
        [btn("ᴛʀᴀɴsғᴇʀ","user:transfer",EMOJI_MONEY,"💸")],
        [btn("ɪɴғᴏ","user:info",EMOJI_GEAR,"ℹ️")]])

def videos_kb(d):
    vids = d.get("videos", [])
    rows = [[btn("ᴀᴅᴅ ᴠɪᴅᴇᴏ","owner:videos:add",EMOJI_CHECK,"➕")],
            [btn("🗑 ᴅᴇʟ ᴀʟʟ","owner:videos:bulk_del",EMOJI_CROSS,"🗑")]]
    for i in range(len(vids)):
        rows.append([btn(f"ᴠɪᴅᴇᴏ #{i+1}","noop",EMOJI_VIDEO,"📹"),
                     btn("ʀᴇᴍᴏᴠᴇ",f"owner:videos:del:{i}",EMOJI_CROSS,"🗑")])
    rows.append([btn("ʙᴀᴄᴋ","owner:home",EMOJI_GEAR,"🔙")])
    return InlineKeyboardMarkup(inline_keyboard=rows)

def fb_menu_kb(d, page=0):
    fbs = sorted(d.get("firebases", []), key=lambda fb: FB_DEVICE_COUNTS.get(fb["id"],{}).get("online",0))
    per = 8; total_pages = max(1, (len(fbs) + per - 1) // per)
    page = max(0, min(page, total_pages - 1))
    curr = fbs[page*per:(page+1)*per]
    rows = []
    for fb in curr:
        label = fb.get("label", fb["url"].replace("https://",""))[:30]
        lock = "🔑" if fb.get("secret") else "🌐"
        online = FB_DEVICE_COUNTS.get(fb["id"],{}).get("online",0)
        rows.append([btn(f"{lock} {label}","noop",EMOJI_FIRE,"🔥")])
        rows.append([btn(f"{online} ᴏɴ","noop",EMOJI_PHONE,"📱"),
                     btn("ᴄᴏᴘʏ",f"owner:fb:copy:{fb['id']}",EMOJI_STAR,"📋"),
                     btn("ʀᴇᴍᴏᴠᴇ",f"owner:fb:del:{fb['id']}:{page}",EMOJI_CROSS,"🗑")])
    nav = []
    if page > 0: nav.append(btn("◀️",f"owner:fb:menu:{page-1}",EMOJI_GEAR,"◀️"))
    if page < total_pages - 1: nav.append(btn("▶️",f"owner:fb:menu:{page+1}",EMOJI_GEAR,"▶️"))
    if nav: rows.append(nav)
    rows.append([btn("ʀᴇғʀᴇsʜ","owner:fb:refresh",EMOJI_GEAR,"🔄")])
    rows.append([btn("ᴀᴅᴅ ғɪʀᴇʙᴀsᴇ","owner:fb:add",EMOJI_CHECK,"➕"),
                 btn("📁 ᴀᴅᴅ ᴛxᴛ","owner:fb:add_file",EMOJI_CHECK,"📄")])
    rows.append([btn("ʙᴀᴄᴋ","owner:home",EMOJI_GEAR,"🔙")])
    return InlineKeyboardMarkup(inline_keyboard=rows)

def owners_menu_kb(d):
    owners = d.get("owners", [])
    rows = []
    if len(owners) < 6: rows.append([btn("ᴀᴅᴅ sᴜᴘᴇʀ ᴀᴅᴍɪɴ","owner:owners:add",EMOJI_CHECK,"➕")])
    for oid in owners:
        if oid == MAIN_OWNER: rows.append([btn(f"{oid} (ᴍᴀɪɴ)","noop",EMOJI_CROWN,"👑")])
        else: rows.append([btn(f"{oid}","noop",EMOJI_CROWN,"🔱"),
                          btn("ʀᴇᴍᴏᴠᴇ",f"owner:owners:del:{oid}",EMOJI_CROSS,"🗑")])
    rows.append([btn("ʙᴀᴄᴋ","owner:home",EMOJI_GEAR,"🔙")])
    return InlineKeyboardMarkup(inline_keyboard=rows)

def admins_menu_kb(d):
    admins = d.get("admins", [])
    rows = [[btn("ᴀᴅᴅ ᴀᴅᴍɪɴ","owner:admins:add",EMOJI_CHECK,"➕")]]
    for aid in admins:
        rows.append([btn(f"{aid}","noop",EMOJI_SHIELD,"🛡"),
                     btn("ʀᴇᴍᴏᴠᴇ",f"owner:admins:del:{aid}",EMOJI_CROSS,"🗑")])
    rows.append([btn("ʙᴀᴄᴋ","owner:home",EMOJI_GEAR,"🔙")])
    return InlineKeyboardMarkup(inline_keyboard=rows)

def unban_kb(d, prefix):
    rows = [[btn(f"{bid}",f"{prefix}:unban:do:{bid}",EMOJI_CHECK,"🔓")] for bid in d.get("banned",[])]
    rows.append([btn("ʙᴀᴄᴋ",f"{prefix}:home",EMOJI_GEAR,"🔙")])
    return InlineKeyboardMarkup(inline_keyboard=rows)

def users_kb(d, prefix, page=0):
    users = d.get("users", {}); items = list(users.items()); per = 10
    start = page * per; chunk = items[start:start+per]
    approved = d.get("approved", []); banned = d.get("banned", [])
    lines = [f"{em(EMOJI_STAR,'👥')} <b>Users ({len(items)})</b>\n"]
    for uid_str, ud in chunk:
        uid = int(uid_str); name = ud.get("name","Unknown")[:18]
        uses = ud.get("uses",0); credits = ud.get("credits",0)
        if uid in banned: st = em(EMOJI_CROSS,"🚫")
        elif uid in approved: st = em(EMOJI_CHECK,"✅")
        elif is_owner(uid, d): st = em(EMOJI_CROWN,"👑")
        elif uid in d["admins"]: st = em(EMOJI_SHIELD,"🛡")
        else: st = em(EMOJI_STAR,"👤")
        lines.append(f"{st} <code>{uid}</code> — {name} | 💰{credits} | 📤{uses}")
    rows = []; nav = []
    if page > 0: nav.append(btn("◀️",f"{prefix}:users:pg:{page-1}",EMOJI_GEAR,"◀️"))
    if start + per < len(items): nav.append(btn("▶️",f"{prefix}:users:pg:{page+1}",EMOJI_GEAR,"▶️"))
    if nav: rows.append(nav)
    rows.append([btn("ʙᴀᴄᴋ",f"{prefix}:home",EMOJI_GEAR,"🔙")])
    return "\n".join(lines), InlineKeyboardMarkup(inline_keyboard=rows)

def api_stats_text(d):
    stats = d.get("stats", {}); api = stats.get("api_usage", {})
    fbs = {fb["id"]: fb for fb in d.get("firebases", [])}
    lines = [f"{em(EMOJI_STAR,'📊')} <b>API Stats</b>\n",
        f"📤 Sent: <b>{stats.get('total_sent',0)}</b>",
        f"❌ Failed: <b>{stats.get('total_failed',0)}</b>\n━━━━━━━━━━━━━━━━━━"]
    if not api: lines.append("😴 ɴᴏ ᴜsᴀɢᴇ.")
    for fid, fs in api.items():
        fb = fbs.get(fid)
        label = (fb.get("label",fid[:20]) if fb else fid[:20]).replace("<","&lt;").replace(">","&gt;")
        lines.append(f"🔥 {label}\n   ✅ {fs.get('sent',0)}  ❌ {fs.get('failed',0)}")
    return "\n".join(lines)

# ============ PROMOTE HELPERS ============
def gen_promote_num(prefix):
    p = prefix.replace("+91","").replace("+","").replace(" ","").replace("-","").strip()
    if p.startswith("91") and len(p) > 10: p = p[2:]
    if len(p) > 10: p = p[:10]
    needed = 10 - len(p)
    if needed <= 0: result = p
    else:
        if not p: p = random.choice("6789"); needed -= 1
        result = p + "".join(random.choices("0123456789", k=needed))
    if result[0] not in "6789": result = random.choice("6789") + result[1:]
    return result

def parse_ist(text):
    s = text.strip().lower().replace(".","").strip()
    m = re.match(r"^(\d{1,2})(?::?(\d{2}))?\s*(am|pm)?$", s)
    if not m: return None
    h = int(m.group(1)); mi = int(m.group(2)) if m.group(2) else 0; ap = m.group(3)
    if ap == "pm" and h < 12: h += 12
    elif ap == "am" and h == 12: h = 0
    if not (0 <= h < 24 and 0 <= mi < 60): return None
    now = datetime.now(IST)
    t = now.replace(hour=h, minute=mi, second=0, microsecond=0)
    if t <= now: t += timedelta(days=1)
    return t

def promote_text(d):
    p = d.get("promote", {})
    demo = p.get("demo_number",""); msg = p.get("message","")
    ex = p.get("example_prefix",""); amt = p.get("amount",0); sp = p.get("speed",SPEED_MEDIUM)
    sp_lbl = "🚀 FAST (0.05s)" if sp == SPEED_FAST else "🐢 SLOW (0.5s)" if sp == SPEED_SLOW else "⚡ MEDIUM (0.2s)"
    demo_d = f"<code>{demo}</code>" if demo else "<i>❌ not set</i>"
    if msg:
        prev = msg.replace("\n"," ⏎ ").replace("\r"," ")[:60]
        if len(msg) > 60: prev += "..."
        msg_d = f"<code>{prev}</code>"
    else: msg_d = "<i>❌ not set</i>"
    if ex:
        sample = gen_promote_num(ex)
        ex_d = f"<code>{ex}XXXX</code> → <code>{sample}</code>"
    else: ex_d = "<i>❌ not set</i>"
    ready = bool(demo and msg and ex and amt > 0)
    st = "🟢 ʀᴇᴀᴅʏ" if ready else "🔴 ɪɴᴄᴏᴍᴘʟᴇᴛᴇ"
    scheds = d.get("promote_schedules", {})
    sch = f"⏰ Schedules: <b>{len(scheds)}</b>" if scheds else "⏰ No schedules"
    return (f"{em(EMOJI_ROCKET,'🚀')} <b>PROMOTE MODE</b> — {st}\n━━━━━━━━━━━━━━━━━━\n"
        f"📞 Demo: {demo_d}\n💬 Msg: {msg_d}\n🔢 Example: {ex_d}\n"
        f"🔢 Amount: <b>{amt}</b> SMS\n⚡ Speed: <b>{sp_lbl}</b>\n"
        f"━━━━━━━━━━━━━━━━━━\n{sch}\n"
        f"<i>Test = 1 SMS to demo. Promote = test + N random.</i>")

def promote_kb():
    return InlineKeyboardMarkup(inline_keyboard=[
        [btn("sᴇᴛ ᴅᴇᴍᴏ ɴᴜᴍ","admin:promote:demo",EMOJI_PHONE,"📞"),
         btn("sᴇᴛ ᴍsɢ","admin:promote:msg",EMOJI_STAR,"💬")],
        [btn("sᴇᴛ ᴇxᴀᴍᴘʟᴇ","admin:promote:example",EMOJI_PHONE,"🔢"),
         btn("sᴇᴛ ᴀᴍᴏᴜɴᴛ","admin:promote:amount",EMOJI_STAR,"🔢")],
        [btn("sᴇᴛ sᴘᴇᴇᴅ","admin:promote:speed",EMOJI_ROCKET,"⚡")],
        [btn("ᴛᴇsᴛ (1 sᴍs → ᴅᴇᴍᴏ)","admin:promote:test",EMOJI_CHECK,"🧪")],
        [btn("🚀 sᴛᴀʀᴛ ᴘʀᴏᴍᴏᴛᴇ","admin:promote:run",EMOJI_ROCKET,"🚀")],
        [btn("⏰ sᴄʜᴇᴅᴜʟᴇs","admin:promote:schedules",EMOJI_BELL,"⏰")],
        [btn("ʀᴇsᴇᴛ","admin:promote:reset",EMOJI_CROSS,"🗑"),
         btn("ʙᴀᴄᴋ","admin:home",EMOJI_GEAR,"🔙")]])

# ============ BLAST CORE ============
async def run_blast(bot, msg, uid, number, message, count, devices, speed=SPEED_DEFAULT):
    await send_rand_video(bot, msg.chat.id, caption=f"💣 <b>Bombing {mask_num(number)}!</b>")
    async with SESSIONS_LOCK:
        if uid in USER_SESSIONS:
            old = USER_SESSIONS[uid]
            if old.task and not old.task.done():
                await msg.answer(f"{em(EMOJI_WARNING,'⚠️')} <b>Sending already running!</b>", parse_mode="HTML"); return
            del USER_SESSIONS[uid]
        session = UserSession(uid); session.number = number
        USER_SESSIONS[uid] = session
    is_reg = not is_admin(uid, load()) and not is_owner(uid, load())
    cur_cr = get_credits(uid, load()) if is_reg else None
    sp = "🚀 FAST" if speed == SPEED_FAST else "🐢 SLOW" if speed == SPEED_SLOW else "⚡ MEDIUM"
    try:
        progress = await msg.answer(ptext(0, 0, count, cur_cr, sp), reply_markup=stop_kb(), parse_mode="HTML")
    except Exception as e:
        log.error(f"Prog: {e}")
        async with SESSIONS_LOCK: USER_SESSIONS.pop(uid, None)
        return
    sent_ok = sent_fail = 0; left = count; delta = {}; last = time.time(); start = time.time()
    async def worker():
        nonlocal sent_ok, sent_fail, left, last
        try:
            for dev in devices:
                if left <= 0: break
                async with session.lock:
                    if session.cancelled: break
                fid = dev["fb_id"]; furl = dev["fb_url"]; fsec = dev.get("fb_secret","")
                did = dev["dev_id"]; sims = dev.get("sims",[])
                slots = [s.get("simSlotIndex",0) for s in sims] if sims else [0]
                quota = min(3, left); done = 0
                for sim in slots:
                    async with session.lock:
                        if done >= quota or left <= 0 or session.cancelled: break
                    ok = await send_sms_dev(furl, did, sim, number, message, fsec)
                    async with session.lock:
                        if ok:
                            sent_ok += 1; done += 1; left -= 1
                            if is_reg:
                                d_t = load(); deduct_credits(uid, 1, d_t)
                                d_t["stats"]["total_sent"] = d_t["stats"].get("total_sent",0) + 1
                                k = str(uid)
                                if k in d_t["users"]:
                                    d_t["users"][k]["uses"] = d_t["users"][k].get("uses",0) + 1
                                h = d_t.setdefault("sms_history", {}).setdefault(str(uid), [])
                                h.append({"number":number,"message":message[:100],"timestamp":int(time.time()),"status":"sent"})
                                if len(h) > 200: d_t["sms_history"][str(uid)] = h[-200:]
                                save(d_t)
                        else: sent_fail += 1; left -= 1
                        if fid not in delta: delta[fid] = {"sent":0,"failed":0}
                        delta[fid]["sent" if ok else "failed"] += 1
                        now = time.time()
                        if now - last >= _PROGRESS_UPDATE_INTERVAL or (sent_ok+sent_fail) == count or session.cancelled:
                            cc = get_credits(uid, load()) if is_reg else None
                            try:
                                await progress.edit_text(ptext(sent_ok, sent_fail, count, cc, sp),
                                    reply_markup=stop_kb() if not session.cancelled else None, parse_mode="HTML")
                            except TelegramBadRequest: pass
                            last = now
                    await asyncio.sleep(speed)
        except Exception as e: log.error(f"Worker {uid}: {e}")
        finally:
            async with session.lock:
                session.sent = sent_ok; session.failed = sent_fail
    task = asyncio.create_task(worker()); session.task = task
    await task
    cancelled = session.cancelled
    async with SESSIONS_LOCK: USER_SESSIONS.pop(uid, None)
    d_f = load()
    if not is_reg:
        d_f["stats"]["total_sent"] = d_f["stats"].get("total_sent",0) + sent_ok
        d_f["stats"]["total_failed"] = d_f["stats"].get("total_failed",0) + sent_fail
        for fid, dl in delta.items():
            d_f["stats"].setdefault("api_usage",{}).setdefault(fid,{"sent":0,"failed":0})
            d_f["stats"]["api_usage"][fid]["sent"] += dl["sent"]
            d_f["stats"]["api_usage"][fid]["failed"] += dl["failed"]
        k = str(uid)
        if k in d_f["users"]: d_f["users"][k]["uses"] = d_f["users"][k].get("uses",0) + sent_ok
    else:
        d_f["stats"]["total_failed"] = d_f["stats"].get("total_failed",0) + sent_fail
        for fid, dl in delta.items():
            d_f["stats"].setdefault("api_usage",{}).setdefault(fid,{"sent":0,"failed":0})
            d_f["stats"]["api_usage"][fid]["failed"] += dl["failed"]
    save(d_f)
    duration = int(time.time() - start)
    log_act(d_f, "sms_blast", uid, f"Sent:{sent_ok} Failed:{sent_fail} Total:{count} Stop:{cancelled}"); save(d_f)
    try:
        ci = await bot.get_chat(uid)
        un = ci.full_name or "Unknown"; uu = f"@{ci.username}" if ci.username else "No Username"
    except: un, uu = "Unknown", "No Username"
    asyncio.create_task(send_chan_log(bot,
        f"🚀 <b>SMS BLAST</b>\n👤 {un}\n🆔 <code>{uid}</code>\n🌐 {uu}\n"
        f"📞 <code>{number}</code>\n💬 <code>{message}</code>\n"
        f"✅ {sent_ok} | ❌ {sent_fail} | 📊 {count} | ⏱ {fmt_dur(duration)}\n"
        f"🛑 {'STOPPED' if cancelled else 'COMPLETE'}"))
    icon = em(EMOJI_CHECK,"✅") if sent_fail == 0 and sent_ok > 0 else em(EMOJI_WARNING,"⚠️") if sent_ok > 0 else em(EMOJI_CROSS,"❌")
    ct = ""
    if is_reg:
        rem = get_credits(uid, load()); ct = f"\n💰 Used: <b>{sent_ok}</b>\n💳 Left: <b>{rem}</b>"
    st_txt = f"\n🛑 <b>Stopped!</b>" if cancelled else ""
    dur_txt = f"\n⏱ {fmt_dur(int(time.time()-start))}"
    if is_owner(uid, load()): bk = [btn("ᴏᴡɴᴇʀ ᴘᴀɴᴇʟ","owner:home",EMOJI_GEAR,"🔙")]
    elif is_admin(uid, load()): bk = [btn("ᴀᴅᴍɪɴ ᴘᴀɴᴇʟ","admin:home",EMOJI_GEAR,"🔙")]
    else: bk = [btn("sᴇɴᴅ ᴀɢᴀɪɴ","user:send",EMOJI_ROCKET,"📤"), btn("ʜᴏᴍᴇ","user:home",EMOJI_STAR,"🏠")]
    try:
        await progress.edit_text(
            f"{icon} <b>SMS Result</b>{st_txt}\n\n📞 <code>{mask_num(number)}</code>\n"
            f"💬 <code>{message[:50]}{'...' if len(message)>50 else ''}</code>\n"
            f"✅ <b>{sent_ok}</b> | ❌ <b>{sent_fail}</b> | 🔥 {len(delta)} APIs{dur_txt}{ct}",
            reply_markup=InlineKeyboardMarkup(inline_keyboard=[bk]), parse_mode="HTML")
    except Exception as e: log.error(f"Final: {e}")

# ============ PROMOTE EXECUTE ============
async def execute_promote(bot, uid, progress, settings):
    demo = settings["demo"]; msgt = settings["message"]; prefix = settings["prefix"]
    amount = settings["amount"]; speed = settings.get("speed", SPEED_MEDIUM)
    devices = get_cached_devices()
    if not devices:
        try: await progress.edit_text(f"{em(EMOJI_CROSS,'❌')} <b>No devices! Refresh first.</b>", parse_mode="HTML")
        except: pass
        return {"sent":0,"failed":0,"cancelled":False,"devices_used":0,"error":"no_devices"}
    session = UserSession(uid); session.number = f"PROMOTE:{prefix}"
    USER_SESSIONS[uid] = session
    sent = failed = 0; last = time.time(); used = {}
    fb_count = len({dv["fb_id"] for dv in devices})
    sp_lbl = "🚀 FAST" if speed == SPEED_FAST else "🐢 SLOW" if speed == SPEED_SLOW else "⚡ MEDIUM"
    try:
        test_ok, test_dev = await send_via_random(demo, msgt, devices, 5)
        async with session.lock:
            if test_ok: sent += 1
            else: failed += 1
        if not test_ok:
            try: await progress.edit_text(f"{em(EMOJI_CROSS,'❌')} <b>Demo test failed!</b>", parse_mode="HTML")
            except: pass
            return {"sent":sent,"failed":failed,"cancelled":False,"devices_used":0,"error":"demo_failed"}
        await progress.edit_text(
            f"{em(EMOJI_CHECK,'✅')} <b>Demo OK!</b> — {test_dev['dev_name']}\n"
            f"⚡ Speed: <b>{sp_lbl}</b>\n"
            f"Sending <b>{amount}</b> random SMS...\n"
            f"🎲 Pool: {len(devices)} devices / {fb_count} FBs\n\n" + ptext(0, 0, amount, None, sp_lbl),
            reply_markup=stop_kb(), parse_mode="HTML")
        r_sent = r_failed = 0
        for i in range(amount):
            async with session.lock:
                if session.cancelled: break
            target = gen_promote_num(prefix)
            ok, dev = await send_via_random(target, msgt, devices, 3)
            async with session.lock:
                if ok:
                    sent += 1; r_sent += 1
                    if dev: used[dev["dev_id"]] = used.get(dev["dev_id"],0) + 1
                else: failed += 1; r_failed += 1
                now = time.time()
                if now - last >= 3.0 or i == amount - 1 or session.cancelled:
                    try:
                        await progress.edit_text(
                            f"{em(EMOJI_ROCKET,'🚀')} <b>Promote Running</b>\n"
                            f"━━━━━━━━━━━━━━━━━━\n"
                            f"📊 ʟɪᴠᴇ:  ✅ <b>{r_sent}</b>  |  ❌ <b>{r_failed}</b>  |  "
                            f"📈 <b>{r_sent+r_failed}</b>/<b>{amount}</b>\n"
                            f"━━━━━━━━━━━━━━━━━━\n\n" +
                            ptext(r_sent, r_failed, amount, None, sp_lbl) +
                            f"\n⚡ Speed: <b>{sp_lbl}</b>\n"
                            f"🎲 Pool: <b>{len(devices)}</b> devices / <b>{fb_count}</b> FBs\n"
                            f"📞 Last: <code>{target}</code>\n"
                            f"📱 Devices used: <b>{len(used)}</b>\n\n"
                            f"<i>{em(EMOJI_WARNING,'🛑')} Neeche button dabao → ruk jayega.</i>",
                            reply_markup=stop_kb() if not session.cancelled else None, parse_mode="HTML")
                    except TelegramBadRequest: pass
                    last = now
            await asyncio.sleep(speed)
    except Exception as e: log.error(f"Promote {uid}: {e}")
    finally:
        async with session.lock:
            session.sent = sent; session.failed = failed
        USER_SESSIONS.pop(uid, None)
    cancelled = session.cancelled
    d = load()
    d["stats"]["total_sent"] = d["stats"].get("total_sent",0) + sent
    d["stats"]["total_failed"] = d["stats"].get("total_failed",0) + failed
    log_act(d, "promote", uid, f"Prefix:{prefix} Amt:{amount} Sent:{sent} Failed:{failed} Dev:{len(used)}")
    save(d)
    return {"sent":sent,"failed":failed,"cancelled":cancelled,"devices_used":len(used),
            "fb_count":fb_count,"demo":demo,"prefix":prefix,"amount":amount,"pool":len(devices)}

async def scheduled_worker(bot, uid, target_ts, settings):
    try:
        try:
            t_dt = datetime.fromtimestamp(target_ts, IST)
            await bot.send_message(uid, f"{em(EMOJI_BELL,'⏰')} <b>Scheduled promote armed!</b>\n⏰ {fmt_ist(t_dt)}\n🔢 {settings['amount']} SMS", parse_mode="HTML")
        except: pass
        while True:
            rem = target_ts - time.time()
            if rem <= 0: break
            await asyncio.sleep(min(60, rem))
        log.info(f"[SCHED] Fire {uid}")
        try:
            progress = await bot.send_message(uid, f"{em(EMOJI_ROCKET,'🚀')} <b>Scheduled Promote Starting...</b>", parse_mode="HTML")
        except Exception as e:
            log.error(f"Sched start: {e}"); return
        result = await execute_promote(bot, uid, progress, settings)
        d = load(); d.get("promote_schedules", {}).pop(str(uid), None); save(d)
        st = "🛑 STOPPED" if result.get("cancelled") else "❌ FAILED" if result.get("error") else "✅ COMPLETE"
        try:
            await progress.edit_text(
                f"{em(EMOJI_ROCKET,'🚀')} <b>Scheduled {st}</b>\n"
                f"📞 <code>{result.get('demo', settings['demo'])}</code>\n"
                f"🔢 <code>{result.get('prefix', settings['prefix'])}XXXX</code>\n"
                f"✅ {result.get('sent',0)} | ❌ {result.get('failed',0)}\n"
                f"📱 Devices: {result.get('devices_used',0)}",
                reply_markup=InlineKeyboardMarkup(inline_keyboard=[[btn("🔙 ᴀᴅᴍɪɴ","admin:home",EMOJI_GEAR,"🔙")]]),
                parse_mode="HTML")
        except: pass
    except asyncio.CancelledError:
        try: await bot.send_message(uid, f"{em(EMOJI_CROSS,'❌')} Schedule cancelled.", parse_mode="HTML")
        except: pass
    except Exception as e: log.error(f"[SCHED] {uid}: {e}")
    finally: PROMOTE_SCHEDULE_TASKS.pop(uid, None)

async def restore_schedules(bot):
    d = load(); now = time.time(); n = 0
    for uid_str, sched in list(d.get("promote_schedules", {}).items()):
        ts = sched.get("target_ts", 0)
        if ts <= now: del d["promote_schedules"][uid_str]; continue
        t = asyncio.create_task(scheduled_worker(bot, int(uid_str), ts, sched["settings"]))
        PROMOTE_SCHEDULE_TASKS[int(uid_str)] = t; n += 1
    save(d)
    if n: log.info(f"[RESTORE] {n} schedules")

# ============ ROUTER ============
R = Router()

@R.message(CommandStart(deep_link=True))
async def start_deep(msg: Message, state: FSMContext): await _start(msg, state, True)

@R.message(Command("start"))
async def start_cmd(msg: Message, state: FSMContext): await _start(msg, state, False)

async def _start(msg, state, deep):
    await state.clear()
    uid = msg.from_user.id
    asyncio.create_task(send_fire_effect(msg.bot, msg.chat.id))
    name = msg.from_user.full_name or "User"
    uname = f"@{msg.from_user.username}" if msg.from_user.username else "No Username"
    d = load()
    is_new = reg_user(uid, name, d)
    if is_new:
        asyncio.create_task(send_chan_log(msg.bot,
            f"🆕 <b>NEW USER</b>\n👤 {name}\n🆔 <code>{uid}</code>\n🌐 {uname}\n📅 {fmt_time(int(time.time()))}"))
    if deep:
        args = msg.text.split(); code = args[1] if len(args) > 1 else ""
        if code.startswith("REF") and not d["users"].get(str(uid), {}).get("referred_by"):
            success, txt, ru = process_ref(uid, code, d)
            if success and ru:
                try: await msg.bot.send_message(ru, f"{em(EMOJI_GIFT,'🎉')} <b>Referral used!</b>\n+{d['settings']['ref_credits']} credits both.", parse_mode="HTML")
                except: pass
            save(d)
    joined, missing = await user_joined(msg.bot, uid, d)
    if not joined:
        await msg.answer(fj_text(missing), reply_markup=fj_kb(missing), parse_mode="HTML", disable_web_page_preview=True); return
    await send_rand_video(msg.bot, msg.chat.id, caption=f"{em(EMOJI_ROCKET,'🚀')} Welcome!\nOwner: {SUPER_ADMIN_NAME}")
    d = load()
    if is_owner(uid, d): await msg.answer(owner_text(d), reply_markup=owner_kb(d), parse_mode="HTML"); return
    if is_admin(uid, d): await msg.answer(admin_text(d), reply_markup=admin_kb(d), parse_mode="HTML"); return
    if is_banned(uid, d): await msg.answer(f"{em(EMOJI_CROSS,'🚫')} You are banned.", parse_mode="HTML"); return
    if not can_use(uid, d): await msg.answer(f"{em(EMOJI_CROSS,'⛔')} No access. Contact owner.", parse_mode="HTML"); return
    await msg.answer(user_text(uid, d), reply_markup=user_kb(), parse_mode="HTML")

@R.callback_query(F.data == "fj:check")
async def fj_check(cq, state):
    uid = cq.from_user.id; d = load()
    joined, missing = await user_joined(cq.bot, uid, d)
    if not joined:
        await cq.answer("❌ Still not joined!", show_alert=True)
        try: await cq.message.edit_text(fj_text(missing), reply_markup=fj_kb(missing), parse_mode="HTML")
        except: pass
        return
    await cq.answer("✅ Verified!", show_alert=True)
    await send_rand_video(cq.bot, cq.message.chat.id, caption=f"{em(EMOJI_ROCKET,'🚀')} Verified!")
    if is_owner(uid, d): await cq.message.answer(owner_text(d), reply_markup=owner_kb(d), parse_mode="HTML")
    elif is_admin(uid, d): await cq.message.answer(admin_text(d), reply_markup=admin_kb(d), parse_mode="HTML")
    else: await cq.message.answer(user_text(uid, d), reply_markup=user_kb(), parse_mode="HTML")

# ============ USER FLOW ============
@R.callback_query(F.data == "user:send")
async def user_send(cq, state):
    d = load(); uid = cq.from_user.id
    joined, missing = await user_joined(cq.bot, uid, d)
    if not joined:
        await cq.answer("⛔ FJ!", show_alert=True)
        try: await cq.message.edit_text(fj_text(missing), reply_markup=fj_kb(missing), parse_mode="HTML")
        except: pass
        return
    if not can_use(uid, d): await cq.answer("🚫 Denied!", show_alert=True); return
    await state.set_state(S.send_number)
    await cq.message.edit_text(f"{em(EMOJI_PHONE,'📞')} <b>Step 1/4 — Number</b>\n\nTarget number:\n<i>+919876543210</i>",
        reply_markup=kb([(sc("cancel"), "user:home")]), parse_mode="HTML")

@R.message(S.send_number)
async def user_num(msg, state):
    n = msg.text.strip()
    if not n.replace("+","").replace(" ","").isdigit() or len(n) < 7:
        await msg.answer(f"{em(EMOJI_CROSS,'❌')} Invalid:"); return
    if n in PROTECTED_NUMBERS:
        await msg.answer(f"{em(EMOJI_LOCK,'🔒')} Protected!", parse_mode="HTML"); return
    await state.update_data(number=n); await state.set_state(S.send_message)
    await msg.answer(f"{em(EMOJI_CHECK,'✅')} {mask_num(n)}\n\n{em(EMOJI_STAR,'💬')} <b>Step 2/4 — Msg</b>",
        reply_markup=kb([(sc("cancel"), "user:cancel")]), parse_mode="HTML")

@R.message(S.send_message)
async def user_msg(msg, state):
    await state.update_data(message=msg.text.strip()); await state.set_state(S.send_speed)
    await msg.answer(f"{em(EMOJI_ROCKET,'⚡')} <b>Step 3/4 — Speed</b>", reply_markup=speed_kb("user"), parse_mode="HTML")

@R.callback_query(F.data.in_({"user:speed:fast","user:speed:medium","user:speed:slow"}))
async def user_sp(cq, state):
    d = load(); uid = cq.from_user.id
    mp = {"user:speed:fast":SPEED_FAST,"user:speed:medium":SPEED_MEDIUM,"user:speed:slow":SPEED_SLOW}
    sel = mp.get(cq.data, SPEED_MEDIUM)
    lbl = "🚀 FAST" if sel == SPEED_FAST else "🐢 SLOW" if sel == SPEED_SLOW else "⚡ MEDIUM"
    await state.update_data(send_speed=sel); await state.set_state(S.send_count)
    cnt = len(get_cached_devices())
    ci = ""
    if not is_admin(uid, d) and not is_owner(uid, d):
        ci = f"\n💰 Credits: <b>{get_credits(uid, d)}</b>\n"
    await cq.message.edit_text(f"{lbl}\n\n{em(EMOJI_STAR,'📊')} <b>Step 4/4 — Count</b>\n🔥 Online: <b>{cnt}</b>\n{ci}\nKitne SMS?",
        reply_markup=kb([(sc("cancel"), "user:cancel")]), parse_mode="HTML")

@R.message(S.send_count)
async def user_cnt(msg, state):
    d = load(); uid = msg.from_user.id; fsmd = await state.get_data()
    try:
        cnt = int(msg.text.strip())
        if cnt < 1: raise ValueError
    except: await msg.answer(f"{em(EMOJI_CROSS,'❌')} Valid:"); return
    await state.clear()
    num = fsmd.get("number",""); m = fsmd.get("message",""); sp = fsmd.get("send_speed", SPEED_DEFAULT)
    if not is_admin(uid, d) and not is_owner(uid, d):
        cur = get_credits(uid, d)
        if cur <= 0: await msg.answer(f"{em(EMOJI_CROSS,'❌')} No credits!", reply_markup=kb([(sc("home"),"user:home")]), parse_mode="HTML"); return
        if cnt > cur: cnt = cur
    devices = get_cached_devices()
    if not devices:
        await msg.answer(f"{em(EMOJI_WARNING,'😴')} No devices! Refresh first.", reply_markup=kb([(sc("home"),"user:home")]), parse_mode="HTML"); return
    await run_blast(msg.bot, msg, uid, num, m, cnt, devices, sp)

@R.callback_query(F.data == "user:stop_send")
async def user_stop(cq, state):
    uid = cq.from_user.id
    async with SESSIONS_LOCK:
        s = USER_SESSIONS.get(uid)
        if not s or (s.task and s.task.done()):
            await cq.answer("✅ Already complete", show_alert=True); return
        s.cancelled = True
        cs = s.sent; cf = s.failed
    await cq.answer(f"🛑 Stop sent!\n✅ Sent: {cs}\n❌ Failed: {cf}\n\nNext SMS ke baad ruk jayega...", show_alert=True)
    try:
        await cq.message.edit_text(
            f"{em(EMOJI_CROSS,'🛑')} <b>Stopping...</b>\n━━━━━━━━━━━━━━━━━━\n"
            f"✅ Sent: <b>{cs}</b>\n❌ Failed: <b>{cf}</b>\n📊 Total: <b>{cs+cf}</b>\n"
            f"━━━━━━━━━━━━━━━━━━\n\n<i>Current SMS ke baad ruk jayega...</i>", parse_mode="HTML")
    except: pass

# ============ OWNER PANEL ============
@R.callback_query(F.data.in_({"owner:home","owner:refresh"}))
async def owner_home(cq, state):
    await state.clear(); d = load()
    if not is_owner(cq.from_user.id, d): await cq.answer("🚫 Owner only!", show_alert=True); return
    try: await cq.message.edit_text(owner_text(d), reply_markup=owner_kb(d), parse_mode="HTML")
    except TelegramBadRequest: pass

@R.callback_query(F.data == "admin:home")
async def admin_home(cq, state):
    await state.clear(); d = load()
    if not is_admin(cq.from_user.id, d): await cq.answer("🚫 Admin only!", show_alert=True); return
    try: await cq.message.edit_text(admin_text(d), reply_markup=admin_kb(d), parse_mode="HTML")
    except TelegramBadRequest: pass

@R.callback_query(F.data == "admin:refresh")
async def admin_refresh(cq, state):
    d = load()
    if not is_admin(cq.from_user.id, d): await cq.answer("🚫 Admin only!", show_alert=True); return
    await cq.answer("🔄")
    try: await cq.message.edit_text(admin_text(load()), reply_markup=admin_kb(load()), parse_mode="HTML")
    except TelegramBadRequest: pass

@R.callback_query(F.data.in_({"owner:free:on","owner:free:off"}))
async def owner_free(cq, state):
    d = load()
    if not is_owner(cq.from_user.id, d): await cq.answer("🚫 Owner only!", show_alert=True); return
    d["free_mode"] = (cq.data == "owner:free:on"); save(d)
    await cq.answer(f"✅ {'ON' if d['free_mode'] else 'OFF'}")
    try: await cq.message.edit_text(owner_text(load()), reply_markup=owner_kb(load()), parse_mode="HTML")
    except TelegramBadRequest: pass

# ============ OWNER SEND ============
@R.callback_query(F.data == "owner:send")
async def owner_send(cq, state):
    d = load()
    if not is_owner(cq.from_user.id, d): await cq.answer("🚫 Owner only!", show_alert=True); return
    await state.set_state(S.owner_send_number)
    await cq.message.edit_text(f"{em(EMOJI_CROWN,'👑')} <b>Owner SMS</b>\n\n{em(EMOJI_PHONE,'📞')} <b>1/4</b>\nTarget:",
        reply_markup=kb([(sc("cancel"), "owner:home")]), parse_mode="HTML")

@R.message(S.owner_send_number)
async def o_num(msg, state):
    n = msg.text.strip()
    if not n.replace("+","").replace(" ","").isdigit() or len(n) < 7:
        await msg.answer(f"{em(EMOJI_CROSS,'❌')} Invalid:"); return
    await state.update_data(number=n); await state.set_state(S.owner_send_message)
    await msg.answer(f"{em(EMOJI_CHECK,'✅')} {n}\n\n{em(EMOJI_STAR,'💬')} <b>2/4</b>",
        reply_markup=kb([(sc("cancel"), "owner:home")]), parse_mode="HTML")

@R.message(S.owner_send_message)
async def o_msg(msg, state):
    await state.update_data(message=msg.text.strip()); await state.set_state(S.owner_send_speed)
    await msg.answer(f"{em(EMOJI_ROCKET,'⚡')} <b>3/4 — Speed</b>", reply_markup=speed_kb("owner"), parse_mode="HTML")

@R.callback_query(F.data.in_({"owner:speed:fast","owner:speed:medium","owner:speed:slow"}))
async def o_sp(cq, state):
    mp = {"owner:speed:fast":SPEED_FAST,"owner:speed:medium":SPEED_MEDIUM,"owner:speed:slow":SPEED_SLOW}
    sel = mp.get(cq.data, SPEED_MEDIUM)
    await state.update_data(send_speed=sel); await state.set_state(S.owner_send_count)
    await cq.message.edit_text(f"{em(EMOJI_STAR,'📊')} <b>4/4 — Count</b>\n🔥 Devices: {len(get_cached_devices())}",
        reply_markup=kb([(sc("cancel"), "owner:home")]), parse_mode="HTML")

@R.message(S.owner_send_count)
async def o_cnt(msg, state):
    fsmd = await state.get_data()
    try:
        cnt = int(msg.text.strip())
        if cnt < 1: raise ValueError
    except: await msg.answer(f"{em(EMOJI_CROSS,'❌')} Valid:"); return
    await state.clear()
    devices = get_cached_devices()
    if not devices: await msg.answer(f"{em(EMOJI_WARNING,'😴')} Refresh first!", reply_markup=kb([(sc("owner"),"owner:home")]), parse_mode="HTML"); return
    await run_blast(msg.bot, msg, msg.from_user.id, fsmd.get("number",""), fsmd.get("message",""), cnt, devices, fsmd.get("send_speed", SPEED_DEFAULT))

# ============ ADMIN SEND ============
@R.callback_query(F.data == "admin:send")
async def a_send(cq, state):
    d = load()
    if not is_admin(cq.from_user.id, d): await cq.answer("🚫 Admin only!", show_alert=True); return
    await state.set_state(S.admin_send_number)
    await cq.message.edit_text(f"{em(EMOJI_SHIELD,'🛡')} <b>Admin SMS</b>\n\n📞 <b>1/4</b>\nTarget:",
        reply_markup=kb([(sc("cancel"), "admin:home")]), parse_mode="HTML")

@R.message(S.admin_send_number)
async def a_num(msg, state):
    n = msg.text.strip()
    if not n.replace("+","").replace(" ","").isdigit() or len(n) < 7:
        await msg.answer(f"{em(EMOJI_CROSS,'❌')} Invalid:"); return
    d = load()
    if n in PROTECTED_NUMBERS and not is_owner(msg.from_user.id, d) and msg.from_user.id != PROTECTED_NUMBERS[n]:
        await msg.answer(f"{em(EMOJI_LOCK,'🔒')} Protected!", parse_mode="HTML"); return
    await state.update_data(number=n); await state.set_state(S.admin_send_message)
    await msg.answer(f"{em(EMOJI_CHECK,'✅')} {mask_num(n)}\n\n{em(EMOJI_STAR,'💬')} <b>2/4</b>",
        reply_markup=kb([(sc("cancel"), "admin:home")]), parse_mode="HTML")

@R.message(S.admin_send_message)
async def a_msg(msg, state):
    await state.update_data(message=msg.text.strip()); await state.set_state(S.admin_send_speed)
    await msg.answer(f"{em(EMOJI_ROCKET,'⚡')} <b>3/4 — Speed</b>", reply_markup=speed_kb("admin"), parse_mode="HTML")

@R.callback_query(F.data.in_({"admin:speed:fast","admin:speed:medium","admin:speed:slow"}))
async def a_sp(cq, state):
    mp = {"admin:speed:fast":SPEED_FAST,"admin:speed:medium":SPEED_MEDIUM,"admin:speed:slow":SPEED_SLOW}
    sel = mp.get(cq.data, SPEED_MEDIUM)
    await state.update_data(send_speed=sel); await state.set_state(S.admin_send_count)
    await cq.message.edit_text(f"{em(EMOJI_STAR,'📊')} <b>4/4 — Count</b>\n🔥 Devices: {len(get_cached_devices())}",
        reply_markup=kb([(sc("cancel"), "admin:home")]), parse_mode="HTML")

@R.message(S.admin_send_count)
async def a_cnt(msg, state):
    fsmd = await state.get_data()
    try:
        cnt = int(msg.text.strip())
        if cnt < 1: raise ValueError
    except: await msg.answer(f"{em(EMOJI_CROSS,'❌')} Valid:"); return
    await state.clear()
    devices = get_cached_devices()
    if not devices: await msg.answer(f"{em(EMOJI_WARNING,'😴')} Refresh first!", reply_markup=kb([(sc("admin"),"admin:home")]), parse_mode="HTML"); return
    await run_blast(msg.bot, msg, msg.from_user.id, fsmd.get("number",""), fsmd.get("message",""), cnt, devices, fsmd.get("send_speed", SPEED_DEFAULT))

# ============ FIREBASE ============
@R.callback_query(F.data.startswith("owner:fb:menu"))
async def fb_menu(cq, state):
    d = load()
    if not is_owner(cq.from_user.id, d): await cq.answer("🚫 Owner only!", show_alert=True); return
    await state.clear()
    parts = cq.data.split(":"); page = int(parts[3]) if len(parts) > 3 else 0
    try: await cq.message.edit_text(
        f"{em(EMOJI_FIRE,'🔥')} <b>Firebase Manager</b>\n\nTotal: <b>{len(d.get('firebases',[]))}</b>\n<i>🔑 = auth, 🌐 = public</i>",
        reply_markup=fb_menu_kb(d, page), parse_mode="HTML")
    except TelegramBadRequest: pass

@R.callback_query(F.data == "owner:fb:refresh")
async def fb_refresh(cq, state):
    d = load()
    if not is_owner(cq.from_user.id, d): await cq.answer("🚫 Owner only!", show_alert=True); return
    await cq.answer("🔄 Scanning...", show_alert=False)
    try:
        devs = await get_devices(d, force=True)
        await cq.answer(f"✅ {len(devs)} devices online", show_alert=True)
    except Exception as e: await cq.answer(f"❌ {str(e)[:50]}", show_alert=True)
    d = load()
    try: await cq.message.edit_text(f"{em(EMOJI_FIRE,'🔥')} <b>Firebase Manager</b>\n\nTotal: <b>{len(d.get('firebases',[]))}</b>",
        reply_markup=fb_menu_kb(d, 0), parse_mode="HTML")
    except TelegramBadRequest: pass

@R.callback_query(F.data.startswith("owner:fb:copy:"))
async def fb_copy(cq, state):
    d = load()
    if not is_owner(cq.from_user.id, d): await cq.answer("🚫 Owner only!", show_alert=True); return
    fid = cq.data.split("owner:fb:copy:", 1)[1]
    fb = next((f for f in d.get("firebases",[]) if f["id"] == fid), None)
    if not fb: await cq.answer("❌ Not found", show_alert=True); return
    txt = f"{fb.get('label','')} | {fb.get('url','')}"
    if fb.get("secret"): txt += f" | {fb['secret']}"
    safe = txt.replace("&","&amp;").replace("<","&lt;").replace(">","&gt;")
    await cq.answer("📋 Copied!")
    try: await cq.message.answer(f"📋 <b>Firebase:</b>\n\n<code>{safe}</code>", parse_mode="HTML")
    except: pass

@R.callback_query(F.data.startswith("owner:fb:del:"))
async def fb_del(cq, state):
    d = load()
    if not is_owner(cq.from_user.id, d): await cq.answer("🚫 Owner only!", show_alert=True); return
    parts = cq.data.split(":"); fid = parts[3]; page = int(parts[4]) if len(parts) > 4 else 0
    if del_fb(fid):
        FB_DEVICE_COUNTS.pop(fid, None); FB_TOTAL_DEVICES.pop(fid, None); await cq.answer("🗑 Removed!")
    else: await cq.answer("❌ Not found", show_alert=True)
    d = load()
    try: await cq.message.edit_text(f"{em(EMOJI_FIRE,'🔥')} <b>Firebase Manager</b>\n\nTotal: <b>{len(d.get('firebases',[]))}</b>",
        reply_markup=fb_menu_kb(d, page), parse_mode="HTML")
    except TelegramBadRequest: pass

@R.callback_query(F.data == "owner:fb:add")
async def fb_add(cq, state):
    d = load()
    if not is_owner(cq.from_user.id, d): await cq.answer("🚫 Owner only!", show_alert=True); return
    await state.set_state(S.add_firebase)
    await cq.message.edit_text(f"{em(EMOJI_FIRE,'🔥')} <b>Add Firebase</b>\n\nFormat:\n<code>URL | label | secret</code>\n(label & secret optional)\n\nExample:\n<code>https://abc.firebaseio.com | MyDB | mysecret</code>",
        reply_markup=kb([(sc("cancel"), "owner:fb:menu:0")]), parse_mode="HTML")

@R.message(S.add_firebase)
async def fb_add_done(msg, state):
    d = load()
    if not is_owner(msg.from_user.id, d): await state.clear(); return
    text = msg.text.strip(); parts = [p.strip() for p in text.split("|")]
    url = parts[0].rstrip("/")
    if not url.startswith("http"): await msg.answer(f"{em(EMOJI_CROSS,'❌')} Invalid URL"); return
    fb = {"id":f"fb_{int(time.time()*1000)}_{random.randint(100,999)}","url":url,
          "label":parts[1] if len(parts) > 1 else url[:40],"secret":parts[2] if len(parts) > 2 else ""}
    upsert_fb(fb); await state.clear()
    await msg.answer(f"{em(EMOJI_CHECK,'✅')} Added: <b>{fb['label']}</b>",
        reply_markup=kb([(sc("back"), "owner:fb:menu:0")]), parse_mode="HTML")

@R.callback_query(F.data == "owner:fb:add_file")
async def fb_file(cq, state):
    d = load()
    if not is_owner(cq.from_user.id, d): await cq.answer("🚫 Owner only!", show_alert=True); return
    await state.set_state(S.add_firebase_file)
    await cq.message.edit_text(f"{em(EMOJI_FIRE,'🔥')} <b>Bulk Import</b>\n\n.txt file bhejo. Har line:\n<code>URL | label | secret</code>",
        reply_markup=kb([(sc("cancel"), "owner:fb:menu:0")]), parse_mode="HTML")

@R.message(S.add_firebase_file)
async def fb_file_done(msg, state):
    d = load()
    if not is_owner(msg.from_user.id, d): await state.clear(); return
    if not msg.document: await msg.answer(f"{em(EMOJI_CROSS,'❌')} Send .txt"); return
    try:
        f = await msg.bot.get_file(msg.document.file_id)
        path = f"/tmp/fb_{msg.from_user.id}.txt"
        await msg.bot.download_file(f.file_path, path)
        new_fbs = []
        with open(path, "r", encoding="utf-8") as fh:
            for line in fh:
                line = line.strip()
                if not line or line.startswith("#"): continue
                parts = [p.strip() for p in line.split("|")]
                url = parts[0].rstrip("/")
                if not url.startswith("http"): continue
                new_fbs.append({"id":f"fb_{int(time.time()*1000)}_{random.randint(100,999)}","url":url,
                    "label":parts[1] if len(parts) > 1 else url[:40],"secret":parts[2] if len(parts) > 2 else ""})
        os.remove(path); n = bulk_import_fb(new_fbs); await state.clear()
        await msg.answer(f"{em(EMOJI_CHECK,'✅')} Imported <b>{n}</b> firebases.",
            reply_markup=kb([(sc("back"), "owner:fb:menu:0")]), parse_mode="HTML")
    except Exception as e:
        await state.clear(); await msg.answer(f"{em(EMOJI_CROSS,'❌')} Error: {str(e)[:100]}")

# ============ VIDEOS ============
@R.callback_query(F.data == "owner:videos:menu")
async def videos_menu(cq, state):
    d = load()
    if not is_admin(cq.from_user.id, d): await cq.answer("🚫 Access!", show_alert=True); return
    try: await cq.message.edit_text(f"{em(EMOJI_VIDEO,'📹')} <b>Video Manager</b>\n\nTotal: <b>{len(d.get('videos',[]))}</b>",
        reply_markup=videos_kb(d), parse_mode="HTML")
    except TelegramBadRequest: pass

@R.callback_query(F.data == "owner:videos:add")
async def videos_add(cq, state):
    d = load()
    if not is_admin(cq.from_user.id, d): await cq.answer("🚫 Access!", show_alert=True); return
    await state.set_state(S.add_video)
    await cq.message.edit_text(f"{em(EMOJI_VIDEO,'📹')} <b>Add Video</b>\n\nVideo bhejo:",
        reply_markup=kb([(sc("cancel"), "owner:videos:menu")]), parse_mode="HTML")

@R.message(S.add_video)
async def videos_done(msg, state):
    d = load()
    if not is_admin(msg.from_user.id, d): await state.clear(); return
    fid = None
    if msg.video: fid = msg.video.file_id
    elif msg.document and msg.document.mime_type and msg.document.mime_type.startswith("video"): fid = msg.document.file_id
    elif msg.text: fid = msg.text.strip()
    if not fid: await msg.answer(f"{em(EMOJI_CROSS,'❌')} Send valid video"); return
    d.setdefault("videos", []).append(fid); save(d); await state.clear()
    await msg.answer(f"{em(EMOJI_CHECK,'✅')} Saved!", reply_markup=videos_kb(load()), parse_mode="HTML")

@R.callback_query(F.data.startswith("owner:videos:del:"))
async def videos_del(cq, state):
    d = load()
    if not is_admin(cq.from_user.id, d): await cq.answer("🚫 Access!", show_alert=True); return
    idx = int(cq.data.split(":")[-1]); vids = d.get("videos", [])
    if 0 <= idx < len(vids): vids.pop(idx); d["videos"] = vids; save(d); await cq.answer("🗑 Removed!")
    await videos_menu(cq, state)

@R.callback_query(F.data == "owner:videos:bulk_del")
async def videos_bulk(cq, state):
    d = load()
    if not is_admin(cq.from_user.id, d): await cq.answer("🚫 Access!", show_alert=True); return
    d["videos"] = []; save(d); await cq.answer("🗑 All deleted!", show_alert=True)
    await videos_menu(cq, state)

@R.callback_query(F.data == "user:random_video")
async def user_video(cq, state):
    d = load()
    if not d.get("videos"): await cq.answer("❌ No videos!", show_alert=True); return
    await cq.answer("📹 Sending...")
    await send_rand_video(cq.bot, cq.message.chat.id, caption=f"{em(EMOJI_VIDEO,'📹')} Enjoy!")

# ============ OWNERS ============
@R.callback_query(F.data == "owner:owners:menu")
async def owners_menu(cq, state):
    d = load()
    if not is_owner(cq.from_user.id, d): await cq.answer("🚫 Owner only!", show_alert=True); return
    try: await cq.message.edit_text(f"{em(EMOJI_CROWN,'👑')} <b>Super Admins</b>\n\nTotal: <b>{len(d.get('owners',[]))}</b>/6",
        reply_markup=owners_menu_kb(d), parse_mode="HTML")
    except TelegramBadRequest: pass

@R.callback_query(F.data == "owner:owners:add")
async def owners_add(cq, state):
    d = load()
    if not is_owner(cq.from_user.id, d): await cq.answer("🚫 Owner only!", show_alert=True); return
    if len(d.get("owners", [])) >= 6: await cq.answer("❌ Max 6!", show_alert=True); return
    await state.set_state(S.add_owner)
    await cq.message.edit_text(f"{em(EMOJI_CROWN,'👑')} <b>Add Super Admin</b>\n\nUser ID:",
        reply_markup=kb([(sc("cancel"), "owner:owners:menu")]), parse_mode="HTML")

@R.message(S.add_owner)
async def owners_add_done(msg, state):
    d = load()
    if not is_owner(msg.from_user.id, d): await state.clear(); return
    try: uid = int(msg.text.strip())
    except: await msg.answer(f"{em(EMOJI_CROSS,'❌')} Valid ID"); return
    if uid in d.get("owners", []): await msg.answer(f"{em(EMOJI_CROSS,'❌')} Already!"); await state.clear(); return
    d["owners"].append(uid); save(d); await state.clear()
    await msg.answer(f"{em(EMOJI_CHECK,'✅')} Added: <code>{uid}</code>", reply_markup=owners_menu_kb(load()), parse_mode="HTML")

@R.callback_query(F.data.startswith("owner:owners:del:"))
async def owners_del(cq, state):
    d = load()
    if not is_owner(cq.from_user.id, d): await cq.answer("🚫 Owner only!", show_alert=True); return
    t = int(cq.data.split(":")[-1])
    if t == MAIN_OWNER: await cq.answer("❌ Main!", show_alert=True); return
    if t in d.get("owners", []): d["owners"].remove(t); save(d); await cq.answer(f"✅ Removed")
    await owners_menu(cq, state)

# ============ ADMINS ============
@R.callback_query(F.data == "owner:admins:menu")
async def admins_menu(cq, state):
    d = load()
    if not is_owner(cq.from_user.id, d): await cq.answer("🚫 Owner only!", show_alert=True); return
    try: await cq.message.edit_text(f"{em(EMOJI_SHIELD,'🛡')} <b>Admins</b>\n\nTotal: <b>{len(d.get('admins',[]))}</b>",
        reply_markup=admins_menu_kb(d), parse_mode="HTML")
    except TelegramBadRequest: pass

@R.callback_query(F.data == "owner:admins:add")
async def admins_add(cq, state):
    d = load()
    if not is_owner(cq.from_user.id, d): await cq.answer("🚫 Owner only!", show_alert=True); return
    await state.set_state(S.add_admin)
    await cq.message.edit_text(f"{em(EMOJI_SHIELD,'🛡')} <b>Add Admin</b>\n\nUser ID:",
        reply_markup=kb([(sc("cancel"), "owner:admins:menu")]), parse_mode="HTML")

@R.message(S.add_admin)
async def admins_add_done(msg, state):
    d = load()
    if not is_owner(msg.from_user.id, d): await state.clear(); return
    try: uid = int(msg.text.strip())
    except: await msg.answer(f"{em(EMOJI_CROSS,'❌')} Valid ID"); return
    if uid in d.get("admins", []): await msg.answer(f"{em(EMOJI_CROSS,'❌')} Already!"); await state.clear(); return
    d.setdefault("admins", []).append(uid); save(d); await state.clear()
    await msg.answer(f"{em(EMOJI_CHECK,'✅')} Admin: <code>{uid}</code>", reply_markup=admins_menu_kb(load()), parse_mode="HTML")

@R.callback_query(F.data.startswith("owner:admins:del:"))
async def admins_del(cq, state):
    d = load()
    if not is_owner(cq.from_user.id, d): await cq.answer("🚫 Owner only!", show_alert=True); return
    t = int(cq.data.split(":")[-1])
    if t in d.get("admins", []): d["admins"].remove(t); save(d); await cq.answer(f"✅ Removed")
    await admins_menu(cq, state)

# ============ USERS ============
@R.callback_query(F.data == "owner:users:list")
async def owner_users(cq, state):
    d = load()
    if not is_owner(cq.from_user.id, d): await cq.answer("🚫 Owner only!", show_alert=True); return
    text, mk = users_kb(d, "owner", 0)
    try: await cq.message.edit_text(text, reply_markup=mk, parse_mode="HTML")
    except TelegramBadRequest: pass

@R.callback_query(F.data.startswith("owner:users:pg:"))
async def owner_users_pg(cq, state):
    d = load()
    if not is_owner(cq.from_user.id, d): await cq.answer("🚫 Owner only!", show_alert=True); return
    page = int(cq.data.split(":")[-1]); text, mk = users_kb(d, "owner", page)
    try: await cq.message.edit_text(text, reply_markup=mk, parse_mode="HTML")
    except TelegramBadRequest: pass

@R.callback_query(F.data == "admin:users:list")
async def admin_users(cq, state):
    d = load()
    if not is_admin(cq.from_user.id, d): await cq.answer("🚫 Admin!", show_alert=True); return
    text, mk = users_kb(d, "admin", 0)
    try: await cq.message.edit_text(text, reply_markup=mk, parse_mode="HTML")
    except TelegramBadRequest: pass

@R.callback_query(F.data.startswith("admin:users:pg:"))
async def admin_users_pg(cq, state):
    d = load()
    if not is_admin(cq.from_user.id, d): await cq.answer("🚫 Admin!", show_alert=True); return
    page = int(cq.data.split(":")[-1]); text, mk = users_kb(d, "admin", page)
    try: await cq.message.edit_text(text, reply_markup=mk, parse_mode="HTML")
    except TelegramBadRequest: pass

# ============ BAN ============
@R.callback_query(F.data.in_({"owner:ban","admin:ban"}))
async def ban_start(cq, state):
    d = load()
    if not is_admin(cq.from_user.id, d): await cq.answer("🚫 Admin!", show_alert=True); return
    prefix = "owner" if cq.data.startswith("owner") else "admin"
    await state.set_state(S.ban_user)
    await cq.message.edit_text(f"{em(EMOJI_CROSS,'🚫')} <b>Ban User</b>\n\nUser ID:",
        reply_markup=kb([(sc("cancel"), f"{prefix}:home")]), parse_mode="HTML")

@R.message(S.ban_user)
async def ban_done(msg, state):
    d = load()
    if not is_admin(msg.from_user.id, d): await state.clear(); return
    try: uid = int(msg.text.strip())
    except: await msg.answer(f"{em(EMOJI_CROSS,'❌')} Valid ID"); return
    if is_owner(uid, d): await msg.answer(f"{em(EMOJI_CROSS,'❌')} Cannot ban owner!"); await state.clear(); return
    d.setdefault("banned", [])
    if uid not in d["banned"]: d["banned"].append(uid); save(d)
    await state.clear()
    await msg.answer(f"{em(EMOJI_CHECK,'✅')} Banned: <code>{uid}</code>", reply_markup=kb([(sc("back"), "owner:home")]), parse_mode="HTML")

@R.callback_query(F.data.in_({"owner:unban:menu","admin:unban:menu"}))
async def unban_menu(cq, state):
    d = load()
    if not is_admin(cq.from_user.id, d): await cq.answer("🚫 Admin!", show_alert=True); return
    prefix = "owner" if cq.data.startswith("owner") else "admin"
    try: await cq.message.edit_text(f"{em(EMOJI_CHECK,'✅')} <b>Unban</b>\n\nBanned: <b>{len(d.get('banned',[]))}</b>",
        reply_markup=unban_kb(d, prefix), parse_mode="HTML")
    except TelegramBadRequest: pass

@R.callback_query(F.data.regexp(r"^(owner|admin):unban:do:\d+$"))
async def unban_do(cq, state):
    d = load()
    if not is_admin(cq.from_user.id, d): await cq.answer("🚫 Admin!", show_alert=True); return
    t = int(cq.data.split(":")[-1])
    if t in d.get("banned", []): d["banned"].remove(t); save(d); await cq.answer(f"✅ Unbanned", show_alert=True)
    await unban_menu(cq, state)

# ============ BROADCAST ============
@R.callback_query(F.data.in_({"owner:broadcast","admin:broadcast"}))
async def bc_start(cq, state):
    d = load()
    if not is_admin(cq.from_user.id, d): await cq.answer("🚫 Admin!", show_alert=True); return
    prefix = "owner" if cq.data.startswith("owner") else "admin"
    await state.set_state(S.broadcast)
    await cq.message.edit_text(f"{em(EMOJI_BELL,'📢')} <b>Broadcast</b>\n\nMessage:",
        reply_markup=kb([(sc("cancel"), f"{prefix}:home")]), parse_mode="HTML")

@R.message(S.broadcast)
async def bc_done(msg, state):
    d = load()
    if not is_admin(msg.from_user.id, d): await state.clear(); return
    txt = msg.text.strip(); await state.clear()
    await msg.answer(f"{em(EMOJI_ROCKET,'🚀')} Broadcasting to {len(d.get('users',{}))}...")
    ok = fail = 0
    for uid_str in d.get("users", {}):
        try: await msg.bot.send_message(int(uid_str), txt, parse_mode="HTML"); ok += 1
        except: fail += 1
        await asyncio.sleep(0.05)
    await msg.answer(f"{em(EMOJI_CHECK,'✅')} Done\n📤 {ok} | ❌ {fail}", reply_markup=kb([(sc("back"), "owner:home")]), parse_mode="HTML")

# ============ STATS ============
@R.callback_query(F.data.in_({"owner:stats","admin:stats"}))
async def stats_view(cq, state):
    d = load()
    if not is_admin(cq.from_user.id, d): await cq.answer("🚫 Admin!", show_alert=True); return
    prefix = "owner" if cq.data.startswith("owner") else "admin"
    try: await cq.message.edit_text(api_stats_text(d), reply_markup=kb([(sc("back"), f"{prefix}:home")]), parse_mode="HTML")
    except TelegramBadRequest: pass

@R.callback_query(F.data == "owner:activity")
async def activity(cq, state):
    d = load()
    if not is_owner(cq.from_user.id, d): await cq.answer("🚫 Owner!", show_alert=True); return
    logs = d.get("activity_log", [])[-15:]
    if not logs:
        try: await cq.message.edit_text(f"{em(EMOJI_GEAR,'📜')} Empty", reply_markup=kb([(sc("back"), "owner:home")]), parse_mode="HTML")
        except: pass
        return
    lines = [f"{em(EMOJI_GEAR,'📜')} <b>Last 15</b>\n"]
    for e in reversed(logs):
        lines.append(f"• <b>{e.get('action','?')}</b> — {e.get('uid','?')} — {fmt_time(e.get('timestamp',0))}\n  <i>{e.get('details','')[:60]}</i>")
    try: await cq.message.edit_text("\n".join(lines), reply_markup=kb([(sc("back"), "owner:home")]), parse_mode="HTML")
    except: pass

# ============ PRICING ============
@R.callback_query(F.data == "owner:pricing:menu")
async def pricing_menu(cq, state):
    d = load()
    if not is_owner(cq.from_user.id, d): await cq.answer("🚫 Owner!", show_alert=True); return
    plans = d.get("pricing", {}).get("plans", [])
    lines = [f"{em(EMOJI_MONEY,'💳')} <b>Pricing</b>\n"]
    if not plans: lines.append("<i>No plans</i>")
    for i, p in enumerate(plans, 1):
        lines.append(f"{i}. <b>{p.get('name','?')}</b> — {p.get('credits',0)} cr — ₹{p.get('price',0)}")
    rows = [[btn("ᴀᴅᴅ ᴘʟᴀɴ","owner:pricing:add",EMOJI_CHECK,"➕")]]
    for i in range(len(plans)): rows.append([btn(f"ᴅᴇʟ #{i+1}",f"owner:pricing:del:{i}",EMOJI_CROSS,"🗑")])
    rows.append([btn("ʙᴀᴄᴋ","owner:home",EMOJI_GEAR,"🔙")])
    try: await cq.message.edit_text("\n".join(lines), reply_markup=InlineKeyboardMarkup(inline_keyboard=rows), parse_mode="HTML")
    except: pass

@R.callback_query(F.data == "owner:pricing:add")
async def pricing_add(cq, state):
    await state.set_state(S.add_plan_name)
    await cq.message.edit_text(f"💳 <b>Plan 1/4</b>\n\nName:", reply_markup=kb([(sc("cancel"), "owner:pricing:menu")]), parse_mode="HTML")

@R.message(S.add_plan_name)
async def p_name(msg, state):
    await state.update_data(plan_name=msg.text.strip()); await state.set_state(S.add_plan_price)
    await msg.answer(f"💳 <b>Plan 2/4</b>\n\nPrice (₹):")

@R.message(S.add_plan_price)
async def p_price(msg, state):
    try: p = float(msg.text.strip())
    except: await msg.answer("❌ Number:"); return
    await state.update_data(plan_price=p); await state.set_state(S.add_plan_credits)
    await msg.answer(f"💳 <b>Plan 3/4</b>\n\nCredits:")

@R.message(S.add_plan_credits)
async def p_credits(msg, state):
    try: c = int(msg.text.strip())
    except: await msg.answer("❌ Number:"); return
    await state.update_data(plan_credits=c); await state.set_state(S.add_plan_link)
    await msg.answer(f"💳 <b>Plan 4/4</b>\n\nPayment link (or /skip):")

@R.message(S.add_plan_link)
async def p_link(msg, state):
    fsmd = await state.get_data()
    link = "" if msg.text.strip().lower() == "/skip" else msg.text.strip()
    d = load()
    d.setdefault("pricing", {}).setdefault("plans", []).append({
        "name":fsmd.get("plan_name","Plan"),"price":fsmd.get("plan_price",0),
        "credits":fsmd.get("plan_credits",0),"link":link})
    save(d); await state.clear()
    await msg.answer(f"✅ Added!", reply_markup=kb([(sc("back"), "owner:pricing:menu")]), parse_mode="HTML")

@R.callback_query(F.data.startswith("owner:pricing:del:"))
async def pricing_del(cq, state):
    d = load()
    if not is_owner(cq.from_user.id, d): await cq.answer("🚫 Owner!", show_alert=True); return
    idx = int(cq.data.split(":")[-1]); plans = d.get("pricing", {}).get("plans", [])
    if 0 <= idx < len(plans): plans.pop(idx); save(d); await cq.answer("🗑")
    await pricing_menu(cq, state)

# ============ REDEEM ============
@R.callback_query(F.data == "owner:redeem:menu")
async def redeem_menu(cq, state):
    d = load()
    if not is_owner(cq.from_user.id, d): await cq.answer("🚫 Owner!", show_alert=True); return
    codes = d.get("redeem_codes", {})
    lines = [f"{em(EMOJI_GIFT,'🎁')} <b>Redeem</b>\n\nTotal: <b>{len(codes)}</b>\n"]
    for code, info in list(codes.items())[:10]:
        lines.append(f"• <code>{code}</code> — {info.get('credits',0)} cr × {info.get('uses_left',0)}")
    rows = [[btn("ɢᴇɴ ᴄᴏᴅᴇ","owner:redeem:gen",EMOJI_CHECK,"➕")],
            [btn("ʙᴀᴄᴋ","owner:home",EMOJI_GEAR,"🔙")]]
    try: await cq.message.edit_text("\n".join(lines), reply_markup=InlineKeyboardMarkup(inline_keyboard=rows), parse_mode="HTML")
    except: pass

@R.callback_query(F.data == "owner:redeem:gen")
async def redeem_gen(cq, state):
    await state.set_state(S.gen_redeem_credits)
    await cq.message.edit_text(f"🎁 <b>1/2</b>\n\nCredits per use:", reply_markup=kb([(sc("cancel"), "owner:redeem:menu")]), parse_mode="HTML")

@R.message(S.gen_redeem_credits)
async def r_credits(msg, state):
    try: c = int(msg.text.strip())
    except: await msg.answer("❌ Number:"); return
    await state.update_data(redeem_credits=c); await state.set_state(S.gen_redeem_uses)
    await msg.answer(f"🎁 <b>2/2</b>\n\nMax uses:")

@R.message(S.gen_redeem_uses)
async def r_uses(msg, state):
    try: u = int(msg.text.strip())
    except: await msg.answer("❌ Number:"); return
    fsmd = await state.get_data(); credits = fsmd.get("redeem_credits", 1)
    code = "GIFT" + "".join(random.choices(string.ascii_uppercase + string.digits, k=8))
    d = load()
    d.setdefault("redeem_codes", {})[code] = {"credits":credits,"uses_left":u,"total_uses":u,
        "created_by":msg.from_user.id,"created_at":int(time.time())}
    save(d); await state.clear()
    await msg.answer(f"{em(EMOJI_GIFT,'🎁')} <b>Code Generated!</b>\n\n<code>{code}</code>\n💰 {credits} cr × {u} uses",
        reply_markup=kb([(sc("back"), "owner:redeem:menu")]), parse_mode="HTML")

# ============ CREDITS ============
@R.callback_query(F.data == "owner:credits:add")
async def credits_add(cq, state):
    d = load()
    if not is_owner(cq.from_user.id, d): await cq.answer("🚫 Owner!", show_alert=True); return
    await state.set_state(S.add_credits_uid)
    await cq.message.edit_text(f"{em(EMOJI_MONEY,'💰')} <b>Add Credits 1/2</b>\n\nUser ID:",
        reply_markup=kb([(sc("cancel"), "owner:home")]), parse_mode="HTML")

@R.message(S.add_credits_uid)
async def ca_uid(msg, state):
    d = load()
    if not is_owner(msg.from_user.id, d): await state.clear(); return
    try: t = int(msg.text.strip())
    except: await msg.answer(f"{em(EMOJI_CROSS,'❌')} Valid ID"); return
    if str(t) not in d.get("users", {}): await msg.answer(f"{em(EMOJI_CROSS,'❌')} Not found"); return
    await state.update_data(target_uid=t); await state.set_state(S.add_credits_amount)
    await msg.answer(f"{em(EMOJI_MONEY,'💰')} <b>2/2</b>\n\nUser: <code>{t}</code>\nCurrent: <b>{get_credits(t, d)}</b>\n\nAmount?")

@R.message(S.add_credits_amount)
async def ca_amt(msg, state):
    d = load()
    if not is_owner(msg.from_user.id, d): await state.clear(); return
    try:
        amt = int(msg.text.strip())
        if amt <= 0: raise ValueError
    except: await msg.answer(f"{em(EMOJI_CROSS,'❌')} Positive number"); return
    fsmd = await state.get_data(); t = fsmd.get("target_uid")
    add_credits(t, amt, d); save(d); await state.clear()
    await msg.answer(f"{em(EMOJI_CHECK,'✅')} Added!\nUser: <code>{t}</code>\n+{amt}\nNew: <b>{get_credits(t, d)}</b>",
        reply_markup=kb([(sc("back"), "owner:home")]), parse_mode="HTML")
    try: await msg.bot.send_message(t, f"{em(EMOJI_GIFT,'🎉')} +{amt} credits!\nBalance: {get_credits(t, d)}", parse_mode="HTML")
    except: pass

@R.callback_query(F.data == "owner:credits:deduct")
async def credits_ded(cq, state):
    d = load()
    if not is_owner(cq.from_user.id, d): await cq.answer("🚫 Owner!", show_alert=True); return
    await state.set_state(S.deduct_credits_uid)
    await cq.message.edit_text(f"{em(EMOJI_MONEY,'💰')} <b>Deduct 1/2</b>\n\nUser ID:",
        reply_markup=kb([(sc("cancel"), "owner:home")]), parse_mode="HTML")

@R.message(S.deduct_credits_uid)
async def cd_uid(msg, state):
    d = load()
    if not is_owner(msg.from_user.id, d): await state.clear(); return
    try: t = int(msg.text.strip())
    except: await msg.answer(f"{em(EMOJI_CROSS,'❌')} Valid ID"); return
    if str(t) not in d.get("users", {}): await msg.answer(f"{em(EMOJI_CROSS,'❌')} Not found"); return
    await state.update_data(target_uid=t); await state.set_state(S.deduct_credits_amount)
    await msg.answer(f"{em(EMOJI_MONEY,'💰')} <b>2/2</b>\n\nUser: <code>{t}</code>\nCurrent: <b>{get_credits(t, d)}</b>\n\nDeduct?")

@R.message(S.deduct_credits_amount)
async def cd_amt(msg, state):
    d = load()
    if not is_owner(msg.from_user.id, d): await state.clear(); return
    try:
        amt = int(msg.text.strip())
        if amt <= 0: raise ValueError
    except: await msg.answer(f"{em(EMOJI_CROSS,'❌')} Positive number"); return
    fsmd = await state.get_data(); t = fsmd.get("target_uid")
    cur = get_credits(t, d); actual = min(amt, cur)
    if actual <= 0: await msg.answer(f"{em(EMOJI_CROSS,'❌')} No credits"); await state.clear(); return
    deduct_credits(t, actual, d); save(d); await state.clear()
    await msg.answer(f"{em(EMOJI_CHECK,'✅')} Deducted!\n-{actual}\nNew: <b>{get_credits(t, d)}</b>",
        reply_markup=kb([(sc("back"), "owner:home")]), parse_mode="HTML")

# ============ ADD/DEDUCT ALL ============
@R.callback_query(F.data == "owner:add_all_credits")
async def add_all(cq, state):
    d = load()
    if not is_owner(cq.from_user.id, d): await cq.answer("🚫 Owner!", show_alert=True); return
    await state.set_state(S.add_all_credits_amount)
    await cq.message.edit_text(f"{em(EMOJI_MONEY,'💰')} <b>Add ALL</b>\n\nCredits per user:", reply_markup=kb([(sc("cancel"), "owner:home")]), parse_mode="HTML")

@R.message(S.add_all_credits_amount)
async def add_all_done(msg, state):
    d = load()
    if not is_owner(msg.from_user.id, d): await state.clear(); return
    try:
        amt = int(msg.text.strip())
        if amt <= 0: raise ValueError
    except: await msg.answer(f"{em(EMOJI_CROSS,'❌')} Positive"); return
    await state.clear()
    users = d.get("users", {})
    if not users: await msg.answer(f"{em(EMOJI_CROSS,'❌')} No users"); return
    for uid_str in users: add_credits(int(uid_str), amt, d)
    save(d)
    ok = 0
    for uid_str in users:
        try: await msg.bot.send_message(int(uid_str), f"{em(EMOJI_GIFT,'🎉')} +{amt} credits!", parse_mode="HTML"); ok += 1; await asyncio.sleep(0.05)
        except: pass
    await msg.answer(f"{em(EMOJI_CHECK,'✅')} Added {amt} to {len(users)} users. Notified: {ok}",
        reply_markup=kb([(sc("back"), "owner:home")]), parse_mode="HTML")

@R.callback_query(F.data == "owner:deduct_all_credits")
async def ded_all(cq, state):
    d = load()
    if not is_owner(cq.from_user.id, d): await cq.answer("🚫 Owner!", show_alert=True); return
    await state.set_state(S.deduct_all_credits_amount)
    await cq.message.edit_text(f"{em(EMOJI_MONEY,'💰')} <b>Deduct ALL</b>\n\nCredits per user:", reply_markup=kb([(sc("cancel"), "owner:home")]), parse_mode="HTML")

@R.message(S.deduct_all_credits_amount)
async def ded_all_done(msg, state):
    d = load()
    if not is_owner(msg.from_user.id, d): await state.clear(); return
    try:
        amt = int(msg.text.strip())
        if amt <= 0: raise ValueError
    except: await msg.answer(f"{em(EMOJI_CROSS,'❌')} Positive"); return
    await state.clear()
    users = d.get("users", {}); owners = d.get("owners", [MAIN_OWNER]); admins = d.get("admins", [])
    n = 0; total = 0
    for uid_str, ud in users.items():
        uid = int(uid_str)
        if uid in owners or uid in admins: continue
        cur = ud.get("credits", 0)
        if cur > 0:
            actual = min(amt, cur)
            ud["credits"] = cur - actual; n += 1; total += actual
    save(d)
    await msg.answer(f"{em(EMOJI_CHECK,'✅')} Deducted {total} from {n} users",
        reply_markup=kb([(sc("back"), "owner:home")]), parse_mode="HTML")

# ============ FORCE JOIN ============
@R.callback_query(F.data == "owner:fj:menu")
async def fj_menu(cq, state):
    d = load()
    if not is_owner(cq.from_user.id, d): await cq.answer("🚫 Owner!", show_alert=True); return
    fj = d.get("force_join", {})
    st = "🟢 ON" if fj.get("enabled") else "🔴 OFF"
    lines = [f"{em(EMOJI_BELL,'📢')} <b>Force Join</b>\n\nStatus: {st}\n"]
    for ch in fj.get("channels", []): lines.append(f"• {ch.get('title','Ch')} — <code>{ch.get('id')}</code>")
    rows = [[btn("ᴛᴏɢɢʟᴇ","owner:fj:toggle",EMOJI_GEAR,"🔁")],
            [btn("ᴀᴅᴅ ᴄʜᴀɴɴᴇʟ","owner:fj:add",EMOJI_CHECK,"➕")],
            [btn("ʙᴀᴄᴋ","owner:home",EMOJI_GEAR,"🔙")]]
    try: await cq.message.edit_text("\n".join(lines), reply_markup=InlineKeyboardMarkup(inline_keyboard=rows), parse_mode="HTML")
    except: pass

@R.callback_query(F.data == "owner:fj:toggle")
async def fj_toggle(cq, state):
    d = load()
    if not is_owner(cq.from_user.id, d): await cq.answer("🚫 Owner!", show_alert=True); return
    fj = d.setdefault("force_join", {"enabled":False,"channels":[]})
    fj["enabled"] = not fj.get("enabled", False); save(d)
    await cq.answer(f"{'✅ Enabled' if fj['enabled'] else '❌ Disabled'}")
    await fj_menu(cq, state)

@R.callback_query(F.data == "owner:fj:add")
async def fj_add(cq, state):
    await state.set_state(S.fj_add_channel)
    await cq.message.edit_text(f"{em(EMOJI_BELL,'📢')} <b>Add Channel 1/2</b>\n\nChannel ID (-100...):",
        reply_markup=kb([(sc("cancel"), "owner:fj:menu")]), parse_mode="HTML")

@R.message(S.fj_add_channel)
async def fj_ch(msg, state):
    try: ch = int(msg.text.strip())
    except: await msg.answer(f"{em(EMOJI_CROSS,'❌')} Valid ID"); return
    await state.update_data(fj_ch=ch); await state.set_state(S.fj_add_link)
    await msg.answer(f"{em(EMOJI_BELL,'📢')} <b>2/2</b>\n\nLink (t.me/...):")

@R.message(S.fj_add_link)
async def fj_lnk(msg, state):
    link = msg.text.strip(); fsmd = await state.get_data(); d = load()
    d.setdefault("force_join", {"enabled":False,"channels":[]})
    d["force_join"].setdefault("channels", []).append({"id":fsmd.get("fj_ch"),"title":f"Ch {len(d['force_join']['channels'])+1}",
        "link":link,"required":True})
    save(d); await state.clear()
    await msg.answer(f"{em(EMOJI_CHECK,'✅')} Added!", reply_markup=kb([(sc("back"), "owner:fj:menu")]), parse_mode="HTML")

# ============ SETTINGS / HISTORY / PROTECT / TRACK ============
@R.callback_query(F.data == "owner:settings")
async def settings(cq, state):
    d = load()
    if not is_owner(cq.from_user.id, d): await cq.answer("🚫 Owner!", show_alert=True); return
    s = d.get("settings", {})
    try: await cq.message.edit_text(
        f"{em(EMOJI_GEAR,'⚙️')} <b>Settings</b>\n\n• Ref credits: <b>{s.get('ref_credits',3)}</b>\n• Max owners: <b>{s.get('max_owners',6)}</b>",
        reply_markup=kb([(sc("back"), "owner:home")]), parse_mode="HTML")
    except: pass

@R.callback_query(F.data == "owner:sms_history")
async def sms_hist(cq, state):
    d = load()
    if not is_owner(cq.from_user.id, d): await cq.answer("🚫 Owner!", show_alert=True); return
    hist = d.get("sms_history", {}); total = sum(len(v) for v in hist.values())
    lines = [f"{em(EMOJI_STAR,'📋')} <b>SMS History</b>\n\nTotal: <b>{total}</b>\n"]
    for uid_str, entries in list(hist.items())[:5]:
        if entries:
            last = entries[-1]
            lines.append(f"• <code>{uid_str}</code>: {len(entries)} (last: {fmt_time(last.get('timestamp',0))})")
    try: await cq.message.edit_text("\n".join(lines), reply_markup=kb([(sc("back"), "owner:home")]), parse_mode="HTML")
    except: pass

@R.callback_query(F.data == "owner:protect")
async def protect_start(cq, state):
    d = load()
    if not is_owner(cq.from_user.id, d): await cq.answer("🚫 Owner!", show_alert=True); return
    await state.set_state(S.protect_number)
    await cq.message.edit_text(f"{em(EMOJI_LOCK,'🔒')} <b>Protect Number</b>\n\nNumber:", reply_markup=kb([(sc("cancel"), "owner:home")]), parse_mode="HTML")

@R.message(S.protect_number)
async def protect_done(msg, state):
    d = load()
    if not is_owner(msg.from_user.id, d): await state.clear(); return
    n = msg.text.strip()
    if not n.replace("+","").replace(" ","").isdigit() or len(n) < 7:
        await msg.answer(f"{em(EMOJI_CROSS,'❌')} Invalid"); return
    PROTECTED_NUMBERS[n] = msg.from_user.id; d["protected_numbers"] = PROTECTED_NUMBERS; save(d); await state.clear()
    await msg.answer(f"{em(EMOJI_LOCK,'🔒')} Protected: <code>{n}</code>", reply_markup=kb([(sc("back"), "owner:home")]), parse_mode="HTML")

@R.callback_query(F.data == "owner:protected_list")
async def protected_list(cq, state):
    d = load(); uid = cq.from_user.id
    if not is_admin(uid, d): await cq.answer("🚫", show_alert=True); return
    protected = d.get("protected_numbers", {})
    if not protected:
        try: await cq.message.edit_text(f"{em(EMOJI_LOCK,'🔐')} <b>Protected</b>\n\n❌ None",
            reply_markup=kb([(sc("back"), "owner:home")]), parse_mode="HTML")
        except: pass
        return
    lines = [f"{em(EMOJI_LOCK,'🔐')} <b>Protected</b>\n"]
    io = is_owner(uid, d) or is_main_owner(uid)
    for n, p in protected.items():
        disp = n if io else mask_num(n)
        lines.append(f"📞 <code>{disp}</code> — by <code>{p}</code>")
    rows = []
    if io: rows.append([btn("ʀᴇᴍᴏᴠᴇ","owner:protected_remove",EMOJI_CROSS,"🗑")])
    rows.append([btn("ʙᴀᴄᴋ","owner:home",EMOJI_GEAR,"🔙")])
    try: await cq.message.edit_text("\n".join(lines), reply_markup=InlineKeyboardMarkup(inline_keyboard=rows), parse_mode="HTML")
    except: pass

@R.callback_query(F.data == "owner:protected_remove")
async def protected_remove(cq, state):
    d = load()
    if not is_owner(cq.from_user.id, d): await cq.answer("🚫", show_alert=True); return
    protected = d.get("protected_numbers", {})
    rows = [[btn(n, f"owner:protected_del:{n}", EMOJI_CROSS, "🗑")] for n in protected]
    rows.append([btn("ʙᴀᴄᴋ","owner:protected_list",EMOJI_GEAR,"🔙")])
    try: await cq.message.edit_text(f"🗑 <b>Remove Protection</b>", reply_markup=InlineKeyboardMarkup(inline_keyboard=rows), parse_mode="HTML")
    except: pass

@R.callback_query(F.data.startswith("owner:protected_del:"))
async def protected_del(cq, state):
    d = load()
    if not is_owner(cq.from_user.id, d): await cq.answer("🚫", show_alert=True); return
    n = cq.data.split("owner:protected_del:", 1)[1]
    if n in d.get("protected_numbers", {}):
        del d["protected_numbers"][n]; save(d)
        global PROTECTED_NUMBERS
        PROTECTED_NUMBERS = d["protected_numbers"]
        await cq.answer(f"✅ Removed", show_alert=True)
    await protected_list(cq, state)

@R.callback_query(F.data == "owner:track")
async def track_start(cq, state):
    d = load()
    if not is_owner(cq.from_user.id, d): await cq.answer("🚫", show_alert=True); return
    await state.set_state(S.track_number)
    await cq.message.edit_text(f"{em(EMOJI_STAR,'📊')} <b>Track Number</b>\n\nNumber:", reply_markup=kb([(sc("cancel"), "owner:home")]), parse_mode="HTML")

@R.message(S.track_number)
async def track_done(msg, state):
    d = load()
    if not is_owner(msg.from_user.id, d): await state.clear(); return
    n = msg.text.strip()
    if not n.replace("+","").replace(" ","").isdigit() or len(n) < 7:
        await msg.answer(f"{em(EMOJI_CROSS,'❌')} Invalid"); return
    await state.clear()
    hist = d.get("sms_history", {}); senders = []
    for uid_str, hl in hist.items():
        for e in hl:
            if e.get("number") == n:
                ud = d.get("users", {}).get(uid_str, {})
                senders.append({"uid":int(uid_str),"name":ud.get("name","?"),"ts":e.get("timestamp",0)})
                break
    if not senders:
        await msg.answer(f"{em(EMOJI_CROSS,'❌')} No records for {n}", reply_markup=kb([(sc("back"), "owner:home")]), parse_mode="HTML"); return
    lines = [f"📞 <code>{n}</code>\n"]
    for s in senders: lines.append(f"• <code>{s['uid']}</code> — {s['name'][:20]} — {fmt_time(s['ts'])}")
    await msg.answer("\n".join(lines), reply_markup=kb([(sc("back"), "owner:home")]), parse_mode="HTML")

# ============ USER HELPERS ============
@R.callback_query(F.data == "user:transfer")
async def transfer_start(cq, state):
    d = load(); uid = cq.from_user.id
    if is_banned(uid, d): await cq.answer("🚫 Banned!", show_alert=True); return
    if not can_use(uid, d): await cq.answer("⛔ No access!", show_alert=True); return
    cur = get_credits(uid, d)
    if cur < 2: await cq.answer("❌ Min 2 credits!", show_alert=True); return
    await state.set_state(S.transfer_credits_uid)
    await cq.message.edit_text(f"{em(EMOJI_MONEY,'💸')} <b>Transfer</b>\n\n💰 Your: <b>{cur}</b>\n⚠️ Half only!\n\n<b>1/2</b> — Target User ID:",
        reply_markup=kb([(sc("cancel"), "user:home")]), parse_mode="HTML")

@R.message(S.transfer_credits_uid)
async def t_uid(msg, state):
    d = load(); uid = msg.from_user.id
    try: t = int(msg.text.strip())
    except: await msg.answer(f"{em(EMOJI_CROSS,'❌')} Valid ID"); return
    if t == uid: await msg.answer(f"{em(EMOJI_CROSS,'❌')} Self!"); return
    if str(t) not in d.get("users", {}): await msg.answer(f"{em(EMOJI_CROSS,'❌')} Not found"); return
    cur = get_credits(uid, d)
    if cur < 2: await msg.answer(f"{em(EMOJI_CROSS,'❌')} Min 2!"); return
    await state.update_data(target_uid=t); await state.set_state(S.transfer_credits_amount)
    half = cur // 2
    await msg.answer(f"{em(EMOJI_MONEY,'💸')} <b>2/2</b>\n\nTarget: <code>{t}</code>\nYour: <b>{cur}</b>\nMax (half): <b>{half}</b>\n\nAmount?")

@R.message(S.transfer_credits_amount)
async def t_amt(msg, state):
    d = load(); uid = msg.from_user.id
    try:
        amt = int(msg.text.strip())
        if amt <= 0: raise ValueError
    except: await msg.answer(f"{em(EMOJI_CROSS,'❌')} Positive"); return
    fsmd = await state.get_data(); t = fsmd.get("target_uid")
    cur = get_credits(uid, d); mx = cur // 2
    if amt > mx: await msg.answer(f"{em(EMOJI_CROSS,'❌')} Max {mx}!"); return
    if not deduct_credits(uid, amt, d): await msg.answer(f"{em(EMOJI_CROSS,'❌')} Fail"); return
    add_credits(t, amt, d); save(d); await state.clear()
    try: await msg.bot.send_message(t, f"{em(EMOJI_MONEY,'💸')} +{amt} credits from <code>{uid}</code>", parse_mode="HTML")
    except: pass
    await msg.answer(f"{em(EMOJI_CHECK,'✅')} Sent!\n<code>{t}</code>\n+{amt}\nYour: <b>{get_credits(uid, d)}</b>",
        reply_markup=kb([(sc("home"), "user:home")]), parse_mode="HTML")

@R.callback_query(F.data == "user:info")
async def user_info(cq, state):
    try: await cq.message.edit_text(
        f"{em(EMOJI_GEAR,'ℹ️')} <b>Bot Info</b>\n\nVersion: <b>{_VERSION}</b>\nOwner: <b>{SUPER_ADMIN_NAME}</b>\n🔗 {SUPER_ADMIN_LINK}\n\n⚠️ Scanning only on Refresh.",
        reply_markup=kb([(sc("back"), "user:home")]), parse_mode="HTML")
    except: pass

@R.callback_query(F.data == "user:redeem")
async def user_redeem(cq, state):
    d = load()
    if is_banned(cq.from_user.id, d): await cq.answer("🚫", show_alert=True); return
    await state.set_state(S.redeem_code)
    await cq.message.edit_text(f"{em(EMOJI_GIFT,'🎁')} <b>Redeem Code</b>\n\nCode:", reply_markup=kb([(sc("cancel"), "user:home")]), parse_mode="HTML")

@R.message(S.redeem_code)
async def user_redeem_done(msg, state):
    code = msg.text.strip().upper(); d = load(); codes = d.get("redeem_codes", {})
    if code not in codes: await msg.answer(f"{em(EMOJI_CROSS,'❌')} Invalid"); return
    info = codes[code]
    if info.get("uses_left", 0) <= 0: await msg.answer(f"{em(EMOJI_CROSS,'❌')} Expired"); return
    add_credits(msg.from_user.id, info["credits"], d)
    info["uses_left"] -= 1
    if info["uses_left"] <= 0: del codes[code]
    save(d); await state.clear()
    await msg.answer(f"{em(EMOJI_GIFT,'🎉')} +{info['credits']} credits!\nBalance: <b>{get_credits(msg.from_user.id, d)}</b>",
        reply_markup=kb([(sc("home"), "user:home")]), parse_mode="HTML")

@R.callback_query(F.data == "user:refer")
async def user_refer(cq, state):
    d = load(); uid = cq.from_user.id
    code = gen_ref_code(uid, d); save(d)
    try:
        bi = await cq.bot.get_me(); link = f"https://t.me/{bi.username}?start={code}"
    except: link = f"start={code}"
    try: await cq.message.edit_text(
        f"{em(EMOJI_STAR,'👥')} <b>Refer & Earn</b>\n\n🎁 Code: <code>{code}</code>\n🔗 Link:\n<code>{link}</code>\n\n💰 +{d.get('settings',{}).get('ref_credits',3)} credits per referral!",
        reply_markup=kb([(sc("back"), "user:home")]), parse_mode="HTML")
    except: pass

@R.callback_query(F.data == "user:credits")
async def user_credits(cq, state):
    d = load(); ud = d["users"].get(str(cq.from_user.id), {})
    try: await cq.message.edit_text(f"{em(EMOJI_MONEY,'💰')} <b>Credits</b>\n\n💳 Balance: <b>{ud.get('credits',0)}</b>\n🔢 Uses: <b>{ud.get('uses',0)}</b>",
        reply_markup=kb([(sc("back"), "user:home")]), parse_mode="HTML")
    except: pass

@R.callback_query(F.data == "user:stats")
async def user_stats(cq, state):
    d = load(); ud = d["users"].get(str(cq.from_user.id), {})
    try: await cq.message.edit_text(f"{em(EMOJI_STAR,'📊')} <b>Stats</b>\n\n💰 {ud.get('credits',0)}\n🔢 {ud.get('uses',0)}\n📞 {fmt_time(ud.get('joined_at',0))}",
        reply_markup=kb([(sc("back"), "user:home")]), parse_mode="HTML")
    except: pass

@R.callback_query(F.data == "user:sms_history")
async def user_sms_hist(cq, state):
    d = load(); hl = d.get("sms_history", {}).get(str(cq.from_user.id), [])
    if not hl:
        try: await cq.message.edit_text(f"{em(EMOJI_STAR,'📜')} <b>SMS History</b>\n\n❌ None",
            reply_markup=kb([(sc("back"), "user:home")]), parse_mode="HTML")
        except: pass
        return
    lines = [f"{em(EMOJI_STAR,'📜')} <b>Last 10</b>\n"]
    for h in hl[-10:]: lines.append(f"• <code>{h.get('number','?')}</code> — {h.get('status','?')} — {fmt_time(h.get('timestamp',0))}")
    try: await cq.message.edit_text("\n".join(lines), reply_markup=kb([(sc("back"), "user:home")]), parse_mode="HTML")
    except: pass

@R.callback_query(F.data == "user:pricing")
async def user_pricing(cq, state):
    d = load(); plans = d.get("pricing", {}).get("plans", [])
    if not plans:
        try: await cq.message.edit_text(f"{em(EMOJI_MONEY,'💰')} <b>Plans</b>\n\n❌ None",
            reply_markup=kb([(sc("back"), "user:home")]), parse_mode="HTML")
        except: pass
        return
    lines = [f"{em(EMOJI_MONEY,'💰')} <b>Pricing</b>\n"]
    rows = []
    for i, p in enumerate(plans, 1):
        lines.append(f"{i}. <b>{p.get('name','?')}</b> — {p.get('credits',0)} cr — ₹{p.get('price',0)}")
        if p.get("link"): rows.append([btn_url(f"ʙᴜʏ {p.get('name','')[:15]}", p["link"], EMOJI_MONEY, "💰")])
    rows.append([btn("ʙᴀᴄᴋ","user:home",EMOJI_GEAR,"🔙")])
    try: await cq.message.edit_text("\n".join(lines), reply_markup=InlineKeyboardMarkup(inline_keyboard=rows), parse_mode="HTML")
    except: pass

@R.callback_query(F.data.in_({"user:home","user:cancel"}))
async def user_home(cq, state):
    await state.clear(); d = load()
    try: await cq.message.edit_text(user_text(cq.from_user.id, d), reply_markup=user_kb(), parse_mode="HTML")
    except: pass

# ============ PROMOTE ============
@R.callback_query(F.data == "admin:promote:menu")
async def promote_menu(cq, state):
    await state.clear(); d = load()
    if not is_admin(cq.from_user.id, d): await cq.answer("🚫 Admin!", show_alert=True); return
    try: await cq.message.edit_text(promote_text(d), reply_markup=promote_kb(), parse_mode="HTML")
    except: pass

@R.callback_query(F.data == "admin:promote:demo")
async def p_demo(cq, state):
    d = load()
    if not is_admin(cq.from_user.id, d): await cq.answer("🚫", show_alert=True); return
    await state.set_state(S.promote_demo)
    await cq.message.edit_text(f"{em(EMOJI_PHONE,'📞')} <b>Demo Number</b>\n\nTest SMS yahan jayega:\n<i>9876543210</i>",
        reply_markup=kb([(sc("cancel"), "admin:promote:menu")]), parse_mode="HTML")

@R.message(S.promote_demo)
async def p_demo_done(msg, state):
    d = load()
    if not is_admin(msg.from_user.id, d): await state.clear(); return
    raw = msg.text.strip().replace("+91","").replace("+","").replace(" ","").replace("-","")
    if not raw.isdigit() or len(raw) != 10 or raw[0] not in "6789":
        await msg.answer(f"{em(EMOJI_CROSS,'❌')} 10 digits, first 6-9"); return
    d.setdefault("promote", {})["demo_number"] = raw; save(d); await state.clear()
    await msg.answer(f"{em(EMOJI_CHECK,'✅')} Demo: <code>{raw}</code>", reply_markup=promote_kb(), parse_mode="HTML")

@R.callback_query(F.data == "admin:promote:msg")
async def p_msg(cq, state):
    d = load()
    if not is_admin(cq.from_user.id, d): await cq.answer("🚫", show_alert=True); return
    await state.set_state(S.promote_msg)
    await cq.message.edit_text(f"{em(EMOJI_STAR,'💬')} <b>Message</b>\n\nType karo (multi-line OK):",
        reply_markup=kb([(sc("cancel"), "admin:promote:menu")]), parse_mode="HTML")

@R.message(S.promote_msg)
async def p_msg_done(msg, state):
    d = load()
    if not is_admin(msg.from_user.id, d): await state.clear(); return
    text = (msg.text or "").strip()
    if not text: await msg.answer(f"{em(EMOJI_CROSS,'❌')} Empty"); return
    d.setdefault("promote", {})["message"] = text; save(d); await state.clear()
    await msg.answer(f"{em(EMOJI_CHECK,'✅')} Saved ({len(text)} chars)", reply_markup=promote_kb(), parse_mode="HTML")

@R.callback_query(F.data == "admin:promote:example")
async def p_ex(cq, state):
    d = load()
    if not is_admin(cq.from_user.id, d): await cq.answer("🚫", show_alert=True); return
    await state.set_state(S.promote_prefix)
    await cq.message.edit_text(f"{em(EMOJI_PHONE,'🔢')} <b>Example Prefix</b>\n\n1-10 digits (6-9 start):\n<i>600175 → random suffix</i>",
        reply_markup=kb([(sc("cancel"), "admin:promote:menu")]), parse_mode="HTML")

@R.message(S.promote_prefix)
async def p_ex_done(msg, state):
    d = load()
    if not is_admin(msg.from_user.id, d): await state.clear(); return
    p = msg.text.strip().replace("+91","").replace("+","").replace(" ","").replace("-","")
    if not p.isdigit() or not (1 <= len(p) <= 10):
        await msg.answer(f"{em(EMOJI_CROSS,'❌')} 1-10 digits"); return
    if p[0] not in "6789": await msg.answer(f"{em(EMOJI_CROSS,'❌')} First 6-9"); return
    sample = gen_promote_num(p)
    d.setdefault("promote", {})["example_prefix"] = p; save(d); await state.clear()
    await msg.answer(f"{em(EMOJI_CHECK,'✅')} Prefix: <code>{p}</code>\nSample: <code>{sample}</code>",
        reply_markup=promote_kb(), parse_mode="HTML")

@R.callback_query(F.data == "admin:promote:amount")
async def p_amt(cq, state):
    d = load()
    if not is_admin(cq.from_user.id, d): await cq.answer("🚫", show_alert=True); return
    await state.set_state(S.promote_amount)
    await cq.message.edit_text(f"{em(EMOJI_STAR,'🔢')} <b>Amount</b>\n\nMax {_PROMOTE_MAX}:",
        reply_markup=kb([(sc("cancel"), "admin:promote:menu")]), parse_mode="HTML")

@R.message(S.promote_amount)
async def p_amt_done(msg, state):
    d = load()
    if not is_admin(msg.from_user.id, d): await state.clear(); return
    try:
        a = int(msg.text.strip())
        if a < 1 or a > _PROMOTE_MAX: raise ValueError
    except: await msg.answer(f"{em(EMOJI_CROSS,'❌')} 1-{_PROMOTE_MAX}"); return
    d.setdefault("promote", {})["amount"] = a; save(d); await state.clear()
    await msg.answer(f"{em(EMOJI_CHECK,'✅')} Amount: <b>{a}</b>", reply_markup=promote_kb(), parse_mode="HTML")

@R.callback_query(F.data == "admin:promote:speed")
async def p_speed(cq, state):
    d = load()
    if not is_admin(cq.from_user.id, d): await cq.answer("🚫", show_alert=True); return
    p = d.get("promote", {}); cur = p.get("speed", SPEED_MEDIUM); amt = p.get("amount", 0)
    def est(sp, a):
        if a <= 0: return "—"
        sec = a * (sp + 0.3)
        return f"~{int(sec)}s" if sec < 60 else f"~{int(sec/60)}m" if sec < 3600 else f"~{sec/3600:.1f}h"
    try: await cq.message.edit_text(
        f"{em(EMOJI_ROCKET,'⚡')} <b>Speed</b>\n\nCurrent: <b>{'FAST' if cur==SPEED_FAST else 'SLOW' if cur==SPEED_SLOW else 'MEDIUM'}</b>\nAmount: <b>{amt}</b>\n\n"
        f"Estimates for {amt} SMS:\n🚀 FAST: {est(SPEED_FAST,amt)}\n⚡ MEDIUM: {est(SPEED_MEDIUM,amt)}\n🐢 SLOW: {est(SPEED_SLOW,amt)}",
        reply_markup=InlineKeyboardMarkup(inline_keyboard=[
            [btn("🚀 ғᴀsᴛ","admin:promote:speed:fast",EMOJI_ROCKET,"🚀")],
            [btn("⚡ ᴍᴇᴅɪᴜᴍ","admin:promote:speed:medium",EMOJI_STAR,"⚡")],
            [btn("🐢 sʟᴏᴡ","admin:promote:speed:slow",EMOJI_PHONE,"🐢")],
            [btn("ʙᴀᴄᴋ","admin:promote:menu",EMOJI_GEAR,"🔙")]]),
        parse_mode="HTML")
    except: pass

@R.callback_query(F.data.startswith("admin:promote:speed:"))
async def p_speed_set(cq, state):
    d = load()
    if not is_admin(cq.from_user.id, d): await cq.answer("🚫", show_alert=True); return
    sk = cq.data.split(":")[-1]
    mp = {"fast":SPEED_FAST,"medium":SPEED_MEDIUM,"slow":SPEED_SLOW}
    if sk not in mp: await cq.answer("❌", show_alert=True); return
    d.setdefault("promote", {})["speed"] = mp[sk]; save(d)
    await cq.answer(f"✅ {'FAST' if sk=='fast' else 'SLOW' if sk=='slow' else 'MEDIUM'}")
    try: await cq.message.edit_text(promote_text(load()), reply_markup=promote_kb(), parse_mode="HTML")
    except: pass

@R.callback_query(F.data == "admin:promote:reset")
async def p_reset(cq, state):
    d = load()
    if not is_admin(cq.from_user.id, d): await cq.answer("🚫", show_alert=True); return
    d["promote"] = {"demo_number":"","message":"","example_prefix":"","amount":0,"speed":SPEED_MEDIUM}
    save(d); await cq.answer("🗑 Reset!", show_alert=True)
    try: await cq.message.edit_text(promote_ode(load()), reply_markup=promote_kb(), parse_mode="HTML")
    except: pass

@R.callback_query(F.data == "admin:promote:test")
async def p_test(cq, state):
    d = load()
    if not is_admin(cq.from_user.id, d): await cq.answer("🚫", show_alert=True); return
    p = d.get("promote", {}); demo = p.get("demo_number",""); msgt = p.get("message","")
    if not demo or not msgt: await cq.answer("❌ Demo + msg set karo!", show_alert=True); return
    devices = get_cached_devices()
    if not devices: await cq.answer("⚠️ Refresh first!", show_alert=True); return
    fb_count = len({dv["fb_id"] for dv in devices})
    await cq.answer(f"🧪 Sending via random device...")
    ok, dev = await send_via_random(demo, msgt, devices, 5)
    if ok and dev:
        await cq.message.answer(
            f"{em(EMOJI_CHECK,'✅')} <b>Test sent!</b>\n\n📞 <code>{demo}</code>\n"
            f"📱 {dev['dev_name']}\n🔥 {dev.get('fb_label','?')[:25]}\n"
            f"🎲 Pool: <b>{len(devices)}</b> devices",
            reply_markup=promote_kb(), parse_mode="HTML")
    else:
        await cq.message.answer(f"{em(EMOJI_CROSS,'❌')} Test failed! Tried 5 devices.",
            reply_markup=promote_kb(), parse_mode="HTML")

@R.callback_query(F.data == "admin:promote:run")
async def p_run(cq, state):
    d = load()
    if not is_admin(cq.from_user.id, d): await cq.answer("🚫", show_alert=True); return
    p = d.get("promote", {})
    if not (p.get("demo_number") and p.get("message") and p.get("example_prefix") and p.get("amount",0) > 0):
        await cq.answer("❌ Complete settings first!", show_alert=True); return
    if not get_cached_devices(): await cq.answer("⚠️ Refresh first!", show_alert=True); return
    await state.clear()
    sp = p.get("speed", SPEED_MEDIUM)
    sp_lbl = "🚀 FAST" if sp == SPEED_FAST else "🐢 SLOW" if sp == SPEED_SLOW else "⚡ MEDIUM"
    try: await cq.message.edit_text(
        f"{em(EMOJI_ROCKET,'🚀')} <b>Start Promote</b>\n\n"
        f"📞 Demo: <code>{p['demo_number']}</code>\n"
        f"🔢 Prefix: <code>{p['example_prefix']}XXXX</code>\n"
        f"🔢 Amount: <b>{p['amount']}</b> SMS\n"
        f"⚡ Speed: <b>{sp_lbl}</b>\n\n<b>Kab?</b>",
        reply_markup=InlineKeyboardMarkup(inline_keyboard=[
            [btn("🚀 ɴᴏᴡ","admin:promote:run_now",EMOJI_ROCKET,"🚀")],
            [btn("⏰ sᴄʜᴇᴅᴜʟᴇ","admin:promote:run_schedule",EMOJI_BELL,"⏰")],
            [btn("ʙᴀᴄᴋ","admin:promote:menu",EMOJI_GEAR,"🔙")]]),
        parse_mode="HTML")
    except: pass

@R.callback_query(F.data == "admin:promote:run_now")
async def p_now(cq, state):
    d = load(); uid = cq.from_user.id
    if not is_admin(uid, d): await cq.answer("🚫", show_alert=True); return
    p = d.get("promote", {})
    if not (p.get("demo_number") and p.get("message") and p.get("example_prefix") and p.get("amount",0) > 0):
        await cq.answer("❌ Complete settings first!", show_alert=True); return
    if not get_cached_devices(): await cq.answer("⚠️ Refresh first!", show_alert=True); return
    if uid in USER_SESSIONS:
        s = USER_SESSIONS[uid]
        if s.task and not s.task.done(): await cq.answer("⚠️ Already running!", show_alert=True); return
    settings = {"demo":p["demo_number"],"message":p["message"],"prefix":p["example_prefix"],
                "amount":p["amount"],"speed":p.get("speed", SPEED_MEDIUM)}
    await cq.answer("🚀 Starting...")
    try:
        progress = await cq.message.edit_text("🧪 <b>Demo test bhej rahe hain...</b>",
                                               reply_markup=stop_kb(), parse_mode="HTML")
    except Exception as e:
        log.error(f"Progress: {e}"); return
    result = await execute_promote(cq.bot, uid, progress, settings)
    cancelled = result.get("cancelled", False)
    icon = "🛑" if cancelled else "❌" if result.get("error") else "✅"
    status = "STOPPED BY YOU" if cancelled else "FAILED" if result.get("error") else "COMPLETE"
    sp = settings.get("speed", SPEED_MEDIUM)
    sp_lbl = "🚀 FAST" if sp == SPEED_FAST else "🐢 SLOW" if sp == SPEED_SLOW else "⚡ MEDIUM"
    try:
        await progress.edit_text(
            f"{icon} <b>Promote {status}</b>\n━━━━━━━━━━━━━━━━━━\n"
            f"📊 ʀᴇsᴜʟᴛ:\n"
            f"  ✅ Sent    : <b>{result.get('sent',0)}</b>\n"
            f"  ❌ Failed  : <b>{result.get('failed',0)}</b>\n"
            f"  📈 Total   : <b>{result.get('sent',0)+result.get('failed',0)}</b> / <b>{settings['amount']+1}</b>\n"
            f"━━━━━━━━━━━━━━━━━━\n"
            f"📞 <code>{result.get('demo',settings['demo'])}</code>\n"
            f"🔢 <code>{result.get('prefix',settings['prefix'])}XXXX</code>\n"
            f"⚡ {sp_lbl}\n"
            f"🎲 Pool: <b>{result.get('pool',0)}</b> devices\n"
            f"📱 Used: <b>{result.get('devices_used',0)}</b>",
            reply_markup=InlineKeyboardMarkup(inline_keyboard=[
                [btn("🔙 ᴘʀᴏᴍᴏᴛᴇ","admin:promote:menu",EMOJI_GEAR,"🔙")]]),
            parse_mode="HTML")
    except Exception as e: log.error(f"Final: {e}")

@R.callback_query(F.data == "admin:promote:run_schedule")
async def p_sched(cq, state):
    d = load()
    if not is_admin(cq.from_user.id, d): await cq.answer("🚫", show_alert=True); return
    p = d.get("promote", {})
    if not (p.get("demo_number") and p.get("message") and p.get("example_prefix") and p.get("amount",0) > 0):
        await cq.answer("❌ Complete settings first!", show_alert=True); return
    if not get_cached_devices(): await cq.answer("⚠️ Refresh first!", show_alert=True); return
    await state.set_state(S.promote_schedule_time)
    now_ist = datetime.now(IST).strftime("%I:%M %p IST")
    await cq.message.edit_text(
        f"{em(EMOJI_BELL,'⏰')} <b>Schedule (IST)</b>\n\n"
        f"Time bhejo:\n"
        f"• <code>12:00 pm</code>\n"
        f"• <code>11:30 am</code>\n"
        f"• <code>23:45</code>\n\n"
        f"<i>Agar time nikal gaya → kal</i>\n<i>Abhi: {now_ist}</i>",
        reply_markup=kb([(sc("cancel"), "admin:promote:menu")]), parse_mode="HTML")

@R.message(S.promote_schedule_time)
async def p_sched_time(msg, state):
    d = load(); uid = msg.from_user.id
    if not is_admin(uid, d): await state.clear(); return
    t_dt = parse_ist(msg.text)
    if not t_dt: await msg.answer(f"{em(EMOJI_CROSS,'❌')} Invalid. Try: <code>12:00 pm</code>, <code>23:45</code>"); return
    p = d.get("promote", {})
    settings = {"demo":p["demo_number"],"message":p["message"],"prefix":p["example_prefix"],
                "amount":p["amount"],"speed":p.get("speed", SPEED_MEDIUM)}
    target_ts = int(t_dt.timestamp())
    d.setdefault("promote_schedules", {})[str(uid)] = {
        "target_ts":target_ts,"settings":settings,"created_at":int(time.time())}
    save(d)
    if uid in PROMOTE_SCHEDULE_TASKS and not PROMOTE_SCHEDULE_TASKS[uid].done():
        PROMOTE_SCHEDULE_TASKS[uid].cancel()
    PROMOTE_SCHEDULE_TASKS[uid] = asyncio.create_task(scheduled_worker(msg.bot, uid, target_ts, settings))
    await state.clear()
    wait = target_ts - int(time.time()); h = wait // 3600; m = (wait % 3600) // 60
    sp = settings.get("speed", SPEED_MEDIUM)
    sp_lbl = "🚀 FAST" if sp == SPEED_FAST else "🐢 SLOW" if sp == SPEED_SLOW else "⚡ MEDIUM"
    await msg.answer(
        f"{em(EMOJI_CHECK,'✅')} <b>Scheduled!</b>\n━━━━━━━━━━━━━━━━━━\n"
        f"⏰ <b>{fmt_ist(t_dt)}</b>\n⌛ In: <b>{h}h {m}m</b>\n"
        f"📞 <code>{settings['demo']}</code>\n"
        f"🔢 <code>{settings['prefix']}XXXX</code>\n"
        f"🔢 Amount: <b>{settings['amount']}</b>\n"
        f"⚡ Speed: <b>{sp_lbl}</b>\n"
        f"━━━━━━━━━━━━━━━━━━\n<i>Bot auto-start karega.</i>",
        reply_markup=promote_kb(), parse_mode="HTML")

@R.callback_query(F.data == "admin:promote:schedules")
async def p_scheds(cq, state):
    d = load()
    if not is_admin(cq.from_user.id, d): await cq.answer("🚫", show_alert=True); return
    scheds = d.get("promote_schedules", {})
    if not scheds:
        try: await cq.message.edit_text(f"{em(EMOJI_BELL,'⏰')} <b>Schedules</b>\n\n❌ None",
            reply_markup=kb([(sc("back"), "admin:promote:menu")]), parse_mode="HTML")
        except: pass
        return
    lines = [f"{em(EMOJI_BELL,'⏰')} <b>Schedules</b>\n"]
    rows = []
    for uid_str, sc_ in scheds.items():
        t_dt = datetime.fromtimestamp(sc_["target_ts"], IST)
        s = sc_.get("settings", {})
        rem = sc_["target_ts"] - int(time.time()); h, m = rem // 3600, (rem % 3600) // 60
        lines.append(f"\n👤 <code>{uid_str}</code>\n  ⏰ {fmt_ist(t_dt)}\n  ⌛ {h}h {m}m\n  🔢 {s.get('amount','?')} SMS")
        rows.append([btn(f"❌ ᴄᴀɴᴄᴇʟ {uid_str}", f"admin:promote:cancel:{uid_str}", EMOJI_CROSS, "❌")])
    rows.append([btn("ʙᴀᴄᴋ","admin:promote:menu",EMOJI_GEAR,"🔙")])
    try: await cq.message.edit_text("\n".join(lines), reply_markup=InlineKeyboardMarkup(inline_keyboard=rows), parse_mode="HTML")
    except: pass

@R.callback_query(F.data.startswith("admin:promote:cancel:"))
async def p_cancel(cq, state):
    d = load()
    if not is_admin(cq.from_user.id, d): await cq.answer("🚫", show_alert=True); return
    tu = cq.data.split(":")[-1]
    try:
        ti = int(tu); t = PROMOTE_SCHEDULE_TASKS.get(ti)
        if t and not t.done(): t.cancel()
    except: pass
    d.get("promote_schedules", {}).pop(tu, None); save(d)
    await cq.answer(f"✅ Cancelled for {tu}", show_alert=True)
    await p_scheds(cq, state)

# ============ NOOP ============
@R.callback_query(F.data == "noop")
async def noop(cq): await cq.answer()

# ============ MAIN ============
async def main():
    keep_alive()
    bot = Bot(token=BOT_TOKEN)
    dp = Dispatcher(storage=MemoryStorage())
    dp.include_router(R)
    dp.shutdown.register(close_http)
    log.info(f"Bot starting — Owner: {MAIN_OWNER}")
    await restore_schedules(bot)
    try:
        await bot.send_message(MAIN_OWNER, f"{em(EMOJI_ROCKET,'🚀')} <b>Bot Started!</b>\n{_VERSION}\nManual scan mode active.", parse_mode="HTML")
    except: pass
    await dp.start_polling(bot)

if __name__ == "__main__":
    asyncio.run(main())ode") == code for u in d.get("users", {}).values()): break
    if k in d.get("users", {}): d["users"][k]["refer_code"] = code
    return code

def process_ref(new_uid, code, d):
    ref_uid = None
    for uid_str, ud in d.get("users", {}).items():
        if ud.get("refer_code") == code: ref_uid = int(uid_str); break
    if not ref_uid: return False, "❌ Invalid code!", None
    if ref_uid == new_uid: return False, "❌ Apna code nahi!", None
    if d["users"].get(str(new_uid), {}).get("referred_by"): return False, "❌ Already referred!", None
    rc = d.get("settings", {}).get("ref_credits", 3)
    add_credits(new_uid, rc, d); add_credits(ref_uid, rc, d)
    d["users"][str(new_uid)]["referred_by"] = ref_uid; save(d)
    return True, f"🎉 +{rc} credits!", ref_uid

# ============ SESSIONS ============
class UserSession:
    __slots__ = ['uid','cancelled','sent','failed','task','start_time','lock','number']
    def __init__(self, uid):
        self.uid=uid; self.cancelled=False; self.sent=0; self.failed=0
        self.task=None; self.start_time=time.time(); self.lock=asyncio.Lock(); self.number=None

USER_SESSIONS = {}; SESSIONS_LOCK = asyncio.Lock()
CACHED_DEVICES = []; LAST_SCAN_TIME = 0
SCAN_STATUS = f"{em(EMOJI_CHECK, '🟢')} ᴍᴀɴᴜᴀʟ ʀᴇғʀᴇsʜ"
FB_DEVICE_COUNTS = {}; PROTECTED_NUMBERS = {}
_FB_ETAGS = {}; _FB_DEVICE_CACHE = {}; PROMOTE_SCHEDULE_TASKS = {}

class S(StatesGroup):
    send_number=State(); send_message=State(); send_speed=State(); send_count=State()
    owner_send_number=State(); owner_send_message=State(); owner_send_speed=State(); owner_send_count=State()
    admin_send_number=State(); admin_send_message=State(); admin_send_speed=State(); admin_send_count=State()
    redeem_code=State(); add_firebase=State(); add_firebase_file=State()
    add_owner=State(); add_admin=State(); ban_user=State(); broadcast=State()
    fj_add_channel=State(); fj_add_link=State()
    add_plan_name=State(); add_plan_price=State(); add_plan_credits=State(); add_plan_link=State()
    add_credits_uid=State(); add_credits_amount=State()
    deduct_credits_uid=State(); deduct_credits_amount=State()
    gen_redeem_credits=State(); gen_redeem_uses=State()
    protect_number=State(); track_number=State()
    transfer_credits_uid=State(); transfer_credits_amount=State()
    add_all_credits_amount=State(); deduct_all_credits_amount=State()
    add_video=State()
    promote_demo=State(); promote_msg=State(); promote_prefix=State(); promote_amount=State()
    promote_schedule_time=State()

# ============ FIREBASE HTTP ============
def _auth(url, sec):
    if not sec: return url
    sep = "&" if "?" in url else "?"
    return f"{url}{sep}auth={sec}"

async def fb_get(base, path, sec=""):
    url = _auth(base.rstrip("/") + path, sec)
    try:
        s = await get_http()
        async with s.get(url) as r:
            if r.status == 200:
                txt = (await r.text()).strip()
                if txt and txt != "null": return json.loads(txt)
    except Exception as e: log.warning(f"fb_get: {e}")
    return {}

async def fb_put(base, path, payload, sec=""):
    url = _auth(base.rstrip("/") + path, sec)
    s = await get_http()
    for attempt in range(3):
        try:
            async with s.put(url, json=payload) as r:
                if 200 <= r.status < 300: return True
        except Exception as e: log.warning(f"fb_put {attempt+1}: {e}")
        await asyncio.sleep(0.4 * (attempt + 1))
    return False

def dev_online(data):
    return any([data.get("isOnline"), data.get("online"), data.get("connected"),
                data.get("status") in ("online","active",True,1)])

async def fetch_fb_devices(fb):
    sec = fb.get("secret", "")
    url = _auth(fb["url"].rstrip("/") + "/clients.json", sec)
    s = await get_http()
    headers = {}
    old_etag = _FB_ETAGS.get(fb["id"])
    if old_etag: headers["If-None-Match"] = old_etag
    try:
        async with s.get(url, headers=headers) as r:
            if r.status == 304: return _FB_DEVICE_CACHE.get(fb["id"], [])
            if r.status != 200: return _FB_DEVICE_CACHE.get(fb["id"], [])
            new_etag = r.headers.get("ETag")
            if new_etag: _FB_ETAGS[fb["id"]] = new_etag
            data = await r.json(content_type=None)
            if not isinstance(data, dict): return []
            out = []
            for dev_id, dev_data in data.items():
                if not isinstance(dev_data, dict) or not dev_online(dev_data): continue
                name = dev_data.get("deviceName") or dev_data.get("name") or dev_id[:16]
                sims = dev_data.get("sims", [])
                out.append({"fb_id":fb["id"],"fb_url":fb["url"],"fb_secret":sec,
                            "fb_label":fb.get("label",fb["url"][:30]),
                            "dev_id":dev_id,"dev_name":name,"sims":sims})
            _FB_DEVICE_CACHE[fb["id"]] = out
            return out
    except Exception as e:
        log.warning(f"fetch_fb: {e}")
        return _FB_DEVICE_CACHE.get(fb["id"], [])

async def get_devices(d, force=False):
    global CACHED_DEVICES, LAST_SCAN_TIME
    if not force: return CACHED_DEVICES
    fbs = d.get("firebases", [])
    if not fbs: CACHED_DEVICES = []; return []
    log.info(f"[SCAN] {len(fbs)} firebases")
    sem = asyncio.Semaphore(6)
    async def one(fb):
        async with sem: return await fetch_fb_devices(fb)
    results = []
    per_fb = await asyncio.gather(*(one(fb) for fb in fbs), return_exceptions=True)
    for devs in per_fb:
        if isinstance(devs, list): results.extend(devs)
    CACHED_DEVICES = results; LAST_SCAN_TIME = time.time()
    for fb in fbs:
        FB_DEVICE_COUNTS[fb["id"]] = {"label":fb.get("label",fb["url"][:30]),
            "online":sum(1 for dv in results if dv["fb_id"] == fb["id"]),
            "last_update":int(time.time())}
    current_ids = {fb["id"] for fb in fbs}
    for dead in [k for k in _FB_ETAGS if k not in current_ids]:
        _FB_ETAGS.pop(dead, None); _FB_DEVICE_CACHE.pop(dead, None)
    log.info(f"[SCAN] {len(results)} online")
    return results

def get_cached_devices(): return CACHED_DEVICES

async def send_sms_dev(fb_url, dev_id, sim, to, msg, sec=""):
    for attempt in range(2):
        try:
            ok = await fb_put(fb_url, f"/clients/{dev_id}/webhookEvent/sendSms.json",
                {"from":sim,"to":to.strip(),"message":msg.strip(),
                 "isSended":False,"timestamp":int(time.time())}, sec)
            if ok: return True
        except Exception as e: log.warning(f"send_sms {attempt+1}: {e}")
        await asyncio.sleep(0.3)
    return False

async def send_via_random(target, message, devices, attempts=3):
    if not devices: return False, None
    tried = set()
    for _ in range(min(attempts, len(devices))):
        avail = [d for d in devices if d["dev_id"] not in tried]
        if not avail: break
        dev = random.choice(avail); tried.add(dev["dev_id"])
        sims = [s.get("simSlotIndex", 0) for s in dev.get("sims", [])] or [0]
        random.shuffle(sims)
        for sim in sims:
            ok = await send_sms_dev(dev["fb_url"], dev["dev_id"], sim, target, message, dev.get("fb_secret", ""))
            if ok: return True, dev
    return False, None

async def send_fire_effect(bot, chat_id):
    try:
        s = await get_http()
        url = f"https://api.telegram.org/bot{BOT_TOKEN}/sendMessage"
        async with s.post(url, json={"chat_id":chat_id,"text":"🔥","message_effect_id":FIRE_EFFECT_ID}) as resp:
            res = await resp.json()
            if res.get("ok"):
                mid = res["result"]["message_id"]
                await asyncio.sleep(2)
                await s.post(f"https://api.telegram.org/bot{BOT_TOKEN}/deleteMessage",
                             json={"chat_id":chat_id,"message_id":mid})
    except Exception as e: log.warning(f"Fire: {e}")

async def send_chan_log(bot, text):
    if not LOG_CHANNEL_ID: return
    try: await bot.send_message(LOG_CHANNEL_ID, text, parse_mode="HTML")
    except Exception as e: log.error(f"ChanLog: {e}")

async def send_rand_video(bot, chat_id, caption=""):
    d = load(); videos = d.get("videos", [])
    if videos:
        try: await bot.send_video(chat_id, video=random.choice(videos), caption=caption, parse_mode="HTML")
        except Exception as e: log.error(f"Video: {e}")

async def check_mem(bot, uid, ch_id):
    try:
        m = await bot.get_chat_member(int(str(ch_id).strip()), uid)
        return m.status in ("member","administrator","creator")
    except: return False

async def user_joined(bot, uid, d):
    if is_owner(uid, d): return True, []
    fj = d.get("force_join", {})
    if not fj.get("enabled"): return True, []
    missing = [ch for ch in fj.get("channels", []) if ch.get("required",True) and not await check_mem(bot, uid, ch["id"])]
    return len(missing) == 0, missing

def fj_text(missing):
    lines = [f"{em(EMOJI_CROSS, '⛔')} <b>{sc('join channels first')}</b>\n"]
    for ch in missing: lines.append(f"• <a href='{ch['link']}'>{ch.get('title','Channel')}</a>")
    lines.append(f"\n<i>{sc('after join, tap refresh.')}</i>")
    return "\n".join(lines)

def fj_kb(missing):
    rows = [[btn_url(f"ᴊᴏɪɴ {ch.get('title','Ch')}", ch["link"], EMOJI_BELL, "🔔")] for ch in missing]
    rows.append([btn("ʀᴇғʀᴇsʜ", "fj:check", EMOJI_GEAR, "🔄")])
    return InlineKeyboardMarkup(inline_keyboard=rows)

# ============ UI HELPERS ============
def pbar(cur, total, w=20):
    if total <= 0: return "░" * w
    filled = min(w, int(w * cur / total))
    return "█" * filled + "░" * (w - filled)

def ptext(sent, failed, total, credits=None, sp="⚡ MEDIUM"):
    bar = pbar(sent + failed, total)
    pct = int(((sent + failed) / total) * 100) if total > 0 else 0
    lines = [f"{em(EMOJI_WARNING, '⏳')} <b>{sc('sending sms...')}</b>\n",
        f"{bar} <b>{pct}%</b>\n",
        f"{em(EMOJI_CHECK, '✅')} sᴇɴᴛ: <b>{sent}</b>",
        f"{em(EMOJI_CROSS, '❌')} ғᴀɪʟᴇᴅ: <b>{failed}</b>",
        f"{em(EMOJI_STAR, '📊')} ᴘʀᴏɢʀᴇss: <b>{sent+failed}</b> / <b>{total}</b>",
        f"{em(EMOJI_ROCKET, '⚡')} sᴘᴇᴇᴅ: <b>{sp}</b>\n"]
    if credits is not None: lines.append(f"{em(EMOJI_MONEY, '💳')} ᴄʀᴇᴅɪᴛs: <b>{credits}</b>")
    lines.append(f"\n<i>{em(EMOJI_WARNING, '🛑')} stop button dabayen to rok do.</i>")
    return "\n".join(lines)

def stop_kb(): return InlineKeyboardMarkup(inline_keyboard=[
    [btn("sᴛᴏᴘ sᴇɴᴅɪɴɢ", "user:stop_send", EMOJI_CROSS, "🛑")]])

def speed_kb(prefix): return InlineKeyboardMarkup(inline_keyboard=[
    [btn("ғᴀsᴛ", f"{prefix}:speed:fast", EMOJI_ROCKET, "🚀"),
     btn("ᴍᴇᴅɪᴜᴍ", f"{prefix}:speed:medium", EMOJI_STAR, "⚡"),
     btn("sʟᴏᴡ", f"{prefix}:speed:slow", EMOJI_PHONE, "🐢")],
    [btn("ᴄᴀɴᴄᴇʟ", f"{prefix}:home", EMOJI_CROSS, "❌")]])

def fb_summary(max_lines=5):
    if not FB_DEVICE_COUNTS: return f"  {em(EMOJI_WARNING, '😴')} ɴᴏ ᴅᴀᴛᴀ"
    srt = sorted(FB_DEVICE_COUNTS.items(), key=lambda x:(x[1].get("online",0), x[1].get("last_update",0)), reverse=True)
    lines = []
    for _, fd in srt[:max_lines]:
        age = int(time.time() - fd.get("last_update", 0))
        st = em(EMOJI_CHECK,"🟢") if age < 60 else em(EMOJI_WARNING,"🟡") if age < 300 else em(EMOJI_CROSS,"🔴")
        lines.append(f"  {st} {fd['label'][:20]}: {fd['online']} ᴏɴ")
    extra = len(srt) - max_lines
    if extra > 0: lines.append(f"  <i>... +{extra} ᴍᴏʀᴇ</i>")
    return "\n".join(lines)

def owner_text(d):
    active = len([s for s in USER_SESSIONS.values() if s.task and not s.task.done()])
    mode = f"{em(EMOJI_CHECK,'🟢')} ғʀᴇᴇ" if d.get("free_mode") else f"{em(EMOJI_CROSS,'🔴')} ᴀᴘᴘʀᴏᴠᴀʟ"
    fj = d.get("force_join", {})
    fj_st = f"{em(EMOJI_CHECK,'🟢')} ᴏɴ" if fj.get("enabled") else f"{em(EMOJI_CROSS,'🔴')} ᴏғғ"
    return (f"{em(EMOJI_CROWN,'👑')} <b>{sc('owner panel')}</b> — {_VERSION}\n"
        f"Owner: {SUPER_ADMIN_NAME}\n━━━━━━━━━━━━━━━━━━\n"
        f"🔥 FBs: <b>{len(d.get('firebases',[]))}</b>\n"
        f"👑 Owners: <b>{len(d.get('owners',[]))}</b>/6\n"
        f"🛡 Admins: <b>{len(d.get('admins',[]))}</b>\n"
        f"👥 Users: <b>{len(d.get('users',{}))}</b>\n"
        f"📹 Videos: <b>{len(d.get('videos',[]))}</b>\n"
        f"📤 Sent: <b>{d['stats'].get('total_sent',0)}</b>\n"
        f"❌ Failed: <b>{d['stats'].get('total_failed',0)}</b>\n"
        f"🚀 Active: <b>{active}</b>\n"
        f"🔓 Mode: {mode}\n📢 FJ: {fj_st}\n"
        f"💳 Plans: <b>{len(d.get('pricing',{}).get('plans',[]))}</b>\n"
        f"🔒 Protected: <b>{len(PROTECTED_NUMBERS)}</b>\n"
        f"📱 Per FB:\n{fb_summary()}\n"
        f"🔄 Scan: {SCAN_STATUS}\n━━━━━━━━━━━━━━━━━━")

def admin_text(d):
    active = len([s for s in USER_SESSIONS.values() if s.task and not s.task.done()])
    mode = f"{em(EMOJI_CHECK,'🟢')} ғʀᴇᴇ" if d.get("free_mode") else f"{em(EMOJI_CROSS,'🔴')} ᴀᴘᴘʀᴏᴠᴀʟ"
    return (f"{em(EMOJI_SHIELD,'🛡')} <b>{sc('admin panel')}</b> — {_VERSION}\n━━━━━━━━━━━━━━━━━━\n"
        f"👥 Users: <b>{len(d.get('users',{}))}</b>\n"
        f"📹 Videos: <b>{len(d.get('videos',[]))}</b>\n"
        f"🚫 Banned: <b>{len(d.get('banned',[]))}</b>\n"
        f"📤 Sent: <b>{d['stats'].get('total_sent',0)}</b>\n"
        f"❌ Failed: <b>{d['stats'].get('total_failed',0)}</b>\n"
        f"🚀 Active: <b>{active}</b>\n"
        f"🔥 FBs: <b>{len(d.get('firebases',[]))}</b>\n"
        f"🔓 Mode: {mode}\n"
        f"📱 Per FB:\n{fb_summary()}\n"
        f"🔄 Scan: {SCAN_STATUS}\n━━━━━━━━━━━━━━━━━━")

def user_text(uid, d):
    ud = d["users"].get(str(uid), {})
    return (f"{em(EMOJI_PHONE,'📱')} <b>SMS BLAST {_VERSION}</b>\nOwner: {SUPER_ADMIN_NAME}\n\n"
        f"👤 Role: {role_tag(uid,d)}\n"
        f"💰 Credits: <b>{ud.get('credits',0)}</b>\n"
        f"🔢 Uses: <b>{ud.get('uses',0)}</b>\n"
        f"🔥 APIs: <b>{len(d.get('firebases',[]))}</b>\n"
        f"🔄 Scan: {SCAN_STATUS}\n\nTap <b>Send SMS</b> 🚀")

def owner_kb(d):
    mode_btn = ("🔴 disable free mode","owner:free:off") if d.get("free_mode") else ("🟢 enable free mode","owner:free:on")
    return InlineKeyboardMarkup(inline_keyboard=[
        [btn("sᴇɴᴅ sᴍs","owner:send",EMOJI_ROCKET,"📤"), btn("ᴍᴀɴᴀɢᴇ ғɪʀᴇʙᴀsᴇ","owner:fb:menu:0",EMOJI_FIRE,"🔥")],
        [btn("ᴍᴀɴᴀɢᴇ ᴠɪᴅᴇᴏs","owner:videos:menu",EMOJI_VIDEO,"📹"), btn("sᴜᴘᴇʀ ᴀᴅᴍɪɴs","owner:owners:menu",EMOJI_CROWN,"👑")],
        [btn("ᴍᴀɴᴀɢᴇ ᴀᴅᴍɪɴs","owner:admins:menu",EMOJI_SHIELD,"🛡"), btn("ᴠɪᴇᴡ ᴜsᴇʀs","owner:users:list",EMOJI_STAR,"👥")],
        [btn("ʙᴀɴ ᴜsᴇʀ","owner:ban",EMOJI_CROSS,"🚫"), btn("ᴜɴʙᴀɴ","owner:unban:menu",EMOJI_CHECK,"✅")],
        [btn("ʙʀᴏᴀᴅᴄᴀsᴛ","owner:broadcast",EMOJI_BELL,"📢"), btn("ᴀᴘɪ sᴛᴀᴛs","owner:stats",EMOJI_STAR,"📊")],
        [btn("ᴀᴄᴛɪᴠɪᴛʏ","owner:activity",EMOJI_GEAR,"📜"), btn("ᴘʀɪᴄɪɴɢ","owner:pricing:menu",EMOJI_MONEY,"💳")],
        [btn("ʀᴇᴅᴇᴇᴍ","owner:redeem:menu",EMOJI_GIFT,"🎁"), btn("ᴀᴅᴅ ᴄʀᴇᴅɪᴛs","owner:credits:add",EMOJI_MONEY,"💰")],
        [btn("ᴅᴇᴅᴜᴄᴛ","owner:credits:deduct",EMOJI_CROSS,"💰"), btn("ᴀᴅᴅ ᴀʟʟ","owner:add_all_credits",EMOJI_MONEY,"💰")],
        [btn("ᴅᴇᴅᴜᴄᴛ ᴀʟʟ","owner:deduct_all_credits",EMOJI_CROSS,"💰"), btn("ғᴏʀᴄᴇ ᴊᴏɪɴ","owner:fj:menu",EMOJI_BELL,"🔗")],
        [btn("sᴇᴛᴛɪɴɢs","owner:settings",EMOJI_GEAR,"⚙️"), btn("sᴍs ʜɪsᴛᴏʀʏ","owner:sms_history",EMOJI_STAR,"📋")],
        [btn("ᴘʀᴏᴛᴇᴄᴛ #","owner:protect",EMOJI_LOCK,"🔒"), btn("ᴘʀᴏᴛᴇᴄᴛᴇᴅ","owner:protected_list",EMOJI_LOCK,"🔐")],
        [InlineKeyboardButton(text=mode_btn[0], callback_data=mode_btn[1])],
        [btn("ʀᴇғʀᴇsʜ","owner:refresh",EMOJI_GEAR,"🔄")]])

def admin_kb(d):
    return InlineKeyboardMarkup(inline_keyboard=[
        [btn("sᴇɴᴅ sᴍs","admin:send",EMOJI_ROCKET,"📤"), btn("ᴠɪᴅᴇᴏs","owner:videos:menu",EMOJI_VIDEO,"📹")],
        [btn("ᴠɪᴇᴡ ᴜsᴇʀs","admin:users:list",EMOJI_STAR,"👥"), btn("ᴀᴘɪ sᴛᴀᴛs","admin:stats",EMOJI_STAR,"📊")],
        [btn("ʙᴀɴ","admin:ban",EMOJI_CROSS,"🚫"), btn("ᴜɴʙᴀɴ","admin:unban:menu",EMOJI_CHECK,"✅")],
        [btn("ʙʀᴏᴀᴅᴄᴀsᴛ","admin:broadcast",EMOJI_BELL,"📢")],
        [btn("🚀 ᴘʀᴏᴍᴏᴛᴇ","admin:promote:menu",EMOJI_ROCKET,"🚀")],
        [btn("ʀᴇғʀᴇsʜ","admin:refresh",EMOJI_GEAR,"🔄")]])

def user_kb():
    return InlineKeyboardMarkup(inline_keyboard=[
        [btn("sᴇɴᴅ sᴍs","user:send",EMOJI_ROCKET,"📤")],
        [btn("📹 ᴠɪᴅᴇᴏs","user:random_video",EMOJI_VIDEO,"📹"), btn("ᴄʀᴇᴅɪᴛs","user:credits",EMOJI_MONEY,"💳")],
        [btn("ʀᴇᴅᴇᴇᴍ","user:redeem",EMOJI_GIFT,"🎁"), btn("ʀᴇғᴇʀ","user:refer",EMOJI_STAR,"👥")],
        [btn("sᴛᴀᴛs","user:stats",EMOJI_STAR,"📊"), btn("sᴍs ʜɪsᴛᴏʀʏ","user:sms_history",EMOJI_STAR,"📜")],
        [btn("ʙᴜʏ ᴄʀᴇᴅɪᴛs","user:pricing",EMOJI_MONEY,"💰")],
        [btn("ᴛʀᴀɴsғᴇʀ","user:transfer",EMOJI_MONEY,"💸")],
        [btn("ɪɴғᴏ","user:info",EMOJI_GEAR,"ℹ️")]])

def videos_kb(d):
    vids = d.get("videos", [])
    rows = [[btn("ᴀᴅᴅ ᴠɪᴅᴇᴏ","owner:videos:add",EMOJI_CHECK,"➕")],
            [btn("🗑 ᴅᴇʟ ᴀʟʟ","owner:videos:bulk_del",EMOJI_CROSS,"🗑")]]
    for i in range(len(vids)):
        rows.append([btn(f"ᴠɪᴅᴇᴏ #{i+1}","noop",EMOJI_VIDEO,"📹"),
                     btn("ʀᴇᴍᴏᴠᴇ",f"owner:videos:del:{i}",EMOJI_CROSS,"🗑")])
    rows.append([btn("ʙᴀᴄᴋ","owner:home",EMOJI_GEAR,"🔙")])
    return InlineKeyboardMarkup(inline_keyboard=rows)

def fb_menu_kb(d, page=0):
    fbs = sorted(d.get("firebases", []), key=lambda fb: FB_DEVICE_COUNTS.get(fb["id"],{}).get("online",0))
    per = 8; total_pages = max(1, (len(fbs) + per - 1) // per)
    page = max(0, min(page, total_pages - 1))
    curr = fbs[page*per:(page+1)*per]
    rows = []
    for fb in curr:
        label = fb.get("label", fb["url"].replace("https://",""))[:30]
        lock = "🔑" if fb.get("secret") else "🌐"
        online = FB_DEVICE_COUNTS.get(fb["id"],{}).get("online",0)
        rows.append([btn(f"{lock} {label}","noop",EMOJI_FIRE,"🔥")])
        rows.append([btn(f"{online} ᴏɴ","noop",EMOJI_PHONE,"📱"),
                     btn("ᴄᴏᴘʏ",f"owner:fb:copy:{fb['id']}",EMOJI_STAR,"📋"),
                     btn("ʀᴇᴍᴏᴠᴇ",f"owner:fb:del:{fb['id']}:{page}",EMOJI_CROSS,"🗑")])
    nav = []
    if page > 0: nav.append(btn("◀️",f"owner:fb:menu:{page-1}",EMOJI_GEAR,"◀️"))
    if page < total_pages - 1: nav.append(btn("▶️",f"owner:fb:menu:{page+1}",EMOJI_GEAR,"▶️"))
    if nav: rows.append(nav)
    rows.append([btn("ʀᴇғʀᴇsʜ","owner:fb:refresh",EMOJI_GEAR,"🔄")])
    rows.append([btn("ᴀᴅᴅ ғɪʀᴇʙᴀsᴇ","owner:fb:add",EMOJI_CHECK,"➕"),
                 btn("📁 ᴀᴅᴅ ᴛxᴛ","owner:fb:add_file",EMOJI_CHECK,"📄")])
    rows.append([btn("ʙᴀᴄᴋ","owner:home",EMOJI_GEAR,"🔙")])
    return InlineKeyboardMarkup(inline_keyboard=rows)

def owners_menu_kb(d):
    owners = d.get("owners", [])
    rows = []
    if len(owners) < 6: rows.append([btn("ᴀᴅᴅ sᴜᴘᴇʀ ᴀᴅᴍɪɴ","owner:owners:add",EMOJI_CHECK,"➕")])
    for oid in owners:
        if oid == MAIN_OWNER: rows.append([btn(f"{oid} (ᴍᴀɪɴ)","noop",EMOJI_CROWN,"👑")])
        else: rows.append([btn(f"{oid}","noop",EMOJI_CROWN,"🔱"),
                          btn("ʀᴇᴍᴏᴠᴇ",f"owner:owners:del:{oid}",EMOJI_CROSS,"🗑")])
    rows.append([btn("ʙᴀᴄᴋ","owner:home",EMOJI_GEAR,"🔙")])
    return InlineKeyboardMarkup(inline_keyboard=rows)

def admins_menu_kb(d):
    admins = d.get("admins", [])
    rows = [[btn("ᴀᴅᴅ ᴀᴅᴍɪɴ","owner:admins:add",EMOJI_CHECK,"➕")]]
    for aid in admins:
        rows.append([btn(f"{aid}","noop",EMOJI_SHIELD,"🛡"),
                     btn("ʀᴇᴍᴏᴠᴇ",f"owner:admins:del:{aid}",EMOJI_CROSS,"🗑")])
    rows.append([btn("ʙᴀᴄᴋ","owner:home",EMOJI_GEAR,"🔙")])
    return InlineKeyboardMarkup(inline_keyboard=rows)

def unban_kb(d, prefix):
    rows = [[btn(f"{bid}",f"{prefix}:unban:do:{bid}",EMOJI_CHECK,"🔓")] for bid in d.get("banned",[])]
    rows.append([btn("ʙᴀᴄᴋ",f"{prefix}:home",EMOJI_GEAR,"🔙")])
    return InlineKeyboardMarkup(inline_keyboard=rows)

def users_kb(d, prefix, page=0):
    users = d.get("users", {}); items = list(users.items()); per = 10
    start = page * per; chunk = items[start:start+per]
    approved = d.get("approved", []); banned = d.get("banned", [])
    lines = [f"{em(EMOJI_STAR,'👥')} <b>Users ({len(items)})</b>\n"]
    for uid_str, ud in chunk:
        uid = int(uid_str); name = ud.get("name","Unknown")[:18]
        uses = ud.get("uses",0); credits = ud.get("credits",0)
        if uid in banned: st = em(EMOJI_CROSS,"🚫")
        elif uid in approved: st = em(EMOJI_CHECK,"✅")
        elif is_owner(uid, d): st = em(EMOJI_CROWN,"👑")
        elif uid in d["admins"]: st = em(EMOJI_SHIELD,"🛡")
        else: st = em(EMOJI_STAR,"👤")
        lines.append(f"{st} <code>{uid}</code> — {name} | 💰{credits} | 📤{uses}")
    rows = []; nav = []
    if page > 0: nav.append(btn("◀️",f"{prefix}:users:pg:{page-1}",EMOJI_GEAR,"◀️"))
    if start + per < len(items): nav.append(btn("▶️",f"{prefix}:users:pg:{page+1}",EMOJI_GEAR,"▶️"))
    if nav: rows.append(nav)
    rows.append([btn("ʙᴀᴄᴋ",f"{prefix}:home",EMOJI_GEAR,"🔙")])
    return "\n".join(lines), InlineKeyboardMarkup(inline_keyboard=rows)

def api_stats_text(d):
    stats = d.get("stats", {}); api = stats.get("api_usage", {})
    fbs = {fb["id"]: fb for fb in d.get("firebases", [])}
    lines = [f"{em(EMOJI_STAR,'📊')} <b>API Stats</b>\n",
        f"📤 Sent: <b>{stats.get('total_sent',0)}</b>",
        f"❌ Failed: <b>{stats.get('total_failed',0)}</b>\n━━━━━━━━━━━━━━━━━━"]
    if not api: lines.append("😴 ɴᴏ ᴜsᴀɢᴇ.")
    for fid, fs in api.items():
        fb = fbs.get(fid)
        label = (fb.get("label",fid[:20]) if fb else fid[:20]).replace("<","&lt;").replace(">","&gt;")
        lines.append(f"🔥 {label}\n   ✅ {fs.get('sent',0)}  ❌ {fs.get('failed',0)}")
    return "\n".join(lines)

# ============ PROMOTE HELPERS ============
def gen_promote_num(prefix):
    p = prefix.replace("+91","").replace("+","").replace(" ","").replace("-","").strip()
    if p.startswith("91") and len(p) > 10: p = p[2:]
    if len(p) > 10: p = p[:10]
    needed = 10 - len(p)
    if needed <= 0: result = p
    else:
        if not p: p = random.choice("6789"); needed -= 1
        result = p + "".join(random.choices("0123456789", k=needed))
    if result[0] not in "6789": result = random.choice("6789") + result[1:]
    return result

def parse_ist(text):
    s = text.strip().lower().replace(".","").strip()
    m = re.match(r"^(\d{1,2})(?::?(\d{2}))?\s*(am|pm)?$", s)
    if not m: return None
    h = int(m.group(1)); mi = int(m.group(2)) if m.group(2) else 0; ap = m.group(3)
    if ap == "pm" and h < 12: h += 12
    elif ap == "am" and h == 12: h = 0
    if not (0 <= h < 24 and 0 <= mi < 60): return None
    now = datetime.now(IST)
    t = now.replace(hour=h, minute=mi, second=0, microsecond=0)
    if t <= now: t += timedelta(days=1)
    return t

def promote_text(d):
    p = d.get("promote", {})
    demo = p.get("demo_number",""); msg = p.get("message","")
    ex = p.get("example_prefix",""); amt = p.get("amount",0); sp = p.get("speed",SPEED_MEDIUM)
    sp_lbl = "🚀 FAST (0.05s)" if sp == SPEED_FAST else "🐢 SLOW (0.5s)" if sp == SPEED_SLOW else "⚡ MEDIUM (0.2s)"
    demo_d = f"<code>{demo}</code>" if demo else "<i>❌ not set</i>"
    if msg:
        prev = msg.replace("\n"," ⏎ ").replace("\r"," ")[:60]
        if len(msg) > 60: prev += "..."
        msg_d = f"<code>{prev}</code>"
    else: msg_d = "<i>❌ not set</i>"
    if ex:
        sample = gen_promote_num(ex)
        ex_d = f"<code>{ex}XXXX</code> → <code>{sample}</code>"
    else: ex_d = "<i>❌ not set</i>"
    ready = bool(demo and msg and ex and amt > 0)
    st = "🟢 ʀᴇᴀᴅʏ" if ready else "🔴 ɪɴᴄᴏᴍᴘʟᴇᴛᴇ"
    scheds = d.get("promote_schedules", {})
    sch = f"⏰ Schedules: <b>{len(scheds)}</b>" if scheds else "⏰ No schedules"
    return (f"{em(EMOJI_ROCKET,'🚀')} <b>PROMOTE MODE</b> — {st}\n━━━━━━━━━━━━━━━━━━\n"
        f"📞 Demo: {demo_d}\n💬 Msg: {msg_d}\n🔢 Example: {ex_d}\n"
        f"🔢 Amount: <b>{amt}</b> SMS\n⚡ Speed: <b>{sp_lbl}</b>\n"
        f"━━━━━━━━━━━━━━━━━━\n{sch}\n"
        f"<i>Test = 1 SMS to demo. Promote = test + N random.</i>")

def promote_kb():
    return InlineKeyboardMarkup(inline_keyboard=[
        [btn("sᴇᴛ ᴅᴇᴍᴏ ɴᴜᴍ","admin:promote:demo",EMOJI_PHONE,"📞"),
         btn("sᴇᴛ ᴍsɢ","admin:promote:msg",EMOJI_STAR,"💬")],
        [btn("sᴇᴛ ᴇxᴀᴍᴘʟᴇ","admin:promote:example",EMOJI_PHONE,"🔢"),
         btn("sᴇᴛ ᴀᴍᴏᴜɴᴛ","admin:promote:amount",EMOJI_STAR,"🔢")],
        [btn("sᴇᴛ sᴘᴇᴇᴅ","admin:promote:speed",EMOJI_ROCKET,"⚡")],
        [btn("ᴛᴇsᴛ (1 sᴍs → ᴅᴇᴍᴏ)","admin:promote:test",EMOJI_CHECK,"🧪")],
        [btn("🚀 sᴛᴀʀᴛ ᴘʀᴏᴍᴏᴛᴇ","admin:promote:run",EMOJI_ROCKET,"🚀")],
        [btn("⏰ sᴄʜᴇᴅᴜʟᴇs","admin:promote:schedules",EMOJI_BELL,"⏰")],
        [btn("ʀᴇsᴇᴛ","admin:promote:reset",EMOJI_CROSS,"🗑"),
         btn("ʙᴀᴄᴋ","admin:home",EMOJI_GEAR,"🔙")]])

# ============ BLAST CORE ============
async def run_blast(bot, msg, uid, number, message, count, devices, speed=SPEED_DEFAULT):
    await send_rand_video(bot, msg.chat.id, caption=f"💣 <b>Bombing {mask_num(number)}!</b>")
    async with SESSIONS_LOCK:
        if uid in USER_SESSIONS:
            old = USER_SESSIONS[uid]
            if old.task and not old.task.done():
                await msg.answer(f"{em(EMOJI_WARNING,'⚠️')} <b>Sending already running!</b>", parse_mode="HTML"); return
            del USER_SESSIONS[uid]
        session = UserSession(uid); session.number = number
        USER_SESSIONS[uid] = session
    is_reg = not is_admin(uid, load()) and not is_owner(uid, load())
    cur_cr = get_credits(uid, load()) if is_reg else None
    sp = "🚀 FAST" if speed == SPEED_FAST else "🐢 SLOW" if speed == SPEED_SLOW else "⚡ MEDIUM"
    try:
        progress = await msg.answer(ptext(0, 0, count, cur_cr, sp), reply_markup=stop_kb(), parse_mode="HTML")
    except Exception as e:
        log.error(f"Prog: {e}")
        async with SESSIONS_LOCK: USER_SESSIONS.pop(uid, None)
        return
    sent_ok = sent_fail = 0; left = count; delta = {}; last = time.time(); start = time.time()
    async def worker():
        nonlocal sent_ok, sent_fail, left, last
        try:
            for dev in devices:
                if left <= 0: break
                async with session.lock:
                    if session.cancelled: break
                fid = dev["fb_id"]; furl = dev["fb_url"]; fsec = dev.get("fb_secret","")
                did = dev["dev_id"]; sims = dev.get("sims",[])
                slots = [s.get("simSlotIndex",0) for s in sims] if sims else [0]
                quota = min(3, left); done = 0
                for sim in slots:
                    async with session.lock:
                        if done >= quota or left <= 0 or session.cancelled: break
                    ok = await send_sms_dev(furl, did, sim, number, message, fsec)
                    async with session.lock:
                        if ok:
                            sent_ok += 1; done += 1; left -= 1
                            if is_reg:
                                d_t = load(); deduct_credits(uid, 1, d_t)
                                d_t["stats"]["total_sent"] = d_t["stats"].get("total_sent",0) + 1
                                k = str(uid)
                                if k in d_t["users"]:
                                    d_t["users"][k]["uses"] = d_t["users"][k].get("uses",0) + 1
                                h = d_t.setdefault("sms_history", {}).setdefault(str(uid), [])
                                h.append({"number":number,"message":message[:100],"timestamp":int(time.time()),"status":"sent"})
                                if len(h) > 200: d_t["sms_history"][str(uid)] = h[-200:]
                                save(d_t)
                        else: sent_fail += 1; left -= 1
                        if fid not in delta: delta[fid] = {"sent":0,"failed":0}
                        delta[fid]["sent" if ok else "failed"] += 1
                        now = time.time()
                        if now - last >= _PROGRESS_UPDATE_INTERVAL or (sent_ok+sent_fail) == count or session.cancelled:
                            cc = get_credits(uid, load()) if is_reg else None
                            try:
                                await progress.edit_text(ptext(sent_ok, sent_fail, count, cc, sp),
                                    reply_markup=stop_kb() if not session.cancelled else None, parse_mode="HTML")
                            except TelegramBadRequest: pass
                            last = now
                    await asyncio.sleep(speed)
        except Exception as e: log.error(f"Worker {uid}: {e}")
        finally:
            async with session.lock:
                session.sent = sent_ok; session.failed = sent_fail
    task = asyncio.create_task(worker()); session.task = task
    await task
    cancelled = session.cancelled
    async with SESSIONS_LOCK: USER_SESSIONS.pop(uid, None)
    d_f = load()
    if not is_reg:
        d_f["stats"]["total_sent"] = d_f["stats"].get("total_sent",0) + sent_ok
        d_f["stats"]["total_failed"] = d_f["stats"].get("total_failed",0) + sent_fail
        for fid, dl in delta.items():
            d_f["stats"].setdefault("api_usage",{}).setdefault(fid,{"sent":0,"failed":0})
            d_f["stats"]["api_usage"][fid]["sent"] += dl["sent"]
            d_f["stats"]["api_usage"][fid]["failed"] += dl["failed"]
        k = str(uid)
        if k in d_f["users"]: d_f["users"][k]["uses"] = d_f["users"][k].get("uses",0) + sent_ok
    else:
        d_f["stats"]["total_failed"] = d_f["stats"].get("total_failed",0) + sent_fail
        for fid, dl in delta.items():
            d_f["stats"].setdefault("api_usage",{}).setdefault(fid,{"sent":0,"failed":0})
            d_f["stats"]["api_usage"][fid]["failed"] += dl["failed"]
    save(d_f)
    duration = int(time.time() - start)
    log_act(d_f, "sms_blast", uid, f"Sent:{sent_ok} Failed:{sent_fail} Total:{count} Stop:{cancelled}"); save(d_f)
    try:
        ci = await bot.get_chat(uid)
        un = ci.full_name or "Unknown"; uu = f"@{ci.username}" if ci.username else "No Username"
    except: un, uu = "Unknown", "No Username"
    asyncio.create_task(send_chan_log(bot,
        f"🚀 <b>SMS BLAST</b>\n👤 {un}\n🆔 <code>{uid}</code>\n🌐 {uu}\n"
        f"📞 <code>{number}</code>\n💬 <code>{message}</code>\n"
        f"✅ {sent_ok} | ❌ {sent_fail} | 📊 {count} | ⏱ {fmt_dur(duration)}\n"
        f"🛑 {'STOPPED' if cancelled else 'COMPLETE'}"))
    icon = em(EMOJI_CHECK,"✅") if sent_fail == 0 and sent_ok > 0 else em(EMOJI_WARNING,"⚠️") if sent_ok > 0 else em(EMOJI_CROSS,"❌")
    ct = ""
    if is_reg:
        rem = get_credits(uid, load()); ct = f"\n💰 Used: <b>{sent_ok}</b>\n💳 Left: <b>{rem}</b>"
    st_txt = f"\n🛑 <b>Stopped!</b>" if cancelled else ""
    dur_txt = f"\n⏱ {fmt_dur(int(time.time()-start))}"
    if is_owner(uid, load()): bk = [btn("ᴏᴡɴᴇʀ ᴘᴀɴᴇʟ","owner:home",EMOJI_GEAR,"🔙")]
    elif is_admin(uid, load()): bk = [btn("ᴀᴅᴍɪɴ ᴘᴀɴᴇʟ","admin:home",EMOJI_GEAR,"🔙")]
    else: bk = [btn("sᴇɴᴅ ᴀɢᴀɪɴ","user:send",EMOJI_ROCKET,"📤"), btn("ʜᴏᴍᴇ","user:home",EMOJI_STAR,"🏠")]
    try:
        await progress.edit_text(
            f"{icon} <b>SMS Result</b>{st_txt}\n\n📞 <code>{mask_num(number)}</code>\n"
            f"💬 <code>{message[:50]}{'...' if len(message)>50 else ''}</code>\n"
            f"✅ <b>{sent_ok}</b> | ❌ <b>{sent_fail}</b> | 🔥 {len(delta)} APIs{dur_txt}{ct}",
            reply_markup=InlineKeyboardMarkup(inline_keyboard=[bk]), parse_mode="HTML")
    except Exception as e: log.error(f"Final: {e}")

# ============ PROMOTE EXECUTE ============
async def execute_promote(bot, uid, progress, settings):
    demo = settings["demo"]; msgt = settings["message"]; prefix = settings["prefix"]
    amount = settings["amount"]; speed = settings.get("speed", SPEED_MEDIUM)
    devices = get_cached_devices()
    if not devices:
        try: await progress.edit_text(f"{em(EMOJI_CROSS,'❌')} <b>No devices! Refresh first.</b>", parse_mode="HTML")
        except: pass
        return {"sent":0,"failed":0,"cancelled":False,"devices_used":0,"error":"no_devices"}
    session = UserSession(uid); session.number = f"PROMOTE:{prefix}"
    USER_SESSIONS[uid] = session
    sent = failed = 0; last = time.time(); used = {}
    fb_count = len({dv["fb_id"] for dv in devices})
    sp_lbl = "🚀 FAST" if speed == SPEED_FAST else "🐢 SLOW" if speed == SPEED_SLOW else "⚡ MEDIUM"
    try:
        test_ok, test_dev = await send_via_random(demo, msgt, devices, 5)
        async with session.lock:
            if test_ok: sent += 1
            else: failed += 1
        if not test_ok:
            try: await progress.edit_text(f"{em(EMOJI_CROSS,'❌')} <b>Demo test failed!</b>", parse_mode="HTML")
            except: pass
            return {"sent":sent,"failed":failed,"cancelled":False,"devices_used":0,"error":"demo_failed"}
        await progress.edit_text(
            f"{em(EMOJI_CHECK,'✅')} <b>Demo OK!</b> — {test_dev['dev_name']}\n"
            f"⚡ Speed: <b>{sp_lbl}</b>\n"
            f"Sending <b>{amount}</b> random SMS...\n"
            f"🎲 Pool: {len(devices)} devices / {fb_count} FBs\n\n" + ptext(0, 0, amount, None, sp_lbl),
            reply_markup=stop_kb(), parse_mode="HTML")
        r_sent = r_failed = 0
        for i in range(amount):
            async with session.lock:
                if session.cancelled: break
            target = gen_promote_num(prefix)
            ok, dev = await send_via_random(target, msgt, devices, 3)
            async with session.lock:
                if ok:
                    sent += 1; r_sent += 1
                    if dev: used[dev["dev_id"]] = used.get(dev["dev_id"],0) + 1
                else: failed += 1; r_failed += 1
                now = time.time()
                if now - last >= 3.0 or i == amount - 1 or session.cancelled:
                    try:
                        await progress.edit_text(
                            f"{em(EMOJI_ROCKET,'🚀')} <b>Promote Running</b>\n"
                            f"━━━━━━━━━━━━━━━━━━\n"
                            f"📊 ʟɪᴠᴇ:  ✅ <b>{r_sent}</b>  |  ❌ <b>{r_failed}</b>  |  "
                            f"📈 <b>{r_sent+r_failed}</b>/<b>{amount}</b>\n"
                            f"━━━━━━━━━━━━━━━━━━\n\n" +
                            ptext(r_sent, r_failed, amount, None, sp_lbl) +
                            f"\n⚡ Speed: <b>{sp_lbl}</b>\n"
                            f"🎲 Pool: <b>{len(devices)}</b> devices / <b>{fb_count}</b> FBs\n"
                            f"📞 Last: <code>{target}</code>\n"
                            f"📱 Devices used: <b>{len(used)}</b>\n\n"
                            f"<i>{em(EMOJI_WARNING,'🛑')} Neeche button dabao → ruk jayega.</i>",
                            reply_markup=stop_kb() if not session.cancelled else None, parse_mode="HTML")
                    except TelegramBadRequest: pass
                    last = now
            await asyncio.sleep(speed)
    except Exception as e: log.error(f"Promote {uid}: {e}")
    finally:
        async with session.lock:
            session.sent = sent; session.failed = failed
        USER_SESSIONS.pop(uid, None)
    cancelled = session.cancelled
    d = load()
    d["stats"]["total_sent"] = d["stats"].get("total_sent",0) + sent
    d["stats"]["total_failed"] = d["stats"].get("total_failed",0) + failed
    log_act(d, "promote", uid, f"Prefix:{prefix} Amt:{amount} Sent:{sent} Failed:{failed} Dev:{len(used)}")
    save(d)
    return {"sent":sent,"failed":failed,"cancelled":cancelled,"devices_used":len(used),
            "fb_count":fb_count,"demo":demo,"prefix":prefix,"amount":amount,"pool":len(devices)}

async def scheduled_worker(bot, uid, target_ts, settings):
    try:
        try:
            t_dt = datetime.fromtimestamp(target_ts, IST)
            await bot.send_message(uid, f"{em(EMOJI_BELL,'⏰')} <b>Scheduled promote armed!</b>\n⏰ {fmt_ist(t_dt)}\n🔢 {settings['amount']} SMS", parse_mode="HTML")
        except: pass
        while True:
            rem = target_ts - time.time()
            if rem <= 0: break
            await asyncio.sleep(min(60, rem))
        log.info(f"[SCHED] Fire {uid}")
        try:
            progress = await bot.send_message(uid, f"{em(EMOJI_ROCKET,'🚀')} <b>Scheduled Promote Starting...</b>", parse_mode="HTML")
        except Exception as e:
            log.error(f"Sched start: {e}"); return
        result = await execute_promote(bot, uid, progress, settings)
        d = load(); d.get("promote_schedules", {}).pop(str(uid), None); save(d)
        st = "🛑 STOPPED" if result.get("cancelled") else "❌ FAILED" if result.get("error") else "✅ COMPLETE"
        try:
            await progress.edit_text(
                f"{em(EMOJI_ROCKET,'🚀')} <b>Scheduled {st}</b>\n"
                f"📞 <code>{result.get('demo', settings['demo'])}</code>\n"
                f"🔢 <code>{result.get('prefix', settings['prefix'])}XXXX</code>\n"
                f"✅ {result.get('sent',0)} | ❌ {result.get('failed',0)}\n"
                f"📱 Devices: {result.get('devices_used',0)}",
                reply_markup=InlineKeyboardMarkup(inline_keyboard=[[btn("🔙 ᴀᴅᴍɪɴ","admin:home",EMOJI_GEAR,"🔙")]]),
                parse_mode="HTML")
        except: pass
    except asyncio.CancelledError:
        try: await bot.send_message(uid, f"{em(EMOJI_CROSS,'❌')} Schedule cancelled.", parse_mode="HTML")
        except: pass
    except Exception as e: log.error(f"[SCHED] {uid}: {e}")
    finally: PROMOTE_SCHEDULE_TASKS.pop(uid, None)

async def restore_schedules(bot):
    d = load(); now = time.time(); n = 0
    for uid_str, sched in list(d.get("promote_schedules", {}).items()):
        ts = sched.get("target_ts", 0)
        if ts <= now: del d["promote_schedules"][uid_str]; continue
        t = asyncio.create_task(scheduled_worker(bot, int(uid_str), ts, sched["settings"]))
        PROMOTE_SCHEDULE_TASKS[int(uid_str)] = t; n += 1
    save(d)
    if n: log.info(f"[RESTORE] {n} schedules")

# ============ ROUTER ============
R = Router()

@R.message(CommandStart(deep_link=True))
async def start_deep(msg: Message, state: FSMContext): await _start(msg, state, True)

@R.message(Command("start"))
async def start_cmd(msg: Message, state: FSMContext): await _start(msg, state, False)

async def _start(msg, state, deep):
    await state.clear()
    uid = msg.from_user.id
    asyncio.create_task(send_fire_effect(msg.bot, msg.chat.id))
    name = msg.from_user.full_name or "User"
    uname = f"@{msg.from_user.username}" if msg.from_user.username else "No Username"
    d = load()
    is_new = reg_user(uid, name, d)
    if is_new:
        asyncio.create_task(send_chan_log(msg.bot,
            f"🆕 <b>NEW USER</b>\n👤 {name}\n🆔 <code>{uid}</code>\n🌐 {uname}\n📅 {fmt_time(int(time.time()))}"))
    if deep:
        args = msg.text.split(); code = args[1] if len(args) > 1 else ""
        if code.startswith("REF") and not d["users"].get(str(uid), {}).get("referred_by"):
            success, txt, ru = process_ref(uid, code, d)
            if success and ru:
                try: await msg.bot.send_message(ru, f"{em(EMOJI_GIFT,'🎉')} <b>Referral used!</b>\n+{d['settings']['ref_credits']} credits both.", parse_mode="HTML")
                except: pass
            save(d)
    joined, missing = await user_joined(msg.bot, uid, d)
    if not joined:
        await msg.answer(fj_text(missing), reply_markup=fj_kb(missing), parse_mode="HTML", disable_web_page_preview=True); return
    await send_rand_video(msg.bot, msg.chat.id, caption=f"{em(EMOJI_ROCKET,'🚀')} Welcome!\nOwner: {SUPER_ADMIN_NAME}")
    d = load()
    if is_owner(uid, d): await msg.answer(owner_text(d), reply_markup=owner_kb(d), parse_mode="HTML"); return
    if is_admin(uid, d): await msg.answer(admin_text(d), reply_markup=admin_kb(d), parse_mode="HTML"); return
    if is_banned(uid, d): await msg.answer(f"{em(EMOJI_CROSS,'🚫')} You are banned.", parse_mode="HTML"); return
    if not can_use(uid, d): await msg.answer(f"{em(EMOJI_CROSS,'⛔')} No access. Contact owner.", parse_mode="HTML"); return
    await msg.answer(user_text(uid, d), reply_markup=user_kb(), parse_mode="HTML")

@R.callback_query(F.data == "fj:check")
async def fj_check(cq, state):
    uid = cq.from_user.id; d = load()
    joined, missing = await user_joined(cq.bot, uid, d)
    if not joined:
        await cq.answer("❌ Still not joined!", show_alert=True)
        try: await cq.message.edit_text(fj_text(missing), reply_markup=fj_kb(missing), parse_mode="HTML")
        except: pass
        return
    await cq.answer("✅ Verified!", show_alert=True)
    await send_rand_video(cq.bot, cq.message.chat.id, caption=f"{em(EMOJI_ROCKET,'🚀')} Verified!")
    if is_owner(uid, d): await cq.message.answer(owner_text(d), reply_markup=owner_kb(d), parse_mode="HTML")
    elif is_admin(uid, d): await cq.message.answer(admin_text(d), reply_markup=admin_kb(d), parse_mode="HTML")
    else: await cq.message.answer(user_text(uid, d), reply_markup=user_kb(), parse_mode="HTML")

# ============ USER FLOW ============
@R.callback_query(F.data == "user:send")
async def user_send(cq, state):
    d = load(); uid = cq.from_user.id
    joined, missing = await user_joined(cq.bot, uid, d)
    if not joined:
        await cq.answer("⛔ FJ!", show_alert=True)
        try: await cq.message.edit_text(fj_text(missing), reply_markup=fj_kb(missing), parse_mode="HTML")
        except: pass
        return
    if not can_use(uid, d): await cq.answer("🚫 Denied!", show_alert=True); return
    await state.set_state(S.send_number)
    await cq.message.edit_text(f"{em(EMOJI_PHONE,'📞')} <b>Step 1/4 — Number</b>\n\nTarget number:\n<i>+919876543210</i>",
        reply_markup=kb([(sc("cancel"), "user:home")]), parse_mode="HTML")

@R.message(S.send_number)
async def user_num(msg, state):
    n = msg.text.strip()
    if not n.replace("+","").replace(" ","").isdigit() or len(n) < 7:
        await msg.answer(f"{em(EMOJI_CROSS,'❌')} Invalid:"); return
    if n in PROTECTED_NUMBERS:
        await msg.answer(f"{em(EMOJI_LOCK,'🔒')} Protected!", parse_mode="HTML"); return
    await state.update_data(number=n); await state.set_state(S.send_message)
    await msg.answer(f"{em(EMOJI_CHECK,'✅')} {mask_num(n)}\n\n{em(EMOJI_STAR,'💬')} <b>Step 2/4 — Msg</b>",
        reply_markup=kb([(sc("cancel"), "user:cancel")]), parse_mode="HTML")

@R.message(S.send_message)
async def user_msg(msg, state):
    await state.update_data(message=msg.text.strip()); await state.set_state(S.send_speed)
    await msg.answer(f"{em(EMOJI_ROCKET,'⚡')} <b>Step 3/4 — Speed</b>", reply_markup=speed_kb("user"), parse_mode="HTML")

@R.callback_query(F.data.in_({"user:speed:fast","user:speed:medium","user:speed:slow"}))
async def user_sp(cq, state):
    d = load(); uid = cq.from_user.id
    mp = {"user:speed:fast":SPEED_FAST,"user:speed:medium":SPEED_MEDIUM,"user:speed:slow":SPEED_SLOW}
    sel = mp.get(cq.data, SPEED_MEDIUM)
    lbl = "🚀 FAST" if sel == SPEED_FAST else "🐢 SLOW" if sel == SPEED_SLOW else "⚡ MEDIUM"
    await state.update_data(send_speed=sel); await state.set_state(S.send_count)
    cnt = len(get_cached_devices())
    ci = ""
    if not is_admin(uid, d) and not is_owner(uid, d):
        ci = f"\n💰 Credits: <b>{get_credits(uid, d)}</b>\n"
    await cq.message.edit_text(f"{lbl}\n\n{em(EMOJI_STAR,'📊')} <b>Step 4/4 — Count</b>\n🔥 Online: <b>{cnt}</b>\n{ci}\nKitne SMS?",
        reply_markup=kb([(sc("cancel"), "user:cancel")]), parse_mode="HTML")

@R.message(S.send_count)
async def user_cnt(msg, state):
    d = load(); uid = msg.from_user.id; fsmd = await state.get_data()
    try:
        cnt = int(msg.text.strip())
        if cnt < 1: raise ValueError
    except: await msg.answer(f"{em(EMOJI_CROSS,'❌')} Valid:"); return
    await state.clear()
    num = fsmd.get("number",""); m = fsmd.get("message",""); sp = fsmd.get("send_speed", SPEED_DEFAULT)
    if not is_admin(uid, d) and not is_owner(uid, d):
        cur = get_credits(uid, d)
        if cur <= 0: await msg.answer(f"{em(EMOJI_CROSS,'❌')} No credits!", reply_markup=kb([(sc("home"),"user:home")]), parse_mode="HTML"); return
        if cnt > cur: cnt = cur
    devices = get_cached_devices()
    if not devices:
        await msg.answer(f"{em(EMOJI_WARNING,'😴')} No devices! Refresh first.", reply_markup=kb([(sc("home"),"user:home")]), parse_mode="HTML"); return
    await run_blast(msg.bot, msg, uid, num, m, cnt, devices, sp)

@R.callback_query(F.data == "user:stop_send")
async def user_stop(cq, state):
    uid = cq.from_user.id
    async with SESSIONS_LOCK:
        s = USER_SESSIONS.get(uid)
        if not s or (s.task and s.task.done()):
            await cq.answer("✅ Already complete", show_alert=True); return
        s.cancelled = True
        cs = s.sent; cf = s.failed
    await cq.answer(f"🛑 Stop sent!\n✅ Sent: {cs}\n❌ Failed: {cf}\n\nNext SMS ke baad ruk jayega...", show_alert=True)
    try:
        await cq.message.edit_text(
            f"{em(EMOJI_CROSS,'🛑')} <b>Stopping...</b>\n━━━━━━━━━━━━━━━━━━\n"
            f"✅ Sent: <b>{cs}</b>\n❌ Failed: <b>{cf}</b>\n📊 Total: <b>{cs+cf}</b>\n"
            f"━━━━━━━━━━━━━━━━━━\n\n<i>Current SMS ke baad ruk jayega...</i>", parse_mode="HTML")
    except: pass

# ============ OWNER PANEL ============
@R.callback_query(F.data.in_({"owner:home","owner:refresh"}))
async def owner_home(cq, state):
    await state.clear(); d = load()
    if not is_owner(cq.from_user.id, d): await cq.answer("🚫 Owner only!", show_alert=True); return
    try: await cq.message.edit_text(owner_text(d), reply_markup=owner_kb(d), parse_mode="HTML")
    except TelegramBadRequest: pass

@R.callback_query(F.data == "admin:home")
async def admin_home(cq, state):
    await state.clear(); d = load()
    if not is_admin(cq.from_user.id, d): await cq.answer("🚫 Admin only!", show_alert=True); return
    try: await cq.message.edit_text(admin_text(d), reply_markup=admin_kb(d), parse_mode="HTML")
    except TelegramBadRequest: pass

@R.callback_query(F.data == "admin:refresh")
async def admin_refresh(cq, state):
    d = load()
    if not is_admin(cq.from_user.id, d): await cq.answer("🚫 Admin only!", show_alert=True); return
    await cq.answer("🔄")
    try: await cq.message.edit_text(admin_text(load()), reply_markup=admin_kb(load()), parse_mode="HTML")
    except TelegramBadRequest: pass

@R.callback_query(F.data.in_({"owner:free:on","owner:free:off"}))
async def owner_free(cq, state):
    d = load()
    if not is_owner(cq.from_user.id, d): await cq.answer("🚫 Owner only!", show_alert=True); return
    d["free_mode"] = (cq.data == "owner:free:on"); save(d)
    await cq.answer(f"✅ {'ON' if d['free_mode'] else 'OFF'}")
    try: await cq.message.edit_text(owner_text(load()), reply_markup=owner_kb(load()), parse_mode="HTML")
    except TelegramBadRequest: pass

# ============ OWNER SEND ============
@R.callback_query(F.data == "owner:send")
async def owner_send(cq, state):
    d = load()
    if not is_owner(cq.from_user.id, d): await cq.answer("🚫 Owner only!", show_alert=True); return
    await state.set_state(S.owner_send_number)
    await cq.message.edit_text(f"{em(EMOJI_CROWN,'👑')} <b>Owner SMS</b>\n\n{em(EMOJI_PHONE,'📞')} <b>1/4</b>\nTarget:",
        reply_markup=kb([(sc("cancel"), "owner:home")]), parse_mode="HTML")

@R.message(S.owner_send_number)
async def o_num(msg, state):
    n = msg.text.strip()
    if not n.replace("+","").replace(" ","").isdigit() or len(n) < 7:
        await msg.answer(f"{em(EMOJI_CROSS,'❌')} Invalid:"); return
    await state.update_data(number=n); await state.set_state(S.owner_send_message)
    await msg.answer(f"{em(EMOJI_CHECK,'✅')} {n}\n\n{em(EMOJI_STAR,'💬')} <b>2/4</b>",
        reply_markup=kb([(sc("cancel"), "owner:home")]), parse_mode="HTML")

@R.message(S.owner_send_message)
async def o_msg(msg, state):
    await state.update_data(message=msg.text.strip()); await state.set_state(S.owner_send_speed)
    await msg.answer(f"{em(EMOJI_ROCKET,'⚡')} <b>3/4 — Speed</b>", reply_markup=speed_kb("owner"), parse_mode="HTML")

@R.callback_query(F.data.in_({"owner:speed:fast","owner:speed:medium","owner:speed:slow"}))
async def o_sp(cq, state):
    mp = {"owner:speed:fast":SPEED_FAST,"owner:speed:medium":SPEED_MEDIUM,"owner:speed:slow":SPEED_SLOW}
    sel = mp.get(cq.data, SPEED_MEDIUM)
    await state.update_data(send_speed=sel); await state.set_state(S.owner_send_count)
    await cq.message.edit_text(f"{em(EMOJI_STAR,'📊')} <b>4/4 — Count</b>\n🔥 Devices: {len(get_cached_devices())}",
        reply_markup=kb([(sc("cancel"), "owner:home")]), parse_mode="HTML")

@R.message(S.owner_send_count)
async def o_cnt(msg, state):
    fsmd = await state.get_data()
    try:
        cnt = int(msg.text.strip())
        if cnt < 1: raise ValueError
    except: await msg.answer(f"{em(EMOJI_CROSS,'❌')} Valid:"); return
    await state.clear()
    devices = get_cached_devices()
    if not devices: await msg.answer(f"{em(EMOJI_WARNING,'😴')} Refresh first!", reply_markup=kb([(sc("owner"),"owner:home")]), parse_mode="HTML"); return
    await run_blast(msg.bot, msg, msg.from_user.id, fsmd.get("number",""), fsmd.get("message",""), cnt, devices, fsmd.get("send_speed", SPEED_DEFAULT))

# ============ ADMIN SEND ============
@R.callback_query(F.data == "admin:send")
async def a_send(cq, state):
    d = load()
    if not is_admin(cq.from_user.id, d): await cq.answer("🚫 Admin only!", show_alert=True); return
    await state.set_state(S.admin_send_number)
    await cq.message.edit_text(f"{em(EMOJI_SHIELD,'🛡')} <b>Admin SMS</b>\n\n📞 <b>1/4</b>\nTarget:",
        reply_markup=kb([(sc("cancel"), "admin:home")]), parse_mode="HTML")

@R.message(S.admin_send_number)
async def a_num(msg, state):
    n = msg.text.strip()
    if not n.replace("+","").replace(" ","").isdigit() or len(n) < 7:
        await msg.answer(f"{em(EMOJI_CROSS,'❌')} Invalid:"); return
    d = load()
    if n in PROTECTED_NUMBERS and not is_owner(msg.from_user.id, d) and msg.from_user.id != PROTECTED_NUMBERS[n]:
        await msg.answer(f"{em(EMOJI_LOCK,'🔒')} Protected!", parse_mode="HTML"); return
    await state.update_data(number=n); await state.set_state(S.admin_send_message)
    await msg.answer(f"{em(EMOJI_CHECK,'✅')} {mask_num(n)}\n\n{em(EMOJI_STAR,'💬')} <b>2/4</b>",
        reply_markup=kb([(sc("cancel"), "admin:home")]), parse_mode="HTML")

@R.message(S.admin_send_message)
async def a_msg(msg, state):
    await state.update_data(message=msg.text.strip()); await state.set_state(S.admin_send_speed)
    await msg.answer(f"{em(EMOJI_ROCKET,'⚡')} <b>3/4 — Speed</b>", reply_markup=speed_kb("admin"), parse_mode="HTML")

@R.callback_query(F.data.in_({"admin:speed:fast","admin:speed:medium","admin:speed:slow"}))
async def a_sp(cq, state):
    mp = {"admin:speed:fast":SPEED_FAST,"admin:speed:medium":SPEED_MEDIUM,"admin:speed:slow":SPEED_SLOW}
    sel = mp.get(cq.data, SPEED_MEDIUM)
    await state.update_data(send_speed=sel); await state.set_state(S.admin_send_count)
    await cq.message.edit_text(f"{em(EMOJI_STAR,'📊')} <b>4/4 — Count</b>\n🔥 Devices: {len(get_cached_devices())}",
        reply_markup=kb([(sc("cancel"), "admin:home")]), parse_mode="HTML")

@R.message(S.admin_send_count)
async def a_cnt(msg, state):
    fsmd = await state.get_data()
    try:
        cnt = int(msg.text.strip())
        if cnt < 1: raise ValueError
    except: await msg.answer(f"{em(EMOJI_CROSS,'❌')} Valid:"); return
    await state.clear()
    devices = get_cached_devices()
    if not devices: await msg.answer(f"{em(EMOJI_WARNING,'😴')} Refresh first!", reply_markup=kb([(sc("admin"),"admin:home")]), parse_mode="HTML"); return
    await run_blast(msg.bot, msg, msg.from_user.id, fsmd.get("number",""), fsmd.get("message",""), cnt, devices, fsmd.get("send_speed", SPEED_DEFAULT))

# ============ FIREBASE ============
@R.callback_query(F.data.startswith("owner:fb:menu"))
async def fb_menu(cq, state):
    d = load()
    if not is_owner(cq.from_user.id, d): await cq.answer("🚫 Owner only!", show_alert=True); return
    await state.clear()
    parts = cq.data.split(":"); page = int(parts[3]) if len(parts) > 3 else 0
    try: await cq.message.edit_text(
        f"{em(EMOJI_FIRE,'🔥')} <b>Firebase Manager</b>\n\nTotal: <b>{len(d.get('firebases',[]))}</b>\n<i>🔑 = auth, 🌐 = public</i>",
        reply_markup=fb_menu_kb(d, page), parse_mode="HTML")
    except TelegramBadRequest: pass

@R.callback_query(F.data == "owner:fb:refresh")
async def fb_refresh(cq, state):
    d = load()
    if not is_owner(cq.from_user.id, d): await cq.answer("🚫 Owner only!", show_alert=True); return
    await cq.answer("🔄 Scanning...", show_alert=False)
    try:
        devs = await get_devices(d, force=True)
        await cq.answer(f"✅ {len(devs)} devices online", show_alert=True)
    except Exception as e: await cq.answer(f"❌ {str(e)[:50]}", show_alert=True)
    d = load()
    try: await cq.message.edit_text(f"{em(EMOJI_FIRE,'🔥')} <b>Firebase Manager</b>\n\nTotal: <b>{len(d.get('firebases',[]))}</b>",
        reply_markup=fb_menu_kb(d, 0), parse_mode="HTML")
    except TelegramBadRequest: pass

@R.callback_query(F.data.startswith("owner:fb:copy:"))
async def fb_copy(cq, state):
    d = load()
    if not is_owner(cq.from_user.id, d): await cq.answer("🚫 Owner only!", show_alert=True); return
    fid = cq.data.split("owner:fb:copy:", 1)[1]
    fb = next((f for f in d.get("firebases",[]) if f["id"] == fid), None)
    if not fb: await cq.answer("❌ Not found", show_alert=True); return
    txt = f"{fb.get('label','')} | {fb.get('url','')}"
    if fb.get("secret"): txt += f" | {fb['secret']}"
    safe = txt.replace("&","&amp;").replace("<","&lt;").replace(">","&gt;")
    await cq.answer("📋 Copied!")
    try: await cq.message.answer(f"📋 <b>Firebase:</b>\n\n<code>{safe}</code>", parse_mode="HTML")
    except: pass

@R.callback_query(F.data.startswith("owner:fb:del:"))
async def fb_del(cq, state):
    d = load()
    if not is_owner(cq.from_user.id, d): await cq.answer("🚫 Owner only!", show_alert=True); return
    parts = cq.data.split(":"); fid = parts[3]; page = int(parts[4]) if len(parts) > 4 else 0
    if del_fb(fid):
        FB_DEVICE_COUNTS.pop(fid, None); await cq.answer("🗑 Removed!")
    else: await cq.answer("❌ Not found", show_alert=True)
    d = load()
    try: await cq.message.edit_text(f"{em(EMOJI_FIRE,'🔥')} <b>Firebase Manager</b>\n\nTotal: <b>{len(d.get('firebases',[]))}</b>",
        reply_markup=fb_menu_kb(d, page), parse_mode="HTML")
    except TelegramBadRequest: pass

@R.callback_query(F.data == "owner:fb:add")
async def fb_add(cq, state):
    d = load()
    if not is_owner(cq.from_user.id, d): await cq.answer("🚫 Owner only!", show_alert=True); return
    await state.set_state(S.add_firebase)
    await cq.message.edit_text(f"{em(EMOJI_FIRE,'🔥')} <b>Add Firebase</b>\n\nFormat:\n<code>URL | label | secret</code>\n(label & secret optional)\n\nExample:\n<code>https://abc.firebaseio.com | MyDB | mysecret</code>",
        reply_markup=kb([(sc("cancel"), "owner:fb:menu:0")]), parse_mode="HTML")

@R.message(S.add_firebase)
async def fb_add_done(msg, state):
    d = load()
    if not is_owner(msg.from_user.id, d): await state.clear(); return
    text = msg.text.strip(); parts = [p.strip() for p in text.split("|")]
    url = parts[0].rstrip("/")
    if not url.startswith("http"): await msg.answer(f"{em(EMOJI_CROSS,'❌')} Invalid URL"); return
    fb = {"id":f"fb_{int(time.time()*1000)}_{random.randint(100,999)}","url":url,
          "label":parts[1] if len(parts) > 1 else url[:40],"secret":parts[2] if len(parts) > 2 else ""}
    upsert_fb(fb); await state.clear()
    await msg.answer(f"{em(EMOJI_CHECK,'✅')} Added: <b>{fb['label']}</b>",
        reply_markup=kb([(sc("back"), "owner:fb:menu:0")]), parse_mode="HTML")

@R.callback_query(F.data == "owner:fb:add_file")
async def fb_file(cq, state):
    d = load()
    if not is_owner(cq.from_user.id, d): await cq.answer("🚫 Owner only!", show_alert=True); return
    await state.set_state(S.add_firebase_file)
    await cq.message.edit_text(f"{em(EMOJI_FIRE,'🔥')} <b>Bulk Import</b>\n\n.txt file bhejo. Har line:\n<code>URL | label | secret</code>",
        reply_markup=kb([(sc("cancel"), "owner:fb:menu:0")]), parse_mode="HTML")

@R.message(S.add_firebase_file)
async def fb_file_done(msg, state):
    d = load()
    if not is_owner(msg.from_user.id, d): await state.clear(); return
    if not msg.document: await msg.answer(f"{em(EMOJI_CROSS,'❌')} Send .txt"); return
    try:
        f = await msg.bot.get_file(msg.document.file_id)
        path = f"/tmp/fb_{msg.from_user.id}.txt"
        await msg.bot.download_file(f.file_path, path)
        new_fbs = []
        with open(path, "r", encoding="utf-8") as fh:
            for line in fh:
                line = line.strip()
                if not line or line.startswith("#"): continue
                parts = [p.strip() for p in line.split("|")]
                url = parts[0].rstrip("/")
                if not url.startswith("http"): continue
                new_fbs.append({"id":f"fb_{int(time.time()*1000)}_{random.randint(100,999)}","url":url,
                    "label":parts[1] if len(parts) > 1 else url[:40],"secret":parts[2] if len(parts) > 2 else ""})
        os.remove(path); n = bulk_import_fb(new_fbs); await state.clear()
        await msg.answer(f"{em(EMOJI_CHECK,'✅')} Imported <b>{n}</b> firebases.",
            reply_markup=kb([(sc("back"), "owner:fb:menu:0")]), parse_mode="HTML")
    except Exception as e:
        await state.clear(); await msg.answer(f"{em(EMOJI_CROSS,'❌')} Error: {str(e)[:100]}")

# ============ VIDEOS ============
@R.callback_query(F.data == "owner:videos:menu")
async def videos_menu(cq, state):
    d = load()
    if not is_admin(cq.from_user.id, d): await cq.answer("🚫 Access!", show_alert=True); return
    try: await cq.message.edit_text(f"{em(EMOJI_VIDEO,'📹')} <b>Video Manager</b>\n\nTotal: <b>{len(d.get('videos',[]))}</b>",
        reply_markup=videos_kb(d), parse_mode="HTML")
    except TelegramBadRequest: pass

@R.callback_query(F.data == "owner:videos:add")
async def videos_add(cq, state):
    d = load()
    if not is_admin(cq.from_user.id, d): await cq.answer("🚫 Access!", show_alert=True); return
    await state.set_state(S.add_video)
    await cq.message.edit_text(f"{em(EMOJI_VIDEO,'📹')} <b>Add Video</b>\n\nVideo bhejo:",
        reply_markup=kb([(sc("cancel"), "owner:videos:menu")]), parse_mode="HTML")

@R.message(S.add_video)
async def videos_done(msg, state):
    d = load()
    if not is_admin(msg.from_user.id, d): await state.clear(); return
    fid = None
    if msg.video: fid = msg.video.file_id
    elif msg.document and msg.document.mime_type and msg.document.mime_type.startswith("video"): fid = msg.document.file_id
    elif msg.text: fid = msg.text.strip()
    if not fid: await msg.answer(f"{em(EMOJI_CROSS,'❌')} Send valid video"); return
    d.setdefault("videos", []).append(fid); save(d); await state.clear()
    await msg.answer(f"{em(EMOJI_CHECK,'✅')} Saved!", reply_markup=videos_kb(load()), parse_mode="HTML")

@R.callback_query(F.data.startswith("owner:videos:del:"))
async def videos_del(cq, state):
    d = load()
    if not is_admin(cq.from_user.id, d): await cq.answer("🚫 Access!", show_alert=True); return
    idx = int(cq.data.split(":")[-1]); vids = d.get("videos", [])
    if 0 <= idx < len(vids): vids.pop(idx); d["videos"] = vids; save(d); await cq.answer("🗑 Removed!")
    await videos_menu(cq, state)

@R.callback_query(F.data == "owner:videos:bulk_del")
async def videos_bulk(cq, state):
    d = load()
    if not is_admin(cq.from_user.id, d): await cq.answer("🚫 Access!", show_alert=True); return
    d["videos"] = []; save(d); await cq.answer("🗑 All deleted!", show_alert=True)
    await videos_menu(cq, state)

@R.callback_query(F.data == "user:random_video")
async def user_video(cq, state):
    d = load()
    if not d.get("videos"): await cq.answer("❌ No videos!", show_alert=True); return
    await cq.answer("📹 Sending...")
    await send_rand_video(cq.bot, cq.message.chat.id, caption=f"{em(EMOJI_VIDEO,'📹')} Enjoy!")

# ============ OWNERS ============
@R.callback_query(F.data == "owner:owners:menu")
async def owners_menu(cq, state):
    d = load()
    if not is_owner(cq.from_user.id, d): await cq.answer("🚫 Owner only!", show_alert=True); return
    try: await cq.message.edit_text(f"{em(EMOJI_CROWN,'👑')} <b>Super Admins</b>\n\nTotal: <b>{len(d.get('owners',[]))}</b>/6",
        reply_markup=owners_menu_kb(d), parse_mode="HTML")
    except TelegramBadRequest: pass

@R.callback_query(F.data == "owner:owners:add")
async def owners_add(cq, state):
    d = load()
    if not is_owner(cq.from_user.id, d): await cq.answer("🚫 Owner only!", show_alert=True); return
    if len(d.get("owners", [])) >= 6: await cq.answer("❌ Max 6!", show_alert=True); return
    await state.set_state(S.add_owner)
    await cq.message.edit_text(f"{em(EMOJI_CROWN,'👑')} <b>Add Super Admin</b>\n\nUser ID:",
        reply_markup=kb([(sc("cancel"), "owner:owners:menu")]), parse_mode="HTML")

@R.message(S.add_owner)
async def owners_add_done(msg, state):
    d = load()
    if not is_owner(msg.from_user.id, d): await state.clear(); return
    try: uid = int(msg.text.strip())
    except: await msg.answer(f"{em(EMOJI_CROSS,'❌')} Valid ID"); return
    if uid in d.get("owners", []): await msg.answer(f"{em(EMOJI_CROSS,'❌')} Already!"); await state.clear(); return
    d["owners"].append(uid); save(d); await state.clear()
    await msg.answer(f"{em(EMOJI_CHECK,'✅')} Added: <code>{uid}</code>", reply_markup=owners_menu_kb(load()), parse_mode="HTML")

@R.callback_query(F.data.startswith("owner:owners:del:"))
async def owners_del(cq, state):
    d = load()
    if not is_owner(cq.from_user.id, d): await cq.answer("🚫 Owner only!", show_alert=True); return
    t = int(cq.data.split(":")[-1])
    if t == MAIN_OWNER: await cq.answer("❌ Main!", show_alert=True); return
    if t in d.get("owners", []): d["owners"].remove(t); save(d); await cq.answer(f"✅ Removed")
    await owners_menu(cq, state)

# ============ ADMINS ============
@R.callback_query(F.data == "owner:admins:menu")
async def admins_menu(cq, state):
    d = load()
    if not is_owner(cq.from_user.id, d): await cq.answer("🚫 Owner only!", show_alert=True); return
    try: await cq.message.edit_text(f"{em(EMOJI_SHIELD,'🛡')} <b>Admins</b>\n\nTotal: <b>{len(d.get('admins',[]))}</b>",
        reply_markup=admins_menu_kb(d), parse_mode="HTML")
    except TelegramBadRequest: pass

@R.callback_query(F.data == "owner:admins:add")
async def admins_add(cq, state):
    d = load()
    if not is_owner(cq.from_user.id, d): await cq.answer("🚫 Owner only!", show_alert=True); return
    await state.set_state(S.add_admin)
    await cq.message.edit_text(f"{em(EMOJI_SHIELD,'🛡')} <b>Add Admin</b>\n\nUser ID:",
        reply_markup=kb([(sc("cancel"), "owner:admins:menu")]), parse_mode="HTML")

@R.message(S.add_admin)
async def admins_add_done(msg, state):
    d = load()
    if not is_owner(msg.from_user.id, d): await state.clear(); return
    try: uid = int(msg.text.strip())
    except: await msg.answer(f"{em(EMOJI_CROSS,'❌')} Valid ID"); return
    if uid in d.get("admins", []): await msg.answer(f"{em(EMOJI_CROSS,'❌')} Already!"); await state.clear(); return
    d.setdefault("admins", []).append(uid); save(d); await state.clear()
    await msg.answer(f"{em(EMOJI_CHECK,'✅')} Admin: <code>{uid}</code>", reply_markup=admins_menu_kb(load()), parse_mode="HTML")

@R.callback_query(F.data.startswith("owner:admins:del:"))
async def admins_del(cq, state):
    d = load()
    if not is_owner(cq.from_user.id, d): await cq.answer("🚫 Owner only!", show_alert=True); return
    t = int(cq.data.split(":")[-1])
    if t in d.get("admins", []): d["admins"].remove(t); save(d); await cq.answer(f"✅ Removed")
    await admins_menu(cq, state)

# ============ USERS ============
@R.callback_query(F.data == "owner:users:list")
async def owner_users(cq, state):
    d = load()
    if not is_owner(cq.from_user.id, d): await cq.answer("🚫 Owner only!", show_alert=True); return
    text, mk = users_kb(d, "owner", 0)
    try: await cq.message.edit_text(text, reply_markup=mk, parse_mode="HTML")
    except TelegramBadRequest: pass

@R.callback_query(F.data.startswith("owner:users:pg:"))
async def owner_users_pg(cq, state):
    d = load()
    if not is_owner(cq.from_user.id, d): await cq.answer("🚫 Owner only!", show_alert=True); return
    page = int(cq.data.split(":")[-1]); text, mk = users_kb(d, "owner", page)
    try: await cq.message.edit_text(text, reply_markup=mk, parse_mode="HTML")
    except TelegramBadRequest: pass

@R.callback_query(F.data == "admin:users:list")
async def admin_users(cq, state):
    d = load()
    if not is_admin(cq.from_user.id, d): await cq.answer("🚫 Admin!", show_alert=True); return
    text, mk = users_kb(d, "admin", 0)
    try: await cq.message.edit_text(text, reply_markup=mk, parse_mode="HTML")
    except TelegramBadRequest: pass

@R.callback_query(F.data.startswith("admin:users:pg:"))
async def admin_users_pg(cq, state):
    d = load()
    if not is_admin(cq.from_user.id, d): await cq.answer("🚫 Admin!", show_alert=True); return
    page = int(cq.data.split(":")[-1]); text, mk = users_kb(d, "admin", page)
    try: await cq.message.edit_text(text, reply_markup=mk, parse_mode="HTML")
    except TelegramBadRequest: pass

# ============ BAN ============
@R.callback_query(F.data.in_({"owner:ban","admin:ban"}))
async def ban_start(cq, state):
    d = load()
    if not is_admin(cq.from_user.id, d): await cq.answer("🚫 Admin!", show_alert=True); return
    prefix = "owner" if cq.data.startswith("owner") else "admin"
    await state.set_state(S.ban_user)
    await cq.message.edit_text(f"{em(EMOJI_CROSS,'🚫')} <b>Ban User</b>\n\nUser ID:",
        reply_markup=kb([(sc("cancel"), f"{prefix}:home")]), parse_mode="HTML")

@R.message(S.ban_user)
async def ban_done(msg, state):
    d = load()
    if not is_admin(msg.from_user.id, d): await state.clear(); return
    try: uid = int(msg.text.strip())
    except: await msg.answer(f"{em(EMOJI_CROSS,'❌')} Valid ID"); return
    if is_owner(uid, d): await msg.answer(f"{em(EMOJI_CROSS,'❌')} Cannot ban owner!"); await state.clear(); return
    d.setdefault("banned", [])
    if uid not in d["banned"]: d["banned"].append(uid); save(d)
    await state.clear()
    await msg.answer(f"{em(EMOJI_CHECK,'✅')} Banned: <code>{uid}</code>", reply_markup=kb([(sc("back"), "owner:home")]), parse_mode="HTML")

@R.callback_query(F.data.in_({"owner:unban:menu","admin:unban:menu"}))
async def unban_menu(cq, state):
    d = load()
    if not is_admin(cq.from_user.id, d): await cq.answer("🚫 Admin!", show_alert=True); return
    prefix = "owner" if cq.data.startswith("owner") else "admin"
    try: await cq.message.edit_text(f"{em(EMOJI_CHECK,'✅')} <b>Unban</b>\n\nBanned: <b>{len(d.get('banned',[]))}</b>",
        reply_markup=unban_kb(d, prefix), parse_mode="HTML")
    except TelegramBadRequest: pass

@R.callback_query(F.data.regexp(r"^(owner|admin):unban:do:\d+$"))
async def unban_do(cq, state):
    d = load()
    if not is_admin(cq.from_user.id, d): await cq.answer("🚫 Admin!", show_alert=True); return
    t = int(cq.data.split(":")[-1])
    if t in d.get("banned", []): d["banned"].remove(t); save(d); await cq.answer(f"✅ Unbanned", show_alert=True)
    await unban_menu(cq, state)

# ============ BROADCAST ============
@R.callback_query(F.data.in_({"owner:broadcast","admin:broadcast"}))
async def bc_start(cq, state):
    d = load()
    if not is_admin(cq.from_user.id, d): await cq.answer("🚫 Admin!", show_alert=True); return
    prefix = "owner" if cq.data.startswith("owner") else "admin"
    await state.set_state(S.broadcast)
    await cq.message.edit_text(f"{em(EMOJI_BELL,'📢')} <b>Broadcast</b>\n\nMessage:",
        reply_markup=kb([(sc("cancel"), f"{prefix}:home")]), parse_mode="HTML")

@R.message(S.broadcast)
async def bc_done(msg, state):
    d = load()
    if not is_admin(msg.from_user.id, d): await state.clear(); return
    txt = msg.text.strip(); await state.clear()
    await msg.answer(f"{em(EMOJI_ROCKET,'🚀')} Broadcasting to {len(d.get('users',{}))}...")
    ok = fail = 0
    for uid_str in d.get("users", {}):
        try: await msg.bot.send_message(int(uid_str), txt, parse_mode="HTML"); ok += 1
        except: fail += 1
        await asyncio.sleep(0.05)
    await msg.answer(f"{em(EMOJI_CHECK,'✅')} Done\n📤 {ok} | ❌ {fail}", reply_markup=kb([(sc("back"), "owner:home")]), parse_mode="HTML")

# ============ STATS ============
@R.callback_query(F.data.in_({"owner:stats","admin:stats"}))
async def stats_view(cq, state):
    d = load()
    if not is_admin(cq.from_user.id, d): await cq.answer("🚫 Admin!", show_alert=True); return
    prefix = "owner" if cq.data.startswith("owner") else "admin"
    try: await cq.message.edit_text(api_stats_text(d), reply_markup=kb([(sc("back"), f"{prefix}:home")]), parse_mode="HTML")
    except TelegramBadRequest: pass

@R.callback_query(F.data == "owner:activity")
async def activity(cq, state):
    d = load()
    if not is_owner(cq.from_user.id, d): await cq.answer("🚫 Owner!", show_alert=True); return
    logs = d.get("activity_log", [])[-15:]
    if not logs:
        try: await cq.message.edit_text(f"{em(EMOJI_GEAR,'📜')} Empty", reply_markup=kb([(sc("back"), "owner:home")]), parse_mode="HTML")
        except: pass
        return
    lines = [f"{em(EMOJI_GEAR,'📜')} <b>Last 15</b>\n"]
    for e in reversed(logs):
        lines.append(f"• <b>{e.get('action','?')}</b> — {e.get('uid','?')} — {fmt_time(e.get('timestamp',0))}\n  <i>{e.get('details','')[:60]}</i>")
    try: await cq.message.edit_text("\n".join(lines), reply_markup=kb([(sc("back"), "owner:home")]), parse_mode="HTML")
    except: pass

# ============ PRICING ============
@R.callback_query(F.data == "owner:pricing:menu")
async def pricing_menu(cq, state):
    d = load()
    if not is_owner(cq.from_user.id, d): await cq.answer("🚫 Owner!", show_alert=True); return
    plans = d.get("pricing", {}).get("plans", [])
    lines = [f"{em(EMOJI_MONEY,'💳')} <b>Pricing</b>\n"]
    if not plans: lines.append("<i>No plans</i>")
    for i, p in enumerate(plans, 1):
        lines.append(f"{i}. <b>{p.get('name','?')}</b> — {p.get('credits',0)} cr — ₹{p.get('price',0)}")
    rows = [[btn("ᴀᴅᴅ ᴘʟᴀɴ","owner:pricing:add",EMOJI_CHECK,"➕")]]
    for i in range(len(plans)): rows.append([btn(f"ᴅᴇʟ #{i+1}",f"owner:pricing:del:{i}",EMOJI_CROSS,"🗑")])
    rows.append([btn("ʙᴀᴄᴋ","owner:home",EMOJI_GEAR,"🔙")])
    try: await cq.message.edit_text("\n".join(lines), reply_markup=InlineKeyboardMarkup(inline_keyboard=rows), parse_mode="HTML")
    except: pass

@R.callback_query(F.data == "owner:pricing:add")
async def pricing_add(cq, state):
    await state.set_state(S.add_plan_name)
    await cq.message.edit_text(f"💳 <b>Plan 1/4</b>\n\nName:", reply_markup=kb([(sc("cancel"), "owner:pricing:menu")]), parse_mode="HTML")

@R.message(S.add_plan_name)
async def p_name(msg, state):
    await state.update_data(plan_name=msg.text.strip()); await state.set_state(S.add_plan_price)
    await msg.answer(f"💳 <b>Plan 2/4</b>\n\nPrice (₹):")

@R.message(S.add_plan_price)
async def p_price(msg, state):
    try: p = float(msg.text.strip())
    except: await msg.answer("❌ Number:"); return
    await state.update_data(plan_price=p); await state.set_state(S.add_plan_credits)
    await msg.answer(f"💳 <b>Plan 3/4</b>\n\nCredits:")

@R.message(S.add_plan_credits)
async def p_credits(msg, state):
    try: c = int(msg.text.strip())
    except: await msg.answer("❌ Number:"); return
    await state.update_data(plan_credits=c); await state.set_state(S.add_plan_link)
    await msg.answer(f"💳 <b>Plan 4/4</b>\n\nPayment link (or /skip):")

@R.message(S.add_plan_link)
async def p_link(msg, state):
    fsmd = await state.get_data()
    link = "" if msg.text.strip().lower() == "/skip" else msg.text.strip()
    d = load()
    d.setdefault("pricing", {}).setdefault("plans", []).append({
        "name":fsmd.get("plan_name","Plan"),"price":fsmd.get("plan_price",0),
        "credits":fsmd.get("plan_credits",0),"link":link})
    save(d); await state.clear()
    await msg.answer(f"✅ Added!", reply_markup=kb([(sc("back"), "owner:pricing:menu")]), parse_mode="HTML")

@R.callback_query(F.data.startswith("owner:pricing:del:"))
async def pricing_del(cq, state):
    d = load()
    if not is_owner(cq.from_user.id, d): await cq.answer("🚫 Owner!", show_alert=True); return
    idx = int(cq.data.split(":")[-1]); plans = d.get("pricing", {}).get("plans", [])
    if 0 <= idx < len(plans): plans.pop(idx); save(d); await cq.answer("🗑")
    await pricing_menu(cq, state)

# ============ REDEEM ============
@R.callback_query(F.data == "owner:redeem:menu")
async def redeem_menu(cq, state):
    d = load()
    if not is_owner(cq.from_user.id, d): await cq.answer("🚫 Owner!", show_alert=True); return
    codes = d.get("redeem_codes", {})
    lines = [f"{em(EMOJI_GIFT,'🎁')} <b>Redeem</b>\n\nTotal: <b>{len(codes)}</b>\n"]
    for code, info in list(codes.items())[:10]:
        lines.append(f"• <code>{code}</code> — {info.get('credits',0)} cr × {info.get('uses_left',0)}")
    rows = [[btn("ɢᴇɴ ᴄᴏᴅᴇ","owner:redeem:gen",EMOJI_CHECK,"➕")],
            [btn("ʙᴀᴄᴋ","owner:home",EMOJI_GEAR,"🔙")]]
    try: await cq.message.edit_text("\n".join(lines), reply_markup=InlineKeyboardMarkup(inline_keyboard=rows), parse_mode="HTML")
    except: pass

@R.callback_query(F.data == "owner:redeem:gen")
async def redeem_gen(cq, state):
    await state.set_state(S.gen_redeem_credits)
    await cq.message.edit_text(f"🎁 <b>1/2</b>\n\nCredits per use:", reply_markup=kb([(sc("cancel"), "owner:redeem:menu")]), parse_mode="HTML")

@R.message(S.gen_redeem_credits)
async def r_credits(msg, state):
    try: c = int(msg.text.strip())
    except: await msg.answer("❌ Number:"); return
    await state.update_data(redeem_credits=c); await state.set_state(S.gen_redeem_uses)
    await msg.answer(f"🎁 <b>2/2</b>\n\nMax uses:")

@R.message(S.gen_redeem_uses)
async def r_uses(msg, state):
    try: u = int(msg.text.strip())
    except: await msg.answer("❌ Number:"); return
    fsmd = await state.get_data(); credits = fsmd.get("redeem_credits", 1)
    code = "GIFT" + "".join(random.choices(string.ascii_uppercase + string.digits, k=8))
    d = load()
    d.setdefault("redeem_codes", {})[code] = {"credits":credits,"uses_left":u,"total_uses":u,
        "created_by":msg.from_user.id,"created_at":int(time.time())}
    save(d); await state.clear()
    await msg.answer(f"{em(EMOJI_GIFT,'🎁')} <b>Code Generated!</b>\n\n<code>{code}</code>\n💰 {credits} cr × {u} uses",
        reply_markup=kb([(sc("back"), "owner:redeem:menu")]), parse_mode="HTML")

# ============ CREDITS ADD/DEDUCT ============
@R.callback_query(F.data == "owner:credits:add")
async def credits_add(cq, state):
    d = load()
    if not is_owner(cq.from_user.id, d): await cq.answer("🚫 Owner!", show_alert=True); return
    await state.set_state(S.add_credits_uid)
    await cq.message.edit_text(f"{em(EMOJI_MONEY,'💰')} <b>Add Credits 1/2</b>\n\nUser ID:",
        reply_markup=kb([(sc("cancel"), "owner:home")]), parse_mode="HTML")

@R.message(S.add_credits_uid)
async def ca_uid(msg, state):
    d = load()
    if not is_owner(msg.from_user.id, d): await state.clear(); return
    try: t = int(msg.text.strip())
    except: await msg.answer(f"{em(EMOJI_CROSS,'❌')} Valid ID"); return
    if str(t) not in d.get("users", {}): await msg.answer(f"{em(EMOJI_CROSS,'❌')} Not found"); return
    await state.update_data(target_uid=t); await state.set_state(S.add_credits_amount)
    await msg.answer(f"{em(EMOJI_MONEY,'💰')} <b>2/2</b>\n\nUser: <code>{t}</code>\nCurrent: <b>{get_credits(t, d)}</b>\n\nAmount?")

@R.message(S.add_credits_amount)
async def ca_amt(msg, state):
    d = load()
    if not is_owner(msg.from_user.id, d): await state.clear(); return
    try:
        amt = int(msg.text.strip())
        if amt <= 0: raise ValueError
    except: await msg.answer(f"{em(EMOJI_CROSS,'❌')} Positive number"); return
    fsmd = await state.get_data(); t = fsmd.get("target_uid")
    add_credits(t, amt, d); save(d); await state.clear()
    await msg.answer(f"{em(EMOJI_CHECK,'✅')} Added!\nUser: <code>{t}</code>\n+{amt}\nNew: <b>{get_credits(t, d)}</b>",
        reply_markup=kb([(sc("back"), "owner:home")]), parse_mode="HTML")
    try: await msg.bot.send_message(t, f"{em(EMOJI_GIFT,'🎉')} +{amt} credits!\nBalance: {get_credits(t, d)}", parse_mode="HTML")
    except: pass

@R.callback_query(F.data == "owner:credits:deduct")
async def credits_ded(cq, state):
    d = load()
    if not is_owner(cq.from_user.id, d): await cq.answer("🚫 Owner!", show_alert=True); return
    await state.set_state(S.deduct_credits_uid)
    await cq.message.edit_text(f"{em(EMOJI_MONEY,'💰')} <b>Deduct 1/2</b>\n\nUser ID:",
        reply_markup=kb([(sc("cancel"), "owner:home")]), parse_mode="HTML")

@R.message(S.deduct_credits_uid)
async def cd_uid(msg, state):
    d = load()
    if not is_owner(msg.from_user.id, d): await state.clear(); return
    try: t = int(msg.text.strip())
    except: await msg.answer(f"{em(EMOJI_CROSS,'❌')} Valid ID"); return
    if str(t) not in d.get("users", {}): await msg.answer(f"{em(EMOJI_CROSS,'❌')} Not found"); return
    await state.update_data(target_uid=t); await state.set_state(S.deduct_credits_amount)
    await msg.answer(f"{em(EMOJI_MONEY,'💰')} <b>2/2</b>\n\nUser: <code>{t}</code>\nCurrent: <b>{get_credits(t, d)}</b>\n\nDeduct?")

@R.message(S.deduct_credits_amount)
async def cd_amt(msg, state):
    d = load()
    if not is_owner(msg.from_user.id, d): await state.clear(); return
    try:
        amt = int(msg.text.strip())
        if amt <= 0: raise ValueError
    except: await msg.answer(f"{em(EMOJI_CROSS,'❌')} Positive number"); return
    fsmd = await state.get_data(); t = fsmd.get("target_uid")
    cur = get_credits(t, d); actual = min(amt, cur)
    if actual <= 0: await msg.answer(f"{em(EMOJI_CROSS,'❌')} No credits"); await state.clear(); return
    deduct_credits(t, actual, d); save(d); await state.clear()
    await msg.answer(f"{em(EMOJI_CHECK,'✅')} Deducted!\n-{actual}\nNew: <b>{get_credits(t, d)}</b>",
        reply_markup=kb([(sc("back"), "owner:home")]), parse_mode="HTML")

# ============ ADD/DEDUCT ALL ============
@R.callback_query(F.data == "owner:add_all_credits")
async def add_all(cq, state):
    d = load()
    if not is_owner(cq.from_user.id, d): await cq.answer("🚫 Owner!", show_alert=True); return
    await state.set_state(S.add_all_credits_amount)
    await cq.message.edit_text(f"{em(EMOJI_MONEY,'💰')} <b>Add ALL</b>\n\nCredits per user:", reply_markup=kb([(sc("cancel"), "owner:home")]), parse_mode="HTML")

@R.message(S.add_all_credits_amount)
async def add_all_done(msg, state):
    d = load()
    if not is_owner(msg.from_user.id, d): await state.clear(); return
    try:
        amt = int(msg.text.strip())
        if amt <= 0: raise ValueError
    except: await msg.answer(f"{em(EMOJI_CROSS,'❌')} Positive"); return
    await state.clear()
    users = d.get("users", {})
    if not users: await msg.answer(f"{em(EMOJI_CROSS,'❌')} No users"); return
    for uid_str in users: add_credits(int(uid_str), amt, d)
    save(d)
    ok = 0
    for uid_str in users:
        try: await msg.bot.send_message(int(uid_str), f"{em(EMOJI_GIFT,'🎉')} +{amt} credits!", parse_mode="HTML"); ok += 1; await asyncio.sleep(0.05)
        except: pass
    await msg.answer(f"{em(EMOJI_CHECK,'✅')} Added {amt} to {len(users)} users. Notified: {ok}",
        reply_markup=kb([(sc("back"), "owner:home")]), parse_mode="HTML")

@R.callback_query(F.data == "owner:deduct_all_credits")
async def ded_all(cq, state):
    d = load()
    if not is_owner(cq.from_user.id, d): await cq.answer("🚫 Owner!", show_alert=True); return
    await state.set_state(S.deduct_all_credits_amount)
    await cq.message.edit_text(f"{em(EMOJI_MONEY,'💰')} <b>Deduct ALL</b>\n\nCredits per user:", reply_markup=kb([(sc("cancel"), "owner:home")]), parse_mode="HTML")

@R.message(S.deduct_all_credits_amount)
async def ded_all_done(msg, state):
    d = load()
    if not is_owner(msg.from_user.id, d): await state.clear(); return
    try:
        amt = int(msg.text.strip())
        if amt <= 0: raise ValueError
    except: await msg.answer(f"{em(EMOJI_CROSS,'❌')} Positive"); return
    await state.clear()
    users = d.get("users", {}); owners = d.get("owners", [MAIN_OWNER]); admins = d.get("admins", [])
    n = 0; total = 0
    for uid_str, ud in users.items():
        uid = int(uid_str)
        if uid in owners or uid in admins: continue
        cur = ud.get("credits", 0)
        if cur > 0:
            actual = min(amt, cur)
            ud["credits"] = cur - actual; n += 1; total += actual
    save(d)
    await msg.answer(f"{em(EMOJI_CHECK,'✅')} Deducted {total} from {n} users",
        reply_markup=kb([(sc("back"), "owner:home")]), parse_mode="HTML")

# ============ FORCE JOIN ============
@R.callback_query(F.data == "owner:fj:menu")
async def fj_menu(cq, state):
    d = load()
    if not is_owner(cq.from_user.id, d): await cq.answer("🚫 Owner!", show_alert=True); return
    fj = d.get("force_join", {})
    st = "🟢 ON" if fj.get("enabled") else "🔴 OFF"
    lines = [f"{em(EMOJI_BELL,'📢')} <b>Force Join</b>\n\nStatus: {st}\n"]
    for ch in fj.get("channels", []): lines.append(f"• {ch.get('title','Ch')} — <code>{ch.get('id')}</code>")
    rows = [[btn("ᴛᴏɢɢʟᴇ","owner:fj:toggle",EMOJI_GEAR,"🔁")],
            [btn("ᴀᴅᴅ ᴄʜᴀɴɴᴇʟ","owner:fj:add",EMOJI_CHECK,"➕")],
            [btn("ʙᴀᴄᴋ","owner:home",EMOJI_GEAR,"🔙")]]
    try: await cq.message.edit_text("\n".join(lines), reply_markup=InlineKeyboardMarkup(inline_keyboard=rows), parse_mode="HTML")
    except: pass

@R.callback_query(F.data == "owner:fj:toggle")
async def fj_toggle(cq, state):
    d = load()
    if not is_owner(cq.from_user.id, d): await cq.answer("🚫 Owner!", show_alert=True); return
    fj = d.setdefault("force_join", {"enabled":False,"channels":[]})
    fj["enabled"] = not fj.get("enabled", False); save(d)
    await cq.answer(f"{'✅ Enabled' if fj['enabled'] else '❌ Disabled'}")
    await fj_menu(cq, state)

@R.callback_query(F.data == "owner:fj:add")
async def fj_add(cq, state):
    await state.set_state(S.fj_add_channel)
    await cq.message.edit_text(f"{em(EMOJI_BELL,'📢')} <b>Add Channel 1/2</b>\n\nChannel ID (-100...):",
        reply_markup=kb([(sc("cancel"), "owner:fj:menu")]), parse_mode="HTML")

@R.message(S.fj_add_channel)
async def fj_ch(msg, state):
    try: ch = int(msg.text.strip())
    except: await msg.answer(f"{em(EMOJI_CROSS,'❌')} Valid ID"); return
    await state.update_data(fj_ch=ch); await state.set_state(S.fj_add_link)
    await msg.answer(f"{em(EMOJI_BELL,'📢')} <b>2/2</b>\n\nLink (t.me/...):")

@R.message(S.fj_add_link)
async def fj_lnk(msg, state):
    link = msg.text.strip(); fsmd = await state.get_data(); d = load()
    d.setdefault("force_join", {"enabled":False,"channels":[]})
    d["force_join"].setdefault("channels", []).append({"id":fsmd.get("fj_ch"),"title":f"Ch {len(d['force_join']['channels'])+1}",
        "link":link,"required":True})
    save(d); await state.clear()
    await msg.answer(f"{em(EMOJI_CHECK,'✅')} Added!", reply_markup=kb([(sc("back"), "owner:fj:menu")]), parse_mode="HTML")

# ============ SETTINGS / SMS HISTORY / PROTECT / TRACK / TRANSFER / INFO / REDEEM / REFER ============
@R.callback_query(F.data == "owner:settings")
async def settings(cq, state):
    d = load()
    if not is_owner(cq.from_user.id, d): await cq.answer("🚫 Owner!", show_alert=True); return
    s = d.get("settings", {})
    try: await cq.message.edit_text(
        f"{em(EMOJI_GEAR,'⚙️')} <b>Settings</b>\n\n• Ref credits: <b>{s.get('ref_credits',3)}</b>\n• Max owners: <b>{s.get('max_owners',6)}</b>",
        reply_markup=kb([(sc("back"), "owner:home")]), parse_mode="HTML")
    except: pass

@R.callback_query(F.data == "owner:sms_history")
async def sms_hist(cq, state):
    d = load()
    if not is_owner(cq.from_user.id, d): await cq.answer("🚫 Owner!", show_alert=True); return
    hist = d.get("sms_history", {}); total = sum(len(v) for v in hist.values())
    lines = [f"{em(EMOJI_STAR,'📋')} <b>SMS History</b>\n\nTotal: <b>{total}</b>\n"]
    for uid_str, entries in list(hist.items())[:5]:
        if entries:
            last = entries[-1]
            lines.append(f"• <code>{uid_str}</code>: {len(entries)} (last: {fmt_time(last.get('timestamp',0))})")
    try: await cq.message.edit_text("\n".join(lines), reply_markup=kb([(sc("back"), "owner:home")]), parse_mode="HTML")
    except: pass

@R.callback_query(F.data == "owner:protect")
async def protect_start(cq, state):
    d = load()
    if not is_owner(cq.from_user.id, d): await cq.answer("🚫 Owner!", show_alert=True); return
    await state.set_state(S.protect_number)
    await cq.message.edit_text(f"{em(EMOJI_LOCK,'🔒')} <b>Protect Number</b>\n\nNumber:", reply_markup=kb([(sc("cancel"), "owner:home")]), parse_mode="HTML")

@R.message(S.protect_number)
async def protect_done(msg, state):
    d = load()
    if not is_owner(msg.from_user.id, d): await state.clear(); return
    n = msg.text.strip()
    if not n.replace("+","").replace(" ","").isdigit() or len(n) < 7:
        await msg.answer(f"{em(EMOJI_CROSS,'❌')} Invalid"); return
    PROTECTED_NUMBERS[n] = msg.from_user.id; d["protected_numbers"] = PROTECTED_NUMBERS; save(d); await state.clear()
    await msg.answer(f"{em(EMOJI_LOCK,'🔒')} Protected: <code>{n}</code>", reply_markup=kb([(sc("back"), "owner:home")]), parse_mode="HTML")

@R.callback_query(F.data == "owner:protected_list")
async def protected_list(cq, state):
    d = load(); uid = cq.from_user.id
    if not is_admin(uid, d): await cq.answer("🚫", show_alert=True); return
    protected = d.get("protected_numbers", {})
    if not protected:
        try: await cq.message.edit_text(f"{em(EMOJI_LOCK,'🔐')} <b>Protected</b>\n\n❌ None",
            reply_markup=kb([(sc("back"), "owner:home")]), parse_mode="HTML")
        except: pass
        return
    lines = [f"{em(EMOJI_LOCK,'🔐')} <b>Protected</b>\n"]
    io = is_owner(uid, d) or is_main_owner(uid)
    for n, p in protected.items():
        disp = n if io else mask_num(n)
        lines.append(f"📞 <code>{disp}</code> — by <code>{p}</code>")
    rows = []
    if io: rows.append([btn("ʀᴇᴍᴏᴠᴇ","owner:protected_remove",EMOJI_CROSS,"🗑")])
    rows.append([btn("ʙᴀᴄᴋ","owner:home",EMOJI_GEAR,"🔙")])
    try: await cq.message.edit_text("\n".join(lines), reply_markup=InlineKeyboardMarkup(inline_keyboard=rows), parse_mode="HTML")
    except: pass

@R.callback_query(F.data == "owner:protected_remove")
async def protected_remove(cq, state):
    d = load()
    if not is_owner(cq.from_user.id, d): await cq.answer("🚫", show_alert=True); return
    protected = d.get("protected_numbers", {})
    rows = [[btn(n, f"owner:protected_del:{n}", EMOJI_CROSS, "🗑")] for n in protected]
    rows.append([btn("ʙᴀᴄᴋ","owner:protected_list",EMOJI_GEAR,"🔙")])
    try: await cq.message.edit_text(f"🗑 <b>Remove Protection</b>", reply_markup=InlineKeyboardMarkup(inline_keyboard=rows), parse_mode="HTML")
    except: pass

@R.callback_query(F.data.startswith("owner:protected_del:"))
async def protected_del(cq, state):
    d = load()
    if not is_owner(cq.from_user.id, d): await cq.answer("🚫", show_alert=True); return
    n = cq.data.split("owner:protected_del:", 1)[1]
    if n in d.get("protected_numbers", {}):
        del d["protected_numbers"][n]; save(d)
        global PROTECTED_NUMBERS
        PROTECTED_NUMBERS = d["protected_numbers"]
        await cq.answer(f"✅ Removed", show_alert=True)
    await protected_list(cq, state)

@R.callback_query(F.data == "owner:track")
async def track_start(cq, state):
    d = load()
    if not is_owner(cq.from_user.id, d): await cq.answer("🚫", show_alert=True); return
    await state.set_state(S.track_number)
    await cq.message.edit_text(f"{em(EMOJI_STAR,'📊')} <b>Track Number</b>\n\nNumber:", reply_markup=kb([(sc("cancel"), "owner:home")]), parse_mode="HTML")

@R.message(S.track_number)
async def track_done(msg, state):
    d = load()
    if not is_owner(msg.from_user.id, d): await state.clear(); return
    n = msg.text.strip()
    if not n.replace("+","").replace(" ","").isdigit() or len(n) < 7:
        await msg.answer(f"{em(EMOJI_CROSS,'❌')} Invalid"); return
    await state.clear()
    hist = d.get("sms_history", {}); senders = []
    for uid_str, hl in hist.items():
        for e in hl:
            if e.get("number") == n:
                ud = d.get("users", {}).get(uid_str, {})
                senders.append({"uid":int(uid_str),"name":ud.get("name","?"),"ts":e.get("timestamp",0)})
                break
    if not senders:
        await msg.answer(f"{em(EMOJI_CROSS,'❌')} No records for {n}", reply_markup=kb([(sc("back"), "owner:home")]), parse_mode="HTML"); return
    lines = [f"📞 <code>{n}</code>\n"]
    for s in senders: lines.append(f"• <code>{s['uid']}</code> — {s['name'][:20]} — {fmt_time(s['ts'])}")
    await msg.answer("\n".join(lines), reply_markup=kb([(sc("back"), "owner:home")]), parse_mode="HTML")

@R.callback_query(F.data == "user:transfer")
async def transfer_start(cq, state):
    d = load(); uid = cq.from_user.id
    if is_banned(uid, d): await cq.answer("🚫 Banned!", show_alert=True); return
    if not can_use(uid, d): await cq.answer("⛔ No access!", show_alert=True); return
    cur = get_credits(uid, d)
    if cur < 2: await cq.answer("❌ Min 2 credits!", show_alert=True); return
    await state.set_state(S.transfer_credits_uid)
    await cq.message.edit_text(f"{em(EMOJI_MONEY,'💸')} <b>Transfer</b>\n\n💰 Your: <b>{cur}</b>\n⚠️ Half only!\n\n<b>1/2</b> — Target User ID:",
        reply_markup=kb([(sc("cancel"), "user:home")]), parse_mode="HTML")

@R.message(S.transfer_credits_uid)
async def t_uid(msg, state):
    d = load(); uid = msg.from_user.id
    try: t = int(msg.text.strip())
    except: await msg.answer(f"{em(EMOJI_CROSS,'❌')} Valid ID"); return
    if t == uid: await msg.answer(f"{em(EMOJI_CROSS,'❌')} Self!"); return
    if str(t) not in d.get("users", {}): await msg.answer(f"{em(EMOJI_CROSS,'❌')} Not found"); return
    cur = get_credits(uid, d)
    if cur < 2: await msg.answer(f"{em(EMOJI_CROSS,'❌')} Min 2!"); return
    await state.update_data(target_uid=t); await state.set_state(S.transfer_credits_amount)
    half = cur // 2
    await msg.answer(f"{em(EMOJI_MONEY,'💸')} <b>2/2</b>\n\nTarget: <code>{t}</code>\nYour: <b>{cur}</b>\nMax (half): <b>{half}</b>\n\nAmount?")

@R.message(S.transfer_credits_amount)
async def t_amt(msg, state):
    d = load(); uid = msg.from_user.id
    try:
        amt = int(msg.text.strip())
        if amt <= 0: raise ValueError
    except: await msg.answer(f"{em(EMOJI_CROSS,'❌')} Positive"); return
    fsmd = await state.get_data(); t = fsmd.get("target_uid")
    cur = get_credits(uid, d); mx = cur // 2
    if amt > mx: await msg.answer(f"{em(EMOJI_CROSS,'❌')} Max {mx}!"); return
    if not deduct_credits(uid, amt, d): await msg.answer(f"{em(EMOJI_CROSS,'❌')} Fail"); return
    add_credits(t, amt, d); save(d); await state.clear()
    try: await msg.bot.send_message(t, f"{em(EMOJI_MONEY,'💸')} +{amt} credits from <code>{uid}</code>", parse_mode="HTML")
    except: pass
    await msg.answer(f"{em(EMOJI_CHECK,'✅')} Sent!\n<code>{t}</code>\n+{amt}\nYour: <b>{get_credits(uid, d)}</b>",
        reply_markup=kb([(sc("home"), "user:home")]), parse_mode="HTML")

@R.callback_query(F.data == "user:info")
async def user_info(cq, state):
    try: await cq.message.edit_text(
        f"{em(EMOJI_GEAR,'ℹ️')} <b>Bot Info</b>\n\nVersion: <b>{_VERSION}</b>\nOwner: <b>{SUPER_ADMIN_NAME}</b>\n🔗 {SUPER_ADMIN_LINK}\n\n⚠️ Scanning only on Refresh.",
        reply_markup=kb([(sc("back"), "user:home")]), parse_mode="HTML")
    except: pass

@R.callback_query(F.data == "user:redeem")
async def user_redeem(cq, state):
    d = load()
    if is_banned(cq.from_user.id, d): await cq.answer("🚫", show_alert=True); return
    await state.set_state(S.redeem_code)
    await cq.message.edit_text(f"{em(EMOJI_GIFT,'🎁')} <b>Redeem Code</b>\n\nCode:", reply_markup=kb([(sc("cancel"), "user:home")]), parse_mode="HTML")

@R.message(S.redeem_code)
async def user_redeem_done(msg, state):
    code = msg.text.strip().upper(); d = load(); codes = d.get("redeem_codes", {})
    if code not in codes: await msg.answer(f"{em(EMOJI_CROSS,'❌')} Invalid"); return
    info = codes[code]
    if info.get("uses_left", 0) <= 0: await msg.answer(f"{em(EMOJI_CROSS,'❌')} Expired"); return
    add_credits(msg.from_user.id, info["credits"], d)
    info["uses_left"] -= 1
    if info["uses_left"] <= 0: del codes[code]
    save(d); await state.clear()
    await msg.answer(f"{em(EMOJI_GIFT,'🎉')} +{info['credits']} credits!\nBalance: <b>{get_credits(msg.from_user.id, d)}</b>",
        reply_markup=kb([(sc("home"), "user:home")]), parse_mode="HTML")

@R.callback_query(F.data == "user:refer")
async def user_refer(cq, state):
    d = load(); uid = cq.from_user.id
    code = gen_ref_code(uid, d); save(d)
    try:
        bi = await cq.bot.get_me(); link = f"https://t.me/{bi.username}?start={code}"
    except: link = f"start={code}"
    try: await cq.message.edit_text(
        f"{em(EMOJI_STAR,'👥')} <b>Refer & Earn</b>\n\n🎁 Code: <code>{code}</code>\n🔗 Link:\n<code>{link}</code>\n\n💰 +{d.get('settings',{}).get('ref_credits',3)} credits per referral!",
        reply_markup=kb([(sc("back"), "user:home")]), parse_mode="HTML")
    except: pass

@R.callback_query(F.data == "user:credits")
async def user_credits(cq, state):
    d = load(); ud = d["users"].get(str(cq.from_user.id), {})
    try: await cq.message.edit_text(f"{em(EMOJI_MONEY,'💰')} <b>Credits</b>\n\n💳 Balance: <b>{ud.get('credits',0)}</b>\n🔢 Uses: <b>{ud.get('uses',0)}</b>",
        reply_markup=kb([(sc("back"), "user:home")]), parse_mode="HTML")
    except: pass

@R.callback_query(F.data == "user:stats")
async def user_stats(cq, state):
    d = load(); ud = d["users"].get(str(cq.from_user.id), {})
    try: await cq.message.edit_text(f"{em(EMOJI_STAR,'📊')} <b>Stats</b>\n\n💰 {ud.get('credits',0)}\n🔢 {ud.get('uses',0)}\n📞 {fmt_time(ud.get('joined_at',0))}",
        reply_markup=kb([(sc("back"), "user:home")]), parse_mode="HTML")
    except: pass

@R.callback_query(F.data == "user:sms_history")
async def user_sms_hist(cq, state):
    d = load(); hl = d.get("sms_history", {}).get(str(cq.from_user.id), [])
    if not hl:
        try: await cq.message.edit_text(f"{em(EMOJI_STAR,'📜')} <b>SMS History</b>\n\n❌ None",
            reply_markup=kb([(sc("back"), "user:home")]), parse_mode="HTML")
        except: pass
        return
    lines = [f"{em(EMOJI_STAR,'📜')} <b>Last 10</b>\n"]
    for h in hl[-10:]: lines.append(f"• <code>{h.get('number','?')}</code> — {h.get('status','?')} — {fmt_time(h.get('timestamp',0))}")
    try: await cq.message.edit_text("\n".join(lines), reply_markup=kb([(sc("back"), "user:home")]), parse_mode="HTML")
    except: pass

@R.callback_query(F.data == "user:pricing")
async def user_pricing(cq, state):
    d = load(); plans = d.get("pricing", {}).get("plans", [])
    if not plans:
        try: await cq.message.edit_text(f"{em(EMOJI_MONEY,'💰')} <b>Plans</b>\n\n❌ None",
            reply_markup=kb([(sc("back"), "user:home")]), parse_mode="HTML")
        except: pass
        return
    lines = [f"{em(EMOJI_MONEY,'💰')} <b>Pricing</b>\n"]
    rows = []
    for i, p in enumerate(plans, 1):
        lines.append(f"{i}. <b>{p.get('name','?')}</b> — {p.get('credits',0)} cr — ₹{p.get('price',0)}")
        if p.get("link"): rows.append([btn_url(f"ʙᴜʏ {p.get('name','')[:15]}", p["link"], EMOJI_MONEY, "💰")])
    rows.append([btn("ʙᴀᴄᴋ","user:home",EMOJI_GEAR,"🔙")])
    try: await cq.message.edit_text("\n".join(lines), reply_markup=InlineKeyboardMarkup(inline_keyboard=rows), parse_mode="HTML")
    except: pass

@R.callback_query(F.data.in_({"user:home","user:cancel"}))
async def user_home(cq, state):
    await state.clear(); d = load()
    try: await cq.message.edit_text(user_text(cq.from_user.id, d), reply_markup=user_kb(), parse_mode="HTML")
    except: pass

# ============ PROMOTE ============
@R.callback_query(F.data == "admin:promote:menu")
async def promote_menu(cq, state):
    await state.clear(); d = load()
    if not is_admin(cq.from_user.id, d): await cq.answer("🚫 Admin!", show_alert=True); return
    try: await cq.message.edit_text(promote_text(d), reply_markup=promote_kb(), parse_mode="HTML")
    except: pass

@R.callback_query(F.data == "admin:promote:demo")
async def p_demo(cq, state):
    d = load()
    if not is_admin(cq.from_user.id, d): await cq.answer("🚫", show_alert=True); return
    await state.set_state(S.promote_demo)
    await cq.message.edit_text(f"{em(EMOJI_PHONE,'📞')} <b>Demo Number</b>\n\nTest SMS yahan jayega:\n<i>9876543210</i>",
        reply_markup=kb([(sc("cancel"), "admin:promote:menu")]), parse_mode="HTML")

@R.message(S.promote_demo)
async def p_demo_done(msg, state):
    d = load()
    if not is_admin(msg.from_user.id, d): await state.clear(); return
    raw = msg.text.strip().replace("+91","").replace("+","").replace(" ","").replace("-","")
    if not raw.isdigit() or len(raw) != 10 or raw[0] not in "6789":
        await msg.answer(f"{em(EMOJI_CROSS,'❌')} 10 digits, first 6-9"); return
    d.setdefault("promote", {})["demo_number"] = raw; save(d); await state.clear()
    await msg.answer(f"{em(EMOJI_CHECK,'✅')} Demo: <code>{raw}</code>", reply_markup=promote_kb(), parse_mode="HTML")

@R.callback_query(F.data == "admin:promote:msg")
async def p_msg(cq, state):
    d = load()
    if not is_admin(cq.from_user.id, d): await cq.answer("🚫", show_alert=True); return
    await state.set_state(S.promote_msg)
    await cq.message.edit_text(f"{em(EMOJI_STAR,'💬')} <b>Message</b>\n\nType karo (multi-line OK):",
        reply_markup=kb([(sc("cancel"), "admin:promote:menu")]), parse_mode="HTML")

@R.message(S.promote_msg)
async def p_msg_done(msg, state):
    d = load()
    if not is_admin(msg.from_user.id, d): await state.clear(); return
    text = (msg.text or "").strip()
    if not text: await msg.answer(f"{em(EMOJI_CROSS,'❌')} Empty"); return
    d.setdefault("promote", {})["message"] = text; save(d); await state.clear()
    await msg.answer(f"{em(EMOJI_CHECK,'✅')} Saved ({len(text)} chars)", reply_markup=promote_kb(), parse_mode="HTML")

@R.callback_query(F.data == "admin:promote:example")
async def p_ex(cq, state):
    d = load()
    if not is_admin(cq.from_user.id, d): await cq.answer("🚫", show_alert=True); return
    await state.set_state(S.promote_prefix)
    await cq.message.edit_text(f"{em(EMOJI_PHONE,'🔢')} <b>Example Prefix</b>\n\n1-10 digits (6-9 start):\n<i>600175 → random suffix</i>",
        reply_markup=kb([(sc("cancel"), "admin:promote:menu")]), parse_mode="HTML")

@R.message(S.promote_prefix)
async def p_ex_done(msg, state):
    d = load()
    if not is_admin(msg.from_user.id, d): await state.clear(); return
    p = msg.text.strip().replace("+91","").replace("+","").replace(" ","").replace("-","")
    if not p.isdigit() or not (1 <= len(p) <= 10):
        await msg.answer(f"{em(EMOJI_CROSS,'❌')} 1-10 digits"); return
    if p[0] not in "6789": await msg.answer(f"{em(EMOJI_CROSS,'❌')} First 6-9"); return
    sample = gen_promote_num(p)
    d.setdefault("promote", {})["example_prefix"] = p; save(d); await state.clear()
    await msg.answer(f"{em(EMOJI_CHECK,'✅')} Prefix: <code>{p}</code>\nSample: <code>{sample}</code>",
        reply_markup=promote_kb(), parse_mode="HTML")

@R.callback_query(F.data == "admin:promote:amount")
async def p_amt(cq, state):
    d = load()
    if not is_admin(cq.from_user.id, d): await cq.answer("🚫", show_alert=True); return
    await state.set_state(S.promote_amount)
    await cq.message.edit_text(f"{em(EMOJI_STAR,'🔢')} <b>Amount</b>\n\nMax {_PROMOTE_MAX}:",
        reply_markup=kb([(sc("cancel"), "admin:promote:menu")]), parse_mode="HTML")

@R.message(S.promote_amount)
async def p_amt_done(msg, state):
    d = load()
    if not is_admin(msg.from_user.id, d): await state.clear(); return
    try:
        a = int(msg.text.strip())
        if a < 1 or a > _PROMOTE_MAX: raise ValueError
    except: await msg.answer(f"{em(EMOJI_CROSS,'❌')} 1-{_PROMOTE_MAX}"); return
    d.setdefault("promote", {})["amount"] = a; save(d); await state.clear()
    await msg.answer(f"{em(EMOJI_CHECK,'✅')} Amount: <b>{a}</b>", reply_markup=promote_kb(), parse_mode="HTML")

@R.callback_query(F.data == "admin:promote:speed")
async def p_speed(cq, state):
    d = load()
    if not is_admin(cq.from_user.id, d): await cq.answer("🚫", show_alert=True); return
    p = d.get("promote", {}); cur = p.get("speed", SPEED_MEDIUM); amt = p.get("amount", 0)
    def est(sp, a):
        if a <= 0: return "—"
        sec = a * (sp + 0.3)
        return f"~{int(sec)}s" if sec < 60 else f"~{int(sec/60)}m" if sec < 3600 else f"~{sec/3600:.1f}h"
    try: await cq.message.edit_text(
        f"{em(EMOJI_ROCKET,'⚡')} <b>Speed</b>\n\nCurrent: <b>{'FAST' if cur==SPEED_FAST else 'SLOW' if cur==SPEED_SLOW else 'MEDIUM'}</b>\nAmount: <b>{amt}</b>\n\n"
        f"Estimates for {amt} SMS:\n🚀 FAST: {est(SPEED_FAST,amt)}\n⚡ MEDIUM: {est(SPEED_MEDIUM,amt)}\n🐢 SLOW: {est(SPEED_SLOW,amt)}",
        reply_markup=InlineKeyboardMarkup(inline_keyboard=[
            [btn("🚀 ғᴀsᴛ","admin:promote:speed:fast",EMOJI_ROCKET,"🚀")],
            [btn("⚡ ᴍᴇᴅɪᴜᴍ","admin:promote:speed:medium",EMOJI_STAR,"⚡")],
            [btn("🐢 sʟᴏᴡ","admin:promote:speed:slow",EMOJI_PHONE,"🐢")],
            [btn("ʙᴀᴄᴋ","admin:promote:menu",EMOJI_GEAR,"🔙")]]),
        parse_mode="HTML")
    except: pass

@R.callback_query(F.data.startswith("admin:promote:speed:"))
async def p_speed_set(cq, state):
    d = load()
    if not is_admin(cq.from_user.id, d): await cq.answer("🚫", show_alert=True); return
    sk = cq.data.split(":")[-1]
    mp = {"fast":SPEED_FAST,"medium":SPEED_MEDIUM,"slow":SPEED_SLOW}
    if sk not in mp: await cq.answer("❌", show_alert=True); return
    d.setdefault("promote", {})["speed"] = mp[sk]; save(d)
    await cq.answer(f"✅ {'FAST' if sk=='fast' else 'SLOW' if sk=='slow' else 'MEDIUM'}")
    try: await cq.message.edit_text(promote_text(load()), reply_markup=promote_kb(), parse_mode="HTML")
    except: pass

@R.callback_query(F.data == "admin:promote:reset")
async def p_reset(cq, state):
    d = load()
    if not is_admin(cq.from_user.id, d): await cq.answer("🚫", show_alert=True); return
    d["promote"] = {"demo_number":"","message":"","example_prefix":"","amount":0,"speed":SPEED_MEDIUM}
    save(d); await cq.answer("🗑 Reset!", show_alert=True)
    try: await cq.message.edit_text(promote_text(load()), reply_markup=promote_kb(), parse_mode="HTML")
    except: pass

@R.callback_query(F.data == "admin:promote:test")
async def p_test(cq, state):
    d = load()
    if not is_admin(cq.from_user.id, d): await cq.answer("🚫", show_alert=True); return
    p = d.get("promote", {}); demo = p.get("demo_number",""); msgt = p.get("message","")
    if not demo or not msgt: await cq.answer("❌ Demo + msg set karo!", show_alert=True); return
    devices = get_cached_devices()
    if not devices: await cq.answer("⚠️ Refresh first!", show_alert=True); return
    fb_count = len({dv["fb_id"] for dv in devices})
    await cq.answer(f"🧪 Sending via random device...")
    ok, dev = await send_via_random(demo, msgt, devices, 5)
    if ok and dev:
        await cq.message.answer(
            f"{em(EMOJI_CHECK,'✅')} <b>Test sent!</b>\n\n📞 <code>{demo}</code>\n"
            f"📱 {dev['dev_name']}\n🔥 {dev.get('fb_label','?')[:25]}\n"
            f"🎲 Pool: <b>{len(devices)}</b> devices",
            reply_markup=promote_kb(), parse_mode="HTML")
    else:
        await cq.message.answer(f"{em(EMOJI_CROSS,'❌')} Test failed! Tried 5 devices.",
            reply_markup=promote_kb(), parse_mode="HTML")

@R.callback_query(F.data == "admin:promote:run")
async def p_run(cq, state):
    d = load()
    if not is_admin(cq.from_user.id, d): await cq.answer("🚫", show_alert=True); return
    p = d.get("promote", {})
    if not (p.get("demo_number") and p.get("message") and p.get("example_prefix") and p.get("amount",0) > 0):
        await cq.answer("❌ Complete settings first!", show_alert=True); return
    if not get_cached_devices(): await cq.answer("⚠️ Refresh first!", show_alert=True); return
    await state.clear()
    sp = p.get("speed", SPEED_MEDIUM)
    sp_lbl = "🚀 FAST" if sp == SPEED_FAST else "🐢 SLOW" if sp == SPEED_SLOW else "⚡ MEDIUM"
    try: await cq.message.edit_text(
        f"{em(EMOJI_ROCKET,'🚀')} <b>Start Promote</b>\n\n"
        f"📞 Demo: <code>{p['demo_number']}</code>\n"
        f"🔢 Prefix: <code>{p['example_prefix']}XXXX</code>\n"
        f"🔢 Amount: <b>{p['amount']}</b> SMS\n"
        f"⚡ Speed: <b>{sp_lbl}</b>\n\n<b>Kab?</b>",
        reply_markup=InlineKeyboardMarkup(inline_keyboard=[
            [btn("🚀 ɴᴏᴡ","admin:promote:run_now",EMOJI_ROCKET,"🚀")],
            [btn("⏰ sᴄʜᴇᴅᴜʟᴇ","admin:promote:run_schedule",EMOJI_BELL,"⏰")],
            [btn("ʙᴀᴄᴋ","admin:promote:menu",EMOJI_GEAR,"🔙")]]),
        parse_mode="HTML")
    except: pass

@R.callback_query(F.data == "admin:promote:run_now")
async def p_now(cq, state):
    d = load(); uid = cq.from_user.id
    if not is_admin(uid, d): await cq.answer("🚫", show_alert=True); return
    if uid in USER_SESSIONS:
        s = USER_SESSIONS[uid]
        if s.task and not s.task.done(): await cq.answer("⚠️ Already running!", show_alert=True); return
    p = d.get("promote", {})
    settings = {"demo":p["demo_number"],"message":p["message"],"prefix":p["example_prefix"],
                "amount":p["amount"],"speed":p.get("speed", SPEED_MEDIUM)}
    await cq.answer("🚀 Starting...")
    progress = await cq.message.edit_text(f"🧪 <b>Demo test bhej rahe hain...</b>",
                                          reply_markup=stop_kb(), parse_mode="HTML")
    result = await execute_promote(cq.bot, uid, progress, settings)
    cancelled = result.get("cancelled", False)
    status_icon = "🛑" if cancelled else "❌" if result.get("error") else "✅"
    status_text = "STOPPED BY YOU" if cancelled else f"FAILED" if result.get("error") else "COMPLETE"
    try: await progress.edit_text(
        f"{status_icon} <b>Promote {status_text}</b>\n━━━━━━━━━━━━━━━━━━\n"
        f"📊 ʀᴇsᴜʟᴛ:\n  ✅ Sent    : <b>{result.get('sent',0)}</b>\n"
        f"  ❌ Failed  : <b>{result.get('failed',0)}</b>\n"
        f"  📈 Total   : <b>{result.get('sent',0)+result.get('failed',0)}</b> / <b>{settings['amount']+1}</b>\n"
        f"━━━━━━━━━━━━━━━━━━\n"
        f"📞 <code>{result.get('demo',settings['demo'])}</code>\n"
        f"🔢 <code>{result.get('prefix',settings['prefix'])}XXXX</code>\n"
        f"⚡ {sp_lbl if (sp_lbl := ('🚀 FAST' if settings.get('speed')==SPEED_FAST else '🐢 SLOW' if settings.get('speed')==SPEED_SLOW else '⚡ MEDIUM')) else ''}\n"
        f"🎲 Pool: <b>{result.get('pool',0)}</b> devices\n"
        f"📱 Used: <b>{result.get('devices_used',0)}</b>",
        reply_markup=InlineKeyboardMarkup(inline_keyboard=[[btn("🔙 ᴀᴅᴍɪɴ","admin:home",EMOJI_GEAR,"🔙")]]),
        parse_mode="HTML")
    except Exception as e: log.error(f"Final: {e}")

@R.callback_query(F.data == "admin:promote:run_schedule")
async def p_sched(cq, state):
    d = load()
    if not is_admin(cq.from_user.id, d): await cq.answer("🚫", show_alert=True); return
    await state.set_state(S.promote_schedule_time)
    now_ist = datetime.now(IST).strftime("%I:%M %p IST")
    await cq.message.edit_text(
        f"{em(EMOJI_BELL,'⏰')} <b>Schedule (IST)</b>\n\n"
        f"Time bhejo:\n• <code>12:00 pm</code>\n• <code>11:30 am</code>\n• <code>23:45</code>\n\n"
        f"<i>Agar time nikal gaya → kal</i>\n<i>Abhi: {now_ist}</i>",
        reply_markup=kb([(sc("cancel"), "admin:promote:menu")]), parse_mode="HTML")

@R.message(S.promote_schedule_time)
async def p_sched_time(msg, state):
    d = load(); uid = msg.from_user.id
    if not is_admin(uid, d): await state.clear(); return
    t_dt = parse_ist(msg.text)
    if not t_dt: await msg.answer(f"{em(EMOJI_CROSS,'❌')} Invalid. Try: <code>12:00 pm</code>, <code>23:45</code>"); return
    p = d.get("promote", {})
    settings = {"demo":p["demo_number"],"message":p["message"],"prefix":p["example_prefix"],
                "amount":p["amount"],"speed":p.get("speed", SPEED_MEDIUM)}
    target_ts = int(t_dt.timestamp())
    d.setdefault("promote_schedules", {})[str(uid)] = {
        "target_ts":target_ts,"settings":settings,"created_at":int(time.time())}
    save(d)
    if uid in PROMOTE_SCHEDULE_TASKS and not PROMOTE_SCHEDULE_TASKS[uid].done():
        PROMOTE_SCHEDULE_TASKS[uid].cancel()
    PROMOTE_SCHEDULE_TASKS[uid] = asyncio.create_task(scheduled_worker(msg.bot, uid, target_ts, settings))
    await state.clear()
    wait = target_ts - int(time.time()); h = wait // 3600; m = (wait % 3600) // 60
    sp = settings.get("speed", SPEED_MEDIUM)
    sp_lbl = "🚀 FAST" if sp == SPEED_FAST else "🐢 SLOW" if sp == SPEED_SLOW else "⚡ MEDIUM"
    await msg.answer(
        f"{em(EMOJI_CHECK,'✅')} <b>Scheduled!</b>\n━━━━━━━━━━━━━━━━━━\n"
        f"⏰ <b>{fmt_ist(t_dt)}</b>\n⌛ In: <b>{h}h {m}m</b>\n"
        f"📞 <code>{settings['demo']}</code>\n"
        f"🔢 <code>{settings['prefix']}XXXX</code>\n"
        f"🔢 Amount: <b>{settings['amount']}</b>\n"
        f"⚡ Speed: <b>{sp_lbl}</b>\n"
        f"━━━━━━━━━━━━━━━━━━\n<i>Bot auto-start karega.</i>",
        reply_markup=promote_kb(), parse_mode="HTML")

@R.callback_query(F.data == "admin:promote:schedules")
async def p_scheds(cq, state):
    d = load()
    if not is_admin(cq.from_user.id, d): await cq.answer("🚫", show_alert=True); return
    scheds = d.get("promote_schedules", {})
    if not scheds:
        try: await cq.message.edit_text(f"{em(EMOJI_BELL,'⏰')} <b>Schedules</b>\n\n❌ None",
            reply_markup=kb([(sc("back"), "admin:promote:menu")]), parse_mode="HTML")
        except: pass
        return
    lines = [f"{em(EMOJI_BELL,'⏰')} <b>Schedules</b>\n"]
    rows = []
    for uid_str, sc_ in scheds.items():
        t_dt = datetime.fromtimestamp(sc_["target_ts"], IST)
        s = sc_.get("settings", {})
        rem = sc_["target_ts"] - int(time.time()); h, m = rem // 3600, (rem % 3600) // 60
        lines.append(f"\n👤 <code>{uid_str}</code>\n  ⏰ {fmt_ist(t_dt)}\n  ⌛ {h}h {m}m\n  🔢 {s.get('amount','?')} SMS")
        rows.append([btn(f"❌ ᴄᴀɴᴄᴇʟ {uid_str}", f"admin:promote:cancel:{uid_str}", EMOJI_CROSS, "❌")])
    rows.append([btn("ʙᴀᴄᴋ","admin:promote:menu",EMOJI_GEAR,"🔙")])
    try: await cq.message.edit_text("\n".join(lines), reply_markup=InlineKeyboardMarkup(inline_keyboard=rows), parse_mode="HTML")
    except: pass

@R.callback_query(F.data.startswith("admin:promote:cancel:"))
async def p_cancel(cq, state):
    d = load()
    if not is_admin(cq.from_user.id, d): await cq.answer("🚫", show_alert=True); return
    tu = cq.data.split(":")[-1]
    try:
        ti = int(tu); t = PROMOTE_SCHEDULE_TASKS.get(ti)
        if t and not t.done(): t.cancel()
    except: pass
    d.get("promote_schedules", {}).pop(tu, None); save(d)
    await cq.answer(f"✅ Cancelled for {tu}", show_alert=True)
    await p_scheds(cq, state)

# ============ NOOP ============
@R.callback_query(F.data == "noop")
async def noop(cq): await cq.answer()

# ============ MAIN ============
async def main():
    keep_alive()
    bot = Bot(token=BOT_TOKEN)
    dp = Dispatcher(storage=MemoryStorage())
    dp.include_router(R)
    dp.shutdown.register(close_http)
    log.info(f"Bot starting — Owner: {MAIN_OWNER}")
    await restore_schedules(bot)
    try:
        await bot.send_message(MAIN_OWNER, f"{em(EMOJI_ROCKET,'🚀')} <b>Bot Started!</b>\n{_VERSION}\nManual scan mode active.", parse_mode="HTML")
    except: pass
    await dp.start_polling(bot)

if __name__ == "__main__":
    asyncio.run(main())
