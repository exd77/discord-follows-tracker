"""
Discord X (Twitter) Follows Tracker Bot
Features:
  1. Track new follows from monitored accounts
  2. Check first followers of any X account
  3. Hot account detection (2+ watchers follow same account in 24h)
  4. Notify Discord channel when an X account is added for monitoring
"""

import os
import json
import logging
import asyncio
import html
import shutil
import threading
import random
import re
from datetime import datetime, timedelta
from collections import deque

try:
    from zoneinfo import ZoneInfo
except ImportError:
    import pytz
    def ZoneInfo(tz_name):
        return pytz.timezone(tz_name)

from dotenv import load_dotenv
load_dotenv(os.path.join(os.path.dirname(__file__), '.env'))

# ---- TWIKIT ----
from twikit import Client
try:
    import twikit
    from twikit.errors import NotFound, UserNotFound, UserUnavailable, AccountSuspended
except Exception:
    NotFound = UserNotFound = UserUnavailable = AccountSuspended = Exception

# ---- DISCORD ----
import discord
from discord.ext import commands, tasks
from discord import app_commands

# ============================================================
# LOGGING
# ============================================================
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S"
)
logger = logging.getLogger(__name__)

# Suppress noisy HTTP request logs from httpx/httpcore (full URLs with query params)
logging.getLogger("httpx").setLevel(logging.WARNING)
logging.getLogger("httpcore").setLevel(logging.WARNING)

# ============================================================
# CONFIG / ENV
# ============================================================
DISCORD_TOKEN    = os.getenv("DISCORD_TOKEN")
CHECK_INTERVAL   = int(os.getenv("CHECK_INTERVAL", 90))
HOT_ACCOUNT_THRESHOLD  = int(os.getenv("HOT_ACCOUNT_THRESHOLD", 2))

# Load Twitter credentials (same format as Telegram bot)
TWITTER_CREDENTIALS = []
idx = 1
while True:
    auth = os.getenv(f"TWITTER_AUTH_TOKEN_{idx}")
    ct0  = os.getenv(f"TWITTER_CT0_{idx}")
    if idx == 1 and not auth:
        auth = os.getenv("TWITTER_AUTH_TOKEN")
        ct0  = os.getenv("TWITTER_CT0")
    if auth and ct0:
        TWITTER_CREDENTIALS.append({"auth_token": auth, "ct0": ct0, "index": idx})
        idx += 1
    else:
        break

# Also support TWITTER_TOKENS format (auth_token:ct0 pairs separated by comma)
if not TWITTER_CREDENTIALS:
    tokens_raw = os.getenv("TWITTER_TOKENS", "")
    if tokens_raw:
        for i, pair in enumerate(tokens_raw.split(","), 1):
            pair = pair.strip()
            if ":" in pair:
                parts = pair.split(":", 1)
                TWITTER_CREDENTIALS.append({"auth_token": parts[0], "ct0": parts[1], "index": i})

if not TWITTER_CREDENTIALS:
    logger.error("No Twitter credentials found in .env!")
    raise SystemExit(1)

if not DISCORD_TOKEN:
    logger.error("DISCORD_TOKEN not found in .env!")
    raise SystemExit(1)

logger.info(f"✅ Loaded {len(TWITTER_CREDENTIALS)} Twitter credential(s)")

# ============================================================
# DATA
# ============================================================
BASE_DIR  = os.path.dirname(os.path.abspath(__file__))
DATA_DIR  = os.path.join(BASE_DIR, "data")
os.makedirs(DATA_DIR, exist_ok=True)

DATA_FILES = {
    "watched":       os.path.join(DATA_DIR, "watched_accounts.json"),
    "cache":         os.path.join(DATA_DIR, "following_cache.json"),
    "tracker":       os.path.join(DATA_DIR, "follow_tracker.json"),
    "notified":      os.path.join(DATA_DIR, "notified_accounts.json"),
    "display_names": os.path.join(DATA_DIR, "display_names_cache.json"),
    "channels":      os.path.join(DATA_DIR, "discord_channels.json"),
}

# Runtime state
WATCHED_ACCOUNTS   = {}   # {str(guild_id): [username, ...]}
FOLLOWING_CACHE    = {}   # {username: [following_list]}
FIRST_CHECK_DONE   = {}   # {username: bool}
FOLLOW_TRACKER     = {}   # {followed_username: [{watcher, timestamp}]}
NOTIFIED_ACCOUNTS  = {}   # {watcher_username: set(notified)}
DISPLAY_NAMES_CACHE = {}  # {username: display_name}
FIRST_FOLLOWER_CACHE = {} # {cache_key: {data, timestamp}}
GUILD_CHANNELS     = {}   # {str(guild_id): int(channel_id)}  – notify channel

CACHE_EXPIRY_FIRST_FOLLOWER = 3600  # 1 hour

# Twitter client pool
twitter_clients = []
current_client_index = 0
client_lock = threading.Lock()


# ============================================================
# DATA PERSISTENCE
# ============================================================
def load_data():
    global WATCHED_ACCOUNTS, FOLLOWING_CACHE, FIRST_CHECK_DONE, \
           FOLLOW_TRACKER, NOTIFIED_ACCOUNTS, DISPLAY_NAMES_CACHE, GUILD_CHANNELS

    def _load(path, default):
        try:
            with open(path, "r") as f:
                content = f.read().strip()
            return json.loads(content) if content else default
        except FileNotFoundError:
            return default
        except json.JSONDecodeError as e:
            logger.error(f"Corrupt JSON {path}: {e} – using default")
            backup = f"{path}.corrupt.{int(datetime.now().timestamp())}"
            try:
                shutil.copy(path, backup)
            except Exception:
                pass
            return default

    WATCHED_ACCOUNTS   = _load(DATA_FILES["watched"], {})
    FOLLOWING_CACHE    = _load(DATA_FILES["cache"], {})
    DISPLAY_NAMES_CACHE = _load(DATA_FILES["display_names"], {})
    GUILD_CHANNELS     = _load(DATA_FILES["channels"], {})

    # tracker – timestamps stored as ISO strings
    raw_tracker = _load(DATA_FILES["tracker"], {})
    FOLLOW_TRACKER = {}
    for followed, watchers in raw_tracker.items():
        FOLLOW_TRACKER[followed] = []
        for wd in watchers:
            try:
                FOLLOW_TRACKER[followed].append({
                    "watcher":   wd["watcher"],
                    "timestamp": datetime.fromisoformat(wd["timestamp"])
                })
            except Exception:
                pass

    # notified – sets stored as lists
    raw_notified = _load(DATA_FILES["notified"], {})
    NOTIFIED_ACCOUNTS = {}
    for username, notified_list in raw_notified.items():
        NOTIFIED_ACCOUNTS[username] = set(notified_list)

    # ── CRITICAL: Restore FIRST_CHECK_DONE from notified_accounts ──
    # If a username already has notified entries → it was previously initialized → mark as done
    # If not → it's genuinely a new account that needs baseline init
    for username in FOLLOWING_CACHE:
        if username in NOTIFIED_ACCOUNTS and len(NOTIFIED_ACCOUNTS[username]) > 0:
            FIRST_CHECK_DONE[username] = True   # Already initialized before, skip baseline
            logger.debug(f"@{username}: Restored FIRST_CHECK_DONE=True ({len(NOTIFIED_ACCOUNTS[username])} notified)")
        else:
            FIRST_CHECK_DONE[username] = False  # Genuinely new, needs baseline
            logger.debug(f"@{username}: FIRST_CHECK_DONE=False (no prior notified entries)")

    initialized_count = sum(1 for v in FIRST_CHECK_DONE.values() if v)
    logger.info(f"Loaded: {len(WATCHED_ACCOUNTS)} guild(s), "
                f"{len(FOLLOWING_CACHE)} cached accounts ({initialized_count} already initialized), "
                f"{len(FOLLOW_TRACKER)} tracked")


def save_data():
    def _save(path, data):
        with open(path, "w") as f:
            json.dump(data, f, indent=2)

    _save(DATA_FILES["watched"], WATCHED_ACCOUNTS)
    _save(DATA_FILES["cache"],   FOLLOWING_CACHE)
    _save(DATA_FILES["display_names"], DISPLAY_NAMES_CACHE)
    _save(DATA_FILES["channels"], GUILD_CHANNELS)

    tracker_data = {}
    for followed, watchers in FOLLOW_TRACKER.items():
        tracker_data[followed] = [
            {"watcher": wd["watcher"], "timestamp": wd["timestamp"].isoformat()}
            for wd in watchers
        ]
    _save(DATA_FILES["tracker"], tracker_data)

    notified_data = {k: list(v) for k, v in NOTIFIED_ACCOUNTS.items()}
    _save(DATA_FILES["notified"], notified_data)


def clean_old_tracker_data():
    now = datetime.now()
    cutoff = now - timedelta(days=7)
    for followed in list(FOLLOW_TRACKER.keys()):
        FOLLOW_TRACKER[followed] = [
            e for e in FOLLOW_TRACKER[followed]
            if isinstance(e.get("timestamp"), datetime) and e["timestamp"] > cutoff
        ]
        if not FOLLOW_TRACKER[followed]:
            del FOLLOW_TRACKER[followed]


# ============================================================
# TWITTER CLIENT
# ============================================================
async def init_twitter_clients():
    global twitter_clients
    twitter_clients = []
    for cred in TWITTER_CREDENTIALS:
        try:
            client = Client("en-US")
            client.set_cookies({
                "auth_token": cred["auth_token"],
                "ct0":        cred["ct0"],
            })
            twitter_clients.append(client)
            logger.info(f"✅ Twitter client #{cred['index']} initialized")
        except Exception as e:
            logger.error(f"❌ Twitter client #{cred['index']} failed: {e}")

    if not twitter_clients:
        raise RuntimeError("No Twitter clients initialized!")


async def get_twitter_client():
    global current_client_index
    if not twitter_clients:
        await init_twitter_clients()
    with client_lock:
        client = twitter_clients[current_client_index % len(twitter_clients)]
        current_client_index += 1
    return client


def get_random_delay(base=2.0, variance=0.3):
    return base * (1 + random.uniform(-variance, variance))


# ============================================================
# TWITTER HELPERS
# ============================================================
def normalize_timestamp(ts):
    if isinstance(ts, datetime):
        return ts
    if isinstance(ts, str):
        try:
            return datetime.fromisoformat(ts)
        except Exception:
            return None
    return None


def fmt_number(num):
    if not num:
        return "0"
    num = int(num)
    if num < 10_000:
        return f"{num:,}"
    elif num < 1_000_000:
        return f"{num/1000:.1f}K".rstrip("0").rstrip(".")
    else:
        return f"{num/1_000_000:.2f}M".rstrip("0").rstrip(".")


def normalize_bio(bio: str) -> str:
    if not bio:
        return ""
    bio = re.sub(r"[\u200b\u200c\u200d\ufeff]", "", bio)
    bio = re.sub(r"\s+", " ", bio).strip()
    return bio


async def get_user_details(username, max_retries=3):
    for attempt in range(max_retries):
        try:
            client = await get_twitter_client()
            user = await client.get_user_by_screen_name(username)
            if user:
                if hasattr(user, "name") and user.name:
                    DISPLAY_NAMES_CACHE[username] = user.name
            return user
        except (NotFound, UserNotFound, UserUnavailable, AccountSuspended):
            logger.debug(f"@{username} not found/suspended")
            return None
        except Exception as e:
            err = str(e).lower()
            if "404" in err or "not found" in err:
                return None
            if attempt < max_retries - 1:
                await asyncio.sleep(2 ** attempt)
            else:
                logger.error(f"get_user_details @{username}: {e}")
    return None


async def get_following_usernames(username, max_retries=3):
    for attempt in range(max_retries):
        try:
            client = await get_twitter_client()
            user   = await client.get_user_by_screen_name(username)
            if not user:
                return None
            user_id = str(user.id) if hasattr(user, "id") else None
            if not user_id:
                return None

            if hasattr(user, "name") and user.name:
                DISPLAY_NAMES_CACHE[username] = user.name

            following = []
            cursor = None
            max_pages = 20

            for _ in range(max_pages):
                result = await client.get_user_following(user_id, count=200, cursor=cursor)
                if not result:
                    break
                for u in result:
                    if hasattr(u, "screen_name") and u.screen_name:
                        following.append(u.screen_name.lower())
                        if hasattr(u, "name") and u.name:
                            DISPLAY_NAMES_CACHE[u.screen_name.lower()] = u.name

                has_next = False
                if hasattr(result, "next_cursor") and result.next_cursor:
                    cursor   = result.next_cursor
                    has_next = True
                elif hasattr(result, "next"):
                    try:
                        nxt = await result.next()
                        if nxt:
                            result   = nxt
                            has_next = True
                    except Exception:
                        pass
                if not has_next:
                    break
                await asyncio.sleep(get_random_delay(1.5, 0.2))

            logger.info(f"@{username}: {len(following)} following")
            return following

        except (NotFound, UserNotFound, UserUnavailable, AccountSuspended):
            return None
        except Exception as e:
            err = str(e).lower()
            if "404" in err or "not found" in err:
                return None
            if attempt < max_retries - 1:
                await asyncio.sleep(2 ** attempt)
            else:
                logger.error(f"get_following @{username}: {e}")
    return None


# ============================================================
# HOT ACCOUNT CHECK
# ============================================================
def track_follow(watcher_username, followed_username):
    if followed_username not in FOLLOW_TRACKER:
        FOLLOW_TRACKER[followed_username] = []
    already = any(e["watcher"] == watcher_username for e in FOLLOW_TRACKER[followed_username])
    if not already:
        FOLLOW_TRACKER[followed_username].append({
            "watcher":   watcher_username,
            "timestamp": datetime.now()
        })
        logger.info(f"👀 Tracked: @{watcher_username} → @{followed_username}")


def check_hot_account(followed_username):
    """Return list of recent watchers if 2+ followed within 24h, else None"""
    if followed_username not in FOLLOW_TRACKER:
        return None
    cutoff = datetime.now() - timedelta(hours=24)
    recent = [
        e for e in FOLLOW_TRACKER[followed_username]
        if isinstance(e["timestamp"], datetime) and e["timestamp"] >= cutoff
    ]
    if len(recent) >= HOT_ACCOUNT_THRESHOLD:
        return recent
    return None


# ============================================================
# FIRST FOLLOWERS
# ============================================================
async def fetch_first_followers(username, max_count=20):
    """Fetch oldest followers (first followers) for a Twitter account"""
    cache_key = f"first_follower_{username}"
    if cache_key in FIRST_FOLLOWER_CACHE:
        cached    = FIRST_FOLLOWER_CACHE[cache_key]
        cache_age = (datetime.now() - cached["timestamp"]).total_seconds()
        if cache_age < CACHE_EXPIRY_FIRST_FOLLOWER:
            return cached["user_details"], cached["total_followers"], cached["followers_list"]

    user_details = await get_user_details(username)
    if not user_details:
        return None, 0, []

    total_followers = getattr(user_details, "followers_count", 0)
    user_id = str(user_details.id) if hasattr(user_details, "id") else None
    if not user_id:
        return user_details, total_followers, []

    MAX_FETCH   = 500
    all_followers = []
    cursor        = None
    max_iter      = (MAX_FETCH // 30) + 1

    try:
        client = await get_twitter_client()
        logger.info(f"Fetching followers of @{username} to find first {max_count}...")
        for _ in range(max_iter):
            if len(all_followers) >= MAX_FETCH:
                break
            try:
                result = await client.get_user_followers(user_id, count=30, cursor=cursor)
            except (NotFound, UserNotFound, UserUnavailable, AccountSuspended):
                return user_details, total_followers, []
            except Exception as e:
                if "404" in str(e).lower() or "not found" in str(e).lower():
                    return user_details, total_followers, []
                raise

            if not result:
                break

            for follower in result:
                if len(all_followers) >= MAX_FETCH:
                    break
                if hasattr(follower, "screen_name") and follower.screen_name:
                    all_followers.append({
                        "username":        follower.screen_name,
                        "followers_count": getattr(follower, "followers_count", 0)
                    })

            has_next = False
            if hasattr(result, "next_cursor") and result.next_cursor:
                cursor   = result.next_cursor
                has_next = True
            elif hasattr(result, "next"):
                try:
                    nxt = await result.next()
                    if nxt:
                        result   = nxt
                        has_next = True
                except Exception:
                    pass
            if not has_next:
                break
            await asyncio.sleep(0.5)

        if len(all_followers) >= max_count:
            followers_list = all_followers[-max_count:][::-1]
        else:
            followers_list = all_followers[::-1]

    except Exception as e:
        logger.error(f"fetch_first_followers @{username}: {e}")
        followers_list = all_followers[-max_count:][::-1] if all_followers else []

    FIRST_FOLLOWER_CACHE[cache_key] = {
        "user_details":    user_details,
        "total_followers": total_followers,
        "followers_list":  followers_list,
        "timestamp":       datetime.now()
    }
    return user_details, total_followers, followers_list


# ============================================================
# DISCORD MESSAGE FORMATTING
# ============================================================
def format_regular_notification(watcher_username, followed_user) -> discord.Embed:
    """Embed for a regular new-follow event"""
    screen = followed_user.screen_name
    bio    = normalize_bio(getattr(followed_user, "description", "") or "")
    if len(bio) > 300:
        bio = bio[:297] + "..."

    followers = fmt_number(getattr(followed_user, "followers_count", 0))
    following = fmt_number(getattr(followed_user, "following_count",
                           getattr(followed_user, "friends_count", 0)))

    watcher_display  = DISPLAY_NAMES_CACHE.get(watcher_username, watcher_username)
    followed_display = getattr(followed_user, "name", screen) or screen

    follower_count_raw = getattr(followed_user, "followers_count", 0)
    color = 0xFFAA00 if follower_count_raw < 200 else 0x1DA1F2

    # Profile image URL (use high-res version)
    profile_img = getattr(followed_user, "profile_image_url", "") or ""
    if profile_img:
        profile_img = profile_img.replace("_normal.", "_400x400.")

    embed = discord.Embed(
        title="👀 New follow detected",
        color=color,
        url=f"https://twitter.com/{screen}",
        timestamp=datetime.utcnow()
    )

    # Set profile picture as thumbnail
    if profile_img:
        embed.set_thumbnail(url=profile_img)

    # Watcher and Now Follows side by side
    embed.add_field(
        name="👱 Watcher",
        value=f"[{watcher_display}](https://twitter.com/{watcher_username}) (@{watcher_username})",
        inline=True
    )
    embed.add_field(
        name="➡️ Now Follows",
        value=f"[{followed_display}](https://twitter.com/{screen}) (@{screen})",
        inline=True
    )

    # Bio in code block format
    if bio:
        embed.add_field(name="📝 Bio:", value=f"```\n{bio}\n```", inline=False)

    # Followers and Following side by side
    embed.add_field(name="👥 Followers", value=followers, inline=True)
    embed.add_field(name="📈 Following", value=following, inline=True)

    if follower_count_raw < 200:
        embed.set_footer(text="LOW follower account detected")
    else:
        embed.set_footer(text="")

    return embed


def format_hot_notification(followed_user, watchers) -> discord.Embed:
    """Embed for a hot account (2+ watchers followed in 24h)"""
    screen = followed_user.screen_name
    bio    = normalize_bio(getattr(followed_user, "description", "") or "")
    if len(bio) > 300:
        bio = bio[:297] + "..."

    followers = fmt_number(getattr(followed_user, "followers_count", 0))
    following = fmt_number(getattr(followed_user, "following_count",
                           getattr(followed_user, "friends_count", 0)))
    followed_display = getattr(followed_user, "name", screen) or screen

    watcher_count = len(watchers)

    embed = discord.Embed(
        title=f"{watcher_count} Watchers Follow Same Account",
        description=(
            f"**{watcher_count}** of the accounts you monitor just started "
            f"following this account within the last 24 hours!"
        ),
        color=0xFF4500,
        url=f"https://twitter.com/{screen}",
        timestamp=datetime.utcnow()
    )
    embed.add_field(
        name="🦍 Account",
        value=f"[{followed_display}](https://twitter.com/{screen}) @{screen}",
        inline=False
    )
    embed.add_field(name="👥 Followers", value=followers, inline=True)
    embed.add_field(name="📈 Following", value=following, inline=True)
    if bio:
        embed.add_field(name="📝 Bio", value=bio, inline=False)

    watcher_lines = []
    for wd in watchers:
        wu      = wd["watcher"]
        wdisplay = DISPLAY_NAMES_CACHE.get(wu, wu)
        ts      = wd.get("timestamp")
        ts_str  = ts.strftime("%H:%M") if isinstance(ts, datetime) else "?"
        watcher_lines.append(f"┗━ [{wdisplay}](https://twitter.com/{wu}) @{wu} at {ts_str}")

    embed.add_field(
        name=f"🎯 Followed by your watchlist ({watcher_count})",
        value="\n".join(watcher_lines) or "—",
        inline=False
    )
    embed.set_footer(text="🔥 X Hot Account Alert")
    return embed


def format_first_followers_embed(username, realname, total_followers, followers_list,
                                  start_idx=0, show_count=10):
    """Embed for first followers display"""
    end_idx  = min(start_idx + show_count, len(followers_list))
    shown    = followers_list[start_idx:end_idx]
    has_more = end_idx < len(followers_list)

    lines = []
    for i, f in enumerate(shown, start=start_idx + 1):
        fu = f["username"]
        fc = fmt_number(f["followers_count"])
        lines.append(f"{i}. [{fu}](https://twitter.com/{fu}) — {fc} followers")

    embed = discord.Embed(
        title=f"🔎 First Followers of @{username}",
        description=f"**{realname}** has **{fmt_number(total_followers)}** total followers",
        color=0x9B59B6,
        url=f"https://twitter.com/{username}",
        timestamp=datetime.utcnow()
    )
    embed.add_field(
        name=f"Showing #{start_idx+1}–{end_idx} (oldest first)",
        value="\n".join(lines) or "No followers found.",
        inline=False
    )
    embed.set_footer(text="X First Followers • X Follows Tracker")
    return embed, has_more, end_idx


def format_add_notification_embed(username, display_name, following_count, guild_name) -> discord.Embed:
    """Notification embed when a new X account is added for monitoring"""
    embed = discord.Embed(
        title="✅ New account added",
        description=f"Now tracking **@{username}**",
        color=0x2ECC71,
        timestamp=datetime.utcnow()
    )
    embed.set_footer(text=f"{guild_name}")
    return embed


# ============================================================
# DISCORD BOT
# ============================================================
intents = discord.Intents.default()
intents.message_content = True


bot = commands.Bot(command_prefix="!", intents=intents)



async def get_notify_channel(guild_id) -> discord.TextChannel | None:
    """
    Return the configured notification channel for the guild.
    Fallback order:
      1. Channel set via /setchannel
      2. First text channel where bot has send_messages permission
    """
    gid = str(guild_id)
    chan_id = GUILD_CHANNELS.get(gid)

    if chan_id:
        ch = bot.get_channel(int(chan_id))
        if ch:
            return ch
        # Saved channel no longer accessible – clear and fall through
        logger.warning(f"Saved channel {chan_id} for guild {gid} not accessible, falling back")
        del GUILD_CHANNELS[gid]
        save_data()

    # Fallback: find first text channel bot can write to
    guild = bot.get_guild(int(guild_id))
    if not guild:
        logger.warning(f"Guild {guild_id} not found in bot cache")
        return None

    for ch in guild.text_channels:
        perms = ch.permissions_for(guild.me)
        if perms.send_messages and perms.embed_links:
            logger.info(f"Auto-fallback notify channel for guild '{guild.name}': #{ch.name}")
            # Auto-save so we don't search every time
            GUILD_CHANNELS[gid] = ch.id
            save_data()
            return ch

    logger.error(f"No writable text channel found for guild {guild_id}")
    return None


# ============================================================
# MONITORING LOOP (background task)
# ============================================================
@tasks.loop(seconds=CHECK_INTERVAL)
async def monitor_loop():
    try:
        clean_old_tracker_data()

        # Gather all unique usernames being monitored across all guilds
        all_watched: dict[str, list[str]] = {}   # username → [guild_id, ...]
        for guild_id, usernames in WATCHED_ACCOUNTS.items():
            for uname in usernames:
                all_watched.setdefault(uname, [])
                if guild_id not in all_watched[uname]:
                    all_watched[uname].append(guild_id)

        if not all_watched:
            return

        logger.info(f"🔎 Checking {len(all_watched)} account(s)...")

        hot_accounts_sent = {}  # {followed_username: watcher_count} – prevent duplicate hot notifs

        for username, guild_ids in list(all_watched.items()):
            try:
                current = await get_following_usernames(username)
                if current is None:
                    continue
                current_lower = [u.lower() for u in current]

                if not FIRST_CHECK_DONE.get(username, False):
                    # First check: initialize baseline
                    FOLLOWING_CACHE[username] = current_lower
                    FIRST_CHECK_DONE[username] = True
                    if username not in NOTIFIED_ACCOUNTS:
                        NOTIFIED_ACCOUNTS[username] = set()
                    NOTIFIED_ACCOUNTS[username].update(current_lower)
                    logger.info(f"📋 @{username}: Baseline initialized ({len(current_lower)} accounts)")
                    save_data()
                    continue

                if username in FOLLOWING_CACHE:
                    cached_old = set(FOLLOWING_CACHE[username])
                    current_set = set(current_lower)
                    notified_set = NOTIFIED_ACCOUNTS.get(username, set())

                    # Detect truly new follows
                    truly_new = current_set - notified_set
                    truly_new_verified = []
                    for fu in truly_new:
                        if fu not in cached_old:
                            truly_new_verified.append(fu)
                        else:
                            # False positive guard
                            NOTIFIED_ACCOUNTS.setdefault(username, set()).add(fu)

                    if truly_new_verified:
                        logger.info(f"@{username} → {len(truly_new_verified)} new follow(s): {truly_new_verified[:5]}")

                        # Track all new follows first
                        for fu in truly_new_verified:
                            track_follow(username, fu)

                        # Group by followed_username
                        followed_map: dict[str, list[str]] = {}
                        for fu in truly_new_verified:
                            followed_map.setdefault(fu, []).append(username)

                        # Send notifications to all guilds monitoring this watcher
                        for fu, watchers_list in followed_map.items():
                            try:
                                user_details = await get_user_details(fu)
                                if not user_details:
                                    logger.warning(f"  ⚠️ get_user_details returned None for @{fu}, skipping notif")
                                    continue

                                hot_watchers = check_hot_account(fu)

                                if hot_watchers:
                                    cur_count  = len(hot_watchers)
                                    last_count = hot_accounts_sent.get(fu, 0)
                                    if fu not in hot_accounts_sent or cur_count > last_count:
                                        hot_accounts_sent[fu] = cur_count
                                        embed = format_hot_notification(user_details, hot_watchers)
                                        for gid in guild_ids:
                                            chan = await get_notify_channel(gid)
                                            if chan:
                                                logger.info(f"  🔥 HOT sending to #{chan.name} in guild {gid}")
                                                try:
                                                    await chan.send(embed=embed)
                                                    logger.info(f"  ✅ HOT notif sent for @{fu} to #{chan.name}")
                                                except Exception as e:
                                                    logger.error(f"  ❌ Send hot notif to guild {gid}: {e}")
                                            else:
                                                logger.error(f"  ❌ HOT: no channel found for guild {gid} — set one with /setchannel")

                                    # Mark all watchers as notified
                                    for w in watchers_list:
                                        NOTIFIED_ACCOUNTS.setdefault(w, set()).add(fu)
                                else:
                                    # Regular notification per watcher
                                    for w in watchers_list:
                                        if fu not in NOTIFIED_ACCOUNTS.get(w, set()):
                                            embed = format_regular_notification(w, user_details)
                                            for gid in guild_ids:
                                                chan = await get_notify_channel(gid)
                                                if chan:
                                                    logger.info(f"  📨 Sending notif @{w}→@{fu} to #{chan.name} in guild {gid}")
                                                    try:
                                                        await chan.send(embed=embed)
                                                        logger.info(f"  ✅ Notif sent: @{w}→@{fu} to #{chan.name}")
                                                    except Exception as e:
                                                        logger.error(f"  ❌ Send notif to guild {gid}: {e}")
                                                else:
                                                    logger.error(f"  ❌ REGULAR: no channel found for guild {gid} — set one with /setchannel")
                                            NOTIFIED_ACCOUNTS.setdefault(w, set()).add(fu)
                                            await asyncio.sleep(get_random_delay(1.5, 0.3))

                            except Exception as e:
                                logger.error(f"Notif processing @{fu}: {e}")

                    # Update cache
                    FOLLOWING_CACHE[username] = current_lower
                    NOTIFIED_ACCOUNTS.setdefault(username, set()).update(current_lower)
                else:
                    FOLLOWING_CACHE[username] = current_lower
                    NOTIFIED_ACCOUNTS.setdefault(username, set()).update(current_lower)

                save_data()
                await asyncio.sleep(get_random_delay(3.0, 0.3))

            except Exception as e:
                logger.error(f"Monitor error @{username}: {e}")

        logger.info(f"✅ Check done. Next in {CHECK_INTERVAL}s")

    except Exception as e:
        logger.error(f"❌ Monitor loop error: {e}")


@monitor_loop.before_loop
async def before_monitor():
    await bot.wait_until_ready()
    logger.info("🚀 Monitor loop starting in 15s...")
    await asyncio.sleep(15)


# ============================================================
# SLASH COMMANDS
# ============================================================
@bot.event
async def on_ready():
    logger.info(f"✅ Discord bot ready as {bot.user} (ID: {bot.user.id})")
    load_data()
    await init_twitter_clients()

    # ── Step 1: Clear ALL guild-specific command overrides ──
    # This removes the old duplicate guild commands that were set previously.
    for guild in bot.guilds:
        try:
            bot.tree.clear_commands(guild=guild)
            await bot.tree.sync(guild=guild)   # push empty list → clears guild overrides
            logger.info(f"   🗑️ Cleared guild commands for '{guild.name}' ({guild.id})")
        except Exception as e:
            logger.warning(f"   ⚠️ Clear guild cmds failed for '{guild.name}': {e}")

    # ── Step 2: Global sync only (single source of truth, no duplicates) ──
    try:
        global_cmds = await bot.tree.sync()
        cmd_names = ", ".join(f"/{c.name}" for c in global_cmds)
        logger.info(f"✅ Global sync: {len(global_cmds)} cmd(s) → {cmd_names}")
    except Exception as e:
        logger.error(f"Global sync error: {e}")

    if not monitor_loop.is_running():
        monitor_loop.start()



@bot.event
async def on_guild_join(guild: discord.Guild):
    """Log when bot joins a new guild (global commands apply automatically)"""
    logger.info(f"Joined new guild: '{guild.name}' ({guild.id})")




# ── !sync  — Manual force global re-sync (prefix command, no slash needed) ──
@bot.command(name="sync")
@commands.has_permissions(administrator=True)
async def prefix_sync(ctx: commands.Context):
    """Force global re-sync slash commands (admin only)"""
    msg = await ctx.send("⏳ Syncing slash commands globally...")
    try:
        # First clear any guild-specific overrides on this guild
        bot.tree.clear_commands(guild=ctx.guild)
        await bot.tree.sync(guild=ctx.guild)
        # Then do global sync
        cmds = await bot.tree.sync()
        cmd_list = "\n".join(f"• `/{c.name}` — {c.description}" for c in cmds)
        await msg.edit(content=(
            f"✅ **Synced {len(cmds)} slash command(s)** globally!\n\n"
            f"{cmd_list}\n\n"
            f"💡 Commands may take a moment to appear. Try typing `/` now."
        ))
        logger.info(f"Manual global sync: {len(cmds)} cmd(s) by {ctx.author}")
    except Exception as e:
        await msg.edit(content=f"❌ Sync failed: `{e}`")
        logger.error(f"Manual sync error: {e}")


# ── !invite  — Show correct OAuth2 invite URL ──
@bot.command(name="invite")
async def prefix_invite(ctx: commands.Context):
    """Show the correct invite URL with all required scopes"""
    bot_id = bot.user.id
    # Permissions: Send Messages, Embed Links, Read Message History, Add Reactions
    perms = discord.Permissions(
        send_messages=True,
        embed_links=True,
        read_messages=True,
        read_message_history=True,
        manage_messages=False,
        add_reactions=True,
    )
    url = discord.utils.oauth_url(
        bot_id,
        permissions=perms,
        scopes=("bot", "applications.commands")   # ← applications.commands is required!
    )
    embed = discord.Embed(
        title="🔗 Invite X Follows Tracker",
        description=(
            f"Use the link below to **re-invite** the bot with the correct scopes:\n\n"
            f"[➕ Click here to invite]({url})\n\n"
            "⚠️ Make sure to re-invite if slash commands aren't showing!\n"
            "The invite URL includes `applications.commands` scope which is required for slash commands."
        ),
        color=0x5865F2
    )
    embed.add_field(name="Required Scopes", value="`bot` + `applications.commands`", inline=False)
    embed.set_footer(text="After re-inviting, type !sync in any channel")
    await ctx.send(embed=embed)





# ---- /add ----
@bot.tree.command(name="add", description="Add a Twitter/X account to monitor")
@app_commands.describe(username="Twitter username (without @)")
async def cmd_add(interaction: discord.Interaction, username: str):
    await interaction.response.defer(thinking=True)

    username = username.replace("@", "").lower().strip()

    if not re.match(r'^[a-zA-Z0-9_]{1,15}$', username):
        await interaction.followup.send(
            "❌ Invalid username format. Only letters, numbers and underscores (max 15 chars).",
            ephemeral=True
        )
        return

    guild_id = str(interaction.guild_id)

    if guild_id in WATCHED_ACCOUNTS and username in WATCHED_ACCOUNTS[guild_id]:
        await interaction.followup.send(
            f"ℹ️ Already monitoring **@{username}**.",
            ephemeral=True
        )
        return

    # ── Auto-save this channel as the notification channel for this guild ──
    # The channel where /add is used becomes the permanent notify channel.
    # If already set to a different channel, keep the existing one.
    if guild_id not in GUILD_CHANNELS:
        GUILD_CHANNELS[guild_id] = interaction.channel_id
        logger.info(f"📣 Notify channel auto-set to #{interaction.channel.name} ({interaction.channel_id}) for guild {guild_id}")

    # Fetch following to verify account + cache baseline
    await interaction.followup.send(
        f"⏳ setting up monitoring for **@{username}**...",
        ephemeral=False
    )

    following = await get_following_usernames(username)

    if following is None:
        await interaction.channel.send(f"❌ Could not access **@{username}**. Account may not exist or is private.")
        return

    if len(following) == 0:
        await interaction.channel.send(f"⚠️ **@{username}** has 0 following — cannot monitor.")
        return

    # Add to watched
    WATCHED_ACCOUNTS.setdefault(guild_id, []).append(username)
    FOLLOWING_CACHE[username]  = following
    FIRST_CHECK_DONE[username] = True
    NOTIFIED_ACCOUNTS.setdefault(username, set()).update(following)
    save_data()

    display_name = DISPLAY_NAMES_CACHE.get(username, username)
    guild_name   = interaction.guild.name if interaction.guild else "Unknown"
    embed = format_add_notification_embed(username, display_name, len(following), guild_name)

    # Always send to this channel — it IS the notify channel
    await interaction.channel.send(embed=embed)
    logger.info(f"✅ Now monitoring @{username} for guild {guild_id} | notify → #{interaction.channel.name}")


# ---- /remove ----
@bot.tree.command(name="remove", description="Stop monitoring a Twitter/X account")
@app_commands.describe(username="Twitter username to remove")
async def cmd_remove(interaction: discord.Interaction, username: str):
    username = username.replace("@", "").lower().strip()
    guild_id = str(interaction.guild_id)

    if guild_id not in WATCHED_ACCOUNTS or username not in WATCHED_ACCOUNTS[guild_id]:
        await interaction.response.send_message(
            f"ℹ️ **@{username}** is not being monitored.",
            ephemeral=True
        )
        return

    WATCHED_ACCOUNTS[guild_id].remove(username)
    if not WATCHED_ACCOUNTS[guild_id]:
        del WATCHED_ACCOUNTS[guild_id]

    # Clean up cache for this username if no other guild is monitoring it
    still_watched = any(username in ul for ul in WATCHED_ACCOUNTS.values())
    if not still_watched:
        FOLLOWING_CACHE.pop(username, None)
        FIRST_CHECK_DONE.pop(username, None)

    save_data()
    await interaction.response.send_message(
        f"✅ Stopped monitoring **@{username}**.",
        ephemeral=False
    )


# ---- /list ----
@bot.tree.command(name="list", description="Show all monitored Twitter/X accounts")
async def cmd_list(interaction: discord.Interaction):
    guild_id  = str(interaction.guild_id)
    usernames = WATCHED_ACCOUNTS.get(guild_id, [])

    if not usernames:
        await interaction.response.send_message(
            "📋 No accounts are being monitored yet.\nUse `/add <username>` to start!",
            ephemeral=True
        )
        return

    lines = []
    for i, uname in enumerate(usernames, 1):
        display = DISPLAY_NAMES_CACHE.get(uname, uname)
        lines.append(f"{i}. [{display}](https://twitter.com/{uname}) @{uname}")

    notify_chan = await get_notify_channel(guild_id)
    chan_str = f"<#{notify_chan.id}>" if notify_chan else "Not set"
    lines.append(f"📣 Notify Channel {chan_str}")

    embed = discord.Embed(
        title="📋 List Monitored",
        description="\n".join(lines),
        color=0x1DA1F2,
        timestamp=datetime.utcnow()
    )

    await interaction.response.send_message(embed=embed)


# ---- /firstfollower ----
@bot.tree.command(name="firstfollower", description="Show the first (oldest) followers of any X account")
@app_commands.describe(username="Twitter username to look up")
async def cmd_firstfollower(interaction: discord.Interaction, username: str):
    await interaction.response.defer(thinking=True)

    username = username.replace("@", "").lower().strip()

    processing = await interaction.followup.send(
        f"🔍 Fetching first followers for **@{username}**...\n⏳ This may take 10–60 seconds..."
    )

    try:
        user_details, total_followers, followers_list = await fetch_first_followers(username, max_count=20)

        if not user_details:
            await processing.edit(content=f"❌ Could not find account **@{username}**.")
            return

        if not followers_list and total_followers > 0:
            await processing.edit(
                content=f"⚠️ **@{username}** has {fmt_number(total_followers)} followers, "
                        f"but the list is private or unavailable."
            )
            return

        if not followers_list:
            await processing.edit(content=f"ℹ️ **@{username}** has no followers yet.")
            return

        realname = getattr(user_details, "name", None) or username.capitalize()
        embed, has_more, end_idx = format_first_followers_embed(
            username, realname, total_followers, followers_list[:20],
            start_idx=0, show_count=10
        )

        # Build view with "Show More" button if applicable
        view = FirstFollowerView(username, realname, total_followers, followers_list[:20], end_idx) \
               if has_more else None

        await processing.edit(content=None, embed=embed, view=view)

    except Exception as e:
        logger.error(f"firstfollower @{username}: {e}")
        await processing.edit(content=f"❌ Error fetching first followers for **@{username}**: {e}")


# ---- /hot ----
@bot.tree.command(name="hot", description="Show current hot accounts (2+ watchers followed in 24h)")
async def cmd_hot(interaction: discord.Interaction):
    guild_id  = str(interaction.guild_id)
    usernames = WATCHED_ACCOUNTS.get(guild_id, [])

    if not usernames:
        await interaction.response.send_message("No accounts are being monitored.", ephemeral=True)
        return

    cutoff = datetime.now() - timedelta(hours=24)
    hot_list = []
    for followed_username, watchers in FOLLOW_TRACKER.items():
        recent = [w for w in watchers
                  if isinstance(w["timestamp"], datetime) and w["timestamp"] >= cutoff]
        if len(recent) >= HOT_ACCOUNT_THRESHOLD:
            # Check if any watcher belongs to this guild
            guild_watchers = [w for w in recent if w["watcher"] in usernames]
            if guild_watchers:
                hot_list.append((followed_username, len(recent), guild_watchers))

    hot_list.sort(key=lambda x: x[1], reverse=True)

    if not hot_list:
        await interaction.response.send_message(
            "🌡️ No hot accounts detected in the last 24 hours.",
            ephemeral=True
        )
        return

    embed = discord.Embed(
        title="🔥 Hot Accounts (Last 24h)",
        description=f"Accounts followed by **{HOT_ACCOUNT_THRESHOLD}+** of your watchers",
        color=0xFF4500,
        timestamp=datetime.utcnow()
    )

    for i, (fu, count, watchers) in enumerate(hot_list[:10], 1):
        fu_display    = DISPLAY_NAMES_CACHE.get(fu, fu)
        watcher_names = ", ".join(f"@{w['watcher']}" for w in watchers[:5])
        if len(watchers) > 5:
            watcher_names += f" +{len(watchers) - 5} more"
        embed.add_field(
            name=f"{i}. [{fu_display}](https://twitter.com/{fu}) @{fu}",
            value=f"🎯 {count} watcher(s): {watcher_names}",
            inline=False
        )

    embed.set_footer(text="Hot Accounts")
    await interaction.response.send_message(embed=embed)


# ============================================================
# DISCORD VIEWS (Pagination for /firstfollower)
# ============================================================
class FirstFollowerView(discord.ui.View):
    def __init__(self, username, realname, total_followers, followers_list, current_end_idx):
        super().__init__(timeout=120)
        self.username        = username
        self.realname        = realname
        self.total_followers = total_followers
        self.followers_list  = followers_list
        self.current_end_idx = current_end_idx

    @discord.ui.button(label="Show More", style=discord.ButtonStyle.primary, emoji="📋")
    async def show_more(self, interaction: discord.Interaction, button: discord.ui.Button):
        start_idx = self.current_end_idx
        embed, has_more, end_idx = format_first_followers_embed(
            self.username, self.realname, self.total_followers,
            self.followers_list, start_idx=start_idx, show_count=10
        )
        self.current_end_idx = end_idx
        if not has_more:
            button.disabled = True
        await interaction.response.edit_message(embed=embed, view=self)

    @discord.ui.button(label="Close", style=discord.ButtonStyle.danger, emoji="🗑️")
    async def close_view(self, interaction: discord.Interaction, button: discord.ui.Button):
        await interaction.message.delete()


# ============================================================
# ERROR HANDLING
# ============================================================
@bot.tree.error
async def on_app_command_error(interaction: discord.Interaction, error: app_commands.AppCommandError):
    if isinstance(error, app_commands.MissingPermissions):
        await interaction.response.send_message(
            "❌ You need **Manage Channels** permission to use this command.",
            ephemeral=True
        )
    else:
        logger.error(f"App command error: {error}")
        try:
            await interaction.response.send_message(f"❌ An error occurred: {error}", ephemeral=True)
        except Exception:
            pass


@prefix_sync.error
async def sync_error(ctx: commands.Context, error):
    if isinstance(error, commands.MissingPermissions):
        await ctx.send("❌ You need **Administrator** permission to use `!sync`.")
    else:
        await ctx.send(f"❌ Error: `{error}`")


# ============================================================
# ENTRY POINT
# ============================================================
if __name__ == "__main__":
    bot.run(DISCORD_TOKEN, log_handler=None)
