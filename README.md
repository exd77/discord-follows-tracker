# discord-follows-tracker

A Discord bot that watches Twitter/X accounts and reports who they start following — in real time, with a "hot account" leaderboard for accounts trending across your watchlist. Built on `discord.py` slash commands + `twikit`, with cookie rotation across up to 5 Twitter accounts.

## Features

- **Live follow detection** — when any account on your watchlist follows someone new, the bot posts an embed to your notification channel with the new follow's bio, follower count, and a tag for "followed by N of your watchers".
- **Hot account leaderboard** — `/hot` lists accounts that 2+ of your watchers followed in the last 24 hours, useful for spotting alpha / drops / launches early.
- **First followers lookup** — `/firstfollower <user>` paginates the oldest followers of any X account.
- **Multi-guild** — every Discord server keeps its own watchlist + notification channel.
- **Permanent dedupe** — once a follow is announced, it never re-fires even if the watcher unfollows and re-follows.
- **Cookie rotation** — round-robin across up to 5 Twitter cookie pairs to ride out rate limits.
- **Single-instance lock** — `start.sh` uses `flock` so two copies can't run against the same data dir.

## Quickstart

```bash
# 1. Clone & enter
git clone https://github.com/exd77/discord-follows-tracker.git
cd discord-follows-tracker

# 2. Set up Python env
python3 -m venv venv
source venv/bin/activate
pip install -r requirements.txt

# 3. Configure secrets
cp .env.example .env
nano .env   # fill in DISCORD_TOKEN + at least one TWITTER_AUTH_TOKEN_1/CT0_1 pair

# 4. Run
bash start.sh
# or directly:  python bot.py
```

`start.sh` expects the venv at `/home/ubuntu/discord/venv-tweets/bin/python3` (shared with the tweets bot). If you set up the venv in `./venv` instead, edit the `VENV_PYTHON=` line at the top.

## Discord commands

All commands are slash commands. Run `/setchannel` first in the channel where you want notifications.

| Command | What it does |
| --- | --- |
| `/setchannel` | Pin notifications to the current channel for this guild. Requires Manage Channels. |
| `/add <username>` | Add an X account to this guild's watchlist. |
| `/remove <username>` | Stop watching an X account in this guild. |
| `/list` | Show every account being watched in this guild. |
| `/hot` | Show accounts followed by 2+ of your watchers in the last 24h (threshold configurable via `HOT_ACCOUNT_THRESHOLD`). |
| `/firstfollower <username>` | Paginated list of the oldest (earliest) followers of any X account. |

There are also two prefix commands for the bot owner:

- `!sync` — force a slash-command sync (run after pulling new commands).
- `!invite` — print the OAuth2 invite URL for the bot.

## Environment variables

```
DISCORD_TOKEN           # Discord bot token from the Developer Portal
CHECK_INTERVAL          # Seconds between polling cycles (default: 300)
HOT_ACCOUNT_THRESHOLD   # Min watchers needed for /hot to surface an account (default: 2)
TWITTER_AUTH_TOKEN_1..5 # Twitter cookie auth_token, repeat for up to 5 accounts
TWITTER_CT0_1..5        # Twitter cookie ct0, paired with the auth_token above
```

You need at least `TWITTER_AUTH_TOKEN_1` + `TWITTER_CT0_1`. Adding more pairs gives the bot rotation fallbacks.

## How the bot works

1. **Boot.** `discord.py` connects, slash commands are synced. State files are loaded from `data/` if they exist (everything starts empty otherwise).
2. **Twikit auth.** All configured cookie pairs are loaded. The bot picks one to start; the rest sit on the bench for rotation.
3. **Polling loop.** Every `CHECK_INTERVAL` seconds, the bot iterates through every watched account across every guild:
   - Calls Twikit to fetch the watcher's current following list.
   - Diffs against the cached following list from the previous cycle.
   - For each new follow → checks `notified_accounts.json` to confirm it's never been announced before, then posts the embed and writes the follow event into `follow_tracker.json` with a timestamp.
4. **Hot detection.** `/hot` reads `follow_tracker.json`, groups by followed account in the last 24h, and shows any account that crossed `HOT_ACCOUNT_THRESHOLD` distinct watchers.
5. **First followers.** `/firstfollower` walks the followers endpoint of the target X account in cursor order and paginates the result with reaction-based navigation.
6. **State persistence.** Mutations from `/add`, `/remove`, `/setchannel` flush their respective JSON file immediately. The polling loop writes `following_cache.json` + `notified_accounts.json` after every cycle.
7. **Cookie rotation.** Twikit errors that look like rate limits or bad cookies trip the bot to the next configured pair. If all 5 pairs are dead, polling pauses until the next cycle.

## File layout

```
discord-follows-tracker/
├─ bot.py              # main bot + slash commands + polling loop
├─ requirements.txt    # discord.py, twikit, python-dotenv
├─ start.sh            # flock-guarded launcher using shared venv path
├─ .env.example        # env var template
├─ .gitignore          # excludes .env, data/, venv, lock files
└─ README.md
```

State files generated at runtime under `data/` (excluded by `.gitignore`):

| File | Contents |
| --- | --- |
| `discord_channels.json` | Guild → notification channel ID. |
| `watched_accounts.json` | Guild → list of X usernames being watched. |
| `following_cache.json` | Watcher → snapshot of their last-seen following list. |
| `follow_tracker.json` | Append-only log of `(watcher, followed, timestamp)` events. |
| `notified_accounts.json` | Permanent dedupe set so the same follow never re-fires. |
| `display_names_cache.json` | X user_id → display name cache to avoid extra API hits. |

## Notes

- `data/` holds real guild and channel IDs — keep it out of source control. The provided `.gitignore` excludes it.
- Slash commands take a few minutes to propagate after the first `/sync`. Use `!sync` if you don't see them.
- Twikit can break when X changes their API. If you see crashes around `legacy['followers_count']` or transaction signing, run [twikit-hotfix](https://github.com/exd77/twikit-hotfix).
- The bot is happy to share a venv with other twikit-based bots. `start.sh` points to a shared one by default — adjust if you prefer per-bot venvs.
