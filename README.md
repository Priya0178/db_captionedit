# db_captionedit

Bulk-edit video captions in one Telegram channel. The bot reads small parts of each file and caches metadata on your VPS. It supports videos sent as documents.

**Movie.mkv**

**🎬720p ⏳1h35m4s**  
**🔊Hindi, English**  
**💬English**

If metadata is unavailable, the bot uses the filename alone and lists the post in `/issues`.

## Set up with Docker

1. Give each bot **Edit Messages** permission as a channel admin.
2. In the project folder, run `cp -n .env.example .env`. Keep `.env` private.
3. Set `API_ID`, `API_HASH`, `BOT_TOKEN`, `CHANNEL_ID` (starts with `-100`) and `ADMINS` (numeric user IDs separated by spaces).
4. For extra bots, add up to four distinct tokens to `WORKER_BOT_TOKENS`, separated by commas. Leave it empty for one bot.
5. Run `docker compose up -d --build`. Send `/start` privately to the main bot.

## Commands

**Preview first.** `/apply` replaces existing captions and formatting. The range includes both message IDs.

| Command | Action |
| --- | --- |
| `/bots` | Check bot access and waits. |
| `/preview 100 120` | Preview up to three captions without editing. |
| `/apply 100 120` | Edit eligible posts in that range. |
| `/status` | Check progress, speed and FloodWaits. |
| `/stop` · `/resume 5` | Pause the active task or resume task 5. |
| `/issues 5` | List unresolved posts for task 5. |
| `/retry 5` · `/retry 5 112` | Retry all open issues or just message 112. |

Replace `5` with your task ID. Finish the original task before retrying issues.

## Update the VPS

If a task is running, send `/stop` and wait for `/status` to show **Paused**. Keep the same project folder and Docker volume. It holds sessions, progress and caption backups.

```bash
git pull --ff-only
docker compose up -d --build
docker compose logs --tail=50 bot
```

Check `/bots` and use `/resume` to continue the latest paused task.
