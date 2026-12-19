# db_captionedit

Edit captions for existing videos and video documents in one Telegram channel. Only the configured admins can run commands, in a private chat with the bot.

## Update an existing VPS

Use the same checkout, Compose project name and volume as before. If a job is running, use /stop and wait for /status to show Paused. Existing job checkpoints and original backups are preserved.

1. Run `git pull --ff-only`.
2. The caption update needs no .env changes. The optional speed settings below are useful for older deployments with EDIT_DELAY=1.
3. Run `docker compose up -d --build`. Check startup with `docker compose logs --tail=50 bot`.
4. Test a short range before a large job. The existing backups table and Docker volume are reused.

```dotenv
EDIT_DELAY=0.4
PROBE_WORKERS=4
PROGRESS_INTERVAL=8
```

## First installation

Copy .env.example to .env. Set API_ID, API_HASH, BOT_TOKEN, the full numeric CHANNEL_ID beginning with -100 and one or more space-separated numeric user IDs in ADMINS. Keep the file private. Add the bot as a channel admin with permission to edit messages. Use one running bot instance per data volume. Start with `docker compose up -d --build` and send /start in the bot's private chat.

## Caption layout

With video metadata, the preview and channel post use the same bold caption.

**Movie.Name.2026.mkv**

**🎬480p ⏳1h35m4s**  
**🔊Hindi, English**  
**💬English**

The first line shows the original filename, including its extension, when available. A blank line separates the filename from the quality, duration, audio languages and embedded subtitle languages. Each uses `None` when no language is available, including untagged tracks. Missing height or duration also appears as `None`. If the probe finds no usable video metadata, only the bold filename is shown. The bot leaves the actual filename unchanged.

Preview a small range with `/preview 1 20`. After the update, `/resume` continues pending files with the new layout. To change previously processed messages, run `/apply` again for those IDs. Cached audio and subtitle details are reused. Each message gets its own filename even when several messages share the same media.

## Commands

| Bot command | What happens |
| --- | --- |
| /preview 1 20 | Show up to three proposed captions. Stops after three samples. No channel edits or changes to the saved job. |
| /apply 1 20 | Scan message IDs 1 through 20, then replace eligible captions. |
| /status | Show the current or most recently updated job, even after a restart. |
| /stop | Pause safely. An in-flight request may finish. |
| /resume | Continue the latest job from its saved queue. If only failures remain, retry those files. |
| /status 5 | Look up task #5, including an older task. |
| /resume 5 | Resume task #5. Only one job can run at a time. |

For a large range, /apply 1 100000 means **message IDs**, inclusive. It may contain fewer than 100,000 files. The first progress bar counts IDs scanned in batches of 200 and shows videos found so far. Text, photos and missing messages do not inflate the video total. The second bar shows the exact number of candidate files, processed count, remaining queue, successful edits, unchanged captions, skipped files, failures and estimated time for the current phase. The estimate starts after progress is measured. One Telegram message is refreshed periodically.

Files deleted or replaced between scan and processing are skipped. Failed edits are counted separately from unprocessed files. Check failures even at 100%. A batch read error pauses the task at the last committed batch. Telegram FloodWait pauses requests before retrying. After a restart, use /status and then /resume to continue. Recovery is manual so restarting the container cannot silently start bulk edits.

## Progress on the VPS

The default Compose volume captionbot_data is mounted at /data. Keep it across updates. Removing the volume, for example with docker compose down -v, removes checkpoints, the Telegram session and backups.

Read the latest snapshot with `docker compose exec bot cat /data/progress.json`. If the bot is stopped, use `docker compose run --rm --no-deps bot cat /data/progress.json` from the same project. Timestamps are UTC. The start link points to the requested first ID, which may be missing. The scan cursor, last processed link and last confirmed successful edit link are separate. A link stays null until that event occurs. Private links require channel access.

SQLite in /data/captions.sqlite3 holds the job history, pending IDs, failures, metadata cache and original captions. Each scan batch and each file result is committed with its counters. The JSON snapshot is atomically replaced after each checkpoint and rebuilt from SQLite at startup. Resume uses the queue, so it does not depend on consecutive message IDs. If Telegram accepted an edit just before a crash, an already matching caption is counted as unchanged on resume.

## Speed and media handling

- PROBE_WORKERS (1–8, default 4) limits concurrent metadata reads and ffprobe processes. Reduce to 2 on a small VPS if memory or CPU is tight. TgCrypto accelerates Pyrofork media transfers.
- EDIT_DELAY (seconds, default 0.4) is the minimum interval between starting successive caption edits. Edits are sent in order. Network latency, server resources and Telegram limits affect throughput. Increase the interval if you see frequent waits.
- PROGRESS_INTERVAL (seconds, minimum 5, default 8) controls live updates. Saving progress does not wait for the next Telegram update.
- MAX_CHUNKS (1–8, default 4) caps the prefix read in memory, in MiB. The bot requests fewer bytes than the known file size and skips probing files at or below 1 MiB or with unknown size. PROBE_TIMEOUT defaults to 20 seconds. Successful details are cached by file unique ID and chunk limit. No media files are stored on the VPS.
- The bot skips an identical caption when its full text is already bold. Matching plain text is updated to bold.

**Applying changes replaces existing captions and formatting.** The first original caption and basic entity offsets are backed up before sending an edit. Restoration is manual and some formatting may require extra work. Protect the volume. This bot does not update MongoDB, re-index a filter bot or automatically process new posts.

## Local tests

With Python 3.11 or 3.12, install requirements.txt and run `python -m unittest -v`. Tests use a temporary database and mocked Telegram requests. Production also requires ffprobe, included in the Docker image.
