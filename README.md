# db_captionedit

Edit captions for existing videos and video documents in one Telegram channel. Only the configured admins can run commands, in a private chat with the bot.

## Update an existing VPS

Keep the same project directory, Compose project name and data volume. If a task is running, send `/stop` to the main bot and wait for `/status` to show Paused. Note the task number.

1. Run `git pull --ff-only`.
2. Edit the existing private `.env` on the VPS. Keep `BOT_TOKEN` unchanged. To run five bots, add the other four tokens to `WORKER_BOT_TOKENS` as shown below. Replace the placeholders. Leave the setting empty to keep single-bot mode.
3. Run `docker compose up -d --build`. A restart alone does not rebuild the image. Check startup with `docker compose logs --tail=50 bot`.
4. In the main bot's private chat, send `/bots`. Use `/bots 123` with an actual video message ID to check all five sessions against the same post without editing it. Expect `5/5 ready` and `5/5 matched`.
5. Use `/preview 1 20` on a suitable range. Send `/resume 5` to continue a paused task numbered 5. For a new job, try `/apply` on a small range first. This changes real channel captions.

```dotenv
WORKER_BOT_TOKENS=TOKEN_2,TOKEN_3,TOKEN_4,TOKEN_5
EDIT_DELAY=3
CHANNEL_EDIT_DELAY=1
CHANNEL_REQUEST_DELAY=0.15
PROBE_WORKERS=1
MAX_CHUNKS=4
PROGRESS_INTERVAL=60
```

Existing values in `.env` override the new defaults. Update them before rebuilding if your bots hit frequent waits. Keep the existing API credentials and Docker volume. Use one process per channel.

## Recover a paused bulk task

1. Send `/stop` and confirm `Paused` with `/status 13`. Use the actual task number in place of 13. When upgrading, take a backup of the existing data volume while the container is stopped. Rebuild in the same project directory.
2. Check `/bots` after Telegram's wait expires. Workers that start during a wait recheck their permissions during an active job after their own deadline.
3. For an original task with unconfirmed edits, run `/repair 13` once and wait for its result. It reads only failed verification IDs with a saved target, without streaming media or writing to the channel. It verifies the file identity and exact text. Already correct posts move from Failed to Unchanged. Filename-only matches remain listed for metadata review.
4. Captions matching the stored target but lacking bold formatting, and old captions matching the original backup, return to Pending. The pending count can increase. Changed, missing or replaced posts stay on the issue list. The original task ID and scan checkpoint remain intact.
5. Send `/resume 13` to process the saved queue. The worker checks queued repairs against the current media and caption again before writing. Review `/issues 13` for remaining failures. Do not start a new `/apply` for the same range.

`/recheck 13` only reconciles confirmed matches in the local database. Use `/repair 13` to include the safe requeue step. Both commands require a paused or errored original task with no issue retry in progress. Both can be interrupted with `/stop` and repeated. Neither changes channel captions. After the original queue finishes, an individual `/retry 13 245` explicitly targets the current post, so review its content first.

## First installation

Copy `.env.example` to `.env`. Set `API_ID`, `API_HASH`, `BOT_TOKEN`, the full numeric `CHANNEL_ID` beginning with -100 and one or more space-separated numeric user IDs in `ADMINS`. The same API ID and hash are used for all sessions. Add each bot as an admin of that channel with **Edit Messages** enabled. Keep all tokens private. Start one container with `docker compose up -d --build` and send `/start` to the main bot.

## One main bot and up to four workers

The main bot takes admin commands and works alongside the other bots during both scanning and editing. The extra bots start automatically in the same process. They have separate Telegram sessions in `/data` and no command handlers. Use distinct bot IDs and a single running instance for this data volume. Duplicate bot IDs or malformed tokens fail configuration checks before the job starts.

- During scanning, each ready bot reads a different batch of up to 200 message IDs at the same time. Five bots can check up to 1,000 IDs per round. Missing IDs across these batches are grouped for up to two more reads. A worker read error sends its batch back to the main bot for a fresh read. SQLite records the results and advances the scan position only after a full round. An interrupted round can be read again safely on resume.
- During editing, each available bot takes a different batch, reads its own Telegram file references, prepares captions, edits and verifies them. Batches finish in parallel, so a lower ID may finish after a higher one. The last processed link is informational. Resume uses the exact pending IDs, including on retries.
- `/status` shows the combined progress and a line for Main and each worker. During the scan, it shows the number of IDs checked by each bot in completed rounds. An ID counts once even if it needed extra reads. Earlier versions saved only the overall scan count, so per-bot totals start from the upgrade for an existing scan. After scanning, each bot shows its checked and edited counts, speed and waits. Previews use the main bot alone.
- Each bot observes its Telegram FloodWait and saves the deadline on the VPS. Other healthy clients can continue their own work. Telegram limits and channel latency can affect all clients. Five bots do not guarantee five times the speed.
- Workers that fail startup or lack permission are excluded. If a worker loses access during a batch, unfinished IDs stay queued for the available bots. A failed main scan or a lack of usable editors pauses the job. Use `/bots` when idle to recheck permissions after fixing them or after a startup wait expires. For sign-in failures, check the tokens, recreate the container and check `/bots` again.
- The main session must match `BOT_TOKEN`. Worker session names use the bot's numeric ID so reordering the token list cannot swap accounts. Keep the volume private and reuse it when rebuilding.

## Caption layout

With video metadata, the preview and channel post use the same bold caption.

**Movie.Name.2026.mkv**

**🎬480p ⏳1h35m4s**  
**🔊Hindi, English**  
**💬English**

The first line shows the original filename, including its extension, when available. A blank line separates the filename from the quality, duration, audio languages and embedded subtitle languages. Each uses `None` when no language is available, including untagged tracks. Missing height or duration also appears as `None`. If the probe finds no usable video metadata, only the bold filename is shown. The bot leaves the actual filename unchanged.

Preview a small range with `/preview 1 20`. After the update, `/resume` continues pending files with the new layout. To change previously processed messages, run `/apply` again for those IDs. Cached audio and subtitle details are reused. Each message gets its own filename even when several messages share the same media.

The quality label uses the video height, including cached heights. It does not resize the video.

| Height in pixels | Caption |
| --- | --- |
| 1–480 | 480p |
| 481–720 | 720p |
| 721–1080 | 1080p |
| 1081–2160 | 4k |
| Above 2160 | Original height followed by p |

## Commands

| Bot command | What happens |
| --- | --- |
| /bots | Show configured sessions, permissions and current waits. Recheck permissions when idle. |
| /bots 123 | While idle, compare video 123 across the sessions. Healthy bots check current permissions and read the post in parallel. No media streaming or edits. |
| /preview 1 20 | Show up to three proposed captions. Stops after three samples. No channel edits or changes to the saved job. |
| /apply 1 20 | Scan message IDs 1 through 20, then replace eligible captions. |
| /status | Show the current or most recently updated job, even after a restart. |
| /issues | Show the running task’s issues or the newest created task’s list when idle. |
| /issues 1 | Show Task #1 only. |
| /recheck 1 | Verify stored failures against current posts and reconcile already correct captions. |
| /repair 1 | Recheck and queue eligible repairs while paused. Use /resume 1 to send edits. |
| /retry 1 123 | Recheck just message 123 on Task #1’s open list. |
| /retry 1 | Recheck all open issues for Task #1. |
| /issues 5 2 | Show page 2 for task #5. |
| /stop | Pause safely. An in-flight request may finish. |
| /resume | Continue the latest job from its saved queue. If only failures remain, retry eligible files and leave protected caption changes for review. |
| /status 5 | Look up task #5, including an older task. |
| /resume 5 | Resume task #5. Only one job can run at a time. |

For a large range, /apply 1 100000 means **message IDs**, inclusive. It may contain fewer than 100,000 files. The first progress bar counts IDs in completed scan rounds and shows videos found so far. Text, photos and missing messages do not inflate the video total. The second bar shows the exact number of candidate files, processed count, remaining queue, successful edits, unchanged captions, skipped files, failures and estimated time for the current phase. The estimate starts after progress is measured. One Telegram message is refreshed periodically.

## Separate issue lists and retries

Each /apply task has its own persistent issue list. At completion the bot shows the first 10 unresolved posts with their links, reasons and individual retry commands. Each page gives the command for the next page when available. A new task starts with an empty list, including when it covers the same range. Opening or retrying an older task leaves the other lists intact.

For example, after Task #2 finishes, use /issues 1 to see Task #1. Use /retry 1 123 for one listed Telegram message ID, or /retry 1 for the entire list. The task number is required. A retry uses the original task ID and reads only its selected open IDs. It checks the current media, probes metadata again, and verifies the caption. A resolved post leaves that task’s list. A file that still has no metadata stays on the list. An individual retry can inspect a generic document using the same bounded prefix. It edits that document only when the probe confirms video metadata in a recognized video container. Unavailable posts and unsupported documents remain listed for review.

Use /stop to pause a retry and /resume 1 to continue that retry after a restart. Finish the original scan and edit run before retrying issues. Bulk retry skips a replacement when the original media ID is known. Check the link before retrying an individual post because that command targets its current video. Previous issue records are upgraded in the same SQLite database. Keep the existing Docker volume.

## Checking missed captions

The bot retries missing or empty IDs twice in smaller requests containing just those IDs. It verifies writes by reading the posts back from the channel in groups of up to 10, so progress can lag slightly. If verification sees the previous text or incomplete formatting, it waits a second and checks again before resending at most once. A timeout or Telegram server error during a write triggers a read-back before a resend. A message can have multiple bold spans. Verification requires the exact caption and bold coverage of all non-whitespace characters, with Telegram UTF-16 offsets. A different file or a new caption from another admin stops the automatic retry.

- **Edited** means the expected caption and bold formatting were confirmed on the same media after sending an edit.
- **Unchanged** means the requested bold caption was already present, or Telegram reported no change and a fresh read confirmed it.
- **Failed** includes unconfirmed edits and files that became unavailable after scanning. Use /issues to check the reason. Once processing finishes, /resume retries failed files. Review any competing admin edits first.
- **Skipped** means a scanned file changed or was replaced. Review the linked post before retrying its current video.
- **Unavailable IDs** includes deleted or inaccessible posts and IDs still missing during the initial scan. These are outside the file total. If a post exists, check access and use the individual retry command shown in /issues.
- **Other posts** includes text, photos and documents that were not identified as videos. Unrecognized documents are listed in /issues for review.
- **Filename only** is a subset of edited and unchanged files where metadata was unavailable. It does not increase the processed count.

If the task pauses after a read error, the last committed checkpoint is retained. After a restart, use /status and then /resume to continue. Recovery is manual so restarting the container cannot silently start bulk edits. Detailed issue links are recorded for work processed by this version.

## Progress on the VPS

The default Compose volume captionbot_data is mounted at /data. Keep it across updates. Removing the volume, for example with docker compose down -v, removes checkpoints, the Telegram sessions and backups.

Read the latest snapshot with `docker compose exec bot cat /data/progress.json`. If the bot is stopped, use `docker compose run --rm --no-deps bot cat /data/progress.json` from the same project. Timestamps are UTC. The start link points to the requested first ID, which may be missing. The scan cursor, last processed link and last confirmed successful edit link are separate. A link stays null until that event occurs. Private links require channel access.

SQLite in /data/captions.sqlite3 holds the job history, pending IDs, failures, metadata cache and original captions. Each scan round and each file result is committed with its counters. The JSON snapshot is atomically replaced after each checkpoint and rebuilt from SQLite at startup. Resume uses the queue, so it does not depend on consecutive message IDs. If Telegram accepted an edit just before a crash, an already matching caption is counted as unchanged on resume.

## Speed and media handling

- PROBE_WORKERS (1–8, default 1) limits concurrent metadata reads and ffprobe processes **per bot**. With five bots, a value of 4 allows up to 20 simultaneous probes. On a 4-vCPU, 8 GB VPS, start with 1 per bot and monitor CPU, memory and throughput. TgCrypto accelerates Pyrofork media transfers.
- EDIT_DELAY (seconds, default 3) is the minimum interval between successive caption edit starts on each bot. Each bot sends edits in order within its batch. Network latency, server resources and Telegram limits affect throughput. Increase the interval if you see frequent waits.
- CHANNEL_EDIT_DELAY (default 1 second) spaces caption writes across all accounts in this process. CHANNEL_REQUEST_DELAY (default 0.15 seconds) spaces the starts of batch reads, metadata probes, verification reads and caption edits. A probe can make several internal Telegram requests. The limiter does not count individual chunks, authentication, health checks or private admin commands.
- On a reported FloodWait, the affected bot observes the Telegram deadline plus a one-second margin. The shared intervals increase by 50% up to four times the base. After 50 confirmed edits without another wait the multiplier drops by 20% toward 1. Each affected worker also backs off its own edit interval. The limits are starting values. They cannot guarantee zero waits.
- Progress updates skip the main bot's active cooldown. Use `/status` to inspect a task. Logs identify the operation that received a FloodWait. SQLite stores wait deadlines and job counters across restarts. An expired startup wait triggers a permission check before the worker takes new IDs. A failed permission check keeps that worker out of the queue.
- PROGRESS_INTERVAL (seconds, minimum 5, default 60) controls live updates. Saving progress does not wait for the next Telegram update.
- MAX_CHUNKS (1–8, default 4) caps the prefix read in memory, in MiB. The bot requests fewer bytes than the known file size and skips probing files at or below 1 MiB or with unknown size. PROBE_TIMEOUT defaults to 20 seconds. Successful details are cached by file unique ID and chunk limit. No media files are stored on the VPS.
- The bot skips an identical caption when its full text is already bold. Matching plain text is updated to bold.

**Applying changes replaces existing captions and formatting.** The first original caption and basic entity offsets are backed up before sending an edit. Restoration is manual and some formatting may require extra work. Protect the volume. This bot does not update MongoDB, re-index a filter bot or automatically process new posts.

## Local tests

With Python 3.11 or 3.12, install requirements.txt and run `python -m unittest -v`. Tests use a temporary database and mocked Telegram requests. Run `python stress_fleet.py` for a separate 100,000-post simulation that stops at 45,231 edits, reopens the database and checks for duplicate or missing edits. Its local runtime does not estimate Telegram speed. Production also requires ffprobe, included in the Docker image.
