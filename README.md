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
EDIT_DELAY=0.4
PROBE_WORKERS=2
MAX_CHUNKS=4
RETRY_MAX_CHUNKS=8
METADATA_DELAY=1
MEDIA_SESSION_REUSE=1
PROGRESS_INTERVAL=8
STATUS_RICH=1
```

## Status layout B

The task message and private `/status` replies show the progress bar, speed, ETA, file totals and a worker table. The scan uses IDs until the total file count is known. During editing, **FW** counts FloodWait events and **Gap** shows the current metadata delay per bot. Wait countdowns and the operation that triggered them appear below the table. Start, Processed and Last edit open the corresponding channel posts when available. During scanning, Scanned opens the most recently scanned ID.

Rich tables are enabled by default. The main bot uses Telegram’s HTTPS Bot API only for these private status messages. The other commands and all channel reads and edits stay on Pyrofork. A rejected rich format falls back to a fixed-width table with the same buttons. Set `STATUS_RICH=0` to use that format directly. No additional token is needed.

The shared delay, recovery and DC counters are live metrics. Saved multi-bot tasks show the last saved Gap for each worker when available. A dash means the older checkpoint has no recorded delay.

## Media connections and FloodWait diagnosis

Session reuse is on by default. Rebuild the container once. Keep the database and allow existing waits to expire. Each bot uses its existing connection at its home datacenter. It opens one additional in-memory session per other datacenter it needs, only after authorization succeeds. Connections stay available across jobs until shutdown or a connection failure. Each bot uses its own file references and credentials.

During an active job, `/status` shows remote sessions opened and reused since startup. Reuse counts individual chunk reads. Home-DC requests and metadata cache hits do not increase either number. To see which Telegram request reported a wait, run

```bash
docker compose logs --since 1h bot | grep -E 'Media session reuse|media session ready|FloodWait=.*rpc='
```

- `rpc=auth.ExportAuthorization` or `rpc=auth.ImportAuthorization` indicates a wait during authorization.
- `rpc=upload.GetFile` indicates a wait on a file request, even if zero chunks arrived. Connection reuse alone cannot remove file request limits.
- `chunks=0/4` means that no chunk arrived yet. With session reuse enabled, a wait on a later chunk resumes at that offset within the same probe. Stopping the bot discards partial bytes and keeps the unfinished ID queued.

On connection loss the bot allows one paced retry. Persistent transport errors leave work pending for recovery. An expired file reference gets one refresh for the same file and caption. Invalid references, short reads or unexpected CDN redirects are listed for review and preserve the original caption. For compatibility with the previous Pyrofork streaming path, set `MEDIA_SESSION_REUSE=0` and recreate the container. This switch does not clear wait deadlines.

## First installation

Copy `.env.example` to `.env`. Set `API_ID`, `API_HASH`, `BOT_TOKEN`, the full numeric `CHANNEL_ID` beginning with -100 and one or more space-separated numeric user IDs in `ADMINS`. The same API ID and hash are used for all sessions. Add each bot as an admin of that channel with **Edit Messages** enabled. Keep all tokens private. Start one container with `docker compose up -d --build` and send `/start` to the main bot.

## One main bot and up to four workers

The main bot takes admin commands and works alongside the other bots during both scanning and editing. The extra bots start automatically in the same process. They have separate Telegram sessions in `/data` and no command handlers. Use distinct bot IDs and a single running instance for this data volume. Duplicate bot IDs or malformed tokens fail configuration checks before the job starts.

- During scanning, each ready bot reads a different batch of up to 200 message IDs at the same time. Five bots can check up to 1,000 IDs per round. Missing IDs across these batches are grouped for up to two more reads. A worker read error sends its batch back to the main bot for a fresh read. SQLite records the results and advances the scan position only after a full round. An interrupted round can be read again safely on resume.
- During editing, each available bot takes a different batch, reads its own Telegram file references, prepares captions, edits and verifies them. Batches finish in parallel, so a lower ID may finish after a higher one. The last processed link is informational. Resume uses the exact pending IDs, including on retries.
- `/status` shows the combined progress and a row for Main and each worker. During the scan, it shows the number of IDs checked by each bot in completed rounds. An ID counts once even if it needed extra reads. Earlier versions saved only the overall scan count, so per-bot totals start from the upgrade for an existing scan. After scanning, each bot shows its checked and edited counts, speed and waits. Previews use the main bot alone.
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
| /retry 1 123 | Recheck just message 123 on Task #1’s open list. |
| /retry 1 | Recheck all open issues for Task #1. |
| /issues 5 2 | Show page 2 for task #5. |
| /stop | Pause safely. An in-flight request may finish. |
| /resume | Continue the latest job from its saved queue. If only failures remain, retry those files. |
| /status 5 | Look up task #5, including an older task. |
| /resume 5 | Resume task #5. Only one job can run at a time. |

For a large range, /apply 1 100000 means **message IDs**, inclusive. It may contain fewer than 100,000 files. The first progress bar counts IDs in completed scan rounds and shows videos found so far. Text, photos and missing messages do not inflate the video total. The second bar shows the exact number of candidate files, processed count, remaining queue, successful edits, unchanged captions, skipped files, failures and estimated time for the current phase. The estimate starts after progress is measured. One Telegram message is refreshed periodically.

## Separate issue lists and retries

Each /apply task has its own persistent issue list. At completion the bot shows the first 10 unresolved posts with their links, reasons and individual retry commands. Each page gives the command for the next page when available. A new task starts with an empty list, including when it covers the same range. Opening or retrying an older task leaves the other lists intact.

For example, after Task #2 finishes, use /issues 1 to see Task #1. Use /retry 1 123 for one listed Telegram message ID, or /retry 1 for the entire list. The task number is required. A retry uses the original task ID and reads only its selected open IDs. It checks the current media, probes metadata again, and verifies the caption. A resolved post leaves that task’s list. A file that still has no metadata stays on the list. An individual retry can inspect a generic document using the same chunk budget. It edits that document only when the probe confirms video metadata in a recognized video container. Unavailable posts and unsupported documents remain listed for review.

Use /stop to pause a retry and /resume 1 to continue that retry after a restart. Finish the original scan and edit run before retrying issues. Bulk retry skips a replacement when the original media ID is known. Check the link before retrying an individual post because that command targets its current video. Previous issue records are upgraded in the same SQLite database. Keep the existing Docker volume.

## Checking missed captions

The bot retries missing or empty IDs twice in smaller requests containing just those IDs. It verifies writes by reading the posts back from the channel in groups of up to 10, so progress can lag slightly. If the old caption remains, it retries the edit once and checks again. A different file or a new caption from another admin stops the automatic retry.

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

## Recover missing metadata

The first block is checked with ffprobe. If it has no usable video details, the bot checks the actual container signature, even on a document with a misleading extension. For MKV/WebM it reads the Info and Tracks elements and can follow the SeekHead index. For MP4/MOV it uses box sizes to find the movie header, even after a large video payload. It skips packet tables and gives the track descriptions to ffprobe. A short last block is accepted only when its byte count matches the file size. All reads use the existing pacing and cooldowns.

1. For a running job, send /stop and wait for a paused status before rebuilding. Keep the existing data volume and task number.
2. With the bot idle, run /preview MESSAGE_ID MESSAGE_ID for one actual issue. This performs a fresh probe with the retry limit without editing the post. Missing metadata shows a short reason. Previewing a range returns the first three eligible videos in the range.
3. For a paused retry, use /resume TASK_ID. This finishes the unprocessed selection. Previously checked but unresolved posts remain available in /issues TASK_ID after it finishes.
4. For a completed task, use /retry TASK_ID MESSAGE_ID for one listed post or /retry TASK_ID to process the remaining issue list. Successful edits are read back before the bot removes the issue. If details are still unavailable, an already matching bold filename stays unchanged. A retry that cannot extract details preserves existing non-filename captions. Unresolved posts stay visible.

To see actual container types, the requested block indexes and failure reasons, use

~~~bash
docker compose logs --since 1h bot | grep -E 'header recovered|Metadata unavailable|filename only'
~~~

## Speed and media handling

- PROBE_WORKERS (1–8, default 4) limits concurrent metadata preparation and ffprobe processes **per bot**. With session reuse enabled each bot serializes its network chunk reads. With five bots, a value of 4 allows up to 20 simultaneous probes. On a 4-vCPU, 8 GB VPS, start with 2 per bot and monitor CPU, memory and throughput. TgCrypto accelerates Pyrofork media transfers.
- EDIT_DELAY (seconds, default 0.4) is the minimum interval between successive caption edit starts on each bot. Each bot sends edits in order within its batch. Network latency, server resources and Telegram limits affect throughput. Increase the interval if you see frequent waits.
- PROGRESS_INTERVAL (seconds, minimum 5, default 8) controls live updates during a scan, edit or retry. With 60, look for a new UTC timestamp roughly once a minute in the same private message. Database checkpoints continue independently.
- If you started the task, your latest /status reply for the running task becomes the message that refreshes. Lookups by other admins and lookups for other tasks stay separate. A deleted or uneditable message is replaced automatically. Network errors get a bounded request timeout and retries with increasing delays. Repeated failures can trigger a replacement after two minutes.
- During a main bot FloodWait, automatic updates wait until the deadline. A final status blocked by a wait or a temporary error gets up to three additional attempts while the process is running and idle. Starting another task or shutting down cancels pending notifications. Use /status TASK_ID to read the saved state at any time.
- METADATA_DELAY (seconds, default 1) spaces metadata chunk requests across all bots in this process. The first request starts immediately. Cache hits skip the wait and concurrent probes of the same file share one result. EDIT_DELAY remains independent.
- The first probe uses 1 MiB. For MKV/WebM and MP4/MOV, the bot can stop once video height, duration and an audio stream are present. Otherwise the bot can read more blocks up to the configured cap. Track tags can still be missing. PROBE_TIMEOUT excludes pacing and cooldown waits.
- Each bot waits out its own Telegram FloodWait. Metadata requests add at least 2 seconds of safety margin, rising with repeated waits within an hour (2, 4, 8, 16, 32, 60 seconds). A long wait gets at least 10% extra rounded down, capped at 60 seconds. A first 10-second wait therefore means at least 12 seconds before retry. The bot retries its own request. Other bots continue independent work subject to their own waits and shared spacing. Duplicate probes wait for their shared result.
- A metadata wait doubles that bot's minimum chunk spacing. A second metadata wait within an hour, including across bots, also increases the shared gap. Standard caps are 30 seconds per bot and 16 seconds shared, always respecting the configured minimum. Each gap drops by 20% after 50 successful metadata probes, down to METADATA_DELAY. The shared counter covers all bots. Each bot also counts its own probes. Cache hits do not count. A metadata wait resets the shared counter and the affected bot's counter. During recovery, /status shows shared progress such as `recovery 12/50`. Partial counters start over on process restart. SQLite preserves deadlines, recent wait counts and spacing across restarts. Previous per-account deadlines remain in force after upgrading.
- /status shows per-bot and combined spacing. Logs include bot labels, chunks received per attempt, Telegram wait, safety buffer and spacing. Reducing MAX_CHUNKS reuses existing metadata cached with a larger limit. An explicit retry can still refresh metadata.
- MAX_CHUNKS (1–8, default 4) limits a normal probe. RETRY_MAX_CHUNKS (default 8, between MAX_CHUNKS and 8) sets the total limit for a retry or preview, including any index reads. Set both to the same value to retain a single cap. Each block is at most 1 MiB. The bot requests fewer bytes than the known file size and skips probing files at or below 1 MiB or with unknown size. PROBE_TIMEOUT defaults to 20 seconds. Successful details are cached by file unique ID and chunk limit. No media files are stored on the VPS.
- The bot skips an identical caption when its full text is already bold. Matching plain text is updated to bold.

**Applying changes replaces existing captions and formatting.** The first original caption and basic entity offsets are backed up before sending an edit. Restoration is manual and some formatting may require extra work. Protect the volume. This bot does not update MongoDB, re-index a filter bot or automatically process new posts.

## Local tests

The `plugins/` folder contains offline tests. They use temporary databases and mocked Telegram requests. The Docker image excludes this folder.

With Python 3.11 or 3.12, install the dependencies from `requirements.txt` and run these commands from the repository root.

- `python -m unittest -v` runs the full suite.
- `python -m unittest -v plugins.test_issues` runs just the issue tests.
- `python stress_fleet.py` simulates 100,000 posts, stops at 45,231 edits, reopens the database and checks for duplicate or missing edits.

The simulation's runtime does not estimate Telegram speed. Production also requires ffprobe, included in the Docker image.

### Recover an interrupted bulk task

1. Send `/stop` and check for Paused with `/status 14`. Keep the same Compose project and /data volume when rebuilding.
2. Allow any active Telegram wait to expire. Use `/bots` to check permissions. During a task, workers waiting for a startup permission check automatically recheck when due and can rejoin without a restart.
3. Send `/repair 14` for the paused original task and wait for its summary. It reads unconfirmed failures with saved targets in batches, without downloading media or editing posts. It clears confirmed matches as unchanged, keeps filename-only warnings, and queues safe corrections alongside pending work. Different captions from another admin stay flagged. Use `/recheck 14` instead to reconcile confirmed matches without scheduling repairs.
4. Use `/resume 14` to process the pending queue. Check `/issues 14` for remaining reasons. Previously successful posts have no saved queue target. For a known missed ID, review `/preview 4327 4327` before using `/apply 4327 4327` after the task finishes. Substitute the actual ID.

During normal editing the bot reads sent captions back twice in batches before deciding whether to resend. It checks the media identity, exact text and bold coverage, including multiple bold spans separated by whitespace. A remaining mismatch after the bounded retry stays visible in issues. Bold-only edits can look identical in plain text. The status shows the operation that triggered a recorded wait and suppresses stalled ETA estimates. Telegram may still impose waits.
