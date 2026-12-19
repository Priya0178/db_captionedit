# db_captionbot

A Telegram bot for editing video captions in one channel using file metadata. It reads only a bounded prefix of a Telegram file. Some formats store metadata elsewhere and will fall back to the filename. It never intentionally downloads the entire media file. Filenames, resolution, duration, audio track count and available language tags are used. Unknown tags do not imply a language. Failed probes also fall back to filename.

## Setup

1. Copy `.env.example` to `.env` and fill in your Telegram API credentials, bot token, numeric channel ID (usually beginning with `-100`), and space-separated numeric admin IDs. Keep `.env` private.
2. Add the bot as an administrator to the channel, with permission to edit messages. It must be able to access the messages. Start a private chat with the bot.
3. Run `docker compose up -d --build`.
4. Send `/preview 1 10` in the bot private chat. This shows up to three proposed captions without editing.
5. After reviewing, send `/apply 1 10` to update that range. `/stop` stops after the current file. Message IDs are inclusive. Run a small range first. Use a later range to continue. Invalid or deleted messages are skipped.

Before each edit, the original caption and basic entity details are saved once in `/data/captions.sqlite3`. Persist the Docker volume. Restore is manual and requires care for formatting, mentions and custom emoji. This bot does not update MongoDB or re-index the filter bot. Edits replace the channel caption with filename plus any available metadata, including filename-only when extraction fails. They are destructive to the original caption and its formatting. The backup file must be protected and retained.

Only `video` and video-like `document` messages are handled. Live operation, admin rights, rate limits, Telegram file-reference behaviour and all video formats require testing on your own test channel. No guarantee is made for metadata located outside the first 4 MiB. If an error occurs on an individual file it is logged and the scan continues. A batch read error is reported in the failure count and the next batch is attempted. This bot does not automatically process new posts or save checkpoint state across restarts.
