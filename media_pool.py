"""Bounded Telegram document reads with one authenticated transport per bot and DC."""

import asyncio
import logging
import re

from pyrogram import raw
from pyrogram.errors import (
    AuthBytesInvalid,
    AuthKeyInvalid,
    AuthKeyUnregistered,
    FloodPremiumWait,
    FloodWait,
    RPCError,
)
from pyrogram.file_id import DOCUMENT_TYPES, FileId
from pyrogram.session import Session
from pyrogram.session.auth import Auth

LOG = logging.getLogger(__name__)
WAITS = (FloodWait, FloodPremiumWait)


class MediaReadError(Exception):
    """A file-specific error. Preserve the post for review instead of replacing its caption."""


def rpc_name(error):
    # Pyrofork 2.3.69 includes the method in the formatted error, not a public attribute.
    # Log only the method, never the full exception, file reference or authorization.
    match = re.search(r'caused by "([A-Za-z]+\.[A-Za-z0-9_]+)"', str(error))
    return match[1] if match else getattr(error, 'media_rpc', 'unknown')


async def invoke(target, query):
    try:
        # No hidden FloodWait sleeps inside PROBE_TIMEOUT. Editor owns retries and pacing.
        return await target.invoke(query, retries=0, sleep_threshold=0)
    except WAITS as exc:
        exc.media_rpc = query.QUALNAME.removeprefix('functions.')
        raise


class MediaPool:
    def __init__(self, client, label):
        self.client = client
        self.label = label
        self.sessions = {}
        self.lock = asyncio.Lock()
        self.opened = self.reused = 0

    async def _stop(self, dc, session):
        try:
            async with asyncio.timeout(4):
                await session.stop()
        except Exception as exc:  # noqa: BLE001 - a failed close must not hide a Telegram wait
            LOG.warning('%s DC%d media close failed (%s)', self.label, dc, type(exc).__name__)

    async def close(self):
        async with self.lock:
            sessions, self.sessions = self.sessions, {}
            await asyncio.gather(*(self._stop(dc, s) for dc, s in sessions.items()))

    async def _connect(self, dc):
        # Use the existing account connection on its home DC. Never share a session
        # or exported authorization with another client.
        if dc == await self.client.storage.dc_id():
            return self.client
        if dc in self.sessions:
            self.reused += 1
            return self.sessions[dc]

        test_mode = await self.client.storage.test_mode()
        key = await Auth(self.client, dc, test_mode).create()
        session = Session(self.client, dc, key, test_mode, is_media=True)
        ready = False
        try:
            await session.start()
            exported = await invoke(self.client, raw.functions.auth.ExportAuthorization(dc_id=dc))
            await invoke(
                session, raw.functions.auth.ImportAuthorization(id=exported.id, bytes=exported.bytes)
            )
            ready = True
        finally:
            if not ready:
                await self._stop(dc, session)
        self.sessions[dc] = session
        self.opened += 1
        LOG.info('%s DC%d media session ready (opened=%d)', self.label, dc, self.opened)
        return session

    async def read(self, file_id, index, size, *, file_size=None):
        """Caller holds the account lock across pacing and this single chunk."""
        try:
            file = FileId.decode(file_id)
            if file.file_type not in DOCUMENT_TYPES or file.dc_id <= 0 or file.media_id is None:
                raise ValueError
        except Exception:  # noqa: BLE001 - file ID decoding errors may contain private references
            raise MediaReadError('Invalid Telegram document reference') from None

        expected = size if file_size is None else min(size, file_size - index * size)
        if index < 0 or expected <= 0:
            raise MediaReadError('Offset outside Telegram document')
        dc = file.dc_id
        location = raw.types.InputDocumentFileLocation(
            id=file.media_id,
            access_hash=file.access_hash,
            file_reference=file.file_reference,
            thumb_size=file.thumbnail_size,
        )
        try:
            session = await self._connect(dc)
            result = await invoke(
                session,
                raw.functions.upload.GetFile(
                    location=location, offset=index * size, limit=size, cdn_supported=False
                ),
            )
        except WAITS as exc:
            exc.media_dc = dc
            raise
        except (
            AuthBytesInvalid,
            AuthKeyInvalid,
            AuthKeyUnregistered,
            OSError,
            asyncio.CancelledError,
        ) as exc:
            # Drop a broken transport. A new attempt must go through pacing again.
            if stale := self.sessions.pop(dc, None):
                await self._stop(dc, stale)
            if isinstance(exc, (AuthBytesInvalid, AuthKeyInvalid, AuthKeyUnregistered)):
                raise ConnectionError(type(exc).__name__) from None
            raise
        except RPCError as exc:
            LOG.warning('%s DC%d rpc=%s error=%s', self.label, dc, rpc_name(exc), type(exc).__name__)
            raise
        if isinstance(result, raw.types.upload.FileCdnRedirect):
            raise MediaReadError('Unexpected CDN redirect')
        if not isinstance(result, raw.types.upload.File) or len(result.bytes) != expected:
            raise MediaReadError('Incomplete Telegram chunk')
        return result.bytes
