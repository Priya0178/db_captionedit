"""Use the main bot's HTTPS Bot API only for the admin's rich status message."""

import asyncio
import json
import logging
import math
import time
from dataclasses import dataclass
from http.client import HTTPException, HTTPSConnection

from pyrogram.enums import ParseMode
from pyrogram.errors import FloodWait, MessageIdInvalid, MessageNotModified
from pyrogram.types import InlineKeyboardButton, InlineKeyboardMarkup

LOG = logging.getLogger('status_transport')


@dataclass(frozen=True)
class RichTarget:
    chat_id: int
    message_id: int


class RichUnavailable(Exception):
    """A request was rejected or could not be sent at all."""


def _post(token, method, payload):
    # Use a fixed HTTPS host. Never log request paths, tracebacks with a token,
    # Telegram's response body, or follow redirects with the bot credential.
    connection = HTTPSConnection('api.telegram.org', timeout=4)
    try:
        try:
            connection.connect()
        except OSError:
            if method == 'sendRichMessage':
                raise RichUnavailable from None
            raise
        connection.request(
            'POST',
            f'/bot{token}/{method}',
            json.dumps(payload).encode(),
            {'Content-Type': 'application/json'},
        )
        response = connection.getresponse()
        body = response.read()
        try:
            data = json.loads(body)
        except ValueError:
            data = {}
        if not isinstance(data, dict):
            raise OSError
        if response.status == 200 and data.get('ok'):
            return data['result']
        code = data.get('error_code', response.status)
        description = data.get('description', '').lower()
        if code == 429:
            raise FloodWait(int(data.get('parameters', {}).get('retry_after', 60)))
        if method == 'editMessageText' and code == 400 and 'message is not modified' in description:
            raise MessageNotModified
        if (
            method == 'editMessageText'
            and code == 400
            and any(
                reason in description
                for reason in (
                    'message to edit not found',
                    "message can't be edited",
                    'message_id_invalid',
                    'message edit time expired',
                )
            )
        ):
            raise MessageIdInvalid
        if code in (400, 401, 403, 404):
            raise RichUnavailable
        raise OSError
    except (OSError, HTTPException, ValueError, KeyError, TypeError):
        # A timeout after POST may mean Telegram applied the edit. Retry it in place.
        raise OSError('Telegram status request failed') from None
    finally:
        connection.close()


def _html_options(text):
    return {
        'parse_mode': ParseMode.HTML,
        'disable_web_page_preview': True,
        'reply_markup': InlineKeyboardMarkup([[InlineKeyboardButton(**b) for b in text.buttons]]),
    }


class StatusSender:
    def __init__(self, token=None):
        self.token = token
        self.retry_at = 0

    async def _rich(self, chat_id, text, message_id=None):
        remaining = math.ceil(self.retry_at - time.monotonic())
        if remaining > 0:
            raise FloodWait(remaining)
        payload = {
            'chat_id': chat_id,
            'rich_message': {'html': text.rich},
            'reply_markup': {'inline_keyboard': [text.buttons]},
        }
        method = 'sendRichMessage'
        if message_id is not None:
            method = 'editMessageText'
            payload['message_id'] = message_id
        try:
            return await asyncio.to_thread(_post, self.token, method, payload)
        except FloodWait as exc:
            self.retry_at = max(self.retry_at, time.monotonic() + exc.value)
            raise

    async def send(self, request, text, *, fallback=False):
        chat_id = getattr(getattr(request, 'chat', None), 'id', None)
        if self.token and chat_id and not fallback:
            try:
                sent = await self._rich(chat_id, text)
                return RichTarget(chat_id, sent['message_id'])
            except RichUnavailable:
                LOG.warning('Rich status unavailable. Using the Pyrogram table for this message.')
        return await request.reply_text(text, quote=False, **_html_options(text))

    async def edit(self, target, text):
        if isinstance(target, RichTarget):
            await self._rich(target.chat_id, text, target.message_id)
        else:
            await target.edit_text(text, **_html_options(text))
