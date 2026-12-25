"""Real-time doorbell notifications via Firebase Cloud Messaging.

Home Assistant registers itself with the DuoxMe backend as one more "phone": it
obtains an FCM token from the app's Firebase project, subscribes that token
(POST /notification/api/v2/apptoken) and keeps a push connection open. The same
token is what the call registry -- and so the photocaller photos -- is keyed by.
"""

from __future__ import annotations

import asyncio
import logging
import time
from collections.abc import Callable
from datetime import datetime
from typing import Any

from firebase_messaging import FcmPushClient, FcmPushClientConfig, FcmRegisterConfig

from homeassistant.config_entries import ConfigEntry
from homeassistant.core import HomeAssistant, callback
from homeassistant.helpers.aiohttp_client import async_get_clientsession
from homeassistant.util import dt as dt_util

from .api import FermaxDuoxmeClient
from .const import (
    CONF_FCM_CREDENTIALS,
    CONF_FCM_PERSISTENT_IDS,
    DOMAIN,
    FCM_API_KEY,
    FCM_APP_ID,
    FCM_PROJECT_ID,
    FCM_SENDER_ID,
    PUSH_DEVICE_ID,
    PUSH_TYPE,
)

_LOGGER = logging.getLogger(__name__)

# How many delivered message ids to remember, so a restart doesn't replay them.
_MAX_PERSISTENT_IDS = 50

# Supervision: restart a dead listener / retry a failed setup with this backoff.
_BACKOFF_MIN = 10.0
_BACKOFF_MAX = 300.0
# The backoff resets once a connection has stayed up this long.
_HEALTHY_RESET = 60.0
# How often the supervisor looks at the client's state.
_TICK = 2.0
# The library retries a failed connection with a quadratic sleep (3 s * n^2), so a
# huge count only means hour-long sleeps. Give up after ~10 minutes and let our
# supervisor start a fresh client instead.
_CONNECTION_RETRY_COUNT = 8
# How long the read loop rests while the connection is being rebuilt or has just died.
_READ_PAUSE = 1.0


def _b64_clean(value: str, key: str) -> str:
    """Take the dh=/salt= part, drop extra ;params and re-pad."""
    if f"{key}=" in value:
        value = value.split(f"{key}=", 1)[1]
    value = value.split(";")[0].split(",")[0].strip().rstrip("=")
    return value + "=" * (-len(value) % 4)


class _DuoxmeFcmPushClient(FcmPushClient):
    """FcmPushClient tolerant of the DuoxMe backend's crypto headers.

    DuoxMe pushes carry crypto-key/encryption headers that firebase-messaging
    0.4.x cannot base64-decode ("Incorrect padding"). Clean the values, and never
    let one bad message stop the listener. This relies on the private
    ``_decrypt_raw_data`` hook, hence the version pin in manifest.json. It is a
    subclass so other integrations using the library are not affected.
    """

    @staticmethod
    def _decrypt_raw_data(  # type: ignore[override]
        credentials: dict[str, dict[str, str]],
        crypto_key_str: str,
        salt_str: str,
        raw_data: bytes,
    ) -> bytes:
        try:
            return FcmPushClient._decrypt_raw_data(
                credentials,
                _b64_clean(crypto_key_str, "dh"),
                _b64_clean(salt_str, "salt"),
                raw_data,
            )
        except Exception as err:  # noqa: BLE001
            _LOGGER.warning(
                "Could not decrypt a DuoxMe push (key %s chars, salt %s chars): %s",
                len(crypto_key_str),
                len(salt_str),
                type(err).__name__,
            )
            return b"{}"

    async def _receive_msg(self) -> Any:
        """Read the next message without ever starving the event loop.

        asyncio re-raises a dead stream's error at once on every read. In
        firebase-messaging 0.4.5, while the monitor task is reconnecting, ``_listen``
        keeps reading the old stream and its own ``_reset()`` returns straight away, so
        the loop never yields and all of Home Assistant freezes until it is killed.
        Fixed upstream in firebase-messaging PR 36, not released.
        """
        if self.reset_lock is not None and self.reset_lock.locked():
            await asyncio.sleep(_READ_PAUSE)
            return None
        reader = self.reader
        try:
            return await super()._receive_msg()
        except (OSError, EOFError):
            await asyncio.sleep(_READ_PAUSE)
            if self.reader is not reader:
                return None  # already reconnected by the monitor task
            raise


def push_supported() -> bool:
    """Push needs the app's Firebase API key (see const.FCM_API_KEY)."""
    return bool(FCM_API_KEY)


def installation_id(credentials: dict[str, Any] | None) -> str | None:
    """The Firebase installation id the backend knows this client by."""
    try:
        return credentials["fcm"]["installation"]["fid"]  # type: ignore[index]
    except (KeyError, TypeError):
        return None


def registration_token(credentials: dict[str, Any] | None) -> str | None:
    try:
        return credentials["fcm"]["registration"]["token"]  # type: ignore[index]
    except (KeyError, TypeError):
        return None


class FermaxPushListener:
    """Owns the FCM connection and the backend token registration.

    A supervisor task keeps it alive: if setup fails, or the library's listener
    stops for any reason, a fresh client is started with a growing backoff until
    the entry unloads.
    """

    def __init__(
        self,
        hass: HomeAssistant,
        entry: ConfigEntry,
        client: FermaxDuoxmeClient,
        on_push: Callable[[dict[str, Any]], None],
        on_token: Callable[[str], None] | None = None,
    ) -> None:
        self._hass = hass
        self._entry = entry
        self._client = client
        self._on_push = on_push
        self._on_token = on_token
        self._persistent_ids: list[str] = list(
            entry.data.get(CONF_FCM_PERSISTENT_IDS, [])
        )
        self._push: FcmPushClient | None = None
        self._task: asyncio.Task | None = None
        self._stopping = False
        self._starting = False
        self._wake = asyncio.Event()
        self._connected = False
        self._state_listeners: list[Callable[[], None]] = []
        # Re-registration of a rotated FCM token: (fid, token) waiting to be sent.
        self._pending_registration: tuple[str, str] | None = None
        self._rereg_delay = _BACKOFF_MIN
        self._rereg_not_before = 0.0
        self.app_token: str | None = None
        self.last_push: datetime | None = None
        self.restarts = 0

    # ----------------------------------------------------------------- state

    @property
    def connected(self) -> bool:
        """True only while the FCM socket is logged in and listening."""
        return self._connected

    @callback
    def async_add_state_listener(self, listener: Callable[[], None]) -> Callable[[], None]:
        """Call ``listener`` whenever connected/last_push/restarts change."""
        self._state_listeners.append(listener)

        @callback
        def _remove() -> None:
            if listener in self._state_listeners:
                self._state_listeners.remove(listener)

        return _remove

    @callback
    def _notify(self) -> None:
        for listener in list(self._state_listeners):
            listener()

    @callback
    def _set_connected(self, connected: bool) -> None:
        if connected != self._connected:
            self._connected = connected
            self._notify()

    @callback
    def _set_token(self, token: str) -> None:
        changed = token != self.app_token
        self.app_token = token
        if changed and self._on_token is not None:
            self._on_token(token)

    # ------------------------------------------------------------- lifecycle

    async def async_start(self) -> None:
        """Try to start listening once, then supervise in the background.

        Never raises: a failed first attempt is retried by the supervisor.
        """
        self._stopping = False
        await self._async_try_start()
        self._task = self._entry.async_create_background_task(
            self._hass, self._supervise(), f"{DOMAIN} push supervisor"
        )

    async def _async_try_start(self) -> bool:
        """One attempt: register with FCM and the backend, then listen."""
        self._starting = True
        push: FcmPushClient | None = None
        try:
            push = _DuoxmeFcmPushClient(
                self._handle_message,
                FcmRegisterConfig(
                    project_id=FCM_PROJECT_ID,
                    app_id=FCM_APP_ID,
                    api_key=FCM_API_KEY,
                    messaging_sender_id=FCM_SENDER_ID,
                ),
                credentials=self._entry.data.get(CONF_FCM_CREDENTIALS),
                credentials_updated_callback=self._save_credentials,
                received_persistent_ids=list(self._persistent_ids),
                http_client_session=async_get_clientsession(self._hass),
                # Don't abort after sequential errors; the supervisor restarts
                # the client if the library does give up (connection retries).
                config=FcmPushClientConfig(
                    abort_on_sequential_error_count=None,
                    connection_retry_count=_CONNECTION_RETRY_COUNT,
                ),
            )
            token = await push.checkin_or_register()
            fid = installation_id(push.credentials)
            if fid is None:
                raise RuntimeError("FCM registration returned no installation id")
            # Re-register on every start: it is idempotent (force=True) and keeps
            # the backend's copy current if FCM rotated the token.
            await self._client.async_register_app_token(
                fid, token, locale=self._hass.config.language
            )
            self._pending_registration = None
            self._set_token(token)
            await push.start()
        except asyncio.CancelledError:
            if push is not None:
                await _async_stop_client(push)
            raise
        except Exception as err:  # noqa: BLE001 - FCM/library errors vary
            _LOGGER.warning(
                "Doorbell push listener could not start (%s: %s); will retry",
                type(err).__name__,
                err,
            )
            if push is not None:
                await _async_stop_client(push)
            return False
        finally:
            self._starting = False
        self._push = push
        _LOGGER.debug("Listening for DuoxMe push notifications")
        return True

    def _alive(self) -> bool:
        """The library client is running and none of its tasks has died."""
        push = self._push
        if push is None or not push.do_listen or not push.tasks:
            return False
        return not any(task.done() for task in push.tasks)

    async def _wait(self, timeout: float) -> None:
        try:
            await asyncio.wait_for(self._wake.wait(), timeout)
        except TimeoutError:
            pass
        self._wake.clear()

    async def _supervise(self) -> None:
        """Keep a healthy client running until stopped."""
        delay = _BACKOFF_MIN
        healthy_since: float | None = None
        while not self._stopping:
            if self._alive():
                await self._wait(_TICK)
                if self._stopping:
                    return
                push = self._push
                connected = bool(push and push.is_started() and self._alive())
                self._set_connected(connected)
                now = time.monotonic()
                if connected:
                    healthy_since = healthy_since or now
                    if now - healthy_since >= _HEALTHY_RESET:
                        delay = _BACKOFF_MIN
                else:
                    healthy_since = None
                await self._async_reregister_if_needed()
                continue

            # Not running: never started, setup failed, or the library gave up.
            self._set_connected(False)
            healthy_since = None
            if self._push is not None:
                _LOGGER.warning(
                    "Doorbell push listener stopped unexpectedly (state %s); "
                    "restarting in %.0f s",
                    self._push.run_state,
                    delay,
                )
                await _async_stop_client(self._push)
                self._push = None
            else:
                _LOGGER.debug("Retrying push setup in %.0f s", delay)
            await self._wait(delay)
            if self._stopping:
                return
            delay = min(delay * 2, _BACKOFF_MAX)
            self.restarts += 1
            self._notify()
            try:
                await self._async_try_start()
            except asyncio.CancelledError:
                raise
            except Exception:  # noqa: BLE001 - supervisor must never die
                _LOGGER.exception("Unexpected error restarting the push listener")

    async def async_stop(self) -> None:
        """Stop supervising and stop the client whatever state it is in."""
        self._stopping = True
        self._wake.set()
        task, self._task = self._task, None
        if task is not None and not task.done():
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)
        push, self._push = self._push, None
        if push is not None:
            await _async_stop_client(push)
        self._set_connected(False)

    # ---------------------------------------------------------- registration

    @callback
    def _save_credentials(self, credentials: dict[str, Any]) -> None:
        self._hass.config_entries.async_update_entry(
            self._entry,
            data={**self._entry.data, CONF_FCM_CREDENTIALS: credentials},
        )
        if self._starting:
            # A start in progress registers the token itself.
            return
        fid = installation_id(credentials)
        token = registration_token(credentials)
        if fid and token and token != self.app_token:
            _LOGGER.info("FCM token changed; re-registering with Fermax")
            self._pending_registration = (fid, token)
            self._rereg_not_before = 0.0
            self._wake.set()

    async def _async_reregister_if_needed(self) -> None:
        pending = self._pending_registration
        if pending is None or time.monotonic() < self._rereg_not_before:
            return
        fid, token = pending
        try:
            await self._client.async_register_app_token(
                fid, token, locale=self._hass.config.language
            )
        except asyncio.CancelledError:
            raise
        except Exception as err:  # noqa: BLE001
            _LOGGER.warning(
                "Could not re-register the push token (%s); retrying in %.0f s",
                type(err).__name__,
                self._rereg_delay,
            )
            self._rereg_not_before = time.monotonic() + self._rereg_delay
            self._rereg_delay = min(self._rereg_delay * 2, _BACKOFF_MAX)
            return
        if self._pending_registration == pending:
            self._pending_registration = None
        self._rereg_delay = _BACKOFF_MIN
        self._set_token(token)

    # --------------------------------------------------------------- message

    @callback
    def _handle_message(
        self, message: dict[str, Any], persistent_id: str, _context: Any
    ) -> None:
        # Runs inside the push client's task on the event loop.
        data = message.get("data")
        payload = data if isinstance(data, dict) else message
        _LOGGER.debug(
            "Push received: type=%s device=%s",
            payload.get(PUSH_TYPE),
            payload.get(PUSH_DEVICE_ID),
        )
        self.last_push = dt_util.utcnow()
        self._notify()
        # If this raises the id is not persisted, so it is not marked delivered.
        self._on_push(payload)
        if persistent_id and persistent_id not in self._persistent_ids:
            self._persistent_ids.append(persistent_id)
            del self._persistent_ids[:-_MAX_PERSISTENT_IDS]
            self._hass.config_entries.async_update_entry(
                self._entry,
                data={
                    **self._entry.data,
                    CONF_FCM_PERSISTENT_IDS: list(self._persistent_ids),
                },
            )


async def _async_stop_client(push: FcmPushClient) -> None:
    """Stop a library client in any lifecycle state.

    ``FcmPushClient.stop()`` only works once ``start()`` created its lock, and
    callers that check ``is_started()`` skip it while connecting or resetting.
    So: ask it to stop, then cancel and reap every task ourselves.
    """
    push.do_listen = False
    if push.stopping_lock is not None:
        try:
            await push.stop()
        except Exception:  # noqa: BLE001
            _LOGGER.debug("FCM client stop() failed", exc_info=True)
    tasks = [task for task in push.tasks if not task.done()]
    for task in tasks:
        task.cancel()
    if tasks:
        await asyncio.gather(*tasks, return_exceptions=True)
