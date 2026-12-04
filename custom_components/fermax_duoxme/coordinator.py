"""Data update coordinator for Fermax DuoxMe."""

from __future__ import annotations

import asyncio
import logging
from collections import OrderedDict
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from typing import Any

from homeassistant.config_entries import ConfigEntry
from homeassistant.core import HomeAssistant, callback
from homeassistant.exceptions import ConfigEntryAuthFailed, HomeAssistantError
from homeassistant.helpers.dispatcher import async_dispatcher_send
from homeassistant.helpers.event import async_call_later
from homeassistant.helpers.update_coordinator import DataUpdateCoordinator, UpdateFailed
from homeassistant.util import dt as dt_util

from .api import (
    AccessDoor,
    FermaxApiError,
    FermaxAuthError,
    FermaxDevice,
    FermaxDuoxmeClient,
    FermaxError,
)
from .const import (
    DOMAIN,
    PHOTO_FETCH_DELAYS,
    PUSH_DEVICE_ID,
    PUSH_ROOM_ID,
    PUSH_TYPE,
    PUSH_TYPE_CALL,
)

_LOGGER = logging.getLogger(__name__)

# Rings are remembered by RoomId so a repeated push (or the poll seeing the same
# call) fires only once. Bounded in size and in age.
_MAX_SEEN_ROOMS = 50
_SEEN_ROOM_TTL = timedelta(minutes=10)
# The poll fallback ignores calls older than this (never ring for old history)
# and calls within this window after a ring we already fired for the device
# (clock skew between Fermax and HA).
_POLL_RING_MAX_AGE = timedelta(minutes=5)
_POLL_RING_GRACE = timedelta(seconds=60)

RING_SOURCE_PUSH = "push"
RING_SOURCE_POLL = "poll"


@dataclass
class FermaxData:
    """Everything a single refresh produces, keyed by device_id."""

    devices: dict[str, FermaxDevice] = field(default_factory=dict)
    info: dict[str, dict[str, Any]] = field(default_factory=dict)
    calls: dict[str, list[dict[str, Any]]] = field(default_factory=dict)
    # True when the call registry was read successfully in this refresh.
    calls_fetched: bool = False


@dataclass
class FermaxPhoto:
    """The photocaller snapshot of one call."""

    photo_id: str
    image: bytes
    taken_at: datetime | None


def parse_call_time(call: dict[str, Any]) -> datetime | None:
    """callDate as a datetime; accepts epoch millis/seconds or ISO strings."""
    raw = call.get("callDate") or call.get("callInstant") or call.get("date")
    if raw is None:
        return None
    if isinstance(raw, str) and raw.isdigit():
        raw = int(raw)
    try:
        if isinstance(raw, (int, float)):
            ts = raw / 1000 if raw > 1e12 else raw
            return datetime.fromtimestamp(ts, tz=dt_util.UTC)
        return dt_util.parse_datetime(str(raw))
    except (ValueError, OSError, OverflowError):
        return None


def _call_id(call: dict[str, Any]) -> str | None:
    """Best-effort call/room id of a registry entry (field name is unverified)."""
    for key in ("roomId", "RoomId", "callId", "id"):
        if call.get(key):
            return str(call[key])
    return None


def signal_ring(entry_id: str, device_id: str) -> str:
    """Dispatcher signal fired when a device's doorbell rings."""
    return f"{DOMAIN}_{entry_id}_{device_id}_ring"


FermaxConfigEntry = ConfigEntry["FermaxDuoxmeCoordinator"]


class FermaxDuoxmeCoordinator(DataUpdateCoordinator[FermaxData]):
    """Polls the DuoxMe cloud."""

    def __init__(
        self,
        hass: HomeAssistant,
        entry: FermaxConfigEntry,
        client: FermaxDuoxmeClient,
        update_interval: int,
    ) -> None:
        super().__init__(
            hass,
            _LOGGER,
            config_entry=entry,
            name=DOMAIN,
            update_interval=timedelta(seconds=update_interval),
        )
        self.client = client
        # FCM token from the push listener; the call registry is keyed by it.
        self.app_token: str | None = None
        # The push listener (None when push is disabled); set by async_setup_entry.
        self.push: Any = None
        self.photos: dict[str, FermaxPhoto] = {}
        self._seen_rooms: OrderedDict[str, datetime] = OrderedDict()
        self._last_ring: dict[str, datetime] = {}
        # Per device: newest call time seen at the first poll (the baseline that
        # keeps old calls from firing as rings on startup).
        self._poll_baseline: dict[str, datetime] = {}

    async def _async_update_data(self) -> FermaxData:
        data = FermaxData()
        try:
            devices = await self.client.async_get_devices()
            data.devices = {device.device_id: device for device in devices}
            await asyncio.gather(
                *(self._async_fetch_info(device, data) for device in devices),
                self._async_fetch_calls(data),
            )
        except FermaxAuthError as err:
            raise ConfigEntryAuthFailed(str(err)) from err
        except FermaxApiError as err:
            raise UpdateFailed(str(err)) from err
        self._async_poll_rings(data)
        return data

    async def _async_fetch_info(self, device: FermaxDevice, data: FermaxData) -> None:
        """Extended info is best-effort; never fail the poll."""
        try:
            info = await self.client.async_get_device_info(device.device_id)
        except FermaxApiError as err:
            _LOGGER.debug("device info failed for %s: %s", device.device_id, err)
        else:
            data.info[device.device_id] = info
            # The pairing payload has no connection state; the Monitor does.
            if "connectionState" in info:
                device.connection_state = info["connectionState"]

    async def _async_fetch_calls(self, data: FermaxData) -> None:
        """Call registry and latest photo per device (needs the push token)."""
        if self.app_token is None:
            return
        try:
            calls = await self.client.async_get_call_registry(self.app_token)
        except FermaxApiError as err:
            _LOGGER.debug("call registry unavailable: %s", err)
            return
        data.calls_fetched = True
        for call in calls:
            data.calls.setdefault(str(call.get("deviceId")), []).append(call)
        for device_id, device_calls in data.calls.items():
            device_calls.sort(
                key=lambda c: parse_call_time(c) or dt_util.utc_from_timestamp(0),
                reverse=True,
            )
            await self._async_fetch_photo(device_id, device_calls)

    async def _async_fetch_photo(
        self, device_id: str, calls: list[dict[str, Any]]
    ) -> None:
        latest = next((c for c in calls if c.get("photoId")), None)
        if latest is None:
            return
        photo_id = str(latest["photoId"])
        cached = self.photos.get(device_id)
        if cached is not None and cached.photo_id == photo_id:
            return
        try:
            image = await self.client.async_get_call_photo(photo_id)
        except FermaxApiError as err:
            _LOGGER.debug("photo %s unavailable: %s", photo_id, err)
            return
        if image:
            self.photos[device_id] = FermaxPhoto(
                photo_id, image, parse_call_time(latest)
            )

    @callback
    def async_set_app_token(self, token: str) -> None:
        """The push listener (re)registered; the registry is keyed by this token."""
        changed = token != self.app_token
        self.app_token = token
        if changed and self.data is not None:
            # Push came up late or the token rotated: pick up calls right away.
            self.hass.async_create_task(self.async_request_refresh())

    def _is_duplicate_room(self, room_id: str, now: datetime) -> bool:
        """Remember ``room_id``; True if it already rang within the TTL."""
        for key in [k for k, t in self._seen_rooms.items() if now - t > _SEEN_ROOM_TTL]:
            del self._seen_rooms[key]
        if room_id in self._seen_rooms:
            return True
        self._seen_rooms[room_id] = now
        while len(self._seen_rooms) > _MAX_SEEN_ROOMS:
            self._seen_rooms.popitem(last=False)
        return False

    @callback
    def _fire_ring(
        self, device_id: str, payload: dict[str, Any], source: str, now: datetime
    ) -> None:
        self._last_ring[device_id] = now
        async_dispatcher_send(
            self.hass,
            signal_ring(self.config_entry.entry_id, device_id),
            {**payload, "source": source},
        )
        # The photo lands in the call registry a little after the ring.
        for delay in PHOTO_FETCH_DELAYS:
            self.config_entry.async_on_unload(
                async_call_later(self.hass, delay, self._async_refresh_later)
            )

    @callback
    def async_handle_push(self, payload: dict[str, Any]) -> None:
        """React to a push from the DuoxMe backend."""
        if payload.get(PUSH_TYPE) != PUSH_TYPE_CALL:
            return
        device_id = str(payload.get(PUSH_DEVICE_ID) or "")
        now = dt_util.utcnow()
        room_id = payload.get(PUSH_ROOM_ID)
        if room_id and self._is_duplicate_room(str(room_id), now):
            _LOGGER.debug("Ignoring repeated ring push for room %s", room_id)
            return
        self._fire_ring(device_id, payload, RING_SOURCE_PUSH, now)

    @callback
    def _async_poll_rings(self, data: FermaxData) -> None:
        """Fire a ring for a registry call that no push announced.

        Fallback for a lost push. The first poll only sets a baseline, so calls
        already in the registry never fire; later, a call counts only if it is
        newer than the baseline, recent, not already seen by room/call id, and
        not within the grace window of a ring already fired for the device.
        """
        if self.app_token is None or not data.calls_fetched:
            return
        now = dt_util.utcnow()
        for device_id in {*data.devices, *data.calls}:
            calls = data.calls.get(device_id, [])
            newest = max(
                (t for t in map(parse_call_time, calls) if t is not None), default=None
            )
            baseline = self._poll_baseline.get(device_id)
            if baseline is None:
                # First sight of this device: remember history, fire nothing.
                self._poll_baseline[device_id] = newest or now
                continue
            for call in sorted(
                calls, key=lambda c: parse_call_time(c) or dt_util.utc_from_timestamp(0)
            ):
                call_time = parse_call_time(call)
                if call_time is None or call_time <= baseline:
                    continue
                baseline = max(baseline, call_time)
                if now - call_time > _POLL_RING_MAX_AGE:
                    continue
                last = self._last_ring.get(device_id)
                if last is not None and call_time <= last + _POLL_RING_GRACE:
                    continue
                room_id = _call_id(call)
                if room_id and self._is_duplicate_room(room_id, now):
                    continue
                _LOGGER.debug("Firing ring from the call registry for %s", device_id)
                self._fire_ring(
                    device_id, {PUSH_ROOM_ID: room_id}, RING_SOURCE_POLL, now
                )
            self._poll_baseline[device_id] = baseline

    async def _async_refresh_later(self, _now: datetime) -> None:
        await self.async_request_refresh()

    async def async_open_door(self, device_id: str, door: AccessDoor) -> None:
        """Open a door, surfacing failures to the UI."""
        try:
            await self.client.async_open_door(device_id, door.access_id)
        except FermaxError as err:
            raise HomeAssistantError(
                f"Failed to open {door.display_name}: {err}"
            ) from err
