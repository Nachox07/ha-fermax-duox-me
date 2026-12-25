"""Push listener: supervision, setup retry, stop in any state, persistence."""

from __future__ import annotations

import asyncio
import time
from unittest.mock import AsyncMock, MagicMock

import pytest
from firebase_messaging import FcmPushClientConfig, FcmRegisterConfig
from firebase_messaging.fcmpushclient import FcmPushClientRunState
from pytest_homeassistant_custom_component.common import MockConfigEntry

from custom_components.fermax_duoxme import push as push_mod
from custom_components.fermax_duoxme.const import (
    CONF_FCM_PERSISTENT_IDS,
    DOMAIN,
)

CREDS = {"fcm": {"installation": {"fid": "fid1"}, "registration": {"token": "tok1"}}}


class FakeFcm:
    """Stand-in for the library client; tests control its lifecycle."""

    instances: list[FakeFcm] = []
    fail_register = 0

    def __init__(self, callback, *_a, **kw):
        self.callback = callback
        self.credentials = CREDS
        self.credentials_updated_callback = kw["credentials_updated_callback"]
        self.do_listen = False
        self.tasks: list[asyncio.Task] = []
        self.stopping_lock = None
        self.run_state = "created"
        self.started = False
        self.stop_calls = 0
        FakeFcm.instances.append(self)

    async def checkin_or_register(self):
        if FakeFcm.fail_register > 0:
            FakeFcm.fail_register -= 1
            raise RuntimeError("boom")
        return "tok1"

    async def start(self):
        self.do_listen = True
        self.stopping_lock = asyncio.Lock()
        self.run_state = "started"
        self.started = True
        self.tasks = [asyncio.create_task(asyncio.sleep(3600)) for _ in range(2)]

    async def stop(self):
        self.stop_calls += 1

    def is_started(self):
        return self.started and self.run_state == "started"

    def die(self):
        """Simulate the library's listener task ending on its own."""
        self.tasks[0].cancel()


@pytest.fixture
def fake_fcm(monkeypatch):
    FakeFcm.instances = []
    FakeFcm.fail_register = 0
    monkeypatch.setattr(push_mod, "_DuoxmeFcmPushClient", FakeFcm)
    monkeypatch.setattr(push_mod, "_BACKOFF_MIN", 0.01)
    monkeypatch.setattr(push_mod, "_BACKOFF_MAX", 0.04)
    monkeypatch.setattr(push_mod, "_TICK", 0.01)
    return FakeFcm


def _make(hass, on_push=None):
    entry = MockConfigEntry(domain=DOMAIN, data={})
    entry.add_to_hass(hass)
    api = MagicMock()
    api.async_register_app_token = AsyncMock()
    tokens = []
    listener = push_mod.FermaxPushListener(
        hass, entry, api, on_push or MagicMock(), tokens.append
    )
    return listener, entry, api, tokens


async def _until(predicate, timeout=2.0):
    loop = asyncio.get_running_loop()
    end = loop.time() + timeout
    while not predicate():
        assert loop.time() < end, "condition not reached"
        await asyncio.sleep(0.01)


async def test_dead_listener_is_restarted(hass, fake_fcm):
    listener, _entry, _api, _tokens = _make(hass)
    await listener.async_start()
    await _until(lambda: listener.connected)
    first = fake_fcm.instances[0]

    first.die()
    await _until(lambda: len(fake_fcm.instances) == 2 and listener.connected)

    assert listener.restarts >= 1
    assert first.do_listen is False
    await listener.async_stop()
    assert not listener.connected


async def test_failed_setup_is_retried_until_it_works(hass, fake_fcm):
    fake_fcm.fail_register = 3
    listener, _entry, api, tokens = _make(hass)
    await listener.async_start()
    assert not listener.connected

    await _until(lambda: listener.connected)

    assert tokens == ["tok1"]
    assert len(fake_fcm.instances) == 4
    api.async_register_app_token.assert_awaited_once()
    await listener.async_stop()


async def test_stop_works_in_any_lifecycle_state(hass, fake_fcm):
    # Never started: no stopping lock, no tasks.
    fresh = FakeFcm(MagicMock(), credentials_updated_callback=None)
    await push_mod._async_stop_client(fresh)
    assert fresh.do_listen is False

    # Connecting: tasks running but the client is not "started".
    connecting = FakeFcm(MagicMock(), credentials_updated_callback=None)
    await connecting.start()
    connecting.run_state = "starting_connection"
    assert not connecting.is_started()
    await push_mod._async_stop_client(connecting)
    assert connecting.stop_calls == 1
    assert all(t.done() for t in connecting.tasks)


async def test_async_stop_cancels_a_listener_that_is_still_connecting(hass, fake_fcm):
    listener, _entry, _api, _tokens = _make(hass)
    await listener.async_start()
    client = fake_fcm.instances[0]
    client.run_state = "resetting"  # is_started() is False

    await listener.async_stop()

    assert client.stop_calls == 1
    assert all(t.done() for t in client.tasks)


async def test_message_ids_are_persisted_only_after_the_callback_succeeds(hass, fake_fcm):
    on_push = MagicMock(side_effect=[RuntimeError("bad"), None])
    listener, entry, _api, _tokens = _make(hass, on_push)

    with pytest.raises(RuntimeError):
        listener._handle_message({"data": {"x": 1}}, "id-1", None)
    assert CONF_FCM_PERSISTENT_IDS not in entry.data

    listener._handle_message({"data": {"x": 1}}, "id-2", None)
    assert entry.data[CONF_FCM_PERSISTENT_IDS] == ["id-2"]
    assert listener.last_push is not None


async def test_rotated_token_is_reregistered_and_propagated(hass, fake_fcm):
    listener, entry, api, tokens = _make(hass)
    await listener.async_start()
    await _until(lambda: listener.connected)
    api.async_register_app_token.reset_mock()

    new = {"fcm": {"installation": {"fid": "fid1"}, "registration": {"token": "tok2"}}}
    listener._save_credentials(new)

    await _until(lambda: listener.app_token == "tok2")
    api.async_register_app_token.assert_awaited_once()
    assert tokens[-1] == "tok2"
    await listener.async_stop()


def test_decrypt_failure_does_not_raise():
    out = push_mod._DuoxmeFcmPushClient._decrypt_raw_data({}, "bad", "bad", b"")
    assert out == b"{}"


class _Stream(asyncio.StreamReader):
    """Counts reads on a dead stream and breaks an endless read loop."""

    dead_reads = 0

    async def readexactly(self, n):
        if self.exception() is not None:
            self.dead_reads += 1
            if self.dead_reads > 50:
                raise RuntimeError("endless loop reading a dead stream")
        return await super().readexactly(n)


class _Writer:
    def write(self, _data): ...
    def close(self): ...
    async def drain(self): ...
    async def wait_closed(self): ...


class _LocalClient(push_mod._DuoxmeFcmPushClient):
    """The real client on in-memory streams; reconnecting takes a moment."""

    def __init__(self):
        super().__init__(
            lambda *_a: None,
            FcmRegisterConfig(
                project_id="p", app_id="a", api_key="k", messaging_sender_id="1"
            ),
            config=FcmPushClientConfig(
                abort_on_sequential_error_count=None, reset_interval=0.01
            ),
        )
        self.streams: list[_Stream] = []

    async def _open_connection(self, **_kw):
        if self.streams:
            await asyncio.sleep(0.1)
        self.streams.append(_Stream())
        return self.streams[-1], _Writer()

    async def _login(self):
        self.last_login_time = self.last_message_time = time.time()
        self.run_state = FcmPushClientRunState.STARTED


@pytest.fixture
async def local_client(monkeypatch):
    monkeypatch.setattr(push_mod, "_READ_PAUSE", 0.02)
    client = _LocalClient()
    await client.start()
    while not client.streams or not client.is_started():
        await asyncio.sleep(0.01)
    yield client
    await push_mod._async_stop_client(client)


async def test_dead_stream_does_not_spin_while_another_task_reconnects(local_client):
    reconnect = asyncio.create_task(local_client._reset())
    # The library only pauses while RESETTING; the loop spun once it was connecting.
    while local_client.run_state != FcmPushClientRunState.STARTING_CONNECTION:
        await asyncio.sleep(0)
    dead = local_client.streams[0]
    dead.set_exception(TimeoutError("SSL shutdown timed out"))
    await asyncio.wait_for(reconnect, 5)
    await asyncio.sleep(0.05)
    assert dead.dead_reads <= 2
    assert len(local_client.streams) == 2
    assert local_client.do_listen and local_client.is_started()


async def test_lost_connection_is_rebuilt_by_the_listener_itself(local_client):
    dead = local_client.streams[0]
    dead.set_exception(ConnectionResetError())
    async with asyncio.timeout(5):
        while len(local_client.streams) < 2 or not local_client.is_started():
            await asyncio.sleep(0.01)
    assert dead.dead_reads <= 2
    assert local_client.do_listen


async def test_stop_finishes_while_the_connection_is_being_rebuilt(local_client):
    reconnect = asyncio.create_task(local_client._reset())
    local_client.tasks.append(reconnect)
    while local_client.run_state != FcmPushClientRunState.STARTING_CONNECTION:
        await asyncio.sleep(0)
    local_client.streams[0].set_exception(TimeoutError("SSL shutdown timed out"))
    await asyncio.sleep(0.03)
    assert local_client.reset_lock.locked()
    await asyncio.wait_for(push_mod._async_stop_client(local_client), 5)
    assert all(task.done() for task in local_client.tasks)
    assert not local_client.reset_lock.locked()
