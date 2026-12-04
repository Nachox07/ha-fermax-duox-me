"""Ring dedupe and the call-registry fallback."""

from __future__ import annotations

from datetime import timedelta
from unittest.mock import MagicMock

import pytest
from homeassistant.helpers.dispatcher import async_dispatcher_connect
from homeassistant.util import dt as dt_util
from pytest_homeassistant_custom_component.common import MockConfigEntry

from custom_components.fermax_duoxme.api import FermaxDevice
from custom_components.fermax_duoxme.coordinator import (
    FermaxData,
    FermaxDuoxmeCoordinator,
    signal_ring,
)
from custom_components.fermax_duoxme.const import DOMAIN


def _ms(dt):
    return int(dt.timestamp() * 1000)


@pytest.fixture
def setup(hass):
    entry = MockConfigEntry(domain=DOMAIN, data={})
    entry.add_to_hass(hass)
    coord = FermaxDuoxmeCoordinator(hass, entry, MagicMock(), 60)
    coord.app_token = "tok"
    rings = []
    async_dispatcher_connect(
        hass, signal_ring(entry.entry_id, "d1"), lambda p: rings.append(p)
    )
    return coord, rings, hass


def _push(room="r1"):
    return {
        "FermaxNotificationType": "Call",
        "DeviceId": "d1",
        "RoomId": room,
    }


async def test_repeated_push_for_same_room_fires_once(setup):
    coord, rings, hass = setup
    coord.async_handle_push(_push("r1"))
    coord.async_handle_push(_push("r1"))
    coord.async_handle_push(_push("r2"))
    await hass.async_block_till_done()
    assert sorted(r["RoomId"] for r in rings) == ["r1", "r2"]
    assert all(r["source"] == "push" for r in rings)


async def test_room_memory_is_bounded(setup):
    coord, _rings, _hass = setup
    for i in range(500):
        coord.async_handle_push(_push(f"r{i}"))
    assert len(coord._seen_rooms) <= 50


def _data(calls):
    return FermaxData(
        devices={"d1": MagicMock(spec=FermaxDevice)},
        calls={"d1": calls},
        calls_fetched=True,
    )


async def test_poll_never_rings_for_history_on_startup(setup):
    coord, rings, hass = setup
    old = dt_util.utcnow() - timedelta(seconds=30)
    coord._async_poll_rings(_data([{"callDate": _ms(old), "roomId": "old"}]))
    await hass.async_block_till_done()
    assert rings == []


async def test_poll_fires_for_a_new_call_that_push_missed(setup):
    coord, rings, hass = setup
    history = {"callDate": _ms(dt_util.utcnow() - timedelta(hours=1))}
    coord._async_poll_rings(_data([history]))  # baseline
    new = dt_util.utcnow() - timedelta(seconds=3)
    coord._async_poll_rings(_data([{"callDate": _ms(new), "roomId": "x"}]))
    coord._async_poll_rings(_data([{"callDate": _ms(new), "roomId": "x"}]))
    await hass.async_block_till_done()
    assert len(rings) == 1
    assert rings[0]["source"] == "poll"


async def test_poll_does_not_double_fire_a_pushed_call(setup):
    coord, rings, hass = setup
    history = {"callDate": _ms(dt_util.utcnow() - timedelta(hours=1))}
    coord._async_poll_rings(_data([history]))  # baseline
    coord.async_handle_push(_push("r9"))
    call_time = dt_util.utcnow() + timedelta(seconds=2)  # clock skew
    coord._async_poll_rings(_data([{"callDate": _ms(call_time), "roomId": "r9"}]))
    # and with no id at all, the grace window after a ring still suppresses it
    coord._async_poll_rings(_data([{"callDate": _ms(call_time)}]))
    await hass.async_block_till_done()
    assert [r["source"] for r in rings] == ["push"]


async def test_poll_ignores_stale_calls_after_baseline(setup):
    coord, rings, hass = setup
    coord._async_poll_rings(_data([]))
    stale = dt_util.utcnow() - timedelta(hours=1)
    # baseline was "now" for the empty registry, so an older call is history
    coord._async_poll_rings(_data([{"callDate": _ms(stale)}]))
    await hass.async_block_till_done()
    assert rings == []
