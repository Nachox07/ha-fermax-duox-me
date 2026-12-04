"""Binary sensor platform: device connectivity."""

from __future__ import annotations

from typing import Any

from homeassistant.components.binary_sensor import (
    BinarySensorDeviceClass,
    BinarySensorEntity,
)
from homeassistant.const import EntityCategory
from homeassistant.core import HomeAssistant
from homeassistant.helpers.entity_platform import AddConfigEntryEntitiesCallback

from .coordinator import FermaxConfigEntry, FermaxDuoxmeCoordinator
from .entity import FermaxEntity


async def async_setup_entry(
    hass: HomeAssistant,
    entry: FermaxConfigEntry,
    async_add_entities: AddConfigEntryEntitiesCallback,
) -> None:
    coordinator = entry.runtime_data
    entities = [
        FermaxConnectivity(coordinator, device.device_id)
        for device in coordinator.data.devices.values()
    ]
    if coordinator.push is not None and coordinator.data.devices:
        # One per entry; group it under the first device.
        first = next(iter(coordinator.data.devices.values()))
        entities.append(FermaxPushListenerSensor(coordinator, first.device_id))
    async_add_entities(entities)


class FermaxConnectivity(FermaxEntity, BinarySensorEntity):
    """Whether the device reports itself as connected to the cloud."""

    _attr_device_class = BinarySensorDeviceClass.CONNECTIVITY
    _attr_translation_key = "connectivity"

    def __init__(
        self, coordinator: FermaxDuoxmeCoordinator, device_id: str
    ) -> None:
        super().__init__(coordinator, device_id)
        self._attr_unique_id = f"{device_id}_connectivity"

    @property
    def available(self) -> bool:
        # Report the connectivity sensor itself as available as long as the
        # device exists in the last poll, even if it is "disconnected".
        return self.coordinator.last_update_success and self.device is not None

    @property
    def is_on(self) -> bool | None:
        device = self.device
        return device.available if device else None


class FermaxPushListenerSensor(FermaxEntity, BinarySensorEntity):
    """On only while the FCM listener (real-time rings) is connected."""

    _attr_device_class = BinarySensorDeviceClass.CONNECTIVITY
    _attr_entity_category = EntityCategory.DIAGNOSTIC
    _attr_translation_key = "push_listener"
    _attr_should_poll = False

    def __init__(
        self, coordinator: FermaxDuoxmeCoordinator, device_id: str
    ) -> None:
        super().__init__(coordinator, device_id)
        self._attr_unique_id = f"{coordinator.config_entry.entry_id}_push_listener"

    async def async_added_to_hass(self) -> None:
        await super().async_added_to_hass()
        self.async_on_remove(
            self.coordinator.push.async_add_state_listener(self.async_write_ha_state)
        )

    @property
    def available(self) -> bool:
        # Report push health even while the cloud poll is failing.
        return True

    @property
    def is_on(self) -> bool:
        return self.coordinator.push.connected

    @property
    def extra_state_attributes(self) -> dict[str, Any]:
        push = self.coordinator.push
        return {
            "last_push": push.last_push.isoformat() if push.last_push else None,
            "restarts": push.restarts,
        }
