# Partition DeviceRegistered Events by Device ID

`DeviceRegistered` events are keyed by `deviceId` rather than `userId` when published to Kafka. Because a single **Device** can rotate its **Push Token** rapidly or change its associated **User** upon account switch, keying by `deviceId` guarantees that all state transitions for a given device land in the same partition and are processed in strict order by downstream consumers.

## Consequences

- Downstream consumers receive strictly ordered updates per **Device**, preventing stale token or ownership overwrites.
- Ordering across multiple devices belonging to the same **User** is not guaranteed, which is acceptable because each device's registration is independent.
