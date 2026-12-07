Apache Aries OSGi Type Safe Event Service implementation
-------------------------------------------------------------

This project contains an implementation of the OSGi Typed Safe Event Service specification.

The Type Safe Event Service is defined in Chapter 157 of the OSGi R8 specification. This specification is not yet final, but public drafts of this specification are available from the OSGi Alliance.

Given that the specification is non-final the OSGi API declared in this project is subject to change at any time up to its official release. Also the behaviour of this implementation may not always be up-to-date with the latest wording in the specification. The project maintainers will, however try to keep pace with the specification, and to ensure that the implementations remain compliant with any relevant OSGi specifications.

## Usage

When started this bundle registers a `TypedEvenBus` service which users can use to send events. Events can be received by registering a `TypedEventHandler` or `UntypedEventHandler` whiteboard service.

Events flowing through the system can be monitored with the `TypedEventMonitor` service, which is also registered at startup. This implementation offers limited history playback.

## Configuration

The configuration PID for the Aries implementation is `org.apache.aries.typedevent.bus`. The bus starts with default settings if no configuration exists.

| Property | Default | Description |
|----------|---------|-------------|
| `event.history.enable.at.start` | `true` | Whether the history is enabled when the bus starts |

This is the only property that the bus reads.

### Event history

If `event.history.enable.at.start` is absent, or its value is `true` (as a String or a Boolean), the bus starts with an unlimited history policy for the topic filter `*`. Any other value, such as `false`, starts the bus with no history for any topic. History can then be enabled for individual topics at runtime with `TypedEventMonitor.configureHistoryStorage`. The history is also used by handlers that set `event.history`.

Whether the history is on matters for performance. To record an event, or to send it to a connected `TypedEventMonitor` stream, the bus must flatten it into a `Map` of simple values, which is the expensive part of monitoring. The bus skips this step for an event when no stream is connected and the history policy for its topic keeps no events. With the history enabled for all topics every event is flattened, so deployments that do not need history, or need it only for a few topics, should set the property to `false` and configure the topics they need.

### Changing the configuration

Updating or deleting the configuration restarts the bus. The `TypedEventBus` and `TypedEventMonitor` services are unregistered and registered again, event handlers are re-added to the new instance, and the history held by the previous instance is discarded.

Configuration properties whose names start with `.` are added to the properties of the services that the bus registers.

