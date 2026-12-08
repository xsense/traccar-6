# Kafka ingest tag (`position.attributes.ingest`)

Every position that Traccar forwards to Kafka (`forward.type=kafka`) carries an extra object that says
**which receiver, pod and port accepted it**. Data Pulse (SWIT-1100 / SWIT-1108) uses it to tell a pod- or
port-level problem from a device or SIM problem. Before this tag, the 5–7 Dec 2026 meitrack/ruptela
degradation could not be traced to a pod or a port.

## Payload

```json
{
  "position": {
    "protocol": "meitrack",
    "serverTime": "2026-12-08T07:00:00.123+00:00",
    "attributes": {
      "...": "existing attributes, unchanged",
      "ingest": {
        "receiver": "traccar-v6",
        "pod": "traccar-v6-75c6f5d84b-abcde",
        "port": 5020,
        "transport": "tcp",
        "protocol": "meitrack",
        "receivedAt": "2026-12-08T07:00:00.120+00:00"
      }
    }
  },
  "device": { "...": "unchanged" }
}
```

| Field | Source | Notes |
|---|---|---|
| `receiver` | config `forward.ingest.receiver` (default `traccar-v6`) | Name of the receiving system. Other receivers should use their own name. |
| `pod` | env `POD_NAME` (Kubernetes downward API, set in traccar-6-helm), else env `HOSTNAME`, else the host name | In Kubernetes `HOSTNAME` is the pod name too, so this works before the helm change is applied. |
| `port` | local port of the socket the message arrived on (`channel.localAddress()`) | The container port, e.g. 5020 meitrack, 5046 ruptela, 5262 xsense (UDP). Omitted when there is no socket address. |
| `transport` | `udp` when the Netty channel is a `DatagramChannel`, otherwise `tcp` | |
| `protocol` | `position.protocol` | Same as the existing top-level field, repeated so the tag is self-contained. |
| `receivedAt` | time the decoded position entered `ProcessingHandler` | Same date format as `serverTime`. `receivedAt` → Kafka send is Traccar's internal processing delay. |

Fields that are unknown are left out; consumers must treat every field as optional.

## Compatibility

- **Additive only.** No existing field changes. `KafkaPayloadSerializer.serialize(mapper, value)` without a tag
  returns exactly the old payload (covered by `IngestTagTest.testNoIngestKeepsOldPayload`).
- If a device decoder already set an attribute named `ingest`, it is kept and no tag is added.
- **Not stored in the Traccar database.** Port/transport/time live in transient `Position` fields
  (`@JsonIgnore @QueryIgnore`), and the tag is added only while building the Kafka message. The REST API,
  WebSocket and `tc_positions` are unchanged.
- The event topic (`event.forward.*`) is unchanged.
- In ClickHouse the tag lands in `gps_data.raw_position_attributes` (JSON) as paths `ingest.*` with no consumer
  change. Use typed sub-columns when grouping, for example:

  ```sql
  SELECT raw_position_attributes.ingest.pod.:String  AS pod,
         raw_position_attributes.ingest.port.:Int64  AS port,
         protocol, count() AS points
  FROM gps_data
  WHERE server_time >= now() - INTERVAL 5 MINUTE
  GROUP BY pod, port, protocol
  ```

## Configuration

| Key | Env var (with `config.useEnvironmentVariables`) | Default |
|---|---|---|
| `forward.ingest.enable` | `FORWARD_INGEST_ENABLE` | `true` |
| `forward.ingest.receiver` | `FORWARD_INGEST_RECEIVER` | `traccar-v6` |

Setting `forward.ingest.enable=false` (or env `FORWARD_INGEST_ENABLE=false`) turns the tag off without a new image.

## Code

- `src/main/java/org/traccar/forward/IngestTag.java` – stamps port/transport/time and builds the JSON tag
- `src/main/java/org/traccar/ProcessingHandler.java` – calls `IngestTag.stamp` for each decoded position
- `src/main/java/org/traccar/forward/KafkaPayloadSerializer.java` – adds the tag under `position.attributes`
- `src/main/java/org/traccar/forward/PositionForwarderKafka.java` – passes the tag to the serializer
- `src/test/java/org/traccar/forward/IngestTagTest.java` – tests
