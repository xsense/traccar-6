package org.traccar.forward;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import io.netty.channel.Channel;
import io.netty.channel.socket.DatagramChannel;
import org.junit.jupiter.api.Test;
import org.traccar.MainModule;
import org.traccar.model.Device;
import org.traccar.model.Position;

import java.net.InetSocketAddress;
import java.util.Date;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

public class IngestTagTest {

    private final ObjectMapper objectMapper = MainModule.provideObjectMapper();

    private PositionData positionData(Position position) {
        Device device = new Device();
        device.setId(2997);
        PositionData positionData = new PositionData();
        positionData.setPosition(position);
        positionData.setDevice(device);
        return positionData;
    }

    @Test
    public void testStampTcp() {
        Channel channel = mock(Channel.class);
        when(channel.localAddress()).thenReturn(new InetSocketAddress(5020));
        Position position = new Position("meitrack");

        IngestTag.stamp(channel, position);

        assertEquals(5020, position.getIngestPort());
        assertEquals("tcp", position.getIngestTransport());
        assertNotNull(position.getIngestTime());
    }

    @Test
    public void testStampUdp() {
        DatagramChannel channel = mock(DatagramChannel.class);
        when(channel.localAddress()).thenReturn(new InetSocketAddress(5262));
        Position position = new Position("xsense");

        IngestTag.stamp(channel, position);

        assertEquals(5262, position.getIngestPort());
        assertEquals("udp", position.getIngestTransport());
    }

    @Test
    public void testStampKeepsFirstValues() {
        Channel channel = mock(Channel.class);
        when(channel.localAddress()).thenReturn(new InetSocketAddress(5046));
        Position position = new Position("ruptela");
        Date first = new Date(1000);
        position.setIngestTime(first);

        IngestTag.stamp(channel, position);

        assertEquals(first, position.getIngestTime());
        assertNull(position.getIngestPort());
    }

    @Test
    public void testKafkaPayloadContainsIngest() throws Exception {
        Position position = new Position("meitrack");
        position.set("alarm", "sos");
        position.setIngestPort(5020);
        position.setIngestTransport("tcp");
        position.setIngestTime(new Date(1765177200000L));

        ObjectNode ingest = new IngestTag("traccar-v6", "traccar-v6-abc-1").toJson(objectMapper, position);
        JsonNode payload = objectMapper.readTree(
                KafkaPayloadSerializer.serialize(objectMapper, positionData(position), ingest));

        JsonNode attributes = payload.get("position").get("attributes");
        JsonNode tag = attributes.get("ingest");
        assertEquals("traccar-v6", tag.get("receiver").asText());
        assertEquals("traccar-v6-abc-1", tag.get("pod").asText());
        assertEquals(5020, tag.get("port").asInt());
        assertEquals("tcp", tag.get("transport").asText());
        assertEquals("meitrack", tag.get("protocol").asText());
        assertEquals(objectMapper.valueToTree(new Date(1765177200000L)), tag.get("receivedAt"));

        // existing fields unchanged
        assertEquals("sos", attributes.get("alarm").asText());
        assertEquals("meitrack", payload.get("position").get("protocol").asText());
        assertEquals(2997, payload.get("device").get("id").asLong());

        // transient fields never appear at position level
        assertFalse(payload.get("position").has("ingestPort"));
        assertFalse(payload.get("position").has("ingestTransport"));
        assertFalse(payload.get("position").has("ingestTime"));
    }

    @Test
    public void testMissingFieldsOmitted() {
        Position position = new Position("osmand");
        ObjectNode ingest = new IngestTag("traccar-v6", null).toJson(objectMapper, position);
        assertEquals("traccar-v6", ingest.get("receiver").asText());
        assertFalse(ingest.has("pod"));
        assertFalse(ingest.has("port"));
        assertFalse(ingest.has("receivedAt"));
    }

    @Test
    public void testDeviceIngestAttributeNotOverwritten() throws Exception {
        Position position = new Position("meitrack");
        position.set("ingest", "device-value");
        ObjectNode ingest = new IngestTag("traccar-v6", "pod").toJson(objectMapper, position);

        JsonNode attributes = objectMapper.readTree(
                KafkaPayloadSerializer.serialize(objectMapper, positionData(position), ingest))
                .get("position").get("attributes");

        assertEquals("device-value", attributes.get("ingest").asText());
    }

    @Test
    public void testNoIngestKeepsOldPayload() throws Exception {
        Position position = new Position("meitrack");
        position.set("alarm", "sos");
        PositionData data = positionData(position);

        assertEquals(
                KafkaPayloadSerializer.serialize(objectMapper, data),
                KafkaPayloadSerializer.serialize(objectMapper, data, null));
        assertTrue(!objectMapper.readTree(KafkaPayloadSerializer.serialize(objectMapper, data))
                .get("position").get("attributes").has("ingest"));
    }

}
