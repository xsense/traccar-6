/*
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.traccar.forward;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import io.netty.channel.Channel;
import io.netty.channel.socket.DatagramChannel;
import org.traccar.config.Config;
import org.traccar.config.Keys;
import org.traccar.model.Position;

import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.SocketAddress;
import java.net.UnknownHostException;
import java.util.Date;

/**
 * Ingest tag attached to every position forwarded to Kafka, as {@code position.attributes.ingest}.
 *
 * <pre>
 * "ingest": {
 *   "receiver":   "traccar-v6",            // config forward.ingest.receiver
 *   "pod":        "traccar-v6-75c6f5d84b-x", // env POD_NAME (k8s downward API), fallback HOSTNAME
 *   "port":       5020,                    // local port of the receiving socket
 *   "transport":  "tcp",                   // tcp | udp
 *   "protocol":   "meitrack",              // decoder protocol
 *   "receivedAt": "2026-12-08T07:00:00.000+00:00" // when the decoded position entered processing
 * }
 * </pre>
 *
 * Fields that are unknown (for example port for positions not received over a socket) are omitted.
 * The tag is only added to the Kafka payload; it is not stored in the Traccar database.
 * Set {@code forward.ingest.enable} to false to stop sending it.
 */
public final class IngestTag {

    public static final String KEY_INGEST = "ingest";

    private final String receiver;
    private final String pod;

    public IngestTag(String receiver, String pod) {
        this.receiver = receiver;
        this.pod = pod;
    }

    public static IngestTag fromConfig(Config config) {
        if (!config.getBoolean(Keys.FORWARD_INGEST_ENABLE)) {
            return null;
        }
        return new IngestTag(config.getString(Keys.FORWARD_INGEST_RECEIVER), resolvePod());
    }

    static String resolvePod() {
        String pod = System.getenv("POD_NAME");
        if (pod == null || pod.isBlank()) {
            pod = System.getenv("HOSTNAME");
        }
        if (pod == null || pod.isBlank()) {
            try {
                pod = InetAddress.getLocalHost().getHostName();
            } catch (UnknownHostException e) {
                pod = null;
            }
        }
        return pod;
    }

    /**
     * Records the receiving port, transport and time on the position. Called once per decoded position.
     */
    public static void stamp(Channel channel, Position position) {
        if (position.getIngestTime() != null) {
            return;
        }
        position.setIngestTime(new Date());
        if (channel != null) {
            SocketAddress localAddress = channel.localAddress();
            if (localAddress instanceof InetSocketAddress inetAddress) {
                position.setIngestPort(inetAddress.getPort());
            }
            position.setIngestTransport(channel instanceof DatagramChannel ? "udp" : "tcp");
        }
    }

    public ObjectNode toJson(ObjectMapper objectMapper, Position position) {
        ObjectNode node = objectMapper.createObjectNode();
        if (receiver != null) {
            node.put("receiver", receiver);
        }
        if (pod != null) {
            node.put("pod", pod);
        }
        if (position.getIngestPort() != null) {
            node.put("port", position.getIngestPort());
        }
        if (position.getIngestTransport() != null) {
            node.put("transport", position.getIngestTransport());
        }
        if (position.getProtocol() != null) {
            node.put("protocol", position.getProtocol());
        }
        if (position.getIngestTime() != null) {
            node.set("receivedAt", objectMapper.valueToTree(position.getIngestTime()));
        }
        return node;
    }

}
