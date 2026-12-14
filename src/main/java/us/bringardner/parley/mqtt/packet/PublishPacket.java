/**
 * Copyright 1998-2026 Tony Bringardner
 *
 *   Licensed under the Apache License, Version 2.0 (the "License");
 *   you may not use this file except in compliance with the License.
 *   You may obtain a copy of the License at
 *
 *       http://www.apache.org/licenses/LICENSE-2.0
 *
 *   Unless required by applicable law or agreed to in writing, software
 *   distributed under the License is distributed on an "AS IS" BASIS,
 *   WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 *   See the License for the specific language governing permissions and
 *   limitations under the License.
 *
 *	@author Tony Bringardner
 */
package us.bringardner.parley.mqtt.packet;

import java.nio.ByteBuffer;

/**
 * PUBLISH (MQTT 3.1.1, section 3.3). The payload array is kept as given, not copied, so a caller
 * must not change it afterwards; getPayload() gives a read-only view.
 *
 * @author Tony Bringardner
 */
public class PublishPacket extends MqttPacket {

	private final boolean dup;
	private final int qos;
	private final boolean retain;
	private final String topicName;
	private final int packetId;
	private final byte[] payload;

	/**
	 * @param packetId 1 to 65535 for QoS 1 and 2; ignored (use 0) for QoS 0
	 * @throws IllegalArgumentException if the topic can't be published to, qos is not 0 to 2, QoS 0
	 * has the duplicate flag (MQTT-3.3.1-2), or QoS 1 or 2 has no valid packet identifier
	 */
	public PublishPacket(boolean dup, int qos, boolean retain, String topicName, int packetId, byte[] payload) {
		this(dup, qos, retain, topicName, packetId, payload, MqttProperties.EMPTY);
	}

	/**
	 * MQTT 5.0: with properties. The topic name may be empty when the properties have a Topic Alias (section 3.3.2.1).
	 */
	public PublishPacket(boolean dup, int qos, boolean retain, String topicName, int packetId, byte[] payload, MqttProperties properties) {
		super(MqttPacketType.PUBLISH, 0, properties);
		this.qos = requireQos(qos);
		if (qos == 0 && dup) {
			throw new IllegalArgumentException("The duplicate flag must be 0 for QoS 0 (MQTT-3.3.1-2)");
		}
		this.dup = dup;
		this.retain = retain;
		this.topicName = topicName != null && topicName.isEmpty() && getProperties().has(PropertyId.TOPIC_ALIAS) ? "" : MqttText.requireTopicName(topicName);
		this.packetId = qos == 0 ? 0 : requirePacketId(packetId);
		this.payload = payload == null ? new byte[0] : payload;
	}

	public boolean isDup() {
		return dup;
	}

	public int getQos() {
		return qos;
	}

	public boolean isRetain() {
		return retain;
	}

	public String getTopicName() {
		return topicName;
	}

	/** @return the packet identifier, 0 for QoS 0 */
	@Override
	public int getPacketId() {
		return packetId;
	}

	public int getPayloadLength() {
		return payload.length;
	}

	/** @return a read-only view of the payload */
	public ByteBuffer getPayload() {
		return ByteBuffer.wrap(payload).asReadOnlyBuffer();
	}

	/** @return a copy of the payload */
	public byte[] getPayloadBytes() {
		return payload.clone();
	}

	@Override
	public String toString() {
		return "PUBLISH " + topicName + " QoS " + qos + (retain ? " retain" : "") + (dup ? " dup" : "")
				+ (qos > 0 ? " id=" + packetId : "") + " " + payload.length + " bytes";
	}
}
