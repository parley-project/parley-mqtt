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

/**
 * A decoded MQTT control packet. A packet holds only the packet's fields: it has no wire-format
 * code, so the session, the store and the tests can use it without knowing how it is encoded
 * (see MqttDecoder and MqttEncoder in the codec package). Packets are immutable.
 *
 * @author Tony Bringardner
 */
public abstract class MqttPacket {

	private final MqttPacketType type;
	private final int reasonCode;
	private final MqttProperties properties;

	protected MqttPacket(MqttPacketType type) {
		this(type, 0, MqttProperties.EMPTY);
	}

	/**
	 * @param reasonCode the MQTT 5.0 reason code, 0 (success) for a packet without one
	 * @param properties the MQTT 5.0 properties, empty for a packet without any
	 */
	protected MqttPacket(MqttPacketType type, int reasonCode, MqttProperties properties) {
		if (reasonCode < 0 || reasonCode > 255) {
			throw new IllegalArgumentException("Reason code " + reasonCode + " is not 0 to 255");
		}
		this.type = type;
		this.reasonCode = reasonCode;
		this.properties = properties == null ? MqttProperties.EMPTY : properties;
	}

	/** @return the MQTT 5.0 reason code of the packet; 0, success, for packets that have none and for MQTT 3.1.1 */
	public int getReasonCode() {
		return reasonCode;
	}

	/** @return the MQTT 5.0 properties, empty if there are none; always empty for MQTT 3.1.1 */
	public MqttProperties getProperties() {
		return properties;
	}

	public MqttPacketType getType() {
		return type;
	}

	@Override
	public String toString() {
		return type.name();
	}

	/**
	 * @return the packet identifier of a packet that has one, 0 for the packets that don't
	 */
	public int getPacketId() {
		return 0;
	}

	/** @throws IllegalArgumentException if id is not a valid packet identifier, 1 to 65535 */
	protected static int requirePacketId(int id) {
		if (id < 1 || id > 65535) {
			throw new IllegalArgumentException("Packet identifier " + id + " is not 1 to 65535");
		}
		return id;
	}

	/** @throws IllegalArgumentException if qos is not 0, 1 or 2 */
	protected static int requireQos(int qos) {
		if (qos < 0 || qos > 2) {
			throw new IllegalArgumentException("QoS " + qos + " is not 0, 1 or 2");
		}
		return qos;
	}
}
