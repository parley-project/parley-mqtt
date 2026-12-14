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
 * PUBCOMP (MQTT 3.1.1): the answer to PUBREL, which ends a QoS 2 exchange (3.7). It holds only a packet identifier.
 *
 * @author Tony Bringardner
 */
public class PubCompPacket extends MqttPacket {

	private final int packetId;

	/** @throws IllegalArgumentException if packetId is not 1 to 65535 */
	public PubCompPacket(int packetId) {
		this(packetId, 0, MqttProperties.EMPTY);
	}

	/** MQTT 5.0: with a reason code and properties */
	public PubCompPacket(int packetId, int reasonCode, MqttProperties properties) {
		super(MqttPacketType.PUBCOMP, reasonCode, properties);
		this.packetId = requirePacketId(packetId);
	}

	@Override
	public int getPacketId() {
		return packetId;
	}

	@Override
	public String toString() {
		return "PUBCOMP id=" + packetId;
	}
}
