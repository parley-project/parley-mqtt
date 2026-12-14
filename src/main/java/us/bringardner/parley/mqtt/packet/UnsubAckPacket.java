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
 * UNSUBACK (MQTT 3.1.1): the answer to UNSUBSCRIBE (3.11). It holds only a packet identifier.
 *
 * @author Tony Bringardner
 */
public class UnsubAckPacket extends MqttPacket {

	private final int packetId;
	private final java.util.List<Integer> reasonCodes;

	/** @throws IllegalArgumentException if packetId is not 1 to 65535 */
	public UnsubAckPacket(int packetId) {
		this(packetId, java.util.List.of(), MqttProperties.EMPTY);
	}

	/**
	 * MQTT 5.0: one reason code for each filter of the UNSUBSCRIBE, in order
	 *
	 * @throws IllegalArgumentException if a code is not one an UNSUBACK may have
	 */
	public UnsubAckPacket(int packetId, java.util.List<Integer> reasonCodes, MqttProperties properties) {
		super(MqttPacketType.UNSUBACK, 0, properties);
		this.packetId = requirePacketId(packetId);
		for (Integer c : reasonCodes) {
			if (c == null || !ReasonCode.isAllowed(c, MqttPacketType.UNSUBACK)) {
				throw new IllegalArgumentException("Reason code " + c + " is not allowed in an UNSUBACK");
			}
		}
		this.reasonCodes = java.util.Collections.unmodifiableList(new java.util.ArrayList<>(reasonCodes));
	}

	/** @return the reason codes of MQTT 5.0, one per filter; empty for MQTT 3.1.1 */
	public java.util.List<Integer> getReasonCodes() {
		return reasonCodes;
	}

	@Override
	public int getPacketId() {
		return packetId;
	}

	@Override
	public String toString() {
		return "UNSUBACK id=" + packetId;
	}
}
