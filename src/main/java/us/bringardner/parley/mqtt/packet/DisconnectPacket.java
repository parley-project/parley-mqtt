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
 * DISCONNECT (MQTT 3.1.1): the client's last packet before it closes the connection (3.14). It has no fields.
 *
 * @author Tony Bringardner
 */
public class DisconnectPacket extends MqttPacket {

	public DisconnectPacket() {
		super(MqttPacketType.DISCONNECT);
	}

	/** MQTT 5.0: with a reason code and properties */
	public DisconnectPacket(int reasonCode, MqttProperties properties) {
		super(MqttPacketType.DISCONNECT, reasonCode, properties);
	}

	@Override
	public String toString() {
		return "DISCONNECT" + (getReasonCode() != 0 ? " reason=0x" + Integer.toHexString(getReasonCode()) : "");
	}
}
