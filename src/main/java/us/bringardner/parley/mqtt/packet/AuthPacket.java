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
 * AUTH (MQTT 5.0, 3.15): one step of enhanced authentication. The reason code is 0x00 (success), 0x18 (continue
 * authentication) or 0x19 (re-authenticate); the properties carry the Authentication Method and Authentication Data.
 *
 * @author Tony Bringardner
 */
public class AuthPacket extends MqttPacket {

	public AuthPacket(int reasonCode, MqttProperties properties) {
		super(MqttPacketType.AUTH, reasonCode, properties);
		if (!ReasonCode.isAllowed(reasonCode, MqttPacketType.AUTH)) {
			throw new IllegalArgumentException("The AUTH reason code 0x" + Integer.toHexString(reasonCode) + " is not allowed");
		}
	}

	@Override
	public String toString() {
		return "AUTH reason=0x" + Integer.toHexString(getReasonCode());
	}
}
