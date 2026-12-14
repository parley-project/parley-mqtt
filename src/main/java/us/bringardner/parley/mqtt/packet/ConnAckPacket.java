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
 * CONNACK (MQTT 3.1.1, section 3.2): the server's answer to CONNECT
 *
 * @author Tony Bringardner
 */
public class ConnAckPacket extends MqttPacket {

	private final boolean sessionPresent;
	private final ConnectReturnCode returnCode;

	/**
	 * @throws IllegalArgumentException if sessionPresent is true with a return code that is not
	 * ACCEPTED (MQTT-3.2.2-4)
	 */
	public ConnAckPacket(boolean sessionPresent, ConnectReturnCode returnCode) {
		super(MqttPacketType.CONNACK);
		if (returnCode == null) {
			throw new IllegalArgumentException("A return code is required");
		}
		if (sessionPresent && returnCode != ConnectReturnCode.ACCEPTED) {
			throw new IllegalArgumentException("Session present needs the return code ACCEPTED (MQTT-3.2.2-4)");
		}
		this.sessionPresent = sessionPresent;
		this.returnCode = returnCode;
	}

	public boolean isSessionPresent() {
		return sessionPresent;
	}

	public ConnectReturnCode getReturnCode() {
		return returnCode;
	}

	@Override
	public String toString() {
		return "CONNACK " + returnCode + (sessionPresent ? " sessionPresent" : "");
	}
}
