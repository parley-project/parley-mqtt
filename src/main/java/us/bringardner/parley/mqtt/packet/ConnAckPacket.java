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
		this(sessionPresent, returnCode, MqttProperties.EMPTY);
	}

	private ConnAckPacket(boolean sessionPresent, ConnectReturnCode returnCode, MqttProperties properties) {
		super(MqttPacketType.CONNACK, reasonOf(returnCode), properties);
		if (sessionPresent && returnCode != ConnectReturnCode.ACCEPTED) {
			throw new IllegalArgumentException("Session present needs the return code ACCEPTED (MQTT-3.2.2-4)");
		}
		this.sessionPresent = sessionPresent;
		this.returnCode = returnCode;
	}

	/**
	 * MQTT 5.0: with a reason code, which must be one a CONNACK may have, and properties. {@link #getReturnCode()} then gives the
	 * nearest MQTT 3.1.1 return code.
	 */
	public ConnAckPacket(boolean sessionPresent, int reasonCode, MqttProperties properties) {
		super(MqttPacketType.CONNACK, reasonCode, properties);
		if (!ReasonCode.isAllowed(reasonCode, MqttPacketType.CONNACK)) {
			throw new IllegalArgumentException("Reason code " + reasonCode + " is not allowed in a CONNACK");
		}
		if (sessionPresent && reasonCode != 0) {
			throw new IllegalArgumentException("Session present needs the reason code success (MQTT-3.2.2-6)");
		}
		this.sessionPresent = sessionPresent;
		this.returnCode = returnCodeOf(reasonCode);
	}

	private static int reasonOf(ConnectReturnCode rc) {
		if (rc == null) {
			throw new IllegalArgumentException("A return code is required");
		}
		switch (rc) {
		case ACCEPTED:
			return 0;
		case UNACCEPTABLE_PROTOCOL_VERSION:
			return ReasonCode.UNSUPPORTED_PROTOCOL_VERSION.getCode();
		case IDENTIFIER_REJECTED:
			return ReasonCode.CLIENT_IDENTIFIER_NOT_VALID.getCode();
		case BAD_USER_NAME_OR_PASSWORD:
			return ReasonCode.BAD_USER_NAME_OR_PASSWORD.getCode();
		case NOT_AUTHORIZED:
			return ReasonCode.NOT_AUTHORIZED.getCode();
		default:
			return ReasonCode.SERVER_UNAVAILABLE.getCode();
		}
	}

	private static ConnectReturnCode returnCodeOf(int reason) {
		switch (reason) {
		case 0:
			return ConnectReturnCode.ACCEPTED;
		case 0x84:
			return ConnectReturnCode.UNACCEPTABLE_PROTOCOL_VERSION;
		case 0x85:
			return ConnectReturnCode.IDENTIFIER_REJECTED;
		case 0x86:
			return ConnectReturnCode.BAD_USER_NAME_OR_PASSWORD;
		case 0x87:
			return ConnectReturnCode.NOT_AUTHORIZED;
		default:
			return ConnectReturnCode.SERVER_UNAVAILABLE;
		}
	}

	public boolean isSessionPresent() {
		return sessionPresent;
	}

	public ConnectReturnCode getReturnCode() {
		return returnCode;
	}

	@Override
	public String toString() {
		return "CONNACK " + returnCode + " reason=0x" + Integer.toHexString(getReasonCode()) + (sessionPresent ? " sessionPresent" : "");
	}
}
