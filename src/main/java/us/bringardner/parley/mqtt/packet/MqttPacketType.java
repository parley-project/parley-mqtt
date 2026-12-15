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
 * The 14 MQTT 3.1.1 control packet types (OASIS MQTT 3.1.1, section 2.2.1). Each has the type
 * number that goes in the top four bits of the first byte, and the value the low four bits (the
 * flags) must have. PUBLISH is the only type whose flags carry information.
 *
 * @author Tony Bringardner
 */
public enum MqttPacketType {
	CONNECT(1, 0),
	CONNACK(2, 0),
	PUBLISH(3, -1),
	PUBACK(4, 0),
	PUBREC(5, 0),
	/** PUBREL, SUBSCRIBE and UNSUBSCRIBE must have the flags 0010 (spec table 2.2) */
	PUBREL(6, 2),
	PUBCOMP(7, 0),
	SUBSCRIBE(8, 2),
	SUBACK(9, 0),
	UNSUBSCRIBE(10, 2),
	UNSUBACK(11, 0),
	PINGREQ(12, 0),
	PINGRESP(13, 0),
	DISCONNECT(14, 0),
	/** MQTT 5.0 only: the exchange of enhanced authentication (OASIS MQTT 5.0, section 3.15) */
	AUTH(15, 0);

	private final int code;
	private final int requiredFlags;

	MqttPacketType(int code, int requiredFlags) {
		this.code = code;
		this.requiredFlags = requiredFlags;
	}

	/** @return the number in the top four bits of the first byte */
	public int getCode() {
		return code;
	}

	/** @return the value the low four bits must have, or -1 when the packet type defines them (PUBLISH) */
	public int getRequiredFlags() {
		return requiredFlags;
	}

	/** @return the type with that number, or null for 0, which is reserved, and anything else (15 is AUTH, MQTT 5.0 only) */
	public static MqttPacketType forCode(int code) {
		return code >= 1 && code <= 15 ? values()[code - 1] : null;
	}
}
