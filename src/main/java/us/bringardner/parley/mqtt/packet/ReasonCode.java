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

import java.util.EnumSet;
import java.util.Set;

import static us.bringardner.parley.mqtt.packet.MqttPacketType.*;

/**
 * The MQTT 5.0 reason codes (section 2.4), each with the packets it may appear in. A code of 0x80 or more is a failure.
 * Several names of the specification share the value 0 (success, normal disconnection, granted QoS 0): {@link #SUCCESS} is all
 * three.
 *
 * @author Tony Bringardner
 */
public enum ReasonCode {

	SUCCESS(0x00, CONNACK, PUBACK, PUBREC, PUBREL, PUBCOMP, SUBACK, UNSUBACK, DISCONNECT),
	GRANTED_QOS_1(0x01, SUBACK),
	GRANTED_QOS_2(0x02, SUBACK),
	DISCONNECT_WITH_WILL_MESSAGE(0x04, DISCONNECT),
	NO_MATCHING_SUBSCRIBERS(0x10, PUBACK, PUBREC),
	NO_SUBSCRIPTION_EXISTED(0x11, UNSUBACK),
	CONTINUE_AUTHENTICATION(0x18),
	RE_AUTHENTICATE(0x19),
	UNSPECIFIED_ERROR(0x80, CONNACK, PUBACK, PUBREC, SUBACK, UNSUBACK, DISCONNECT),
	MALFORMED_PACKET(0x81, CONNACK, DISCONNECT),
	PROTOCOL_ERROR(0x82, CONNACK, DISCONNECT),
	IMPLEMENTATION_SPECIFIC_ERROR(0x83, CONNACK, PUBACK, PUBREC, SUBACK, UNSUBACK, DISCONNECT),
	UNSUPPORTED_PROTOCOL_VERSION(0x84, CONNACK),
	CLIENT_IDENTIFIER_NOT_VALID(0x85, CONNACK),
	BAD_USER_NAME_OR_PASSWORD(0x86, CONNACK),
	NOT_AUTHORIZED(0x87, CONNACK, PUBACK, PUBREC, SUBACK, UNSUBACK, DISCONNECT),
	SERVER_UNAVAILABLE(0x88, CONNACK),
	SERVER_BUSY(0x89, CONNACK, DISCONNECT),
	BANNED(0x8A, CONNACK),
	SERVER_SHUTTING_DOWN(0x8B, DISCONNECT),
	BAD_AUTHENTICATION_METHOD(0x8C, CONNACK, DISCONNECT),
	KEEP_ALIVE_TIMEOUT(0x8D, DISCONNECT),
	SESSION_TAKEN_OVER(0x8E, DISCONNECT),
	TOPIC_FILTER_INVALID(0x8F, SUBACK, UNSUBACK, DISCONNECT),
	TOPIC_NAME_INVALID(0x90, CONNACK, PUBACK, PUBREC, DISCONNECT),
	PACKET_IDENTIFIER_IN_USE(0x91, PUBACK, PUBREC, SUBACK, UNSUBACK),
	PACKET_IDENTIFIER_NOT_FOUND(0x92, PUBREL, PUBCOMP),
	RECEIVE_MAXIMUM_EXCEEDED(0x93, DISCONNECT),
	TOPIC_ALIAS_INVALID(0x94, DISCONNECT),
	PACKET_TOO_LARGE(0x95, CONNACK, DISCONNECT),
	MESSAGE_RATE_TOO_HIGH(0x96, DISCONNECT),
	QUOTA_EXCEEDED(0x97, CONNACK, PUBACK, PUBREC, SUBACK, DISCONNECT),
	ADMINISTRATIVE_ACTION(0x98, DISCONNECT),
	PAYLOAD_FORMAT_INVALID(0x99, CONNACK, PUBACK, PUBREC, DISCONNECT),
	RETAIN_NOT_SUPPORTED(0x9A, CONNACK, DISCONNECT),
	QOS_NOT_SUPPORTED(0x9B, CONNACK, DISCONNECT),
	USE_ANOTHER_SERVER(0x9C, CONNACK, DISCONNECT),
	SERVER_MOVED(0x9D, CONNACK, DISCONNECT),
	SHARED_SUBSCRIPTIONS_NOT_SUPPORTED(0x9E, SUBACK, DISCONNECT),
	CONNECTION_RATE_EXCEEDED(0x9F, CONNACK, DISCONNECT),
	MAXIMUM_CONNECT_TIME(0xA0, DISCONNECT),
	SUBSCRIPTION_IDENTIFIERS_NOT_SUPPORTED(0xA1, SUBACK, DISCONNECT),
	WILDCARD_SUBSCRIPTIONS_NOT_SUPPORTED(0xA2, SUBACK, DISCONNECT);

	private final int code;
	private final Set<MqttPacketType> packets;

	ReasonCode(int code, MqttPacketType... packets) {
		this.code = code;
		this.packets = packets.length == 0 ? EnumSet.noneOf(MqttPacketType.class) : EnumSet.of(packets[0], packets);
	}

	public int getCode() {
		return code;
	}

	/** @return true for 0x80 and above */
	public boolean isError() {
		return code >= 0x80;
	}

	/** @return true if the code may appear in a packet of this type (AUTH is not a packet type yet and has its own codes) */
	public boolean isAllowedIn(MqttPacketType type) {
		return packets.contains(type);
	}

	/** @return the reason code with this value, or null if the specification does not define it */
	public static ReasonCode forCode(int code) {
		for (ReasonCode r : values()) {
			if (r.code == code) {
				return r;
			}
		}
		return null;
	}

	/** @return true if the value may appear in a packet of this type */
	public static boolean isAllowed(int code, MqttPacketType type) {
		ReasonCode r = forCode(code);
		return r != null && r.isAllowedIn(type);
	}
}
