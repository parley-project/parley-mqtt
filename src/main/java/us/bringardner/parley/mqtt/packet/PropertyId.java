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

/**
 * The 27 properties of MQTT 5.0 (section 2.2.2.2): each with its identifier, how its value is written on the wire, where it may
 * appear and whether it may appear more than once. One table, so the encoder, the decoder and the check of which property may
 * appear on which packet cannot disagree.
 *
 * @author Tony Bringardner
 */
public enum PropertyId {

	PAYLOAD_FORMAT_INDICATOR(0x01, Type.BYTE, PropertyScope.PUBLISH, PropertyScope.WILL),
	MESSAGE_EXPIRY_INTERVAL(0x02, Type.FOUR_BYTE, PropertyScope.PUBLISH, PropertyScope.WILL),
	CONTENT_TYPE(0x03, Type.STRING, PropertyScope.PUBLISH, PropertyScope.WILL),
	RESPONSE_TOPIC(0x08, Type.STRING, PropertyScope.PUBLISH, PropertyScope.WILL),
	CORRELATION_DATA(0x09, Type.BINARY, PropertyScope.PUBLISH, PropertyScope.WILL),
	/** May repeat on a PUBLISH sent to a client, once on SUBSCRIBE */
	SUBSCRIPTION_IDENTIFIER(0x0B, Type.VARIABLE, PropertyScope.PUBLISH, PropertyScope.SUBSCRIBE),
	SESSION_EXPIRY_INTERVAL(0x11, Type.FOUR_BYTE, PropertyScope.CONNECT, PropertyScope.CONNACK, PropertyScope.DISCONNECT),
	ASSIGNED_CLIENT_IDENTIFIER(0x12, Type.STRING, PropertyScope.CONNACK),
	SERVER_KEEP_ALIVE(0x13, Type.TWO_BYTE, PropertyScope.CONNACK),
	AUTHENTICATION_METHOD(0x15, Type.STRING, PropertyScope.CONNECT, PropertyScope.CONNACK, PropertyScope.AUTH),
	AUTHENTICATION_DATA(0x16, Type.BINARY, PropertyScope.CONNECT, PropertyScope.CONNACK, PropertyScope.AUTH),
	REQUEST_PROBLEM_INFORMATION(0x17, Type.BYTE, PropertyScope.CONNECT),
	WILL_DELAY_INTERVAL(0x18, Type.FOUR_BYTE, PropertyScope.WILL),
	REQUEST_RESPONSE_INFORMATION(0x19, Type.BYTE, PropertyScope.CONNECT),
	RESPONSE_INFORMATION(0x1A, Type.STRING, PropertyScope.CONNACK),
	SERVER_REFERENCE(0x1C, Type.STRING, PropertyScope.CONNACK, PropertyScope.DISCONNECT),
	REASON_STRING(0x1F, Type.STRING, PropertyScope.CONNACK, PropertyScope.PUBACK, PropertyScope.PUBREC, PropertyScope.PUBREL,
			PropertyScope.PUBCOMP, PropertyScope.SUBACK, PropertyScope.UNSUBACK, PropertyScope.DISCONNECT, PropertyScope.AUTH),
	RECEIVE_MAXIMUM(0x21, Type.TWO_BYTE, PropertyScope.CONNECT, PropertyScope.CONNACK),
	TOPIC_ALIAS_MAXIMUM(0x22, Type.TWO_BYTE, PropertyScope.CONNECT, PropertyScope.CONNACK),
	TOPIC_ALIAS(0x23, Type.TWO_BYTE, PropertyScope.PUBLISH),
	MAXIMUM_QOS(0x24, Type.BYTE, PropertyScope.CONNACK),
	RETAIN_AVAILABLE(0x25, Type.BYTE, PropertyScope.CONNACK),
	/** May appear any number of times, on every packet that has properties */
	USER_PROPERTY(0x26, Type.STRING_PAIR, PropertyScope.CONNECT, PropertyScope.CONNACK, PropertyScope.PUBLISH, PropertyScope.WILL,
			PropertyScope.PUBACK, PropertyScope.PUBREC, PropertyScope.PUBREL, PropertyScope.PUBCOMP, PropertyScope.SUBSCRIBE,
			PropertyScope.SUBACK, PropertyScope.UNSUBSCRIBE, PropertyScope.UNSUBACK, PropertyScope.DISCONNECT, PropertyScope.AUTH),
	MAXIMUM_PACKET_SIZE(0x27, Type.FOUR_BYTE, PropertyScope.CONNECT, PropertyScope.CONNACK),
	WILDCARD_SUBSCRIPTION_AVAILABLE(0x28, Type.BYTE, PropertyScope.CONNACK),
	SUBSCRIPTION_IDENTIFIER_AVAILABLE(0x29, Type.BYTE, PropertyScope.CONNACK),
	SHARED_SUBSCRIPTION_AVAILABLE(0x2A, Type.BYTE, PropertyScope.CONNACK);

	/** How the value is written, and the Java type it has in {@link MqttProperties} */
	public enum Type {
		/** one byte; an Integer */
		BYTE,
		/** two bytes; an Integer */
		TWO_BYTE,
		/** four bytes; a Long */
		FOUR_BYTE,
		/** a variable byte integer; an Integer */
		VARIABLE,
		/** UTF-8 string; a String */
		STRING,
		/** two-byte length and bytes; a byte array */
		BINARY,
		/** two strings; an {@link MqttProperties.Pair} */
		STRING_PAIR
	}

	private final int id;
	private final Type type;
	private final Set<PropertyScope> scopes;

	PropertyId(int id, Type type, PropertyScope first, PropertyScope... more) {
		this.id = id;
		this.type = type;
		this.scopes = EnumSet.of(first, more);
	}

	public int getId() {
		return id;
	}

	public Type getType() {
		return type;
	}

	public boolean isAllowedIn(PropertyScope scope) {
		return scopes.contains(scope);
	}

	public Set<PropertyScope> getScopes() {
		return EnumSet.copyOf(scopes);
	}

	/**
	 * @param scope where the property appears
	 * @return true if it may appear more than once there: User Property anywhere, Subscription Identifier on a PUBLISH
	 */
	public boolean isRepeatableIn(PropertyScope scope) {
		return this == USER_PROPERTY || this == SUBSCRIPTION_IDENTIFIER && scope == PropertyScope.PUBLISH;
	}

	/** @return the Java-style name, for example contentType */
	public String getCamelName() {
		StringBuilder b = new StringBuilder();
		boolean up = false;
		for (char c : name().toCharArray()) {
			if (c == '_') {
				up = true;
			} else {
				b.append(up ? c : Character.toLowerCase(c));
				up = false;
			}
		}
		return b.toString();
	}

	/** @return the property with this identifier, or null */
	public static PropertyId forId(int id) {
		for (PropertyId p : values()) {
			if (p.id == id) {
				return p;
			}
		}
		return null;
	}
}
