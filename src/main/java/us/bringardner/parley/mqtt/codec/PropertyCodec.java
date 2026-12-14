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
package us.bringardner.parley.mqtt.codec;

import java.io.ByteArrayOutputStream;
import java.nio.ByteBuffer;
import java.util.List;

import us.bringardner.parley.mqtt.packet.MqttProperties;
import us.bringardner.parley.mqtt.packet.PropertyId;
import us.bringardner.parley.mqtt.packet.PropertyScope;

/**
 * Reads and writes the properties of an MQTT 5.0 packet (section 2.2.2), driven by the table in {@link PropertyId}.
 *
 * @author Tony Bringardner
 */
final class PropertyCodec {

	private PropertyCodec() {
	}

	/**
	 * Reads a property length and the properties it covers; the position is after them.
	 *
	 * @throws MqttProtocolException for a property that is unknown, not allowed in the scope or repeated when it may not be, or a
	 * value that is not valid
	 */
	static MqttProperties decode(ByteBuffer in, PropertyScope scope) throws MqttProtocolException {
		int length = Wire.readVarInt(in, "the property length");
		if (length > in.remaining()) {
			throw new MqttProtocolException("The properties of " + scope + " are " + length + " bytes but only " + in.remaining() + " follow");
		}
		if (length == 0) {
			return MqttProperties.EMPTY;
		}
		ByteBuffer block = in.slice();
		block.limit(length);
		in.position(in.position() + length);
		MqttProperties.Builder b = MqttProperties.builder();
		java.util.EnumSet<PropertyId> seen = java.util.EnumSet.noneOf(PropertyId.class);
		while (block.hasRemaining()) {
			int code = Wire.readVarInt(block, "a property identifier");
			PropertyId id = PropertyId.forId(code);
			if (id == null) {
				throw new MqttProtocolException("Property identifier 0x" + Integer.toHexString(code) + " is not defined (MQTT-2.2.2)");
			}
			if (!id.isAllowedIn(scope)) {
				throw new MqttProtocolException(id + " is not allowed in " + scope + " (MQTT-2.2.2-2)");
			}
			if (!seen.add(id) && !id.isRepeatableIn(scope)) {
				throw new MqttProtocolException(id + " appears more than once in " + scope + " (MQTT-3.1.2-" + "29)");
			}
			Object value;
			switch (id.getType()) {
			case BYTE:
				value = Wire.readByte(block, id.toString());
				if ((id == PropertyId.PAYLOAD_FORMAT_INDICATOR || id == PropertyId.REQUEST_PROBLEM_INFORMATION
						|| id == PropertyId.REQUEST_RESPONSE_INFORMATION || id == PropertyId.RETAIN_AVAILABLE
						|| id == PropertyId.WILDCARD_SUBSCRIPTION_AVAILABLE || id == PropertyId.SUBSCRIPTION_IDENTIFIER_AVAILABLE
						|| id == PropertyId.SHARED_SUBSCRIPTION_AVAILABLE) && (Integer) value > 1) {
					throw new MqttProtocolException(id + " is 0 or 1, not " + value);
				}
				if (id == PropertyId.MAXIMUM_QOS && (Integer) value > 1) {
					throw new MqttProtocolException("Maximum QoS is 0 or 1, not " + value);
				}
				break;
			case TWO_BYTE:
				value = Wire.readShort(block, id.toString());
				if ((id == PropertyId.RECEIVE_MAXIMUM) && (Integer) value == 0) {
					throw new MqttProtocolException("Receive Maximum is not 0 (MQTT-3.1.2-" + "?)");
				}
				break;
			case FOUR_BYTE:
				value = Wire.readInt(block, id.toString());
				if (id == PropertyId.MAXIMUM_PACKET_SIZE && (Long) value == 0) {
					throw new MqttProtocolException("Maximum Packet Size is not 0");
				}
				break;
			case VARIABLE:
				value = Wire.readVarInt(block, id.toString());
				if (id == PropertyId.SUBSCRIPTION_IDENTIFIER && (Integer) value == 0) {
					throw new MqttProtocolException("A Subscription Identifier is not 0 (MQTT-3.3.4-6)");
				}
				break;
			case STRING:
				value = Wire.readString(block, id.toString());
				break;
			case BINARY:
				value = Wire.readBinary(block, id.toString());
				break;
			default:
				value = new MqttProperties.Pair(Wire.readString(block, "a user property name"), Wire.readString(block, "a user property value"));
				break;
			}
			try {
				b.add(id, value);
			} catch (IllegalArgumentException e) {
				throw new MqttProtocolException(e.getMessage(), e);
			}
		}
		return b.build();
	}

	/** Writes the property length and the properties; nothing but a zero length for none */
	static void encode(ByteArrayOutputStream out, MqttProperties props, PropertyScope scope) {
		if (props.isEmpty()) {
			out.write(0);
			return;
		}
		ByteArrayOutputStream body = new ByteArrayOutputStream();
		for (PropertyId id : props.ids()) {
			if (!id.isAllowedIn(scope)) {
				throw new IllegalArgumentException(id + " is not allowed in " + scope);
			}
			List<Object> values = props.getAll(id);
			for (Object value : values) {
				Wire.writeVarInt(body, id.getId());
				switch (id.getType()) {
				case BYTE:
					body.write((Integer) value);
					break;
				case TWO_BYTE:
					Wire.writeShort(body, (Integer) value);
					break;
				case FOUR_BYTE:
					Wire.writeInt(body, (Long) value);
					break;
				case VARIABLE:
					Wire.writeVarInt(body, (Integer) value);
					break;
				case STRING:
					Wire.writeString(body, (String) value);
					break;
				case BINARY:
					Wire.writeBinary(body, (byte[]) value);
					break;
				default:
					MqttProperties.Pair p = (MqttProperties.Pair) value;
					Wire.writeString(body, p.getName());
					Wire.writeString(body, p.getValue());
					break;
				}
			}
		}
		Wire.writeVarInt(out, body.size());
		byte[] bytes = body.toByteArray();
		out.write(bytes, 0, bytes.length);
	}
}
