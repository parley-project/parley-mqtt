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

import us.bringardner.parley.mqtt.packet.ConnAckPacket;
import us.bringardner.parley.mqtt.packet.ConnectPacket;
import us.bringardner.parley.mqtt.packet.MqttPacket;
import us.bringardner.parley.mqtt.packet.MqttPacketType;
import us.bringardner.parley.mqtt.packet.MqttText;
import us.bringardner.parley.mqtt.packet.PublishPacket;
import us.bringardner.parley.mqtt.packet.SubAckPacket;
import us.bringardner.parley.mqtt.packet.SubscribePacket;
import us.bringardner.parley.mqtt.packet.Subscription;
import us.bringardner.parley.mqtt.packet.UnsubscribePacket;

/**
 * Turns a packet object into the bytes of an MQTT 3.1.1 packet. The packet classes check their own
 * fields, so what is encoded is valid. It keeps no state and can be shared.
 *
 * @author Tony Bringardner
 */
public class MqttEncoder {

	/**
	 * @return the whole packet, fixed header included, ready to write (flipped)
	 * @throws IllegalArgumentException if the packet is larger than the specification allows
	 */
	public ByteBuffer encode(MqttPacket packet) {
		MqttPacketType type = packet.getType();
		int flags = type.getRequiredFlags();
		ByteArrayOutputStream body = new ByteArrayOutputStream();
		switch (type) {
		case CONNECT:
			encodeConnect((ConnectPacket) packet, body);
			break;
		case CONNACK: {
			ConnAckPacket p = (ConnAckPacket) packet;
			body.write(p.isSessionPresent() ? 1 : 0);
			body.write(p.getReturnCode().getCode());
			break;
		}
		case PUBLISH: {
			PublishPacket p = (PublishPacket) packet;
			flags = (p.isDup() ? 8 : 0) | (p.getQos() << 1) | (p.isRetain() ? 1 : 0);
			writeString(body, p.getTopicName());
			if (p.getQos() > 0) {
				writeShort(body, p.getPacketId());
			}
			byte[] payload = p.getPayloadBytes();
			body.write(payload, 0, payload.length);
			break;
		}
		case PUBACK:
		case PUBREC:
		case PUBREL:
		case PUBCOMP:
		case UNSUBACK:
			writeShort(body, packet.getPacketId());
			break;
		case SUBSCRIBE: {
			SubscribePacket p = (SubscribePacket) packet;
			writeShort(body, p.getPacketId());
			for (Subscription s : p.getSubscriptions()) {
				writeString(body, s.getTopicFilter());
				body.write(s.getQos());
			}
			break;
		}
		case SUBACK: {
			SubAckPacket p = (SubAckPacket) packet;
			writeShort(body, p.getPacketId());
			for (int code : p.getReturnCodes()) {
				body.write(code);
			}
			break;
		}
		case UNSUBSCRIBE: {
			UnsubscribePacket p = (UnsubscribePacket) packet;
			writeShort(body, p.getPacketId());
			for (String f : p.getTopicFilters()) {
				writeString(body, f);
			}
			break;
		}
		case PINGREQ:
		case PINGRESP:
		case DISCONNECT:
			break;
		default:
			throw new IllegalArgumentException("Unknown packet type " + type);
		}
		int len = body.size();
		ByteBuffer ret = ByteBuffer.allocate(1 + Wire.remainingLengthSize(len) + len);
		ret.put((byte) ((type.getCode() << 4) | flags));
		Wire.writeRemainingLength(ret, len);
		ret.put(body.toByteArray());
		ret.flip();
		return ret;
	}

	private void encodeConnect(ConnectPacket p, ByteArrayOutputStream out) {
		writeString(out, ConnectPacket.PROTOCOL_NAME);
		out.write(p.getProtocolLevel());
		int cf = 0;
		if (p.getUserName() != null) {
			cf |= 0x80;
		}
		if (p.getPassword() != null) {
			cf |= 0x40;
		}
		if (p.hasWill()) {
			cf |= 0x04 | (p.getWillQos() << 3) | (p.isWillRetain() ? 0x20 : 0);
		}
		if (p.isCleanSession()) {
			cf |= 0x02;
		}
		out.write(cf);
		writeShort(out, p.getKeepAliveSeconds());
		writeString(out, p.getClientId());
		if (p.hasWill()) {
			writeString(out, p.getWillTopic());
			writeBinary(out, p.getWillMessage());
		}
		if (p.getUserName() != null) {
			writeString(out, p.getUserName());
		}
		if (p.getPassword() != null) {
			writeBinary(out, p.getPassword());
		}
	}

	private static void writeShort(ByteArrayOutputStream out, int v) {
		out.write(v >> 8);
		out.write(v);
	}

	private static void writeString(ByteArrayOutputStream out, String s) {
		writeBinary(out, MqttText.toBytes(s));
	}

	private static void writeBinary(ByteArrayOutputStream out, byte[] b) {
		writeShort(out, b.length);
		out.write(b, 0, b.length);
	}
}
