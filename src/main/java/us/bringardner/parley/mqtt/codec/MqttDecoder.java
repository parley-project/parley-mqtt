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

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.List;

import us.bringardner.parley.mqtt.packet.ConnAckPacket;
import us.bringardner.parley.mqtt.packet.ConnectPacket;
import us.bringardner.parley.mqtt.packet.ConnectReturnCode;
import us.bringardner.parley.mqtt.packet.DisconnectPacket;
import us.bringardner.parley.mqtt.packet.MqttPacket;
import us.bringardner.parley.mqtt.packet.MqttPacketType;
import us.bringardner.parley.mqtt.packet.PingReqPacket;
import us.bringardner.parley.mqtt.packet.PingRespPacket;
import us.bringardner.parley.mqtt.packet.PubAckPacket;
import us.bringardner.parley.mqtt.packet.PubCompPacket;
import us.bringardner.parley.mqtt.packet.PubRecPacket;
import us.bringardner.parley.mqtt.packet.PubRelPacket;
import us.bringardner.parley.mqtt.packet.PublishPacket;
import us.bringardner.parley.mqtt.packet.SubAckPacket;
import us.bringardner.parley.mqtt.packet.SubscribePacket;
import us.bringardner.parley.mqtt.packet.Subscription;
import us.bringardner.parley.mqtt.packet.UnsubAckPacket;
import us.bringardner.parley.mqtt.packet.UnsubscribePacket;

/**
 * Turns the bytes of one MQTT 3.1.1 packet into a packet object. It checks the rules of the
 * specification that can be checked from the bytes of a single packet (reserved flags, lengths,
 * UTF-8, topic syntax, QoS values, packet identifiers); the rules that depend on the connection,
 * such as CONNECT being first, are the broker's. It keeps no state and can be shared.
 *
 * @author Tony Bringardner
 */
public class MqttDecoder {

	/**
	 * @param frame exactly one packet, from its first byte, as MqttFrameDecoder returns it; the
	 * position is after the packet when this returns
	 * @throws MqttProtocolException if the bytes are not a valid MQTT 3.1.1 packet
	 */
	public MqttPacket decode(ByteBuffer frame) throws MqttProtocolException {
		int first = Wire.readByte(frame, "the fixed header");
		MqttPacketType type = MqttPacketType.forCode(first >> 4);
		if (type == null) {
			throw new MqttProtocolException("Packet type " + (first >> 4) + " is reserved (MQTT-2.2.1)");
		}
		int flags = first & 0x0f;
		if (type.getRequiredFlags() >= 0 && flags != type.getRequiredFlags()) {
			throw new MqttProtocolException(type + " must have the flags " + type.getRequiredFlags() + ", not " + flags + " (MQTT-2.2.2-2)");
		}
		int length = Wire.readRemainingLength(frame);
		if (frame.remaining() != length) {
			throw new MqttProtocolException(type + " has the remaining length " + length + " but " + frame.remaining() + " bytes follow");
		}
		ByteBuffer body = frame.slice();
		frame.position(frame.limit());
		try {
			MqttPacket ret = decodeBody(type, flags, body);
			if (body.hasRemaining()) {
				throw new MqttProtocolException(type + " has " + body.remaining() + " unexpected bytes at its end");
			}
			return ret;
		} catch (IllegalArgumentException e) {
			// A packet class refused the field values: they break a rule of the specification
			throw new MqttProtocolException(type + ": " + e.getMessage(), e);
		}
	}

	private MqttPacket decodeBody(MqttPacketType type, int flags, ByteBuffer body) throws MqttProtocolException {
		switch (type) {
		case CONNECT:
			return decodeConnect(body);
		case CONNACK:
			return decodeConnAck(body);
		case PUBLISH:
			return decodePublish(flags, body);
		case PUBACK:
			return new PubAckPacket(Wire.readShort(body, "the packet identifier"));
		case PUBREC:
			return new PubRecPacket(Wire.readShort(body, "the packet identifier"));
		case PUBREL:
			return new PubRelPacket(Wire.readShort(body, "the packet identifier"));
		case PUBCOMP:
			return new PubCompPacket(Wire.readShort(body, "the packet identifier"));
		case SUBSCRIBE:
			return decodeSubscribe(body);
		case SUBACK:
			return decodeSubAck(body);
		case UNSUBSCRIBE:
			return decodeUnsubscribe(body);
		case UNSUBACK:
			return new UnsubAckPacket(Wire.readShort(body, "the packet identifier"));
		case PINGREQ:
			return new PingReqPacket();
		case PINGRESP:
			return new PingRespPacket();
		case DISCONNECT:
			return new DisconnectPacket();
		default:
			throw new MqttProtocolException("Unknown packet type " + type);
		}
	}

	private MqttPacket decodeConnect(ByteBuffer in) throws MqttProtocolException {
		String name = Wire.readString(in, "the protocol name");
		if (!ConnectPacket.PROTOCOL_NAME.equals(name)) {
			throw new MqttProtocolException("The protocol name is " + name + ", not MQTT (MQTT-3.1.2-1)");
		}
		ConnectPacket.Builder b = ConnectPacket.builder();
		b.protocolLevel(Wire.readByte(in, "the protocol level"));
		int cf = Wire.readByte(in, "the connect flags");
		if ((cf & 0x01) != 0) {
			throw new MqttProtocolException("The reserved connect flag is set (MQTT-3.1.2-3)");
		}
		boolean userFlag = (cf & 0x80) != 0;
		boolean passwordFlag = (cf & 0x40) != 0;
		boolean willRetain = (cf & 0x20) != 0;
		int willQos = (cf >> 3) & 0x03;
		boolean willFlag = (cf & 0x04) != 0;
		b.cleanSession((cf & 0x02) != 0);
		if (willQos == 3) {
			throw new MqttProtocolException("The will QoS is 3 (MQTT-3.1.2-14)");
		}
		if (!willFlag && (willQos != 0 || willRetain)) {
			throw new MqttProtocolException("The will QoS and retain flags must be 0 when there is no will (MQTT-3.1.2-11, -13, -15)");
		}
		if (passwordFlag && !userFlag) {
			throw new MqttProtocolException("The password flag is set without the user name flag (MQTT-3.1.2-22)");
		}
		b.keepAliveSeconds(Wire.readShort(in, "the keep alive"));
		b.clientId(Wire.readString(in, "the client identifier"));
		if (willFlag) {
			String topic = Wire.readString(in, "the will topic");
			byte[] message = Wire.readBinary(in, "the will message");
			b.will(topic, message, willQos, willRetain);
		}
		if (userFlag) {
			b.userName(Wire.readString(in, "the user name"));
		}
		if (passwordFlag) {
			b.password(Wire.readBinary(in, "the password"));
		}
		return b.build();
	}

	private MqttPacket decodeConnAck(ByteBuffer in) throws MqttProtocolException {
		int ackFlags = Wire.readByte(in, "the connect acknowledge flags");
		if ((ackFlags & 0xfe) != 0) {
			throw new MqttProtocolException("Reserved connect acknowledge flags are set (MQTT-3.2.2-1)");
		}
		int code = Wire.readByte(in, "the return code");
		ConnectReturnCode rc = ConnectReturnCode.forCode(code);
		if (rc == null) {
			throw new MqttProtocolException("The CONNACK return code " + code + " is reserved");
		}
		return new ConnAckPacket((ackFlags & 1) != 0, rc);
	}

	private MqttPacket decodePublish(int flags, ByteBuffer in) throws MqttProtocolException {
		boolean dup = (flags & 0x08) != 0;
		int qos = (flags >> 1) & 0x03;
		boolean retain = (flags & 0x01) != 0;
		if (qos == 3) {
			throw new MqttProtocolException("The PUBLISH QoS is 3 (MQTT-3.3.1-4)");
		}
		String topic = Wire.readString(in, "the topic name");
		int id = qos > 0 ? Wire.readShort(in, "the packet identifier") : 0;
		byte[] payload = new byte[in.remaining()];
		in.get(payload);
		return new PublishPacket(dup, qos, retain, topic, id, payload);
	}

	private MqttPacket decodeSubscribe(ByteBuffer in) throws MqttProtocolException {
		int id = Wire.readShort(in, "the packet identifier");
		List<Subscription> list = new ArrayList<>();
		while (in.hasRemaining()) {
			String filter = Wire.readString(in, "a topic filter");
			int qos = Wire.readByte(in, "the requested QoS");
			if ((qos & 0xfc) != 0) {
				throw new MqttProtocolException("The reserved bits of the requested QoS are set (MQTT-3.8.3-4)");
			}
			list.add(new Subscription(filter, qos));
		}
		return new SubscribePacket(id, list);
	}

	private MqttPacket decodeSubAck(ByteBuffer in) throws MqttProtocolException {
		int id = Wire.readShort(in, "the packet identifier");
		List<Integer> codes = new ArrayList<>();
		while (in.hasRemaining()) {
			codes.add(in.get() & 0xff);
		}
		return new SubAckPacket(id, codes);
	}

	private MqttPacket decodeUnsubscribe(ByteBuffer in) throws MqttProtocolException {
		int id = Wire.readShort(in, "the packet identifier");
		List<String> filters = new ArrayList<>();
		while (in.hasRemaining()) {
			filters.add(Wire.readString(in, "a topic filter"));
		}
		return new UnsubscribePacket(id, filters);
	}
}
