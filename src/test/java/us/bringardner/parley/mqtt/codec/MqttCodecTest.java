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

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Collections;

import org.junit.jupiter.api.Test;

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
 * Round trips of every packet type, byte-exact examples, and the rules of MQTT 3.1.1 that a
 * single packet can break.
 *
 * @author Tony Bringardner
 */
class MqttCodecTest {

	private final MqttEncoder encoder = new MqttEncoder();
	private final MqttDecoder decoder = new MqttDecoder();

	private static byte[] bytes(int... v) {
		byte[] ret = new byte[v.length];
		for (int i = 0; i < v.length; i++) {
			ret[i] = (byte) v[i];
		}
		return ret;
	}

	private static byte[] array(ByteBuffer b) {
		byte[] ret = new byte[b.remaining()];
		b.get(ret);
		return ret;
	}

	private byte[] encode(MqttPacket p) {
		return array(encoder.encode(p));
	}

	private MqttPacket decode(byte[] b) throws MqttProtocolException {
		ByteBuffer in = ByteBuffer.wrap(b);
		MqttPacket ret = decoder.decode(in);
		assertFalse(in.hasRemaining(), "decode must use the whole frame");
		return ret;
	}

	private MqttProtocolException refused(int... v) {
		return assertThrows(MqttProtocolException.class, () -> decode(bytes(v)));
	}

	/** Encode, check the bytes, decode, and check that the second encoding is the same */
	private MqttPacket roundTrip(MqttPacket p, byte[] expected) throws MqttProtocolException {
		byte[] wire = encode(p);
		if (expected != null) {
			assertArrayEquals(expected, wire);
		}
		MqttPacket back = decode(wire);
		assertEquals(p.getType(), back.getType());
		assertArrayEquals(wire, encode(back));
		return back;
	}

	@Test
	void connectMinimal() throws Exception {
		// 3.1.1 section 3.1: protocol name MQTT, level 4, clean session, keep alive 60, empty client id
		ConnectPacket p = ConnectPacket.builder().keepAliveSeconds(60).build();
		ConnectPacket back = (ConnectPacket) roundTrip(p, bytes(0x10, 0x0c, 0, 4, 'M', 'Q', 'T', 'T', 4, 2, 0, 60, 0, 0));
		assertEquals(4, back.getProtocolLevel());
		assertTrue(back.isCleanSession());
		assertEquals(60, back.getKeepAliveSeconds());
		assertEquals("", back.getClientId());
		assertFalse(back.hasWill());
		assertNull(back.getUserName());
		assertNull(back.getPassword());
	}

	@Test
	void connectFull() throws Exception {
		ConnectPacket p = ConnectPacket.builder().cleanSession(false).keepAliveSeconds(30).clientId("client-1")
				.will("a/will", new byte[] { 1, 2, 3 }, 2, true).userName("tony").password(new byte[] { 9, 8 }).build();
		ConnectPacket back = (ConnectPacket) roundTrip(p, null);
		assertFalse(back.isCleanSession());
		assertEquals("client-1", back.getClientId());
		assertTrue(back.hasWill());
		assertEquals("a/will", back.getWillTopic());
		assertArrayEquals(new byte[] { 1, 2, 3 }, back.getWillMessage());
		assertEquals(2, back.getWillQos());
		assertTrue(back.isWillRetain());
		assertEquals("tony", back.getUserName());
		assertArrayEquals(new byte[] { 9, 8 }, back.getPassword());
		// connect flags: user, password, will retain, will QoS 2, will, no clean session
		assertEquals(0xf4, encode(p)[9] & 0xff);
	}

	@Test
	void connectRules() {
		// reserved flag, will QoS 3, will QoS or retain without a will, password without user name
		assertTrue(refused(0x10, 0x0c, 0, 4, 'M', 'Q', 'T', 'T', 4, 3, 0, 60, 0, 0).getMessage().contains("MQTT-3.1.2-3"));
		assertTrue(refused(0x10, 0x11, 0, 4, 'M', 'Q', 'T', 'T', 4, 0x1e, 0, 60, 0, 0, 0, 1, 't', 0, 0).getMessage().contains("will QoS is 3"));
		assertTrue(refused(0x10, 0x0c, 0, 4, 'M', 'Q', 'T', 'T', 4, 0x0a, 0, 60, 0, 0).getMessage().contains("will QoS"));
		assertTrue(refused(0x10, 0x0c, 0, 4, 'M', 'Q', 'T', 'T', 4, 0x22, 0, 60, 0, 0).getMessage().contains("will QoS"));
		assertTrue(refused(0x10, 0x0c, 0, 4, 'M', 'Q', 'T', 'T', 4, 0x42, 0, 60, 0, 0).getMessage().contains("MQTT-3.1.2-22"));
		// the protocol name
		assertTrue(refused(0x10, 0x0c, 0, 4, 'M', 'Q', 'T', 'X', 4, 2, 0, 60, 0, 0).getMessage().contains("MQTT-3.1.2-1"));
		// MQIsdp (3.1) is not 3.1.1
		refused(0x10, 0x0e, 0, 6, 'M', 'Q', 'I', 's', 'd', 'p', 3, 2, 0, 60, 0, 0);
	}

	@Test
	void connectBuilderRules() {
		assertThrows(IllegalArgumentException.class, () -> ConnectPacket.builder().password(new byte[1]).build());
		assertThrows(IllegalArgumentException.class, () -> ConnectPacket.builder().will(null, null, 1, false).build());
		assertThrows(IllegalArgumentException.class, () -> ConnectPacket.builder().will("t", null, 3, false).build());
		assertThrows(IllegalArgumentException.class, () -> ConnectPacket.builder().will("t/#", null, 0, false).build());
		assertThrows(IllegalArgumentException.class, () -> ConnectPacket.builder().keepAliveSeconds(65536).build());
		assertThrows(IllegalArgumentException.class, () -> ConnectPacket.builder().clientId("a\u0000b").build());
	}

	@Test
	void connAck() throws Exception {
		ConnAckPacket back = (ConnAckPacket) roundTrip(new ConnAckPacket(true, ConnectReturnCode.ACCEPTED), bytes(0x20, 2, 1, 0));
		assertTrue(back.isSessionPresent());
		back = (ConnAckPacket) roundTrip(new ConnAckPacket(false, ConnectReturnCode.NOT_AUTHORIZED), bytes(0x20, 2, 0, 5));
		assertEquals(ConnectReturnCode.NOT_AUTHORIZED, back.getReturnCode());
		assertThrows(IllegalArgumentException.class, () -> new ConnAckPacket(true, ConnectReturnCode.NOT_AUTHORIZED));
		refused(0x20, 2, 2, 0); // reserved acknowledge flag
		refused(0x20, 2, 0, 6); // reserved return code
		refused(0x20, 1, 0);
	}

	@Test
	void publishQos0() throws Exception {
		PublishPacket p = new PublishPacket(false, 0, false, "a/b", 0, "hi".getBytes(StandardCharsets.UTF_8));
		PublishPacket back = (PublishPacket) roundTrip(p, bytes(0x30, 7, 0, 3, 'a', '/', 'b', 'h', 'i'));
		assertEquals("a/b", back.getTopicName());
		assertEquals(0, back.getPacketId());
		assertEquals("hi", new String(back.getPayloadBytes(), StandardCharsets.UTF_8));
		assertEquals(2, back.getPayloadLength());
		assertTrue(back.getPayload().isReadOnly());
	}

	@Test
	void publishQos1And2WithFlags() throws Exception {
		PublishPacket p = new PublishPacket(true, 1, true, "t", 10, new byte[0]);
		PublishPacket back = (PublishPacket) roundTrip(p, bytes(0x3b, 5, 0, 1, 't', 0, 10));
		assertTrue(back.isDup());
		assertTrue(back.isRetain());
		assertEquals(10, back.getPacketId());
		back = (PublishPacket) roundTrip(new PublishPacket(false, 2, false, "t", 65535, new byte[] { 7 }), bytes(0x34, 6, 0, 1, 't', 0xff, 0xff, 7));
		assertEquals(2, back.getQos());
	}

	@Test
	void publishRules() {
		refused(0x36, 5, 0, 1, 't', 0, 1); // QoS 3
		assertTrue(refused(0x38, 3, 0, 1, 't').getMessage().contains("duplicate")); // dup with QoS 0
		refused(0x32, 5, 0, 1, 't', 0, 0); // packet identifier 0
		refused(0x30, 3, 0, 1, '+'); // wildcard in a topic name
		refused(0x30, 3, 0, 1, '#');
		refused(0x30, 2, 0, 0); // empty topic name
		refused(0x32, 4, 0, 1, 't', 0); // ends inside the packet identifier
		assertThrows(IllegalArgumentException.class, () -> new PublishPacket(false, 1, false, "t", 0, null));
		assertThrows(IllegalArgumentException.class, () -> new PublishPacket(false, 3, false, "t", 1, null));
	}

	@Test
	void acknowledgements() throws Exception {
		assertEquals(0x1234, roundTrip(new PubAckPacket(0x1234), bytes(0x40, 2, 0x12, 0x34)).getPacketId());
		assertEquals(1, roundTrip(new PubRecPacket(1), bytes(0x50, 2, 0, 1)).getPacketId());
		assertEquals(2, roundTrip(new PubRelPacket(2), bytes(0x62, 2, 0, 2)).getPacketId());
		assertEquals(3, roundTrip(new PubCompPacket(3), bytes(0x70, 2, 0, 3)).getPacketId());
		assertEquals(4, roundTrip(new UnsubAckPacket(4), bytes(0xb0, 2, 0, 4)).getPacketId());
		refused(0x60, 2, 0, 2); // PUBREL needs the flags 0010
		refused(0x42, 2, 0, 1); // PUBACK needs the flags 0000
		refused(0x40, 2, 0, 0); // identifier 0
		refused(0x40, 3, 0, 1, 0); // too long
		refused(0x40, 1, 0); // too short
		assertThrows(IllegalArgumentException.class, () -> new PubAckPacket(0));
		assertThrows(IllegalArgumentException.class, () -> new PubAckPacket(65536));
	}

	@Test
	void subscribe() throws Exception {
		SubscribePacket p = new SubscribePacket(10, Arrays.asList(new Subscription("a/+", 1), new Subscription("#", 0)));
		SubscribePacket back = (SubscribePacket) roundTrip(p, bytes(0x82, 12, 0, 10, 0, 3, 'a', '/', '+', 1, 0, 1, '#', 0));
		assertEquals(Arrays.asList(new Subscription("a/+", 1), new Subscription("#", 0)), back.getSubscriptions());
		assertThrows(UnsupportedOperationException.class, () -> back.getSubscriptions().clear());
		refused(0x80, 6, 0, 1, 0, 1, 't', 0); // needs the flags 0010
		refused(0x82, 2, 0, 1); // no filter (MQTT-3.8.3-3)
		refused(0x82, 6, 0, 1, 0, 1, 't', 3); // requested QoS 3
		refused(0x82, 6, 0, 1, 0, 1, 't', 4); // reserved bits
		refused(0x82, 5, 0, 1, 0, 1, 't'); // no requested QoS
		refused(0x82, 6, 0, 1, 0, 1, '#', 0, 0); // trailing byte
		refused(0x82, 7, 0, 1, 0, 2, 'a', '#', 0); // # not alone
		refused(0x82, 7, 0, 1, 0, 2, 'a', '+', 0); // + not a whole level
		refused(0x82, 7, 0, 1, 0, 2, '#', '/', 0); // # not last
		assertThrows(IllegalArgumentException.class, () -> new SubscribePacket(1, Collections.emptyList()));
	}

	@Test
	void subAck() throws Exception {
		SubAckPacket back = (SubAckPacket) roundTrip(new SubAckPacket(10, Arrays.asList(0, 1, 2, 0x80)), bytes(0x90, 6, 0, 10, 0, 1, 2, 0x80));
		assertEquals(Arrays.asList(0, 1, 2, 0x80), back.getReturnCodes());
		refused(0x90, 3, 0, 1, 3);
		refused(0x90, 2, 0, 1);
		assertThrows(IllegalArgumentException.class, () -> new SubAckPacket(1, Arrays.asList(0x81)));
	}

	@Test
	void unsubscribe() throws Exception {
		UnsubscribePacket back = (UnsubscribePacket) roundTrip(new UnsubscribePacket(7, Arrays.asList("a/b", "c")), bytes(0xa2, 10, 0, 7, 0, 3, 'a', '/', 'b', 0, 1, 'c'));
		assertEquals(Arrays.asList("a/b", "c"), back.getTopicFilters());
		refused(0xa2, 2, 0, 1);
		refused(0xa0, 5, 0, 1, 0, 1, 'a');
	}

	@Test
	void noFieldPackets() throws Exception {
		assertEquals(MqttPacketType.PINGREQ, roundTrip(new PingReqPacket(), bytes(0xc0, 0)).getType());
		assertEquals(MqttPacketType.PINGRESP, roundTrip(new PingRespPacket(), bytes(0xd0, 0)).getType());
		assertEquals(MqttPacketType.DISCONNECT, roundTrip(new DisconnectPacket(), bytes(0xe0, 0)).getType());
		refused(0xc0, 1, 0);
		refused(0xe1, 0);
	}

	@Test
	void frameRules() {
		refused(0x00, 0); // reserved type 0
		refused(0xf0, 0); // reserved type 15
		refused(0x20, 2, 0); // remaining length longer than the bytes
		refused(0x20, 1, 0, 0); // shorter
		refused(0x30, 0x80); // the remaining length ends in the input
		refused(0x30, 0x80, 0x80, 0x80, 0x80, 1); // five bytes of length
		assertThrows(MqttProtocolException.class, () -> decoder.decode(ByteBuffer.allocate(0)));
	}

	@Test
	void strings() throws Exception {
		String topic = "caf\u00e9/\u65e5\u672c/\ud83d\ude00";
		PublishPacket back = (PublishPacket) roundTrip(new PublishPacket(false, 0, false, topic, 0, null), null);
		assertEquals(topic, back.getTopicName());
		refused(0x30, 4, 0, 2, 0xc3, 0x28); // not UTF-8
		refused(0x30, 5, 0, 3, 0xed, 0xa0, 0x80); // a surrogate (MQTT-1.5.3-1)
		refused(0x30, 5, 0, 3, 'a', 0, 'b'); // U+0000 (MQTT-1.5.3-2)
		refused(0x30, 6, 0, 3, 0xc0, 0x80, 'a'); // overlong
		assertThrows(IllegalArgumentException.class, () -> new PublishPacket(false, 0, false, "a\ud800", 0, null));
		StringBuilder big = new StringBuilder();
		for (int i = 0; i < 65536; i++) {
			big.append('a');
		}
		assertThrows(IllegalArgumentException.class, () -> new PublishPacket(false, 0, false, big.toString(), 0, null));
	}

	@Test
	void largePacketLengthBytes() throws Exception {
		// The remaining length boundaries of 3.1.1 table 2.4
		for (int size : new int[] { 0, 1, 120, 121, 16370, 16371, 2097140, 2097141 }) {
			byte[] payload = new byte[size];
			Arrays.fill(payload, (byte) 7);
			PublishPacket back = (PublishPacket) roundTrip(new PublishPacket(false, 0, false, "t", 0, payload), null);
			assertEquals(size, back.getPayloadLength());
			int total = encode(back).length;
			int expectedLengthBytes = size + 3 < 128 ? 1 : size + 3 < 16384 ? 2 : size + 3 < 2097152 ? 3 : 4;
			assertEquals(1 + expectedLengthBytes + size + 3, total, "size " + size);
		}
	}

	@Test
	void nothingIsSharedWithTheCaller() {
		byte[] will = { 1, 2 };
		ConnectPacket p = ConnectPacket.builder().will("w", will, 0, false).build();
		will[0] = 9;
		assertEquals(1, p.getWillMessage()[0]);
		p.getWillMessage()[0] = 9;
		assertEquals(1, p.getWillMessage()[0]);
	}

	@Test
	void packetTypes() {
		assertEquals(15, MqttPacketType.values().length);
		for (MqttPacketType t : MqttPacketType.values()) {
			assertEquals(t, MqttPacketType.forCode(t.getCode()));
		}
		assertNull(MqttPacketType.forCode(0));
		assertEquals(MqttPacketType.AUTH, MqttPacketType.forCode(15));
		assertNull(MqttPacketType.forCode(16));
	}
}
