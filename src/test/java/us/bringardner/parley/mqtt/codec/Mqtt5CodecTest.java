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
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.ByteArrayOutputStream;
import java.lang.reflect.Method;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.List;

import org.junit.jupiter.api.Test;

import us.bringardner.parley.mqtt.packet.AuthPacket;
import us.bringardner.parley.mqtt.packet.ConnAckPacket;
import us.bringardner.parley.mqtt.packet.ConnectPacket;
import us.bringardner.parley.mqtt.packet.DisconnectPacket;
import us.bringardner.parley.mqtt.packet.MqttPacket;
import us.bringardner.parley.mqtt.packet.MqttPacketType;
import us.bringardner.parley.mqtt.packet.MqttProperties;
import us.bringardner.parley.mqtt.packet.PropertyId;
import us.bringardner.parley.mqtt.packet.PropertyScope;
import us.bringardner.parley.mqtt.packet.PubAckPacket;
import us.bringardner.parley.mqtt.packet.PubRelPacket;
import us.bringardner.parley.mqtt.packet.PublishPacket;
import us.bringardner.parley.mqtt.packet.ReasonCode;
import us.bringardner.parley.mqtt.packet.SubAckPacket;
import us.bringardner.parley.mqtt.packet.SubscribePacket;
import us.bringardner.parley.mqtt.packet.Subscription;
import us.bringardner.parley.mqtt.packet.UnsubAckPacket;
import us.bringardner.parley.mqtt.packet.UnsubscribePacket;

/**
 * MQTT 5.0 packets: the property table, round trips of every packet type with properties and reason codes, and the rules of the
 * specification that a single packet can break.
 *
 * @author Tony Bringardner
 */
class Mqtt5CodecTest {

	private final MqttEncoder enc = new MqttEncoder(5);
	private final MqttDecoder dec = new MqttDecoder(5);

	private MqttPacket roundTrip(MqttPacket p) throws Exception {
		return dec.decode(enc.encode(p));
	}

	private static String capital(String s) {
		return Character.toUpperCase(s.charAt(0)) + s.substring(1);
	}

	private static Object sample(PropertyId id) {
		switch (id.getType()) {
		case BYTE:
			return 1;
		case TWO_BYTE:
			return 7;
		case FOUR_BYTE:
			return 4_000_000_000L;
		case VARIABLE:
			return 300;
		case STRING:
			return "text-" + id.getCamelName();
		case BINARY:
			return new byte[] { 1, 2, 3 };
		default:
			return new MqttProperties.Pair("k", "v");
		}
	}

	@Test
	void everyPropertyHasAWrapperOnTheBuilderAndOnTheProperties() throws Exception {
		assertEquals(27, PropertyId.values().length);
		for (PropertyId id : PropertyId.values()) {
			String name = capital(id.getCamelName());
			boolean getter = false;
			for (Method m : MqttProperties.class.getMethods()) {
				if (m.getName().equals("get" + name) || m.getName().equals("get" + name + "s") || m.getName().equals("get" + name.replaceAll("y$", "ies"))) {
					getter = true;
				}
			}
			assertTrue(getter, "no getter for " + id);
			boolean setter = false;
			for (Method m : MqttProperties.Builder.class.getMethods()) {
				if (m.getName().equals(id.getCamelName())) {
					setter = true;
				}
			}
			assertTrue(setter, "no builder method for " + id);
		}
	}

	@Test
	void everyPropertyRoundTripsInEveryScopeItIsAllowedIn() throws Exception {
		for (PropertyId id : PropertyId.values()) {
			assertFalse(id.getScopes().isEmpty(), id + " has no scope");
			assertEquals(id, PropertyId.forId(id.getId()));
			MqttProperties props = MqttProperties.builder().add(id, sample(id)).build();
			for (PropertyScope scope : PropertyScope.values()) {
				ByteArrayOutputStream out = new ByteArrayOutputStream();
				if (!id.isAllowedIn(scope)) {
					assertThrows(IllegalArgumentException.class, () -> PropertyCodec.encode(out, props, scope), id + " in " + scope);
					continue;
				}
				PropertyCodec.encode(out, props, scope);
				ByteBuffer in = ByteBuffer.wrap(out.toByteArray());
				MqttProperties back = PropertyCodec.decode(in, scope);
				assertEquals(props, back, id + " in " + scope);
				assertFalse(in.hasRemaining());
			}
		}
	}

	@Test
	void aPropertyNotAllowedOnAPacketIsAProtocolError() {
		ByteArrayOutputStream out = new ByteArrayOutputStream();
		PropertyCodec.encode(out, MqttProperties.builder().sessionExpiryInterval(5).build(), PropertyScope.CONNECT);
		assertThrows(MqttProtocolException.class, () -> PropertyCodec.decode(ByteBuffer.wrap(out.toByteArray()), PropertyScope.PUBLISH));
	}

	@Test
	void aRepeatedOnceOnlyPropertyIsAProtocolErrorButUserPropertiesRepeat() throws Exception {
		// session expiry twice, by hand: length 10, (0x11, int) x 2
		byte[] twice = { 10, 0x11, 0, 0, 0, 1, 0x11, 0, 0, 0, 2 };
		assertThrows(MqttProtocolException.class, () -> PropertyCodec.decode(ByteBuffer.wrap(twice), PropertyScope.CONNECT));
		MqttProperties many = MqttProperties.builder().userProperty("a", "1").userProperty("a", "2").build();
		ByteArrayOutputStream out = new ByteArrayOutputStream();
		PropertyCodec.encode(out, many, PropertyScope.PUBLISH);
		MqttProperties back = PropertyCodec.decode(ByteBuffer.wrap(out.toByteArray()), PropertyScope.PUBLISH);
		assertEquals(2, back.getUserProperties().size());
		assertEquals("2", back.getUserProperties().get(1).getValue());
	}

	@Test
	void aBadPropertyBlockIsAProtocolError() {
		// unknown id, length longer than the data, zero subscription identifier, QoS 2 as maximum QoS
		assertThrows(MqttProtocolException.class, () -> PropertyCodec.decode(ByteBuffer.wrap(new byte[] { 2, 0x7f, 0 }), PropertyScope.PUBLISH));
		assertThrows(MqttProtocolException.class, () -> PropertyCodec.decode(ByteBuffer.wrap(new byte[] { 9, 0x01 }), PropertyScope.PUBLISH));
		assertThrows(MqttProtocolException.class, () -> PropertyCodec.decode(ByteBuffer.wrap(new byte[] { 2, 0x0b, 0 }), PropertyScope.PUBLISH));
		assertThrows(MqttProtocolException.class, () -> PropertyCodec.decode(ByteBuffer.wrap(new byte[] { 2, 0x24, 2 }), PropertyScope.CONNACK));
	}

	@Test
	void theBuilderChecksValues() {
		assertThrows(IllegalArgumentException.class, () -> MqttProperties.builder().receiveMaximum(70000));
		assertThrows(IllegalArgumentException.class, () -> MqttProperties.builder().subscriptionIdentifier(0));
		assertThrows(IllegalArgumentException.class, () -> MqttProperties.builder().sessionExpiryInterval(-1));
		assertThrows(IllegalArgumentException.class, () -> MqttProperties.builder().add(PropertyId.CONTENT_TYPE, 5.5).add(PropertyId.CORRELATION_DATA, "x"));
	}

	@Test
	void connectWithPropertiesAndAWillRoundTrips() throws Exception {
		ConnectPacket c = ConnectPacket.builder().protocolLevel(5).cleanSession(false).clientId("c1").keepAliveSeconds(30)
				.properties(MqttProperties.builder().sessionExpiryInterval(3600).receiveMaximum(10).userProperty("who", "me").build())
				.will("w/t", "bye".getBytes(StandardCharsets.UTF_8), 1, true)
				.willProperties(MqttProperties.builder().willDelayInterval(5).contentType("text/plain").build()).userName("u")
				.password(new byte[] { 9 }).build();
		ConnectPacket back = (ConnectPacket) roundTrip(c);
		assertEquals(5, back.getProtocolLevel());
		assertFalse(back.isCleanStart());
		assertEquals(Long.valueOf(3600), back.getProperties().getSessionExpiryInterval());
		assertEquals(Integer.valueOf(10), back.getProperties().getReceiveMaximum());
		assertEquals(Long.valueOf(5), back.getWillProperties().getWillDelayInterval());
		assertEquals("text/plain", back.getWillProperties().getContentType());
		assertEquals("w/t", back.getWillTopic());
		assertArrayEquals(new byte[] { 9 }, back.getPassword());
		// a 3.1.1 decoder reads a 5.0 CONNECT too, because CONNECT says its own level
		assertEquals(5, ((ConnectPacket) new MqttDecoder().decode(enc.encode(c))).getProtocolLevel());
	}

	@Test
	void connectOfVersion4IsUnchanged() throws Exception {
		ConnectPacket c = ConnectPacket.builder().clientId("a").build();
		ConnectPacket back = (ConnectPacket) new MqttDecoder().decode(new MqttEncoder().encode(c));
		assertEquals(4, back.getProtocolLevel());
		assertTrue(back.getProperties().isEmpty());
	}

	@Test
	void connAckCarriesAReasonCodeAndProperties() throws Exception {
		MqttProperties p = MqttProperties.builder().assignedClientIdentifier("auto-1").sharedSubscriptionAvailable(false)
				.maximumQos(1).serverKeepAlive(20).build();
		ConnAckPacket back = (ConnAckPacket) roundTrip(new ConnAckPacket(false, 0, p));
		assertEquals(0, back.getReasonCode());
		assertEquals("auto-1", back.getProperties().getAssignedClientIdentifier());
		assertEquals(Boolean.FALSE, back.getProperties().getSharedSubscriptionAvailable());
		ConnAckPacket refused = (ConnAckPacket) roundTrip(new ConnAckPacket(false, ReasonCode.NOT_AUTHORIZED.getCode(), MqttProperties.EMPTY));
		assertEquals(0x87, refused.getReasonCode());
		assertThrows(IllegalArgumentException.class, () -> new ConnAckPacket(true, 0x87, MqttProperties.EMPTY));
		assertThrows(IllegalArgumentException.class, () -> new ConnAckPacket(false, 0x01, MqttProperties.EMPTY));
	}

	@Test
	void publishCarriesProperties() throws Exception {
		MqttProperties p = MqttProperties.builder().payloadFormatIndicator(1).messageExpiryInterval(60).contentType("a/b")
				.responseTopic("r/t").correlationData(new byte[] { 5, 6 }).userProperty("k", "v").subscriptionIdentifier(3)
				.subscriptionIdentifier(300).build();
		PublishPacket back = (PublishPacket) roundTrip(new PublishPacket(false, 1, true, "a/b", 7, new byte[] { 1 }, p));
		assertEquals(p, back.getProperties());
		assertEquals(List.of(3, 300), back.getProperties().getSubscriptionIdentifiers());
		assertEquals(7, back.getPacketId());
		// an alias with an empty topic name
		PublishPacket alias = (PublishPacket) roundTrip(
				new PublishPacket(false, 0, false, "", 0, new byte[0], MqttProperties.builder().topicAlias(2).build()));
		assertEquals("", alias.getTopicName());
		assertThrows(IllegalArgumentException.class, () -> new PublishPacket(false, 0, false, "", 0, new byte[0]));
	}

	@Test
	void acknowledgementsKeepTheShortFormWhenTheyCan() throws Exception {
		assertEquals(4, enc.encode(new PubAckPacket(5)).remaining());
		assertEquals(5, enc.encode(new PubAckPacket(5, 0x10, MqttProperties.EMPTY)).remaining());
		PubAckPacket a = (PubAckPacket) roundTrip(new PubAckPacket(5, 0x10, MqttProperties.builder().reasonString("nobody").build()));
		assertEquals(0x10, a.getReasonCode());
		assertEquals("nobody", a.getProperties().getReasonString());
		PubRelPacket r = (PubRelPacket) roundTrip(new PubRelPacket(9, 0x92, MqttProperties.EMPTY));
		assertEquals(0x92, r.getReasonCode());
		// the short form decodes as success
		assertEquals(0, ((PubAckPacket) dec.decode(enc.encode(new PubAckPacket(5)))).getReasonCode());
	}

	@Test
	void aReasonCodeNotAllowedOnAPacketIsRefusedWhenDecoded() {
		// PUBACK with the reason code 0x92 (packet identifier not found, only for PUBREL/PUBCOMP)
		byte[] bytes = { 0x40, 3, 0, 5, (byte) 0x92 };
		assertThrows(MqttProtocolException.class, () -> dec.decode(ByteBuffer.wrap(bytes)));
	}

	@Test
	void subscribeCarriesOptionsAndProperties() throws Exception {
		SubscribePacket s = new SubscribePacket(3,
				List.of(new Subscription("a/#", 2, true, true, 2), new Subscription("b", 0)),
				MqttProperties.builder().subscriptionIdentifier(11).userProperty("x", "y").build());
		SubscribePacket back = (SubscribePacket) roundTrip(s);
		assertEquals(s.getSubscriptions(), back.getSubscriptions());
		assertTrue(back.getSubscriptions().get(0).isNoLocal());
		assertEquals(2, back.getSubscriptions().get(0).getRetainHandling());
		assertEquals(Integer.valueOf(11), back.getProperties().getSubscriptionIdentifier());
		// reserved bits and retain handling 3
		byte[] bad1 = { (byte) 0x82, 7, 0, 1, 0, 0, 1, 'a', (byte) 0x40 };
		assertThrows(MqttProtocolException.class, () -> dec.decode(ByteBuffer.wrap(bad1)));
		byte[] bad2 = { (byte) 0x82, 7, 0, 1, 0, 0, 1, 'a', 0x30 };
		assertThrows(MqttProtocolException.class, () -> dec.decode(ByteBuffer.wrap(bad2)));
	}

	@Test
	void subAckAndUnsubAckCarryReasonCodes() throws Exception {
		SubAckPacket sa = (SubAckPacket) roundTrip(new SubAckPacket(3, List.of(0, 1, 0x9E, 0xA2, 0x8F), MqttProperties.EMPTY));
		assertEquals(List.of(0, 1, 0x9E, 0xA2, 0x8F), sa.getReturnCodes());
		UnsubAckPacket ua = (UnsubAckPacket) roundTrip(new UnsubAckPacket(4, List.of(0, 0x11), MqttProperties.builder().reasonString("r").build()));
		assertEquals(List.of(0, 0x11), ua.getReasonCodes());
		assertEquals("r", ua.getProperties().getReasonString());
		// 3.1.1 UNSUBACK has no codes
		assertEquals(4, new MqttEncoder().encode(new UnsubAckPacket(4)).remaining());
		assertThrows(IllegalArgumentException.class, () -> new UnsubAckPacket(4, List.of(2), MqttProperties.EMPTY));
		UnsubscribePacket u = (UnsubscribePacket) roundTrip(
				new UnsubscribePacket(5, List.of("a", "b/+"), MqttProperties.builder().userProperty("p", "q").build()));
		assertEquals(List.of("a", "b/+"), u.getTopicFilters());
		assertEquals(1, u.getProperties().getUserProperties().size());
	}

	@Test
	void authCarriesAReasonAndTheMethodAndData() throws Exception {
		assertEquals(2, enc.encode(new AuthPacket(0, MqttProperties.EMPTY)).remaining(), "success with nothing else is the short form");
		AuthPacket a = (AuthPacket) roundTrip(new AuthPacket(0x18, MqttProperties.builder().authenticationMethod("SCRAM-SHA-256")
				.authenticationData(new byte[] { 1, 2, 3 }).build()));
		assertEquals(0x18, a.getReasonCode());
		assertEquals("SCRAM-SHA-256", a.getProperties().getAuthenticationMethod());
		assertEquals(3, a.getProperties().getAuthenticationData().length);
		assertEquals(MqttPacketType.AUTH, a.getType());
		assertEquals(0, ((AuthPacket) roundTrip(new AuthPacket(0, MqttProperties.EMPTY))).getReasonCode());
		assertEquals(0x19, ((AuthPacket) roundTrip(new AuthPacket(0x19, MqttProperties.EMPTY))).getReasonCode());
		assertThrows(IllegalArgumentException.class, () -> new AuthPacket(0x80, MqttProperties.EMPTY));
		// 3.1.1 has no AUTH
		assertThrows(MqttProtocolException.class, () -> new MqttDecoder().decode(java.nio.ByteBuffer.wrap(new byte[] { (byte) 0xF0, 0 })));
		assertThrows(IllegalArgumentException.class, () -> new MqttEncoder().encode(new AuthPacket(0, MqttProperties.EMPTY)));
	}

	@Test
	void disconnectKeepsTheShortFormAndCarriesAReason() throws Exception {
		assertEquals(2, enc.encode(new DisconnectPacket()).remaining());
		DisconnectPacket d = (DisconnectPacket) roundTrip(
				new DisconnectPacket(0x8E, MqttProperties.builder().reasonString("taken over").serverReference("other").build()));
		assertEquals(0x8E, d.getReasonCode());
		assertEquals("other", d.getProperties().getServerReference());
		assertEquals(MqttPacketType.DISCONNECT, d.getType());
		assertEquals(0x04, ((DisconnectPacket) roundTrip(new DisconnectPacket(0x04, MqttProperties.EMPTY))).getReasonCode());
		assertNotNull(d.toString());
	}

	@Test
	void version4PacketsIgnoreFiveOnlyFields() throws Exception {
		MqttEncoder e4 = new MqttEncoder();
		PublishPacket p = new PublishPacket(false, 0, false, "t", 0, new byte[] { 1 }, MqttProperties.builder().contentType("x").build());
		PublishPacket back = (PublishPacket) new MqttDecoder().decode(e4.encode(p));
		assertTrue(back.getProperties().isEmpty());
	}

	@Test
	void everyReasonCodeIsAllowedInAtLeastOnePacketAndRoundTripsThroughForCode() {
		for (ReasonCode rc : ReasonCode.values()) {
			assertEquals(rc, ReasonCode.forCode(rc.getCode()));
			assertEquals(rc.getCode() >= 0x80, rc.isError());
			if (rc == ReasonCode.CONTINUE_AUTHENTICATION || rc == ReasonCode.RE_AUTHENTICATE) {
				continue; // only in AUTH, which has no packet type yet (A7d)
			}
			boolean any = false;
			for (MqttPacketType t : MqttPacketType.values()) {
				any |= rc.isAllowedIn(t);
			}
			assertTrue(any, rc + " is allowed nowhere");
		}
	}
}
