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
package us.bringardner.parley.mqtt.server;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import us.bringardner.parley.files.FileSource;
import us.bringardner.parley.files.memory.MemoryFileSourceFactory;
import us.bringardner.parley.mqtt.MqttServer;
import us.bringardner.parley.mqtt.packet.ConnAckPacket;
import us.bringardner.parley.mqtt.packet.ConnectPacket;
import us.bringardner.parley.mqtt.packet.ConnectReturnCode;
import us.bringardner.parley.mqtt.packet.DisconnectPacket;
import us.bringardner.parley.mqtt.packet.MqttPacket;
import us.bringardner.parley.mqtt.packet.MqttProperties;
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
 * MQTT 5.0 on the server, on real sockets, with the bare client: both versions on one port, properties passed on, reason codes.
 *
 * @author Tony Bringardner
 */
class Mqtt5ServerTest {

	private final List<MqttServer> servers = new ArrayList<>();
	private final List<MqttTestClient> clients = new ArrayList<>();

	private MqttServer newServer() throws IOException {
		FileSource root = new MemoryFileSourceFactory().createFileSource("/mqtt5-test-" + System.nanoTime());
		root.mkdirs();
		MqttServer s = new MqttServer();
		s.setPort(0);
		s.setDataStore(root);
		s.setAllowAnonymous(true);
		servers.add(s);
		return s;
	}

	private MqttServer start() throws IOException {
		MqttServer s = newServer();
		s.startAndWait(15000);
		return s;
	}

	private MqttTestClient client(MqttServer s) throws IOException {
		MqttTestClient c = new MqttTestClient(s.getLocalPort());
		clients.add(c);
		return c;
	}

	@AfterEach
	void cleanUp() throws Exception {
		for (MqttTestClient c : clients) {
			c.close();
		}
		clients.clear();
		for (MqttServer s : servers) {
			if (s.isRunning()) {
				s.stop();
				long end = System.currentTimeMillis() + 15000;
				while (s.isRunning() && System.currentTimeMillis() < end) {
					Thread.sleep(20);
				}
			}
		}
		servers.clear();
	}

	private static ConnectPacket.Builder v5(String id) {
		return ConnectPacket.builder().protocolLevel(5).clientId(id).cleanSession(true).keepAliveSeconds(0);
	}

	private static ConnectPacket.Builder v4(String id) {
		return ConnectPacket.builder().clientId(id).cleanSession(true).keepAliveSeconds(0);
	}

	private MqttTestClient connect5(MqttServer s, String id) throws IOException {
		MqttTestClient c = client(s);
		ConnAckPacket a = c.connect(v5(id).build());
		assertEquals(0, a.getReasonCode());
		return c;
	}

	private MqttTestClient connect4(MqttServer s, String id) throws IOException {
		MqttTestClient c = client(s);
		assertEquals(ConnectReturnCode.ACCEPTED, c.connect(v4(id).build()).getReturnCode());
		return c;
	}

	private static void subscribe(MqttTestClient c, int id, String filter, int qos) throws IOException {
		c.send(new SubscribePacket(id, List.of(new Subscription(filter, qos))));
		SubAckPacket ack = (SubAckPacket) c.read();
		assertEquals(List.of(qos), ack.getReturnCodes());
	}

	private static String text(PublishPacket p) {
		return new String(p.getPayloadBytes(), StandardCharsets.UTF_8);
	}

	private static PublishPacket publish(int qos, int id, String topic, String payload, MqttProperties props) {
		return new PublishPacket(false, qos, false, topic, id, payload.getBytes(StandardCharsets.UTF_8), props);
	}

	private static final MqttProperties PROPS = MqttProperties.builder().contentType("text/plain").responseTopic("reply/to")
			.correlationData(new byte[] { 1, 2 }).userProperty("k", "v").payloadFormatIndicator(1).build();

	// ------------------------------------------------------------------ connecting

	@Test
	void aVersion5ClientConnectsAndTheBrokerSaysWhatItDoesNotDoYet() throws Exception {
		MqttServer s = start();
		ConnAckPacket a = client(s).connect(v5("a").build());
		assertEquals(0, a.getReasonCode());
		assertFalse(a.isSessionPresent());
		assertEquals(Boolean.FALSE, a.getProperties().getSharedSubscriptionAvailable());
		assertEquals(Boolean.FALSE, a.getProperties().getSubscriptionIdentifierAvailable());
		assertNull(a.getProperties().getAssignedClientIdentifier());
	}

	@Test
	void aVersion5ClientWithNoIdGetsOneAndMayKeepASession() throws Exception {
		MqttServer s = start();
		ConnAckPacket a = client(s).connect(v5("").cleanSession(false)
				.properties(MqttProperties.builder().sessionExpiryInterval(60).build()).build());
		assertEquals(0, a.getReasonCode());
		assertNotNull(a.getProperties().getAssignedClientIdentifier());
		assertFalse(a.getProperties().getAssignedClientIdentifier().isEmpty());
		// 3.1.1 still may not do it
		ConnAckPacket b = client(s).connect(v4("").cleanSession(false).build());
		assertEquals(ConnectReturnCode.IDENTIFIER_REJECTED, b.getReturnCode());
	}

	@Test
	void theVersionsAcceptedAreASetting() throws Exception {
		MqttServer only4 = newServer();
		only4.setProtocolVersions("3.1.1");
		only4.startAndWait(15000);
		ConnAckPacket refused = client(only4).connect(v5("a").build());
		assertEquals(0x84, refused.getReasonCode());
		assertEquals(ConnectReturnCode.ACCEPTED, client(only4).connect(v4("b").build()).getReturnCode());

		MqttServer only5 = newServer();
		only5.setProtocolVersions("5.0");
		only5.startAndWait(15000);
		ConnAckPacket refused4 = client(only5).connect(v4("a").build());
		assertEquals(ConnectReturnCode.UNACCEPTABLE_PROTOCOL_VERSION, refused4.getReturnCode());
		assertEquals(0, client(only5).connect(v5("b").build()).getReasonCode());

		MqttServer both = start();
		assertEquals(0, client(both).connect(v5("c").build()).getReasonCode());
		assertThrows(IllegalArgumentException.class, () -> both.setProtocolVersions("6"));
	}

	@Test
	void aRefusedVersion5ConnectGetsAReasonCode() throws Exception {
		MqttServer s = newServer();
		s.setAllowAnonymous(false);
		s.startAndWait(15000);
		ConnAckPacket a = client(s).connect(v5("a").build());
		assertEquals(0x87, a.getReasonCode());
	}

	@Test
	void sessionsOfVersion5EndWithTheConnectionUnlessTheyHaveAnExpiry() throws Exception {
		MqttServer s = start();
		// no Session Expiry Interval: the session ends with the connection, even with Clean Start off
		MqttTestClient a = client(s);
		a.connect(v5("keep").cleanSession(false).build());
		subscribe(a, 1, "t/#", 1);
		a.close();
		Thread.sleep(300);
		ConnAckPacket again = client(s).connect(v5("keep").cleanSession(false).build());
		assertFalse(again.isSessionPresent());

		MqttTestClient b = client(s);
		b.connect(v5("keep2").cleanSession(false).properties(MqttProperties.builder().sessionExpiryInterval(300).build()).build());
		subscribe(b, 1, "t/#", 1);
		b.send(new DisconnectPacket());
		Thread.sleep(300);
		ConnAckPacket back = client(s).connect(v5("keep2").cleanSession(false).properties(MqttProperties.builder().sessionExpiryInterval(300).build()).build());
		assertTrue(back.isSessionPresent());
	}

	// ------------------------------------------------------------------ publishing

	@Test
	void propertiesGoToVersion5SubscribersAndNotToVersion4() throws Exception {
		MqttServer s = start();
		MqttTestClient sub5 = connect5(s, "sub5");
		MqttTestClient sub4 = connect4(s, "sub4");
		subscribe(sub5, 1, "p/#", 0);
		subscribe(sub4, 1, "p/#", 0);
		MqttTestClient pub = connect5(s, "pub");
		pub.send(publish(0, 0, "p/a", "hello", PROPS));
		PublishPacket got5 = (PublishPacket) sub5.read();
		assertEquals("hello", text(got5));
		assertEquals(PROPS, got5.getProperties());
		PublishPacket got4 = (PublishPacket) sub4.read();
		assertEquals("hello", text(got4));
		assertTrue(got4.getProperties().isEmpty());
	}

	@Test
	void propertiesSurviveTheQueueAtQos1AndQos2AndRetain() throws Exception {
		MqttServer s = start();
		MqttTestClient sub = connect5(s, "sub");
		subscribe(sub, 1, "q/#", 2);
		MqttTestClient pub = connect5(s, "pub");
		pub.send(publish(1, 5, "q/one", "one", PROPS));
		assertTrue(pub.read() instanceof PubAckPacket);
		PublishPacket one = (PublishPacket) sub.read();
		assertEquals("one", text(one));
		assertEquals(PROPS, one.getProperties());
		sub.send(new PubAckPacket(one.getPacketId()));

		pub.send(publish(2, 6, "q/two", "two", PROPS));
		assertTrue(pub.read() instanceof PubRecPacket);
		pub.send(new PubRelPacket(6));
		assertTrue(pub.read() instanceof PubCompPacket);
		PublishPacket two = (PublishPacket) sub.read();
		assertEquals("two", text(two));
		assertEquals(PROPS, two.getProperties());
		sub.send(new PubRecPacket(two.getPacketId()));
		assertTrue(sub.read() instanceof PubRelPacket);
		sub.send(new PubCompPacket(two.getPacketId()));

		// retained, delivered to a later subscriber
		pub.send(new PublishPacket(false, 1, true, "q/kept", 7, "kept".getBytes(StandardCharsets.UTF_8), PROPS));
		assertTrue(pub.read() instanceof PubAckPacket);
		sub.read(); // the live copy
		MqttTestClient late = connect5(s, "late");
		late.send(new SubscribePacket(1, List.of(new Subscription("q/kept", 1))));
		assertTrue(late.read() instanceof SubAckPacket);
		PublishPacket kept = (PublishPacket) late.read();
		assertTrue(kept.isRetain());
		assertEquals(PROPS, kept.getProperties());
	}

	@Test
	void aVersion4SubscriberQueuedMessageHasNoProperties() throws Exception {
		MqttServer s = start();
		MqttTestClient sub = connect4(s, "sub4");
		subscribe(sub, 1, "r/#", 1);
		MqttTestClient pub = connect5(s, "pub");
		pub.send(publish(1, 1, "r/x", "x", PROPS));
		pub.read();
		PublishPacket p = (PublishPacket) sub.read();
		assertTrue(p.getProperties().isEmpty());
		assertEquals("x", text(p));
	}

	@Test
	void aQos1PublishWithNoSubscribersIsAnsweredWithAReasonCode() throws Exception {
		MqttServer s = start();
		MqttTestClient pub = connect5(s, "pub");
		pub.send(publish(1, 1, "nobody/here", "x", MqttProperties.EMPTY));
		PubAckPacket a = (PubAckPacket) pub.read();
		assertEquals(0x10, a.getReasonCode());
		MqttTestClient sub = connect5(s, "sub");
		subscribe(sub, 1, "somebody/#", 0);
		pub.send(publish(1, 2, "somebody/here", "x", MqttProperties.EMPTY));
		assertEquals(0, ((PubAckPacket) pub.read()).getReasonCode());
		// version 4 never gets it
		MqttTestClient old = connect4(s, "old");
		old.send(new PublishPacket(false, 1, false, "nobody/here", 1, new byte[0]));
		assertEquals(0, ((PubAckPacket) old.read()).getReasonCode());
	}

	// ------------------------------------------------------------------ subscribing

	@Test
	void subscribeAndUnsubscribeAnswerPerFilter() throws Exception {
		MqttServer s = start();
		MqttTestClient c = connect5(s, "c");
		c.send(new SubscribePacket(1, List.of(new Subscription("a/b", 1), new Subscription("$share/g/a/b", 1), new Subscription("c", 2))));
		SubAckPacket ack = (SubAckPacket) c.read();
		assertEquals(List.of(1, 0x9E, 2), ack.getReturnCodes());
		c.send(new SubscribePacket(2, List.of(new Subscription("d", 0), new Subscription("e", 0)),
				MqttProperties.builder().subscriptionIdentifier(4).build()));
		assertEquals(List.of(0xA1, 0xA1), ((SubAckPacket) c.read()).getReturnCodes());
		c.send(new UnsubscribePacket(3, List.of("a/b", "never/there", "c")));
		UnsubAckPacket un = (UnsubAckPacket) c.read();
		assertEquals(List.of(0, 0x11, 0), un.getReasonCodes());
		// the shared filter is an ordinary filter for version 4
		MqttTestClient old = connect4(s, "old");
		old.send(new SubscribePacket(1, List.of(new Subscription("$share/g/a", 0))));
		assertEquals(List.of(0), ((SubAckPacket) old.read()).getReturnCodes());
	}

	// ------------------------------------------------------------------ disconnecting

	@Test
	void aTopicAliasIsRefusedForNow() throws Exception {
		MqttServer s = start();
		MqttTestClient c = connect5(s, "c");
		c.send(publish(0, 0, "t", "x", MqttProperties.builder().topicAlias(1).build()));
		MqttPacket p = c.read();
		assertTrue(p instanceof DisconnectPacket);
		assertEquals(0x94, p.getReasonCode());
		assertTrue(c.closedWithin(3000));
	}

	@Test
	void aSubscriptionIdentifierInAPublishIsAProtocolError() throws Exception {
		MqttServer s = start();
		MqttTestClient c = connect5(s, "c");
		c.send(publish(0, 0, "t", "x", MqttProperties.builder().subscriptionIdentifier(3).build()));
		assertEquals(0x82, c.read().getReasonCode());
		assertTrue(c.closedWithin(3000));
	}

	@Test
	void aMalformedPacketGetsADisconnectWithAReason() throws Exception {
		MqttServer s = start();
		MqttTestClient c = connect5(s, "c");
		// SUBSCRIBE with a reserved bit set in the subscription options
		c.sendRaw(new byte[] { (byte) 0x82, 7, 0, 1, 0, 0, 1, 'a', (byte) 0x40 });
		MqttPacket p = c.read();
		assertTrue(p instanceof DisconnectPacket);
		assertEquals(0x81, p.getReasonCode());
		assertTrue(c.closedWithin(3000));
	}

	@Test
	void aClientThatConnectsAgainTellsTheOldConnectionItWasTakenOver() throws Exception {
		MqttServer s = start();
		MqttTestClient first = connect5(s, "same");
		MqttTestClient second = connect5(s, "same");
		MqttPacket p = first.read();
		assertTrue(p instanceof DisconnectPacket);
		assertEquals(0x8E, p.getReasonCode());
		assertTrue(first.closedWithin(3000));
		// the new one is working
		second.send(publish(0, 0, "t", "x", MqttProperties.EMPTY));
		assertNull(second.readOrNull(200));
	}

	@Test
	void aSilentVersion5ClientIsToldWhyItWasDisconnected() throws Exception {
		MqttServer s = start();
		MqttTestClient c = client(s);
		c.connect(v5("quiet").keepAliveSeconds(1).build());
		MqttPacket p = c.readOrNull(4000);
		assertNotNull(p, "the broker ended the connection with a DISCONNECT");
		assertEquals(0x8D, p.getReasonCode());
		assertTrue(c.closedWithin(3000));
	}

	// ------------------------------------------------------------------ wills

	@Test
	void theWillOfVersion5CarriesItsProperties() throws Exception {
		MqttServer s = start();
		MqttTestClient watcher = connect5(s, "watcher");
		subscribe(watcher, 1, "will/#", 0);
		MqttTestClient dying = client(s);
		dying.connect(v5("dying").will("will/dying", "gone".getBytes(StandardCharsets.UTF_8), 0, false)
				.willProperties(MqttProperties.builder().contentType("text/plain").userProperty("why", "crash").willDelayInterval(0).build()).build());
		dying.close();
		PublishPacket w = (PublishPacket) watcher.read();
		assertEquals("gone", text(w));
		assertEquals("text/plain", w.getProperties().getContentType());
		assertEquals("crash", w.getProperties().getUserProperties().get(0).getValue());
		assertNull(w.getProperties().getWillDelayInterval());
	}

	@Test
	void disconnectKeepsOrReleasesTheWillByItsReason() throws Exception {
		MqttServer s = start();
		MqttTestClient watcher = connect5(s, "watcher");
		subscribe(watcher, 1, "will/#", 0);
		MqttTestClient quiet = client(s);
		quiet.connect(v5("quiet").will("will/quiet", new byte[] { 1 }, 0, false).build());
		quiet.send(new DisconnectPacket());
		assertNull(watcher.readOrNull(400), "a normal disconnect publishes no will");
		MqttTestClient loud = client(s);
		loud.connect(v5("loud").will("will/loud", new byte[] { 2 }, 0, false).build());
		loud.send(new DisconnectPacket(0x04, MqttProperties.EMPTY));
		PublishPacket w = (PublishPacket) watcher.read();
		assertEquals("will/loud", w.getTopicName());
	}
}
