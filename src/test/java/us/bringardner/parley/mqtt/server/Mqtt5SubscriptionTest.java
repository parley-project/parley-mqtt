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
import us.bringardner.parley.mqtt.packet.ConnectPacket;
import us.bringardner.parley.mqtt.packet.DisconnectPacket;
import us.bringardner.parley.mqtt.packet.MqttPacket;
import us.bringardner.parley.mqtt.packet.MqttProperties;
import us.bringardner.parley.mqtt.packet.PubAckPacket;
import us.bringardner.parley.mqtt.packet.PublishPacket;
import us.bringardner.parley.mqtt.packet.SubAckPacket;
import us.bringardner.parley.mqtt.packet.SubscribePacket;
import us.bringardner.parley.mqtt.packet.Subscription;

/**
 * MQTT 5.0 subscription options, subscription identifiers and shared subscriptions, on real sockets.
 *
 * @author Tony Bringardner
 */
class Mqtt5SubscriptionTest {

	private final List<MqttServer> servers = new ArrayList<>();
	private final List<MqttTestClient> clients = new ArrayList<>();

	private MqttServer start() throws IOException {
		FileSource root = new MemoryFileSourceFactory().createFileSource("/mqtt5s-test-" + System.nanoTime());
		root.mkdirs();
		MqttServer s = new MqttServer();
		s.setPort(0);
		s.setDataStore(root);
		s.setAllowAnonymous(true);
		servers.add(s);
		s.startAndWait(15000);
		return s;
	}

	private MqttTestClient connect(MqttServer s, String id, boolean clean) throws IOException {
		MqttTestClient c = new MqttTestClient(s.getLocalPort());
		clients.add(c);
		ConnectPacket.Builder b = ConnectPacket.builder().protocolLevel(5).clientId(id).cleanSession(clean).keepAliveSeconds(0);
		if (!clean) {
			b.properties(MqttProperties.builder().sessionExpiryInterval(300).build());
		}
		c.connect(b.build());
		return c;
	}

	private MqttTestClient connect(MqttServer s, String id) throws IOException {
		return connect(s, id, true);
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

	private static List<Integer> subscribe(MqttTestClient c, int packetId, MqttProperties props, Subscription... subs) throws IOException {
		c.send(new SubscribePacket(packetId, List.of(subs), props));
		return ((SubAckPacket) c.read()).getReturnCodes();
	}

	private static PublishPacket publish(int qos, int id, boolean retain, String topic, String payload) {
		return new PublishPacket(false, qos, retain, topic, id, payload.getBytes(StandardCharsets.UTF_8), MqttProperties.EMPTY);
	}

	private static String text(MqttPacket p) {
		return new String(((PublishPacket) p).getPayloadBytes(), StandardCharsets.UTF_8);
	}

	// ------------------------------------------------------------------ options

	@Test
	void noLocalKeepsAClientsOwnMessagesFromIt() throws Exception {
		MqttServer s = start();
		MqttTestClient a = connect(s, "a");
		MqttTestClient b = connect(s, "b");
		subscribe(a, 1, MqttProperties.EMPTY, new Subscription("n/#", 0, true, false, 0));
		subscribe(b, 1, MqttProperties.EMPTY, new Subscription("n/#", 0));
		a.send(publish(0, 0, false, "n/x", "mine"));
		assertEquals("mine", text(b.read()));
		b.send(publish(0, 0, false, "n/x", "yours"));
		assertEquals("yours", text(a.read()), "only the message of another client");
		assertNull(a.readOrNull(300));
	}

	@Test
	void retainAsPublishedKeepsTheRetainFlag() throws Exception {
		MqttServer s = start();
		MqttTestClient keep = connect(s, "keep");
		MqttTestClient plain = connect(s, "plain");
		subscribe(keep, 1, MqttProperties.EMPTY, new Subscription("r/#", 1, false, true, 0));
		subscribe(plain, 1, MqttProperties.EMPTY, new Subscription("r/#", 1));
		MqttTestClient pub = connect(s, "pub");
		pub.send(publish(1, 1, true, "r/x", "m"));
		assertTrue(pub.read() instanceof PubAckPacket);
		PublishPacket k = (PublishPacket) keep.read();
		PublishPacket p = (PublishPacket) plain.read();
		assertTrue(k.isRetain());
		assertFalse(p.isRetain());
	}

	@Test
	void retainHandlingDecidesWhenRetainedMessagesAreSent() throws Exception {
		MqttServer s = start();
		MqttTestClient pub = connect(s, "pub");
		pub.send(publish(0, 0, true, "h/x", "old"));
		Thread.sleep(200);

		// 2: never
		MqttTestClient never = connect(s, "never");
		subscribe(never, 1, MqttProperties.EMPTY, new Subscription("h/#", 0, false, false, 2));
		assertNull(never.readOrNull(400));

		// 1: only for a new subscription
		MqttTestClient once = connect(s, "once");
		subscribe(once, 1, MqttProperties.EMPTY, new Subscription("h/#", 0, false, false, 1));
		assertEquals("old", text(once.read()));
		subscribe(once, 2, MqttProperties.EMPTY, new Subscription("h/#", 0, false, false, 1));
		assertNull(once.readOrNull(400), "the subscription already existed");

		// 0: every time
		MqttTestClient always = connect(s, "always");
		subscribe(always, 1, MqttProperties.EMPTY, new Subscription("h/#", 0));
		assertEquals("old", text(always.read()));
		subscribe(always, 2, MqttProperties.EMPTY, new Subscription("h/#", 0));
		assertEquals("old", text(always.read()));
	}

	// ------------------------------------------------------------------ identifiers

	@Test
	void aMessageCarriesTheIdentifiersOfEveryMatchingSubscriptionInOneCopy() throws Exception {
		MqttServer s = start();
		MqttTestClient sub = connect(s, "sub");
		MqttProperties five = MqttProperties.builder().subscriptionIdentifier(5).build();
		MqttProperties seven = MqttProperties.builder().subscriptionIdentifier(7).build();
		assertEquals(List.of(1), subscribe(sub, 1, five, new Subscription("i/#", 1)));
		assertEquals(List.of(0), subscribe(sub, 2, seven, new Subscription("i/b", 0)));
		MqttTestClient pub = connect(s, "pub");
		pub.send(publish(1, 1, false, "i/b", "both"));
		pub.read();
		PublishPacket got = (PublishPacket) sub.read();
		assertEquals(List.of(5, 7), got.getProperties().getSubscriptionIdentifiers());
		assertNull(sub.readOrNull(300), "one copy");
		pub.send(publish(0, 0, false, "i/c", "one"));
		assertEquals(List.of(5), ((PublishPacket) sub.read()).getProperties().getSubscriptionIdentifiers());
	}

	@Test
	void aQueuedMessageStillCarriesTheIdentifierWhenTheClientComesBack() throws Exception {
		MqttServer s = start();
		MqttTestClient sub = connect(s, "away", false);
		subscribe(sub, 1, MqttProperties.builder().subscriptionIdentifier(9).build(), new Subscription("q/#", 1));
		sub.send(new DisconnectPacket());
		Thread.sleep(200);
		MqttTestClient pub = connect(s, "pub");
		pub.send(publish(1, 1, false, "q/x", "waiting"));
		pub.read();
		MqttTestClient back = connect(s, "away", false);
		PublishPacket got = (PublishPacket) back.read();
		assertEquals(List.of(9), got.getProperties().getSubscriptionIdentifiers());
	}

	@Test
	void identifiersAreNotSentToVersion4Clients() throws Exception {
		MqttServer s = start();
		MqttTestClient old = new MqttTestClient(s.getLocalPort());
		clients.add(old);
		old.connect(ConnectPacket.builder().clientId("old").cleanSession(true).keepAliveSeconds(0).build());
		old.send(new SubscribePacket(1, List.of(new Subscription("v/#", 0))));
		old.read();
		MqttTestClient pub = connect(s, "pub");
		pub.send(publish(0, 0, false, "v/x", "m"));
		assertEquals(MqttProperties.EMPTY, ((PublishPacket) old.read()).getProperties());
	}

	// ------------------------------------------------------------------ shared subscriptions

	@Test
	void aSharedSubscriptionGivesEachMessageToOneMemberAndTakesTurns() throws Exception {
		MqttServer s = start();
		MqttTestClient a = connect(s, "wa");
		MqttTestClient b = connect(s, "wb");
		MqttTestClient all = connect(s, "all");
		assertEquals(List.of(0), subscribe(a, 1, MqttProperties.EMPTY, new Subscription("$share/g/w/#", 0)));
		assertEquals(List.of(0), subscribe(b, 1, MqttProperties.EMPTY, new Subscription("$share/g/w/#", 0)));
		subscribe(all, 1, MqttProperties.EMPTY, new Subscription("w/#", 0));
		MqttTestClient pub = connect(s, "pub");
		for (int i = 0; i < 6; i++) {
			pub.send(publish(0, 0, false, "w/x", "m" + i));
		}
		int gotA = 0;
		int gotB = 0;
		for (int i = 0; i < 6; i++) {
			assertNotNull(all.readOrNull(2000));
		}
		while (a.readOrNull(300) != null) {
			gotA++;
		}
		while (b.readOrNull(300) != null) {
			gotB++;
		}
		assertEquals(3, gotA);
		assertEquals(3, gotB);
	}

	@Test
	void aMemberThatIsGoneIsSkipped() throws Exception {
		MqttServer s = start();
		MqttTestClient a = connect(s, "sa");
		MqttTestClient b = connect(s, "sb");
		subscribe(a, 1, MqttProperties.EMPTY, new Subscription("$share/g/s/#", 0));
		subscribe(b, 1, MqttProperties.EMPTY, new Subscription("$share/g/s/#", 0));
		b.send(new DisconnectPacket());
		Thread.sleep(300);
		MqttTestClient pub = connect(s, "pub");
		for (int i = 0; i < 4; i++) {
			pub.send(publish(0, 0, false, "s/x", "m" + i));
		}
		for (int i = 0; i < 4; i++) {
			assertNotNull(a.readOrNull(2000), "message " + i);
		}
	}

	@Test
	void anAwayMemberWithASessionGetsTheMessageWhenAllAreAway() throws Exception {
		MqttServer s = start();
		MqttTestClient a = connect(s, "pa", false);
		subscribe(a, 1, MqttProperties.EMPTY, new Subscription("$share/g/p/#", 1));
		a.send(new DisconnectPacket());
		Thread.sleep(200);
		MqttTestClient pub = connect(s, "pub");
		pub.send(publish(1, 1, false, "p/x", "kept"));
		pub.read();
		MqttTestClient back = connect(s, "pa", false);
		assertEquals("kept", text(back.read()));
	}

	@Test
	void noLocalOnASharedSubscriptionIsAProtocolError() throws Exception {
		MqttServer s = start();
		MqttTestClient a = connect(s, "bad");
		a.send(new SubscribePacket(1, List.of(new Subscription("$share/g/x", 0, true, false, 0))));
		MqttPacket p = a.read();
		assertTrue(p instanceof DisconnectPacket);
		assertEquals(0x82, p.getReasonCode());
	}

	@Test
	void aSharedSubscriptionGetsNoRetainedMessages() throws Exception {
		MqttServer s = start();
		MqttTestClient pub = connect(s, "pub");
		pub.send(publish(0, 0, true, "z/x", "old"));
		Thread.sleep(200);
		MqttTestClient a = connect(s, "za");
		subscribe(a, 1, MqttProperties.EMPTY, new Subscription("$share/g/z/#", 0));
		assertNull(a.readOrNull(400));
	}

	@Test
	void aBadShareFilterIsRefused() throws Exception {
		MqttServer s = start();
		MqttTestClient a = connect(s, "bs");
		assertEquals(List.of(0x8F, 0x8F), subscribe(a, 1, MqttProperties.EMPTY, new Subscription("$share/g", 0), new Subscription("$share//x", 0)));
	}

	@Test
	void unsubscribingLeavesTheGroup() throws Exception {
		MqttServer s = start();
		MqttTestClient a = connect(s, "ua");
		MqttTestClient b = connect(s, "ub");
		subscribe(a, 1, MqttProperties.EMPTY, new Subscription("$share/g/u/#", 0));
		subscribe(b, 1, MqttProperties.EMPTY, new Subscription("$share/g/u/#", 0));
		a.send(new us.bringardner.parley.mqtt.packet.UnsubscribePacket(2, List.of("$share/g/u/#")));
		assertEquals(0, ((us.bringardner.parley.mqtt.packet.UnsubAckPacket) a.read()).getReasonCodes().get(0));
		MqttTestClient pub = connect(s, "pub");
		for (int i = 0; i < 3; i++) {
			pub.send(publish(0, 0, false, "u/x", "m" + i));
		}
		for (int i = 0; i < 3; i++) {
			assertNotNull(b.readOrNull(2000));
		}
		assertNull(a.readOrNull(300));
	}
}
