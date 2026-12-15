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
import us.bringardner.parley.mqtt.packet.ConnAckPacket;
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
 * MQTT 5.0 expiry (session, message, will delay), Receive Maximum, Maximum Packet Size and topic aliases, on real sockets.
 *
 * @author Tony Bringardner
 */
class Mqtt5ExpiryLimitsTest {

	private final List<MqttServer> servers = new ArrayList<>();
	private final List<MqttTestClient> clients = new ArrayList<>();

	private MqttServer start(int aliasMax) throws IOException {
		FileSource root = new MemoryFileSourceFactory().createFileSource("/mqtt5x-test-" + System.nanoTime());
		root.mkdirs();
		MqttServer s = new MqttServer();
		s.setPort(0);
		s.setDataStore(root);
		s.setAllowAnonymous(true);
		s.setTopicAliasMaximum(aliasMax);
		servers.add(s);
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

	private static MqttProperties expiry(long seconds) {
		return MqttProperties.builder().sessionExpiryInterval(seconds).build();
	}

	private static void subscribe(MqttTestClient c, int id, String filter, int qos) throws IOException {
		c.send(new SubscribePacket(id, List.of(new Subscription(filter, qos))));
		SubAckPacket ack = (SubAckPacket) c.read();
		assertEquals(List.of(qos), ack.getReturnCodes());
	}

	private static PublishPacket publish(int qos, int id, String topic, String payload, MqttProperties props) {
		return new PublishPacket(false, qos, false, topic, id, payload.getBytes(StandardCharsets.UTF_8), props);
	}

	private static int reasonOf(MqttPacket p) {
		assertTrue(p instanceof DisconnectPacket, "expected DISCONNECT but got " + p);
		return p.getReasonCode();
	}

	// ------------------------------------------------------------------ session expiry

	@Test
	void theClientsSessionExpiryIsCappedByTheBrokersSetting() throws Exception {
		MqttServer s = start(10);
		// the setting is the maximum: the client asks for much more and is told what it got
		MqttTestClient c = client(s);
		ConnAckPacket a = c.connect(v5("cap").properties(expiry(4000000000L)).build());
		Long granted = a.getProperties().getSessionExpiryInterval();
		assertNotNull(granted);
		assertEquals(s.getSessionExpiry() / 1000, granted.longValue());

		// asking for less is not changed, so the CONNACK has no interval
		MqttTestClient d = client(s);
		ConnAckPacket b = d.connect(v5("small").properties(expiry(30)).build());
		assertNull(b.getProperties().getSessionExpiryInterval());
	}

	@Test
	void anIntervalOfZeroEndsTheSessionWithTheConnection() throws Exception {
		MqttServer s = start(10);
		MqttTestClient a = client(s);
		a.connect(v5("zero").cleanSession(false).properties(expiry(0)).build());
		subscribe(a, 1, "t/#", 1);
		a.close();
		Thread.sleep(300);
		ConnAckPacket again = client(s).connect(v5("zero").cleanSession(false).properties(expiry(0)).build());
		assertEquals(false, again.isSessionPresent());
	}

	@Test
	void disconnectMayLowerTheIntervalToZeroButNotRaiseItFromZero() throws Exception {
		MqttServer s = start(10);
		// 300 -> 0 in DISCONNECT: the session ends
		MqttTestClient a = client(s);
		a.connect(v5("lower").cleanSession(false).properties(expiry(300)).build());
		subscribe(a, 1, "t/#", 1);
		a.send(new DisconnectPacket(0, expiry(0)));
		Thread.sleep(300);
		ConnAckPacket again = client(s).connect(v5("lower").cleanSession(false).properties(expiry(300)).build());
		assertEquals(false, again.isSessionPresent());

		// 0 -> 300 is a protocol error (0x82)
		MqttTestClient b = client(s);
		b.connect(v5("raise").properties(expiry(0)).build());
		b.send(new DisconnectPacket(0, expiry(300)));
		assertEquals(0x82, reasonOf(b.read()));
	}

	// ------------------------------------------------------------------ message expiry

	@Test
	void aQueuedMessageThatExpiresWhileTheSubscriberIsAwayIsNotDelivered() throws Exception {
		MqttServer s = start(10);
		MqttTestClient sub = client(s);
		sub.connect(v5("away").cleanSession(false).properties(expiry(300)).build());
		subscribe(sub, 1, "e/#", 1);
		sub.send(new DisconnectPacket());
		Thread.sleep(200);

		MqttTestClient pub = client(s);
		pub.connect(v5("pub").build());
		pub.send(publish(1, 1, "e/short", "gone", MqttProperties.builder().messageExpiryInterval(1).build()));
		assertTrue(pub.read() instanceof PubAckPacket);
		pub.send(publish(1, 2, "e/long", "kept", MqttProperties.builder().messageExpiryInterval(100).build()));
		assertTrue(pub.read() instanceof PubAckPacket);
		Thread.sleep(1500);

		MqttTestClient back = client(s);
		ConnAckPacket a = back.connect(v5("away").cleanSession(false).properties(expiry(300)).build());
		assertTrue(a.isSessionPresent());
		PublishPacket got = (PublishPacket) back.read();
		assertEquals("e/long", got.getTopicName());
		Long left = got.getProperties().getMessageExpiryInterval();
		assertNotNull(left);
		assertTrue(left > 0 && left <= 100, "seconds left " + left);
		assertNull(back.readOrNull(500));
	}

	@Test
	void anExpiredRetainedMessageIsNotSent() throws Exception {
		MqttServer s = start(10);
		MqttTestClient pub = client(s);
		pub.connect(v5("rp").build());
		pub.send(new PublishPacket(false, 0, true, "r/x", 0, "old".getBytes(StandardCharsets.UTF_8),
				MqttProperties.builder().messageExpiryInterval(1).build()));
		Thread.sleep(1500);
		MqttTestClient sub = client(s);
		sub.connect(v5("rs").build());
		sub.send(new SubscribePacket(1, List.of(new Subscription("r/#", 0))));
		assertTrue(sub.read() instanceof SubAckPacket);
		assertNull(sub.readOrNull(500));
	}

	@Test
	void aVersion4SubscriberAlsoSkipsAnExpiredMessage() throws Exception {
		MqttServer s = start(10);
		MqttTestClient sub = client(s);
		sub.connect(ConnectPacket.builder().clientId("v4away").cleanSession(false).keepAliveSeconds(0).build());
		subscribe(sub, 1, "e/#", 1);
		sub.close();
		Thread.sleep(200);
		MqttTestClient pub = client(s);
		pub.connect(v5("pub4").build());
		pub.send(publish(1, 1, "e/a", "x", MqttProperties.builder().messageExpiryInterval(1).build()));
		assertTrue(pub.read() instanceof PubAckPacket);
		Thread.sleep(1500);
		MqttTestClient back = client(s);
		back.connect(ConnectPacket.builder().clientId("v4away").cleanSession(false).keepAliveSeconds(0).build());
		assertNull(back.readOrNull(500));
	}

	// ------------------------------------------------------------------ will delay

	private ConnectPacket.Builder withWill(String id, long sessionSeconds, long delay) {
		return v5(id).properties(expiry(sessionSeconds)).will("w/" + id, "bye".getBytes(StandardCharsets.UTF_8), 0, false)
				.willProperties(MqttProperties.builder().willDelayInterval(delay).build());
	}

	@Test
	void aDelayedWillIsPublishedAfterTheDelay() throws Exception {
		MqttServer s = start(10);
		MqttTestClient watcher = client(s);
		watcher.connect(v5("watch").build());
		subscribe(watcher, 1, "w/#", 0);
		MqttTestClient c = client(s);
		c.connect(withWill("d1", 60, 1).build());
		c.close();
		assertNull(watcher.readOrNull(300), "the will must wait");
		MqttPacket p = watcher.readOrNull(4000);
		assertNotNull(p);
		assertEquals("w/d1", ((PublishPacket) p).getTopicName());
	}

	@Test
	void aReconnectCancelsADelayedWill() throws Exception {
		MqttServer s = start(10);
		MqttTestClient watcher = client(s);
		watcher.connect(v5("watch2").build());
		subscribe(watcher, 1, "w/#", 0);
		MqttTestClient c = client(s);
		c.connect(withWill("d2", 60, 2).cleanSession(false).build());
		c.close();
		Thread.sleep(300);
		MqttTestClient again = client(s);
		ConnAckPacket a = again.connect(v5("d2").cleanSession(false).properties(expiry(60)).build());
		assertTrue(a.isSessionPresent());
		assertNull(watcher.readOrNull(3000));
	}

	@Test
	void aDelayedWillIsPublishedEarlyWhenTheSessionExpiresFirst() throws Exception {
		MqttServer s = start(10);
		MqttTestClient watcher = client(s);
		watcher.connect(v5("watch3").build());
		subscribe(watcher, 1, "w/#", 0);
		MqttTestClient c = client(s);
		// the delay is 100 seconds but the session lasts 1: the delay is cut to the session's life
		c.connect(withWill("d3", 1, 100).cleanSession(false).build());
		c.close();
		MqttPacket p = watcher.readOrNull(6000);
		assertNotNull(p);
		assertEquals("w/d3", ((PublishPacket) p).getTopicName());
	}

	// ------------------------------------------------------------------ limits

	@Test
	void connackAdvertisesTheLimits() throws Exception {
		MqttServer s = start(7);
		ConnAckPacket a = client(s).connect(v5("adv").build());
		assertEquals(Integer.valueOf(7), a.getProperties().getTopicAliasMaximum());
		assertEquals(Long.valueOf(s.getMaxPacketSize()), a.getProperties().getMaximumPacketSize());
	}

	@Test
	void aTooLongPacketIsAnErrorWithReason0x95() throws Exception {
		MqttServer s = start(10);
		s.setMaxPacketSize(200);
		MqttTestClient c = client(s);
		c.connect(v5("big").build());
		byte[] big = new byte[500];
		c.send(new PublishPacket(false, 0, false, "b/x", 0, big, MqttProperties.EMPTY));
		assertEquals(0x95, reasonOf(c.read()));
	}

	@Test
	void aMessageOverTheSubscribersMaximumPacketSizeIsDropped() throws Exception {
		MqttServer s = start(10);
		MqttTestClient sub = client(s);
		sub.connect(v5("small2").properties(MqttProperties.builder().maximumPacketSize(100).build()).build());
		subscribe(sub, 1, "m/#", 0);
		MqttTestClient pub = client(s);
		pub.connect(v5("pub5").build());
		pub.send(publish(0, 0, "m/big", "x".repeat(300), MqttProperties.EMPTY));
		pub.send(publish(0, 0, "m/ok", "fine", MqttProperties.EMPTY));
		PublishPacket got = (PublishPacket) sub.read();
		assertEquals("m/ok", got.getTopicName());
	}

	@Test
	void aClientMayNotHaveMoreInboundQos2MessagesThanTheBrokerAllows() throws Exception {
		MqttServer s = start(10);
		s.setMaxInflight(2);
		MqttTestClient c = client(s);
		c.connect(v5("rm").build());
		for (int i = 1; i <= 2; i++) {
			c.send(publish(2, i, "q/x", "m" + i, MqttProperties.EMPTY));
			assertEquals(MqttPacket.class.getPackage(), c.read().getClass().getPackage());
		}
		c.send(publish(2, 3, "q/x", "m3", MqttProperties.EMPTY));
		assertEquals(0x93, reasonOf(c.read()));
	}

	@Test
	void theClientsReceiveMaximumLimitsWhatIsSentWithoutAcknowledgement() throws Exception {
		MqttServer s = start(10);
		MqttTestClient sub = client(s);
		sub.connect(v5("rcv").properties(MqttProperties.builder().receiveMaximum(1).build()).build());
		subscribe(sub, 1, "r/#", 1);
		MqttTestClient pub = client(s);
		pub.connect(v5("pub6").build());
		pub.send(publish(1, 1, "r/a", "1", MqttProperties.EMPTY));
		pub.read();
		pub.send(publish(1, 2, "r/b", "2", MqttProperties.EMPTY));
		pub.read();
		PublishPacket first = (PublishPacket) sub.read();
		assertNull(sub.readOrNull(500), "only one may be in flight");
		sub.send(new PubAckPacket(first.getPacketId()));
		PublishPacket second = (PublishPacket) sub.read();
		assertEquals("r/b", second.getTopicName());
	}

	// ------------------------------------------------------------------ topic aliases

	private static MqttProperties alias(int n) {
		return MqttProperties.builder().topicAlias(n).build();
	}

	@Test
	void aTopicAliasStandsForTheTopicOnceItIsSet() throws Exception {
		MqttServer s = start(10);
		MqttTestClient sub = client(s);
		sub.connect(v5("as").build());
		subscribe(sub, 1, "a/#", 0);
		MqttTestClient pub = client(s);
		pub.connect(v5("ap").build());
		pub.send(publish(0, 0, "a/long/topic", "one", alias(3)));
		pub.send(publish(0, 0, "", "two", alias(3)));
		PublishPacket one = (PublishPacket) sub.read();
		PublishPacket two = (PublishPacket) sub.read();
		assertEquals("a/long/topic", one.getTopicName());
		assertEquals("a/long/topic", two.getTopicName());
		assertEquals("two", new String(two.getPayloadBytes(), StandardCharsets.UTF_8));
		assertNull(two.getProperties().getTopicAlias());
	}

	@Test
	void anAliasThatWasNeverSetIsAProtocolError() throws Exception {
		MqttServer s = start(10);
		MqttTestClient pub = client(s);
		pub.connect(v5("au").build());
		pub.send(publish(0, 0, "", "x", alias(2)));
		assertEquals(0x82, reasonOf(pub.read()));
	}

	@Test
	void anAliasOutsideTheRangeIsRefusedWith0x94() throws Exception {
		MqttServer s = start(4);
		MqttTestClient pub = client(s);
		pub.connect(v5("ar").build());
		pub.send(publish(0, 0, "a/x", "x", alias(5)));
		assertEquals(0x94, reasonOf(pub.read()));

		MqttTestClient zero = client(s);
		zero.connect(v5("az").build());
		zero.send(publish(0, 0, "a/x", "x", alias(0)));
		assertEquals(0x94, reasonOf(zero.read()));
	}

	@Test
	void settingTheMaximumToZeroTurnsAliasesOff() throws Exception {
		MqttServer s = start(0);
		ConnAckPacket a = client(s).connect(v5("off").build());
		assertNull(a.getProperties().getTopicAliasMaximum());
		MqttTestClient pub = client(s);
		pub.connect(v5("off2").build());
		pub.send(publish(0, 0, "a/x", "x", alias(1)));
		assertEquals(0x94, reasonOf(pub.read()));
	}
}
