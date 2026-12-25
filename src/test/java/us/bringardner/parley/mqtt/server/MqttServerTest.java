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
import java.util.Arrays;
import java.util.List;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Tag;

import us.bringardner.parley.files.FileSource;
import us.bringardner.parley.files.memory.MemoryFileSourceFactory;
import us.bringardner.parley.mqtt.MqttBrokerOptions;
import us.bringardner.parley.mqtt.MqttServer;
import us.bringardner.parley.mqtt.packet.ConnAckPacket;
import us.bringardner.parley.mqtt.packet.ConnectPacket;
import us.bringardner.parley.mqtt.packet.ConnectReturnCode;
import us.bringardner.parley.mqtt.packet.MqttPacket;
import us.bringardner.parley.mqtt.packet.MqttPacketType;
import us.bringardner.parley.mqtt.packet.PingReqPacket;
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
import us.bringardner.parley.mqtt.packet.DisconnectPacket;
import us.bringardner.parley.net.server.FileUserRegistry;

/**
 * The server on real sockets, with a bare client.
 *
 * @author Tony Bringardner
 */
@Tag("smoke")
class MqttServerTest {

	private final List<MqttServer> servers = new ArrayList<>();
	private final List<MqttTestClient> clients = new ArrayList<>();
	private FileSource root;

	private FileSource root() throws IOException {
		if (root == null) {
			root = new MemoryFileSourceFactory().createFileSource("/server-test-" + System.nanoTime());
			root.mkdirs();
		}
		return root;
	}

	private MqttServer newServer() throws IOException {
		MqttServer s = new MqttServer();
		s.setPort(0);
		s.setDataStore(root());
		s.setAllowAnonymous(true);
		servers.add(s);
		return s;
	}

	private MqttServer start(MqttServer s) throws IOException {
		s.startAndWait(15000);
		return s;
	}

	private MqttServer start() throws IOException {
		return start(newServer());
	}

	private MqttTestClient client(MqttServer s) throws IOException {
		MqttTestClient c = new MqttTestClient(s.getLocalPort());
		clients.add(c);
		return c;
	}

	private static void waitStopped(MqttServer s) throws InterruptedException {
		long end = System.currentTimeMillis() + 15000;
		while (s.isRunning() && System.currentTimeMillis() < end) {
			Thread.sleep(20);
		}
		assertFalse(s.isRunning(), "the server stopped");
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
				waitStopped(s);
			}
		}
		servers.clear();
	}

	private static ConnectPacket.Builder connect(String id) {
		return ConnectPacket.builder().clientId(id).cleanSession(true).keepAliveSeconds(0);
	}

	private static PublishPacket publish(int qos, int packetId, String topic, String payload) {
		return new PublishPacket(false, qos, false, topic, packetId, payload.getBytes(StandardCharsets.UTF_8));
	}

	private static String text(PublishPacket p) {
		return new String(p.getPayloadBytes(), StandardCharsets.UTF_8);
	}

	private static void subscribe(MqttTestClient c, int packetId, String filter) throws IOException {
		c.send(new SubscribePacket(packetId, List.of(new Subscription(filter, 0))));
		SubAckPacket ack = (SubAckPacket) c.read();
		assertEquals(packetId, ack.getPacketId());
		assertEquals(List.of(0), ack.getReturnCodes());
	}

	// ------------------------------------------------------------------ connecting

	@Test
	void acceptsAnAnonymousClientWhenAllowed() throws Exception {
		MqttServer s = start();
		ConnAckPacket ack = client(s).connect(connect("a").build());
		assertEquals(ConnectReturnCode.ACCEPTED, ack.getReturnCode());
		assertFalse(ack.isSessionPresent());
	}

	@Test
	void refusesAnAnonymousClientByDefault() throws Exception {
		MqttServer s = newServer();
		s.setAllowAnonymous(false);
		start(s);
		MqttTestClient c = client(s);
		assertEquals(ConnectReturnCode.NOT_AUTHORIZED, c.connect(connect("a").build()).getReturnCode());
		assertTrue(c.closedWithin(5000));
	}

	@Test
	void checksUserNameAndPassword() throws Exception {
		MqttServer s = newServer();
		s.setAllowAnonymous(false);
		s.setUserRegistry(new FileUserRegistry() {
			{
				load(Arrays.asList("tony,secret,"));
			}
		});
		start(s);
		MqttTestClient good = client(s);
		assertEquals(ConnectReturnCode.ACCEPTED,
				good.connect(connect("a").userName("tony").password("secret".getBytes(StandardCharsets.UTF_8)).build()).getReturnCode());
		MqttTestClient bad = client(s);
		assertEquals(ConnectReturnCode.BAD_USER_NAME_OR_PASSWORD,
				bad.connect(connect("b").userName("tony").password("wrong".getBytes(StandardCharsets.UTF_8)).build()).getReturnCode());
		assertTrue(bad.closedWithin(5000));
		MqttTestClient unknown = client(s);
		assertEquals(ConnectReturnCode.BAD_USER_NAME_OR_PASSWORD,
				unknown.connect(connect("c").userName("nobody").password("x".getBytes(StandardCharsets.UTF_8)).build()).getReturnCode());
	}

	@Test
	void aUserNameWithNoRegistryIsAnUnavailableServer() throws Exception {
		MqttServer s = start();
		MqttTestClient c = client(s);
		assertEquals(ConnectReturnCode.SERVER_UNAVAILABLE,
				c.connect(connect("a").userName("tony").password("x".getBytes(StandardCharsets.UTF_8)).build()).getReturnCode());
	}

	@Test
	void refusesAProtocolLevelItDoesNotSpeak() throws Exception {
		MqttServer s = start();
		MqttTestClient c = client(s);
		assertEquals(ConnectReturnCode.UNACCEPTABLE_PROTOCOL_VERSION, c.connect(connect("a").protocolLevel(3).build()).getReturnCode());
		assertTrue(c.closedWithin(5000));
	}

	@Test
	void emptyClientId() throws Exception {
		MqttServer s = start();
		MqttTestClient clean = client(s);
		assertEquals(ConnectReturnCode.ACCEPTED, clean.connect(connect("").build()).getReturnCode());
		MqttTestClient kept = client(s);
		assertEquals(ConnectReturnCode.IDENTIFIER_REJECTED, kept.connect(connect("").cleanSession(false).build()).getReturnCode());
		assertTrue(kept.closedWithin(5000));
		// the assigned ID is unique, so a second client with no ID does not take over the first
		MqttTestClient second = client(s);
		assertEquals(ConnectReturnCode.ACCEPTED, second.connect(connect("").build()).getReturnCode());
		assertNull(clean.readOrNull(300), "the first is still connected");
		assertEquals(2, s.getBroker().getClientCount());
	}

	@Test
	void theFirstPacketMustBeConnect() throws Exception {
		MqttServer s = start();
		MqttTestClient c = client(s);
		c.send(new PingReqPacket());
		assertTrue(c.closedWithin(5000));
	}

	@Test
	void aSecondConnectEndsTheConnection() throws Exception {
		MqttServer s = start();
		MqttTestClient c = client(s);
		c.connect(connect("a").build());
		c.send(connect("a").build());
		assertTrue(c.closedWithin(5000));
	}

	@Test
	void closesAConnectionThatNeverConnects() throws Exception {
		MqttServer s = newServer();
		s.setConnectTimeout(500);
		start(s);
		assertTrue(client(s).closedWithin(6000));
	}

	@Test
	void closesAConnectionThatIsSilentForOneAndAHalfKeepAlives() throws Exception {
		MqttServer s = start();
		MqttTestClient c = client(s);
		c.connect(connect("a").keepAliveSeconds(1).build());
		assertTrue(c.closedWithin(6000));
	}

	@Test
	void pingsKeepAConnectionAlive() throws Exception {
		MqttServer s = start();
		MqttTestClient c = client(s);
		c.connect(connect("a").keepAliveSeconds(1).build());
		for (int i = 0; i < 6; i++) {
			c.send(new PingReqPacket());
			MqttPacket r = c.read();
			assertEquals(MqttPacketType.PINGRESP, r.getType());
			Thread.sleep(500);
		}
		assertEquals(1, s.getBroker().getClientCount(), "still connected after 3 seconds with a keep alive of 1");
	}

	@Test
	void aPacketBeyondTheLimitEndsTheConnection() throws Exception {
		MqttServer s = newServer();
		s.setMaxPacketSize(100);
		start(s);
		MqttTestClient c = client(s);
		c.connect(connect("a").build());
		c.send(publish(0, 0, "t", "x".repeat(200)));
		assertTrue(c.closedWithin(5000));
	}

	@Test
	void anotherConnectionWithTheSameClientIdTakesOver() throws Exception {
		MqttServer s = start();
		MqttTestClient first = client(s);
		first.connect(connect("same").build());
		MqttTestClient second = client(s);
		assertEquals(ConnectReturnCode.ACCEPTED, second.connect(connect("same").build()).getReturnCode());
		assertTrue(first.closedWithin(5000));
		second.send(new PingReqPacket());
		assertEquals(MqttPacketType.PINGRESP, second.read().getType());
		assertEquals(1, s.getBroker().getClientCount());
	}

	// ------------------------------------------------------------------ messages

	@Test
	void subscribersGetMessagesAtQos0() throws Exception {
		MqttServer s = start();
		MqttTestClient sub = client(s);
		MqttTestClient pub = client(s);
		sub.connect(connect("sub").build());
		pub.connect(connect("pub").build());
		subscribe(sub, 1, "sport/+");
		pub.send(publish(0, 0, "sport/tennis", "ace"));
		PublishPacket got = (PublishPacket) sub.read();
		assertEquals("sport/tennis", got.getTopicName());
		assertEquals("ace", text(got));
		assertEquals(0, got.getQos());
		pub.send(publish(0, 0, "other", "no"));
		assertNull(sub.readOrNull(300));
	}

	@Test
	void qos1PublishIsAcknowledged() throws Exception {
		MqttServer s = start();
		MqttTestClient sub = client(s);
		MqttTestClient pub = client(s);
		sub.connect(connect("sub").build());
		pub.connect(connect("pub").build());
		subscribe(sub, 1, "t");
		pub.send(publish(1, 42, "t", "m"));
		assertEquals(42, ((PubAckPacket) pub.read()).getPacketId());
		assertEquals("m", text((PublishPacket) sub.read()));
	}

	@Test
	void qos2PublishIsDeliveredOnceWhenReleased() throws Exception {
		MqttServer s = start();
		MqttTestClient sub = client(s);
		MqttTestClient pub = client(s);
		sub.connect(connect("sub").build());
		pub.connect(connect("pub").build());
		subscribe(sub, 1, "t");
		pub.send(publish(2, 7, "t", "exactly"));
		assertEquals(7, ((PubRecPacket) pub.read()).getPacketId());
		assertNull(sub.readOrNull(300), "not delivered before PUBREL");
		pub.send(new PubRelPacket(7));
		assertEquals(7, ((PubCompPacket) pub.read()).getPacketId());
		assertEquals("exactly", text((PublishPacket) sub.read()));
		pub.send(new PubRelPacket(7));
		assertEquals(7, ((PubCompPacket) pub.read()).getPacketId());
		assertNull(sub.readOrNull(300), "a repeated PUBREL delivers nothing");
	}

	@Test
	void unsubscribeStopsDelivery() throws Exception {
		MqttServer s = start();
		MqttTestClient sub = client(s);
		MqttTestClient pub = client(s);
		sub.connect(connect("sub").build());
		pub.connect(connect("pub").build());
		subscribe(sub, 1, "t");
		sub.send(new UnsubscribePacket(2, List.of("t")));
		assertEquals(2, ((UnsubAckPacket) sub.read()).getPacketId());
		pub.send(publish(0, 0, "t", "m"));
		assertNull(sub.readOrNull(300));
	}

	// ------------------------------------------------------------------ sessions

	@Test
	void aKeptSessionKeepsItsSubscriptionsAcrossConnections() throws Exception {
		MqttServer s = start();
		MqttTestClient sub = client(s);
		assertFalse(sub.connect(connect("sub").cleanSession(false).build()).isSessionPresent());
		subscribe(sub, 1, "t");
		sub.send(new DisconnectPacket());
		assertTrue(sub.closedWithin(5000));
		MqttTestClient again = client(s);
		assertTrue(again.connect(connect("sub").cleanSession(false).build()).isSessionPresent());
		MqttTestClient pub = client(s);
		pub.connect(connect("pub").build());
		pub.send(publish(0, 0, "t", "after"));
		assertEquals("after", text((PublishPacket) again.read()));
		// a clean connect throws the session away
		MqttTestClient fresh = client(s);
		assertFalse(fresh.connect(connect("sub").build()).isSessionPresent());
		assertTrue(again.closedWithin(5000), "taken over");
		pub.send(publish(0, 0, "t", "nobody"));
		assertNull(fresh.readOrNull(300));
	}

	@Test
	void aCleanSessionEndsWhenTheClientDisconnects() throws Exception {
		MqttServer s = start();
		MqttTestClient c = client(s);
		c.connect(connect("gone").build());
		subscribe(c, 1, "t");
		c.send(new DisconnectPacket());
		assertTrue(c.closedWithin(5000));
		long end = System.currentTimeMillis() + 5000;
		while (s.getBroker().getStore().hasSession("gone") && System.currentTimeMillis() < end) {
			Thread.sleep(20);
		}
		assertFalse(s.getBroker().getStore().hasSession("gone"));
		assertTrue(s.getBroker().getTopicTree().isEmpty());
	}

	@Test
	void sessionsSurviveARestart() throws Exception {
		MqttServer first = start();
		MqttTestClient sub = client(first);
		sub.connect(connect("sub").cleanSession(false).build());
		subscribe(sub, 1, "t");
		first.stop();
		waitStopped(first);
		assertTrue(sub.closedWithin(5000));
		MqttServer second = start(newServer());
		MqttTestClient again = client(second);
		assertTrue(again.connect(connect("sub").cleanSession(false).build()).isSessionPresent());
		MqttTestClient pub = client(second);
		pub.connect(connect("pub").build());
		pub.send(publish(0, 0, "t", "restarted"));
		assertEquals("restarted", text((PublishPacket) again.read()));
	}

	@Test
	void refusesToStartWithoutADataStore() throws Exception {
		MqttServer s = new MqttServer();
		s.setPort(0);
		servers.add(s);
		IOException e = assertThrows(IOException.class, () -> s.startAndWait(10000));
		assertNotNull(e.getMessage());
		assertTrue(e.getMessage().contains("dataStore") || (e.getCause() != null && e.getCause().getMessage().contains("dataStore")), e.toString());
	}

	@Test
	void aSharedBrokerServesTwoServers() throws Exception {
		us.bringardner.parley.mqtt.MqttBroker broker = new us.bringardner.parley.mqtt.MqttBroker(root(), true);
		broker.open();
		MqttServer one = new MqttServer(broker);
		MqttServer two = new MqttServer(broker);
		one.setPort(0);
		two.setPort(0);
		one.setAllowAnonymous(true);
		two.setAllowAnonymous(true);
		servers.add(one);
		servers.add(two);
		try {
			start(one);
			start(two);
			MqttTestClient sub = client(one);
			MqttTestClient pub = client(two);
			sub.connect(connect("sub").build());
			pub.connect(connect("pub").build());
			subscribe(sub, 1, "t");
			pub.send(publish(0, 0, "t", "across"));
			assertEquals("across", text((PublishPacket) sub.read()));
			one.stop();
			waitStopped(one);
			assertEquals(broker, one.getBroker(), "a server leaves a broker it was given");
		} finally {
			for (MqttTestClient c : clients) {
				c.close();
			}
			clients.clear();
			for (MqttServer s : servers) {
				if (s.isRunning()) {
					s.stop();
					waitStopped(s);
				}
			}
			servers.clear();
			broker.close();
		}
	}

	// ------------------------------------------------------------------ outbound QoS 1 and 2, retained, wills

	private static void subscribeAt(MqttTestClient c, int packetId, String filter, int qos) throws IOException {
		c.send(new SubscribePacket(packetId, List.of(new Subscription(filter, qos))));
		SubAckPacket ack = (SubAckPacket) c.read();
		assertEquals(List.of(qos), ack.getReturnCodes());
	}

	@Test
	void aQos1MessageIsSentToASubscriberAndAcknowledged() throws Exception {
		MqttServer s = start();
		MqttTestClient sub = client(s);
		MqttTestClient pub = client(s);
		sub.connect(connect("sub").build());
		pub.connect(connect("pub").build());
		subscribeAt(sub, 1, "t", 1);
		pub.send(publish(1, 5, "t", "m"));
		assertEquals(5, ((PubAckPacket) pub.read()).getPacketId());
		PublishPacket got = (PublishPacket) sub.read();
		assertEquals(1, got.getQos());
		assertEquals("m", text(got));
		sub.send(new PubAckPacket(got.getPacketId()));
		assertNull(sub.readOrNull(300));
	}

	@Test
	void anOutboundQos2MessageRunsThePubrecPubrelPubcompExchange() throws Exception {
		MqttServer s = start();
		MqttTestClient sub = client(s);
		MqttTestClient pub = client(s);
		sub.connect(connect("sub").build());
		pub.connect(connect("pub").build());
		subscribeAt(sub, 1, "t", 2);
		pub.send(publish(2, 9, "t", "twice"));
		pub.read();
		pub.send(new PubRelPacket(9));
		pub.read();
		PublishPacket got = (PublishPacket) sub.read();
		assertEquals(2, got.getQos());
		sub.send(new PubRecPacket(got.getPacketId()));
		PubRelPacket rel = (PubRelPacket) sub.read();
		assertEquals(got.getPacketId(), rel.getPacketId());
		sub.send(new PubCompPacket(rel.getPacketId()));
		assertNull(sub.readOrNull(300));
	}

	@Test
	void aKeptSessionGetsWhatWasPublishedWhileItWasAwayAndUnackedMessagesAgainWithDup() throws Exception {
		MqttServer s = start();
		MqttTestClient pub = client(s);
		pub.connect(connect("pub").build());
		MqttTestClient sub = client(s);
		sub.connect(connect("sub").cleanSession(false).build());
		subscribeAt(sub, 1, "t", 1);
		pub.send(publish(1, 1, "t", "first"));
		pub.read();
		PublishPacket unacked = (PublishPacket) sub.read();
		assertFalse(unacked.isDup());
		sub.close();
		long end = System.currentTimeMillis() + 5000;
		while (s.getBroker().getClient("sub") != null && System.currentTimeMillis() < end) {
			Thread.sleep(10);
		}
		assertNull(s.getBroker().getClient("sub"), "the server saw the client leave");
		pub.send(publish(1, 2, "t", "second"));
		pub.read();
		MqttTestClient again = client(s);
		assertTrue(again.connect(connect("sub").cleanSession(false).build()).isSessionPresent());
		PublishPacket one = (PublishPacket) again.read();
		assertTrue(one.isDup());
		assertEquals(unacked.getPacketId(), one.getPacketId());
		assertEquals("first", text(one));
		PublishPacket two = (PublishPacket) again.read();
		assertFalse(two.isDup());
		assertEquals("second", text(two));
		again.send(new PubAckPacket(one.getPacketId()));
		again.send(new PubAckPacket(two.getPacketId()));
		assertNull(again.readOrNull(300));
	}

	@Test
	void aRetainedMessageIsSentAfterSubackWithTheRetainFlag() throws Exception {
		MqttServer s = start();
		MqttTestClient pub = client(s);
		pub.connect(connect("pub").build());
		// QoS 1, so the broker has stored the message when it answers; with QoS 0 the subscription could come first
		pub.send(new PublishPacket(false, 1, true, "r/1", 7, "kept".getBytes(StandardCharsets.UTF_8)));
		assertTrue(pub.read() instanceof PubAckPacket);
		MqttTestClient sub = client(s);
		sub.connect(connect("sub").build());
		sub.send(new SubscribePacket(1, List.of(new Subscription("r/#", 0))));
		assertTrue(sub.read() instanceof SubAckPacket);
		PublishPacket got = (PublishPacket) sub.read();
		assertTrue(got.isRetain());
		assertEquals("kept", text(got));
	}

	@Test
	void theWillIsPublishedWhenTheClientVanishesButNotAfterDisconnect() throws Exception {
		MqttServer s = start();
		MqttTestClient watcher = client(s);
		watcher.connect(connect("watcher").build());
		subscribe(watcher, 1, "will/#");
		MqttTestClient dies = client(s);
		dies.connect(connect("dies").will("will/dies", "bye".getBytes(StandardCharsets.UTF_8), 0, false).build());
		dies.close();
		assertEquals("bye", text((PublishPacket) watcher.read()));

		MqttTestClient polite = client(s);
		polite.connect(connect("polite").will("will/polite", "bye".getBytes(StandardCharsets.UTF_8), 0, false).build());
		polite.send(new DisconnectPacket());
		assertNull(watcher.readOrNull(500));
	}

	@Test
	void theWillIsPublishedWhenAnotherClientTakesOverTheId() throws Exception {
		MqttServer s = start();
		MqttTestClient watcher = client(s);
		watcher.connect(connect("watcher").build());
		subscribe(watcher, 1, "will/#");
		MqttTestClient first = client(s);
		first.connect(connect("same").will("will/same", "taken".getBytes(StandardCharsets.UTF_8), 0, false).build());
		MqttTestClient second = client(s);
		second.connect(connect("same").build());
		assertEquals("taken", text((PublishPacket) watcher.read()));
		assertTrue(first.closedWithin(5000));
	}

	@Test
	void theSessionSettingsAreOnTheServer() throws Exception {
		MqttServer s = newServer();
		assertEquals(20, s.getMaxInflight());
		assertEquals(1000, s.getMaxQueuedMessages());
		assertEquals("dropOldest", s.getQueueFullPolicy());
		assertEquals(7L * 24 * 60 * 60 * 1000, s.getSessionExpiry());
		assertEquals(10000, s.getMaxOfflineSessions());
		assertThrows(IllegalArgumentException.class, () -> s.setQueueFullPolicy("sometimes"));
		s.setQueueFullPolicy("reject");
		s.setMaxInflight(3);
		s.setSweepInterval(0);
		start(s);
		assertEquals(3, s.getBroker().getOptions().getMaxInflight());
		assertEquals(MqttBrokerOptions.QueueFullPolicy.REJECT, s.getBroker().getOptions().getQueueFullPolicy());
	}

}
