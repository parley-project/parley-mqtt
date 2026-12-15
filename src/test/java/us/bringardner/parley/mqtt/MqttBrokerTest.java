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
package us.bringardner.parley.mqtt;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import us.bringardner.parley.files.FileSource;
import us.bringardner.parley.files.memory.MemoryFileSourceFactory;
import us.bringardner.parley.mqtt.codec.MqttDecoder;
import us.bringardner.parley.mqtt.packet.MqttPacket;
import us.bringardner.parley.mqtt.packet.MqttPacketType;
import us.bringardner.parley.mqtt.packet.PubAckPacket;
import us.bringardner.parley.mqtt.packet.PubCompPacket;
import us.bringardner.parley.mqtt.packet.PubRecPacket;
import us.bringardner.parley.mqtt.packet.PublishPacket;
import us.bringardner.parley.mqtt.packet.Subscription;
import us.bringardner.parley.mqtt.session.ClientSession;
import us.bringardner.parley.mqtt.session.TopicTree;

/**
 * The broker without sockets: each client is a link that keeps what it is sent.
 *
 * @author Tony Bringardner
 */
class MqttBrokerTest {

	private static class FakeLink implements ClientSession.Link {
		final List<byte[]> sent = new CopyOnWriteArrayList<>();
		volatile long pending;
		volatile boolean closed;

		@Override
		public void send(byte[] data) {
			sent.add(data.clone());
		}

		@Override
		public long getPendingBytes() {
			return pending;
		}

		@Override
		public void close() {
			closed = true;
		}

		List<PublishPacket> published() throws IOException {
			List<PublishPacket> ret = new ArrayList<>();
			for (byte[] b : sent) {
				MqttPacket p = new MqttDecoder().decode(ByteBuffer.wrap(b));
				assertEquals(MqttPacketType.PUBLISH, p.getType());
				ret.add((PublishPacket) p);
			}
			return ret;
		}
	}

	private final List<MqttBroker> brokers = new ArrayList<>();

	private FileSource newRoot() throws IOException {
		FileSource root = new MemoryFileSourceFactory().createFileSource("/broker-test-" + System.nanoTime());
		root.mkdirs();
		return root;
	}

	private MqttBroker open(FileSource root) throws IOException {
		MqttBroker b = new MqttBroker(root, true);
		b.open();
		brokers.add(b);
		return b;
	}

	@AfterEach
	void closeBrokers() {
		for (MqttBroker b : brokers) {
			b.close();
		}
		brokers.clear();
	}

	private static ClientSession client(String id, boolean clean, FakeLink link) {
		return new ClientSession(id, clean, link, 1000);
	}

	private static PublishPacket publish(int qos, int packetId, String topic, String payload) {
		return new PublishPacket(false, qos, false, topic, packetId, payload.getBytes(StandardCharsets.UTF_8));
	}

	@Test
	void publishReachesMatchingConnectedClientsAtQos0() throws Exception {
		MqttBroker b = open(newRoot());
		FakeLink la = new FakeLink();
		FakeLink lb = new FakeLink();
		FakeLink lc = new FakeLink();
		ClientSession a = client("a", true, la);
		ClientSession s1 = client("b", true, lb);
		ClientSession s2 = client("c", true, lc);
		b.connect(a);
		b.connect(s1);
		b.connect(s2);
		assertEquals(List.of(2), b.subscribe(s1, List.of(new Subscription("x/+", 2))), "granted as asked, up to QoS 2");
		b.subscribe(s1, List.of(new Subscription("x/+", 0)));
		b.subscribe(s2, List.of(new Subscription("y/#", 0)));
		assertNull(b.publish(a, publish(0, 0, "x/1", "hello")));
		assertEquals(1, lb.published().size());
		assertEquals("x/1", lb.published().get(0).getTopicName());
		assertEquals(0, lb.published().get(0).getQos());
		assertEquals("hello", new String(lb.published().get(0).getPayloadBytes(), StandardCharsets.UTF_8));
		assertTrue(lc.sent.isEmpty());
		assertTrue(la.sent.isEmpty());
	}

	@Test
	void qos1IsAnsweredWithPubAck() throws Exception {
		MqttBroker b = open(newRoot());
		ClientSession a = client("a", true, new FakeLink());
		b.connect(a);
		MqttPacket r = b.publish(a, publish(1, 7, "t", "m"));
		assertEquals(7, ((PubAckPacket) r).getPacketId());
	}

	@Test
	void qos2IsDeliveredOnceAtPubRel() throws Exception {
		MqttBroker b = open(newRoot());
		FakeLink ls = new FakeLink();
		ClientSession pub = client("p", true, new FakeLink());
		ClientSession sub = client("s", true, ls);
		b.connect(pub);
		b.connect(sub);
		b.subscribe(sub, List.of(new Subscription("t", 2)));
		assertEquals(5, ((PubRecPacket) b.publish(pub, publish(2, 5, "t", "once"))).getPacketId());
		assertEquals(5, ((PubRecPacket) b.publish(pub, publish(2, 5, "t", "once"))).getPacketId(), "a repeat is answered, not stored again");
		assertTrue(ls.sent.isEmpty(), "nothing is delivered before PUBREL");
		assertEquals(1, pub.getInbound().size());
		assertEquals(5, ((PubCompPacket) b.release(pub, 5)).getPacketId());
		assertEquals(1, ls.published().size());
		assertEquals(5, ((PubCompPacket) b.release(pub, 5)).getPacketId(), "a repeated PUBREL is answered");
		assertEquals(1, ls.published().size(), "and delivers nothing");
		assertTrue(pub.getInbound().isEmpty());
		assertTrue(b.getStore().loadSession("p").getInbound().isEmpty());
	}

	@Test
	void heldQos2MessageSurvivesAReconnect() throws Exception {
		MqttBroker b = open(newRoot());
		FakeLink ls = new FakeLink();
		ClientSession sub = client("s", true, ls);
		b.connect(sub);
		b.subscribe(sub, List.of(new Subscription("t", 0)));
		ClientSession pub = client("p", false, new FakeLink());
		assertFalse(b.connect(pub));
		b.publish(pub, publish(2, 9, "t", "kept"));
		b.disconnected(pub);
		ClientSession again = client("p", false, new FakeLink());
		assertTrue(b.connect(again), "session present");
		assertEquals(1, again.getInbound().size());
		b.release(again, 9);
		assertEquals(1, ls.published().size());
		assertEquals("kept", new String(ls.published().get(0).getPayloadBytes(), StandardCharsets.UTF_8));
	}

	@Test
	void cleanSessionEndsAtDisconnectOtherSessionStays() throws Exception {
		MqttBroker b = open(newRoot());
		ClientSession clean = client("c", true, new FakeLink());
		ClientSession kept = client("k", false, new FakeLink());
		b.connect(clean);
		b.connect(kept);
		b.subscribe(clean, List.of(new Subscription("a", 0)));
		b.subscribe(kept, List.of(new Subscription("b", 0)));
		b.disconnected(clean);
		b.disconnected(kept);
		assertFalse(b.getStore().hasSession("c"));
		assertTrue(b.getStore().hasSession("k"));
		assertTrue(b.getTopicTree().match("a").isEmpty());
		assertTrue(b.getTopicTree().match("b").containsKey("k"), "an offline session's subscriptions stay in the tree");
		assertEquals(0, b.getClientCount());
	}

	@Test
	void connectingAgainClosesTheEarlierConnection() throws Exception {
		MqttBroker b = open(newRoot());
		FakeLink first = new FakeLink();
		ClientSession one = client("x", false, first);
		b.connect(one);
		b.subscribe(one, List.of(new Subscription("t", 0)));
		FakeLink second = new FakeLink();
		ClientSession two = client("x", false, second);
		assertTrue(b.connect(two), "the session carries over");
		assertTrue(first.closed);
		assertTrue(one.isTakenOver());
		assertFalse(second.closed);
		b.disconnected(one); // the old connection's close arrives late; it must not touch the new one
		assertEquals(two, b.getClient("x"));
		assertTrue(b.getTopicTree().match("t").containsKey("x"));
	}

	@Test
	void cleanConnectDiscardsTheOldSession() throws Exception {
		MqttBroker b = open(newRoot());
		ClientSession one = client("x", false, new FakeLink());
		b.connect(one);
		b.subscribe(one, List.of(new Subscription("t", 0)));
		b.disconnected(one);
		ClientSession two = client("x", true, new FakeLink());
		assertFalse(b.connect(two));
		assertTrue(b.getTopicTree().match("t").isEmpty());
		assertTrue(b.getStore().loadSession("x").getSubscriptions().isEmpty());
	}

	@Test
	void slowClientIsSkippedForQos0() throws Exception {
		MqttBroker b = open(newRoot());
		FakeLink slow = new FakeLink();
		ClientSession s = client("s", true, slow);
		ClientSession p = client("p", true, new FakeLink());
		b.connect(s);
		b.connect(p);
		b.subscribe(s, List.of(new Subscription("t", 0)));
		slow.pending = 5000;
		b.publish(p, publish(0, 0, "t", "m"));
		assertTrue(slow.sent.isEmpty());
		slow.pending = 0;
		b.publish(p, publish(0, 0, "t", "m"));
		assertEquals(1, slow.sent.size());
	}

	@Test
	void unsubscribeStopsDelivery() throws Exception {
		MqttBroker b = open(newRoot());
		FakeLink l = new FakeLink();
		ClientSession s = client("s", false, l);
		ClientSession p = client("p", true, new FakeLink());
		b.connect(s);
		b.connect(p);
		b.subscribe(s, List.of(new Subscription("t", 0), new Subscription("u", 0)));
		b.unsubscribe(s, List.of("t"));
		b.publish(p, publish(0, 0, "t", "m"));
		b.publish(p, publish(0, 0, "u", "m"));
		assertEquals(1, l.sent.size());
		assertEquals(1, b.getStore().loadSession("s").getSubscriptions().size());
	}

	@Test
	void reopenKeepsSubscriptionOptionsIdentifiersAndSharedGroups() throws Exception {
		FileSource root = newRoot();
		MqttBroker b = open(root);
		ClientSession a = new ClientSession("a", false, false, 5, new FakeLink(), 1000);
		ClientSession w = new ClientSession("w", false, false, 5, new FakeLink(), 1000);
		b.connect(a);
		b.connect(w);
		b.subscribe(a, List.of(new Subscription("o/#", 1, true, true, 0)), 21, null);
		b.subscribe(w, List.of(new Subscription("$share/g/job/#", 1)), 0, null);
		b.close();
		brokers.remove(b);
		MqttBroker again = open(root);
		TopicTree.Matched m = again.getTopicTree().matchFor("o/x", null, null).get("a");
		assertEquals(java.util.List.of(21), m.getIdentifiers());
		assertTrue(m.isRetainAsPublished());
		assertTrue(again.getTopicTree().matchFor("o/x", "a", null).isEmpty(), "no-local");
		assertTrue(again.getTopicTree().matchFor("job/1", null, (members, turn) -> members.get(0)).containsKey("w"));
	}

	@Test
	void reopenRebuildsTheTreeAndDropsCleanSessionsLeftByACrash() throws Exception {
		FileSource root = newRoot();
		MqttBroker b = open(root);
		ClientSession kept = client("kept", false, new FakeLink());
		ClientSession clean = client("clean", true, new FakeLink());
		b.connect(kept);
		b.connect(clean);
		b.subscribe(kept, List.of(new Subscription("a/#", 0)));
		b.subscribe(clean, List.of(new Subscription("b/#", 0)));
		b.close(); // as if the process stopped: nobody disconnected
		brokers.remove(b);
		MqttBroker again = open(root);
		assertEquals(1, again.getTopicTree().size());
		assertTrue(again.getTopicTree().match("a/1").containsKey("kept"));
		assertTrue(again.getTopicTree().match("b/1").isEmpty());
		assertTrue(again.getStore().hasSession("kept"));
		assertFalse(again.getStore().hasSession("clean"));
	}

	@Test
	void aSecondBrokerOnTheSameStoreIsRefused() throws Exception {
		FileSource root = newRoot();
		open(root);
		MqttBroker second = new MqttBroker(root, true);
		try {
			second.open();
			assertTrue(false, "should have been refused");
		} catch (IOException e) {
			assertTrue(e.getMessage().contains("in use"), e.getMessage());
		}
	}
}
