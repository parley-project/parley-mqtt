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
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicLong;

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
import us.bringardner.parley.mqtt.packet.PubRelPacket;
import us.bringardner.parley.mqtt.packet.PublishPacket;
import us.bringardner.parley.mqtt.packet.Subscription;
import us.bringardner.parley.mqtt.session.ClientSession;
import us.bringardner.parley.mqtt.session.SessionState;

/**
 * Outbound QoS 1 and 2, queues, redelivery, retained messages, wills and session expiry, on the broker without sockets.
 *
 * @author Tony Bringardner
 */
class MqttBrokerDeliveryTest {

	private static class Link implements ClientSession.Link {
		final List<byte[]> sent = new CopyOnWriteArrayList<>();
		volatile boolean closed;

		@Override
		public void send(byte[] data) {
			sent.add(data.clone());
		}

		@Override
		public long getPendingBytes() {
			return 0;
		}

		@Override
		public void close() {
			closed = true;
		}

		List<MqttPacket> packets() throws IOException {
			List<MqttPacket> ret = new ArrayList<>();
			for (byte[] b : sent) {
				ret.add(new MqttDecoder().decode(ByteBuffer.wrap(b)));
			}
			return ret;
		}

		List<PublishPacket> publishes() throws IOException {
			List<PublishPacket> ret = new ArrayList<>();
			for (MqttPacket p : packets()) {
				if (p.getType() == MqttPacketType.PUBLISH) {
					ret.add((PublishPacket) p);
				}
			}
			return ret;
		}

		void clear() {
			sent.clear();
		}
	}

	private final List<MqttBroker> brokers = new ArrayList<>();
	private final AtomicLong clock = new AtomicLong(1_000_000L);

	private FileSource newRoot() throws IOException {
		FileSource root = new MemoryFileSourceFactory().createFileSource("/delivery-test-" + System.nanoTime());
		root.mkdirs();
		return root;
	}

	private MqttBroker open(FileSource root, MqttBrokerOptions o) throws IOException {
		o.setClock(clock::get);
		MqttBroker b = new MqttBroker(root, true, o);
		b.open();
		brokers.add(b);
		return b;
	}

	private MqttBroker open() throws IOException {
		return open(newRoot(), new MqttBrokerOptions());
	}

	@AfterEach
	void closeBrokers() {
		for (MqttBroker b : brokers) {
			b.close();
		}
		brokers.clear();
	}

	/** Connects like the handler does: not ready until resume, which follows CONNACK */
	private static ClientSession connect(MqttBroker b, String id, boolean clean, Link link) throws IOException {
		ClientSession s = new ClientSession(id, clean, link, 1000);
		s.setReady(false);
		b.connect(s);
		b.resume(s);
		return s;
	}

	private static List<Integer> subscribe(MqttBroker b, ClientSession s, String filter, int qos) throws IOException {
		List<Subscription> subs = List.of(new Subscription(filter, qos));
		List<Integer> granted = b.subscribe(s, subs);
		b.sendRetained(s, subs, granted);
		return granted;
	}

	private static PublishPacket publish(int qos, boolean retain, int packetId, String topic, String payload) {
		return new PublishPacket(false, qos, retain, topic, packetId, payload.getBytes(StandardCharsets.UTF_8));
	}

	private static String text(PublishPacket p) {
		return new String(p.getPayloadBytes(), StandardCharsets.UTF_8);
	}

	@Test
	void aQos1MessageIsSentAndForgottenOnPuback() throws Exception {
		MqttBroker b = open();
		Link lp = new Link();
		Link ls = new Link();
		ClientSession pub = connect(b, "pub", true, lp);
		ClientSession sub = connect(b, "sub", true, ls);
		subscribe(b, sub, "t", 1);
		assertTrue(b.publish(pub, publish(1, false, 7, "t", "one")) instanceof PubAckPacket);
		List<PublishPacket> got = ls.publishes();
		assertEquals(1, got.size());
		assertEquals(1, got.get(0).getQos());
		assertFalse(got.get(0).isDup());
		assertEquals("one", text(got.get(0)));
		assertEquals(1, sub.getState().inflight());
		b.acknowledge(sub, new PubAckPacket(got.get(0).getPacketId()));
		assertEquals(0, sub.getState().size());
		assertEquals(0, sub.getState().inflight());
	}

	@Test
	void deliveryIsAtTheLowerOfPublishedAndGrantedQos() throws Exception {
		MqttBroker b = open();
		Link lp = new Link();
		Link ls = new Link();
		ClientSession pub = connect(b, "pub", true, lp);
		ClientSession sub = connect(b, "sub", true, ls);
		subscribe(b, sub, "t", 0);
		b.publish(pub, publish(1, false, 1, "t", "x"));
		assertEquals(0, ls.publishes().get(0).getQos());
		assertEquals(0, sub.getState().size());
		ls.clear();
		subscribe(b, sub, "u", 1);
		b.publish(pub, publish(0, false, 0, "u", "y"));
		assertEquals(0, ls.publishes().get(0).getQos());
	}

	@Test
	void noMoreThanMaxInflightAreSentAtOnce() throws Exception {
		MqttBroker b = open(newRoot(), new MqttBrokerOptions().setMaxInflight(2));
		Link ls = new Link();
		ClientSession pub = connect(b, "pub", true, new Link());
		ClientSession sub = connect(b, "sub", true, ls);
		subscribe(b, sub, "t", 1);
		for (int i = 1; i <= 3; i++) {
			b.publish(pub, publish(1, false, i, "t", "m" + i));
		}
		List<PublishPacket> got = ls.publishes();
		assertEquals(2, got.size());
		assertEquals(3, sub.getState().size());
		assertTrue(got.get(0).getPacketId() != got.get(1).getPacketId());
		b.acknowledge(sub, new PubAckPacket(got.get(0).getPacketId()));
		got = ls.publishes();
		assertEquals(3, got.size());
		assertEquals("m3", text(got.get(2)));
	}

	@Test
	void anOutboundQos2MessageGoesThroughPubrecPubrelPubcomp() throws Exception {
		MqttBroker b = open();
		Link ls = new Link();
		ClientSession pub = connect(b, "pub", true, new Link());
		ClientSession sub = connect(b, "sub", true, ls);
		subscribe(b, sub, "t", 2);
		b.publish(pub, publish(1, false, 1, "t", "two"));
		// published at QoS 1, so delivered at QoS 1
		assertEquals(1, ls.publishes().get(0).getQos());
		b.acknowledge(sub, new PubAckPacket(ls.publishes().get(0).getPacketId()));
		ls.clear();

		assertTrue(b.publish(pub, publish(2, false, 2, "t", "once")) instanceof PubRecPacket);
		assertTrue(ls.sent.isEmpty(), "nothing is delivered before PUBREL");
		assertTrue(b.release(pub, 2) instanceof PubCompPacket);
		PublishPacket p = ls.publishes().get(0);
		assertEquals(2, p.getQos());
		ls.clear();
		b.acknowledge(sub, new PubRecPacket(p.getPacketId()));
		List<MqttPacket> sent = ls.packets();
		assertEquals(1, sent.size());
		assertTrue(sent.get(0) instanceof PubRelPacket);
		assertEquals(p.getPacketId(), ((PubRelPacket) sent.get(0)).getPacketId());
		assertEquals(1, sub.getState().size());
		b.acknowledge(sub, new PubCompPacket(p.getPacketId()));
		assertEquals(0, sub.getState().size());
		assertEquals(0, sub.getState().inflight());
	}

	@Test
	void aRepeatedPubrelDoesNotDeliverTwice() throws Exception {
		MqttBroker b = open();
		Link ls = new Link();
		ClientSession pub = connect(b, "pub", true, new Link());
		ClientSession sub = connect(b, "sub", true, ls);
		subscribe(b, sub, "t", 2);
		b.publish(pub, publish(2, false, 5, "t", "once"));
		b.release(pub, 5);
		assertTrue(b.release(pub, 5) instanceof PubCompPacket);
		assertEquals(1, ls.publishes().size());
	}

	@Test
	void anOfflineSessionQueuesQos1AndGetsItOnReconnect() throws Exception {
		MqttBroker b = open();
		Link ls = new Link();
		ClientSession pub = connect(b, "pub", true, new Link());
		ClientSession sub = connect(b, "sub", false, ls);
		subscribe(b, sub, "t", 1);
		b.disconnected(sub);
		assertEquals(1, b.getOfflineSessionCount());
		b.publish(pub, publish(1, false, 1, "t", "while away"));
		b.publish(pub, publish(0, false, 0, "t", "qos zero is not kept"));
		Link again = new Link();
		ClientSession s2 = new ClientSession("sub", false, again, 1000);
		s2.setReady(false);
		assertTrue(b.connect(s2), "session present");
		assertTrue(again.sent.isEmpty(), "nothing before resume");
		b.resume(s2);
		List<PublishPacket> got = again.publishes();
		assertEquals(1, got.size());
		assertEquals("while away", text(got.get(0)));
		assertEquals(0, b.getOfflineSessionCount());
	}

	@Test
	void unacknowledgedMessagesAreSentAgainWithDupInTheOrderSent() throws Exception {
		MqttBroker b = open();
		Link ls = new Link();
		ClientSession pub = connect(b, "pub", true, new Link());
		ClientSession sub = connect(b, "sub", false, ls);
		subscribe(b, sub, "t", 2);
		b.publish(pub, publish(1, false, 1, "t", "a"));
		b.publish(pub, publish(1, false, 2, "t", "b"));
		b.publish(pub, publish(2, false, 3, "t", "c"));
		b.release(pub, 3);
		List<PublishPacket> first = ls.publishes();
		assertEquals(3, first.size());
		// a is acknowledged; c got PUBREC and is waiting for PUBCOMP; b is not acknowledged
		b.acknowledge(sub, new PubAckPacket(first.get(0).getPacketId()));
		b.acknowledge(sub, new PubRecPacket(first.get(2).getPacketId()));
		b.disconnected(sub);

		Link again = new Link();
		ClientSession s2 = new ClientSession("sub", false, again, 1000);
		s2.setReady(false);
		assertTrue(b.connect(s2));
		b.resume(s2);
		List<MqttPacket> p = again.packets();
		assertEquals(2, p.size());
		PublishPacket dup = (PublishPacket) p.get(0);
		assertTrue(dup.isDup());
		assertEquals("b", text(dup));
		assertEquals(first.get(1).getPacketId(), dup.getPacketId());
		assertTrue(p.get(1) instanceof PubRelPacket);
		assertEquals(first.get(2).getPacketId(), ((PubRelPacket) p.get(1)).getPacketId());
	}

	@Test
	void aFullQueueDropsTheOldestByDefault() throws Exception {
		MqttBroker b = open(newRoot(), new MqttBrokerOptions().setMaxQueuedMessages(2).setMaxInflight(1));
		ClientSession pub = connect(b, "pub", true, new Link());
		ClientSession sub = connect(b, "sub", false, new Link());
		subscribe(b, sub, "t", 1);
		b.disconnected(sub);
		for (int i = 1; i <= 3; i++) {
			b.publish(pub, publish(1, false, i, "t", "m" + i));
		}
		SessionState st = b.getSessionState("sub");
		assertEquals(2, st.size());
		assertEquals(1, st.getDropped());
		Link again = new Link();
		ClientSession s2 = new ClientSession("sub", false, again, 1000);
		s2.setReady(false);
		b.connect(s2);
		b.resume(s2);
		assertEquals("m2", text(again.publishes().get(0)));
	}

	@Test
	void aFullQueueCanRefuseTheNewMessageInstead() throws Exception {
		MqttBroker b = open(newRoot(), new MqttBrokerOptions().setMaxQueuedMessages(2)
				.setQueueFullPolicy(MqttBrokerOptions.QueueFullPolicy.DROP_NEWEST));
		ClientSession pub = connect(b, "pub", true, new Link());
		ClientSession sub = connect(b, "sub", false, new Link());
		subscribe(b, sub, "t", 1);
		b.disconnected(sub);
		for (int i = 1; i <= 3; i++) {
			b.publish(pub, publish(1, false, i, "t", "m" + i));
		}
		SessionState st = b.getSessionState("sub");
		assertEquals(2, st.size());
		assertEquals(1, st.getDropped());
		Link again = new Link();
		ClientSession s2 = new ClientSession("sub", false, again, 1000);
		s2.setReady(false);
		b.connect(s2);
		b.resume(s2);
		assertEquals("m1", text(again.publishes().get(0)));
	}

	@Test
	void theQueueSurvivesARestart() throws Exception {
		FileSource root = newRoot();
		MqttBroker b = open(root, new MqttBrokerOptions());
		ClientSession pub = connect(b, "pub", true, new Link());
		ClientSession sub = connect(b, "sub", false, new Link());
		subscribe(b, sub, "t", 1);
		b.disconnected(sub);
		b.publish(pub, publish(1, false, 1, "t", "kept"));
		b.close();
		brokers.remove(b);

		MqttBroker b2 = open(root, new MqttBrokerOptions());
		assertEquals(1, b2.getOfflineSessionCount());
		Link again = new Link();
		ClientSession s2 = new ClientSession("sub", false, again, 1000);
		s2.setReady(false);
		assertTrue(b2.connect(s2));
		b2.resume(s2);
		assertEquals("kept", text(again.publishes().get(0)));
	}

	// ------------------------------------------------------------------ retained

	@Test
	void aRetainedMessageGoesToANewSubscriberWithTheRetainFlag() throws Exception {
		MqttBroker b = open();
		ClientSession pub = connect(b, "pub", true, new Link());
		b.publish(pub, publish(1, true, 1, "a/b", "state"));
		Link ls = new Link();
		ClientSession sub = connect(b, "sub", true, ls);
		subscribe(b, sub, "a/+", 2);
		List<PublishPacket> got = ls.publishes();
		assertEquals(1, got.size());
		assertTrue(got.get(0).isRetain());
		assertEquals(1, got.get(0).getQos(), "the lower of the message's QoS and the granted QoS");
		assertEquals("state", text(got.get(0)));
		// an ordinary delivery to a connected subscriber has the flag clear
		ls.clear();
		b.publish(pub, publish(0, true, 0, "a/b", "next"));
		assertFalse(ls.publishes().get(0).isRetain());
	}

	@Test
	void aNewRetainedMessageReplacesTheOldAndAnEmptyOneDeletesIt() throws Exception {
		MqttBroker b = open();
		ClientSession pub = connect(b, "pub", true, new Link());
		b.publish(pub, publish(0, true, 0, "r", "one"));
		b.publish(pub, publish(0, true, 0, "r", "two"));
		Link l1 = new Link();
		ClientSession s1 = connect(b, "s1", true, l1);
		subscribe(b, s1, "r", 0);
		assertEquals(1, l1.publishes().size());
		assertEquals("two", text(l1.publishes().get(0)));
		b.publish(pub, publish(0, true, 0, "r", ""));
		assertEquals(0, b.getRetainedIndex().size());
		Link l2 = new Link();
		ClientSession s2 = connect(b, "s2", true, l2);
		subscribe(b, s2, "r", 0);
		assertTrue(l2.sent.isEmpty());
	}

	@Test
	void retainedMessagesSurviveARestart() throws Exception {
		FileSource root = newRoot();
		MqttBroker b = open(root, new MqttBrokerOptions());
		ClientSession pub = connect(b, "pub", true, new Link());
		b.publish(pub, publish(1, true, 1, "keep/me", "still here"));
		b.close();
		brokers.remove(b);
		MqttBroker b2 = open(root, new MqttBrokerOptions());
		Link ls = new Link();
		ClientSession sub = connect(b2, "sub", true, ls);
		subscribe(b2, sub, "keep/#", 1);
		assertEquals("still here", text(ls.publishes().get(0)));
	}

	@Test
	void aWildcardFirstLevelDoesNotMatchADollarTopic() throws Exception {
		MqttBroker b = open();
		ClientSession pub = connect(b, "pub", true, new Link());
		b.publish(pub, publish(0, true, 0, "$SYS/x", "hidden"));
		Link ls = new Link();
		ClientSession sub = connect(b, "sub", true, ls);
		subscribe(b, sub, "#", 0);
		assertTrue(ls.sent.isEmpty());
		subscribe(b, sub, "$SYS/#", 0);
		assertEquals(1, ls.publishes().size());
	}

	// ------------------------------------------------------------------ wills

	private static ClientSession withWill(MqttBroker b, String id, Link link) throws IOException {
		ClientSession s = new ClientSession(id, true, link, 1000);
		s.setReady(false);
		s.setWill(new ClientSession.Will("will/" + id, "gone".getBytes(StandardCharsets.UTF_8), 0, false));
		b.connect(s);
		b.resume(s);
		return s;
	}

	@Test
	void theWillIsPublishedWhenTheConnectionEndsWithoutDisconnect() throws Exception {
		MqttBroker b = open();
		Link ls = new Link();
		ClientSession watcher = connect(b, "watcher", true, ls);
		subscribe(b, watcher, "will/#", 0);
		ClientSession c = withWill(b, "c", new Link());
		b.disconnected(c);
		assertEquals(1, ls.publishes().size());
		assertEquals("will/c", ls.publishes().get(0).getTopicName());
	}

	@Test
	void theWillIsDiscardedByDisconnect() throws Exception {
		MqttBroker b = open();
		Link ls = new Link();
		ClientSession watcher = connect(b, "watcher", true, ls);
		subscribe(b, watcher, "will/#", 0);
		ClientSession c = withWill(b, "c", new Link());
		c.discardWill();
		b.disconnected(c);
		assertTrue(ls.sent.isEmpty());
	}

	@Test
	void theWillIsPublishedWhenAnotherConnectionTakesOver() throws Exception {
		MqttBroker b = open();
		Link ls = new Link();
		ClientSession watcher = connect(b, "watcher", true, ls);
		subscribe(b, watcher, "will/#", 0);
		Link first = new Link();
		ClientSession c = withWill(b, "c", first);
		connect(b, "c", true, new Link());
		assertTrue(first.closed);
		assertEquals(1, ls.publishes().size());
		// the old connection's close arrives later and publishes nothing more
		b.disconnected(c);
		assertEquals(1, ls.publishes().size());
	}

	@Test
	void aRetainedWillIsKept() throws Exception {
		MqttBroker b = open();
		ClientSession c = new ClientSession("c", true, new Link(), 1000);
		c.setReady(false);
		c.setWill(new ClientSession.Will("status/c", "offline".getBytes(StandardCharsets.UTF_8), 1, true));
		b.connect(c);
		b.resume(c);
		b.disconnected(c);
		assertEquals(1, b.getRetainedIndex().size());
		Link ls = new Link();
		ClientSession sub = connect(b, "sub", true, ls);
		subscribe(b, sub, "status/#", 1);
		assertEquals("offline", text(ls.publishes().get(0)));
	}

	@Test
	void noWillIsPublishedWhenTheBrokerCloses() throws Exception {
		FileSource root = newRoot();
		MqttBroker b = open(root, new MqttBrokerOptions());
		ClientSession watcher = connect(b, "watcher", true, new Link());
		Link ls = new Link();
		ClientSession w2 = connect(b, "w2", false, ls);
		subscribe(b, w2, "will/#", 1);
		withWill(b, "c", new Link());
		b.close();
		brokers.remove(b);
		assertEquals(0, ls.publishes().size());
		MqttBroker b2 = open(root, new MqttBrokerOptions());
		assertNotNull(b2.getSessionState("w2"));
		assertEquals(0, b2.getSessionState("w2").size());
		assertNull(watcher.takeWill());
	}

	// ------------------------------------------------------------------ expiry

	@Test
	void aSessionOfflineTooLongIsDeletedBySweepAndOnConnect() throws Exception {
		MqttBroker b = open(newRoot(), new MqttBrokerOptions().setSessionExpiry(10_000));
		ClientSession a = connect(b, "a", false, new Link());
		subscribe(b, a, "t", 1);
		b.disconnected(a);
		ClientSession c = connect(b, "c", false, new Link());
		subscribe(b, c, "t", 1);
		b.disconnected(c);
		clock.addAndGet(5_000);
		assertEquals(0, b.sweepExpired());
		clock.addAndGet(6_000);
		assertEquals(2, b.sweepExpired());
		assertEquals(0, b.getOfflineSessionCount());
		assertFalse(b.getStore().hasSession("a"));
		assertTrue(b.getTopicTree().match("t").isEmpty());

		ClientSession x = connect(b, "x", false, new Link());
		b.disconnected(x);
		clock.addAndGet(11_000);
		Link again = new Link();
		ClientSession s2 = new ClientSession("x", false, again, 1000);
		s2.setReady(false);
		assertFalse(b.connect(s2), "the expired session is not present");
	}

	@Test
	void aClientThatWasConnectedWhenTheBrokerStoppedIsCountedAsDisconnectedAtStart() throws Exception {
		FileSource root = newRoot();
		MqttBroker b = open(root, new MqttBrokerOptions().setSessionExpiry(10_000));
		ClientSession a = connect(b, "a", false, new Link());
		subscribe(b, a, "t", 1);
		b.close();
		brokers.remove(b);
		clock.addAndGet(3_000);
		MqttBroker b2 = open(root, new MqttBrokerOptions().setSessionExpiry(10_000));
		assertEquals(1, b2.getOfflineSessionCount());
		clock.addAndGet(8_000);
		assertEquals(0, b2.sweepExpired(), "the time counts from the restart");
		clock.addAndGet(3_000);
		assertEquals(1, b2.sweepExpired());
	}

	@Test
	void aCleanSessionLeavesNothingAfterDisconnect() throws Exception {
		MqttBroker b = open();
		ClientSession a = connect(b, "a", true, new Link());
		subscribe(b, a, "t", 1);
		b.disconnected(a);
		assertFalse(b.getStore().hasSession("a"));
		assertEquals(0, b.getOfflineSessionCount());
		assertNull(b.getSessionState("a"));
	}
}
