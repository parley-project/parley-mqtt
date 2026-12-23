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
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import us.bringardner.parley.files.FileSource;
import us.bringardner.parley.files.memory.MemoryFileSourceFactory;
import us.bringardner.parley.mqtt.session.OutboundMessage;
import us.bringardner.parley.net.server.FileUserRegistry;

/**
 * MqttClient against MqttServer on real sockets.
 *
 * @author Tony Bringardner
 */
class MqttClientTest {

	private static class Msg {
		final String topic;
		final String text;
		final int qos;
		final boolean retain;

		Msg(String topic, byte[] payload, int qos, boolean retain) {
			this.topic = topic;
			this.text = new String(payload, StandardCharsets.UTF_8);
			this.qos = qos;
			this.retain = retain;
		}
	}

	/** Keeps what arrives, in order */
	private static class Inbox implements MqttMessageListener {
		final BlockingQueue<Msg> queue = new LinkedBlockingQueue<>();

		@Override
		public void messageArrived(String topicName, byte[] payload, int qos, boolean retain) {
			queue.add(new Msg(topicName, payload, qos, retain));
		}

		Msg next() throws InterruptedException {
			Msg m = queue.poll(5, TimeUnit.SECONDS);
			assertNotNull(m, "a message arrived");
			return m;
		}

		Msg nextOrNull(long millis) throws InterruptedException {
			return queue.poll(millis, TimeUnit.MILLISECONDS);
		}
	}

	private final List<MqttServer> servers = new ArrayList<>();
	private final List<MqttClient> clients = new ArrayList<>();
	private FileSource root;

	private MqttServer newServer() throws IOException {
		root = new MemoryFileSourceFactory().createFileSource("/client-test-" + System.nanoTime());
		root.mkdirs();
		MqttServer s = new MqttServer();
		s.setPort(0);
		s.setDataStore(root);
		s.setAllowAnonymous(true);
		servers.add(s);
		return s;
	}

	private MqttServer start() throws IOException {
		return start(newServer());
	}

	private MqttServer start(MqttServer s) throws IOException {
		s.startAndWait(15000);
		return s;
	}

	private MqttClient client(MqttServer s, String id) {
		MqttClient c = MqttClient.create("127.0.0.1", s.getLocalPort(), id);
		c.setResponseTimeout(10000);
		clients.add(c);
		return c;
	}

	private MqttClient connected(MqttServer s, String id) throws IOException {
		MqttClient c = client(s, id);
		c.connectAndWait();
		return c;
	}

	@AfterEach
	void cleanUp() throws Exception {
		for (MqttClient c : clients) {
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

	/** Longer than what a hub connection buffers by default (256 KB), and under the 1 MB packet limit */
	@Test
	void aLargeMessageGoesThroughTheBroker() throws Exception {
		MqttServer s = start();
		Inbox inbox = new Inbox();
		MqttClient sub = client(s, "sub");
		sub.setMessageListener(inbox);
		sub.connectAndWait();
		sub.subscribeAndWait("big", 1);
		MqttClient pub = connected(s, "pub");
		byte[] payload = new byte[900 * 1024];
		Arrays.fill(payload, (byte) 'x');
		for (int i = 0; i < 2; i++) {
			pub.publish("big", payload, 1, false).get(20, TimeUnit.SECONDS);
			assertEquals(payload.length, inbox.next().text.length());
		}
	}

	@Test
	void messagesFlowAtQos0() throws Exception {
		MqttServer s = start();
		MqttClient sub = client(s, "sub");
		Inbox in = new Inbox();
		sub.setMessageListener(in);
		assertFalse(sub.connectAndWait(), "a new session");
		assertEquals(List.of(0), sub.subscribeAndWait("sport/+", 0));
		MqttClient pub = connected(s, "pub");
		pub.publishAndWait("sport/tennis", "ace", 0, false);
		Msg m = in.next();
		assertEquals("sport/tennis", m.topic);
		assertEquals("ace", m.text);
		assertEquals(0, m.qos);
		pub.publishAndWait("other", "no", 0, false);
		assertNull(in.nextOrNull(300));
	}

	@Test
	void qos1CompletesOnPubackAndIsDeliveredAtQos1() throws Exception {
		MqttServer s = start();
		MqttClient sub = client(s, "sub");
		Inbox in = new Inbox();
		sub.setMessageListener(in);
		sub.connectAndWait();
		assertEquals(List.of(1), sub.subscribeAndWait("t", 1));
		MqttClient pub = connected(s, "pub");
		pub.publish("t", "one", 1, false).get(5, TimeUnit.SECONDS);
		Msg m = in.next();
		assertEquals("one", m.text);
		assertEquals(1, m.qos);
		assertTrue(pub.getClientState().unacknowledged().isEmpty());
		// acknowledged after the listener returned, so the broker is not waiting
		long end = System.currentTimeMillis() + 5000;
		while (s.getBroker().getClient("sub").getState().inflight() > 0 && System.currentTimeMillis() < end) {
			Thread.sleep(20);
		}
		assertEquals(0, s.getBroker().getClient("sub").getState().inflight());
	}

	@Test
	void qos2IsDeliveredOnceEndToEnd() throws Exception {
		MqttServer s = start();
		MqttClient sub = client(s, "sub");
		Inbox in = new Inbox();
		sub.setMessageListener(in);
		sub.connectAndWait();
		assertEquals(List.of(2), sub.subscribeAndWait("t", 2));
		MqttClient pub = connected(s, "pub");
		pub.publish("t", "exactly", 2, false).get(5, TimeUnit.SECONDS);
		Msg m = in.next();
		assertEquals("exactly", m.text);
		assertEquals(2, m.qos);
		assertNull(in.nextOrNull(300));
		long end = System.currentTimeMillis() + 5000;
		while (s.getBroker().getClient("sub").getState().size() > 0 && System.currentTimeMillis() < end) {
			Thread.sleep(20);
		}
		assertEquals(0, s.getBroker().getClient("sub").getState().size());
	}

	@Test
	void aRetainedMessageComesWithTheRetainFlag() throws Exception {
		MqttServer s = start();
		MqttClient pub = connected(s, "pub");
		pub.publishAndWait("r/1", "kept", 1, true);
		MqttClient sub = client(s, "sub");
		Inbox in = new Inbox();
		sub.setMessageListener(in);
		sub.connectAndWait();
		sub.subscribeAndWait("r/#", 1);
		Msg m = in.next();
		assertEquals("kept", m.text);
		assertTrue(m.retain);
	}

	@Test
	void unsubscribeStopsMessages() throws Exception {
		MqttServer s = start();
		MqttClient sub = client(s, "sub");
		Inbox in = new Inbox();
		sub.setMessageListener(in);
		sub.connectAndWait();
		sub.subscribeAndWait("t", 0);
		sub.unsubscribeAndWait("t");
		MqttClient pub = connected(s, "pub");
		pub.publishAndWait("t", "x", 0, false);
		assertNull(in.nextOrNull(400));
	}

	@Test
	void theWillIsPublishedWhenTheConnectionVanishesButNotAfterDisconnect() throws Exception {
		MqttServer s = start();
		MqttClient watcher = client(s, "watcher");
		Inbox in = new Inbox();
		watcher.setMessageListener(in);
		watcher.connectAndWait();
		watcher.subscribeAndWait("will/#", 0);

		MqttClient dies = client(s, "dies");
		dies.setWill("will/dies", "bye".getBytes(StandardCharsets.UTF_8), 0, false);
		dies.connectAndWait();
		// the socket goes without DISCONNECT
		dies.getNioClient().close();
		assertEquals("bye", in.next().text);

		MqttClient polite = client(s, "polite");
		polite.setWill("will/polite", "bye".getBytes(StandardCharsets.UTF_8), 0, false);
		polite.connectAndWait();
		polite.disconnectAndWait();
		assertNull(in.nextOrNull(500));
		assertFalse(polite.isConnected());
	}

	@Test
	void theBrokerRefusesAWrongPasswordAndTheClientDoesNotRetry() throws Exception {
		MqttServer s = newServer();
		s.setAllowAnonymous(false);
		s.setUserRegistry(new FileUserRegistry() {
			{
				load(Arrays.asList("tony,secret,"));
			}
		});
		start(s);
		MqttClient good = client(s, "good");
		good.setUserName("tony");
		good.setPassword("secret");
		good.connectAndWait();
		assertTrue(good.isConnected());

		MqttClient bad = client(s, "bad");
		bad.setUserName("tony");
		bad.setPassword("wrong");
		bad.setReconnect(true);
		bad.setReconnectInitialDelay(20);
		IOException e = assertThrows(IOException.class, bad::connectAndWait);
		assertTrue(e.getMessage().contains("BAD_USER_NAME_OR_PASSWORD"), e.getMessage());
		Thread.sleep(300);
		assertFalse(bad.isConnected());
		assertNull(s.getBroker().getClient("bad"));
	}

	@Test
	void keepAliveKeepsAnIdleConnectionOpen() throws Exception {
		MqttServer s = start();
		MqttClient c = client(s, "idle");
		c.setKeepAlive(1000);
		c.connectAndWait();
		// the broker closes a connection silent for 1.5 seconds; the client's PINGREQ keeps it
		Thread.sleep(3000);
		assertTrue(c.isConnected());
		assertNotNull(s.getBroker().getClient("idle"));
	}

	@Test
	void aLostConnectionIsReportedAndNotRetriedWhenReconnectIsOff() throws Exception {
		MqttServer s = start();
		MqttClient c = client(s, "c");
		CountDownLatch lost = new CountDownLatch(1);
		AtomicBoolean again = new AtomicBoolean(true);
		c.setConnectionListener(new MqttConnectionListener() {
			@Override
			public void connectionLost(Throwable cause, boolean willReconnect) {
				again.set(willReconnect);
				lost.countDown();
			}
		});
		c.connectAndWait();
		s.getBroker().getClient("c").close();
		assertTrue(lost.await(5, TimeUnit.SECONDS));
		assertFalse(again.get());
		assertFalse(c.isConnected());
		ExecutionException e = assertThrows(ExecutionException.class, () -> c.publish("t", "x", 1, false).get());
		assertTrue(e.getCause() instanceof IllegalStateException);
	}

	@Test
	void reconnectKeepsAKeptSessionAndItsSubscriptions() throws Exception {
		MqttServer s = start();
		MqttClient c = client(s, "c");
		c.setCleanSession(false);
		c.setReconnect(true);
		c.setReconnectInitialDelay(20);
		Inbox in = new Inbox();
		c.setMessageListener(in);
		CountDownLatch lost = new CountDownLatch(1);
		CountDownLatch back = new CountDownLatch(1);
		AtomicReference<Boolean> present = new AtomicReference<>();
		c.setConnectionListener(new MqttConnectionListener() {
			@Override
			public void connectionLost(Throwable cause, boolean willReconnect) {
				assertTrue(willReconnect);
				lost.countDown();
			}

			@Override
			public void reconnected(boolean sessionPresent) {
				present.set(sessionPresent);
				back.countDown();
			}
		});
		c.connectAndWait();
		c.subscribeAndWait("t", 1);
		s.getBroker().getClient("c").close();
		assertTrue(lost.await(5, TimeUnit.SECONDS));
		assertTrue(back.await(10, TimeUnit.SECONDS));
		assertEquals(Boolean.TRUE, present.get());
		MqttClient pub = connected(s, "pub");
		pub.publishAndWait("t", "after", 1, false);
		assertEquals("after", in.next().text);
	}

	@Test
	void afterReconnectWithACleanSessionTheClientSubscribesAgain() throws Exception {
		MqttServer s = start();
		MqttClient c = client(s, "c");
		c.setReconnect(true);
		c.setReconnectInitialDelay(20);
		Inbox in = new Inbox();
		c.setMessageListener(in);
		CountDownLatch back = new CountDownLatch(1);
		c.setConnectionListener(new MqttConnectionListener() {
			@Override
			public void reconnected(boolean sessionPresent) {
				assertFalse(sessionPresent);
				back.countDown();
			}
		});
		c.connectAndWait();
		c.subscribeAndWait("t", 1);
		s.getBroker().getClient("c").close();
		assertTrue(back.await(10, TimeUnit.SECONDS));
		// the subscription went with the first connection's session, and the client made it again
		long end = System.currentTimeMillis() + 5000;
		while (s.getBroker().getTopicTree().match("t").isEmpty() && System.currentTimeMillis() < end) {
			Thread.sleep(20);
		}
		MqttClient pub = connected(s, "pub");
		pub.publishAndWait("t", "again", 1, false);
		assertEquals("again", in.next().text);
	}

	@Test
	void unacknowledgedMessagesAreSentAgainWithDupAfterAReconnect() throws Exception {
		MqttServer s = start();
		MqttClient sub = client(s, "sub");
		Inbox in = new Inbox();
		sub.setMessageListener(in);
		sub.connectAndWait();
		sub.subscribeAndWait("t", 1);
		MqttClient c = client(s, "c");
		c.setCleanSession(false);
		// a message the client had sent and not had acknowledged when it lost its connection
		OutboundMessage m = c.getClientState().begin("t", "left over".getBytes(StandardCharsets.UTF_8), 1, false);
		c.connectAndWait();
		m.getCompletion().get(5, TimeUnit.SECONDS);
		assertEquals("left over", in.next().text);
		assertTrue(c.getClientState().unacknowledged().isEmpty());
	}

	@Test
	void aListenerMayNotWaitForTheBroker() throws Exception {
		MqttServer s = start();
		MqttClient sub = client(s, "sub");
		AtomicReference<Throwable> thrown = new AtomicReference<>();
		CountDownLatch done = new CountDownLatch(1);
		sub.setMessageListener((topic, payload, qos, retain) -> {
			try {
				sub.publishAndWait("x", "y", 1, false);
			} catch (Throwable t) {
				thrown.set(t);
			}
			done.countDown();
		});
		sub.connectAndWait();
		sub.subscribeAndWait("t", 0);
		connected(s, "pub").publishAndWait("t", "go", 0, false);
		assertTrue(done.await(5, TimeUnit.SECONDS));
		assertTrue(thrown.get() instanceof IllegalStateException, String.valueOf(thrown.get()));
	}

	@Test
	void aThrowingListenerStillAcknowledges() throws Exception {
		MqttServer s = start();
		MqttClient sub = client(s, "sub");
		sub.setMessageListener((topic, payload, qos, retain) -> {
			throw new IllegalArgumentException("on purpose");
		});
		sub.connectAndWait();
		sub.subscribeAndWait("t", 1);
		connected(s, "pub").publishAndWait("t", "x", 1, false);
		long end = System.currentTimeMillis() + 5000;
		while (s.getBroker().getClient("sub").getState().inflight() > 0 && System.currentTimeMillis() < end) {
			Thread.sleep(20);
		}
		assertEquals(0, s.getBroker().getClient("sub").getState().inflight());
		assertTrue(sub.isConnected());
	}

	@Test
	void callsBeforeConnectAndABadTopicAreRefused() throws Exception {
		MqttServer s = start();
		MqttClient c = client(s, "c");
		ExecutionException e = assertThrows(ExecutionException.class, () -> c.publish("t", "x", 0, false).get());
		assertTrue(e.getCause() instanceof IllegalStateException);
		c.connectAndWait();
		assertThrows(IllegalArgumentException.class, () -> c.publish("a/+", "x", 0, false));
		assertThrows(IllegalArgumentException.class, () -> c.publish("t", "x", 3, false));
		ExecutionException twice = assertThrows(ExecutionException.class, () -> c.connect().get());
		assertTrue(twice.getCause() instanceof IllegalStateException);
	}

	@Test
	void aFirstConnectThatCannotReachTheBrokerFailsAtOnce() throws Exception {
		MqttServer s = start();
		int port = s.getLocalPort();
		s.stop();
		long end = System.currentTimeMillis() + 15000;
		while (s.isRunning() && System.currentTimeMillis() < end) {
			Thread.sleep(20);
		}
		MqttClient c = MqttClient.create("127.0.0.1", port, "c");
		c.setReconnect(true);
		c.setConnectTimeout(5000);
		clients.add(c);
		assertThrows(IOException.class, c::connectAndWait);
		assertFalse(c.isConnected());
	}

	@Test
	void theSettingsHaveDefaultsAndDescriptors() throws Exception {
		MqttClient c = new MqttClient();
		clients.add(c);
		assertEquals("localhost", c.getHost());
		assertEquals(1883, c.getPort());
		assertTrue(c.isCleanSession());
		assertFalse(c.isReconnect());
		assertEquals(60000, c.getKeepAlive());
		// the 13 of the client and the 6 TLS settings of its base class
		assertEquals(19, c.getSettingDescriptors().size());
	}
}
