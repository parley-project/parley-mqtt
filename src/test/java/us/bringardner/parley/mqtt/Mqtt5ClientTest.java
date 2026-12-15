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
import java.util.List;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import us.bringardner.parley.files.FileSource;
import us.bringardner.parley.files.memory.MemoryFileSourceFactory;
import us.bringardner.parley.mqtt.packet.MqttProperties;
import us.bringardner.parley.mqtt.packet.Subscription;

/**
 * MqttClient speaking MQTT 5.0 to MqttServer on real sockets.
 *
 * @author Tony Bringardner
 */
class Mqtt5ClientTest {

	private static class Msg {
		final String topic;
		final String text;
		final int qos;
		final boolean retain;
		final MqttProperties properties;

		Msg(String topic, byte[] payload, int qos, boolean retain, MqttProperties properties) {
			this.topic = topic;
			this.text = new String(payload, StandardCharsets.UTF_8);
			this.qos = qos;
			this.retain = retain;
			this.properties = properties;
		}
	}

	private static class Inbox implements MqttMessageListener {
		final BlockingQueue<Msg> queue = new LinkedBlockingQueue<>();

		@Override
		public void messageArrived(String topicName, byte[] payload, int qos, boolean retain) {
			queue.add(new Msg(topicName, payload, qos, retain, MqttProperties.EMPTY));
		}

		@Override
		public void messageArrived(String topicName, byte[] payload, int qos, boolean retain, MqttProperties properties) {
			queue.add(new Msg(topicName, payload, qos, retain, properties));
		}

		Msg next() throws InterruptedException {
			Msg m = queue.poll(5, TimeUnit.SECONDS);
			assertNotNull(m, "a message arrived");
			return m;
		}
	}

	private final List<MqttServer> servers = new ArrayList<>();
	private final List<MqttClient> clients = new ArrayList<>();

	private MqttServer newServer() throws IOException {
		FileSource root = new MemoryFileSourceFactory().createFileSource("/client5-test-" + System.nanoTime());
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

	private MqttClient client(MqttServer s, String id, int version) {
		MqttClient c = MqttClient.create("127.0.0.1", s.getLocalPort(), id);
		c.setResponseTimeout(10000);
		c.setProtocolVersion(version);
		clients.add(c);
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

	private static final MqttProperties PROPS = MqttProperties.builder().contentType("text/plain").responseTopic("reply/to")
			.correlationData(new byte[] { 4, 2 }).userProperty("k", "v").build();

	@Test
	void propertiesTravelAtEveryQosAndThe311ClientSeesNone() throws Exception {
		MqttServer s = start();
		MqttClient sub5 = client(s, "sub5", 5);
		Inbox in5 = new Inbox();
		sub5.setMessageListener(in5);
		sub5.connectAndWait();
		sub5.subscribeAndWait("t/#", 2);
		MqttClient sub4 = client(s, "sub4", 4);
		Inbox in4 = new Inbox();
		sub4.setMessageListener(in4);
		sub4.connectAndWait();
		sub4.subscribeAndWait("t/#", 2);
		MqttClient pub = client(s, "pub", 5);
		pub.connectAndWait();
		for (int qos = 0; qos <= 2; qos++) {
			pub.publishAndWait("t/" + qos, ("m" + qos).getBytes(StandardCharsets.UTF_8), qos, false, PROPS);
			Msg m = in5.next();
			assertEquals("m" + qos, m.text);
			assertEquals(qos, m.qos);
			assertEquals(PROPS, m.properties);
			Msg old = in4.next();
			assertEquals("m" + qos, old.text);
			assertTrue(old.properties.isEmpty());
		}
	}

	@Test
	void theBrokerTellsAVersion5ClientWhatItIsAndGivesAnIdToOneWithNone() throws Exception {
		MqttServer s = start();
		MqttClient c = client(s, "", 5);
		c.connectAndWait();
		assertNotNull(c.getAssignedClientId());
		assertNull(c.getServerProperties().getSharedSubscriptionAvailable(), "not said: shared subscriptions are available");
		assertTrue(c.isConnected());
	}

	@Test
	void aRefusedConnectionCarriesTheReasonCode() throws Exception {
		MqttServer s = newServer();
		s.setAllowAnonymous(false);
		s.startAndWait(15000);
		MqttClient c = client(s, "a", 5);
		MqttException e = assertThrows(MqttException.class, c::connectAndWait);
		assertEquals(0x87, e.getReasonCode());
		assertFalse(c.isConnected());
	}

	@Test
	void aBrokerThatDoesNotSpeak5RefusesWithTheVersionCode() throws Exception {
		MqttServer s = newServer();
		s.setProtocolVersions("3.1.1");
		s.startAndWait(15000);
		MqttException e = assertThrows(MqttException.class, () -> client(s, "a", 5).connectAndWait());
		assertEquals(0x84, e.getReasonCode());
		// and the 3.1.1 client is welcome
		assertFalse(client(s, "b", 4).connectAndWait());
	}

	@Test
	void aKeptSessionOfVersion5IsFoundAgain() throws Exception {
		MqttServer s = start();
		MqttClient c = client(s, "keeper", 5);
		c.setCleanSession(false);
		assertFalse(c.connectAndWait());
		c.subscribeAndWait("k/#", 1);
		c.disconnectAndWait();
		assertTrue(c.connectAndWait(), "the session was kept without a Session Expiry Interval being set by hand");
		MqttClient other = client(s, "other", 5);
		other.connectAndWait();
		Inbox in = new Inbox();
		c.setMessageListener(in);
		other.publishAndWait("k/x", "again".getBytes(StandardCharsets.UTF_8), 1, false);
		assertEquals("again", in.next().text);
	}

	@Test
	void theClientSubscribesWithAnIdentifierAndOptions() throws Exception {
		MqttServer s = start();
		MqttClient c = client(s, "ident", 5);
		c.setCleanSession(true);
		Inbox in = new Inbox();
		c.setMessageListener(in);
		c.connectAndWait();
		assertEquals(List.of(0), c.subscribeAndWait(List.of(new Subscription("id/#", 0, true, false, 0)), 12));
		MqttClient other = client(s, "other", 5);
		other.connectAndWait();
		other.publishAndWait("id/a", "x".getBytes(StandardCharsets.UTF_8), 0, false);
		assertEquals(List.of(12), in.next().properties.getSubscriptionIdentifiers());
		// no-local: its own message does not come back
		c.publishAndWait("id/b", "mine".getBytes(StandardCharsets.UTF_8), 0, false);
		other.publishAndWait("id/c", "yours".getBytes(StandardCharsets.UTF_8), 0, false);
		assertEquals("yours", in.next().text);
	}

	@Test
	void sharedSubscriptionsShareTheMessagesBetweenClients() throws Exception {
		MqttServer s = start();
		MqttClient a = client(s, "wa", 5);
		MqttClient b = client(s, "wb", 5);
		Inbox ia = new Inbox();
		Inbox ib = new Inbox();
		a.setMessageListener(ia);
		b.setMessageListener(ib);
		a.connectAndWait();
		b.connectAndWait();
		assertEquals(List.of(1), a.subscribeAndWait("$share/workers/job/#", 1));
		assertEquals(List.of(1), b.subscribeAndWait("$share/workers/job/#", 1));
		MqttClient pub = client(s, "boss", 5);
		pub.connectAndWait();
		for (int i = 0; i < 4; i++) {
			pub.publishAndWait("job/x", ("j" + i).getBytes(StandardCharsets.UTF_8), 1, false);
		}
		ia.next();
		ia.next();
		ib.next();
		ib.next();
		assertTrue(ia.queue.isEmpty() && ib.queue.isEmpty(), "four messages, two each");
	}

	@Test
	void aPublishWithNoSubscribersStillSucceeds() throws Exception {
		MqttServer s = start();
		MqttClient c = client(s, "alone", 5);
		c.connectAndWait();
		c.publishAndWait("nobody/listens", "x".getBytes(StandardCharsets.UTF_8), 1, false);
	}

	@Test
	void aSubscriptionTheBrokerRefusesIsInTheAnswer() throws Exception {
		MqttServer s = start();
		MqttClient c = client(s, "c", 5);
		c.connectAndWait();
		List<Integer> codes = c.subscribeAndWait(List.of(new Subscription("ok/#", 1), new Subscription("$share/g", 1)));
		assertEquals(List.of(1, 0x8F), codes);
	}

	@Test
	void theBrokerTellsAClientItWasTakenOver() throws Exception {
		MqttServer s = start();
		MqttClient first = client(s, "same", 5);
		AtomicReference<Throwable> lost = new AtomicReference<>();
		first.setConnectionListener(new MqttConnectionListener() {
			@Override
			public void connectionLost(Throwable cause, boolean willReconnect) {
				lost.set(cause);
			}
		});
		first.connectAndWait();
		client(s, "same", 5).connectAndWait();
		long end = System.currentTimeMillis() + 5000;
		while (lost.get() == null && System.currentTimeMillis() < end) {
			Thread.sleep(20);
		}
		assertNotNull(lost.get());
		Throwable t = lost.get();
		while (t != null && !(t instanceof MqttException)) {
			t = t.getCause();
		}
		assertNotNull(t, "the cause is an MqttException: " + lost.get());
		assertEquals(0x8E, ((MqttException) t).getReasonCode());
	}

	@Test
	void theWillOfVersion5CarriesItsProperties() throws Exception {
		MqttServer s = start();
		MqttClient watcher = client(s, "watcher", 5);
		Inbox in = new Inbox();
		watcher.setMessageListener(in);
		watcher.connectAndWait();
		watcher.subscribeAndWait("w/#", 0);
		MqttClient dying = client(s, "dying", 5);
		dying.setWill("w/dying", "bye".getBytes(StandardCharsets.UTF_8), 0, false, MqttProperties.builder().contentType("text/x").build());
		dying.connectAndWait();
		// the connection is cut without DISCONNECT
		dying.getNioClient().close();
		Msg m = in.next();
		assertEquals("bye", m.text);
		assertEquals("text/x", m.properties.getContentType());
	}

	@Test
	void theVersionIsASettingThatIsChecked() {
		MqttClient c = new MqttClient();
		assertEquals(4, c.getProtocolVersion());
		c.setProtocolVersion(5);
		assertEquals(5, c.getProtocolVersion());
		assertThrows(IllegalArgumentException.class, () -> c.setProtocolVersion(3));
		assertTrue(c.getSettingDescriptors().stream().anyMatch(d -> d.getKey().equals(MqttClient.PROPERTY_PROTOCOL_VERSION)));
	}
}
