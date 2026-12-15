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
import java.util.concurrent.ExecutionException;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import us.bringardner.parley.files.FileSource;
import us.bringardner.parley.files.memory.MemoryFileSourceFactory;
import us.bringardner.parley.mqtt.packet.MqttProperties;
import us.bringardner.parley.net.sasl.PlainMechanism;
import us.bringardner.parley.net.sasl.ScramMechanism;
import us.bringardner.parley.net.server.FileUserRegistry;

/**
 * MQTT 5.0 enhanced authentication (SASL), re-authentication, server redirect and response information, with MqttClient and
 * MqttServer on real sockets.
 *
 * @author Tony Bringardner
 */
class Mqtt5AuthTest {

	private final List<MqttServer> servers = new ArrayList<>();
	private final List<MqttClient> clients = new ArrayList<>();

	private MqttServer start(boolean withUsers) throws IOException {
		FileSource root = new MemoryFileSourceFactory().createFileSource("/mqtt5a-test-" + System.nanoTime());
		root.mkdirs();
		MqttServer s = new MqttServer();
		s.setPort(0);
		s.setDataStore(root);
		if (withUsers) {
			s.setAllowAnonymous(false);
			s.setUserRegistry(new FileUserRegistry() {
				{
					load(Arrays.asList("tony,secret,"));
				}
			});
		} else {
			s.setAllowAnonymous(true);
		}
		servers.add(s);
		s.startAndWait(15000);
		return s;
	}

	private MqttClient client(MqttServer s, String id) {
		MqttClient c = MqttClient.create("127.0.0.1", s.getLocalPort(), id);
		c.setResponseTimeout(10000);
		c.setProtocolVersion(5);
		c.setReconnect(false);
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

	private static int reasonOf(IOException e) {
		assertTrue(e instanceof MqttException, "expected an MqttException but got " + e);
		return ((MqttException) e).getReasonCode();
	}

	// ------------------------------------------------------------------ enhanced authentication

	@Test
	void aClientConnectsWithScramAndTheBrokerNamesTheMethod() throws Exception {
		MqttServer s = start(true);
		MqttClient c = client(s, "scram");
		c.setAuthentication(() -> ScramMechanism.SHA_256.client("tony", "secret"));
		c.connectAndWait();
		assertTrue(c.isConnected());
		assertEquals("SCRAM-SHA-256", c.getServerProperties().getAuthenticationMethod());
		// it works like any other connection
		BlockingQueue<String> got = new LinkedBlockingQueue<>();
		c.setMessageListener((topic, payload, qos, retain) -> got.add(new String(payload, StandardCharsets.UTF_8)));
		c.subscribeAndWait("a/#", 1);
		c.publishAndWait("a/b", "hello".getBytes(StandardCharsets.UTF_8), 1, false);
		assertEquals("hello", got.poll(5, TimeUnit.SECONDS));
		MqttClient c1 = client(s, "scram1");
		c1.setAuthentication(() -> ScramMechanism.SHA_1.client("tony", "secret"));
		c1.connectAndWait();
		assertEquals("SCRAM-SHA-1", c1.getServerProperties().getAuthenticationMethod());
	}

	@Test
	void aWrongPasswordIsRefusedWith0x87() throws Exception {
		MqttServer s = start(true);
		MqttClient c = client(s, "bad");
		c.setAuthentication(() -> ScramMechanism.SHA_256.client("tony", "wrong"));
		assertEquals(0x87, reasonOf(assertThrows(IOException.class, c::connectAndWait)));
		MqttClient nobody = client(s, "nobody");
		nobody.setAuthentication(() -> ScramMechanism.SHA_256.client("nobody", "x"));
		assertEquals(0x87, reasonOf(assertThrows(IOException.class, nobody::connectAndWait)));
		assertNull(s.getBroker().getClient("bad"));
	}

	@Test
	void aMethodTheBrokerDoesNotOfferIsRefusedWith0x8C() throws Exception {
		MqttServer s = start(true);
		// PLAIN sends the password as it is, so it is offered only over TLS
		MqttClient plain = client(s, "plain");
		plain.setAuthentication(() -> PlainMechanism.client("tony", "secret"));
		assertEquals(0x8C, reasonOf(assertThrows(IOException.class, plain::connectAndWait)));
		// a mechanism taken out of the set
		s.getSaslMechanisms().unregister("SCRAM-SHA-1");
		MqttClient c = client(s, "gone");
		c.setAuthentication(() -> ScramMechanism.SHA_1.client("tony", "secret"));
		assertEquals(0x8C, reasonOf(assertThrows(IOException.class, c::connectAndWait)));
	}

	@Test
	void aBrokerWithNoUsersCannotCheckAMethod() throws Exception {
		MqttServer s = start(false);
		MqttClient c = client(s, "nousers");
		c.setAuthentication(() -> ScramMechanism.SHA_256.client("tony", "secret"));
		assertTrue(reasonOf(assertThrows(IOException.class, c::connectAndWait)) >= 0x80);
	}

	// ------------------------------------------------------------------ re-authentication

	@Test
	void aClientAuthenticatesAgainOnTheOpenConnection() throws Exception {
		MqttServer s = start(true);
		MqttClient c = client(s, "again");
		c.setAuthentication(() -> ScramMechanism.SHA_256.client("tony", "secret"));
		c.connectAndWait();
		c.reauthenticate().get(10, TimeUnit.SECONDS);
		assertTrue(c.isConnected());
		c.reauthenticate().get(10, TimeUnit.SECONDS);
		BlockingQueue<String> got = new LinkedBlockingQueue<>();
		c.setMessageListener((topic, payload, qos, retain) -> got.add(new String(payload, StandardCharsets.UTF_8)));
		c.subscribeAndWait("r/#", 0);
		c.publishAndWait("r/x", "still works".getBytes(StandardCharsets.UTF_8), 0, false);
		assertEquals("still works", got.poll(5, TimeUnit.SECONDS));
	}

	@Test
	void aFailedReauthenticationEndsTheConnection() throws Exception {
		MqttServer s = start(true);
		AtomicReference<String> password = new AtomicReference<>("secret");
		MqttClient c = client(s, "fail");
		c.setAuthentication(() -> ScramMechanism.SHA_256.client("tony", password.get()));
		c.connectAndWait();
		password.set("wrong");
		ExecutionException e = assertThrows(ExecutionException.class, () -> c.reauthenticate().get(10, TimeUnit.SECONDS));
		assertNotNull(e.getCause());
		long end = System.currentTimeMillis() + 5000;
		while (c.isConnected() && System.currentTimeMillis() < end) {
			Thread.sleep(20);
		}
		assertFalse(c.isConnected());
	}

	@Test
	void reauthenticatingWithoutAnAuthenticationMethodIsRefused() throws Exception {
		MqttServer s = start(false);
		MqttClient c = client(s, "plain");
		c.connectAndWait();
		assertThrows(ExecutionException.class, () -> c.reauthenticate().get(10, TimeUnit.SECONDS));
	}

	// ------------------------------------------------------------------ redirect

	@Test
	void aRedirectedClientConnectsToTheOtherServer() throws Exception {
		MqttServer target = start(false);
		MqttServer s = start(false);
		s.setRedirector((clientId, user) -> new MqttRedirector.Redirect("127.0.0.1:" + target.getLocalPort(), false));
		MqttClient c = client(s, "moved");
		c.connectAndWait();
		assertTrue(c.isConnected());
		assertNotNull(target.getBroker().getClient("moved"));
		assertNull(s.getBroker().getClient("moved"));
		assertEquals(s.getLocalPort(), c.getPort(), "0x9C is for this connection only");
	}

	@Test
	void aServerMovedChangesTheClientsAddress() throws Exception {
		MqttServer target = start(false);
		MqttServer s = start(false);
		s.setRedirector((clientId, user) -> new MqttRedirector.Redirect("127.0.0.1:" + target.getLocalPort(), true));
		MqttClient c = client(s, "gone");
		c.connectAndWait();
		assertEquals(target.getLocalPort(), c.getPort());
		assertNotNull(target.getBroker().getClient("gone"));
	}

	@Test
	void aRedirectLoopIsGivenUp() throws Exception {
		MqttServer s = start(false);
		s.setRedirector((clientId, user) -> new MqttRedirector.Redirect("127.0.0.1:" + s.getLocalPort(), false));
		MqttClient c = client(s, "loop");
		assertEquals(0x9C, reasonOf(assertThrows(IOException.class, c::connectAndWait)));
	}

	@Test
	void aRedirectorThatReturnsNothingServesTheClient() throws Exception {
		MqttServer s = start(false);
		s.setRedirector((clientId, user) -> null);
		MqttClient c = client(s, "stay");
		c.connectAndWait();
		assertNotNull(s.getBroker().getClient("stay"));
	}

	// ------------------------------------------------------------------ response information

	@Test
	void responseInformationIsSentOnlyToAClientThatAsksAndOnlyIfSet() throws Exception {
		MqttServer s = start(false);
		s.setResponseInformation("reply/base");
		MqttClient asks = client(s, "asks");
		asks.setConnectProperties(MqttProperties.builder().requestResponseInformation(true).build());
		asks.connectAndWait();
		assertEquals("reply/base", asks.getServerProperties().getResponseInformation());
		MqttClient silent = client(s, "silent");
		silent.connectAndWait();
		assertNull(silent.getServerProperties().getResponseInformation());
		s.setResponseInformation("");
		MqttClient none = client(s, "none");
		none.setConnectProperties(MqttProperties.builder().requestResponseInformation(true).build());
		none.connectAndWait();
		assertNull(none.getServerProperties().getResponseInformation());
	}
}
