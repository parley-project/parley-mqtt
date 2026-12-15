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
package us.bringardner.parley.mqtt.tools;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.ArrayList;
import java.util.List;
import java.util.function.Function;
import java.util.function.Supplier;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import us.bringardner.parley.mqtt.MqttClient;

/**
 * @author Tony Bringardner
 */
class ToolConnectionTest {

	private final List<MqttClient> made = new ArrayList<>();

	@AfterEach
	void cleanUp() {
		for (MqttClient c : made) {
			c.close();
		}
		made.clear();
	}

	private MqttClient make(Function<String, String> env, Supplier<String> prompt, String... args) throws Exception {
		ToolOptions o = new ToolOptions(ToolConnection.specs());
		o.parse(args);
		MqttClient c = ToolConnection.create(o, env, prompt);
		made.add(c);
		return c;
	}

	private MqttClient make(String... args) throws Exception {
		return make(n -> null, null, args);
	}

	@Test
	void theDefaultsAreAPlainConnectionToLocalhost() throws Exception {
		MqttClient c = make();
		assertEquals("localhost", c.getHost());
		assertEquals(1883, c.getPort());
		assertFalse(c.isSecure());
		assertTrue(c.isCleanSession());
		assertEquals(60000, c.getKeepAlive());
		assertEquals(30000, c.getConnectTimeout());
		assertEquals(30000, c.getResponseTimeout());
		assertEquals(4, c.getProtocolVersion());
		assertNull(c.getUserName());
	}

	@Test
	void theOptionsAreTheClientsSettings() throws Exception {
		MqttClient c = make("-h", "broker.example", "-p", "1999", "-i", "me", "-c", "-k", "10", "-V", "5", "-u", "tony", "-P", "secret",
				"--timeout", "5");
		assertEquals("broker.example", c.getHost());
		assertEquals(1999, c.getPort());
		assertEquals("me", c.getClientId());
		assertFalse(c.isCleanSession());
		assertEquals(10000, c.getKeepAlive());
		assertEquals(5, c.getProtocolVersion());
		assertEquals("tony", c.getUserName());
		assertEquals("secret", c.getPassword());
		assertEquals(5000, c.getConnectTimeout());
	}

	@Test
	void tlsChangesTheDefaultPort() throws Exception {
		MqttClient c = make("--tls", "--insecure");
		assertTrue(c.isSecure());
		assertEquals(8883, c.getPort());
		assertEquals(1, c.getTrustManagers().length);
		assertEquals(1999, make("--tls", "-p", "1999").getPort());
	}

	@Test
	void theKeyStoreOptionsNeedTls() throws Exception {
		MqttClient c = make("--tls", "--keystore", "/x/k.p12", "--keystore-password", "pw", "--keystore-type", "PKCS12");
		assertEquals("/x/k.p12", c.getKeyStoreFileName());
		assertEquals("pw", c.getKeyStorePassword());
		assertEquals("PKCS12", c.getKeyStoreType());
		assertThrows(UsageException.class, () -> make("--keystore", "/x/k.p12"));
		assertThrows(UsageException.class, () -> make("--insecure"));
	}

	@Test
	void theVersionHasSeveralSpellings() throws Exception {
		for (String v : new String[] { "3.1.1", "311", "4", "mqttv311" }) {
			assertEquals(4, make("-V", v).getProtocolVersion());
		}
		for (String v : new String[] { "5", "5.0", "mqttv5", "MQTTV5" }) {
			assertEquals(5, make("-V", v).getProtocolVersion());
		}
		assertThrows(UsageException.class, () -> make("-V", "3"));
	}

	@Test
	void aKeptSessionNeedsAClientId() {
		assertThrows(UsageException.class, () -> make("-c"));
		assertThrows(UsageException.class, () -> make("-c", "-i", ""));
	}

	@Test
	void thePasswordComesFromTheOptionThenTheEnvironmentThenThePrompt() throws Exception {
		Function<String, String> env = n -> ToolConnection.PASSWORD_ENVIRONMENT_VARIABLE.equals(n) ? "fromEnv" : null;
		assertEquals("given", make(env, () -> "prompted", "-u", "tony", "-P", "given").getPassword());
		assertEquals("fromEnv", make(env, () -> "prompted", "-u", "tony").getPassword());
		assertEquals("prompted", make(n -> null, () -> "prompted", "-u", "tony").getPassword());
		assertNull(make(n -> null, null, "-u", "tony").getPassword());
		// nothing is asked for without a user
		assertNull(make(env, () -> {
			throw new AssertionError("asked");
		}).getPassword());
	}

	@Test
	void saslNeedsVersionFiveAUserAndAKnownMechanism() throws Exception {
		MqttClient c = make("--sasl", "SCRAM-SHA-256", "-u", "tony", "-P", "secret");
		assertEquals(5, c.getProtocolVersion());
		// the user and password go through the exchange, not in CONNECT
		assertNull(c.getUserName());
		assertNull(c.getPassword());
		assertThrows(UsageException.class, () -> make("--sasl", "SCRAM-SHA-256", "-u", "tony", "-P", "x", "-V", "3.1.1"));
		assertThrows(UsageException.class, () -> make("--sasl", "SCRAM-SHA-256", "-P", "x"));
		assertThrows(UsageException.class, () -> make("--sasl", "NOPE", "-u", "tony", "-P", "x"));
	}

	@Test
	void aWillNeedsATopic() throws Exception {
		make("--will-topic", "w/t", "--will-payload", "gone", "--will-qos", "1", "--will-retain");
		assertThrows(UsageException.class, () -> make("--will-payload", "gone"));
		assertThrows(UsageException.class, () -> make("--will-retain"));
		assertThrows(UsageException.class, () -> make("--will-topic", "w/t", "--will-qos", "3"));
	}

	@Test
	void numbersAreChecked() {
		assertThrows(UsageException.class, () -> make("-p", "0"));
		assertThrows(UsageException.class, () -> make("-p", "70000"));
		assertThrows(UsageException.class, () -> make("-k", "-1"));
		assertThrows(UsageException.class, () -> make("--timeout", "0"));
	}
}
