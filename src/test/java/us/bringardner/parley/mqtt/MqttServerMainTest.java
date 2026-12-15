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
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.PrintStream;
import java.lang.reflect.Field;
import java.lang.reflect.Modifier;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import us.bringardner.parley.mqtt.tools.MqttPub;
import us.bringardner.parley.mqtt.tools.MqttSub;
import us.bringardner.parley.net.server.KnownSettings;
import us.bringardner.parley.net.server.ServerMain;

/**
 * The settings the broker and the client read are listed (so ServerMain does not warn about them), and what MqttServer.main runs.
 *
 * @author Tony Bringardner
 */
class MqttServerMainTest {

	@TempDir
	Path temp;

	private final List<ServerMain.Service> started = new ArrayList<>();
	private final List<String> properties = new ArrayList<>();

	private void set(String name, String value) {
		System.setProperty(name, value);
		properties.add(name);
	}

	@AfterEach
	void cleanUp() throws Exception {
		List<ServerMain.Service> tmp = new ArrayList<>(started);
		java.util.Collections.reverse(tmp);
		for (ServerMain.Service s : tmp) {
			s.stop(10000);
		}
		started.clear();
		for (String p : properties) {
			System.clearProperty(p);
		}
		properties.clear();
	}

	private static List<String> propertyConstants(Class<?> c) throws IllegalAccessException {
		List<String> ret = new ArrayList<>();
		for (Field f : c.getDeclaredFields()) {
			if (f.getName().startsWith("PROPERTY_") && !f.getName().equals("PROPERTY_PREFIX") && Modifier.isStatic(f.getModifiers())
					&& f.getType() == String.class) {
				f.setAccessible(true);
				ret.add((String) f.get(null));
			}
		}
		return ret;
	}

	@Test
	void everySettingTheCodeReadsIsListed() throws Exception {
		KnownSettings k = KnownSettings.load();
		List<String> missing = new ArrayList<>();
		for (String name : propertyConstants(MqttServer.class)) {
			// the broker's own settings are read under the plain server's prefix only
			boolean brokerLevel = List.of("syncWrites", "maxInflight", "maxQueuedMessages", "queueFullPolicy", "sessionExpiry", "maxOfflineSessions",
					"sweepInterval").contains(name);
			for (String prefix : new String[] { MqttServer.PROPERTY_PREFIX, MqttServer.TLS_PROPERTY_PREFIX }) {
				boolean expected = !brokerLevel || prefix.equals(MqttServer.PROPERTY_PREFIX);
				if (expected && !k.isKnown(prefix + "." + name)) {
					missing.add(prefix + "." + name);
				}
				if (!expected && k.isKnown(prefix + "." + name)) {
					missing.add("(not read) " + prefix + "." + name);
				}
			}
		}
		for (String name : propertyConstants(MqttClient.class)) {
			if (!k.isKnown(MqttClient.PROPERTY_PREFIX + "." + name)) {
				missing.add(MqttClient.PROPERTY_PREFIX + "." + name);
			}
		}
		assertEquals(List.of(), missing);
		// the framework's names under the two prefixes of the broker
		for (String name : new String[] { "port", "dataStore", "authenticationProvider", "secure", "keyStoreName", "keyStorePassword", "configFile" }) {
			assertTrue(k.isKnown("parley.mqtt." + name), name);
			assertTrue(k.isKnown("parley.mqtts." + name), name);
		}
		assertFalse(k.isKnown("parley.mqtt.syncWrite"));
	}

	@Test
	void withoutAKeyStoreOnlyThePlainServerRuns() throws Exception {
		set("parley.mqtt.port", "0");
		set("parley.mqtt.dataStore", temp.resolve("data").toString());
		set("parley.mqtt.allowAnonymous", "true");
		List<ServerMain.Service> services = MqttServer.createServices();
		// the broker and the plain server
		assertEquals(2, services.size());
		startAll(services);
		ServerMain.Service plain = services.get(1);
		assertTrue(plain.port() > 0);
		ByteArrayOutputStream err = new ByteArrayOutputStream();
		assertEquals(0, MqttPub.run(new String[] { "-h", "127.0.0.1", "-p", String.valueOf(plain.port()), "-t", "m/x", "-m", "hi" },
				new ByteArrayInputStream(new byte[0]), new PrintStream(new ByteArrayOutputStream()), new PrintStream(err), n -> null, null),
				err.toString());
	}

	private void startAll(List<ServerMain.Service> services) throws IOException {
		for (ServerMain.Service s : services) {
			s.startAndWait(15000);
			started.add(s);
		}
	}

	private Path makeKeyStore() throws Exception {
		Path keys = temp.resolve("broker.p12");
		Process keytool = new ProcessBuilder(Path.of(System.getProperty("java.home"), "bin", "keytool").toString(), "-genkeypair", "-alias", "broker",
				"-keyalg", "RSA", "-keysize", "2048", "-validity", "2", "-dname", "CN=localhost", "-storetype", "PKCS12", "-keystore",
				keys.toString(), "-storepass", "changeit", "-keypass", "changeit").redirectErrorStream(true).start();
		keytool.getInputStream().readAllBytes();
		assertEquals(0, keytool.waitFor());
		return keys;
	}

	@Test
	void aTlsPortAloneWorksWithNoPlainServer() throws Exception {
		Path keys = makeKeyStore();
		// no parley.mqtt.port: no plain server
		set("parley.mqtts.port", "0");
		set("parley.mqtt.dataStore", temp.resolve("data").toString());
		set("parley.mqtt.allowAnonymous", "true");
		set("parley.mqtts.keyStoreName", keys.toString());
		set("parley.mqtts.keyStorePassword", "changeit");
		set("parley.mqtts.keyStoreType", "PKCS12");
		List<ServerMain.Service> services = MqttServer.createServices();
		// the broker and the TLS server
		assertEquals(2, services.size());
		assertEquals("MQTT broker", services.get(0).name());
		assertEquals("MQTT server (TLS)", services.get(1).name());
		startAll(services);
		int tls = services.get(1).port();
		assertTrue(tls > 0);
		ByteArrayOutputStream err = new ByteArrayOutputStream();
		assertEquals(0, MqttPub.run(new String[] { "-h", "127.0.0.1", "-p", String.valueOf(tls), "--tls", "--insecure", "-t", "only/x", "-m", "tls only", "-r",
				"-q", "1" }, new ByteArrayInputStream(new byte[0]), new PrintStream(new ByteArrayOutputStream()), new PrintStream(err), n -> null, null),
				err.toString());
		ByteArrayOutputStream out = new ByteArrayOutputStream();
		err.reset();
		assertEquals(0, MqttSub.run(new String[] { "-h", "127.0.0.1", "-p", String.valueOf(tls), "--tls", "--insecure", "-t", "only/#", "-C", "1", "-W", "10" },
				new PrintStream(out, true, StandardCharsets.UTF_8), new PrintStream(err), n -> null, null, false), err.toString());
		assertEquals("tls only\n", out.toString(StandardCharsets.UTF_8));
	}

	@Test
	void withNeitherPortConfiguredTheStartIsRefusedAndNamesBothSettings() {
		set("parley.mqtt.dataStore", temp.resolve("data").toString());
		IllegalStateException e = org.junit.jupiter.api.Assertions.assertThrows(IllegalStateException.class, MqttServer::createServices);
		assertTrue(e.getMessage().contains("parley.mqtt.port") && e.getMessage().contains("parley.mqtts.keyStoreName"), e.getMessage());
	}

	@Test
	void theBrokerIsClosedAfterTheServersAndAMissingDataStoreIsRefused() throws Exception {
		set("parley.mqtt.port", "0");
		List<ServerMain.Service> services = MqttServer.createServices();
		java.io.IOException e = org.junit.jupiter.api.Assertions.assertThrows(java.io.IOException.class, () -> services.get(0).startAndWait(15000));
		assertTrue(e.getMessage().contains("parley.mqtt.dataStore"), e.getMessage());
	}

	@Test
	void withAKeyStoreThePlainAndTheTlsServerShareOneBroker() throws Exception {
		Path keys = temp.resolve("broker.p12");
		Process keytool = new ProcessBuilder(Path.of(System.getProperty("java.home"), "bin", "keytool").toString(), "-genkeypair", "-alias", "broker",
				"-keyalg", "RSA", "-keysize", "2048", "-validity", "2", "-dname", "CN=localhost", "-storetype", "PKCS12", "-keystore",
				keys.toString(), "-storepass", "changeit", "-keypass", "changeit").redirectErrorStream(true).start();
		keytool.getInputStream().readAllBytes();
		assertEquals(0, keytool.waitFor());
		set("parley.mqtt.port", "0");
		set("parley.mqtts.port", "0");
		set("parley.mqtt.dataStore", temp.resolve("data").toString());
		// the TLS server reads what it does not set from the plain server's names
		set("parley.mqtt.allowAnonymous", "true");
		set("parley.mqtts.keyStoreName", keys.toString());
		set("parley.mqtts.keyStorePassword", "changeit");
		set("parley.mqtts.keyStoreType", "PKCS12");

		List<ServerMain.Service> services = MqttServer.createServices();
		assertEquals(3, services.size());
		startAll(services);
		int plain = services.get(1).port();
		int tls = services.get(2).port();
		assertTrue(plain > 0 && tls > 0);
		assertNotEquals(plain, tls);

		// published on the plain port, read through the TLS port
		ByteArrayOutputStream err = new ByteArrayOutputStream();
		assertEquals(0, MqttPub.run(new String[] { "-h", "127.0.0.1", "-p", String.valueOf(plain), "-t", "shared/x", "-m", "one broker", "-r", "-q", "1" },
				new ByteArrayInputStream(new byte[0]), new PrintStream(new ByteArrayOutputStream()), new PrintStream(err), n -> null, null),
				err.toString());
		ByteArrayOutputStream out = new ByteArrayOutputStream();
		err.reset();
		assertEquals(0, MqttSub.run(new String[] { "-h", "127.0.0.1", "-p", String.valueOf(tls), "--tls", "--insecure", "-t", "shared/#", "-C", "1", "-W", "10" },
				new PrintStream(out, true, StandardCharsets.UTF_8), new PrintStream(err), n -> null, null, false), err.toString());
		assertEquals("one broker\n", out.toString(StandardCharsets.UTF_8));
	}

	@Test
	void theTlsServerChecksUsersWithThePlainServersRegistry() throws Exception {
		Path keys = temp.resolve("broker.p12");
		Process keytool = new ProcessBuilder(Path.of(System.getProperty("java.home"), "bin", "keytool").toString(), "-genkeypair", "-alias", "broker",
				"-keyalg", "RSA", "-keysize", "2048", "-validity", "2", "-dname", "CN=localhost", "-storetype", "PKCS12", "-keystore",
				keys.toString(), "-storepass", "changeit", "-keypass", "changeit").redirectErrorStream(true).start();
		keytool.getInputStream().readAllBytes();
		assertEquals(0, keytool.waitFor());
		Path users = temp.resolve("users.txt");
		java.nio.file.Files.writeString(users, "tony,secret,\n");
		set("parley.mqtt.port", "0");
		set("parley.mqtts.port", "0");
		set("parley.mqtt.dataStore", temp.resolve("data").toString());
		set("parley.mqtt.authenticationProvider", us.bringardner.parley.net.server.FileUserRegistry.class.getName());
		set("parley.mqtt.file", users.toString());
		set("parley.mqtts.keyStoreName", keys.toString());
		set("parley.mqtts.keyStorePassword", "changeit");
		set("parley.mqtts.keyStoreType", "PKCS12");
		List<ServerMain.Service> services = MqttServer.createServices();
		startAll(services);
		int tls = services.get(2).port();
		ByteArrayOutputStream err = new ByteArrayOutputStream();
		assertEquals(0, MqttPub.run(new String[] { "-h", "127.0.0.1", "-p", String.valueOf(tls), "--tls", "--insecure", "-t", "u/x", "-m", "m", "-u",
				"tony", "-P", "secret" }, new ByteArrayInputStream(new byte[0]), new PrintStream(new ByteArrayOutputStream()), new PrintStream(err), n -> null,
				null), err.toString());
		err.reset();
		assertEquals(1, MqttPub.run(new String[] { "-h", "127.0.0.1", "-p", String.valueOf(tls), "--tls", "--insecure", "-t", "u/x", "-m", "m", "-u",
				"tony", "-P", "wrong" }, new ByteArrayInputStream(new byte[0]), new PrintStream(new ByteArrayOutputStream()), new PrintStream(err), n -> null,
				null));
		assertTrue(err.toString().contains("BAD_USER_NAME_OR_PASSWORD"), err.toString());
		// and no user is not allowed, as the plain server does not allow it
		err.reset();
		assertEquals(1, MqttPub.run(new String[] { "-h", "127.0.0.1", "-p", String.valueOf(services.get(1).port()), "-t", "u/x", "-m", "m" },
				new ByteArrayInputStream(new byte[0]), new PrintStream(new ByteArrayOutputStream()), new PrintStream(err), n -> null, null));
	}

	@Test
	void aKeyStoreThatCannotBeUsedStopsTheTlsServerFromStarting() throws Exception {
		set("parley.mqtt.port", "0");
		set("parley.mqtts.port", "0");
		set("parley.mqtt.dataStore", temp.resolve("data").toString());
		set("parley.mqtts.keyStoreName", temp.resolve("not-there.p12").toString());
		set("parley.mqtts.keyStorePassword", "changeit");
		List<ServerMain.Service> services = MqttServer.createServices();
		assertEquals(3, services.size());
		services.get(0).startAndWait(15000);
		started.add(services.get(0));
		services.get(1).startAndWait(15000);
		started.add(services.get(1));
		boolean failed = false;
		try {
			services.get(2).startAndWait(15000);
			started.add(services.get(2));
		} catch (IOException | RuntimeException e) {
			failed = true;
		}
		assertTrue(failed, "the TLS server started with a key store that is not there");
	}
}
