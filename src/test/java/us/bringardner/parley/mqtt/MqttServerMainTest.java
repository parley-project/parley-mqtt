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
import static org.junit.jupiter.api.Assertions.assertThrows;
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
import us.bringardner.parley.net.server.ListenerInfo;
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
			if (!k.isKnown(MqttServer.PROPERTY_PREFIX + "." + name)) {
				missing.add(MqttServer.PROPERTY_PREFIX + "." + name);
			}
		}
		for (String name : propertyConstants(MqttClient.class)) {
			if (!k.isKnown(MqttClient.PROPERTY_PREFIX + "." + name)) {
				missing.add(MqttClient.PROPERTY_PREFIX + "." + name);
			}
		}
		assertEquals(List.of(), missing);
		// the framework's names under the prefix of the broker, the listeners' among them
		for (String name : new String[] { "port", "dataStore", "authenticationProvider", "secure", "keyStoreName", "keyStorePassword", "configFile",
				"listeners", "listenerRetryInterval", "listener.tls.maxConnections", "listener.tls.optional", "listener.tls.retryInterval" }) {
			assertTrue(k.isKnown("parley.mqtt." + name), name);
		}
		assertFalse(k.isKnown("parley.mqtt.syncWrite"));
		// one prefix: the TLS port is a listener of the same server
		assertFalse(k.isKnown("parley.mqtts.port"));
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

	private void useKeyStore(Path keys) {
		set("parley.mqtt.keyStoreName", keys.toString());
		set("parley.mqtt.keyStorePassword", "changeit");
		set("parley.mqtt.keyStoreType", "PKCS12");
	}

	private static int pub(String[] args) throws Exception {
		return pub(args, new ByteArrayOutputStream());
	}

	private static int pub(String[] args, ByteArrayOutputStream err) throws Exception {
		return MqttPub.run(args, new ByteArrayInputStream(new byte[0]), new PrintStream(new ByteArrayOutputStream()), new PrintStream(err), n -> null, null);
	}

	/** @return what the first retained message of the topic filter is, read from the port (TLS or not) */
	private static String sub(int port, boolean tls, String filter) throws Exception {
		ByteArrayOutputStream out = new ByteArrayOutputStream();
		ByteArrayOutputStream err = new ByteArrayOutputStream();
		String[] args = tls ? new String[] { "-h", "127.0.0.1", "-p", String.valueOf(port), "--tls", "--insecure", "-t", filter, "-C", "1", "-W", "10" }
				: new String[] { "-h", "127.0.0.1", "-p", String.valueOf(port), "-t", filter, "-C", "1", "-W", "10" };
		assertEquals(0, MqttSub.run(args, new PrintStream(out, true, StandardCharsets.UTF_8), new PrintStream(err), n -> null, null, false), err.toString());
		return out.toString(StandardCharsets.UTF_8);
	}

	/** main runs one server, which listens on its own port */
	@Test
	void aPlainPortIsOneServerOnItsOwnPort() throws Exception {
		set("parley.mqtt.port", "0");
		set("parley.mqtt.dataStore", temp.resolve("data").toString());
		set("parley.mqtt.allowAnonymous", "true");
		List<ServerMain.Service> services = MqttServer.createServices();
		assertEquals(1, services.size());
		assertEquals("MQTT server", services.get(0).name());
		startAll(services);
		ServerMain.Service server = services.get(0);
		assertTrue(server.port() > 0);
		assertEquals(1, server.listeners().size());
		assertEquals(server.port(), server.listeners().get(0).getPort());
		ByteArrayOutputStream err = new ByteArrayOutputStream();
		assertEquals(0, pub(new String[] { "-h", "127.0.0.1", "-p", String.valueOf(server.port()), "-t", "m/x", "-m", "hi" }, err), err.toString());
	}

	/** A TLS-only broker is its own port made secure: no listener and no second server */
	@Test
	void aTlsOnlyBrokerIsItsOwnPortSecure() throws Exception {
		set("parley.mqtt.port", "0");
		set("parley.mqtt.secure", "true");
		set("parley.mqtt.dataStore", temp.resolve("data").toString());
		set("parley.mqtt.allowAnonymous", "true");
		useKeyStore(makeKeyStore());
		List<ServerMain.Service> services = MqttServer.createServices();
		assertEquals(1, services.size());
		startAll(services);
		int tls = services.get(0).port();
		assertTrue(tls > 0);
		assertEquals(1, services.get(0).listeners().size());
		assertTrue(services.get(0).listeners().get(0).isSecure());
		ByteArrayOutputStream err = new ByteArrayOutputStream();
		assertEquals(0, pub(new String[] { "-h", "127.0.0.1", "-p", String.valueOf(tls), "--tls", "--insecure", "-t", "only/x", "-m", "tls only", "-r", "-q",
				"1" }, err), err.toString());
		assertEquals("tls only\n", sub(tls, true, "only/#"));
	}

	/** The own port plain and a TLS listener: one server, one broker, two ports */
	@Test
	void aPlainPortAndATlsListenerShareOneBroker() throws Exception {
		set("parley.mqtt.port", "0");
		set("parley.mqtt.listeners", "tls,0,127.0.0.1,true");
		set("parley.mqtt.dataStore", temp.resolve("data").toString());
		set("parley.mqtt.allowAnonymous", "true");
		useKeyStore(makeKeyStore());

		List<ServerMain.Service> services = MqttServer.createServices();
		assertEquals(1, services.size());
		startAll(services);
		List<ListenerInfo> ports = services.get(0).listeners();
		assertEquals(2, ports.size());
		assertEquals("main", ports.get(0).getName());
		assertFalse(ports.get(0).isSecure());
		assertEquals("tls", ports.get(1).getName());
		assertTrue(ports.get(1).isSecure());
		assertNotEquals(ports.get(0).getPort(), ports.get(1).getPort());

		// published on the plain port, read through the TLS port
		ByteArrayOutputStream err = new ByteArrayOutputStream();
		assertEquals(0, pub(new String[] { "-h", "127.0.0.1", "-p", String.valueOf(ports.get(0).getPort()), "-t", "shared/x", "-m", "one broker", "-r", "-q",
				"1" }, err), err.toString());
		assertEquals("one broker\n", sub(ports.get(1).getPort(), true, "shared/#"));
	}

	/** Every port checks users with the registry of the one server */
	@Test
	void everyPortChecksUsersWithTheRegistryOfTheServer() throws Exception {
		Path users = temp.resolve("users.txt");
		java.nio.file.Files.writeString(users, "tony,secret,\n");
		set("parley.mqtt.port", "0");
		set("parley.mqtt.listeners", "tls,0,127.0.0.1,true");
		set("parley.mqtt.dataStore", temp.resolve("data").toString());
		set("parley.mqtt.authenticationProvider", us.bringardner.parley.net.server.FileUserRegistry.class.getName());
		set("parley.mqtt.file", users.toString());
		useKeyStore(makeKeyStore());
		List<ServerMain.Service> services = MqttServer.createServices();
		startAll(services);
		int plain = services.get(0).listeners().get(0).getPort();
		int tls = services.get(0).listeners().get(1).getPort();
		ByteArrayOutputStream err = new ByteArrayOutputStream();
		assertEquals(0, pub(new String[] { "-h", "127.0.0.1", "-p", String.valueOf(tls), "--tls", "--insecure", "-t", "u/x", "-m", "m", "-u", "tony", "-P",
				"secret" }, err), err.toString());
		err.reset();
		assertEquals(1, pub(new String[] { "-h", "127.0.0.1", "-p", String.valueOf(tls), "--tls", "--insecure", "-t", "u/x", "-m", "m", "-u", "tony", "-P",
				"wrong" }, err));
		assertTrue(err.toString().contains("BAD_USER_NAME_OR_PASSWORD"), err.toString());
		// and no user is not allowed on either port
		err.reset();
		assertEquals(1, pub(new String[] { "-h", "127.0.0.1", "-p", String.valueOf(plain), "-t", "u/x", "-m", "m" }, err));
		err.reset();
		assertEquals(1, pub(new String[] { "-h", "127.0.0.1", "-p", String.valueOf(tls), "--tls", "--insecure", "-t", "u/x", "-m", "m" }, err));
	}

	@Test
	void withoutAPortConfiguredTheServerIsOnTheDefaultPort() {
		set("parley.mqtt.dataStore", temp.resolve("data").toString());
		List<ServerMain.Service> services = MqttServer.createServices();
		assertEquals(1, services.size());
		assertEquals(MqttServer.DEFAULT_PORT, 1883);
	}

	/** The own port is required: when it can't be opened the start fails, naming it */
	@Test
	void anOwnPortThatCannotBeOpenedStopsTheStart() throws Exception {
		try (java.net.ServerSocket busy = new java.net.ServerSocket(0)) {
			set("parley.mqtt.port", String.valueOf(busy.getLocalPort()));
			set("parley.mqtt.dataStore", temp.resolve("data").toString());
			List<ServerMain.Service> services = MqttServer.createServices();
			assertThrows(IOException.class, () -> services.get(0).startAndWait(15000));
		}
	}

	/** A start with no settings but the data store refuses anonymous clients */
	@Test
	void aDefaultStartRefusesAnonymousClients() throws Exception {
		set("parley.mqtt.port", "0");
		set("parley.mqtt.dataStore", temp.resolve("data").toString());
		List<ServerMain.Service> services = MqttServer.createServices();
		startAll(services);
		ByteArrayOutputStream err = new ByteArrayOutputStream();
		assertEquals(1, pub(new String[] { "-h", "127.0.0.1", "-p", String.valueOf(services.get(0).port()), "-t", "m/x", "-m", "hi" }, err));
	}

	@Test
	void aMissingDataStoreIsRefused() throws Exception {
		set("parley.mqtt.port", "0");
		List<ServerMain.Service> services = MqttServer.createServices();
		IOException e = assertThrows(IOException.class, () -> services.get(0).startAndWait(15000));
		assertTrue(e.getMessage().contains("parley.mqtt.dataStore"), e.getMessage());
	}

	@Test
	void aKeyStoreThatCannotBeUsedStopsTheStart() throws Exception {
		set("parley.mqtt.port", "0");
		set("parley.mqtt.listeners", "tls,0,127.0.0.1,true");
		set("parley.mqtt.dataStore", temp.resolve("data").toString());
		set("parley.mqtt.keyStoreName", temp.resolve("not-there.p12").toString());
		set("parley.mqtt.keyStorePassword", "changeit");
		List<ServerMain.Service> services = MqttServer.createServices();
		assertThrows(IOException.class, () -> services.get(0).startAndWait(15000));
	}

	/** An optional TLS listener that can't open is down, and the broker serves the plain port */
	@Test
	void anOptionalListenerThatCannotOpenLeavesTheOthersRunning() throws Exception {
		set("parley.mqtt.port", "0");
		// no key store: the secure listener can't open
		set("parley.mqtt.listeners", "tls,0,127.0.0.1,true");
		set("parley.mqtt.listener.tls.optional", "true");
		set("parley.mqtt.dataStore", temp.resolve("data").toString());
		set("parley.mqtt.allowAnonymous", "true");
		List<ServerMain.Service> services = MqttServer.createServices();
		startAll(services);
		List<ListenerInfo> ports = services.get(0).listeners();
		assertTrue(ports.get(0).isOpen());
		assertFalse(ports.get(1).isOpen());
		ByteArrayOutputStream err = new ByteArrayOutputStream();
		assertEquals(0, pub(new String[] { "-h", "127.0.0.1", "-p", String.valueOf(ports.get(0).getPort()), "-t", "m/x", "-m", "hi" }, err), err.toString());
	}

	/** Without main: a server made in code starts with its start() and does everything that is configured */
	@Test
	void aServerMadeInCodeStartsOnAllItsPorts() throws Exception {
		Path keys = makeKeyStore();
		us.bringardner.parley.files.FileSource root = new us.bringardner.parley.files.memory.MemoryFileSourceFactory()
				.createFileSource("/main-test-" + System.nanoTime());
		root.mkdirs();
		MqttServer s = new MqttServer();
		try {
			s.setPort(0);
			s.setDataStore(root);
			s.setAllowAnonymous(true);
			s.setKeyStoreType("PKCS12");
			s.setKeyStoreFileName(keys.toString());
			s.setKeyStorePassword("changeit");
			s.setListenersSetting("tls,0,127.0.0.1,true");
			s.startAndWait(15000);
			List<ListenerInfo> ports = s.getListenerInfo();
			assertEquals(2, ports.size());
			ByteArrayOutputStream err = new ByteArrayOutputStream();
			assertEquals(0, pub(new String[] { "-h", "127.0.0.1", "-p", String.valueOf(ports.get(0).getPort()), "-t", "c/x", "-m", "from code", "-r", "-q", "1" },
					err), err.toString());
			assertEquals("from code\n", sub(ports.get(1).getPort(), true, "c/#"));
		} finally {
			s.stop(10000, false);
		}
	}
}
