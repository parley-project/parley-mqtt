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

import java.lang.reflect.Field;
import java.lang.reflect.Modifier;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Properties;
import java.util.Set;
import java.util.TreeSet;

import org.junit.jupiter.api.Test;

import us.bringardner.parley.core.setting.SettingDescriptor;
import us.bringardner.parley.files.FileSource;
import us.bringardner.parley.files.memory.MemoryFileSourceFactory;
import us.bringardner.parley.net.server.KnownSettings;

/**
 * The settings of the broker and the client are all described ({@code getSettingDescriptors}) and all listed
 * ({@code META-INF/parley/settings.list}), and what a running broker and client read is listed.
 *
 * @author Tony Bringardner
 */
class MqttSettingsTest {

	/** Read under the plain server's prefix only: the plain server makes the broker */
	private static final List<String> BROKER_LEVEL = List.of("syncWrites", "maxInflight", "maxQueuedMessages", "queueFullPolicy", "sessionExpiry",
			"maxOfflineSessions", "sweepInterval");
	private static final List<String> TLS_KEYS = List.of("secure", "keyStoreName", "keyStorePassword", "keyStoreType", "algorithm", "protocol");

	private static Set<String> propertyConstants(Class<?> c) throws IllegalAccessException {
		Set<String> ret = new TreeSet<>();
		for (Field f : c.getDeclaredFields()) {
			if (f.getName().startsWith("PROPERTY_") && !f.getName().equals("PROPERTY_PREFIX") && Modifier.isStatic(f.getModifiers())
					&& f.getType() == String.class) {
				f.setAccessible(true);
				ret.add((String) f.get(null));
			}
		}
		return ret;
	}

	private static Set<String> keys(List<SettingDescriptor> descriptors) {
		Set<String> ret = new TreeSet<>();
		for (SettingDescriptor d : descriptors) {
			assertTrue(ret.add(d.getKey()), "listed twice: " + d.getKey());
		}
		return ret;
	}

	@Test
	void theServerDescribesEverySettingItReads() throws Exception {
		MqttServer s = new MqttServer();
		Set<String> keys = keys(s.getSettingDescriptors());
		Set<String> missing = new TreeSet<>(propertyConstants(MqttServer.class));
		missing.removeAll(keys);
		assertEquals(Set.of(), missing, "settings with no descriptor");
		// the framework's settings are described too
		for (String k : new String[] { "port", "dataStore", "maxIdleTime", "requireTls" }) {
			assertTrue(keys.contains(k), k);
		}
		// and the TLS settings, which the framework leaves out
		for (String k : TLS_KEYS) {
			assertTrue(keys.contains(k), k);
		}
	}

	@Test
	void theClientDescribesEverySettingItReads() throws Exception {
		MqttClient c = new MqttClient();
		try {
			Set<String> keys = keys(c.getSettingDescriptors());
			Set<String> missing = new TreeSet<>(propertyConstants(MqttClient.class));
			missing.removeAll(keys);
			assertEquals(Set.of(), missing, "settings with no descriptor");
			for (String k : TLS_KEYS) {
				assertTrue(keys.contains(k), k);
			}
		} finally {
			c.close();
		}
	}

	/** What a descriptor shows is something it accepts back, and its default is a value it accepts */
	private static void roundTrip(SettingDescriptor d, String where) {
		assertNull(d.check(d.getDefaultValue()), where + " " + d.getKey() + " default");
		String before = d.currentValue();
		if (before == null) {
			return;
		}
		assertNull(d.check(before), where + " " + d.getKey() + " current value " + before);
		try {
			d.apply(before);
		} catch (IllegalArgumentException e) {
			// a descriptor with no setter
			assertTrue(e.getMessage().contains("can't be set"), where + " " + d.getKey() + ": " + e.getMessage());
			return;
		}
		assertEquals(before, d.currentValue(), where + " " + d.getKey());
	}

	@Test
	void aDescriptorGetsAndSetsItsSetting() throws Exception {
		MqttServer s = new MqttServer();
		for (SettingDescriptor d : s.getSettingDescriptors()) {
			if (!d.getKey().equals("dataStore")) {
				roundTrip(d, "server");
			}
		}
		MqttClient c = new MqttClient();
		try {
			for (SettingDescriptor d : c.getSettingDescriptors()) {
				roundTrip(d, "client");
			}
		} finally {
			c.close();
		}
	}

	@Test
	void everyDescribedSettingIsListed() throws Exception {
		KnownSettings k = KnownSettings.load();
		MqttServer s = new MqttServer();
		List<String> missing = new ArrayList<>();
		for (String key : keys(s.getSettingDescriptors())) {
			if (!k.isKnown("parley.mqtt." + key)) {
				missing.add("parley.mqtt." + key);
			}
			// the TLS server has the settings of the plain one, except the broker's own
			if (!BROKER_LEVEL.contains(key) && !k.isKnown("parley.mqtts." + key)) {
				missing.add("parley.mqtts." + key);
			}
		}
		MqttClient c = new MqttClient();
		try {
			for (String key : keys(c.getSettingDescriptors())) {
				if (!k.isKnown("parley.mqtt.client." + key)) {
					missing.add("parley.mqtt.client." + key);
				}
			}
		} finally {
			c.close();
		}
		assertEquals(List.of(), missing);
		assertFalse(k.isKnown("parley.mqtt.nonsense"));
	}

	/** Every name a running broker and client read is in the lists */
	@Test
	void whatARunningBrokerAndClientReadIsListed() throws Exception {
		KnownSettings k = KnownSettings.load();
		KnownSettings.RecordingProperties recording = new KnownSettings.RecordingProperties();
		Properties saved = System.getProperties();
		recording.putAll(saved);
		System.setProperties(recording);
		MqttServer s = null;
		MqttClient c = null;
		try {
			FileSource root = new MemoryFileSourceFactory().createFileSource("/mqtt-settings-test-" + System.nanoTime());
			root.mkdirs();
			s = new MqttServer();
			s.setDataStore(root);
			s.setPort(0);
			s.setAllowAnonymous(true);
			s.startAndWait(15000);
			c = MqttClient.create("127.0.0.1", s.getLocalPort(), "settings");
			c.setProtocolVersion(5);
			c.connectAndWait();
			c.subscribeAndWait("a/#", 1);
			c.publishAndWait("a/b", "x".getBytes(StandardCharsets.UTF_8), 1, true);
			c.disconnectAndWait();
		} finally {
			if (c != null) {
				c.close();
			}
			if (s != null && s.isRunning()) {
				s.stop();
				long end = System.currentTimeMillis() + 15000;
				while (s.isRunning() && System.currentTimeMillis() < end) {
					Thread.sleep(20);
				}
			}
			System.setProperties(saved);
		}
		List<String> asked = new ArrayList<>(recording.asked());
		asked.removeIf(n -> !n.startsWith("parley."));
		assertTrue(asked.contains("parley.mqtt.port") || asked.contains("parley.mqtt.maxInflight"), asked.toString());
		assertEquals(List.of(), k.undeclared(asked));
		assertFalse(new HashSet<>(asked).isEmpty());
	}

	/** keeps the import used when the test above needs a plain socket probe */
	@SuppressWarnings("unused")
	private static void unused(Socket s) {
	}
}
