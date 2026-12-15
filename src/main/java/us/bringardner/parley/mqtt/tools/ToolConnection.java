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

import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.security.cert.X509Certificate;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.function.Function;
import java.util.function.Supplier;

import javax.net.ssl.TrustManager;
import javax.net.ssl.X509ExtendedTrustManager;
import javax.net.ssl.SSLEngine;

import us.bringardner.parley.mqtt.MqttClient;
import us.bringardner.parley.net.sasl.ISaslClient;
import us.bringardner.parley.net.sasl.SaslClients;

/**
 * The connection and login options both tools take (host, port, client ID, session, protocol version, user and password, TLS, SASL
 * and a will), and the client they describe.
 *
 * @author Tony Bringardner
 */
public final class ToolConnection {

	/** The environment variable that holds the password when -P is not given */
	public static final String PASSWORD_ENVIRONMENT_VARIABLE = "MQTT_PASSWORD";

	public static final int PLAIN_PORT = 1883;
	public static final int TLS_PORT = 8883;
	/** Seconds, as in the mosquitto tools */
	public static final int DEFAULT_KEEP_ALIVE = 60;
	/** Seconds to connect, and to wait for the broker's answers */
	public static final int DEFAULT_TIMEOUT = 30;

	private ToolConnection() {
	}

	/** @return the options of the connection, to be put in a tool's options with its own */
	public static List<ToolOptions.Spec> specs() {
		List<ToolOptions.Spec> ret = new ArrayList<>();
		ret.add(ToolOptions.Spec.value('h', "host", "HOST", "the broker's host (localhost)"));
		ret.add(ToolOptions.Spec.value('p', "port", "PORT", "the broker's port (1883, or 8883 with --tls)"));
		ret.add(ToolOptions.Spec.value('i', "id", "ID", "the client ID (the broker makes one)"));
		ret.add(ToolOptions.Spec.flag('c', "disable-clean-session", "keep the session at the broker (needs --id)"));
		ret.add(ToolOptions.Spec.value('k', "keepalive", "SECONDS", "the keep alive (" + DEFAULT_KEEP_ALIVE + ")"));
		ret.add(ToolOptions.Spec.value('V', "protocol-version", "VERSION", "3.1.1 (or 4), or 5 (5 with --sasl)"));
		ret.add(ToolOptions.Spec.value('u', "username", "USER", "the user name"));
		ret.add(ToolOptions.Spec.value('P', "pw", "PASSWORD",
				"the password; without it " + PASSWORD_ENVIRONMENT_VARIABLE + " is used, then a prompt if there is a console"));
		ret.add(ToolOptions.Spec.flag((char) 0, "tls", "use TLS"));
		ret.add(ToolOptions.Spec.value((char) 0, "keystore", "FILE", "the key store with the client certificate"));
		ret.add(ToolOptions.Spec.value((char) 0, "keystore-password", "PASSWORD", "the key store's password"));
		ret.add(ToolOptions.Spec.value((char) 0, "keystore-type", "TYPE", "the key store's type (the default of the JVM)"));
		ret.add(ToolOptions.Spec.flag((char) 0, "insecure", "do not check the broker's certificate"));
		ret.add(ToolOptions.Spec.value((char) 0, "sasl", "MECHANISM", "authenticate with a SASL mechanism, such as SCRAM-SHA-256 (MQTT 5.0)"));
		ret.add(ToolOptions.Spec.value((char) 0, "timeout", "SECONDS", "how long to wait to connect and for the broker's answers (" + DEFAULT_TIMEOUT + ")"));
		ret.add(ToolOptions.Spec.value((char) 0, "will-topic", "TOPIC", "the topic of a will"));
		ret.add(ToolOptions.Spec.value((char) 0, "will-payload", "TEXT", "the payload of the will (empty)"));
		ret.add(ToolOptions.Spec.value((char) 0, "will-qos", "QOS", "the QoS of the will (0)"));
		ret.add(ToolOptions.Spec.flag((char) 0, "will-retain", "the broker retains the will"));
		return ret;
	}

	/**
	 * Makes the client the options describe; it is not connected.
	 *
	 * @param env the environment variables
	 * @param passwordPrompt asks for a password; null when there is nobody to ask
	 * @throws UsageException if the options don't go together
	 */
	public static MqttClient create(ToolOptions o, Function<String, String> env, Supplier<String> passwordPrompt) throws UsageException {
		MqttClient c = new MqttClient();
		boolean tls = o.has("tls");
		if (!tls && (o.has("keystore") || o.has("keystore-password") || o.has("keystore-type") || o.has("insecure"))) {
			throw new UsageException("--keystore, --keystore-password, --keystore-type and --insecure need --tls");
		}
		c.setHost(o.get("host", "localhost"));
		c.setPort(o.getInt("port", tls ? TLS_PORT : PLAIN_PORT, 1, 65535));
		String id = o.get("id");
		if (id != null) {
			c.setClientId(id);
		}
		if (o.has("disable-clean-session")) {
			if (id == null || id.isEmpty()) {
				throw new UsageException("--disable-clean-session needs --id: the broker keeps the session under the client ID");
			}
			c.setCleanSession(false);
		}
		c.setKeepAlive(1000L * o.getInt("keepalive", DEFAULT_KEEP_ALIVE, 0, 65535));
		long timeout = 1000L * o.getInt("timeout", DEFAULT_TIMEOUT, 1, 86400);
		c.setConnectTimeout(timeout);
		c.setResponseTimeout(timeout);

		String sasl = o.get("sasl");
		Integer version = protocolVersion(o.get("protocol-version"));
		if (sasl != null) {
			if (version != null && version != 5) {
				throw new UsageException("--sasl needs MQTT 5.0");
			}
			version = 5;
		}
		if (version != null) {
			c.setProtocolVersion(version);
		}

		String user = o.get("username");
		String password = o.get("pw");
		if (user != null && password == null) {
			password = env.apply(PASSWORD_ENVIRONMENT_VARIABLE);
			if (password == null && passwordPrompt != null) {
				password = passwordPrompt.get();
			}
		}
		if (sasl != null) {
			if (user == null || password == null) {
				throw new UsageException("--sasl needs --username and a password");
			}
			if (SaslClients.create(sasl, user, password) == null) {
				throw new UsageException("Not a mechanism this tool can use: " + sasl);
			}
			final String mechanism = sasl;
			final String u = user;
			final String p = password;
			c.setAuthentication(() -> {
				ISaslClient made = SaslClients.create(mechanism, u, p);
				return made;
			});
		} else {
			if (user != null) {
				c.setUserName(user);
			}
			if (password != null) {
				c.setPassword(password);
			}
		}

		if (tls) {
			c.setSecure(true);
			if (o.has("keystore")) {
				c.setKeyStoreFileName(o.get("keystore"));
			}
			if (o.has("keystore-password")) {
				c.setKeyStorePassword(o.get("keystore-password"));
			}
			if (o.has("keystore-type")) {
				c.setKeyStoreType(o.get("keystore-type"));
			}
			if (o.has("insecure")) {
				c.setTrustManagers(new TrustManager[] { new TrustEverything() });
			}
		}

		String willTopic = o.get("will-topic");
		if (willTopic != null) {
			int qos = o.getInt("will-qos", 0, 0, 2);
			c.setWill(willTopic, o.get("will-payload", "").getBytes(StandardCharsets.UTF_8), qos, o.has("will-retain"));
		} else if (o.has("will-payload") || o.has("will-qos") || o.has("will-retain")) {
			throw new UsageException("A will needs --will-topic");
		}
		return c;
	}

	/** @return asks for a password on the console; null if there is no console to ask on */
	public static Supplier<String> consolePrompt() {
		if (System.console() == null) {
			return null;
		}
		return () -> {
			char[] p = System.console().readPassword("Password: ");
			return p == null ? null : new String(p);
		};
	}

	/** @return 4 or 5; null if the option was not given */
	static Integer protocolVersion(String v) throws UsageException {
		if (v == null) {
			return null;
		}
		switch (v.trim().toLowerCase(Locale.ROOT)) {
		case "3.1.1":
		case "311":
		case "4":
		case "mqttv311":
			return 4;
		case "5":
		case "5.0":
		case "mqttv5":
			return 5;
		default:
			throw new UsageException("The protocol version is 3.1.1 (or 4) or 5: " + v);
		}
	}

	/**
	 * For --insecure: neither the broker's certificate nor its name is checked (an X509ExtendedTrustManager, because JSSE checks the
	 * name itself around a plain X509TrustManager)
	 */
	private static final class TrustEverything extends X509ExtendedTrustManager {
		@Override
		public void checkClientTrusted(X509Certificate[] chain, String authType) {
		}

		@Override
		public void checkServerTrusted(X509Certificate[] chain, String authType) {
		}

		@Override
		public void checkClientTrusted(X509Certificate[] chain, String authType, Socket socket) {
		}

		@Override
		public void checkServerTrusted(X509Certificate[] chain, String authType, Socket socket) {
		}

		@Override
		public void checkClientTrusted(X509Certificate[] chain, String authType, SSLEngine engine) {
		}

		@Override
		public void checkServerTrusted(X509Certificate[] chain, String authType, SSLEngine engine) {
		}

		@Override
		public X509Certificate[] getAcceptedIssuers() {
			return new X509Certificate[0];
		}
	}
}
