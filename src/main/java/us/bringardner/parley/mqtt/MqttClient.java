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

import java.io.IOException;
import java.io.InterruptedIOException;
import java.net.SocketTimeoutException;
import java.io.UncheckedIOException;
import javax.net.ssl.SSLContext;
import us.bringardner.parley.core.hub.Hubs;
import us.bringardner.parley.core.hub.HubTlsProfile;
import us.bringardner.parley.core.hub.HubProcessor;
import us.bringardner.parley.core.hub.HubOwner;
import us.bringardner.parley.core.hub.HubListener;
import us.bringardner.parley.core.hub.HubConnection;
import us.bringardner.parley.core.hub.Hub;
import java.net.SocketTimeoutException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

import us.bringardner.parley.core.NamedExecutors;
import us.bringardner.parley.core.NamedThreadFactory;
import us.bringardner.parley.core.SecureBaseObject;
import us.bringardner.parley.core.setting.SettingDescriptor;
import us.bringardner.parley.core.setting.SettingType;
import us.bringardner.parley.core.util.Durations;
import us.bringardner.parley.mqtt.codec.MqttDecoder;
import us.bringardner.parley.mqtt.codec.MqttFrameDecoder;
import us.bringardner.parley.mqtt.codec.MqttHubDecoder;
import us.bringardner.parley.mqtt.packet.AuthPacket;
import us.bringardner.parley.mqtt.packet.ConnAckPacket;
import us.bringardner.parley.mqtt.packet.ConnectPacket;
import us.bringardner.parley.mqtt.packet.ConnectReturnCode;
import us.bringardner.parley.mqtt.packet.DisconnectPacket;
import us.bringardner.parley.mqtt.packet.MqttPacket;
import us.bringardner.parley.mqtt.packet.MqttProperties;
import us.bringardner.parley.mqtt.packet.PropertyId;
import us.bringardner.parley.mqtt.packet.ReasonCode;
import us.bringardner.parley.mqtt.packet.PingReqPacket;
import us.bringardner.parley.mqtt.packet.PubAckPacket;
import us.bringardner.parley.mqtt.packet.PubCompPacket;
import us.bringardner.parley.mqtt.packet.PubRecPacket;
import us.bringardner.parley.mqtt.packet.PubRelPacket;
import us.bringardner.parley.mqtt.packet.PublishPacket;
import us.bringardner.parley.mqtt.packet.SubAckPacket;
import us.bringardner.parley.mqtt.packet.SubscribePacket;
import us.bringardner.parley.mqtt.packet.Subscription;
import us.bringardner.parley.mqtt.packet.UnsubAckPacket;
import us.bringardner.parley.mqtt.packet.UnsubscribePacket;
import us.bringardner.parley.mqtt.session.ClientState;
import us.bringardner.parley.mqtt.session.MemoryClientState;
import us.bringardner.parley.mqtt.session.OutboundMessage;
import us.bringardner.parley.net.sasl.ISaslClient;
import us.bringardner.parley.net.sasl.SaslException;

/**
 * An MQTT 3.1.1 client on a parley-core {@link Hub}.
 * <p>
 * <b>Calls.</b> {@link #connect()}, {@link #publish}, {@link #subscribe} and {@link #unsubscribe} return a future that completes
 * when the broker answers (CONNACK, PUBACK or PUBCOMP, SUBACK, UNSUBACK; a QoS 0 publish when it is written). The methods with the
 * suffix AndWait call the future and wait for it up to the response timeout; they hold no logic of their own, and they may not be
 * called from a listener (they throw IllegalStateException), which would stop the thread that delivers the answer.
 * <p>
 * <b>Messages</b> come to one {@link MqttMessageListener}; the application sorts them by topic. A QoS 1 or 2 message is
 * acknowledged after the listener returns.
 * <p>
 * <b>State.</b> What the client must remember for QoS 1 and 2 is in a {@link ClientState}, in memory unless another is given.
 * With clean session off, a reconnect sends again what was not completed, with DUP set. With clean session on, the state ends
 * with each connection.
 * <p>
 * <b>Reconnect</b> is off unless the {@value #PROPERTY_RECONNECT} setting is true. A connection that was working, or an automatic
 * attempt, that fails is tried again after a growing delay. A first {@link #connect()} that fails, or one the broker refuses,
 * is not retried. After an automatic reconnect with a clean session (or a broker that lost the session) the client subscribes
 * again to what it had subscribed to.
 * <p>
 * Settings have the prefix {@value #PROPERTY_PREFIX}; TLS is the base object's {@code secure} setting and SSL context.
 *
 * @author Tony Bringardner
 */
public class MqttClient extends SecureBaseObject implements AutoCloseable {

	public static final String PROPERTY_PREFIX = "parley.mqtt.client";

	public static final String PROPERTY_HOST = "host";
	public static final String DEFAULT_HOST = "localhost";
	public static final String PROPERTY_PORT = "port";
	public static final int DEFAULT_PORT = 1883;
	/** Setting: the client ID; empty asks the broker to make one, which it does only for a clean session */
	public static final String PROPERTY_CLIENT_ID = "clientId";
	public static final String DEFAULT_CLIENT_ID = "";
	public static final String PROPERTY_CLEAN_SESSION = "cleanSession";
	public static final boolean DEFAULT_CLEAN_SESSION = true;
	/** Setting: how long the connection may be silent before the client sends PINGREQ; 0 turns keep alive off */
	/** Setting: the MQTT protocol level to ask for, 4 for MQTT 3.1.1 or 5 for MQTT 5.0; there is no fallback if the broker refuses it */
	public static final String PROPERTY_PROTOCOL_VERSION = "protocolVersion";
	public static final int DEFAULT_PROTOCOL_VERSION = 4;
	public static final String PROPERTY_KEEP_ALIVE = "keepAlive";
	public static final long DEFAULT_KEEP_ALIVE = 60000;
	public static final String PROPERTY_USER_NAME = "userName";
	public static final String PROPERTY_PASSWORD = "password";
	public static final String PROPERTY_CONNECT_TIMEOUT = "connectTimeout";
	public static final long DEFAULT_CONNECT_TIMEOUT = 30000;
	/** Setting: how long the AndWait methods wait for the broker */
	public static final String PROPERTY_RESPONSE_TIMEOUT = "responseTimeout";
	public static final long DEFAULT_RESPONSE_TIMEOUT = 30000;
	public static final String PROPERTY_RECONNECT = "reconnect";
	public static final boolean DEFAULT_RECONNECT = false;
	public static final String PROPERTY_RECONNECT_INITIAL_DELAY = "reconnectInitialDelay";
	public static final long DEFAULT_RECONNECT_INITIAL_DELAY = 1000;
	public static final String PROPERTY_RECONNECT_MAX_DELAY = "reconnectMaxDelay";
	public static final long DEFAULT_RECONNECT_MAX_DELAY = 60000;

	private static final ThreadLocal<Boolean> IN_LISTENER = new ThreadLocal<>();

	// every connection this client makes; its threads start with the first one
	private final Hub hub;
	private volatile boolean verifyHostname = true;
	private final Object lock = new Object();
	private final Map<String, Subscription> subscriptions = new ConcurrentHashMap<>();
	// the Subscription Identifier each subscription was made with, to make it again after a reconnect
	private final Map<String, Integer> subscriptionIds = new ConcurrentHashMap<>();
	private volatile ClientState state = new MemoryClientState();
	private volatile MqttMessageListener messageListener;
	private volatile MqttConnectionListener connectionListener = new MqttConnectionListener() {
	};

	// the hub's connect waits for the connection, so it is made on these threads and connect() returns at once
	private ExecutorService connector;
	private ScheduledExecutorService timer;
	private Connection current;
	private ScheduledFuture<?> reconnectTask;
	private boolean wantConnected;
	private int reconnectAttempts;
	private boolean closed;

	private String host;
	private Integer port;
	private String clientId;
	private Boolean cleanSession;
	private Integer protocolVersion;
	private volatile MqttProperties connectProperties = MqttProperties.EMPTY;
	private volatile MqttProperties serverProperties = MqttProperties.EMPTY;
	private volatile String assignedClientId;
	private Long keepAlive;
	private String userName;
	private String password;
	private Long connectTimeout;
	private Long responseTimeout;
	private Boolean reconnect;
	private Long reconnectInitialDelay;
	private Long reconnectMaxDelay;
	private ConnectPacket.Builder willSource;
	// enhanced authentication (MQTT 5.0): makes the SASL client for each connection and each re-authentication
	private volatile java.util.function.Supplier<ISaslClient> saslFactory;
	// where the broker sent the client for the next connection only (reason code 0x9C), and how many redirects in a row were followed
	private volatile String redirectHost;
	private volatile int redirectPort;
	private int redirects;

	/** The most redirects (MQTT 5.0 reason codes 0x9C and 0x9D) the client follows one after the other */
	public static final int MAX_REDIRECTS = 5;

	public MqttClient() {
		setPropertyPrefix(PROPERTY_PREFIX);
		hub = Hubs.create(new HubOwner() {
			@Override
			public HubTlsProfile getTlsProfile(HubListener listener) {
				return tlsProfile();
			}
		});
	}

	/** @return how a secure connection is made, or null when the SSLContext can't be */
	private HubTlsProfile tlsProfile() {
		SSLContext context;
		try {
			context = getSSLContext();
		} catch (IOException e) {
			logError("Can't make the SSLContext", e);
			return null;
		}
		return new HubTlsProfile() {
			@Override
			public SSLContext getSslContext() {
				return context;
			}

			@Override
			public boolean isHostnameVerified() {
				return verifyHostname;
			}
		};
	}

	/** @return a client with these settings, the way short programs and tests make one */
	public static MqttClient create(String host, int port, String clientId) {
		MqttClient c = new MqttClient();
		c.setHost(host);
		c.setPort(port);
		c.setClientId(clientId);
		return c;
	}

	// ------------------------------------------------------------------ the pieces a caller may change

	public boolean isVerifyHostname() {
		return verifyHostname;
	}

	/**
	 * @param verify false to accept a certificate that doesn't match the broker's host name (default true; turning it off
	 *        is only safe with trust managers that pin the certificate)
	 */
	public void setVerifyHostname(boolean verify) {
		verifyHostname = verify;
	}

	/**
	 * Cuts the connection without sending DISCONNECT, so the broker publishes the will, as when the network fails. The
	 * client connects again if {@link #isReconnect()}.
	 */
	public void dropConnection() {
		Connection c;
		synchronized (lock) {
			c = current;
		}
		if (c != null) {
			c.closeQuietly();
		}
	}

	/** Sets where QoS 1 and 2 state is kept; before the first connect */
	public void setClientState(ClientState state) {
		if (state == null) {
			throw new IllegalArgumentException("state is required");
		}
		this.state = state;
	}

	public ClientState getClientState() {
		return state;
	}

	public void setMessageListener(MqttMessageListener listener) {
		this.messageListener = listener;
	}

	public void setConnectionListener(MqttConnectionListener listener) {
		this.connectionListener = listener == null ? new MqttConnectionListener() {
		} : listener;
	}

	/**
	 * Sets the will the broker publishes if this client's connection ends without {@link #disconnect()}; takes effect at the next
	 * connect. Null removes it.
	 */
	public synchronized void setWill(String topicName, byte[] payload, int qos, boolean retain) {
		setWill(topicName, payload, qos, retain, MqttProperties.EMPTY);
	}

	/** As above, with the MQTT 5.0 properties of the will (will delay, content type and so on); used only with protocol version 5 */
	public synchronized void setWill(String topicName, byte[] payload, int qos, boolean retain, MqttProperties properties) {
		if (topicName == null) {
			willSource = null;
		} else {
			willSource = ConnectPacket.builder().will(topicName, payload, qos, retain).willProperties(properties);
		}
	}

	/**
	 * Sets the properties sent in CONNECT with protocol version 5 (Session Expiry Interval, Receive Maximum, user properties and so
	 * on); takes effect at the next connect. With a session that is kept (cleanSession false) and no Session Expiry Interval here, the
	 * client asks for the longest one the specification has, 4294967295 seconds, so the session is kept the way a 3.1.1 one is.
	 */
	public void setConnectProperties(MqttProperties properties) {
		connectProperties = properties == null ? MqttProperties.EMPTY : properties;
	}

	/** @return the properties of the last CONNACK (maximum QoS, server keep alive and so on); empty before one arrives or for 3.1.1 */
	public MqttProperties getServerProperties() {
		return serverProperties;
	}

	/** @return the client ID the broker made for a client that sent none, for protocol version 5; null if it made none */
	public String getAssignedClientId() {
		return assignedClientId;
	}

	// ------------------------------------------------------------------ calls

	/**
	 * Connects with the settings.
	 *
	 * @return completes with true if the broker still had the client's session, after the unacknowledged messages were sent again
	 */
	public CompletableFuture<Boolean> connect() {
		synchronized (lock) {
			if (closed) {
				return failed(new IllegalStateException("The client is closed"));
			}
			if (current != null && !current.ended) {
				return failed(new IllegalStateException("The client is connected or connecting"));
			}
			wantConnected = true;
			reconnectAttempts = 0;
			redirects = 0;
			return startConnection(false).connAck;
		}
	}

	/**
	 * Sets how the client authenticates with MQTT 5.0 enhanced authentication: a SASL mechanism, such as SCRAM-SHA-256
	 * ({@code ScramMechanism.SHA_256.client(user, password)}). The factory is called for each connection and each
	 * re-authentication, because a SASL client holds the state of one exchange. null turns it off.
	 */
	public void setAuthentication(java.util.function.Supplier<ISaslClient> factory) {
		saslFactory = factory;
	}

	/**
	 * Authenticates again on the open connection (MQTT 5.0, 4.12.1), with the method set by {@link #setAuthentication}.
	 *
	 * @return completes when the broker accepts it; fails, and the connection ends, if it does not
	 */
	public CompletableFuture<Void> reauthenticate() {
		Connection c = established();
		if (c == null) {
			return failed(new IllegalStateException("The client is not connected"));
		}
		return c.reauthenticate();
	}

	/**
	 * Ends the connection after sending DISCONNECT, so the broker does not publish the will, and stops any reconnect.
	 *
	 * @return completes when the connection is closed
	 */
	public CompletableFuture<Void> disconnect() {
		Connection c;
		synchronized (lock) {
			wantConnected = false;
			if (reconnectTask != null) {
				reconnectTask.cancel(false);
				reconnectTask = null;
			}
			c = current;
			if (c == null || c.ended) {
				return CompletableFuture.completedFuture(null);
			}
			c.userClosed = true;
		}
		if (c.accepted) {
			try {
				c.send(new DisconnectPacket());
			} catch (IOException e) {
				// the connection is going anyway
			}
		}
		if (c.con != null) {
			c.con.closeAfterFlush();
		} else {
			c.lost(null);
		}
		return c.closedFuture;
	}

	/**
	 * Publishes a message.
	 *
	 * @param qos 0, 1 or 2
	 * @return completes when the broker has the message at the QoS asked for (PUBACK or PUBCOMP; at once for QoS 0, once written)
	 * @throws IllegalArgumentException for a QoS or a topic name that is not valid
	 */
	public CompletableFuture<Void> publish(String topicName, byte[] payload, int qos, boolean retain) {
		return publish(topicName, payload, qos, retain, MqttProperties.EMPTY);
	}

	/**
	 * Publishes a message with MQTT 5.0 properties (content type, response topic, correlation data, user properties and so on); they
	 * are dropped on a 3.1.1 connection.
	 */
	public CompletableFuture<Void> publish(String topicName, byte[] payload, int qos, boolean retain, MqttProperties properties) {
		MqttProperties props = properties == null ? MqttProperties.EMPTY : properties;
		if (qos < 0 || qos > 2) {
			throw new IllegalArgumentException("QoS is 0, 1 or 2: " + qos);
		}
		if (topicName == null || topicName.isEmpty() || topicName.indexOf('+') >= 0 || topicName.indexOf('#') >= 0
				|| topicName.indexOf('\0') >= 0) {
			throw new IllegalArgumentException("Not a topic name (it may not be empty or have + or #): " + topicName);
		}
		byte[] data = payload == null ? new byte[0] : payload;
		Connection c = established();
		if (c == null) {
			return failed(new IllegalStateException("The client is not connected"));
		}
		if (qos == 0) {
			try {
				c.send(new PublishPacket(false, 0, retain, topicName, 0, data, props));
				return CompletableFuture.completedFuture(null);
			} catch (IOException e) {
				return failed(e);
			}
		}
		OutboundMessage m;
		try {
			m = state.begin(topicName, data, qos, retain);
		} catch (IllegalStateException e) {
			return failed(e);
		}
		m.setProperties(props);
		try {
			c.send(new PublishPacket(false, qos, retain, topicName, m.getPacketId(), data, props));
		} catch (IOException e) {
			// kept: it is sent again after a reconnect, and its future fails if the connection is not kept
			c.closeQuietly();
		}
		return m.getCompletion();
	}

	public CompletableFuture<Void> publish(String topicName, String text, int qos, boolean retain) {
		return publish(topicName, text.getBytes(StandardCharsets.UTF_8), qos, retain);
	}

	public void publishAndWait(String topicName, byte[] payload, int qos, boolean retain, MqttProperties properties) throws IOException {
		await(publish(topicName, payload, qos, retain, properties));
	}

	/**
	 * Subscribes
	 *
	 * @return completes with the QoS granted to each subscription, 0x80 for one the broker refused
	 */
	public CompletableFuture<List<Integer>> subscribe(List<Subscription> subs) {
		return subscribe(subs, 0);
	}

	/**
	 * Subscribes with a Subscription Identifier (MQTT 5.0). The broker puts the identifier into each message it sends for these
	 * subscriptions; a listener reads it from the message properties ({@code getSubscriptionIdentifiers()}). Subscription options and
	 * shared subscriptions ({@code $share/group/filter}) are set on the {@link Subscription}s.
	 *
	 * @param identifier 1 to 268,435,455, or 0 for none
	 * @return completes with the QoS granted to each subscription, 0x80 or more for one the broker refused
	 */
	public CompletableFuture<List<Integer>> subscribe(List<Subscription> subs, int identifier) {
		if (identifier < 0 || identifier > 268435455) {
			throw new IllegalArgumentException("The subscription identifier " + identifier + " is not 1 to 268435455");
		}
		if (identifier != 0 && getProtocolVersion() < 5) {
			throw new IllegalArgumentException("Subscription identifiers need MQTT 5.0");
		}
		if (subs == null || subs.isEmpty()) {
			throw new IllegalArgumentException("Nothing to subscribe to");
		}
		Connection c = established();
		if (c == null) {
			return failed(new IllegalStateException("The client is not connected"));
		}
		return c.subscribe(new ArrayList<>(subs), identifier);
	}

	public CompletableFuture<List<Integer>> subscribe(String topicFilter, int qos) {
		return subscribe(List.of(new Subscription(topicFilter, qos)));
	}

	public CompletableFuture<Void> unsubscribe(List<String> topicFilters) {
		if (topicFilters == null || topicFilters.isEmpty()) {
			throw new IllegalArgumentException("Nothing to unsubscribe from");
		}
		Connection c = established();
		if (c == null) {
			return failed(new IllegalStateException("The client is not connected"));
		}
		return c.unsubscribe(new ArrayList<>(topicFilters));
	}

	public CompletableFuture<Void> unsubscribe(String topicFilter) {
		return unsubscribe(List.of(topicFilter));
	}

	/** @return true while the broker has accepted the connection and it has not ended */
	/**
	 * @return the bytes waiting to be written to the broker; 0 when not connected. A sender of QoS 0 messages, which are not
	 *         acknowledged, can wait for this to fall so it does not run ahead of the connection
	 */
	public long getPendingWriteBytes() {
		Connection c = established();
		HubConnection n = c == null ? null : c.con;
		return n == null ? 0 : n.getPendingBytes();
	}

	public boolean isConnected() {
		return established() != null;
	}

	// ------------------------------------------------------------------ the AndWait methods

	/** @return true if the broker still had the client's session */
	public boolean connectAndWait() throws IOException {
		return await(connect());
	}

	public void disconnectAndWait() throws IOException {
		await(disconnect());
	}

	public void publishAndWait(String topicName, byte[] payload, int qos, boolean retain) throws IOException {
		await(publish(topicName, payload, qos, retain));
	}

	public void publishAndWait(String topicName, String text, int qos, boolean retain) throws IOException {
		await(publish(topicName, text, qos, retain));
	}

	public List<Integer> subscribeAndWait(String topicFilter, int qos) throws IOException {
		return await(subscribe(topicFilter, qos));
	}

	public List<Integer> subscribeAndWait(List<Subscription> subs) throws IOException {
		return await(subscribe(subs));
	}

	public List<Integer> subscribeAndWait(List<Subscription> subs, int identifier) throws IOException {
		return await(subscribe(subs, identifier));
	}

	public void unsubscribeAndWait(String topicFilter) throws IOException {
		await(unsubscribe(topicFilter));
	}

	private <T> T await(CompletableFuture<T> f) throws IOException {
		if (IN_LISTENER.get() != null) {
			throw new IllegalStateException("A listener may not wait for the broker: use the method that returns a future");
		}
		try {
			return f.get(getResponseTimeout(), TimeUnit.MILLISECONDS);
		} catch (InterruptedException e) {
			Thread.currentThread().interrupt();
			throw new InterruptedIOException("Interrupted while waiting for the broker");
		} catch (TimeoutException e) {
			SocketTimeoutException ste = new SocketTimeoutException("The broker did not answer in " + getResponseTimeout() + " ms");
			ste.initCause(e);
			throw ste;
		} catch (ExecutionException e) {
			Throwable cause = e.getCause();
			if (cause instanceof IOException) {
				throw (IOException) cause;
			}
			if (cause instanceof RuntimeException) {
				throw (RuntimeException) cause;
			}
			throw new IOException(String.valueOf(cause), cause);
		}
	}

	private static <T> CompletableFuture<T> failed(Throwable t) {
		CompletableFuture<T> f = new CompletableFuture<>();
		f.completeExceptionally(t);
		return f;
	}

	/**
	 * Disconnects, waiting a little for the broker to be told, and releases the client's threads. The client can't be used again.
	 */
	@Override
	public void close() {
		try {
			disconnect().get(5, TimeUnit.SECONDS);
		} catch (InterruptedException e) {
			Thread.currentThread().interrupt();
		} catch (ExecutionException | TimeoutException | RuntimeException e) {
			logDebug(() -> "Closing without a clean disconnect: " + e);
		}
		ExecutorService connects;
		ScheduledExecutorService t;
		synchronized (lock) {
			closed = true;
			connects = connector;
			t = timer;
			connector = null;
			timer = null;
		}
		if (t != null) {
			t.shutdownNow();
		}
		hub.close();
		if (connects != null) {
			// a connect under way fails, or its connection is closed when it is made
			connects.shutdown();
		}
	}

	// ------------------------------------------------------------------ connections

	private Connection established() {
		Connection c = current;
		return c != null && c.accepted && !c.ended ? c : null;
	}

	/** Holds lock */
	private Connection startConnection(boolean automatic) {
		if (connector == null) {
			connector = Executors.newCachedThreadPool(NamedThreadFactory.numbered("mqtt-client-connect-"));
		}
		if (timer == null) {
			timer = NamedExecutors.singleThreadScheduled("mqtt-client-timer");
		}
		Connection c = new Connection(automatic);
		current = c;
		String useHost = getHost();
		int usePort = getPort();
		if (redirectHost != null) {
			useHost = redirectHost;
			usePort = redirectPort;
			redirectHost = null;
		}
		String toHost = useHost;
		int toPort = usePort;
		boolean secure = isSecure();
		long timeout = getConnectTimeout();
		c.tls = secure;
		connector.execute(() -> {
			try {
				HubConnection made = hub.connect(toHost, toPort, secure, n -> c, timeout);
				if (c.ended) {
					// disconnected or closed while connecting
					made.close();
				}
			} catch (IOException | RuntimeException e) {
				c.lost(e);
			}
		});
		return c;
	}

	private void scheduleReconnect() {
		synchronized (lock) {
			if (!wantConnected || closed || timer == null) {
				return;
			}
			long initial = Math.max(1, getReconnectInitialDelay());
			long max = Math.max(initial, getReconnectMaxDelay());
			long delay = initial;
			for (int i = 0; i < reconnectAttempts && delay < max; i++) {
				delay = Math.min(max, delay * 2);
			}
			reconnectAttempts++;
			// plus or minus a fifth, so many clients that lost one broker do not all return at the same moment
			long jitter = (long) (delay * 0.2);
			long wait = jitter > 0 ? delay - jitter + ThreadLocalRandom.current().nextLong(2 * jitter + 1) : delay;
			final long shown = wait;
			logDebug(() -> "Reconnecting in " + shown + " ms");
			reconnectTask = timer.schedule(() -> {
				synchronized (lock) {
					reconnectTask = null;
					if (!wantConnected || closed || (current != null && !current.ended)) {
						return;
					}
					startConnection(true);
				}
			}, wait, TimeUnit.MILLISECONDS);
		}
	}

	private class Pending<T> {
		final CompletableFuture<T> future = new CompletableFuture<>();
		final List<Subscription> subscriptions;
		final List<String> topicFilters;

		int identifier;

		Pending(List<Subscription> subscriptions, List<String> topicFilters) {
			this.subscriptions = subscriptions;
			this.topicFilters = topicFilters;
		}
	}

	/** One attempt at a connection, from its start to its end */
	private class Connection implements HubProcessor {
		final boolean automatic;
		final CompletableFuture<Boolean> connAck = new CompletableFuture<>();
		final CompletableFuture<Void> closedFuture = new CompletableFuture<>();
		final Map<Integer, Pending<List<Integer>>> subs = new ConcurrentHashMap<>();
		final Map<Integer, Pending<Void>> unsubs = new ConcurrentHashMap<>();
		final int level = getProtocolVersion();
		final MqttDecoder decoder = new MqttDecoder(level);
		volatile HubConnection con;
		// TLS from the first byte: the hub starts it after onConnect, so the connection can't be asked then
		volatile boolean tls;
		volatile boolean accepted;
		volatile boolean refused;
		volatile boolean redirected;
		volatile boolean ended;
		volatile boolean userClosed;
		volatile long lastSent = System.currentTimeMillis();
		volatile long pingSent;
		volatile Throwable lastError;
		ScheduledFuture<?> pinger;
		// the SASL client of the exchange that is running (at connect, or a re-authentication), and the call waiting for a re-authentication
		volatile ISaslClient sasl;
		volatile CompletableFuture<Void> reauth;
		boolean cleanSession;
		// true if the session ends with the connection: 3.1.1 clean session, or no Session Expiry Interval (or 0) in 5.0
		boolean ephemeral;

		Connection(boolean automatic) {
			this.automatic = automatic;
		}

		void send(MqttPacket p) throws IOException {
			HubConnection c = con;
			if (c == null || !c.isOpen()) {
				throw new IOException("The connection is closed");
			}
			// the array is made for this write, so the hub needn't copy it
			byte[] bytes = MqttBroker.bytes(p, level);
			c.writeNoCopy(bytes, 0, bytes.length);
			lastSent = System.currentTimeMillis();
		}

		void closeQuietly() {
			HubConnection c = con;
			if (c != null) {
				c.close();
			}
		}

		CompletableFuture<List<Integer>> subscribe(List<Subscription> list, int identifier) {
			int id;
			try {
				id = state.reserveId();
			} catch (IllegalStateException e) {
				return failed(e);
			}
			Pending<List<Integer>> p = new Pending<>(list, null);
			p.identifier = identifier;
			subs.put(id, p);
			try {
				send(identifier == 0 ? new SubscribePacket(id, list)
						: new SubscribePacket(id, list, MqttProperties.builder().subscriptionIdentifier(identifier).build()));
			} catch (IOException e) {
				subs.remove(id);
				state.releaseId(id);
				return failed(e);
			}
			return p.future;
		}

		CompletableFuture<Void> unsubscribe(List<String> filters) {
			int id;
			try {
				id = state.reserveId();
			} catch (IllegalStateException e) {
				return failed(e);
			}
			Pending<Void> p = new Pending<>(null, filters);
			unsubs.put(id, p);
			try {
				send(new UnsubscribePacket(id, filters));
			} catch (IOException e) {
				unsubs.remove(id);
				state.releaseId(id);
				return failed(e);
			}
			return p.future;
		}

		@Override
		public void onConnect(HubConnection connection) {
			con = connection;
			if (ended) {
				connection.close();
				return;
			}
			connection.setDecoder(new MqttHubDecoder(MqttFrameDecoder.DEFAULT_MAX_PACKET_SIZE));
			long timeout = getConnectTimeout();
			if (tls && timeout > 0) {
				// the hub's connect timeout ends with the TCP connect: this one covers the TLS handshake
				connection.setDeadline(System.currentTimeMillis() + timeout);
			}
			try {
				sendConnect();
			} catch (IOException | RuntimeException e) {
				failedEvent(connection, e);
			}
		}

		private void sendConnect() throws IOException {
			String id = getClientId();
			if (level >= 5 && (id == null || id.isEmpty()) && !isCleanSession() && assignedClientId != null) {
				// a kept session made for a client with no ID is found again by the ID the broker gave it
				id = assignedClientId;
			}
			ConnectPacket.Builder b = ConnectPacket.builder().protocolLevel(level).clientId(id).cleanSession(isCleanSession())
					.keepAliveSeconds(keepAliveSeconds());
			cleanSession = isCleanSession();
			ephemeral = cleanSession;
			if (level >= 5) {
				MqttProperties props = connectProperties;
				if (!props.has(PropertyId.SESSION_EXPIRY_INTERVAL) && !cleanSession) {
					props = props.toBuilder().sessionExpiryInterval(0xffffffffL).build();
				}
				Long expiry = props.getSessionExpiryInterval();
				ephemeral = expiry == null || expiry == 0;
				java.util.function.Supplier<ISaslClient> factory = saslFactory;
				if (factory != null) {
					sasl = factory.get();
					MqttProperties.Builder pb = props.toBuilder().authenticationMethod(sasl.getName());
					if (sasl.hasInitialResponse()) {
						pb.authenticationData(sasl.initialResponse());
					}
					props = pb.build();
				}
				b.properties(props);
			}
			String user = getUserName();
			if (user != null && !user.isEmpty()) {
				b.userName(user);
				String pw = getPassword();
				if (pw != null) {
					b.password(pw.getBytes(StandardCharsets.UTF_8));
				}
			}
			ConnectPacket will;
			synchronized (MqttClient.this) {
				will = willSource == null ? null : willSource.build();
			}
			if (will != null) {
				b.will(will.getWillTopic(), will.getWillMessage(), will.getWillQos(), will.isWillRetain());
				if (level >= 5) {
					b.willProperties(will.getWillProperties());
				}
			}
			send(b.build());
		}

		@Override
		public void onMessage(HubConnection connection, Object message) {
			if (ended) {
				return;
			}
			try {
				received(connection, (ByteBuffer) message);
			} catch (IOException | RuntimeException e) {
				failedEvent(connection, e);
			}
		}

		/** An event that fails ends the connection */
		private void failedEvent(HubConnection connection, Exception e) {
			onError(connection, e);
			connection.close();
		}

		private void received(HubConnection connection, ByteBuffer frame) throws IOException {
			MqttPacket p = decoder.decode(frame);
			switch (p.getType()) {
			case CONNACK:
				connected((ConnAckPacket) p);
				break;
			case PUBLISH:
				received((PublishPacket) p);
				break;
			case PUBACK: {
				OutboundMessage m = state.get(((PubAckPacket) p).getPacketId());
				if (m != null && m.getQos() == 1) {
					state.complete(m.getPacketId());
					completeOutbound(m, p);
				}
				break;
			}
			case PUBREC: {
				int id = ((PubRecPacket) p).getPacketId();
				OutboundMessage m = state.get(id);
				if (m != null && p.getReasonCode() >= 0x80) {
					// MQTT 5.0: the broker refused the message, so the exchange ends here
					state.complete(id);
					completeOutbound(m, p);
					break;
				}
				if (m != null) {
					m.setPubrelSent(true);
				}
				send(new PubRelPacket(id));
				break;
			}
			case PUBCOMP: {
				OutboundMessage m = state.get(((PubCompPacket) p).getPacketId());
				if (m != null && m.isPubrelSent()) {
					state.complete(m.getPacketId());
					completeOutbound(m, p);
				}
				break;
			}
			case PUBREL: {
				int id = ((PubRelPacket) p).getPacketId();
				state.release(id);
				send(new PubCompPacket(id));
				break;
			}
			case SUBACK: {
				SubAckPacket a = (SubAckPacket) p;
				Pending<List<Integer>> pending = subs.remove(a.getPacketId());
				state.releaseId(a.getPacketId());
				if (pending != null) {
					List<Integer> codes = a.getReturnCodes();
					for (int i = 0; i < pending.subscriptions.size() && i < codes.size(); i++) {
						if (codes.get(i) < 0x80) {
							Subscription made = pending.subscriptions.get(i);
							subscriptions.put(made.getTopicFilter(), made);
							if (pending.identifier != 0) {
								subscriptionIds.put(made.getTopicFilter(), pending.identifier);
							} else {
								subscriptionIds.remove(made.getTopicFilter());
							}
						}
					}
					pending.future.complete(codes);
				}
				break;
			}
			case UNSUBACK: {
				int id = ((UnsubAckPacket) p).getPacketId();
				Pending<Void> pending = unsubs.remove(id);
				state.releaseId(id);
				if (pending != null) {
					pending.topicFilters.forEach(subscriptions::remove);
					pending.future.complete(null);
				}
				break;
			}
			case AUTH:
				authReceived((AuthPacket) p);
				break;
			case PINGRESP:
				pingSent = 0;
				break;
			case DISCONNECT: {
				// MQTT 5.0: the broker says why it is ending the connection; it may name a server to use instead
				if (isRedirect(p.getReasonCode()) && p.getProperties().getServerReference() != null) {
					redirectTo(p.getReasonCode(), p.getProperties().getServerReference());
				}
				String text = p.getProperties().getReasonString();
				MqttException why = new MqttException("The broker disconnected the client", p.getReasonCode(), text);
				lost(why);
				connection.close();
				break;
			}
			default:
				logWarn("The broker sent a " + p.getType() + ", which a broker never sends to a client: closing");
				connection.close();
				break;
			}
		}

		/** Completes the future of a message the broker answered, with an exception if the reason code is a failure */
		private void completeOutbound(OutboundMessage m, MqttPacket answer) {
			if (answer.getReasonCode() >= 0x80) {
				m.getCompletion().completeExceptionally(
						new MqttException("The broker refused the message on " + m.getTopicName(), answer.getReasonCode(), answer.getProperties().getReasonString()));
			} else {
				m.getCompletion().complete(null);
			}
		}

		private void authReceived(AuthPacket p) throws IOException {
			ISaslClient s = sasl;
			if (s == null) {
				logWarn("The broker sent AUTH but no authentication is running: closing");
				con.close();
				return;
			}
			try {
				if (p.getReasonCode() == 0x18) {
					byte[] data = p.getProperties().getAuthenticationData();
					byte[] answer = s.evaluateChallenge(data == null ? new byte[0] : data);
					MqttProperties.Builder b = MqttProperties.builder().authenticationMethod(s.getName());
					if (answer != null && answer.length > 0) {
						b.authenticationData(answer);
					}
					send(new AuthPacket(0x18, b.build()));
				} else if (p.getReasonCode() == 0) {
					// a re-authentication succeeded
					sasl = null;
					CompletableFuture<Void> f = reauth;
					reauth = null;
					if (f != null) {
						f.complete(null);
					}
				}
			} catch (SaslException e) {
				logWarn("The authentication with the broker failed: " + e.getMessage());
				CompletableFuture<Void> f = reauth;
				reauth = null;
				if (f != null) {
					f.completeExceptionally(new IOException("The authentication failed: " + e.getMessage(), e));
				}
				con.close();
			}
		}

		/** Sends AUTH to start a re-authentication */
		CompletableFuture<Void> reauthenticate() {
			java.util.function.Supplier<ISaslClient> factory = saslFactory;
			if (factory == null || level < 5) {
				return failed(new IllegalStateException("The client was not set up for enhanced authentication"));
			}
			if (reauth != null) {
				return failed(new IllegalStateException("A re-authentication is already running"));
			}
			try {
				ISaslClient s = factory.get();
				sasl = s;
				CompletableFuture<Void> f = new CompletableFuture<>();
				reauth = f;
				MqttProperties.Builder b = MqttProperties.builder().authenticationMethod(s.getName());
				if (s.hasInitialResponse()) {
					b.authenticationData(s.initialResponse());
				}
				send(new AuthPacket(0x19, b.build()));
				return f;
			} catch (IOException e) {
				reauth = null;
				return failed(e);
			}
		}

		private void connected(ConnAckPacket a) throws IOException {
			boolean failed = level >= 5 ? a.getReasonCode() != 0 : a.getReturnCode() != ConnectReturnCode.ACCEPTED;
			if (failed && level >= 5 && isRedirect(a.getReasonCode()) && a.getProperties().getServerReference() != null
					&& redirectTo(a.getReasonCode(), a.getProperties().getServerReference())) {
				// the broker sent the client elsewhere: the same connect call completes on the new connection
				redirected = true;
				refused = true;
				con.close();
				return;
			}
			if (failed) {
				refused = true;
				IOException why = level >= 5
						? new MqttException("The broker refused the connection", a.getReasonCode(), a.getProperties().getReasonString())
						: new IOException("The broker refused the connection: " + a.getReturnCode());
				connAck.completeExceptionally(why);
				con.close();
				return;
			}
			serverProperties = a.getProperties();
			if (a.getProperties().getAssignedClientIdentifier() != null) {
				assignedClientId = a.getProperties().getAssignedClientIdentifier();
			}
			boolean present = a.isSessionPresent();
			if (cleanSession) {
				for (OutboundMessage m : state.clear()) {
					m.getCompletion().completeExceptionally(new IOException("A clean session ended with the connection"));
				}
			}
			accepted = true;
			synchronized (lock) {
				reconnectAttempts = 0;
				redirects = 0;
			}
			boolean resubscribe = automatic && (cleanSession || !present) && !subscriptions.isEmpty();
			if (resubscribe) {
				// one SUBSCRIBE for each identifier, because a SUBSCRIBE has one
				Map<Integer, List<Subscription>> byId = new LinkedHashMap<>();
				new LinkedHashMap<>(subscriptions).forEach((f, sub) -> byId.computeIfAbsent(subscriptionIds.getOrDefault(f, 0), k -> new ArrayList<>()).add(sub));
				byId.forEach((sid, list) -> subscribe(list, sid));
			}
			for (OutboundMessage m : state.unacknowledged()) {
				if (m.isPubrelSent()) {
					send(new PubRelPacket(m.getPacketId()));
				} else {
					send(new PublishPacket(true, m.getQos(), m.isRetain(), m.getTopicName(), m.getPacketId(), m.getPayload(), m.getProperties()));
				}
			}
			startPinger();
			connAck.complete(present);
			if (automatic) {
				callConnectionListener(l -> l.reconnected(present));
			}
		}

		private void received(PublishPacket p) throws IOException {
			boolean deliver = true;
			if (p.getQos() == 2) {
				deliver = state.markReceived(p.getPacketId());
			}
			if (deliver) {
				MqttMessageListener l = messageListener;
				if (l != null) {
					IN_LISTENER.set(Boolean.TRUE);
					try {
						l.messageArrived(p.getTopicName(), p.getPayloadBytes(), p.getQos(), p.isRetain(), p.getProperties());
					} catch (RuntimeException e) {
						logWarn("The message listener failed on " + p.getTopicName() + "; the message is acknowledged anyway", e);
					} finally {
						IN_LISTENER.remove();
					}
				}
			}
			if (p.getQos() == 1) {
				send(new PubAckPacket(p.getPacketId()));
			} else if (p.getQos() == 2) {
				send(new PubRecPacket(p.getPacketId()));
			}
		}

		private void startPinger() {
			// what CONNECT said, in whole seconds, is what the broker holds the client to
			long every = keepAliveSeconds() * 1000L;
			if (every <= 0) {
				return;
			}
			long period = Math.max(20, every / 4);
			synchronized (lock) {
				if (timer == null || ended) {
					return;
				}
				pinger = timer.scheduleWithFixedDelay(() -> {
					try {
						long now = System.currentTimeMillis();
						if (pingSent != 0 && now - pingSent >= every) {
							lost(new IOException("The broker did not answer PINGREQ in " + every + " ms"));
							closeQuietly();
						} else if (pingSent == 0 && now - lastSent >= every / 2) {
							pingSent = now;
							send(new PingReqPacket());
						}
					} catch (IOException | RuntimeException e) {
						lost(e);
						closeQuietly();
					}
				}, period, period, TimeUnit.MILLISECONDS);
			}
		}

		@Override
		public void onDeadline(HubConnection connection) {
			if (connection.getTlsProtocol() == null) {
				onError(connection, new SocketTimeoutException("The TLS handshake took more than " + getConnectTimeout() + " ms"));
				connection.close();
			}
		}

		@Override
		public void onError(HubConnection connection, Throwable error) {
			lastError = error instanceof UncheckedIOException ? error.getCause() : error;
			logWarn("The connection to " + getHost() + ":" + getPort() + " failed: " + lastError);
		}

		@Override
		public void onClose(HubConnection connection) {
			lost(lastError);
		}

		/** The connection ended, however it did; called more than once, it acts once */
		void lost(Throwable cause) {
			boolean wasAccepted;
			boolean reconnectWanted;
			synchronized (lock) {
				if (ended) {
					return;
				}
				ended = true;
				wasAccepted = accepted;
				accepted = false;
				if (pinger != null) {
					pinger.cancel(false);
				}
				reconnectWanted = !userClosed && !refused && wantConnected && !closed && isReconnect() && (wasAccepted || automatic);
			}
			IOException ioe = new IOException(cause == null ? "The connection was closed" : "The connection was lost: " + cause, cause);
			if (!redirected) {
				connAck.completeExceptionally(ioe);
			}
			CompletableFuture<Void> waiting = reauth;
			reauth = null;
			if (waiting != null) {
				waiting.completeExceptionally(ioe);
			}
			subs.values().forEach(p -> p.future.completeExceptionally(ioe));
			unsubs.values().forEach(p -> p.future.completeExceptionally(ioe));
			subs.keySet().forEach(state::releaseId);
			unsubs.keySet().forEach(state::releaseId);
			subs.clear();
			unsubs.clear();
			if (!reconnectWanted) {
				// nobody will send them again unless the application connects again, so the callers are told
				for (OutboundMessage m : state.unacknowledged()) {
					m.getCompletion().completeExceptionally(ioe);
				}
				if (ephemeral) {
					state.clear();
				}
			}
			if (wasAccepted && !userClosed) {
				final boolean again = reconnectWanted;
				callConnectionListener(l -> l.connectionLost(cause, again));
			}
			closedFuture.complete(null);
			if (reconnectWanted) {
				scheduleReconnect();
			}
		}
	}

	private static boolean isRedirect(int reasonCode) {
		return reasonCode == 0x9C || reasonCode == 0x9D;
	}

	/**
	 * The broker named another server (MQTT 5.0, 4.13): the next connection goes there. 0x9D, server moved, is permanent: the client's
	 * host and port are changed; 0x9C is for the next connection only.
	 *
	 * @return true if a new connection was started for it (a connect call that was refused); false if the reference could not be used
	 * or too many redirects were followed
	 */
	private boolean redirectTo(int reasonCode, String reference) {
		String first = reference.trim().split("\\s+")[0];
		String h = first;
		int p = getPort();
		if (first.startsWith("[")) {
			int end = first.indexOf(']');
			if (end > 0) {
				h = first.substring(1, end);
				if (first.length() > end + 2 && first.charAt(end + 1) == ':') {
					p = parsePort(first.substring(end + 2), p);
				}
			}
		} else if (first.indexOf(':') > 0 && first.indexOf(':') == first.lastIndexOf(':')) {
			h = first.substring(0, first.indexOf(':'));
			p = parsePort(first.substring(first.indexOf(':') + 1), p);
		}
		if (h.isEmpty()) {
			return false;
		}
		synchronized (lock) {
			if (++redirects > MAX_REDIRECTS || closed || !wantConnected) {
				logWarn("Not following the redirect to " + reference + " (more than " + MAX_REDIRECTS + " in a row, or the client is closed)");
				return false;
			}
			if (reasonCode == 0x9D) {
				setHost(h);
				setPort(p);
			} else {
				redirectHost = h;
				redirectPort = p;
			}
			Connection old = current;
			if (old != null && !old.accepted) {
				// still connecting: the same connect call completes on the new connection
				Connection next = startConnection(old.automatic);
				next.connAck.whenComplete((v, e) -> {
					if (e != null) {
						old.connAck.completeExceptionally(e);
					} else {
						old.connAck.complete(v);
					}
				});
			}
			// an accepted connection that is told to go: the connection that ends reconnects, to the new place
		}
		return true;
	}

	private static int parsePort(String text, int fallback) {
		try {
			int v = Integer.parseInt(text.trim());
			return v > 0 && v < 65536 ? v : fallback;
		} catch (NumberFormatException e) {
			return fallback;
		}
	}

	private void callConnectionListener(java.util.function.Consumer<MqttConnectionListener> call) {
		IN_LISTENER.set(Boolean.TRUE);
		try {
			call.accept(connectionListener);
		} catch (RuntimeException e) {
			logWarn("The connection listener failed", e);
		} finally {
			IN_LISTENER.remove();
		}
	}

	private int keepAliveSeconds() {
		long ms = getKeepAlive();
		return ms <= 0 ? 0 : (int) Math.min(65535, Math.max(1, (ms + 999) / 1000));
	}

	// ------------------------------------------------------------------ settings

	public String getHost() {
		String v = host;
		return v != null ? v : getProperty(propertyName(PROPERTY_HOST), DEFAULT_HOST);
	}

	public void setHost(String v) {
		host = v;
	}

	public int getPort() {
		Integer v = port;
		return v != null ? v : getIntProperty(propertyName(PROPERTY_PORT), DEFAULT_PORT);
	}

	public void setPort(int v) {
		port = v;
	}

	public String getClientId() {
		String v = clientId;
		return v != null ? v : getProperty(propertyName(PROPERTY_CLIENT_ID), DEFAULT_CLIENT_ID);
	}

	public void setClientId(String v) {
		clientId = v;
	}

	public boolean isCleanSession() {
		Boolean v = cleanSession;
		return v != null ? v : getBooleanProperty(propertyName(PROPERTY_CLEAN_SESSION), DEFAULT_CLEAN_SESSION);
	}

	public void setCleanSession(boolean v) {
		cleanSession = v;
	}

	/** @return 4 for MQTT 3.1.1, 5 for MQTT 5.0 */
	public int getProtocolVersion() {
		Integer v = protocolVersion;
		return v != null ? v : getIntProperty(propertyName(PROPERTY_PROTOCOL_VERSION), DEFAULT_PROTOCOL_VERSION);
	}

	/** @throws IllegalArgumentException if v is not 4 or 5 */
	public void setProtocolVersion(int v) {
		if (v != 4 && v != 5) {
			throw new IllegalArgumentException("The protocol version is 4 (MQTT 3.1.1) or 5 (MQTT 5.0): " + v);
		}
		protocolVersion = v;
	}

	public long getKeepAlive() {
		Long v = keepAlive;
		return Math.max(0, v != null ? v : getDuration(propertyName(PROPERTY_KEEP_ALIVE), DEFAULT_KEEP_ALIVE));
	}

	public void setKeepAlive(long milliseconds) {
		keepAlive = milliseconds;
	}

	public String getUserName() {
		String v = userName;
		return v != null ? v : getProperty(propertyName(PROPERTY_USER_NAME));
	}

	public void setUserName(String v) {
		userName = v;
	}

	public String getPassword() {
		String v = password;
		return v != null ? v : getProperty(propertyName(PROPERTY_PASSWORD));
	}

	public void setPassword(String v) {
		password = v;
	}

	public long getConnectTimeout() {
		Long v = connectTimeout;
		return Math.max(0, v != null ? v : getDuration(propertyName(PROPERTY_CONNECT_TIMEOUT), DEFAULT_CONNECT_TIMEOUT));
	}

	public void setConnectTimeout(long milliseconds) {
		connectTimeout = milliseconds;
	}

	public long getResponseTimeout() {
		Long v = responseTimeout;
		return Math.max(1, v != null ? v : getDuration(propertyName(PROPERTY_RESPONSE_TIMEOUT), DEFAULT_RESPONSE_TIMEOUT));
	}

	public void setResponseTimeout(long milliseconds) {
		responseTimeout = milliseconds;
	}

	public boolean isReconnect() {
		Boolean v = reconnect;
		return v != null ? v : getBooleanProperty(propertyName(PROPERTY_RECONNECT), DEFAULT_RECONNECT);
	}

	public void setReconnect(boolean v) {
		reconnect = v;
	}

	public long getReconnectInitialDelay() {
		Long v = reconnectInitialDelay;
		return Math.max(1, v != null ? v : getDuration(propertyName(PROPERTY_RECONNECT_INITIAL_DELAY), DEFAULT_RECONNECT_INITIAL_DELAY));
	}

	public void setReconnectInitialDelay(long milliseconds) {
		reconnectInitialDelay = milliseconds;
	}

	public long getReconnectMaxDelay() {
		Long v = reconnectMaxDelay;
		return Math.max(1, v != null ? v : getDuration(propertyName(PROPERTY_RECONNECT_MAX_DELAY), DEFAULT_RECONNECT_MAX_DELAY));
	}

	public void setReconnectMaxDelay(long milliseconds) {
		reconnectMaxDelay = milliseconds;
	}

	/** @return the descriptors of the client's settings (with the TLS settings of the base object) */
	public List<SettingDescriptor> getSettingDescriptors() {
		List<SettingDescriptor> ret = new ArrayList<>();
		ret.add(SettingDescriptor.builder(PROPERTY_HOST, SettingType.TEXT)
				.label("Broker host")
				.description("The name or address of the MQTT broker.")
				.defaultValue(DEFAULT_HOST)
				.setter(this::setHost).getter(this::getHost).build());
		ret.add(SettingDescriptor.builder(PROPERTY_PORT, SettingType.WHOLE_NUMBER)
				.label("Broker port")
				.description("The broker's port.")
				.defaultValue(String.valueOf(DEFAULT_PORT)).min(1).max(65535)
				.setter(v -> setPort(Integer.parseInt(v.trim()))).getter(() -> String.valueOf(getPort())).build());
		ret.add(SettingDescriptor.builder(PROPERTY_CLIENT_ID, SettingType.TEXT)
				.label("Client ID")
				.description("The ID the broker keeps this client's session under. Empty asks the broker to make one, which it does only with a clean session.")
				.defaultValue(DEFAULT_CLIENT_ID)
				.setter(this::setClientId).getter(this::getClientId).build());
		ret.add(SettingDescriptor.builder(PROPERTY_CLEAN_SESSION, SettingType.TRUE_FALSE)
				.label("Clean session")
				.description("True: the broker forgets the client's subscriptions and queued messages when the connection ends. False: it keeps them for the next connection.")
				.defaultValue(String.valueOf(DEFAULT_CLEAN_SESSION))
				.setter(v -> setCleanSession(Boolean.parseBoolean(v.trim()))).getter(() -> String.valueOf(isCleanSession())).build());
		ret.add(SettingDescriptor.builder(PROPERTY_PROTOCOL_VERSION, SettingType.CHOICE)
				.label("MQTT version")
				.description("The protocol level to ask for: 4 is MQTT 3.1.1, 5 is MQTT 5.0. If the broker does not accept it the connection fails.")
				.defaultValue(String.valueOf(DEFAULT_PROTOCOL_VERSION))
				.allowed("4", "5")
				.setter(value -> setProtocolVersion(Integer.parseInt(value.trim())))
				.getter(() -> String.valueOf(getProtocolVersion()))
				.build());
		ret.add(SettingDescriptor.builder(PROPERTY_KEEP_ALIVE, SettingType.TIME_SPAN)
				.label("Keep alive")
				.description("How long the connection may be silent before the client sends PINGREQ. The broker closes a connection that is silent for one and a half times this. 0 turns it off.")
				.defaultValue(Durations.format(DEFAULT_KEEP_ALIVE)).min(0)
				.setter(v -> setKeepAlive(Durations.parse(v))).getter(() -> Durations.format(getKeepAlive())).build());
		ret.add(SettingDescriptor.builder(PROPERTY_USER_NAME, SettingType.TEXT)
				.label("User name")
				.description("The user name sent to the broker. Empty sends none.")
				.setter(this::setUserName).getter(() -> getUserName() == null ? "" : getUserName()).build());
		ret.add(SettingDescriptor.builder(PROPERTY_PASSWORD, SettingType.SECRET)
				.label("Password")
				.description("The password sent with the user name; a reference to a credential store rather than the password itself.")
				.setter(this::setPassword).getter(() -> getPassword() == null ? "" : getPassword()).build());
		ret.add(SettingDescriptor.builder(PROPERTY_CONNECT_TIMEOUT, SettingType.TIME_SPAN)
				.label("Connect timeout")
				.description("How long to wait for the connection to the broker to be made.")
				.defaultValue(Durations.format(DEFAULT_CONNECT_TIMEOUT)).min(0)
				.setter(v -> setConnectTimeout(Durations.parse(v))).getter(() -> Durations.format(getConnectTimeout())).build());
		ret.add(SettingDescriptor.builder(PROPERTY_RESPONSE_TIMEOUT, SettingType.TIME_SPAN)
				.label("Response timeout")
				.description("How long the AndWait methods wait for the broker to answer.")
				.defaultValue(Durations.format(DEFAULT_RESPONSE_TIMEOUT)).min(1)
				.setter(v -> setResponseTimeout(Durations.parse(v))).getter(() -> Durations.format(getResponseTimeout())).build());
		ret.add(SettingDescriptor.builder(PROPERTY_RECONNECT, SettingType.TRUE_FALSE)
				.label("Reconnect")
				.description("Connect again, with growing delays, when a working connection is lost. Messages not yet acknowledged are sent again.")
				.defaultValue(String.valueOf(DEFAULT_RECONNECT))
				.setter(v -> setReconnect(Boolean.parseBoolean(v.trim()))).getter(() -> String.valueOf(isReconnect())).build());
		ret.add(SettingDescriptor.builder(PROPERTY_RECONNECT_INITIAL_DELAY, SettingType.TIME_SPAN)
				.label("First reconnect delay")
				.description("The wait before the first attempt to connect again; it doubles for each failure.")
				.defaultValue(Durations.format(DEFAULT_RECONNECT_INITIAL_DELAY)).min(1).advanced(true)
				.setter(v -> setReconnectInitialDelay(Durations.parse(v))).getter(() -> Durations.format(getReconnectInitialDelay())).build());
		ret.add(SettingDescriptor.builder(PROPERTY_RECONNECT_MAX_DELAY, SettingType.TIME_SPAN)
				.label("Longest reconnect delay")
				.description("The longest wait between attempts to connect again.")
				.defaultValue(Durations.format(DEFAULT_RECONNECT_MAX_DELAY)).min(1).advanced(true)
				.setter(v -> setReconnectMaxDelay(Durations.parse(v))).getter(() -> Durations.format(getReconnectMaxDelay())).build());
		TlsDescriptors.addTo(ret, this, "the connection to the broker", true);
		return Collections.unmodifiableList(ret);
	}
}
