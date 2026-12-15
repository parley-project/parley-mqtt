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
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

import us.bringardner.parley.core.NamedExecutors;
import us.bringardner.parley.core.NamedThreadFactory;
import us.bringardner.parley.core.setting.SettingDescriptor;
import us.bringardner.parley.core.setting.SettingType;
import us.bringardner.parley.core.util.Durations;
import us.bringardner.parley.files.FileSource;
import us.bringardner.parley.mqtt.codec.MqttFrameDecoder;
import us.bringardner.parley.net.sasl.SaslMechanisms;
import us.bringardner.parley.net.nio.NioServer;
import us.bringardner.parley.iam.UserRegistry;
import us.bringardner.parley.net.server.ParleyConnection;
import us.bringardner.parley.net.server.ServerMain;

/**
 * An MQTT 3.1.1 and 5.0 server on one port. A NioServer has one port, and its {@code secure} setting makes
 * the whole port TLS, so a broker that offers a plain port and a TLS port runs two of these on one
 * {@link MqttBroker}.
 * <p>
 * Without a broker the server makes its own when it starts, from the {@code dataStore} setting, which
 * it requires, and closes it when it stops. Given a broker (the constructor), it uses that one and
 * leaves opening and closing it to the caller.
 * <p>
 * Settings, with the prefix {@code parley.mqtt}: port (1883) and the other settings of NioServer,
 * and {@value #PROPERTY_SYNC_WRITES}, {@value #PROPERTY_ALLOW_ANONYMOUS}, {@value #PROPERTY_MAX_PACKET_SIZE},
 * {@value #PROPERTY_CONNECT_TIMEOUT}, {@value #PROPERTY_HANDLER_THREADS} and
 * {@value #PROPERTY_MAX_PENDING_WRITE_BYTES}. Users are checked by the server's user registry
 * (the {@code authenticationProvider} setting).
 *
 * @author Tony Bringardner
 */
public class MqttServer extends NioServer {

	public static final int DEFAULT_PORT = 1883;
	public static final String PROPERTY_PREFIX = "parley.mqtt";

	/** Setting: true to make each write to the store durable before the client is answered; used when this server makes its own broker */
	public static final String PROPERTY_SYNC_WRITES = "syncWrites";
	public static final boolean DEFAULT_SYNC_WRITES = true;
	/** Setting: true to let a client connect without a user name */
	public static final String PROPERTY_ALLOW_ANONYMOUS = "allowAnonymous";
	public static final boolean DEFAULT_ALLOW_ANONYMOUS = false;
	/** Setting: the largest packet, in bytes, a client may send */
	public static final String PROPERTY_MAX_PACKET_SIZE = "maxPacketSize";
	public static final int DEFAULT_MAX_PACKET_SIZE = MqttFrameDecoder.DEFAULT_MAX_PACKET_SIZE;
	/** Setting: how long a connection has to send CONNECT; 0 for no limit */
	public static final String PROPERTY_CONNECT_TIMEOUT = "connectTimeout";
	public static final long DEFAULT_CONNECT_TIMEOUT = 30000;
	/** Setting: how many threads handle the packets of all connections */
	public static final String PROPERTY_HANDLER_THREADS = "handlerThreads";
	public static final int DEFAULT_HANDLER_THREADS = 16;
	/** Setting: a QoS 0 message is not sent to a client while more than this many bytes wait to be written to it */
	public static final String PROPERTY_MAX_PENDING_WRITE_BYTES = "maxPendingWriteBytes";
	public static final long DEFAULT_MAX_PENDING_WRITE_BYTES = 1024 * 1024;

	/** Setting: the most QoS 1 and 2 messages sent to one client and not yet acknowledged */
	public static final String PROPERTY_MAX_INFLIGHT = "maxInflight";
	public static final int DEFAULT_MAX_INFLIGHT = MqttBrokerOptions.DEFAULT_MAX_INFLIGHT;
	/** Setting: the most QoS 1 and 2 messages held for one client */
	public static final String PROPERTY_MAX_QUEUED_MESSAGES = "maxQueuedMessages";
	public static final int DEFAULT_MAX_QUEUED_MESSAGES = MqttBrokerOptions.DEFAULT_MAX_QUEUED_MESSAGES;
	/** Setting: dropOldest, dropNewest or reject: what happens to a message for a client whose queue is full */
	public static final String PROPERTY_QUEUE_FULL_POLICY = "queueFullPolicy";
	public static final String DEFAULT_QUEUE_FULL_POLICY = "dropOldest";
	/** Setting: how long a client may be offline before its session is deleted */
	public static final String PROPERTY_SESSION_EXPIRY = "sessionExpiry";
	public static final long DEFAULT_SESSION_EXPIRY = MqttBrokerOptions.DEFAULT_SESSION_EXPIRY;
	/** Setting: the most offline sessions kept in memory */
	public static final String PROPERTY_MAX_OFFLINE_SESSIONS = "maxOfflineSessions";
	public static final int DEFAULT_MAX_OFFLINE_SESSIONS = MqttBrokerOptions.DEFAULT_MAX_OFFLINE_SESSIONS;
	/** Setting: how often expired sessions are looked for */
	/** The most topic aliases a client may use for what it publishes (MQTT 5.0); 0 turns them off */
	/** The text MQTT 5.0 clients that ask for it get as Response Information, the base of a topic for request/response messaging; empty: none */
	public static final String PROPERTY_RESPONSE_INFORMATION = "responseInformation";
	public static final String DEFAULT_RESPONSE_INFORMATION = "";

	public static final String PROPERTY_TOPIC_ALIAS_MAXIMUM = "topicAliasMaximum";
	public static final int DEFAULT_TOPIC_ALIAS_MAXIMUM = 10;

	/** Which protocol versions a client may ask for: "both", "3.1.1" or "5.0" */
	public static final String PROPERTY_PROTOCOL_VERSIONS = "protocolVersions";
	public static final String DEFAULT_PROTOCOL_VERSIONS = "both";

	public static final String PROPERTY_SWEEP_INTERVAL = "sweepInterval";
	public static final long DEFAULT_SWEEP_INTERVAL = 60000;

	private MqttBroker broker;
	private boolean ownsBroker;
	private ExecutorService ownExecutor;
	private ScheduledExecutorService sweeper;

	private Boolean syncWrites;
	private Boolean allowAnonymous;
	private Integer maxPacketSize;
	private Long connectTimeout;
	private Integer handlerThreads;
	private Long maxPendingWriteBytes;
	private Integer maxInflight;
	private Integer maxQueuedMessages;
	private String queueFullPolicy;
	private Long sessionExpiry;
	private Integer maxOfflineSessions;
	private Long sweepInterval;
	private String protocolVersions;
	private Integer topicAliasMaximum;
	private String responseInformation;
	private volatile MqttRedirector redirector;
	private volatile SaslMechanisms saslMechanisms;

	/** The prefix of the settings of the TLS server {@link #main} starts; the ones it doesn't set are read under {@value #PROPERTY_PREFIX} */
	public static final String TLS_PROPERTY_PREFIX = "parley.mqtts";
	/** The port of the TLS server {@link #main} starts, unless {@code parley.mqtts.port} says another */
	public static final int DEFAULT_TLS_PORT = 8883;

	/**
	 * Runs the broker as a service or a standalone process ({@link ServerMain}). The broker, kept in the
	 * {@code parley.mqtt.dataStore}, belongs to {@code main} and not to a port: it is opened first and closed last. A server is started
	 * for each port that is configured, and the protocol is the same on both: a plain one when {@code parley.mqtt.port} is set, and a
	 * TLS one ({@value #TLS_PROPERTY_PREFIX}, port 8883 unless {@code parley.mqtts.port} says another) when a key store is set. The
	 * TLS server reads the settings it doesn't have under {@value #TLS_PROPERTY_PREFIX} from {@value #PROPERTY_PREFIX}, such as the
	 * user registry and the limits, but not the port. A key store that can't be used stops the start, and so does having neither port.
	 */
	public static void main(String[] args) throws Exception {
		ServerMain.run("MqttServer", args, MqttServer::createServices);
	}

	/** The servers {@link #main} runs, set up from the system properties; none is started */
	static List<ServerMain.Service> createServices() {
		// never started: it reads the broker's settings, makes the broker and the user registry that the servers share
		MqttServer owner = new MqttServer();
		MqttServer plain = null;
		String plainPort = owner.getProperty(owner.propertyName(PROPERTY_PORT));
		if (plainPort != null && !plainPort.trim().isEmpty()) {
			plain = new MqttServer();
		}
		MqttServer tls = new MqttServer();
		tls.setPropertyPrefixes(TLS_PROPERTY_PREFIX, PROPERTY_PREFIX);
		tls.setName("MQTT server (TLS)");
		tls.setSecure(true);
		tls.setPort(tls.getIntProperty(tls.propertyName(PROPERTY_PORT), DEFAULT_TLS_PORT));
		if (plain == null && !tls.isKeyStoreConfigured()) {
			throw new IllegalStateException("No MQTT port is configured: set " + owner.propertyName(PROPERTY_PORT) + " for a plain port, or "
					+ tls.propertyName(PROPERTY_KEY_STORE_NAME) + " for a TLS port");
		}
		List<ServerMain.Service> ret = new ArrayList<>();
		ret.add(new BrokerService(owner));
		if (plain != null) {
			ret.add(new SharingService(ServerMain.service(plain, "MQTT server"), plain, owner, false));
		}
		if (tls.isKeyStoreConfigured()) {
			// its own provider setting wins; else the users of the plain names, the same on both ports
			String own = tls.getProperty(tls.propertyName(AUTHENTICATION_PROVIDER_PROPERTY));
			ret.add(new SharingService(ServerMain.service(tls, "MQTT server (TLS)"), tls, owner, own == null || own.trim().isEmpty()));
		} else {
			System.out.println("No key store is set (" + tls.propertyName(PROPERTY_KEY_STORE_NAME) + "), so the TLS port is not opened");
		}
		return ret;
	}

	/** The broker as a service: opened before the servers start and closed after they stop (the services stop in reverse order) */
	private static final class BrokerService implements ServerMain.Service {
		private final MqttServer owner;

		BrokerService(MqttServer owner) {
			this.owner = owner;
		}

		@Override
		public String name() {
			return "MQTT broker";
		}

		@Override
		public void startAndWait(long timeoutMillis) throws IOException {
			Throwable why = owner.prepareBrokerOnly();
			if (why instanceof IOException) {
				throw (IOException) why;
			}
			if (why != null) {
				throw new IOException(why.getMessage(), why);
			}
		}

		@Override
		public int port() {
			return 0;
		}

		@Override
		public void stop(long timeoutMillis) {
			owner.closeBroker();
			owner.closeOwnUserRegistry();
		}

		@Override
		public void awaitStop() {
			// stop is done when it returns
		}
	}

	/** A server that serves the broker of {@code owner}, and checks users with the registry of {@code owner} when {@code shareUsers} */
	private static final class SharingService implements ServerMain.Service {
		private final ServerMain.Service s;
		private final MqttServer server;
		private final MqttServer owner;
		private final boolean shareUsers;

		SharingService(ServerMain.Service s, MqttServer server, MqttServer owner, boolean shareUsers) {
			this.s = s;
			this.server = server;
			this.owner = owner;
			this.shareUsers = shareUsers;
		}

		@Override
		public String name() {
			return s.name();
		}

		@Override
		public void startAndWait(long timeoutMillis) throws IOException {
			MqttBroker b = owner.getBroker();
			if (b == null) {
				throw new IOException("The MQTT broker is not open");
			}
			server.useBroker(b);
			if (shareUsers) {
				UserRegistry registry = owner.getUserRegistry();
				if (registry != null) {
					server.setUserRegistry(registry);
				}
			}
			s.startAndWait(timeoutMillis);
		}

		@Override
		public int port() {
			return s.port();
		}

		@Override
		public void stop(long timeoutMillis) throws InterruptedException {
			s.stop(timeoutMillis);
		}

		@Override
		public void awaitStop() throws InterruptedException {
			s.awaitStop();
		}

		@Override
		public int connections() {
			return s.connections();
		}

		@Override
		public List<ParleyConnection> connectionList() {
			return s.connectionList();
		}
	}

	/**
	 * The full name of a setting the plain and the TLS server share: the TLS server's own, else the plain server's. A server with one
	 * prefix reads its own.
	 */
	private String sharedName(String name) {
		String found = getInheritedPropertyName(name);
		return found != null ? found : propertyName(name);
	}

	private synchronized void useBroker(MqttBroker b) {
		this.broker = b;
		this.ownsBroker = false;
	}

	/** A server that makes its own broker from the dataStore setting */
	public MqttServer() {
		this(null);
	}

	/**
	 * @param broker the broker to serve, opened by the caller; null to make one when the server starts
	 */
	public MqttServer(MqttBroker broker) {
		super(DEFAULT_PORT);
		setName("MQTT server");
		setPropertyPrefix(PROPERTY_PREFIX);
		this.broker = broker;
		setHandlerFactory(() -> new MqttConnectionHandler(this));
		setDecoderFactory(() -> new MqttFrameDecoder(getMaxPacketSize()));
	}

	/** @return the broker, or null if this server makes its own and has not started */
	public synchronized MqttBroker getBroker() {
		return broker;
	}

	@Override
	protected boolean isLoginRequired() {
		// a client may stay connected without a user, so the framework's login time limit does not apply
		return false;
	}

	@Override
	protected Throwable prepareToStart() {
		Throwable ret = super.prepareToStart();
		if (ret != null) {
			return ret;
		}
		synchronized (this) {
			if (broker == null) {
				Throwable why = openBroker();
				if (why != null) {
					return why;
				}
			}
			if (getHandlerExecutor() == null) {
				ownExecutor = Executors.newFixedThreadPool(Math.max(1, getHandlerThreads()), NamedThreadFactory.numbered("mqtt-handler-"));
				setHandlerExecutor(ownExecutor);
			}
		}
		return null;
	}

	/**
	 * What {@link #main} does for the broker, with a server that is never started: the framework's preparation (the data store and the
	 * user registry from the settings), then {@link #openBroker}. The server keeps no listener and no handler threads.
	 *
	 * @return why the broker could not be opened, null when it is open
	 */
	synchronized Throwable prepareBrokerOnly() {
		Throwable ret = super.prepareToStart();
		return ret != null ? ret : openBroker();
	}

	/**
	 * Makes and opens the broker this server then owns, from the dataStore and the broker settings, and starts the sweep of expired
	 * sessions. {@link #main} calls it on a server that is never started, so the broker belongs to {@code main} and not to a port.
	 *
	 * @return why the broker could not be opened, null when it is open
	 */
	synchronized Throwable openBroker() {
		FileSource root = getDataStore();
		if (root == null) {
			return new IllegalStateException("The MQTT server needs a place to keep its messages: set " + propertyName(PROPERTY_DATA_STORE));
		}
		MqttBroker made = new MqttBroker(root, isSyncWrites(), makeOptions());
		try {
			made.open();
		} catch (IOException | RuntimeException e) {
			return e;
		}
		broker = made;
		ownsBroker = true;
		// sessions that expired while the server was down are found now, then as often as the interval says
		int gone = made.sweepExpired();
		if (gone > 0) {
			logInfo(gone + " expired sessions were deleted at start");
		}
		long every = getSweepInterval();
		if (every > 0) {
			sweeper = NamedExecutors.singleThreadScheduled("mqtt-sweep");
			sweeper.scheduleWithFixedDelay(() -> sweep(made), every, every, TimeUnit.MILLISECONDS);
		}
		return null;
	}

	/** Closes the broker this server made (not one it was given with {@link #useBroker}) and stops its sweep */
	void closeBroker() {
		ScheduledExecutorService sweep;
		MqttBroker toClose = null;
		synchronized (this) {
			sweep = sweeper;
			sweeper = null;
			if (ownsBroker) {
				toClose = broker;
				broker = null;
				ownsBroker = false;
			}
		}
		if (sweep != null) {
			sweep.shutdownNow();
			try {
				sweep.awaitTermination(10, TimeUnit.SECONDS);
			} catch (InterruptedException e) {
				Thread.currentThread().interrupt();
			}
		}
		if (toClose != null) {
			toClose.close();
		}
	}

	private void sweep(MqttBroker b) {
		try {
			int gone = b.sweepExpired();
			if (gone > 0) {
				logInfo(gone + " expired sessions were deleted");
			}
		} catch (RuntimeException e) {
			logWarn("Looking for expired sessions failed", e);
		}
	}

	private MqttBrokerOptions makeOptions() {
		MqttBrokerOptions o = new MqttBrokerOptions();
		o.setMaxInflight(getMaxInflight());
		o.setMaxQueuedMessages(getMaxQueuedMessages());
		o.setQueueFullPolicy(parsePolicy(getQueueFullPolicy()));
		o.setSessionExpiry(getSessionExpiry());
		o.setMaxOfflineSessions(getMaxOfflineSessions());
		return o;
	}

	static MqttBrokerOptions.QueueFullPolicy parsePolicy(String word) {
		switch (word.trim().toLowerCase()) {
		case "dropoldest":
			return MqttBrokerOptions.QueueFullPolicy.DROP_OLDEST;
		case "dropnewest":
			return MqttBrokerOptions.QueueFullPolicy.DROP_NEWEST;
		case "reject":
			return MqttBrokerOptions.QueueFullPolicy.REJECT;
		default:
			throw new IllegalArgumentException("queueFullPolicy is dropOldest, dropNewest or reject, not " + word);
		}
	}

	public int getMaxInflight() {
		Integer v = maxInflight;
		return Math.max(1, Math.min(65535, v != null ? v : getIntProperty(propertyName(PROPERTY_MAX_INFLIGHT), DEFAULT_MAX_INFLIGHT)));
	}

	public void setMaxInflight(int v) {
		maxInflight = v;
	}

	public int getMaxQueuedMessages() {
		Integer v = maxQueuedMessages;
		return Math.max(1, v != null ? v : getIntProperty(propertyName(PROPERTY_MAX_QUEUED_MESSAGES), DEFAULT_MAX_QUEUED_MESSAGES));
	}

	public void setMaxQueuedMessages(int v) {
		maxQueuedMessages = v;
	}

	public String getQueueFullPolicy() {
		String v = queueFullPolicy;
		return v != null ? v : getProperty(propertyName(PROPERTY_QUEUE_FULL_POLICY), DEFAULT_QUEUE_FULL_POLICY);
	}

	public void setQueueFullPolicy(String v) {
		parsePolicy(v);
		queueFullPolicy = v;
	}

	public long getSessionExpiry() {
		Long v = sessionExpiry;
		return Math.max(1, v != null ? v : getDuration(propertyName(PROPERTY_SESSION_EXPIRY), DEFAULT_SESSION_EXPIRY));
	}

	public void setSessionExpiry(long v) {
		sessionExpiry = v;
	}

	public int getMaxOfflineSessions() {
		Integer v = maxOfflineSessions;
		return Math.max(1, v != null ? v : getIntProperty(propertyName(PROPERTY_MAX_OFFLINE_SESSIONS), DEFAULT_MAX_OFFLINE_SESSIONS));
	}

	public void setMaxOfflineSessions(int v) {
		maxOfflineSessions = v;
	}

	/** @return the Response Information sent to a MQTT 5.0 client that asks for it; empty if none is sent */
	public String getResponseInformation() {
		String v = responseInformation;
		return v != null ? v : getProperty(sharedName(PROPERTY_RESPONSE_INFORMATION), DEFAULT_RESPONSE_INFORMATION);
	}

	public void setResponseInformation(String v) {
		responseInformation = v == null ? "" : v.trim();
	}

	/** @return who decides that a client is sent to another server, or null: every client is served here */
	public MqttRedirector getRedirector() {
		return redirector;
	}

	public void setRedirector(MqttRedirector v) {
		redirector = v;
	}

	/**
	 * @return the SASL mechanisms a MQTT 5.0 client may name as its Authentication Method: SCRAM-SHA-256, SCRAM-SHA-1, PLAIN and
	 * LOGIN (the last two only over TLS) unless {@link #setSaslMechanisms} set others
	 */
	public SaslMechanisms getSaslMechanisms() {
		SaslMechanisms m = saslMechanisms;
		if (m == null) {
			synchronized (this) {
				m = saslMechanisms;
				if (m == null) {
					m = SaslMechanisms.standard();
					saslMechanisms = m;
				}
			}
		}
		return m;
	}

	public void setSaslMechanisms(SaslMechanisms v) {
		saslMechanisms = v;
	}

	/** @return the most topic aliases (0 to 65535) a MQTT 5.0 client may use; 0 if they are off */
	public int getTopicAliasMaximum() {
		Integer v = topicAliasMaximum;
		return Math.max(0, Math.min(65535, v != null ? v : getIntProperty(sharedName(PROPERTY_TOPIC_ALIAS_MAXIMUM), DEFAULT_TOPIC_ALIAS_MAXIMUM)));
	}

	public void setTopicAliasMaximum(int v) {
		topicAliasMaximum = v;
	}

	/** @return "both", "3.1.1" or "5.0" */
	public String getProtocolVersions() {
		String v = protocolVersions;
		return v != null ? v : getProperty(sharedName(PROPERTY_PROTOCOL_VERSIONS), DEFAULT_PROTOCOL_VERSIONS);
	}

	/** @throws IllegalArgumentException if the value is not both, 3.1.1 or 5.0 */
	public void setProtocolVersions(String v) {
		parseVersions(v);
		protocolVersions = v.trim();
	}

	/** @return true if clients may use the protocol level (4 for MQTT 3.1.1, 5 for MQTT 5.0) */
	public boolean isProtocolSupported(int level) {
		String v = parseVersions(getProtocolVersions());
		return level == 4 && !v.equals("5.0") || level == 5 && !v.equals("3.1.1");
	}

	private static String parseVersions(String v) {
		String t = v == null ? "" : v.trim().toLowerCase();
		if (!t.equals("both") && !t.equals("3.1.1") && !t.equals("5.0")) {
			throw new IllegalArgumentException("protocolVersions is both, 3.1.1 or 5.0, not " + v);
		}
		return t;
	}

	/** @return milliseconds between looks for expired sessions; 0 for none while running */
	public long getSweepInterval() {
		Long v = sweepInterval;
		return Math.max(0, v != null ? v : getDuration(propertyName(PROPERTY_SWEEP_INTERVAL), DEFAULT_SWEEP_INTERVAL));
	}

	public void setSweepInterval(long v) {
		sweepInterval = v;
	}

	@Override
	protected void afterRun() {
		super.afterRun();
		ExecutorService executor;
		synchronized (this) {
			executor = ownExecutor;
			ownExecutor = null;
			if (executor != null) {
				setHandlerExecutor(null);
			}
		}
		if (executor != null) {
			executor.shutdown();
			try {
				if (!executor.awaitTermination(10, TimeUnit.SECONDS)) {
					executor.shutdownNow();
				}
			} catch (InterruptedException e) {
				executor.shutdownNow();
				Thread.currentThread().interrupt();
			}
		}
		closeBroker();
	}

	// ------------------------------------------------------------------ settings

	public boolean isSyncWrites() {
		Boolean v = syncWrites;
		return v != null ? v : getBooleanProperty(propertyName(PROPERTY_SYNC_WRITES), DEFAULT_SYNC_WRITES);
	}

	public void setSyncWrites(boolean v) {
		syncWrites = v;
	}

	public boolean isAllowAnonymous() {
		Boolean v = allowAnonymous;
		return v != null ? v : getBooleanProperty(sharedName(PROPERTY_ALLOW_ANONYMOUS), DEFAULT_ALLOW_ANONYMOUS);
	}

	public void setAllowAnonymous(boolean v) {
		allowAnonymous = v;
	}

	public int getMaxPacketSize() {
		Integer v = maxPacketSize;
		return Math.max(1, v != null ? v : getIntProperty(sharedName(PROPERTY_MAX_PACKET_SIZE), DEFAULT_MAX_PACKET_SIZE));
	}

	public void setMaxPacketSize(int v) {
		maxPacketSize = v;
	}

	/** @return milliseconds a connection has to send CONNECT; 0 for no limit */
	public long getConnectTimeout() {
		Long v = connectTimeout;
		return Math.max(0, v != null ? v : getDuration(sharedName(PROPERTY_CONNECT_TIMEOUT), DEFAULT_CONNECT_TIMEOUT));
	}

	public void setConnectTimeout(long milliSeconds) {
		connectTimeout = milliSeconds;
	}

	public int getHandlerThreads() {
		Integer v = handlerThreads;
		return Math.max(1, v != null ? v : getIntProperty(sharedName(PROPERTY_HANDLER_THREADS), DEFAULT_HANDLER_THREADS));
	}

	public void setHandlerThreads(int v) {
		handlerThreads = v;
	}

	public long getMaxPendingWriteBytes() {
		Long v = maxPendingWriteBytes;
		return Math.max(0, v != null ? v : getIntProperty(sharedName(PROPERTY_MAX_PENDING_WRITE_BYTES), (int) DEFAULT_MAX_PENDING_WRITE_BYTES));
	}

	public void setMaxPendingWriteBytes(long v) {
		maxPendingWriteBytes = v;
	}

	@Override
	public List<SettingDescriptor> getSettingDescriptors() {
		List<SettingDescriptor> ret = super.getSettingDescriptors();
		ret.add(dataStoreDescriptor());
		ret.add(SettingDescriptor.builder(PROPERTY_SYNC_WRITES, SettingType.TRUE_FALSE)
				.label("Sync writes")
				.description("Make each change to the message store durable before the client is answered, so an acknowledged message survives a power failure. Off is faster and can lose recent messages.")
				.defaultValue(String.valueOf(DEFAULT_SYNC_WRITES))
				.setter(value -> setSyncWrites(Boolean.parseBoolean(value.trim())))
				.getter(() -> String.valueOf(isSyncWrites()))
				.build());
		ret.add(SettingDescriptor.builder(PROPERTY_ALLOW_ANONYMOUS, SettingType.TRUE_FALSE)
				.label("Allow anonymous")
				.description("Let a client connect without a user name. Off: a client without one is refused as not authorized.")
				.defaultValue(String.valueOf(DEFAULT_ALLOW_ANONYMOUS))
				.setter(value -> setAllowAnonymous(Boolean.parseBoolean(value.trim())))
				.getter(() -> String.valueOf(isAllowAnonymous()))
				.build());
		ret.add(SettingDescriptor.builder(PROPERTY_MAX_PACKET_SIZE, SettingType.WHOLE_NUMBER)
				.label("Largest packet")
				.description("The largest packet, in bytes, a client may send. A larger one ends the connection.")
				.defaultValue(String.valueOf(DEFAULT_MAX_PACKET_SIZE))
				.min(1)
				.setter(value -> setMaxPacketSize(Integer.parseInt(value.trim())))
				.getter(() -> String.valueOf(getMaxPacketSize()))
				.build());
		ret.add(SettingDescriptor.builder(PROPERTY_CONNECT_TIMEOUT, SettingType.TIME_SPAN)
				.label("Connect timeout")
				.description("How long a new connection has to send CONNECT before it is closed. 0 means no limit.")
				.defaultValue(Durations.format(DEFAULT_CONNECT_TIMEOUT))
				.min(0)
				.setter(value -> setConnectTimeout(Durations.parse(value)))
				.getter(() -> Durations.format(getConnectTimeout()))
				.build());
		ret.add(SettingDescriptor.builder(PROPERTY_HANDLER_THREADS, SettingType.WHOLE_NUMBER)
				.label("Handler threads")
				.description("How many threads handle the packets of all connections. The packets of one connection are always handled one at a time, in order.")
				.defaultValue(String.valueOf(DEFAULT_HANDLER_THREADS))
				.min(1)
				.advanced(true)
				.setter(value -> setHandlerThreads(Integer.parseInt(value.trim())))
				.getter(() -> String.valueOf(getHandlerThreads()))
				.build());
		ret.add(SettingDescriptor.builder(PROPERTY_MAX_PENDING_WRITE_BYTES, SettingType.WHOLE_NUMBER)
				.label("Most bytes waiting for a client")
				.description("A message that may be left out (QoS 0) is not sent to a client while more than this many bytes wait to be written to it, because it is slow to read.")
				.defaultValue(String.valueOf(DEFAULT_MAX_PENDING_WRITE_BYTES))
				.min(0)
				.advanced(true)
				.setter(value -> setMaxPendingWriteBytes(Long.parseLong(value.trim())))
				.getter(() -> String.valueOf(getMaxPendingWriteBytes()))
				.build());
		ret.add(SettingDescriptor.builder(PROPERTY_MAX_INFLIGHT, SettingType.WHOLE_NUMBER)
				.label("Most messages in flight")
				.description("The most QoS 1 and 2 messages sent to one client and not yet acknowledged. More wait in the client's queue.")
				.defaultValue(String.valueOf(DEFAULT_MAX_INFLIGHT))
				.min(1).max(65535)
				.setter(value -> setMaxInflight(Integer.parseInt(value.trim())))
				.getter(() -> String.valueOf(getMaxInflight()))
				.build());
		ret.add(SettingDescriptor.builder(PROPERTY_MAX_QUEUED_MESSAGES, SettingType.WHOLE_NUMBER)
				.label("Most queued messages")
				.description("The most QoS 1 and 2 messages held for one client, sent or not. A client that is offline keeps its queue.")
				.defaultValue(String.valueOf(DEFAULT_MAX_QUEUED_MESSAGES))
				.min(1)
				.setter(value -> setMaxQueuedMessages(Integer.parseInt(value.trim())))
				.getter(() -> String.valueOf(getMaxQueuedMessages()))
				.build());
		ret.add(SettingDescriptor.builder(PROPERTY_QUEUE_FULL_POLICY, SettingType.CHOICE)
				.label("When a queue is full")
				.description("dropOldest drops the oldest message not yet sent, dropNewest does not queue the new one, reject is dropNewest for MQTT 3.1.1 (which cannot tell the publisher). Each drop is logged.")
				.defaultValue(DEFAULT_QUEUE_FULL_POLICY)
				.allowed("dropOldest", "dropNewest", "reject")
				.setter(value -> setQueueFullPolicy(value.trim()))
				.getter(this::getQueueFullPolicy)
				.build());
		ret.add(SettingDescriptor.builder(PROPERTY_SESSION_EXPIRY, SettingType.TIME_SPAN)
				.label("Session lifetime")
				.description("How long a client may be offline before its session, with its subscriptions and queue, is deleted.")
				.defaultValue(Durations.format(DEFAULT_SESSION_EXPIRY))
				.min(1)
				.setter(value -> setSessionExpiry(Durations.parse(value)))
				.getter(() -> Durations.format(getSessionExpiry()))
				.build());
		ret.add(SettingDescriptor.builder(PROPERTY_MAX_OFFLINE_SESSIONS, SettingType.WHOLE_NUMBER)
				.label("Most offline sessions in memory")
				.description("The most sessions of clients that are not connected kept in memory. The others are read from the store when the client connects.")
				.defaultValue(String.valueOf(DEFAULT_MAX_OFFLINE_SESSIONS))
				.min(1)
				.advanced(true)
				.setter(value -> setMaxOfflineSessions(Integer.parseInt(value.trim())))
				.getter(() -> String.valueOf(getMaxOfflineSessions()))
				.build());
		ret.add(SettingDescriptor.builder(PROPERTY_PROTOCOL_VERSIONS, SettingType.CHOICE)
				.label("MQTT versions accepted")
				.description("The versions of MQTT a client may ask for on this port: both, 3.1.1 or 5.0. A client that asks for another gets the error the version says.")
				.defaultValue(DEFAULT_PROTOCOL_VERSIONS)
				.allowed("both", "3.1.1", "5.0")
				.setter(value -> setProtocolVersions(value))
				.getter(this::getProtocolVersions)
				.build());
		ret.add(SettingDescriptor.builder(PROPERTY_RESPONSE_INFORMATION, SettingType.TEXT)
				.label("Response information")
				.description("MQTT 5.0 clients that ask for it are told this text in CONNACK, to use as the base of a topic for request/response messaging. Empty: nothing is sent.")
				.defaultValue(DEFAULT_RESPONSE_INFORMATION)
				.advanced(true)
				.setter(value -> setResponseInformation(value))
				.getter(this::getResponseInformation)
				.build());
		ret.add(SettingDescriptor.builder(PROPERTY_TOPIC_ALIAS_MAXIMUM, SettingType.WHOLE_NUMBER)
				.label("Most topic aliases per client")
				.description("MQTT 5.0 clients may replace a long topic name with a number, up to this many for one connection. 0 turns them off.")
				.defaultValue(String.valueOf(DEFAULT_TOPIC_ALIAS_MAXIMUM))
				.min(0).max(65535)
				.advanced(true)
				.setter(value -> setTopicAliasMaximum(Integer.parseInt(value.trim())))
				.getter(() -> String.valueOf(getTopicAliasMaximum()))
				.build());
		ret.add(SettingDescriptor.builder(PROPERTY_SWEEP_INTERVAL, SettingType.TIME_SPAN)
				.label("Look for expired sessions every")
				.description("How often the server looks for sessions that have been offline too long. 0 means only at start.")
				.defaultValue(Durations.format(DEFAULT_SWEEP_INTERVAL))
				.min(0)
				.advanced(true)
				.setter(value -> setSweepInterval(Durations.parse(value)))
				.getter(() -> Durations.format(getSweepInterval()))
				.build());
		TlsDescriptors.addTo(ret, this, "the broker's port");
		return ret;
	}
}
