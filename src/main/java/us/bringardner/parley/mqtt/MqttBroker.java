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
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;

import us.bringardner.parley.core.BaseObject;
import us.bringardner.parley.core.cache.ExpiringCache;
import us.bringardner.parley.core.cache.ExpiringCacheAdapter;
import us.bringardner.parley.files.FileSource;
import us.bringardner.parley.core.NamedExecutors;
import us.bringardner.parley.mqtt.codec.MqttProtocolException;
import us.bringardner.parley.mqtt.codec.PropertyBytes;
import us.bringardner.parley.mqtt.packet.DisconnectPacket;
import us.bringardner.parley.mqtt.packet.MqttProperties;
import us.bringardner.parley.mqtt.packet.PropertyId;
import us.bringardner.parley.mqtt.packet.PropertyScope;
import us.bringardner.parley.mqtt.packet.ReasonCode;
import us.bringardner.parley.mqtt.codec.MqttEncoder;
import us.bringardner.parley.mqtt.packet.MqttPacket;
import us.bringardner.parley.mqtt.packet.PubAckPacket;
import us.bringardner.parley.mqtt.packet.PubCompPacket;
import us.bringardner.parley.mqtt.packet.PubRecPacket;
import us.bringardner.parley.mqtt.packet.PubRelPacket;
import us.bringardner.parley.mqtt.packet.PublishPacket;
import us.bringardner.parley.mqtt.packet.Subscription;
import us.bringardner.parley.mqtt.session.ClientSession;
import us.bringardner.parley.mqtt.session.RetainedIndex;
import us.bringardner.parley.mqtt.session.SessionState;
import us.bringardner.parley.mqtt.session.TopicTree;
import us.bringardner.parley.mqtt.store.MqttStore;
import us.bringardner.parley.mqtt.store.ReferenceState;
import us.bringardner.parley.mqtt.store.StoredMessage;
import us.bringardner.parley.mqtt.store.StoredSubscription;
import us.bringardner.parley.mqtt.store.StoredSession;

/**
 * What every port of a broker shares: the store, the topic tree, the retained messages and the clients. It does not know about
 * sockets, so it can be tested without them; {@link MqttServer} gives it the connections.
 * <p>
 * <b>Delivery.</b> A message goes to each subscriber at the lower of the QoS of the message and the QoS the subscription was
 * granted. At QoS 0 it is sent at once to a client that is connected and not too slow to read, and is otherwise left out. At QoS
 * 1 and 2 a reference to the stored message is queued in the subscriber's session, and sent when the session has fewer than
 * {@code maxInflight} messages sent and not acknowledged; a client that is offline finds its queue when it connects with its
 * session kept. A full queue follows the queue full policy. Every change to a session is written to the store before it is
 * acted on, so before the client is answered.
 * <p>
 * <b>Sessions.</b> A session that is online lives in its connection's {@link ClientSession}. An offline one stays in an
 * {@link ExpiringCache} of at most {@code maxOfflineSessions} (an evicted one is read from the store when needed again) and is
 * deleted when it has been offline for {@code sessionExpiry}: when it is found out, and by {@link #sweepExpired()}.
 *
 * @author Tony Bringardner
 */
public class MqttBroker extends BaseObject implements AutoCloseable {

	/** The highest QoS a subscription is granted */
	public static final int MAX_GRANTED_QOS = 2;

	private static final MqttEncoder ENCODER = new MqttEncoder();
	private static final MqttEncoder ENCODER5 = new MqttEncoder(5);
	/** The properties of a PUBLISH that are passed on to the subscribers */
	private static final PropertyId[] FORWARDED = { PropertyId.PAYLOAD_FORMAT_INDICATOR, PropertyId.MESSAGE_EXPIRY_INTERVAL,
			PropertyId.CONTENT_TYPE, PropertyId.RESPONSE_TOPIC, PropertyId.CORRELATION_DATA, PropertyId.USER_PROPERTY };

	private final MqttStore store;
	private final MqttBrokerOptions options;
	private final TopicTree tree = new TopicTree();
	private final RetainedIndex retained = new RetainedIndex();
	private final Map<String, ClientSession> online = new ConcurrentHashMap<>();
	// client ID to the time it disconnected, for every session that is kept and offline
	private final Map<String, Long> disconnectedAt = new ConcurrentHashMap<>();
	private final ExpiringCache<String, SessionState> offline;
	// client ID to the session's own time offline, for sessions of MQTT 5.0 clients (else the setting applies)
	private final Map<String, Long> expiryMillis = new ConcurrentHashMap<>();
	// client ID to the timer of a will that waits for its Will Delay Interval
	private final Map<String, ScheduledFuture<?>> pendingWills = new ConcurrentHashMap<>();
	private ScheduledExecutorService willTimer;
	// connect, disconnect, expiry and finding a session's state take it, so a client ID is dealt with in order
	private final Object connectLock = new Object();
	private boolean opened;
	private volatile boolean stopping;

	/**
	 * @param root the directory of the store
	 * @param sync true to make each write durable before it is answered (the right choice for a broker)
	 */
	public MqttBroker(FileSource root, boolean sync) {
		this(root, sync, new MqttBrokerOptions());
	}

	public MqttBroker(FileSource root, boolean sync, MqttBrokerOptions options) {
		this.store = new MqttStore(root, sync);
		this.options = options;
		this.offline = new ExpiringCache<>(options.getMaxOfflineSessions(), () -> options.getClock().getAsLong() * 1_000_000L,
				new ExpiringCacheAdapter<String, SessionState>() {
					@Override
					public void expired(String clientId, SessionState state) {
						expireSession(clientId);
					}
				});
	}

	/** @return the bytes of a packet of MQTT 3.1.1, ready to write */
	public static byte[] bytes(MqttPacket packet) {
		return bytes(packet, 4);
	}

	/** @return the bytes of a packet of the version (4 or 5), ready to write */
	public static byte[] bytes(MqttPacket packet, int version) {
		ByteBuffer b = (version >= 5 ? ENCODER5 : ENCODER).encode(packet);
		byte[] ret = new byte[b.remaining()];
		b.get(ret);
		return ret;
	}

	/** @return the properties of a PUBLISH that are passed on to subscribers */
	public static MqttProperties forwarded(MqttProperties props) {
		return props.only(FORWARDED);
	}

	private MqttProperties propertiesOf(StoredMessage m) {
		if (m.getProperties().length == 0) {
			return MqttProperties.EMPTY;
		}
		try {
			return PropertyBytes.fromBytes(m.getProperties(), PropertyScope.PUBLISH);
		} catch (MqttProtocolException e) {
			logWarn("The properties of message " + m.getId() + " can't be read, so they are not sent: " + e.getMessage());
			return MqttProperties.EMPTY;
		}
	}

	/** @return milliseconds the message may still be delivered, or -1 if it has no Message Expiry Interval; 0 or less if it has expired */
	private long millisLeft(StoredMessage m, MqttProperties props) {
		Long interval = props.getMessageExpiryInterval();
		return interval == null ? -1 : interval * 1000L - (now() - m.getPublishedAt());
	}

	private boolean isExpired(StoredMessage m) {
		MqttProperties props = propertiesOf(m);
		return props.getMessageExpiryInterval() != null && millisLeft(m, props) <= 0;
	}

	/**
	 * The PUBLISH to send to a client of the version for a stored message; a 3.1.1 client gets no properties. A 5.0 client gets the
	 * Message Expiry Interval that is left.
	 *
	 * @return null if the message has expired and is not to be delivered
	 */
	private PublishPacket publishPacket(String clientId, int version, StoredMessage m, boolean dup, int qos, boolean retain, int packetId) {
		MqttProperties props = propertiesOf(m);
		if (version >= 5) {
			List<Integer> ids = tree.identifiersOf(clientId, m.getTopicName());
			if (!ids.isEmpty()) {
				MqttProperties.Builder b = props.toBuilder();
				for (int i : ids) {
					b.subscriptionIdentifier(i);
				}
				props = b.build();
			}
		}
		long left = millisLeft(m, props);
		if (props.getMessageExpiryInterval() != null) {
			if (left <= 0) {
				return null;
			}
			if (version >= 5) {
				props = props.toBuilder().messageExpiryInterval((left + 999) / 1000).build();
			}
		}
		return new PublishPacket(dup, qos, retain, m.getTopicName(), packetId, m.getPayload(), version >= 5 ? props : MqttProperties.EMPTY);
	}

	/** @return true if the packet is no larger than the client says it accepts */
	private static boolean fits(ClientSession cs, byte[] data) {
		return cs.getMaxPacketSize() <= 0 || data.length <= cs.getMaxPacketSize();
	}

	/** Removes the retained messages that have expired */
	private void sweepRetained() {
		for (Map.Entry<String, Long> e : retained.match("#").entrySet()) {
			try {
				StoredMessage m = store.readMessage(e.getValue());
				if (m != null && isExpired(m)) {
					store.clearRetained(e.getKey());
					retained.clear(e.getKey());
				}
			} catch (IOException ex) {
				logWarn("Could not check the retained message on " + e.getKey() + ": " + ex.getMessage());
			}
		}
	}

	/** Disconnects a client with a reason (MQTT 5.0 clients are told; others are just closed), after what is queued is written */
	public void disconnect(ClientSession s, int reasonCode) {
		if (s.getProtocolVersion() >= 5) {
			try {
				s.send(bytes(new DisconnectPacket(reasonCode, MqttProperties.EMPTY), 5));
			} catch (IOException e) {
				logDebug(() -> "Could not tell " + s + " why it is disconnected: " + e.getMessage());
			}
			s.closeAfterFlush();
		} else {
			s.close();
		}
	}

	private long now() {
		return options.getClock().getAsLong();
	}

	/**
	 * Opens the store, ends the sessions that a crash left from clients that asked for clean sessions, and builds the topic tree
	 * and the retained index. A client that was connected when the broker stopped is counted as having disconnected now.
	 *
	 * @throws IOException if the store can't be opened, for example another broker has it
	 */
	public synchronized void open() throws IOException {
		if (opened) {
			return;
		}
		MqttStore.ScanResult r = store.open();
		try {
			for (String id : r.cleanSessions) {
				store.deleteSession(id);
			}
			for (Map.Entry<String, Map<String, StoredSubscription>> e : r.subscriptionDetails.entrySet()) {
				if (!r.cleanSessions.contains(e.getKey())) {
					for (Map.Entry<String, StoredSubscription> s : e.getValue().entrySet()) {
						tree.subscribe(e.getKey(), s.getKey(), s.getValue());
					}
				}
			}
			retained.load(store.getRetained());
			willTimer = NamedExecutors.singleThreadScheduled("mqtt-will");
			for (Map.Entry<String, Long> e : r.sessionExpiry.entrySet()) {
				if (!r.cleanSessions.contains(e.getKey())) {
					expiryMillis.put(e.getKey(), e.getValue());
				}
			}
			for (Map.Entry<String, Long> e : r.disconnectedAt.entrySet()) {
				if (!r.cleanSessions.contains(e.getKey())) {
					long t = e.getValue();
					if (t == 0) {
						t = now();
						store.markDisconnected(e.getKey(), t);
					}
					disconnectedAt.put(e.getKey(), t);
				}
			}
		} catch (IOException | RuntimeException e) {
			store.close();
			throw e;
		}
		for (Map.Entry<String, long[]> e : r.pendingWills.entrySet()) {
			if (r.disconnectedAt.containsKey(e.getKey()) && !r.cleanSessions.contains(e.getKey())) {
				scheduleWill(e.getKey(), e.getValue()[1]);
			}
		}
		stopping = false;
		opened = true;
		logInfo("The MQTT broker is open: " + r + ", " + tree.size() + " subscriptions");
	}

	/** Closes every connection and the store, so another broker can open it. Wills are not published. */
	@Override
	public synchronized void close() {
		stopping = true;
		for (ClientSession s : new ArrayList<>(online.values())) {
			disconnect(s, ReasonCode.SERVER_SHUTTING_DOWN.getCode());
		}
		online.clear();
		offline.clear();
		disconnectedAt.clear();
		expiryMillis.clear();
		pendingWills.clear();
		if (willTimer != null) {
			willTimer.shutdownNow();
			willTimer = null;
		}
		store.close();
		opened = false;
	}

	public MqttStore getStore() {
		return store;
	}

	public TopicTree getTopicTree() {
		return tree;
	}

	public RetainedIndex getRetainedIndex() {
		return retained;
	}

	public MqttBrokerOptions getOptions() {
		return options;
	}

	/** @return the connected client with this ID, or null */
	public ClientSession getClient(String clientId) {
		return online.get(clientId);
	}

	/** @return how many clients are connected */
	public int getClientCount() {
		return online.size();
	}

	/** @return how many sessions are kept for clients that are not connected */
	public int getOfflineSessionCount() {
		return disconnectedAt.size();
	}

	/** @return the state of the client's session, online or offline (read from the store if it was not in memory), or null if it has none */
	public SessionState getSessionState(String clientId) throws IOException {
		synchronized (connectLock) {
			return stateOf(clientId);
		}
	}

	// ------------------------------------------------------------------ connect and disconnect

	/**
	 * Makes the session of a client that has connected. A client already connected with the same ID is disconnected first and its
	 * will is published. With clean session the client's old session is discarded and a new one made; otherwise the old one is used
	 * if there is one. Nothing is sent to the client until {@link #resume} is called, which is after CONNACK.
	 *
	 * @return true if the client's session from an earlier connection is being used (CONNACK's session present flag)
	 * @throws IOException if the store fails; the client is not connected
	 */
	public boolean connect(ClientSession session) throws IOException {
		String id = session.getClientId();
		ClientSession old;
		boolean present = false;
		synchronized (connectLock) {
			old = online.get(id);
			SessionState state = null;
			if (!session.isCleanStart()) {
				// a new connection to the session before the Will Delay Interval has passed: the will is not published
				cancelPendingWill(id);
			}
			if (session.isCleanStart()) {
				discardSession(id);
				store.createSession(id, session.isEphemeral());
				state = new SessionState(id);
			} else {
				if (old != null && !old.isEphemeral()) {
					state = old.getState();
				} else if (old != null) {
					// the client that made it had asked for a clean session; it ends with that connection
					discardSession(id);
				} else {
					state = offlineState(id);
				}
				if (state == null) {
					store.createSession(id, session.isEphemeral());
					state = new SessionState(id);
				} else {
					present = true;
					store.markConnected(id);
				}
			}
			offline.remove(id);
			disconnectedAt.remove(id);
			if (session.getExpiryMillis() >= 0) {
				expiryMillis.put(id, session.getExpiryMillis());
				store.setSessionExpiry(id, session.getExpiryMillis());
			} else if (expiryMillis.remove(id) != null) {
				store.setSessionExpiry(id, -1);
			}
			session.setState(state);
			online.put(id, session);
			if (old != null) {
				old.takeOver();
			}
		}
		if (old != null) {
			logInfo("The client " + id + " connected again, so its earlier connection is closed");
			disconnect(old, ReasonCode.SESSION_TAKEN_OVER.getCode());
			publishWill(old, true);
		}
		return present;
	}

	/**
	 * The connection of a session has closed. A clean session ends; another stays, offline. The will is published unless the client
	 * sent DISCONNECT. Nothing happens for a session that another connection has taken over (its will was published then), or when
	 * the broker is stopping.
	 */
	public void disconnected(ClientSession session) {
		if (stopping) {
			return;
		}
		String id = session.getClientId();
		synchronized (connectLock) {
			if (!online.remove(id, session)) {
				return;
			}
			try {
				if (session.isEphemeral()) {
					session.getState().markDeleted();
					discardSession(id);
				} else {
					long t = now();
					store.markDisconnected(id, t);
					disconnectedAt.put(id, t);
					keep(id, session.getState(), t);
				}
			} catch (IOException e) {
				logWarn("Could not record that " + id + " disconnected", e);
			}
		}
		publishWill(session, false);
	}

	/** The time a session of the client may stay offline */
	private long expiryOf(String id) {
		Long v = expiryMillis.get(id);
		return v != null ? v : options.getSessionExpiry();
	}

	/**
	 * Changes the Session Expiry Interval of a connected client (MQTT 5.0 DISCONNECT); an interval of 0 makes the session end with
	 * the connection
	 *
	 * @param millis already capped by the broker's setting
	 */
	public void updateExpiry(ClientSession session, long millis) throws IOException {
		synchronized (connectLock) {
			if (online.get(session.getClientId()) != session) {
				return;
			}
			session.setExpiryMillis(millis);
			session.setEphemeral(millis == 0);
			expiryMillis.put(session.getClientId(), millis);
			store.setSessionExpiry(session.getClientId(), millis);
		}
	}

	/**
	 * Publishes the will of a connection that ended without DISCONNECT, or keeps it until its Will Delay Interval has passed (or the
	 * session ends, if that comes first)
	 *
	 * @param takenOver true if the connection ended because the client connected again: a delayed will is then not published
	 */
	private void publishWill(ClientSession session, boolean takenOver) {
		ClientSession.Will w = session.takeWill();
		if (w == null || stopping) {
			return;
		}
		long delay = w.getDelaySeconds() * 1000L;
		if (delay > 0 && !session.isEphemeral()) {
			if (takenOver) {
				return;
			}
			delay = Math.min(delay, expiryOf(session.getClientId()));
			try {
				StoredMessage m = store.putMessage(w.getTopicName(), w.getQos(), w.isRetain(), w.getPayload(),
						PropertyBytes.toBytes(forwarded(w.getProperties()), PropertyScope.PUBLISH));
				try {
					synchronized (connectLock) {
						if (online.containsKey(session.getClientId()) || !store.hasSession(session.getClientId())) {
							return;
						}
						store.clearWill(session.getClientId());
						store.setWill(session.getClientId(), m.getId(), now() + delay);
						scheduleWill(session.getClientId(), now() + delay);
					}
				} finally {
					store.endPublish(m.getId());
				}
			} catch (IOException e) {
				logWarn("Could not keep the will of " + session.getClientId() + " for its delay, so it is published now", e);
				publishNow(w, session);
			}
			return;
		}
		publishNow(w, session);
	}

	private void publishNow(ClientSession.Will w, ClientSession session) {
		try {
			publishInternal(w.getTopicName(), w.getQos(), w.isRetain(), w.getPayload(), null, forwarded(w.getProperties()), null);
		} catch (IOException e) {
			logWarn("Could not publish the will of " + session.getClientId(), e);
		}
	}

	/** Holds connectLock or runs at start. Schedules the will of the client for the wall-clock time */
	private void scheduleWill(String id, long fireAt) {
		ScheduledExecutorService t = willTimer;
		if (t == null) {
			return;
		}
		long wait = Math.max(0, fireAt - now());
		ScheduledFuture<?> f = t.schedule(() -> {
			try {
				fireWill(id);
			} catch (RuntimeException | IOException e) {
				logWarn("Could not publish the delayed will of " + id, e);
			}
		}, wait, TimeUnit.MILLISECONDS);
		ScheduledFuture<?> old = pendingWills.put(id, f);
		if (old != null) {
			old.cancel(false);
		}
	}

	private void fireWill(String id) throws IOException {
		StoredMessage m = null;
		synchronized (connectLock) {
			if (pendingWills.remove(id) == null || online.containsKey(id)) {
				return;
			}
			m = takeStoredWill(id);
		}
		publishStoredWill(m);
	}

	/** Reads the waiting will of the session and gives up its reference; null if there is none. Holds connectLock. */
	private StoredMessage takeStoredWill(String id) throws IOException {
		StoredSession s = store.loadSession(id);
		if (s == null || s.getWillMessageId() == 0) {
			return null;
		}
		StoredMessage m = store.readMessage(s.getWillMessageId());
		store.clearWill(id);
		return m;
	}

	private void publishStoredWill(StoredMessage m) throws IOException {
		if (m == null || stopping) {
			return;
		}
		MqttProperties props = MqttProperties.EMPTY;
		try {
			props = PropertyBytes.fromBytes(m.getProperties(), PropertyScope.PUBLISH);
		} catch (MqttProtocolException e) {
			logWarn("The properties of a delayed will can't be read, so they are not sent: " + e.getMessage());
		}
		publishInternal(m.getTopicName(), m.getQos(), m.isRetain(), m.getPayload(), null, props, null);
	}

	/** A new connection to the session was made: the will that waited for its delay is not published. Holds connectLock. */
	private void cancelPendingWill(String id) throws IOException {
		ScheduledFuture<?> f = pendingWills.remove(id);
		if (f != null) {
			f.cancel(false);
			store.clearWill(id);
		}
	}

	/** The session ends: a will that waited for its delay is published now. Holds connectLock. */
	private void firePendingWill(String id) throws IOException {
		ScheduledFuture<?> f = pendingWills.remove(id);
		if (f != null) {
			f.cancel(false);
			publishStoredWill(takeStoredWill(id));
		}
	}

	/** Puts an offline session's state in the cache for what is left of its time */
	private void keep(String id, SessionState state, long disconnectedAtMillis) {
		long left = disconnectedAtMillis + expiryOf(id) - now();
		offline.put(id, state, left * 1_000_000L, offline.generation());
	}

	/** Deletes a session from the store, the topic tree and memory; nothing happens for a client that has none. Holds connectLock. */
	private void discardSession(String id) throws IOException {
		ClientSession cs = online.get(id);
		if (cs != null && cs.getState() != null) {
			synchronized (cs.getState()) {
				cs.getState().markDeleted();
			}
		}
		ExpiringCache.Kept<SessionState> kept = offline.get(id);
		if (kept != null && kept.value() != null) {
			synchronized (kept.value()) {
				kept.value().markDeleted();
			}
		}
		offline.remove(id);
		disconnectedAt.remove(id);
		tree.removeClient(id);
		firePendingWill(id);
		expiryMillis.remove(id);
		if (store.hasSession(id)) {
			store.deleteSession(id);
		}
	}

	/**
	 * The state of a session that is not connected, from memory or else the store; null if the client has none or it had expired,
	 * which deletes it. Holds connectLock.
	 */
	private SessionState offlineState(String id) throws IOException {
		Long t = disconnectedAt.get(id);
		if (t != null && now() - t >= expiryOf(id)) {
			discardSession(id);
			logInfo("The session of " + id + " has expired and is deleted");
			return null;
		}
		ExpiringCache.Kept<SessionState> kept = offline.get(id);
		if (kept != null && kept.value() != null) {
			return kept.value();
		}
		if (!store.hasSession(id)) {
			disconnectedAt.remove(id);
			return null;
		}
		StoredSession stored = store.loadSession(id);
		if (stored == null) {
			disconnectedAt.remove(id);
			return null;
		}
		if (stored.isCleanSession()) {
			discardSession(id);
			return null;
		}
		SessionState state = SessionState.from(stored);
		long since = t != null ? t : (stored.getDisconnectedAt() > 0 ? stored.getDisconnectedAt() : now());
		disconnectedAt.put(id, since);
		keep(id, state, since);
		return state;
	}

	/** @return the state of the client's session, connected or not; null if it has none. Holds connectLock. */
	private SessionState stateOf(String id) throws IOException {
		ClientSession cs = online.get(id);
		if (cs != null) {
			return cs.getState();
		}
		return offlineState(id);
	}

	/** Deletes the session of a client that has been offline too long, if it still is and nobody has connected */
	private void expireSession(String id) {
		synchronized (connectLock) {
			if (online.containsKey(id)) {
				return;
			}
			Long t = disconnectedAt.get(id);
			if (t == null || now() - t < expiryOf(id)) {
				return;
			}
			try {
				discardSession(id);
				logInfo("The session of " + id + " has expired and is deleted");
			} catch (IOException e) {
				logWarn("Could not delete the expired session of " + id, e);
			}
		}
	}

	/**
	 * Deletes the sessions of clients that have been offline for {@code sessionExpiry}. The server calls it now and then.
	 *
	 * @return how many sessions were deleted
	 */
	public int sweepExpired() {
		int before = disconnectedAt.size();
		long now = now();
		for (Map.Entry<String, Long> e : new ArrayList<>(disconnectedAt.entrySet())) {
			if (now - e.getValue() >= expiryOf(e.getKey())) {
				expireSession(e.getKey());
			}
		}
		sweepRetained();
		return before - disconnectedAt.size();
	}

	// ------------------------------------------------------------------ after CONNACK

	/**
	 * Called once CONNACK has been written: lets the broker send to the client, first sending again what it had sent and not had
	 * acknowledged (a PUBLISH with DUP set, or a PUBREL, in the order they were sent), then what is queued.
	 */
	public void resume(ClientSession cs) throws IOException {
		SessionState st = cs.getState();
		synchronized (st) {
			for (SessionState.Ref r : new ArrayList<>(st.refs())) {
				if (r.getState() == ReferenceState.QUEUED) {
					continue;
				}
				if (r.getState() == ReferenceState.SENT) {
					StoredMessage m = store.readMessage(r.getMessageId());
					if (m == null) {
						store.release(cs.getClientId(), r.getMessageId());
						st.remove(r);
						continue;
					}
					PublishPacket pp = publishPacket(cs.getClientId(), cs.getProtocolVersion(), m, true, r.getQos(), r.isRetain(), r.getPacketId());
					byte[] data = pp == null ? null : bytes(pp, cs.getProtocolVersion());
					if (data == null || !fits(cs, data)) {
						logDebug(() -> "Not sending message " + m.getId() + " again to " + cs + ": " + (data == null ? "it expired" : "it is larger than the client accepts"));
						store.release(cs.getClientId(), r.getMessageId());
						st.remove(r);
						continue;
					}
					cs.send(data);
				} else {
					cs.send(bytes(new PubRelPacket(r.getPacketId())));
				}
			}
			cs.setReady(true);
		}
		pump(cs);
	}

	/** Sends the queued messages of a connected client, as many as {@code maxInflight} allows */
	void pump(ClientSession cs) throws IOException {
		SessionState st = cs.getState();
		String id = cs.getClientId();
		synchronized (st) {
			if (!cs.isReady() || st.isDeleted()) {
				return;
			}
			for (SessionState.Ref r : new ArrayList<>(st.refs())) {
				if (st.inflight() >= Math.min(options.getMaxInflight(), cs.getReceiveMaximum())) {
					break;
				}
				if (r.getState() != ReferenceState.QUEUED) {
					continue;
				}
				StoredMessage m = store.readMessage(r.getMessageId());
				if (m == null) {
					store.release(id, r.getMessageId());
					st.remove(r);
					continue;
				}
				int packetId = st.allocatePacketId();
				PublishPacket pp = publishPacket(id, cs.getProtocolVersion(), m, false, r.getQos(), r.isRetain(), packetId);
				byte[] data = pp == null ? null : bytes(pp, cs.getProtocolVersion());
				if (data == null || !fits(cs, data)) {
					logDebug(() -> "Not sending message " + m.getId() + " to " + id + ": " + (data == null ? "it expired" : "it is larger than the client accepts"));
					store.release(id, r.getMessageId());
					st.remove(r);
					continue;
				}
				store.updateReference(id, r.getMessageId(), ReferenceState.SENT, packetId);
				st.sent(r, packetId);
				cs.send(data);
			}
		}
	}

	/** The client sent PUBACK, PUBREC or PUBCOMP for a message the broker sent it */
	public void acknowledge(ClientSession cs, MqttPacket p) throws IOException {
		SessionState st = cs.getState();
		String id = cs.getClientId();
		synchronized (st) {
			SessionState.Ref r = st.byPacketId(p.getPacketId());
			if (r == null) {
				return;
			}
			switch (p.getType()) {
			case PUBACK:
				if (r.getQos() == 1 && r.getState() == ReferenceState.SENT) {
					store.release(id, r.getMessageId());
					st.remove(r);
				}
				break;
			case PUBREC:
				if (r.getQos() == 2) {
					if (r.getState() == ReferenceState.SENT) {
						store.updateReference(id, r.getMessageId(), ReferenceState.PUBREL_SENT, r.getPacketId());
						st.pubrelSent(r);
					}
					cs.send(bytes(new PubRelPacket(r.getPacketId())));
				}
				break;
			case PUBCOMP:
				if (r.getQos() == 2 && r.getState() == ReferenceState.PUBREL_SENT) {
					store.release(id, r.getMessageId());
					st.remove(r);
				}
				break;
			default:
				break;
			}
		}
		pump(cs);
	}

	// ------------------------------------------------------------------ subscriptions

	/**
	 * Adds subscriptions, each granted at the QoS asked for up to {@value #MAX_GRANTED_QOS}
	 *
	 * @return the return codes for SUBACK, one per subscription
	 */
	public List<Integer> subscribe(ClientSession session, List<Subscription> subscriptions) throws IOException {
		return subscribe(session, subscriptions, 0, null);
	}

	/**
	 * Adds subscriptions with their MQTT 5.0 options.
	 *
	 * @param identifier the Subscription Identifier of the SUBSCRIBE packet, or 0 if it has none
	 * @param existed if not null, one entry is added for each subscription: true if the client already had a subscription to the filter
	 * @return the return codes for SUBACK, one per subscription
	 */
	public List<Integer> subscribe(ClientSession session, List<Subscription> subscriptions, int identifier, List<Boolean> existed) throws IOException {
		List<Integer> codes = new ArrayList<>();
		for (Subscription s : subscriptions) {
			String filter = s.getTopicFilter();
			boolean shared = filter.startsWith("$share/");
			if (shared && (session.getProtocolVersion() < 5 || TopicTree.shareName(filter) == null
					|| TopicTree.shareName(filter).isEmpty() || TopicTree.plainFilter(filter).isEmpty())) {
				// 3.1.1 has no shared subscriptions, and the share name and the filter must both be there
				codes.add(session.getProtocolVersion() < 5 ? 0x80 : ReasonCode.TOPIC_FILTER_INVALID.getCode());
				if (existed != null) {
					existed.add(false);
				}
				continue;
			}
			int granted = Math.min(s.getQos(), MAX_GRANTED_QOS);
			StoredSubscription sub = new StoredSubscription(granted, s.isNoLocal(), s.isRetainAsPublished(), s.getRetainHandling(), identifier);
			if (existed != null) {
				existed.add(tree.hasSubscription(session.getClientId(), filter));
			}
			store.addSubscription(session.getClientId(), filter, sub);
			tree.subscribe(session.getClientId(), filter, sub);
			codes.add(granted);
		}
		return codes;
	}

	/** @return the reason codes for UNSUBACK, one per filter: success, or no subscription existed */
	public List<Integer> unsubscribe(ClientSession session, List<String> topicFilters) throws IOException {
		List<Integer> codes = new ArrayList<>();
		for (String f : topicFilters) {
			store.removeSubscription(session.getClientId(), f);
			boolean had = tree.unsubscribe(session.getClientId(), f);
			codes.add(had ? ReasonCode.SUCCESS.getCode() : ReasonCode.NO_SUBSCRIPTION_EXISTED.getCode());
		}
		return codes;
	}

	/**
	 * Sends the retained messages that match new subscriptions, with the retain flag set, at the lower of the message's QoS and the
	 * granted QoS. Called after SUBACK is written.
	 *
	 * @param granted what {@link #subscribe} returned
	 */
	public void sendRetained(ClientSession session, List<Subscription> subscriptions, List<Integer> granted) throws IOException {
		sendRetained(session, subscriptions, granted, null);
	}

	/**
	 * As {@link #sendRetained(ClientSession, List, List)}, keeping to each subscription's Retain Handling: 0 sends them, 1 only when
	 * the subscription is new, 2 not at all. A shared subscription never gets retained messages.
	 *
	 * @param existed what {@link #subscribe(ClientSession, List, int, List)} filled in, or null to treat every subscription as new
	 */
	public void sendRetained(ClientSession session, List<Subscription> subscriptions, List<Integer> granted, List<Boolean> existed) throws IOException {
		for (int i = 0; i < subscriptions.size(); i++) {
			if (granted.get(i) >= 0x80 || subscriptions.get(i).getTopicFilter().startsWith("$share/")) {
				continue;
			}
			int handling = subscriptions.get(i).getRetainHandling();
			if (handling == 2 || (handling == 1 && existed != null && existed.get(i))) {
				continue;
			}
			for (Map.Entry<String, Long> e : retained.match(subscriptions.get(i).getTopicFilter()).entrySet()) {
				StoredMessage m = store.readMessage(e.getValue());
				if (m == null) {
					continue;
				}
				int qos = Math.min(granted.get(i), m.getQos());
				if (qos == 0) {
					PublishPacket pp = publishPacket(session.getClientId(), session.getProtocolVersion(), m, false, 0, true, 0);
					if (pp != null) {
						byte[] data = bytes(pp, session.getProtocolVersion());
						if (fits(session, data)) {
							session.sendOptional(data);
						}
					}
				} else {
					enqueue(session.getClientId(), m, qos, true);
				}
			}
		}
	}

	// ------------------------------------------------------------------ publishing

	/**
	 * A client published a message
	 *
	 * @return the packet to answer with: PUBACK for QoS 1, PUBREC for QoS 2, null for QoS 0
	 */
	public MqttPacket publish(ClientSession from, PublishPacket p) throws IOException {
		MqttProperties props = forwarded(p.getProperties());
		switch (p.getQos()) {
		case 0:
			publishInternal(p.getTopicName(), 0, p.isRetain(), p.getPayloadBytes(), null, props, from);
			return null;
		case 1: {
			int matched = publishInternal(p.getTopicName(), 1, p.isRetain(), p.getPayloadBytes(), null, props, from);
			if (matched == 0 && from.getProtocolVersion() >= 5) {
				return new PubAckPacket(p.getPacketId(), ReasonCode.NO_MATCHING_SUBSCRIBERS.getCode(), MqttProperties.EMPTY);
			}
			return new PubAckPacket(p.getPacketId());
		}
		default:
			// kept until PUBREL; a repeat of the PUBLISH is not stored again
			if (!from.getInbound().containsKey(p.getPacketId())) {
				StoredMessage m = store.putMessage(p.getTopicName(), 2, p.isRetain(), p.getPayloadBytes(),
						PropertyBytes.toBytes(props, PropertyScope.PUBLISH));
				try {
					store.holdInbound(from.getClientId(), p.getPacketId(), m.getId());
				} finally {
					store.endPublish(m.getId());
				}
				from.getInbound().put(p.getPacketId(), m.getId());
			}
			return new PubRecPacket(p.getPacketId());
		}
	}

	/**
	 * A client sent PUBREL: delivers the message it held under the packet identifier, once
	 *
	 * @return PUBCOMP, which is sent whether or not a message was held (a repeated PUBREL)
	 */
	public MqttPacket release(ClientSession from, int packetId) throws IOException {
		Long id = from.getInbound().remove(packetId);
		if (id != null) {
			StoredMessage m = store.readMessage(id);
			try {
				if (m != null) {
					publishInternal(m.getTopicName(), m.getQos(), m.isRetain(), m.getPayload(), m, MqttProperties.EMPTY, from);
				}
			} finally {
				store.releaseInbound(from.getClientId(), packetId);
			}
		}
		return new PubCompPacket(packetId);
	}

	/**
	 * Keeps or removes the retained message, and delivers the message to every subscriber: at once at QoS 0 to a client that is
	 * connected and can take it, and through the client's queue at QoS 1 and 2.
	 *
	 * @param stored the message if it is already in the store (the caller then keeps it alive), else null
	 */
	private int publishInternal(String topicName, int qos, boolean retain, byte[] payload, StoredMessage stored, MqttProperties props,
			ClientSession publisher) throws IOException {
		StoredMessage m = stored;
		boolean mine = false;
		int matched = 0;
		if (stored != null && isExpired(stored)) {
			// it waited for its PUBREL longer than its Message Expiry Interval
			return 0;
		}
		byte[] propBytes = PropertyBytes.toBytes(props, PropertyScope.PUBLISH);
		MqttProperties sendProps = props;
		if (stored != null && stored.getProperties().length > 0) {
			try {
				sendProps = PropertyBytes.fromBytes(stored.getProperties(), PropertyScope.PUBLISH);
			} catch (MqttProtocolException e) {
				sendProps = MqttProperties.EMPTY;
			}
		}
		try {
			if (retain) {
				if (payload.length == 0) {
					store.clearRetained(topicName);
					retained.clear(topicName);
				} else {
					if (m == null) {
						m = store.putMessage(topicName, qos, true, payload, propBytes);
						mine = true;
					}
					store.setRetained(topicName, m.getId());
					retained.set(topicName, m.getId());
				}
			}
			byte[][] qos0 = new byte[6][];
			String from = publisher == null ? null : publisher.getClientId();
			for (Map.Entry<String, TopicTree.Matched> e : tree.matchFor(topicName, from, this::pickMember).entrySet()) {
				int effective = Math.min(e.getValue().getQos(), qos);
				String id = e.getKey();
				// the retain flag of the published message is kept only for a subscription that asked for it
				boolean keepRetain = retain && e.getValue().isRetainAsPublished();
				matched++;
				try {
					if (effective == 0) {
						ClientSession s = online.get(id);
						if (s != null && s.isReady()) {
							int v = s.getProtocolVersion();
							byte[] data;
							if (v >= 5 && (keepRetain || !e.getValue().getIdentifiers().isEmpty())) {
								MqttProperties.Builder pb = sendProps.toBuilder();
								for (int sid : e.getValue().getIdentifiers()) {
									pb.subscriptionIdentifier(sid);
								}
								data = bytes(new PublishPacket(false, 0, keepRetain, topicName, 0, payload, pb.build()), v);
							} else if (keepRetain) {
								data = bytes(new PublishPacket(false, 0, true, topicName, 0, payload, MqttProperties.EMPTY), v);
							} else {
								if (qos0[v] == null) {
									qos0[v] = bytes(new PublishPacket(false, 0, false, topicName, 0, payload, v >= 5 ? sendProps : MqttProperties.EMPTY), v);
								}
								data = qos0[v];
							}
							if (!fits(s, data)) {
								logDebug(() -> "A message on " + topicName + " is larger than " + id + " accepts: left out");
							} else if (!s.sendOptional(data)) {
								logDebug(() -> "Left a message on " + topicName + " out for " + id + ", which is slow to read");
							}
						}
					} else {
						if (m == null) {
							m = store.putMessage(topicName, qos, false, payload, propBytes);
							mine = true;
						}
						enqueue(id, m, effective, keepRetain);
					}
				} catch (IOException ex) {
					logWarn("Could not deliver a message on " + topicName + " to " + id + ": " + ex.getMessage());
				}
			}
		} finally {
			if (mine) {
				store.endPublish(m.getId());
			}
		}
		return matched;
	}

	/**
	 * Chooses the member of a shared subscription that gets a message: one that is connected and has room in its queue, taking turns;
	 * if no member is, one that has a session to queue it in.
	 */
	private String pickMember(List<String> members, int turn) {
		List<String> ready = new ArrayList<>();
		List<String> keeping = new ArrayList<>();
		// no lock of the broker is taken here: the topic tree calls this while it holds its own lock
		for (String id : members) {
			ClientSession cs = online.get(id);
			if (cs != null) {
				keeping.add(id);
				if (cs.isReady() && cs.getState().size() < options.getMaxQueuedMessages()) {
					ready.add(id);
				}
			} else if (store.hasSession(id)) {
				keeping.add(id);
			}
		}
		List<String> from = ready.isEmpty() ? keeping : ready;
		return from.isEmpty() ? null : from.get(turn % from.size());
	}

	/** Queues a message for a client, connected or not, and sends it if the client is connected and has room */
	private void enqueue(String clientId, StoredMessage m, int qos, boolean retain) throws IOException {
		SessionState st;
		ClientSession cs;
		synchronized (connectLock) {
			st = stateOf(clientId);
			cs = online.get(clientId);
		}
		if (st == null) {
			return;
		}
		synchronized (st) {
			if (st.isDeleted()) {
				return;
			}
			if (st.size() >= options.getMaxQueuedMessages() && !makeRoom(clientId, st)) {
				st.countDropped();
				logWarn("The queue of " + clientId + " is full (" + st.size() + " messages): the new message on " + m.getTopicName()
						+ " is not queued; " + st.getDropped() + " dropped so far");
				return;
			}
			store.queue(clientId, m.getId(), qos, retain);
			st.add(m.getId(), qos, retain);
		}
		if (cs != null) {
			pump(cs);
		}
	}

	/** @return true if the queue is full and the policy dropped the oldest message that was not sent, so a new one fits */
	private boolean makeRoom(String clientId, SessionState st) throws IOException {
		if (options.getQueueFullPolicy() != MqttBrokerOptions.QueueFullPolicy.DROP_OLDEST) {
			return false;
		}
		for (SessionState.Ref r : st.refs()) {
			if (r.getState() == ReferenceState.QUEUED) {
				store.release(clientId, r.getMessageId());
				st.remove(r);
				st.countDropped();
				logWarn("The queue of " + clientId + " is full: the oldest queued message was dropped; " + st.getDropped() + " dropped so far");
				return true;
			}
		}
		return false;
	}
}
