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

import us.bringardner.parley.core.BaseObject;
import us.bringardner.parley.core.cache.ExpiringCache;
import us.bringardner.parley.core.cache.ExpiringCacheAdapter;
import us.bringardner.parley.files.FileSource;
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

	/** The PUBLISH to send to a client of the version for a stored message; a 3.1.1 client gets no properties */
	private PublishPacket publishPacket(int version, StoredMessage m, boolean dup, int qos, boolean retain, int packetId) {
		MqttProperties props = MqttProperties.EMPTY;
		if (version >= 5 && m.getProperties().length > 0) {
			try {
				props = PropertyBytes.fromBytes(m.getProperties(), PropertyScope.PUBLISH);
			} catch (MqttProtocolException e) {
				logWarn("The properties of message " + m.getId() + " can't be read, so they are not sent: " + e.getMessage());
			}
		}
		return new PublishPacket(dup, qos, retain, m.getTopicName(), packetId, m.getPayload(), props);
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
			for (Map.Entry<String, Map<String, Integer>> e : r.subscriptions.entrySet()) {
				if (!r.cleanSessions.contains(e.getKey())) {
					for (Map.Entry<String, Integer> s : e.getValue().entrySet()) {
						tree.subscribe(e.getKey(), s.getKey(), s.getValue());
					}
				}
			}
			retained.load(store.getRetained());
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
			session.setState(state);
			online.put(id, session);
			if (old != null) {
				old.takeOver();
			}
		}
		if (old != null) {
			logInfo("The client " + id + " connected again, so its earlier connection is closed");
			disconnect(old, ReasonCode.SESSION_TAKEN_OVER.getCode());
			publishWill(old);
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
		publishWill(session);
	}

	private void publishWill(ClientSession session) {
		ClientSession.Will w = session.takeWill();
		if (w == null || stopping) {
			return;
		}
		try {
			publishInternal(w.getTopicName(), w.getQos(), w.isRetain(), w.getPayload(), null, forwarded(w.getProperties()), null);
		} catch (IOException e) {
			logWarn("Could not publish the will of " + session.getClientId(), e);
		}
	}

	/** Puts an offline session's state in the cache for what is left of its time */
	private void keep(String id, SessionState state, long disconnectedAtMillis) {
		long left = disconnectedAtMillis + options.getSessionExpiry() - now();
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
		if (t != null && now() - t >= options.getSessionExpiry()) {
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
			if (t == null || now() - t < options.getSessionExpiry()) {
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
			if (now - e.getValue() >= options.getSessionExpiry()) {
				expireSession(e.getKey());
			}
		}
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
					cs.send(bytes(publishPacket(cs.getProtocolVersion(), m, true, r.getQos(), r.isRetain(), r.getPacketId()), cs.getProtocolVersion()));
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
				if (st.inflight() >= options.getMaxInflight()) {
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
				store.updateReference(id, r.getMessageId(), ReferenceState.SENT, packetId);
				st.sent(r, packetId);
				cs.send(bytes(publishPacket(cs.getProtocolVersion(), m, false, r.getQos(), r.isRetain(), packetId), cs.getProtocolVersion()));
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
		List<Integer> codes = new ArrayList<>();
		for (Subscription s : subscriptions) {
			if (session.getProtocolVersion() >= 5 && s.getTopicFilter().startsWith("$share/")) {
				// shared subscriptions are not supported yet
				codes.add(ReasonCode.SHARED_SUBSCRIPTIONS_NOT_SUPPORTED.getCode());
				continue;
			}
			int granted = Math.min(s.getQos(), MAX_GRANTED_QOS);
			store.addSubscription(session.getClientId(), s.getTopicFilter(), granted);
			tree.subscribe(session.getClientId(), s.getTopicFilter(), granted);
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
		for (int i = 0; i < subscriptions.size(); i++) {
			if (granted.get(i) >= 0x80) {
				continue;
			}
			for (Map.Entry<String, Long> e : retained.match(subscriptions.get(i).getTopicFilter()).entrySet()) {
				StoredMessage m = store.readMessage(e.getValue());
				if (m == null) {
					continue;
				}
				int qos = Math.min(granted.get(i), m.getQos());
				if (qos == 0) {
					session.sendOptional(bytes(publishPacket(session.getProtocolVersion(), m, false, 0, true, 0), session.getProtocolVersion()));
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
			for (Map.Entry<String, Integer> e : tree.match(topicName).entrySet()) {
				int effective = Math.min(e.getValue(), qos);
				String id = e.getKey();
				matched++;
				try {
					if (effective == 0) {
						ClientSession s = online.get(id);
						if (s != null && s.isReady()) {
							int v = s.getProtocolVersion();
							if (qos0[v] == null) {
								qos0[v] = bytes(new PublishPacket(false, 0, false, topicName, 0, payload, v >= 5 ? sendProps : MqttProperties.EMPTY), v);
							}
							if (!s.sendOptional(qos0[v])) {
								logDebug(() -> "Left a message on " + topicName + " out for " + id + ", which is slow to read");
							}
						}
					} else {
						if (m == null) {
							m = store.putMessage(topicName, qos, false, payload, propBytes);
							mine = true;
						}
						enqueue(id, m, effective, false);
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
