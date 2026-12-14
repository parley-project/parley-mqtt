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
import us.bringardner.parley.files.FileSource;
import us.bringardner.parley.mqtt.codec.MqttEncoder;
import us.bringardner.parley.mqtt.packet.MqttPacket;
import us.bringardner.parley.mqtt.packet.PubCompPacket;
import us.bringardner.parley.mqtt.packet.PubRecPacket;
import us.bringardner.parley.mqtt.packet.PublishPacket;
import us.bringardner.parley.mqtt.packet.Subscription;
import us.bringardner.parley.mqtt.session.ClientSession;
import us.bringardner.parley.mqtt.session.TopicTree;
import us.bringardner.parley.mqtt.store.MqttStore;
import us.bringardner.parley.mqtt.store.StoredMessage;
import us.bringardner.parley.mqtt.store.StoredSession;

/**
 * What every port of a broker shares: the store, the topic tree and the connected clients. It does
 * not know about sockets, so it can be tested without them; {@link MqttServer} gives it the
 * connections.
 * <p>
 * This step takes PUBLISH at QoS 0, 1 and 2 and delivers at QoS 0; subscriptions are granted at
 * QoS 0 only. Every change to a session is written to the store before the call that makes it
 * returns, so before the client is answered.
 *
 * @author Tony Bringardner
 */
public class MqttBroker extends BaseObject implements AutoCloseable {

	/** The QoS granted to every subscription in this step */
	public static final int GRANTED_QOS = 0;

	private static final MqttEncoder ENCODER = new MqttEncoder();

	private final MqttStore store;
	private final TopicTree tree = new TopicTree();
	private final Map<String, ClientSession> online = new ConcurrentHashMap<>();
	// connect and disconnect take it, so a client ID that connects twice is dealt with in order
	private final Object connectLock = new Object();
	private boolean opened;

	/**
	 * @param root the directory of the store
	 * @param sync true to make each write durable before it is answered (the right choice for a broker)
	 */
	public MqttBroker(FileSource root, boolean sync) {
		this.store = new MqttStore(root, sync);
	}

	/** @return the bytes of a packet, ready to write */
	public static byte[] bytes(MqttPacket packet) {
		ByteBuffer b = ENCODER.encode(packet);
		byte[] ret = new byte[b.remaining()];
		b.get(ret);
		return ret;
	}

	/**
	 * Opens the store, ends the sessions that a crash left from clients that asked for clean
	 * sessions, and builds the topic tree from the sessions that are kept.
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
		} catch (IOException | RuntimeException e) {
			store.close();
			throw e;
		}
		opened = true;
		logInfo("The MQTT broker is open: " + r + ", " + tree.size() + " subscriptions");
	}

	/** Closes every connection and the store, so another broker can open it */
	@Override
	public synchronized void close() {
		for (ClientSession s : new ArrayList<>(online.values())) {
			s.close();
		}
		online.clear();
		store.close();
		opened = false;
	}

	public MqttStore getStore() {
		return store;
	}

	public TopicTree getTopicTree() {
		return tree;
	}

	/** @return the connected client with this ID, or null */
	public ClientSession getClient(String clientId) {
		return online.get(clientId);
	}

	/** @return how many clients are connected */
	public int getClientCount() {
		return online.size();
	}

	// ------------------------------------------------------------------ connect and disconnect

	/**
	 * Makes the session of a client that has connected. A client already connected with the same ID
	 * is disconnected first. With clean session the client's old session is discarded and a new one
	 * made; otherwise the old one is used if there is one.
	 *
	 * @return true if the client's session from an earlier connection is being used (CONNACK's session present flag)
	 * @throws IOException if the store fails; the client is not connected
	 */
	public boolean connect(ClientSession session) throws IOException {
		String id = session.getClientId();
		synchronized (connectLock) {
			ClientSession old = online.get(id);
			boolean present = false;
			if (session.isCleanSession()) {
				if (store.hasSession(id)) {
					store.deleteSession(id);
				}
				tree.removeClient(id);
				store.createSession(id, true);
			} else {
				StoredSession stored = store.hasSession(id) ? store.loadSession(id) : null;
				if (stored != null && stored.isCleanSession()) {
					// the client that made it had asked for a clean session; it ends with that connection
					store.deleteSession(id);
					tree.removeClient(id);
					stored = null;
				}
				if (stored != null) {
					present = true;
					session.getInbound().putAll(stored.getInbound());
					store.markConnected(id);
				} else {
					store.createSession(id, false);
				}
			}
			online.put(id, session);
			if (old != null) {
				old.takeOver();
				logInfo("The client " + id + " connected again, so its earlier connection is closed");
				old.close();
			}
			return present;
		}
	}

	/**
	 * The connection of a session has closed. A clean session ends; another keeps its state. Nothing
	 * happens for a session that another connection has taken over.
	 */
	public void disconnected(ClientSession session) {
		String id = session.getClientId();
		synchronized (connectLock) {
			if (!online.remove(id, session)) {
				return;
			}
			try {
				if (session.isCleanSession()) {
					store.deleteSession(id);
					tree.removeClient(id);
				} else {
					store.markDisconnected(id, System.currentTimeMillis());
				}
			} catch (IOException e) {
				logWarn("Could not record that " + id + " disconnected", e);
			}
		}
	}

	// ------------------------------------------------------------------ subscriptions

	/**
	 * Adds subscriptions, granting each at QoS 0
	 *
	 * @return the return codes for SUBACK, one per subscription
	 */
	public List<Integer> subscribe(ClientSession session, List<Subscription> subscriptions) throws IOException {
		List<Integer> codes = new ArrayList<>();
		for (Subscription s : subscriptions) {
			store.addSubscription(session.getClientId(), s.getTopicFilter(), GRANTED_QOS);
			tree.subscribe(session.getClientId(), s.getTopicFilter(), GRANTED_QOS);
			codes.add(GRANTED_QOS);
		}
		return codes;
	}

	public void unsubscribe(ClientSession session, List<String> topicFilters) throws IOException {
		for (String f : topicFilters) {
			store.removeSubscription(session.getClientId(), f);
			tree.unsubscribe(session.getClientId(), f);
		}
	}

	// ------------------------------------------------------------------ publishing

	/**
	 * A client published a message
	 *
	 * @return the packet to answer with: PUBACK for QoS 1, PUBREC for QoS 2, null for QoS 0
	 */
	public MqttPacket publish(ClientSession from, PublishPacket p) throws IOException {
		switch (p.getQos()) {
		case 0:
			route(p.getTopicName(), p.getPayloadBytes());
			return null;
		case 1:
			route(p.getTopicName(), p.getPayloadBytes());
			return new us.bringardner.parley.mqtt.packet.PubAckPacket(p.getPacketId());
		default:
			// kept until PUBREL; a repeat of the PUBLISH is not stored again
			if (!from.getInbound().containsKey(p.getPacketId())) {
				StoredMessage m = store.putMessage(p.getTopicName(), 2, p.isRetain(), p.getPayloadBytes());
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
			if (m != null) {
				route(m.getTopicName(), m.getPayload());
			}
			store.releaseInbound(from.getClientId(), packetId);
		}
		return new PubCompPacket(packetId);
	}

	/**
	 * Sends a message at QoS 0 to every connected client with a matching subscription. A client that
	 * is not connected gets nothing, and neither does one too slow to read.
	 */
	void route(String topicName, byte[] payload) {
		Map<String, Integer> subscribers = tree.match(topicName);
		if (subscribers.isEmpty()) {
			return;
		}
		byte[] data = bytes(new PublishPacket(false, 0, false, topicName, 0, payload));
		for (String id : subscribers.keySet()) {
			ClientSession s = online.get(id);
			if (s != null) {
				try {
					if (!s.sendOptional(data)) {
						logDebug(() -> "Left a message on " + topicName + " out for " + id + ", which is slow to read");
					}
				} catch (IOException e) {
					logDebug("Could not send to " + id + ": " + e.getMessage());
				}
			}
		}
	}
}
