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
package us.bringardner.parley.mqtt.session;

import java.util.Collection;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

import us.bringardner.parley.mqtt.store.QueuedReference;
import us.bringardner.parley.mqtt.store.ReferenceState;
import us.bringardner.parley.mqtt.store.StoredSession;

/**
 * What the broker keeps in memory for a session, online or not: the messages queued for the client and how far each has got, and
 * the QoS 2 messages the client published that wait for PUBREL. It is the store's record of the session, read once and kept in
 * step with it (the broker writes to the store first).
 * <p>
 * The queue is changed under the lock of this object: callers use {@code synchronized (state)} around a change and whatever
 * the store writes with it. The inbound map is safe for any thread.
 *
 * @author Tony Bringardner
 */
public class SessionState {

	/** One message in the queue; change it only under the lock of its state */
	public static class Ref {
		private final long messageId;
		private final int qos;
		private final boolean retain;
		private ReferenceState state;
		private int packetId;

		private Ref(long messageId, int qos, boolean retain, ReferenceState state, int packetId) {
			this.messageId = messageId;
			this.qos = qos;
			this.retain = retain;
			this.state = state;
			this.packetId = packetId;
		}

		public long getMessageId() {
			return messageId;
		}

		public int getQos() {
			return qos;
		}

		public boolean isRetain() {
			return retain;
		}

		public ReferenceState getState() {
			return state;
		}

		/** @return the packet identifier, 0 while the message is queued and not sent */
		public int getPacketId() {
			return packetId;
		}

		@Override
		public String toString() {
			return "message " + messageId + " QoS " + qos + " " + state + (packetId > 0 ? " id=" + packetId : "");
		}
	}

	private final String clientId;
	// in the order queued
	private final Map<Long, Ref> refs = new LinkedHashMap<>();
	private final Map<Integer, Ref> byPacketId = new HashMap<>();
	private final Map<Integer, Long> inbound = new ConcurrentHashMap<>();
	private int nextPacketId = 1;
	private int inflight;
	private long dropped;
	private boolean deleted;

	public SessionState(String clientId) {
		this.clientId = clientId;
	}

	/** @return the state of a session read from the store */
	public static SessionState from(StoredSession stored) {
		SessionState s = new SessionState(stored.getClientId());
		for (QueuedReference q : stored.getQueue().values()) {
			Ref r = new Ref(q.getMessageId(), q.getQos(), q.isRetain(), q.getState(), q.getPacketId());
			s.refs.put(r.messageId, r);
			if (r.state != ReferenceState.QUEUED) {
				s.byPacketId.put(r.packetId, r);
				s.inflight++;
			}
		}
		s.inbound.putAll(stored.getInbound());
		return s;
	}

	public String getClientId() {
		return clientId;
	}

	/** @return packet identifier to message ID for QoS 2 messages the client published and the broker has answered with PUBREC */
	public Map<Integer, Long> getInbound() {
		return inbound;
	}

	/** Adds a message at the end of the queue */
	public Ref add(long messageId, int qos, boolean retain) {
		Ref r = new Ref(messageId, qos, retain, ReferenceState.QUEUED, 0);
		refs.put(messageId, r);
		return r;
	}

	/** Takes a message out of the queue, wherever it had got */
	public void remove(Ref r) {
		if (refs.remove(r.messageId) != null && r.state != ReferenceState.QUEUED) {
			byPacketId.remove(r.packetId);
			inflight--;
		}
	}

	/** @return the queue in the order queued; do not change it except through this class */
	public Collection<Ref> refs() {
		return refs.values();
	}

	public int size() {
		return refs.size();
	}

	/** @return how many messages were sent and are not yet acknowledged */
	public int inflight() {
		return inflight;
	}

	/** @return the sent message that has this packet identifier, or null */
	public Ref byPacketId(int packetId) {
		return byPacketId.get(packetId);
	}

	/** @return a packet identifier, 1 to 65535, that no sent message uses; the next after the last one given */
	public int allocatePacketId() {
		for (int i = 0; i < 65535; i++) {
			int id = nextPacketId;
			nextPacketId = nextPacketId == 65535 ? 1 : nextPacketId + 1;
			if (!byPacketId.containsKey(id)) {
				return id;
			}
		}
		throw new IllegalStateException("All 65535 packet identifiers of " + clientId + " are in use");
	}

	/** Notes that a queued message was sent under a packet identifier */
	public void sent(Ref r, int packetId) {
		r.state = ReferenceState.SENT;
		r.packetId = packetId;
		byPacketId.put(packetId, r);
		inflight++;
	}

	/** Notes that PUBREL was sent for a QoS 2 message */
	public void pubrelSent(Ref r) {
		r.state = ReferenceState.PUBREL_SENT;
	}

	/** @return how many messages were not queued because the queue was full, or were dropped from it */
	public long getDropped() {
		return dropped;
	}

	public void countDropped() {
		dropped++;
	}

	/** @return true once the session was deleted from the store; nothing more is queued for it */
	public boolean isDeleted() {
		return deleted;
	}

	public void markDeleted() {
		deleted = true;
	}

	@Override
	public String toString() {
		return "session " + clientId + " " + refs.size() + " queued, " + inflight + " in flight";
	}
}
