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
package us.bringardner.parley.mqtt.store;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;

/**
 * What the store holds for one client ID: the state a session needs when the client connects
 * again. It is a snapshot read from the store; changes are made through MqttStore.
 *
 * @author Tony Bringardner
 */
public class StoredSession {

	private final String clientId;
	private boolean cleanSession;
	private long disconnectedAt;
	private long sessionExpiry = -1;
	private long willMessageId;
	private long willFireAt;
	private final Map<String, StoredSubscription> subscriptions = new LinkedHashMap<>();
	private final Map<Long, QueuedReference> queue = new LinkedHashMap<>();
	private final Map<Integer, Long> inbound = new LinkedHashMap<>();

	StoredSession(String clientId, boolean cleanSession) {
		this.clientId = clientId;
		this.cleanSession = cleanSession;
	}

	public String getClientId() {
		return clientId;
	}

	public boolean isCleanSession() {
		return cleanSession;
	}

	/** @return wall-clock milliseconds when the client last disconnected, 0 while it is connected or has not yet */
	public long getDisconnectedAt() {
		return disconnectedAt;
	}

	/** @return this session's own lifetime offline in milliseconds, or -1 if it has none and the broker's setting applies */
	public long getSessionExpiry() {
		return sessionExpiry;
	}

	/** @return the ID of the message of a will waiting for its delay, or 0 if there is none */
	public long getWillMessageId() {
		return willMessageId;
	}

	/** @return wall-clock milliseconds when the waiting will is to be published */
	public long getWillFireAt() {
		return willFireAt;
	}

	void setSessionExpiry(long v) {
		sessionExpiry = v;
	}

	void setWill(long messageId, long fireAt) {
		willMessageId = messageId;
		willFireAt = fireAt;
	}

	/** @return topic filter to the QoS granted, in the order added; not modifiable */
	public Map<String, Integer> getSubscriptions() {
		Map<String, Integer> ret = new LinkedHashMap<>();
		for (Map.Entry<String, StoredSubscription> e : subscriptions.entrySet()) {
			ret.put(e.getKey(), e.getValue().getQos());
		}
		return Collections.unmodifiableMap(ret);
	}

	/** @return topic filter to the subscription with its options, in the order added; not modifiable */
	public Map<String, StoredSubscription> getSubscriptionDetails() {
		return Collections.unmodifiableMap(subscriptions);
	}

	/** @return message ID to its reference, in the order queued; not modifiable */
	public Map<Long, QueuedReference> getQueue() {
		return Collections.unmodifiableMap(queue);
	}

	/**
	 * @return packet identifier to message ID for QoS 2 messages the client published and the
	 * server has acknowledged with PUBREC but not yet received PUBREL for; not modifiable
	 */
	public Map<Integer, Long> getInbound() {
		return Collections.unmodifiableMap(inbound);
	}

	void setCleanSession(boolean v) {
		cleanSession = v;
	}

	void setDisconnectedAt(long v) {
		disconnectedAt = v;
	}

	Map<String, StoredSubscription> subs() {
		return subscriptions;
	}

	Map<Long, QueuedReference> refs() {
		return queue;
	}

	Map<Integer, Long> held() {
		return inbound;
	}

	/** @return how many entries a rewritten log would hold */
	int liveEntries() {
		return 2 + subscriptions.size() + queue.size() + inbound.size() + (willMessageId != 0 ? 1 : 0);
	}

	@Override
	public String toString() {
		return "session " + clientId + " " + subscriptions.size() + " subscriptions, " + queue.size() + " queued";
	}
}
