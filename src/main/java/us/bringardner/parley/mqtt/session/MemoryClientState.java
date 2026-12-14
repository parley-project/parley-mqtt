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

import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * A {@link ClientState} kept in memory: it survives a reconnect inside one process, not a restart.
 *
 * @author Tony Bringardner
 */
public class MemoryClientState implements ClientState {

	private final Set<Integer> used = new HashSet<>();
	private final Map<Integer, OutboundMessage> outbound = new LinkedHashMap<>();
	private final Set<Integer> received = new HashSet<>();
	private int next = 1;

	@Override
	public synchronized int reserveId() {
		for (int i = 0; i < 65535; i++) {
			int id = next;
			next = next == 65535 ? 1 : next + 1;
			if (used.add(id)) {
				return id;
			}
		}
		throw new IllegalStateException("All 65535 packet identifiers are in use");
	}

	@Override
	public synchronized void releaseId(int packetId) {
		if (!outbound.containsKey(packetId)) {
			used.remove(packetId);
		}
	}

	@Override
	public synchronized OutboundMessage begin(String topicName, byte[] payload, int qos, boolean retain) {
		int id = reserveId();
		OutboundMessage m = new OutboundMessage(id, topicName, payload, qos, retain);
		outbound.put(id, m);
		return m;
	}

	@Override
	public synchronized OutboundMessage get(int packetId) {
		return outbound.get(packetId);
	}

	@Override
	public synchronized OutboundMessage complete(int packetId) {
		OutboundMessage m = outbound.remove(packetId);
		if (m != null) {
			used.remove(packetId);
		}
		return m;
	}

	@Override
	public synchronized List<OutboundMessage> unacknowledged() {
		return new ArrayList<>(outbound.values());
	}

	@Override
	public synchronized boolean markReceived(int packetId) {
		return received.add(packetId);
	}

	@Override
	public synchronized void release(int packetId) {
		received.remove(packetId);
	}

	@Override
	public synchronized List<OutboundMessage> clear() {
		List<OutboundMessage> ret = new ArrayList<>(outbound.values());
		outbound.clear();
		used.clear();
		received.clear();
		return ret;
	}
}
