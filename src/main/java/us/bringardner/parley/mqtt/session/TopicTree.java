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

import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.locks.ReadWriteLock;
import java.util.concurrent.locks.ReentrantReadWriteLock;

/**
 * Finds the subscribers of a topic name. It holds a node per topic level; a subscription sits on
 * the node its filter ends at. It holds the subscriptions of every session, including those of
 * clients that are not connected.
 * <p>
 * Matching follows MQTT 3.1.1 section 4.7: + matches one level, # matches the parent level and
 * everything below it, and a topic name that starts with $ is not matched by a filter whose first
 * level is + or #.
 * <p>
 * All methods are safe to call from any thread.
 *
 * @author Tony Bringardner
 */
public class TopicTree {

	private static class Node {
		final Map<String, Node> children = new HashMap<>();
		// client ID to the QoS granted
		final Map<String, Integer> subscribers = new HashMap<>();

		boolean isEmpty() {
			return children.isEmpty() && subscribers.isEmpty();
		}
	}

	private final Node root = new Node();
	private final Map<String, Set<String>> filtersByClient = new HashMap<>();
	private final ReadWriteLock lock = new ReentrantReadWriteLock();

	private static String[] levels(String s) {
		return s.split("/", -1);
	}

	/**
	 * Adds a subscription. A client that subscribes again to the same filter has its QoS replaced.
	 *
	 * @param topicFilter a valid topic filter
	 */
	public void subscribe(String clientId, String topicFilter, int qos) {
		lock.writeLock().lock();
		try {
			Node n = root;
			for (String level : levels(topicFilter)) {
				n = n.children.computeIfAbsent(level, k -> new Node());
			}
			n.subscribers.put(clientId, qos);
			filtersByClient.computeIfAbsent(clientId, k -> new HashSet<>()).add(topicFilter);
		} finally {
			lock.writeLock().unlock();
		}
	}

	/**
	 * Removes one subscription; nothing happens if the client has none for the filter
	 *
	 * @return true if the client had a subscription for the filter
	 */
	public boolean unsubscribe(String clientId, String topicFilter) {
		lock.writeLock().lock();
		try {
			remove(root, levels(topicFilter), 0, clientId);
			Set<String> filters = filtersByClient.get(clientId);
			boolean had = false;
			if (filters != null) {
				had = filters.remove(topicFilter);
				if (filters.isEmpty()) {
					filtersByClient.remove(clientId);
				}
			}
			return had;
		} finally {
			lock.writeLock().unlock();
		}
	}

	/** Removes every subscription of a client */
	public void removeClient(String clientId) {
		lock.writeLock().lock();
		try {
			Set<String> filters = filtersByClient.remove(clientId);
			if (filters != null) {
				for (String f : filters) {
					remove(root, levels(f), 0, clientId);
				}
			}
		} finally {
			lock.writeLock().unlock();
		}
	}

	// returns true if the node is now empty and its parent can drop it
	private boolean remove(Node n, String[] levels, int i, String clientId) {
		if (i == levels.length) {
			n.subscribers.remove(clientId);
		} else {
			Node child = n.children.get(levels[i]);
			if (child != null && remove(child, levels, i + 1, clientId)) {
				n.children.remove(levels[i]);
			}
		}
		return n.isEmpty();
	}

	/**
	 * @param topicName the name of a published message
	 * @return client ID to the highest QoS of its matching subscriptions (a client with several
	 * matching filters is listed once, as 3.3.5 allows); a new map the caller may change
	 */
	public Map<String, Integer> match(String topicName) {
		Map<String, Integer> found = new HashMap<>();
		String[] levels = levels(topicName);
		lock.readLock().lock();
		try {
			collect(root, levels, 0, topicName.startsWith("$"), found);
		} finally {
			lock.readLock().unlock();
		}
		return found;
	}

	private void collect(Node n, String[] levels, int i, boolean system, Map<String, Integer> found) {
		boolean wildcardAllowed = !(system && i == 0);
		if (wildcardAllowed) {
			// a/# also matches a, because # matches the parent level
			Node hash = n.children.get("#");
			if (hash != null) {
				add(hash, found);
			}
		}
		if (i == levels.length) {
			add(n, found);
			return;
		}
		Node exact = n.children.get(levels[i]);
		if (exact != null) {
			collect(exact, levels, i + 1, system, found);
		}
		if (wildcardAllowed) {
			Node plus = n.children.get("+");
			if (plus != null) {
				collect(plus, levels, i + 1, system, found);
			}
		}
	}

	private void add(Node n, Map<String, Integer> found) {
		for (Map.Entry<String, Integer> e : n.subscribers.entrySet()) {
			found.merge(e.getKey(), e.getValue(), Math::max);
		}
	}

	/** @return the number of subscriptions held */
	public int size() {
		lock.readLock().lock();
		try {
			int c = 0;
			for (Set<String> s : filtersByClient.values()) {
				c += s.size();
			}
			return c;
		} finally {
			lock.readLock().unlock();
		}
	}

	/** @return true if nothing is held, including no empty nodes left behind by unsubscribes */
	public boolean isEmpty() {
		lock.readLock().lock();
		try {
			return root.isEmpty() && filtersByClient.isEmpty();
		} finally {
			lock.readLock().unlock();
		}
	}
}
