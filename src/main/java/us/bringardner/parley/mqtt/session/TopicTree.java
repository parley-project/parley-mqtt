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
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.List;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.locks.ReadWriteLock;
import java.util.concurrent.locks.ReentrantReadWriteLock;

import us.bringardner.parley.mqtt.store.StoredSubscription;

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

	/** What a client gets for one message: the highest QoS of its matching subscriptions, and the options that decide how it is sent */
	public static final class Matched {
		private int qos;
		private boolean retainAsPublished;
		private final TreeSet<Integer> identifiers = new TreeSet<>();

		private void merge(StoredSubscription s) {
			qos = Math.max(qos, s.getQos());
			retainAsPublished |= s.isRetainAsPublished();
			if (s.getIdentifier() != 0) {
				identifiers.add(s.getIdentifier());
			}
		}

		public int getQos() {
			return qos;
		}

		/** @return true if a matching subscription asked for the retain flag of the published message to be kept */
		public boolean isRetainAsPublished() {
			return retainAsPublished;
		}

		/** @return the Subscription Identifiers of the matching subscriptions, ascending; empty if none has one */
		public List<Integer> getIdentifiers() {
			return new ArrayList<>(identifiers);
		}
	}

	/** Chooses the member of a shared subscription that gets a message */
	public interface SharedPicker {
		/**
		 * @param members the client IDs in the group, in the order they joined
		 * @param turn a number that goes up by one with every message of the group, for taking turns
		 * @return one of the members, or null if none can have the message
		 */
		String pick(List<String> members, int turn);
	}

	private static class Node {
		final Map<String, Node> children = new HashMap<>();
		// client ID to its subscription
		final Map<String, StoredSubscription> subscribers = new HashMap<>();
		// share name to the members of the group; a LinkedHashMap keeps the order they joined
		final Map<String, Map<String, StoredSubscription>> shared = new HashMap<>();
		// changed while only the read lock is held, so it must be safe for threads
		final Map<String, java.util.concurrent.atomic.AtomicInteger> turns = new java.util.concurrent.ConcurrentHashMap<>();

		boolean isEmpty() {
			return children.isEmpty() && subscribers.isEmpty() && shared.isEmpty();
		}
	}

	/** @return the share name of a $share/name/filter, or null for a filter that is not shared */
	public static String shareName(String topicFilter) {
		if (!topicFilter.startsWith("$share/")) {
			return null;
		}
		int slash = topicFilter.indexOf('/', 7);
		return slash < 0 ? null : topicFilter.substring(7, slash);
	}

	/** @return the topic filter without the $share/name/ part, if it has one */
	public static String plainFilter(String topicFilter) {
		String g = shareName(topicFilter);
		return g == null ? topicFilter : topicFilter.substring(8 + g.length());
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
		subscribe(clientId, topicFilter, StoredSubscription.of(qos));
	}

	/**
	 * Adds a subscription with its options. A filter that starts with $share/name/ joins the group of that name.
	 */
	public void subscribe(String clientId, String topicFilter, StoredSubscription sub) {
		lock.writeLock().lock();
		try {
			String group = shareName(topicFilter);
			Node n = root;
			for (String level : levels(plainFilter(topicFilter))) {
				n = n.children.computeIfAbsent(level, k -> new Node());
			}
			if (group == null) {
				n.subscribers.put(clientId, sub);
			} else {
				n.shared.computeIfAbsent(group, k -> new java.util.LinkedHashMap<>()).put(clientId, sub);
			}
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
			remove(root, levels(plainFilter(topicFilter)), 0, shareName(topicFilter), clientId);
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

	/** @return true if the client has a subscription for exactly this filter (a shared one is written $share/name/filter) */
	public boolean hasSubscription(String clientId, String topicFilter) {
		lock.readLock().lock();
		try {
			Set<String> filters = filtersByClient.get(clientId);
			return filters != null && filters.contains(topicFilter);
		} finally {
			lock.readLock().unlock();
		}
	}

	/** Removes every subscription of a client */
	public void removeClient(String clientId) {
		lock.writeLock().lock();
		try {
			Set<String> filters = filtersByClient.remove(clientId);
			if (filters != null) {
				for (String f : filters) {
					remove(root, levels(plainFilter(f)), 0, shareName(f), clientId);
				}
			}
		} finally {
			lock.writeLock().unlock();
		}
	}

	// returns true if the node is now empty and its parent can drop it
	private boolean remove(Node n, String[] levels, int i, String group, String clientId) {
		if (i == levels.length) {
			if (group == null) {
				n.subscribers.remove(clientId);
			} else {
				Map<String, StoredSubscription> members = n.shared.get(group);
				if (members != null) {
					members.remove(clientId);
					if (members.isEmpty()) {
						n.shared.remove(group);
						n.turns.remove(group);
					}
				}
			}
		} else {
			Node child = n.children.get(levels[i]);
			if (child != null && remove(child, levels, i + 1, group, clientId)) {
				n.children.remove(levels[i]);
			}
		}
		return n.isEmpty();
	}

	/**
	 * @param topicName the name of a published message
	 * @return client ID to the highest QoS of its matching subscriptions (a client with several matching filters is listed once, as
	 * 3.3.5 allows); every member of a shared subscription is listed; a new map the caller may change
	 */
	public Map<String, Integer> match(String topicName) {
		Map<String, Integer> ret = new HashMap<>();
		for (Map.Entry<String, Matched> e : matchFor(topicName, null, null, true).entrySet()) {
			ret.put(e.getKey(), e.getValue().getQos());
		}
		return ret;
	}

	/**
	 * Finds who gets a message, with the options that apply.
	 *
	 * @param publisher the client ID of the publisher, or null: a subscription with no-local is left out for that client
	 * @param picker chooses one member of each shared subscription that matches; with null every member is listed
	 * @return client ID to what it gets; a client with several matching subscriptions is listed once; a new map
	 */
	public Map<String, Matched> matchFor(String topicName, String publisher, SharedPicker picker) {
		return matchFor(topicName, publisher, picker, false);
	}

	private Map<String, Matched> matchFor(String topicName, String publisher, SharedPicker picker, boolean everyMember) {
		Map<String, Matched> found = new HashMap<>();
		String[] levels = levels(topicName);
		lock.readLock().lock();
		try {
			collect(root, levels, 0, topicName.startsWith("$"), n -> {
				for (Map.Entry<String, StoredSubscription> e : n.subscribers.entrySet()) {
					if (e.getValue().isNoLocal() && e.getKey().equals(publisher)) {
						continue;
					}
					found.computeIfAbsent(e.getKey(), k -> new Matched()).merge(e.getValue());
				}
				for (Map.Entry<String, Map<String, StoredSubscription>> g : n.shared.entrySet()) {
					if (picker == null) {
						if (everyMember) {
							for (Map.Entry<String, StoredSubscription> m : g.getValue().entrySet()) {
								found.computeIfAbsent(m.getKey(), k -> new Matched()).merge(m.getValue());
							}
						}
						continue;
					}
					java.util.concurrent.atomic.AtomicInteger turn = n.turns.computeIfAbsent(g.getKey(), k -> new java.util.concurrent.atomic.AtomicInteger());
					String who = picker.pick(new ArrayList<>(g.getValue().keySet()), turn.getAndIncrement() & 0x7fffffff);
					StoredSubscription sub = who == null ? null : g.getValue().get(who);
					if (sub != null) {
						found.computeIfAbsent(who, k -> new Matched()).merge(sub);
					}
				}
			});
		} finally {
			lock.readLock().unlock();
		}
		return found;
	}

	/**
	 * @return the Subscription Identifiers of the client's subscriptions (shared ones too) that match the topic name, ascending
	 */
	public List<Integer> identifiersOf(String clientId, String topicName) {
		TreeSet<Integer> ids = new TreeSet<>();
		lock.readLock().lock();
		try {
			collect(root, levels(topicName), 0, topicName.startsWith("$"), n -> {
				StoredSubscription s = n.subscribers.get(clientId);
				if (s != null && s.getIdentifier() != 0) {
					ids.add(s.getIdentifier());
				}
				for (Map<String, StoredSubscription> g : n.shared.values()) {
					s = g.get(clientId);
					if (s != null && s.getIdentifier() != 0) {
						ids.add(s.getIdentifier());
					}
				}
			});
		} finally {
			lock.readLock().unlock();
		}
		return new ArrayList<>(ids);
	}

	private void collect(Node n, String[] levels, int i, boolean system, java.util.function.Consumer<Node> visit) {
		boolean wildcardAllowed = !(system && i == 0);
		if (wildcardAllowed) {
			// a/# also matches a, because # matches the parent level
			Node hash = n.children.get("#");
			if (hash != null) {
				visit.accept(hash);
			}
		}
		if (i == levels.length) {
			visit.accept(n);
			return;
		}
		Node exact = n.children.get(levels[i]);
		if (exact != null) {
			collect(exact, levels, i + 1, system, visit);
		}
		if (wildcardAllowed) {
			Node plus = n.children.get("+");
			if (plus != null) {
				collect(plus, levels, i + 1, system, visit);
			}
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
