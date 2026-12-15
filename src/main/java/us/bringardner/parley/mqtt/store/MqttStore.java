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

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.nio.ByteBuffer;
import java.nio.channels.OverlappingFileLockException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;

import us.bringardner.parley.core.BaseObject;
import us.bringardner.parley.files.FileSource;
import us.bringardner.parley.files.Syncable;
import us.bringardner.parley.files.lock.FileSourceLock;
import us.bringardner.parley.mqtt.packet.MqttText;
import us.bringardner.parley.mqtt.store.StoreFormat.DamagedException;

/**
 * What the broker keeps between connections, in one place on a FileSource (decisions 9, 15 and 22 to
 * 35 of the design). It is the layout the benchmark chose, layout B:
 * <ul>
 * <li>{@code messages/}: one file for each published message, shared by every session that
 * references it, deleted when its last reference goes</li>
 * <li>{@code sessions/}: one append-only log for each client ID, named by the hash of the ID</li>
 * <li>{@code retained/}: one small file for each retained topic, named by the hash of the topic</li>
 * <li>{@code damaged/}: files that could not be read, moved aside</li>
 * <li>{@code store.lock}: held while the store is open, so a second broker can't use the store</li>
 * </ul>
 * Each call is durable when it returns (when sync is on and the FileSource's streams are Syncable),
 * so the broker can acknowledge a packet right after the call. Reference counts, the retained index
 * and the message ID counter are held in memory and rebuilt by {@link #open()}.
 * <p>
 * A message is published in this order: {@link #putMessage} (which holds a reference for the
 * publisher), then {@link #queue}, {@link #holdInbound} or {@link #setRetained} for each place it
 * goes, then {@link #endPublish} to give up the publisher's reference. The payload is deleted when
 * the last reference goes, so a message that nobody took is removed by endPublish.
 * <p>
 * A message may be queued at most once for a session: the broker merges overlapping subscriptions
 * into one delivery at the highest QoS, as the specification allows.
 *
 * @author Tony Bringardner
 */
public class MqttStore extends BaseObject implements AutoCloseable {

	/** What {@link #open()} found */
	public static class ScanResult {
		public int sessions;
		public int references;
		public int messages;
		public int retained;
		/** Message files that nothing referenced: deleted */
		public int orphans;
		/** Files that could not be read: moved to damaged/ */
		public int damaged;
		/** References to message files that are not there */
		public int missingMessages;
		/** Client ID to the topic filters and QoS of its session, for every session read; the server builds its topic tree from this */
		public final Map<String, Map<String, Integer>> subscriptions = new LinkedHashMap<>();
		/** The same subscriptions with their options and identifiers */
		public final Map<String, Map<String, StoredSubscription>> subscriptionDetails = new LinkedHashMap<>();
		/** Client IDs of sessions made with clean session set: they end when the client disconnects, so a broker that starts finds them left over from a crash */
		public final Set<String> cleanSessions = new HashSet<>();
		/** Client ID to the wall-clock time the client disconnected, for every session read; 0 for a client that was connected when the broker stopped */
		public final Map<String, Long> disconnectedAt = new LinkedHashMap<>();
		/** Client ID to the session's own expiry in milliseconds, for the sessions that have one */
		public final Map<String, Long> sessionExpiry = new LinkedHashMap<>();
		/** Client ID to {message ID, wall-clock time to publish} of a will waiting for its delay */
		public final Map<String, long[]> pendingWills = new LinkedHashMap<>();

		@Override
		public String toString() {
			return sessions + " sessions, " + references + " references, " + messages + " messages, " + retained + " retained, "
					+ orphans + " orphans deleted, " + damaged + " damaged, " + missingMessages + " missing messages";
		}
	}

	private static final String SESSION_SUFFIX = ".session";
	private static final String RETAINED_SUFFIX = ".ret";
	private static final String TEMP_SUFFIX = ".tmp";
	private static final int LOCKS = 64;

	private final FileSource root;
	private final boolean sync;
	private FileSource sessionsDir;
	private FileSource messagesDir;
	private FileSource retainedDir;
	private FileSource damagedDir;
	private FileSourceLock storeLock;

	private final Map<Long, Integer> counts = new HashMap<>();
	// client ID to {records in its log, live entries}; present for every session that exists
	private final Map<String, int[]> meta = new ConcurrentHashMap<>();
	private final Map<String, Long> retained = new LinkedHashMap<>();
	private final Object retainedLock = new Object();
	private final Object[] locks = new Object[LOCKS];
	private final AtomicLong nextId = new AtomicLong();

	/**
	 * @param root the directory of the store; created if it is not there
	 * @param sync true to make each write durable before the call returns (the right choice for a
	 * broker); false for a test or trial
	 */
	public MqttStore(FileSource root, boolean sync) {
		this.root = root;
		this.sync = sync;
		for (int i = 0; i < LOCKS; i++) {
			locks[i] = new Object();
		}
	}

	private Object lockFor(String clientId) {
		return locks[(clientId.hashCode() & 0x7fffffff) % LOCKS];
	}

	// ------------------------------------------------------------------ files

	private void write(FileSource file, byte[] data, boolean append) throws IOException {
		try (OutputStream out = file.getOutputStream(append)) {
			out.write(data);
			out.flush();
			if (sync && out instanceof Syncable) {
				((Syncable) out).sync();
			}
		}
	}

	/** Writes to a temporary file and renames it over the target, so the target is always whole */
	private void writeAtomic(FileSource dir, String name, byte[] data) throws IOException {
		FileSource temp = dir.getChild(name + TEMP_SUFFIX);
		write(temp, data, false);
		if (!temp.renameTo(dir.getChild(name), true)) {
			throw new IOException("Cannot rename " + temp.getName() + " to " + name);
		}
	}

	private static byte[] readAll(FileSource file) throws IOException {
		try (InputStream in = file.getInputStream()) {
			return in.readAllBytes();
		}
	}

	private FileSource dir(String name) throws IOException {
		FileSource ret = root.getChild(name);
		if (!ret.exists() && !ret.mkdirs() && !ret.exists()) {
			throw new IOException("Cannot create the directory " + name + " in the store");
		}
		return ret;
	}

	/** Moves a file that can't be read into damaged/, so nothing is lost and the broker can go on */
	private void isolate(FileSource file, String reason) {
		String name = file.getName();
		logWarn("The store file " + name + " is damaged (" + reason + "); moving it to damaged/");
		try {
			if (!file.renameTo(damagedDir.getChild(name + "." + System.currentTimeMillis()), false)) {
				logWarn("Could not move " + name + " to damaged/");
			}
		} catch (IOException e) {
			logWarn("Could not move " + name + " to damaged/", e);
		}
	}

	// ------------------------------------------------------------------ counts

	private void ref(long messageId) {
		synchronized (counts) {
			counts.merge(messageId, 1, Integer::sum);
		}
	}

	/** Gives up one reference; the message file goes with the last one */
	private void unref(long messageId) {
		boolean last;
		synchronized (counts) {
			Integer c = counts.get(messageId);
			if (c == null) {
				return;
			}
			last = c <= 1;
			if (last) {
				counts.remove(messageId);
			} else {
				counts.put(messageId, c - 1);
			}
		}
		if (last) {
			try {
				messagesDir.getChild(StoreFormat.messageName(messageId)).delete();
			} catch (IOException e) {
				logWarn("Could not delete the message file of message " + messageId + "; the next start removes it", e);
			}
		}
	}

	// ------------------------------------------------------------------ open and scan

	/**
	 * Takes the lock on the store, then reads it: rebuilds the reference counts, the retained index
	 * and the message ID counter, deletes message files that nothing references, and moves files
	 * that can't be read to damaged/.
	 *
	 * @throws IOException if the store is in use by another broker, a file has a newer version than
	 * this broker knows (StoreVersionException), or the FileSource fails
	 */
	public synchronized ScanResult open() throws IOException {
		if (storeLock != null) {
			throw new IOException("The store is already open");
		}
		if (!root.exists()) {
			root.mkdirs();
		}
		FileSource lockFile = root.getChild("store.lock");
		if (!lockFile.exists()) {
			lockFile.createNewFile();
		}
		FileSourceLock l;
		try {
			l = lockFile.tryLock();
		} catch (OverlappingFileLockException e) {
			l = null;
		}
		if (l == null) {
			throw new IOException("The store " + root + " is in use by another broker: it holds the lock on store.lock");
		}
		storeLock = l;
		try {
			sessionsDir = dir("sessions");
			messagesDir = dir("messages");
			retainedDir = dir("retained");
			damagedDir = dir("damaged");
			return scan();
		} catch (IOException | RuntimeException e) {
			closeQuietly();
			throw e;
		}
	}

	private ScanResult scan() throws IOException {
		ScanResult r = new ScanResult();
		counts.clear();
		meta.clear();
		retained.clear();
		long maxId = 0;

		FileSource[] files = sessionsDir.listFiles();
		for (FileSource f : files == null ? new FileSource[0] : files) {
			String name = f.getName();
			if (name.endsWith(TEMP_SUFFIX)) {
				f.delete();
			} else if (name.endsWith(SESSION_SUFFIX)) {
				try {
					byte[] all = readAll(f);
					ParsedSession p = parseSession(all, name);
					if (!name.equals(StoreFormat.hash(p.session.getClientId()) + SESSION_SUFFIX)) {
						throw new DamagedException("its name is not the hash of its client ID");
					}
					if (p.torn) {
						rewrite(p.session);
					} else {
						meta.put(p.session.getClientId(), new int[] { p.records, p.session.liveEntries() });
					}
					r.sessions++;
					r.disconnectedAt.put(p.session.getClientId(), p.session.getDisconnectedAt());
					if (p.session.getSessionExpiry() >= 0) {
						r.sessionExpiry.put(p.session.getClientId(), p.session.getSessionExpiry());
					}
					if (p.session.getWillMessageId() != 0) {
						ref(p.session.getWillMessageId());
						r.references++;
						r.pendingWills.put(p.session.getClientId(), new long[] { p.session.getWillMessageId(), p.session.getWillFireAt() });
					}
					if (p.session.isCleanSession()) {
						r.cleanSessions.add(p.session.getClientId());
					}
					if (!p.session.getSubscriptions().isEmpty()) {
						r.subscriptions.put(p.session.getClientId(), new LinkedHashMap<>(p.session.getSubscriptions()));
						r.subscriptionDetails.put(p.session.getClientId(), new LinkedHashMap<>(p.session.getSubscriptionDetails()));
					}
					for (QueuedReference q : p.session.getQueue().values()) {
						ref(q.getMessageId());
						r.references++;
					}
					for (long id : p.session.getInbound().values()) {
						ref(id);
						r.references++;
					}
				} catch (DamagedException e) {
					isolate(f, e.getMessage());
					r.damaged++;
				}
			}
		}

		files = retainedDir.listFiles();
		for (FileSource f : files == null ? new FileSource[0] : files) {
			String name = f.getName();
			if (name.endsWith(TEMP_SUFFIX)) {
				f.delete();
			} else if (name.endsWith(RETAINED_SUFFIX)) {
				try {
					long[] id = new long[1];
					String topic = StoreFormat.readRetained(readAll(f), name, id);
					if (!name.equals(StoreFormat.hash(topic) + RETAINED_SUFFIX)) {
						throw new DamagedException("its name is not the hash of its topic");
					}
					retained.put(topic, id[0]);
					ref(id[0]);
					r.retained++;
				} catch (DamagedException e) {
					isolate(f, e.getMessage());
					r.damaged++;
				}
			}
		}

		Set<Long> found = new HashSet<>();
		files = messagesDir.listFiles();
		for (FileSource f : files == null ? new FileSource[0] : files) {
			String name = f.getName();
			long id = StoreFormat.messageId(name);
			if (id >= 0) {
				found.add(id);
				maxId = Math.max(maxId, id);
				if (!counts.containsKey(id)) {
					f.delete();
					r.orphans++;
				} else {
					r.messages++;
				}
			} else if (name.endsWith(TEMP_SUFFIX)) {
				f.delete();
			} else {
				logWarn("The unknown file " + name + " is in the messages directory of the store; it is left alone");
			}
		}
		for (Long id : counts.keySet()) {
			if (!found.contains(id)) {
				r.missingMessages++;
			}
		}
		if (r.missingMessages > 0) {
			logWarn(r.missingMessages + " queued messages have no message file; they are dropped when they are read");
		}
		nextId.set(Math.max(maxId + 1, System.currentTimeMillis() << 20));
		logInfo("Opened the MQTT store " + root + ": " + r);
		return r;
	}

	private void closeQuietly() {
		if (storeLock != null) {
			try {
				storeLock.release();
			} catch (IOException e) {
				logWarn("Could not release the store lock", e);
			}
			storeLock = null;
		}
	}

	/** Releases the lock on the store, so another broker can open it */
	@Override
	public synchronized void close() {
		closeQuietly();
	}

	// ------------------------------------------------------------------ messages

	/**
	 * Stores a message once. The store holds a reference for the caller, so the message can't be
	 * deleted while it is being queued; give it up with {@link #endPublish}.
	 */
	public StoredMessage putMessage(String topicName, int qos, boolean retain, byte[] payload) throws IOException {
		return putMessage(topicName, qos, retain, payload, new byte[0]);
	}

	/**
	 * As above, with the MQTT 5.0 properties that go with the message, as they were on the wire after the property length; the store
	 * keeps them and does not read them
	 */
	public StoredMessage putMessage(String topicName, int qos, boolean retain, byte[] payload, byte[] properties) throws IOException {
		MqttText.requireTopicName(topicName);
		StoredMessage m = new StoredMessage(nextId.getAndIncrement(), topicName, qos, retain, System.currentTimeMillis(), payload, properties);
		write(messagesDir.getChild(StoreFormat.messageName(m.getId())), StoreFormat.message(m), false);
		synchronized (counts) {
			counts.put(m.getId(), 1);
		}
		return m;
	}

	/** Gives up the reference putMessage held; the message is deleted if nothing else references it */
	public void endPublish(long messageId) {
		unref(messageId);
	}

	/**
	 * @return the message, or null if its file is missing or damaged (a damaged file is moved to
	 * damaged/); the caller then releases the reference that led to it
	 */
	public StoredMessage readMessage(long messageId) throws IOException {
		FileSource f = messagesDir.getChild(StoreFormat.messageName(messageId));
		byte[] all;
		try {
			all = readAll(f);
		} catch (IOException e) {
			if (!f.exists()) {
				return null;
			}
			throw e;
		}
		try {
			StoredMessage m = StoreFormat.readMessage(all, f.getName());
			if (m.getId() != messageId) {
				throw new DamagedException("its message ID is " + m.getId());
			}
			return m;
		} catch (DamagedException e) {
			isolate(f, e.getMessage());
			return null;
		}
	}

	// ------------------------------------------------------------------ sessions

	private FileSource sessionFile(String clientId) throws IOException {
		return sessionsDir.getChild(StoreFormat.hash(clientId) + SESSION_SUFFIX);
	}

	/** @return true if the client has a session in the store */
	public boolean hasSession(String clientId) {
		return meta.containsKey(clientId);
	}

	/**
	 * Creates the log of a new session
	 *
	 * @return false if the client already has a session (nothing is changed)
	 */
	public boolean createSession(String clientId, boolean cleanSession) throws IOException {
		MqttText.requireString(clientId);
		synchronized (lockFor(clientId)) {
			if (meta.containsKey(clientId)) {
				return false;
			}
			ByteArrayOutputStream out = new ByteArrayOutputStream();
			byte[] header = StoreFormat.sessionHeader(clientId);
			out.write(header, 0, header.length);
			byte[] rec = StoreFormat.record(StoreFormat.REC_CREATED, new byte[] { (byte) (cleanSession ? 1 : 0) });
			out.write(rec, 0, rec.length);
			write(sessionFile(clientId), out.toByteArray(), false);
			meta.put(clientId, new int[] { 1, 2 });
			return true;
		}
	}

	/**
	 * Reads a session back. A log that ends in a half-written record, or holds far more records than
	 * live entries, is rewritten first.
	 *
	 * @return the session, or null if the client has none (or its log was damaged and moved aside)
	 */
	public StoredSession loadSession(String clientId) throws IOException {
		synchronized (lockFor(clientId)) {
			if (!meta.containsKey(clientId)) {
				return null;
			}
			FileSource f = sessionFile(clientId);
			try {
				ParsedSession p = parseSession(readAll(f), f.getName());
				if (!clientId.equals(p.session.getClientId())) {
					throw new DamagedException("it holds the session of " + p.session.getClientId());
				}
				if (p.torn || p.records > 2 * p.session.liveEntries() + 64) {
					rewrite(p.session);
				} else {
					meta.put(clientId, new int[] { p.records, p.session.liveEntries() });
				}
				return p.session;
			} catch (DamagedException e) {
				isolate(f, e.getMessage());
				meta.remove(clientId);
				return null;
			}
		}
	}

	/** Deletes a session and gives up the references it holds */
	public void deleteSession(String clientId) throws IOException {
		synchronized (lockFor(clientId)) {
			if (meta.remove(clientId) == null) {
				return;
			}
			FileSource f = sessionFile(clientId);
			StoredSession s = null;
			try {
				s = parseSession(readAll(f), f.getName()).session;
			} catch (DamagedException e) {
				isolate(f, e.getMessage());
				return;
			}
			f.delete();
			for (QueuedReference q : s.getQueue().values()) {
				unref(q.getMessageId());
			}
			for (long id : s.getInbound().values()) {
				unref(id);
			}
			if (s.getWillMessageId() != 0) {
				unref(s.getWillMessageId());
			}
		}
	}

	private void append(String clientId, int type, byte[] body, int liveChange) throws IOException {
		int[] m = meta.get(clientId);
		if (m == null) {
			throw new IOException("There is no session for the client " + clientId);
		}
		write(sessionFile(clientId), StoreFormat.record(type, body), true);
		m[0]++;
		m[1] += liveChange;
	}

	/** Rewrites the log when it holds far more records than live entries */
	private void compactIfNeeded(String clientId) throws IOException {
		int[] m = meta.get(clientId);
		if (m != null && m[0] > 2 * m[1] + 64) {
			FileSource f = sessionFile(clientId);
			try {
				rewrite(parseSession(readAll(f), f.getName()).session);
			} catch (DamagedException e) {
				isolate(f, e.getMessage());
				meta.remove(clientId);
			}
		}
	}

	public void addSubscription(String clientId, String topicFilter, int qos) throws IOException {
		addSubscription(clientId, topicFilter, StoredSubscription.of(qos));
	}

	/** Adds a subscription with its options; a subscription with the default options uses the plain record */
	public void addSubscription(String clientId, String topicFilter, StoredSubscription sub) throws IOException {
		MqttText.requireTopicFilter(topicFilter.startsWith("$share/") ? topicFilter.substring(topicFilter.indexOf('/', 7) + 1) : topicFilter);
		synchronized (lockFor(clientId)) {
			append(clientId, sub.isPlain() ? StoreFormat.REC_SUB_ADDED : StoreFormat.REC_SUB_ADDED2, subscriptionRecord(topicFilter, sub), 1);
		}
	}

	private static byte[] subscriptionRecord(String topicFilter, StoredSubscription sub) {
		ByteArrayOutputStream b = new ByteArrayOutputStream();
		StoreFormat.putString(b, topicFilter);
		b.write(sub.getQos());
		if (!sub.isPlain()) {
			b.write((sub.isNoLocal() ? 1 : 0) | (sub.isRetainAsPublished() ? 2 : 0) | (sub.getRetainHandling() << 2));
			int id = sub.getIdentifier();
			b.write(id >>> 24);
			b.write(id >>> 16);
			b.write(id >>> 8);
			b.write(id);
		}
		return b.toByteArray();
	}

	public void removeSubscription(String clientId, String topicFilter) throws IOException {
		ByteArrayOutputStream b = new ByteArrayOutputStream();
		StoreFormat.putString(b, topicFilter);
		synchronized (lockFor(clientId)) {
			append(clientId, StoreFormat.REC_SUB_REMOVED, b.toByteArray(), -1);
			compactIfNeeded(clientId);
		}
	}

	/** Adds a reference to a message to the session's queue; it is sent with the retain flag clear */
	public void queue(String clientId, long messageId, int qos) throws IOException {
		queue(clientId, messageId, qos, false);
	}

	/**
	 * Adds a reference to a message to the session's queue
	 *
	 * @param retain true to send the message with the retain flag set (a retained message delivered because the client subscribed)
	 */
	public void queue(String clientId, long messageId, int qos, boolean retain) throws IOException {
		ByteArrayOutputStream b = new ByteArrayOutputStream();
		StoreFormat.putLong(b, messageId);
		b.write(qos | (retain ? StoreFormat.QUEUED_RETAIN : 0));
		synchronized (lockFor(clientId)) {
			append(clientId, StoreFormat.REC_QUEUED, b.toByteArray(), 1);
			ref(messageId);
		}
	}

	/** Records how far the delivery of a queued message has got */
	public void updateReference(String clientId, long messageId, ReferenceState state, int packetId) throws IOException {
		ByteArrayOutputStream b = new ByteArrayOutputStream();
		StoreFormat.putLong(b, messageId);
		b.write(state.getCode());
		StoreFormat.putShort(b, packetId);
		synchronized (lockFor(clientId)) {
			append(clientId, StoreFormat.REC_UPDATED, b.toByteArray(), 0);
		}
	}

	/** The delivery is complete: removes the reference; the message goes with the last one */
	public void release(String clientId, long messageId) throws IOException {
		ByteArrayOutputStream b = new ByteArrayOutputStream();
		StoreFormat.putLong(b, messageId);
		synchronized (lockFor(clientId)) {
			append(clientId, StoreFormat.REC_RELEASED, b.toByteArray(), -1);
			unref(messageId);
			compactIfNeeded(clientId);
		}
	}

	/**
	 * A QoS 2 message from the client was acknowledged with PUBREC and waits for its PUBREL: holds a
	 * reference to the message under the client's packet identifier
	 */
	public void holdInbound(String clientId, int packetId, long messageId) throws IOException {
		ByteArrayOutputStream b = new ByteArrayOutputStream();
		StoreFormat.putShort(b, packetId);
		StoreFormat.putLong(b, messageId);
		synchronized (lockFor(clientId)) {
			append(clientId, StoreFormat.REC_INBOUND_HELD, b.toByteArray(), 1);
			ref(messageId);
		}
	}

	/** PUBREL arrived and the message was routed: gives up the hold */
	public void releaseInbound(String clientId, int packetId) throws IOException {
		synchronized (lockFor(clientId)) {
			int[] m = meta.get(clientId);
			if (m == null) {
				throw new IOException("There is no session for the client " + clientId);
			}
			FileSource f = sessionFile(clientId);
			Long id;
			try {
				id = parseSession(readAll(f), f.getName()).session.getInbound().get(packetId);
			} catch (DamagedException e) {
				isolate(f, e.getMessage());
				meta.remove(clientId);
				return;
			}
			ByteArrayOutputStream b = new ByteArrayOutputStream();
			StoreFormat.putShort(b, packetId);
			append(clientId, StoreFormat.REC_INBOUND_RELEASED, b.toByteArray(), -1);
			if (id != null) {
				unref(id);
			}
			compactIfNeeded(clientId);
		}
	}

	/** Records when the client disconnected, as wall-clock milliseconds, so expiry survives a restart */
	public void markDisconnected(String clientId, long time) throws IOException {
		ByteArrayOutputStream b = new ByteArrayOutputStream();
		StoreFormat.putLong(b, time);
		synchronized (lockFor(clientId)) {
			append(clientId, StoreFormat.REC_DISCONNECTED, b.toByteArray(), 0);
		}
	}

	/** Records how long the session may stay offline, in milliseconds; the broker's setting caps what the client asked for */
	public void setSessionExpiry(String clientId, long millis) throws IOException {
		ByteArrayOutputStream b = new ByteArrayOutputStream();
		StoreFormat.putLong(b, millis);
		synchronized (lockFor(clientId)) {
			append(clientId, StoreFormat.REC_EXPIRY, b.toByteArray(), 0);
		}
	}

	/**
	 * Keeps a will until its Will Delay Interval has passed. The session holds a reference to the message, so give up the one
	 * {@link #putMessage} held with {@link #endPublish}. The session must not already have a will waiting.
	 *
	 * @param fireAt wall-clock milliseconds when to publish it
	 */
	public void setWill(String clientId, long messageId, long fireAt) throws IOException {
		ByteArrayOutputStream b = new ByteArrayOutputStream();
		StoreFormat.putLong(b, messageId);
		StoreFormat.putLong(b, fireAt);
		synchronized (lockFor(clientId)) {
			append(clientId, StoreFormat.REC_WILL_SET, b.toByteArray(), 1);
			ref(messageId);
		}
	}

	/** The waiting will was published or cancelled: gives up the session's reference to its message; nothing happens if there is none */
	public void clearWill(String clientId) throws IOException {
		synchronized (lockFor(clientId)) {
			if (!meta.containsKey(clientId)) {
				return;
			}
			FileSource f = sessionFile(clientId);
			long id;
			try {
				id = parseSession(readAll(f), f.getName()).session.getWillMessageId();
			} catch (DamagedException e) {
				isolate(f, e.getMessage());
				meta.remove(clientId);
				return;
			}
			if (id == 0) {
				return;
			}
			append(clientId, StoreFormat.REC_WILL_CLEARED, new byte[0], -1);
			unref(id);
			compactIfNeeded(clientId);
		}
	}

	/** The client connected again: clears the disconnect time */
	public void markConnected(String clientId) throws IOException {
		markDisconnected(clientId, 0);
	}

	// ------------------------------------------------------------------ retained

	/** Makes the message the retained message of the topic, replacing the one it had */
	public void setRetained(String topicName, long messageId) throws IOException {
		MqttText.requireTopicName(topicName);
		synchronized (retainedLock) {
			writeAtomic(retainedDir, StoreFormat.hash(topicName) + RETAINED_SUFFIX, StoreFormat.retained(topicName, messageId));
			ref(messageId);
			Long old = retained.put(topicName, messageId);
			if (old != null) {
				unref(old);
			}
		}
	}

	/** Removes the retained message of the topic, if it has one */
	public void clearRetained(String topicName) throws IOException {
		synchronized (retainedLock) {
			Long old = retained.remove(topicName);
			if (old != null) {
				retainedDir.getChild(StoreFormat.hash(topicName) + RETAINED_SUFFIX).delete();
				unref(old);
			}
		}
	}

	/** @return topic name to the ID of its retained message; a copy */
	public Map<String, Long> getRetained() {
		synchronized (retainedLock) {
			return new LinkedHashMap<>(retained);
		}
	}

	// ------------------------------------------------------------------ session logs

	private static class ParsedSession {
		StoredSession session;
		int records;
		boolean torn;
	}

	private static ParsedSession parseSession(byte[] all, String fileName) throws IOException {
		ByteBuffer in = ByteBuffer.wrap(all);
		StoreFormat.checkHeader(in, StoreFormat.MAGIC_SESSION, fileName);
		String clientId = StoreFormat.getString(in);
		ParsedSession p = new ParsedSession();
		p.session = new StoredSession(clientId, false);
		StoredSession s = p.session;
		while (in.hasRemaining()) {
			int start = in.position();
			if (in.remaining() < 3) {
				p.torn = true;
				break;
			}
			int type = in.get() & 0xff;
			int len = in.getShort() & 0xffff;
			int end = start + 3 + len + 4;
			if (end > all.length) {
				p.torn = true;
				break;
			}
			long expected = StoreFormat.crc(all, start, 3 + len);
			long stored = ByteBuffer.wrap(all, start + 3 + len, 4).getInt() & 0xffffffffL;
			if (expected != stored) {
				if (end == all.length) {
					p.torn = true;
					break;
				}
				throw new DamagedException("a record at byte " + start + " fails its checksum");
			}
			ByteBuffer body = ByteBuffer.wrap(all, start + 3, len).slice();
			applyRecord(s, type, body);
			p.records++;
			in.position(end);
		}
		return p;
	}

	private static void applyRecord(StoredSession s, int type, ByteBuffer b) throws IOException {
		switch (type) {
		case StoreFormat.REC_CREATED:
			s.setCleanSession(b.get() != 0);
			break;
		case StoreFormat.REC_SUB_ADDED: {
			String filter = StoreFormat.getString(b);
			s.subs().put(filter, StoredSubscription.of(b.get() & 0xff));
			break;
		}
		case StoreFormat.REC_SUB_ADDED2: {
			String filter = StoreFormat.getString(b);
			int qos = b.get() & 0xff;
			int bits = b.get() & 0xff;
			int id = b.getInt();
			s.subs().put(filter, new StoredSubscription(qos, (bits & 1) != 0, (bits & 2) != 0, (bits >> 2) & 3, id));
			break;
		}
		case StoreFormat.REC_SUB_REMOVED:
			s.subs().remove(StoreFormat.getString(b));
			break;
		case StoreFormat.REC_QUEUED: {
			long id = b.getLong();
			int flags = b.get() & 0xff;
			s.refs().putIfAbsent(id, new QueuedReference(id, flags & 3, (flags & StoreFormat.QUEUED_RETAIN) != 0, ReferenceState.QUEUED, 0));
			break;
		}
		case StoreFormat.REC_UPDATED: {
			long id = b.getLong();
			ReferenceState state = ReferenceState.forCode(b.get() & 0xff);
			int packetId = b.getShort() & 0xffff;
			if (state == null) {
				throw new DamagedException("a record has an unknown delivery state");
			}
			QueuedReference q = s.refs().get(id);
			if (q != null) {
				s.refs().put(id, q.with(state, packetId));
			}
			break;
		}
		case StoreFormat.REC_RELEASED:
			s.refs().remove(b.getLong());
			break;
		case StoreFormat.REC_DISCONNECTED:
			s.setDisconnectedAt(b.getLong());
			break;
		case StoreFormat.REC_INBOUND_HELD: {
			int packetId = b.getShort() & 0xffff;
			s.held().put(packetId, b.getLong());
			break;
		}
		case StoreFormat.REC_INBOUND_RELEASED:
			s.held().remove(b.getShort() & 0xffff);
			break;
		case StoreFormat.REC_EXPIRY:
			s.setSessionExpiry(b.getLong());
			break;
		case StoreFormat.REC_WILL_SET: {
			long id = b.getLong();
			s.setWill(id, b.getLong());
			break;
		}
		case StoreFormat.REC_WILL_CLEARED:
			s.setWill(0, 0);
			break;
		default:
			throw new DamagedException("a record has the unknown type " + type);
		}
	}

	/** Writes the session's live state as a new log and renames it over the old one */
	private void rewrite(StoredSession s) throws IOException {
		ByteArrayOutputStream out = new ByteArrayOutputStream();
		byte[] header = StoreFormat.sessionHeader(s.getClientId());
		out.write(header, 0, header.length);
		int records = 0;
		List<byte[]> recs = new ArrayList<>();
		recs.add(StoreFormat.record(StoreFormat.REC_CREATED, new byte[] { (byte) (s.isCleanSession() ? 1 : 0) }));
		ByteArrayOutputStream b = new ByteArrayOutputStream();
		StoreFormat.putLong(b, s.getDisconnectedAt());
		recs.add(StoreFormat.record(StoreFormat.REC_DISCONNECTED, b.toByteArray()));
		if (s.getSessionExpiry() >= 0) {
			b = new ByteArrayOutputStream();
			StoreFormat.putLong(b, s.getSessionExpiry());
			recs.add(StoreFormat.record(StoreFormat.REC_EXPIRY, b.toByteArray()));
		}
		if (s.getWillMessageId() != 0) {
			b = new ByteArrayOutputStream();
			StoreFormat.putLong(b, s.getWillMessageId());
			StoreFormat.putLong(b, s.getWillFireAt());
			recs.add(StoreFormat.record(StoreFormat.REC_WILL_SET, b.toByteArray()));
		}
		for (Map.Entry<String, StoredSubscription> e : s.getSubscriptionDetails().entrySet()) {
			recs.add(StoreFormat.record(e.getValue().isPlain() ? StoreFormat.REC_SUB_ADDED : StoreFormat.REC_SUB_ADDED2,
					subscriptionRecord(e.getKey(), e.getValue())));
		}
		for (QueuedReference q : s.getQueue().values()) {
			b = new ByteArrayOutputStream();
			StoreFormat.putLong(b, q.getMessageId());
			b.write(q.getQos() | (q.isRetain() ? StoreFormat.QUEUED_RETAIN : 0));
			recs.add(StoreFormat.record(StoreFormat.REC_QUEUED, b.toByteArray()));
			if (q.getState() != ReferenceState.QUEUED || q.getPacketId() != 0) {
				b = new ByteArrayOutputStream();
				StoreFormat.putLong(b, q.getMessageId());
				b.write(q.getState().getCode());
				StoreFormat.putShort(b, q.getPacketId());
				recs.add(StoreFormat.record(StoreFormat.REC_UPDATED, b.toByteArray()));
			}
		}
		for (Map.Entry<Integer, Long> e : s.getInbound().entrySet()) {
			b = new ByteArrayOutputStream();
			StoreFormat.putShort(b, e.getKey());
			StoreFormat.putLong(b, e.getValue());
			recs.add(StoreFormat.record(StoreFormat.REC_INBOUND_HELD, b.toByteArray()));
		}
		for (byte[] r : recs) {
			out.write(r, 0, r.length);
			records++;
		}
		writeAtomic(sessionsDir, StoreFormat.hash(s.getClientId()) + SESSION_SUFFIX, out.toByteArray());
		meta.put(s.getClientId(), new int[] { records, s.liveEntries() });
	}
}
