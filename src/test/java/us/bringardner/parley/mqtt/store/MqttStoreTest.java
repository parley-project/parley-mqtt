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

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import us.bringardner.parley.files.FileSource;
import us.bringardner.parley.files.fileproxy.FileProxyFactory;
import us.bringardner.parley.files.memory.MemoryFileSourceFactory;

/**
 * The store on the memory FileSource and on local disk (with sync on): what each call does, what
 * survives a restart, and what the store does with files that were cut short or damaged.
 *
 * @author Tony Bringardner
 */
class MqttStoreTest {

	private final List<MqttStore> open = new ArrayList<>();
	private final List<FileSource> roots = new ArrayList<>();

	@AfterEach
	void cleanUp() throws IOException {
		for (MqttStore s : open) {
			s.close();
		}
		open.clear();
		for (FileSource r : roots) {
			deleteTree(r);
		}
		roots.clear();
	}

	private static void deleteTree(FileSource file) throws IOException {
		if (file.isDirectory()) {
			FileSource[] children = file.listFiles();
			if (children != null) {
				for (FileSource child : children) {
					deleteTree(child);
				}
			}
		}
		file.delete();
	}

	private FileSource newRoot(String kind) throws IOException {
		FileSource root;
		if ("memory".equals(kind)) {
			root = new MemoryFileSourceFactory().createFileSource("/mqtt-store-" + System.nanoTime());
			root.mkdirs();
		} else {
			root = new FileProxyFactory().createTempDirectory("mqttstoretest");
		}
		roots.add(root);
		return root;
	}

	private MqttStore openStore(FileSource root, boolean sync) throws IOException {
		MqttStore s = new MqttStore(root, sync);
		s.open();
		open.add(s);
		return s;
	}

	private MqttStore reopen(MqttStore s, FileSource root) throws IOException {
		s.close();
		open.remove(s);
		return openStore(root, true);
	}

	private static byte[] bytes(int n, int fill) {
		byte[] ret = new byte[n];
		Arrays.fill(ret, (byte) fill);
		return ret;
	}

	private static boolean messageFileExists(FileSource root, long id) throws IOException {
		return root.getChild("messages").getChild(StoreFormat.messageName(id)).exists();
	}

	private static FileSource sessionFile(FileSource root, String clientId) throws IOException {
		return root.getChild("sessions").getChild(StoreFormat.hash(clientId) + ".session");
	}

	private static byte[] read(FileSource f) throws IOException {
		try (InputStream in = f.getInputStream()) {
			return in.readAllBytes();
		}
	}

	private static void write(FileSource f, byte[] data, boolean append) throws IOException {
		try (OutputStream out = f.getOutputStream(append)) {
			out.write(data);
		}
	}

	private static int damagedCount(FileSource root) throws IOException {
		FileSource[] f = root.getChild("damaged").listFiles();
		return f == null ? 0 : f.length;
	}

	@ParameterizedTest
	@ValueSource(strings = { "memory", "local" })
	void emptyStoreAndTheStoreLock(String kind) throws Exception {
		FileSource root = newRoot(kind);
		MqttStore s = new MqttStore(root, true);
		MqttStore.ScanResult r = s.open();
		open.add(s);
		assertEquals(0, r.sessions + r.references + r.messages + r.retained + r.orphans + r.damaged);
		assertThrows(IOException.class, () -> new MqttStore(root, true).open(), "a second broker is refused");
		assertThrows(IOException.class, s::open, "already open");
		s.close();
		open.remove(s);
		openStore(root, true); // the lock is free again
	}

	@ParameterizedTest
	@ValueSource(strings = { "memory", "local" })
	void aMessageLivesUntilItsLastReferenceGoes(String kind) throws Exception {
		FileSource root = newRoot(kind);
		MqttStore s = openStore(root, true);
		s.createSession("a", false);
		s.createSession("b", false);
		StoredMessage m = s.putMessage("t/1", 1, false, bytes(1500, 7));
		s.queue("a", m.getId(), 1);
		s.queue("b", m.getId(), 1);
		s.endPublish(m.getId());
		StoredMessage back = s.readMessage(m.getId());
		assertEquals("t/1", back.getTopicName());
		assertEquals(1, back.getQos());
		assertFalse(back.isRetain());
		assertArrayEquals(bytes(1500, 7), back.getPayload());
		assertTrue(back.getPublishedAt() > 0);
		s.release("a", m.getId());
		assertTrue(messageFileExists(root, m.getId()));
		s.release("b", m.getId());
		assertFalse(messageFileExists(root, m.getId()));
		assertNull(s.readMessage(m.getId()));
	}

	@ParameterizedTest
	@ValueSource(strings = { "memory", "local" })
	void aMessageNobodyTookIsRemovedByEndPublish(String kind) throws Exception {
		FileSource root = newRoot(kind);
		MqttStore s = openStore(root, true);
		StoredMessage m = s.putMessage("t", 0, false, new byte[0]);
		assertTrue(messageFileExists(root, m.getId()));
		s.endPublish(m.getId());
		assertFalse(messageFileExists(root, m.getId()));
	}

	@ParameterizedTest
	@ValueSource(strings = { "memory", "local" })
	void aSessionSurvivesARestart(String kind) throws Exception {
		FileSource root = newRoot(kind);
		MqttStore s = openStore(root, true);
		assertTrue(s.createSession("client/1", false));
		assertFalse(s.createSession("client/1", true));
		s.addSubscription("client/1", "a/+", 1);
		s.addSubscription("client/1", "b/#", 2);
		s.addSubscription("client/1", "c", 0);
		s.removeSubscription("client/1", "c");
		StoredMessage m1 = s.putMessage("a/x", 1, false, bytes(10, 1));
		StoredMessage m2 = s.putMessage("a/y", 2, false, bytes(10, 2));
		StoredMessage m3 = s.putMessage("a/z", 2, false, bytes(10, 3));
		s.queue("client/1", m1.getId(), 1);
		s.queue("client/1", m2.getId(), 2);
		s.queue("client/1", m3.getId(), 2);
		s.updateReference("client/1", m1.getId(), ReferenceState.SENT, 11);
		s.updateReference("client/1", m2.getId(), ReferenceState.SENT, 12);
		s.updateReference("client/1", m2.getId(), ReferenceState.PUBREL_SENT, 12);
		StoredMessage in = s.putMessage("up/1", 2, false, bytes(5, 9));
		s.holdInbound("client/1", 77, in.getId());
		s.endPublish(m1.getId());
		s.endPublish(m2.getId());
		s.endPublish(m3.getId());
		s.endPublish(in.getId());
		s.markDisconnected("client/1", 123456789L);

		MqttStore again = reopen(s, root);
		StoredSession ss = again.loadSession("client/1");
		assertNotNull(ss);
		assertEquals("client/1", ss.getClientId());
		assertFalse(ss.isCleanSession());
		assertEquals(123456789L, ss.getDisconnectedAt());
		assertEquals(Arrays.asList("a/+", "b/#"), new ArrayList<>(ss.getSubscriptions().keySet()));
		assertEquals(2, ss.getSubscriptions().get("b/#"));
		assertEquals(Arrays.asList(m1.getId(), m2.getId(), m3.getId()), new ArrayList<>(ss.getQueue().keySet()));
		assertEquals(ReferenceState.SENT, ss.getQueue().get(m1.getId()).getState());
		assertEquals(11, ss.getQueue().get(m1.getId()).getPacketId());
		assertEquals(ReferenceState.PUBREL_SENT, ss.getQueue().get(m2.getId()).getState());
		assertEquals(ReferenceState.QUEUED, ss.getQueue().get(m3.getId()).getState());
		assertEquals(0, ss.getQueue().get(m3.getId()).getPacketId());
		assertEquals(2, ss.getQueue().get(m3.getId()).getQos());
		assertEquals(Long.valueOf(in.getId()), ss.getInbound().get(77));
		assertNull(again.loadSession("nobody"));
		assertFalse(again.hasSession("nobody"));

		// The reference counts were rebuilt: the last release deletes the files
		again.release("client/1", m1.getId());
		assertFalse(messageFileExists(root, m1.getId()));
		again.releaseInbound("client/1", 77);
		assertFalse(messageFileExists(root, in.getId()));
		again.markConnected("client/1");
		assertEquals(0, again.loadSession("client/1").getDisconnectedAt());
		assertEquals(2, again.loadSession("client/1").getQueue().size());
	}

	@ParameterizedTest
	@ValueSource(strings = { "memory", "local" })
	void deletingASessionReleasesWhatItHeld(String kind) throws Exception {
		FileSource root = newRoot(kind);
		MqttStore s = openStore(root, true);
		s.createSession("a", true);
		s.createSession("b", true);
		StoredMessage shared = s.putMessage("t", 1, false, bytes(4, 1));
		StoredMessage mine = s.putMessage("t", 1, false, bytes(4, 2));
		s.queue("a", shared.getId(), 1);
		s.queue("b", shared.getId(), 1);
		s.queue("a", mine.getId(), 1);
		s.endPublish(shared.getId());
		s.endPublish(mine.getId());
		s.deleteSession("a");
		assertFalse(s.hasSession("a"));
		assertFalse(sessionFile(root, "a").exists());
		assertFalse(messageFileExists(root, mine.getId()));
		assertTrue(messageFileExists(root, shared.getId()));
		s.deleteSession("a"); // nothing to do
		s.deleteSession("b");
		assertFalse(messageFileExists(root, shared.getId()));
	}

	@ParameterizedTest
	@ValueSource(strings = { "memory", "local" })
	void startupRemovesWhatNothingReferences(String kind) throws Exception {
		FileSource root = newRoot(kind);
		MqttStore s = openStore(root, true);
		s.createSession("a", false);
		StoredMessage kept = s.putMessage("t", 1, false, bytes(4, 1));
		StoredMessage lost = s.putMessage("t", 1, false, bytes(4, 2)); // the broker stopped before it was queued
		s.queue("a", kept.getId(), 1);
		s.endPublish(kept.getId());
		s.close();
		open.remove(s);
		MqttStore again = new MqttStore(root, true);
		MqttStore.ScanResult r = again.open();
		open.add(again);
		assertEquals(1, r.sessions);
		assertEquals(1, r.references);
		assertEquals(1, r.messages);
		assertEquals(1, r.orphans);
		assertFalse(messageFileExists(root, lost.getId()));
		assertTrue(messageFileExists(root, kept.getId()));
		// message IDs go on from where they were
		StoredMessage next = again.putMessage("t", 0, false, new byte[0]);
		assertTrue(next.getId() > lost.getId());
	}

	@ParameterizedTest
	@ValueSource(strings = { "memory", "local" })
	void scanGivesSubscriptions(String kind) throws Exception {
		FileSource root = newRoot(kind);
		MqttStore s = openStore(root, true);
		s.createSession("a", false);
		s.createSession("b", false);
		s.addSubscription("a", "x/+", 1);
		s.addSubscription("a", "y/#", 0);
		s.addSubscription("a", "gone", 1);
		s.removeSubscription("a", "gone");
		s.close();
		open.remove(s);
		MqttStore again = new MqttStore(root, true);
		MqttStore.ScanResult r = again.open();
		open.add(again);
		assertEquals(2, r.sessions);
		assertEquals(1, r.subscriptions.size()); // b has none
		assertEquals(1, r.subscriptions.get("a").get("x/+"));
		assertEquals(0, r.subscriptions.get("a").get("y/#"));
		assertEquals(2, r.subscriptions.get("a").size());
	}

	@ParameterizedTest
	@ValueSource(strings = { "memory", "local" })
	void aQueuedReferenceKeepsItsRetainFlagAndAScanGivesDisconnectTimes(String kind) throws Exception {
		FileSource root = newRoot(kind);
		MqttStore s = openStore(root, true);
		s.createSession("a", false);
		s.createSession("b", false);
		StoredMessage m = s.putMessage("t", 2, true, bytes(3, 1));
		s.queue("a", m.getId(), 1, true);
		s.queue("a", m.getId() + 1000, 2, false);
		s.updateReference("a", m.getId(), ReferenceState.SENT, 9);
		s.endPublish(m.getId());
		s.markDisconnected("a", 12345L);
		s.close();
		open.remove(s);
		MqttStore again = new MqttStore(root, true);
		MqttStore.ScanResult r = again.open();
		open.add(again);
		assertEquals(12345L, r.disconnectedAt.get("a"));
		assertEquals(0L, r.disconnectedAt.get("b"), "0: it was connected when the store was closed");
		QueuedReference q = again.loadSession("a").getQueue().get(m.getId());
		assertTrue(q.isRetain());
		assertEquals(1, q.getQos());
		assertEquals(ReferenceState.SENT, q.getState());
		assertEquals(9, q.getPacketId());
		assertFalse(again.loadSession("a").getQueue().get(m.getId() + 1000).isRetain());
	}

	@ParameterizedTest
	@ValueSource(strings = { "memory", "local" })
	void retainedMessages(String kind) throws Exception {
		FileSource root = newRoot(kind);
		MqttStore s = openStore(root, true);
		StoredMessage first = s.putMessage("r/1", 1, true, bytes(3, 1));
		s.setRetained("r/1", first.getId());
		s.endPublish(first.getId());
		assertTrue(messageFileExists(root, first.getId()));
		StoredMessage second = s.putMessage("r/1", 1, true, bytes(3, 2));
		s.setRetained("r/1", second.getId());
		s.endPublish(second.getId());
		assertFalse(messageFileExists(root, first.getId()), "replaced");
		StoredMessage other = s.putMessage("r/2", 0, true, bytes(3, 3));
		s.setRetained("r/2", other.getId());
		s.endPublish(other.getId());

		MqttStore again = reopen(s, root);
		assertEquals(2, again.getRetained().size());
		assertEquals(Long.valueOf(second.getId()), again.getRetained().get("r/1"));
		assertEquals(Long.valueOf(other.getId()), again.getRetained().get("r/2"));
		assertArrayEquals(bytes(3, 2), again.readMessage(second.getId()).getPayload());

		again.clearRetained("r/1");
		again.clearRetained("r/1");
		again.clearRetained("never");
		assertFalse(messageFileExists(root, second.getId()));
		assertEquals(1, again.getRetained().size());
		assertThrows(IllegalArgumentException.class, () -> again.setRetained("r/+", 1));
	}

	@ParameterizedTest
	@ValueSource(strings = { "memory", "local" })
	void aRetainedMessageAlsoQueuedLivesUntilBothGo(String kind) throws Exception {
		FileSource root = newRoot(kind);
		MqttStore s = openStore(root, true);
		s.createSession("a", false);
		StoredMessage m = s.putMessage("r", 1, true, bytes(2, 5));
		s.setRetained("r", m.getId());
		s.queue("a", m.getId(), 1);
		s.endPublish(m.getId());
		s.release("a", m.getId());
		assertTrue(messageFileExists(root, m.getId()));
		s.clearRetained("r");
		assertFalse(messageFileExists(root, m.getId()));
	}

	@ParameterizedTest
	@ValueSource(strings = { "memory", "local" })
	void aHalfWrittenLastRecordIsIgnoredAndRepaired(String kind) throws Exception {
		FileSource root = newRoot(kind);
		MqttStore s = openStore(root, true);
		s.createSession("a", false);
		StoredMessage m = s.putMessage("t", 1, false, bytes(4, 1));
		s.queue("a", m.getId(), 1);
		s.endPublish(m.getId());
		s.close();
		open.remove(s);
		// A crash in the middle of the next append: the start of a record
		byte[] good = read(sessionFile(root, "a"));
		byte[] next = StoreFormat.record(StoreFormat.REC_RELEASED, new byte[] { 0, 0, 0, 0, 0, 0, 0, 1 });
		write(sessionFile(root, "a"), Arrays.copyOf(next, next.length - 3), true);
		assertEquals(good.length + next.length - 3, read(sessionFile(root, "a")).length);

		MqttStore again = openStore(root, true);
		StoredSession ss = again.loadSession("a");
		assertEquals(1, ss.getQueue().size());
		assertTrue(read(sessionFile(root, "a")).length < good.length + 20, "rewritten without the cut record");
		// and new records are not lost behind the garbage
		again.release("a", m.getId());
		MqttStore third = reopen(again, root);
		assertEquals(0, third.loadSession("a").getQueue().size());
		assertEquals(0, damagedCount(root));
	}

	@ParameterizedTest
	@ValueSource(strings = { "memory", "local" })
	void damagedFilesAreMovedAside(String kind) throws Exception {
		FileSource root = newRoot(kind);
		MqttStore s = openStore(root, true);
		s.createSession("good", false);
		s.createSession("badheader", false);
		s.createSession("badrecord", false);
		StoredMessage a = s.putMessage("t", 1, false, bytes(20, 1));
		StoredMessage b = s.putMessage("t", 1, false, bytes(20, 2));
		s.queue("good", a.getId(), 1);
		s.queue("badrecord", a.getId(), 1);
		s.queue("badrecord", b.getId(), 1);
		s.endPublish(a.getId());
		s.endPublish(b.getId());
		s.close();
		open.remove(s);

		// the magic number of one session, a record in the middle of another, the payload of a message
		byte[] h = read(sessionFile(root, "badheader"));
		h[0] = 'X';
		write(sessionFile(root, "badheader"), h, false);
		byte[] r = read(sessionFile(root, "badrecord"));
		r[r.length - 20] ^= 0x55;
		write(sessionFile(root, "badrecord"), r, false);
		FileSource bf = root.getChild("messages").getChild(StoreFormat.messageName(b.getId()));
		byte[] bb = read(bf);
		bb[bb.length - 10] ^= 0x55;
		write(bf, bb, false);

		MqttStore again = new MqttStore(root, true);
		MqttStore.ScanResult res = again.open();
		open.add(again);
		assertEquals(2, res.damaged);
		assertEquals(1, res.sessions);
		assertEquals(2, damagedCount(root));
		assertNotNull(again.loadSession("good"));
		assertNull(again.loadSession("badheader"));
		assertNull(again.loadSession("badrecord"));
		// the damaged session's references are gone, so message a (still held by good) lives and b is an orphan
		assertTrue(messageFileExists(root, a.getId()));
		assertFalse(messageFileExists(root, b.getId()));

		// a damaged message file found when it is read
		StoredMessage c = again.putMessage("t", 1, false, bytes(20, 3));
		FileSource cf = root.getChild("messages").getChild(StoreFormat.messageName(c.getId()));
		byte[] cb = read(cf);
		cb[cb.length - 10] ^= 0x55;
		write(cf, cb, false);
		assertNull(again.readMessage(c.getId()));
		assertEquals(3, damagedCount(root));
		assertNull(again.readMessage(Long.MAX_VALUE));
	}

	@ParameterizedTest
	@ValueSource(strings = { "memory", "local" })
	void aNewerVersionStopsTheBroker(String kind) throws Exception {
		FileSource root = newRoot(kind);
		MqttStore s = openStore(root, true);
		s.createSession("a", false);
		s.close();
		open.remove(s);
		byte[] all = read(sessionFile(root, "a"));
		all[4] = 9;
		write(sessionFile(root, "a"), all, false);
		assertThrows(StoreVersionException.class, () -> new MqttStore(root, true).open());
		assertTrue(sessionFile(root, "a").exists(), "not touched");
		assertEquals(0, damagedCount(root));
		assertThrows(StoreVersionException.class, () -> new MqttStore(root, true).open(), "and the lock was released");
	}

	@ParameterizedTest
	@ValueSource(strings = { "memory", "local" })
	void aSessionExpiryAndADelayedWillSurviveARestartAndACompaction(String kind) throws Exception {
		FileSource root = newRoot(kind);
		MqttStore s = openStore(root, false);
		s.createSession("w", false);
		s.setSessionExpiry("w", 5000L);
		StoredMessage will = s.putMessage("will/t", 1, false, bytes(4, 7));
		s.setWill("w", will.getId(), 987654321L);
		s.endPublish(will.getId());
		// a busy log is compacted: the expiry and the will must be written again
		for (int i = 0; i < 300; i++) {
			StoredMessage m = s.putMessage("t", 1, false, bytes(4, 1));
			s.queue("w", m.getId(), 1);
			s.endPublish(m.getId());
			s.release("w", m.getId());
		}
		MqttStore again = reopen(s, root);
		StoredSession ss = again.loadSession("w");
		assertEquals(5000L, ss.getSessionExpiry());
		assertEquals(will.getId(), ss.getWillMessageId());
		assertEquals(987654321L, ss.getWillFireAt());
		assertTrue(messageFileExists(root, will.getId()), "the will message is kept");

		// clearing the will releases the message
		again.clearWill("w");
		assertEquals(0, again.loadSession("w").getWillMessageId());
		assertFalse(messageFileExists(root, will.getId()));
		assertEquals(5000L, again.loadSession("w").getSessionExpiry());
	}

	@ParameterizedTest
	@ValueSource(strings = { "memory", "local" })
	void subscriptionOptionsAndIdentifiersSurviveARestartAndACompaction(String kind) throws Exception {
		FileSource root = newRoot(kind);
		MqttStore s = openStore(root, false);
		s.createSession("o", false);
		s.addSubscription("o", "plain/#", 1);
		StoredSubscription full = new StoredSubscription(2, true, true, 2, 268435455);
		s.addSubscription("o", "opts/+", full);
		s.addSubscription("o", "$share/grp/work/#", new StoredSubscription(1, false, false, 0, 7));
		for (int i = 0; i < 300; i++) {
			StoredMessage m = s.putMessage("t", 1, false, bytes(4, 1));
			s.queue("o", m.getId(), 1);
			s.endPublish(m.getId());
			s.release("o", m.getId());
		}
		MqttStore again = reopen(s, root);
		StoredSession ss = again.loadSession("o");
		assertEquals(StoredSubscription.of(1), ss.getSubscriptionDetails().get("plain/#"));
		assertEquals(full, ss.getSubscriptionDetails().get("opts/+"));
		assertEquals(7, ss.getSubscriptionDetails().get("$share/grp/work/#").getIdentifier());
		assertEquals(Integer.valueOf(2), ss.getSubscriptions().get("opts/+"));
		assertEquals(Arrays.asList("plain/#", "opts/+", "$share/grp/work/#"), new ArrayList<>(ss.getSubscriptionDetails().keySet()));
		// subscribing again replaces the options
		again.addSubscription("o", "opts/+", 0);
		assertEquals(StoredSubscription.of(0), again.loadSession("o").getSubscriptionDetails().get("opts/+"));
	}

	@ParameterizedTest
	@ValueSource(strings = { "memory", "local" })
	void aBusyLogIsCompacted(String kind) throws Exception {
		FileSource root = newRoot(kind);
		MqttStore s = openStore(root, false);
		s.createSession("a", false);
		for (int i = 0; i < 300; i++) {
			StoredMessage m = s.putMessage("t", 1, false, bytes(4, 1));
			s.queue("a", m.getId(), 1);
			s.endPublish(m.getId());
			s.updateReference("a", m.getId(), ReferenceState.SENT, 1 + i);
			s.release("a", m.getId());
		}
		StoredMessage keep = s.putMessage("t", 1, false, bytes(4, 1));
		s.queue("a", keep.getId(), 1);
		s.endPublish(keep.getId());
		long size = sessionFile(root, "a").length();
		assertTrue(size < 2000, "compacted, not " + size + " bytes for 900 records");
		MqttStore again = reopen(s, root);
		assertEquals(Arrays.asList(keep.getId()), new ArrayList<>(again.loadSession("a").getQueue().keySet()));
		assertEquals(1, root.getChild("messages").listFiles().length);
	}

	@ParameterizedTest
	@ValueSource(strings = { "memory", "local" })
	void callsOnAMissingSessionFail(String kind) throws Exception {
		MqttStore s = openStore(newRoot(kind), true);
		assertThrows(IOException.class, () -> s.queue("nobody", 1, 1));
		assertThrows(IOException.class, () -> s.addSubscription("nobody", "a", 0));
		assertThrows(IOException.class, () -> s.markDisconnected("nobody", 1));
		assertThrows(IOException.class, () -> s.releaseInbound("nobody", 1));
		assertThrows(IllegalArgumentException.class, () -> s.putMessage("a/#", 0, false, new byte[0]));
		assertThrows(IllegalArgumentException.class, () -> s.addSubscription("nobody", "a#", 0));
	}

	@ParameterizedTest
	@ValueSource(strings = { "memory", "local" })
	void manyThreadsPublishAndAcknowledge(String kind) throws Exception {
		FileSource root = newRoot(kind);
		MqttStore s = openStore(root, false);
		int clients = 6;
		for (int c = 0; c < clients; c++) {
			s.createSession("c" + c, false);
		}
		ExecutorService pool = Executors.newFixedThreadPool(4);
		try {
			List<Future<?>> done = new ArrayList<>();
			for (int t = 0; t < 4; t++) {
				done.add(pool.submit(() -> {
					for (int i = 0; i < 60; i++) {
						StoredMessage m = s.putMessage("t", 1, false, bytes(50, i));
						for (int c = 0; c < clients; c++) {
							s.queue("c" + c, m.getId(), 1);
						}
						s.endPublish(m.getId());
						for (int c = 0; c < clients; c++) {
							s.release("c" + c, m.getId());
						}
					}
					return null;
				}));
			}
			for (Future<?> f : done) {
				f.get(60, TimeUnit.SECONDS);
			}
		} finally {
			pool.shutdownNow();
			assertTrue(pool.awaitTermination(10, TimeUnit.SECONDS));
		}
		FileSource[] left = root.getChild("messages").listFiles();
		assertEquals(0, left == null ? 0 : left.length, "every message was released");
		for (int c = 0; c < clients; c++) {
			assertEquals(0, s.loadSession("c" + c).getQueue().size());
		}
	}
}
