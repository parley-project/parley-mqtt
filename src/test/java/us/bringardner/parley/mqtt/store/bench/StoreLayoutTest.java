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
package us.bringardner.parley.mqtt.store.bench;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import us.bringardner.parley.files.FileSource;
import us.bringardner.parley.files.fileproxy.FileProxyFactory;
import us.bringardner.parley.files.memory.MemoryFileSourceFactory;

/**
 * Every candidate layout must behave the same way, or its timings mean nothing: payloads kept until the
 * last subscriber acknowledges them, queues that come back from the store, and a startup scan that
 * rebuilds the counts and removes what nothing refers to.
 */
class StoreLayoutTest {

	/** Small, so layout C starts several segments. */
	private static final long SEGMENT_MAX = 4096;

	private final List<FileSource> toDelete = new ArrayList<>();

	@AfterEach
	void cleanUp() throws IOException {
		for (FileSource file : toDelete) {
			Io.deleteTree(file);
		}
		toDelete.clear();
	}

	@ParameterizedTest
	@ValueSource(strings = { "A", "A-sharded", "B", "B-sharded", "C" })
	void memoryFileSource(String layout) throws IOException {
		FileSource root = new MemoryFileSourceFactory().createFileSource("/store-" + layout + "-" + System.nanoTime());
		root.mkdirs();
		toDelete.add(root);
		exercise(layout, root, false);
	}

	@ParameterizedTest
	@ValueSource(strings = { "A", "A-sharded", "B", "B-sharded", "C" })
	void localFileSourceWithSync(String layout) throws IOException {
		FileSource root = new FileProxyFactory().createTempDirectory("mqttstore");
		toDelete.add(root);
		exercise(layout, root, true);
	}

	@ParameterizedTest
	@ValueSource(strings = { "A", "A-sharded", "B", "B-sharded", "C" })
	void jdbcFileSource(String layout) throws IOException {
		FileSource root = JdbcSupport.connect(null);
		root.mkdirs();
		toDelete.add(root);
		exercise(layout, root, true);
	}

	@ParameterizedTest
	@ValueSource(strings = { "A", "A-sharded", "B", "B-sharded", "C" })
	void sftpFileSource(String layout) throws IOException {
		FileSource root = SftpSupport.connect();
		root.mkdirs();
		toDelete.add(root);
		exercise(layout, root, true);
	}

	private static byte[] payload(int id) {
		byte[] ret = new byte[1500];
		Arrays.fill(ret, (byte) id);
		return ret;
	}

	private static void exercise(String layout, FileSource root, boolean sync) throws IOException {
		// Four messages: 1 and 4 go to both clients, 2 to a, 3 to b
		try (ComposedStore store = Layouts.create(layout, sync, SEGMENT_MAX)) {
			store.open(root);
			store.publish(1, payload(1), Arrays.asList("a", "b"));
			store.publish(2, payload(2), Arrays.asList("a"));
			store.publish(3, payload(3), Arrays.asList("b"));
			store.publish(4, payload(4), Arrays.asList("a", "b"));
			assertEquals(Arrays.asList(1L, 2L, 4L), store.load("a"));
			assertEquals(Arrays.asList(1L, 3L, 4L), store.load("b"));
			assertEquals(Collections.emptyList(), store.load("nobody"));

			// b still holds message 1 after a acknowledges it, so the payload must still be readable
			assertArrayEquals(payload(1), store.deliver("a", 1));
			assertArrayEquals(payload(1), store.deliver("b", 1));
			assertEquals(Arrays.asList(2L, 4L), store.load("a"));
			assertEquals(Arrays.asList(3L, 4L), store.load("b"));
		}

		// A new store over the same files rebuilds what it needs
		try (ComposedStore store = Layouts.create(layout, sync, SEGMENT_MAX)) {
			store.open(root);
			ComposedStore.Scan scan = store.scan();
			assertEquals(2, scan.sessions);
			assertEquals(4, scan.references);
			assertEquals(3, scan.payloads);
			// Layout C cannot delete one payload from a segment that still holds live ones, so message 1,
			// acknowledged above, is still in its segment and the scan finds it with no reference
			assertEquals("C".equals(layout) ? 1 : 0, scan.orphans);
			assertArrayEquals(payload(4), store.deliver("a", 4));
			assertArrayEquals(payload(2), store.deliver("a", 2));
			assertArrayEquals(payload(3), store.deliver("b", 3));
			assertArrayEquals(payload(4), store.deliver("b", 4));
		}

		try (ComposedStore store = Layouts.create(layout, sync, SEGMENT_MAX)) {
			store.open(root);
			ComposedStore.Scan scan = store.scan();
			assertEquals(0, scan.references);
			assertEquals(0, scan.payloads);
			assertEquals(0, scan.orphans);
			// A payload that was stored but never queued (a crash between the two writes)
			store.publish(9, payload(9), Collections.<String>emptyList());
		}

		try (ComposedStore store = Layouts.create(layout, sync, SEGMENT_MAX)) {
			store.open(root);
			ComposedStore.Scan scan = store.scan();
			assertEquals(1, scan.orphans);
			assertEquals(0, scan.payloads);
		}

		try (ComposedStore store = Layouts.create(layout, sync, SEGMENT_MAX)) {
			store.open(root);
			assertEquals(0, store.scan().orphans);
		}
	}

	@ParameterizedTest
	@ValueSource(strings = { "B", "C" })
	void logIsCompactedAndStillReadsBack(String layout) throws IOException {
		FileSource root = new MemoryFileSourceFactory().createFileSource("/compact-" + layout + "-" + System.nanoTime());
		root.mkdirs();
		toDelete.add(root);
		// Far more adds and removes than live references, so the log is rewritten several times
		try (ComposedStore store = Layouts.create(layout, false, SEGMENT_MAX)) {
			store.open(root);
			byte[] data = new byte[10];
			for (long id = 0; id < 300; id++) {
				store.publish(id, data, Arrays.asList("c"));
				if (id % 10 != 0) {
					store.deliver("c", id);
				}
			}
			List<Long> expected = new ArrayList<>();
			for (long id = 0; id < 300; id += 10) {
				expected.add(id);
			}
			assertEquals(expected, store.load("c"));
		}
		try (ComposedStore store = Layouts.create(layout, false, SEGMENT_MAX)) {
			store.open(root);
			ComposedStore.Scan scan = store.scan();
			assertEquals(30, scan.references);
			assertEquals(30, scan.payloads);
			// The 270 acknowledged payloads are still in the segments that the 30 kept ones hold on to
			assertEquals("C".equals(layout) ? 270 : 0, scan.orphans);
		}
	}
}
