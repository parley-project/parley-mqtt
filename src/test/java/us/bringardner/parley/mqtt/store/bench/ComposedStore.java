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

import java.io.IOException;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

import us.bringardner.parley.files.FileSource;

/**
 * A payload store and a session store working together as the broker's store would: a payload is
 * stored once, each subscriber's queue holds a reference to it, and the payload is reclaimed when its
 * last reference is acknowledged (decision 15 of the design). The reference counts are held in memory
 * and rebuilt from the sessions by the startup scan, which also removes payloads nothing refers to.
 */
final class ComposedStore implements AutoCloseable {

	/** What a startup scan found. */
	static final class Scan {
		final int sessions;
		final int references;
		final int payloads;
		final int orphans;

		Scan(int sessions, int references, int payloads, int orphans) {
			this.sessions = sessions;
			this.references = references;
			this.payloads = payloads;
			this.orphans = orphans;
		}
	}

	private final String name;
	private final PayloadStore payloads;
	private final SessionStore sessions;
	private final boolean sync;
	private final Map<Long, Integer> refs = new HashMap<>();

	ComposedStore(String name, PayloadStore payloads, SessionStore sessions, boolean sync) {
		this.name = name;
		this.payloads = payloads;
		this.sessions = sessions;
		this.sync = sync;
	}

	String name() {
		return name;
	}

	void open(FileSource root) throws IOException {
		payloads.open(root);
		sessions.open(root);
	}

	/**
	 * A message arrives: the payload is stored, then a reference is queued for each subscriber. Each
	 * write is made durable before the next, as the acknowledgment to the publisher requires.
	 */
	void publish(long id, byte[] data, List<String> clients) throws IOException {
		payloads.put(id, data, sync);
		for (String client : clients) {
			sessions.add(client, id, sync);
			refs.merge(id, 1, Integer::sum);
		}
	}

	/** A subscriber is sent the message and acknowledges it: its reference goes, and the payload with the last one. */
	byte[] deliver(String client, long id) throws IOException {
		byte[] data = payloads.read(id);
		sessions.remove(client, id, sync);
		if (refs.merge(id, -1, Integer::sum) == 0) {
			refs.remove(id);
			payloads.release(id);
		}
		return data;
	}

	/** A client connects: its queue is read back from the store. */
	List<Long> load(String client) throws IOException {
		return sessions.load(client);
	}

	/** The broker starts: every session is read, the counts rebuilt and the orphaned payloads removed. */
	Scan scan() throws IOException {
		refs.clear();
		Map<String, List<Long>> all = sessions.scan();
		int references = 0;
		for (List<Long> queue : all.values()) {
			for (long id : queue) {
				refs.merge(id, 1, Integer::sum);
				references++;
			}
		}
		Set<Long> found = payloads.scanIds();
		int orphans = 0;
		for (long id : found) {
			if (!refs.containsKey(id)) {
				payloads.release(id);
				orphans++;
			}
		}
		return new Scan(all.size(), references, found.size() - orphans, orphans);
	}

	@Override
	public void close() throws IOException {
		try {
			payloads.close();
		} finally {
			sessions.close();
		}
	}
}
