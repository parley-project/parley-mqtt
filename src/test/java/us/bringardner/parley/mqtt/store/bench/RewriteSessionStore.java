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

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;

import us.bringardner.parley.files.FileSource;

/**
 * Layout A's sessions: one file per client, rewritten whole whenever its queue changes. The new copy is
 * written to a temporary file and renamed over the old one, so a crash leaves either the old or the new
 * queue and never half of one.
 */
final class RewriteSessionStore implements SessionStore {

	private static final String SUFFIX = ".session";
	private static final String TEMP = ".tmp";

	private FileSource dir;
	/** The queues of the sessions this store has touched, as the broker's session objects would hold them. */
	private final Map<String, LinkedHashSet<Long>> live = new HashMap<>();
	private final Map<String, String> names = new HashMap<>();

	@Override
	public void open(FileSource root) throws IOException {
		dir = Io.dir(root, "sessions");
	}

	private String name(String client) {
		return names.computeIfAbsent(client, Io::hashName);
	}

	private LinkedHashSet<Long> session(String client) throws IOException {
		LinkedHashSet<Long> ret = live.get(client);
		if (ret == null) {
			ret = new LinkedHashSet<>(load(client));
			live.put(client, ret);
		}
		return ret;
	}

	@Override
	public void add(String client, long id, boolean sync) throws IOException {
		LinkedHashSet<Long> queue = session(client);
		queue.add(id);
		write(client, queue, sync);
	}

	@Override
	public void remove(String client, long id, boolean sync) throws IOException {
		LinkedHashSet<Long> queue = session(client);
		queue.remove(id);
		write(client, queue, sync);
	}

	private void write(String client, LinkedHashSet<Long> queue, boolean sync) throws IOException {
		ByteArrayOutputStream bytes = new ByteArrayOutputStream(16 + queue.size() * 8);
		try (DataOutputStream out = new DataOutputStream(bytes)) {
			out.writeUTF(client);
			out.writeInt(queue.size());
			for (long id : queue) {
				out.writeLong(id);
			}
		}
		FileSource temp = dir.getChild(name(client) + TEMP);
		Io.write(temp, bytes.toByteArray(), false, sync);
		temp.renameTo(dir.getChild(name(client) + SUFFIX), true);
	}

	@Override
	public List<Long> load(String client) throws IOException {
		FileSource file = dir.getChild(name(client) + SUFFIX);
		if (!file.exists()) {
			return new ArrayList<>();
		}
		return decode(Io.readAll(file)).ids;
	}

	@Override
	public Map<String, List<Long>> scan() throws IOException {
		Map<String, List<Long>> ret = new HashMap<>();
		String[] files = dir.list();
		if (files == null) {
			return ret;
		}
		for (String name : files) {
			if (name.endsWith(TEMP)) {
				// A rewrite that did not finish; the old copy is still in place
				dir.getChild(name).delete();
			} else if (name.endsWith(SUFFIX)) {
				Decoded session = decode(Io.readAll(dir.getChild(name)));
				ret.put(session.client, session.ids);
			}
		}
		return ret;
	}

	private static Decoded decode(byte[] data) throws IOException {
		try (DataInputStream in = new DataInputStream(new ByteArrayInputStream(data))) {
			Decoded ret = new Decoded();
			ret.client = in.readUTF();
			int count = in.readInt();
			ret.ids = new ArrayList<>(count);
			for (int idx = 0; idx < count; idx++) {
				ret.ids.add(in.readLong());
			}
			return ret;
		}
	}

	private static final class Decoded {
		String client;
		List<Long> ids;
	}

	@Override
	public void close() {
		live.clear();
		names.clear();
	}
}
