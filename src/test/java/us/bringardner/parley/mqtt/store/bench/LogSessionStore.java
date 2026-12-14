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
import java.io.EOFException;
import java.io.IOException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;

import us.bringardner.parley.files.FileSource;

/**
 * Layouts B and C's sessions: one append-only log per client. The log starts with the client ID, then
 * each change is a record of 9 bytes (add or remove, and the message ID). A change is one append. When
 * the log holds far more records than live references it is rewritten from the live ones, to a
 * temporary file that is renamed over the log. A record cut short by a crash is ignored when the log is
 * read, so a crash costs at most the change that was never acknowledged.
 */
final class LogSessionStore implements SessionStore {

	private static final byte ADD = 1;
	private static final byte REMOVE = 2;
	private static final String SUFFIX = ".log";
	private static final String TEMP = ".tmp";

	private FileSource dir;
	private final Map<String, Log> logs = new HashMap<>();
	private final Map<String, String> names = new HashMap<>();

	/** What this store knows about one client's log. */
	private static class Log {
		final LinkedHashSet<Long> live;
		int records;
		boolean exists;

		Log(LinkedHashSet<Long> live, int records, boolean exists) {
			this.live = live;
			this.records = records;
			this.exists = exists;
		}
	}

	@Override
	public void open(FileSource root) throws IOException {
		dir = Io.dir(root, "sessions");
	}

	private FileSource file(String client) throws IOException {
		return dir.getChild(names.computeIfAbsent(client, Io::hashName) + SUFFIX);
	}

	private Log log(String client) throws IOException {
		Log ret = logs.get(client);
		if (ret == null) {
			FileSource file = file(client);
			if (file.exists()) {
				Log read = replay(Io.readAll(file));
				ret = new Log(read.live, read.records, true);
			} else {
				ret = new Log(new LinkedHashSet<>(), 0, false);
			}
			logs.put(client, ret);
		}
		return ret;
	}

	@Override
	public void add(String client, long id, boolean sync) throws IOException {
		Log log = log(client);
		append(client, log, ADD, id, sync);
		log.live.add(id);
	}

	@Override
	public void remove(String client, long id, boolean sync) throws IOException {
		Log log = log(client);
		append(client, log, REMOVE, id, sync);
		log.live.remove(id);
		if (log.records > 2 * log.live.size() + 64) {
			compact(client, log, sync);
		}
	}

	private void append(String client, Log log, byte op, long id, boolean sync) throws IOException {
		ByteArrayOutputStream bytes = new ByteArrayOutputStream(64);
		try (DataOutputStream out = new DataOutputStream(bytes)) {
			if (!log.exists) {
				out.writeUTF(client);
			}
			out.writeByte(op);
			out.writeLong(id);
		}
		Io.write(file(client), bytes.toByteArray(), true, sync);
		log.exists = true;
		log.records++;
	}

	private void compact(String client, Log log, boolean sync) throws IOException {
		ByteArrayOutputStream bytes = new ByteArrayOutputStream(16 + log.live.size() * 9);
		try (DataOutputStream out = new DataOutputStream(bytes)) {
			out.writeUTF(client);
			for (long id : log.live) {
				out.writeByte(ADD);
				out.writeLong(id);
			}
		}
		FileSource temp = dir.getChild(names.get(client) + TEMP);
		Io.write(temp, bytes.toByteArray(), false, sync);
		temp.renameTo(file(client), true);
		log.records = log.live.size();
	}

	@Override
	public List<Long> load(String client) throws IOException {
		FileSource file = file(client);
		if (!file.exists()) {
			return new ArrayList<>();
		}
		return new ArrayList<>(replay(Io.readAll(file)).live);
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
				// A compaction that did not finish; the log it was replacing is still in place
				dir.getChild(name).delete();
			} else if (name.endsWith(SUFFIX)) {
				Replayed session = replay(Io.readAll(dir.getChild(name)));
				ret.put(session.client, new ArrayList<>(session.live));
			}
		}
		return ret;
	}

	private static final class Replayed extends Log {
		String client;

		Replayed() {
			super(new LinkedHashSet<>(), 0, true);
		}
	}

	private static Replayed replay(byte[] data) throws IOException {
		Replayed ret = new Replayed();
		try (DataInputStream in = new DataInputStream(new ByteArrayInputStream(data))) {
			ret.client = in.readUTF();
			while (true) {
				byte op;
				long id;
				try {
					op = in.readByte();
					id = in.readLong();
				} catch (EOFException e) {
					break;
				}
				if (op == ADD) {
					ret.live.add(id);
				} else {
					ret.live.remove(id);
				}
				ret.records++;
			}
		}
		return ret;
	}

	@Override
	public void close() {
		logs.clear();
		names.clear();
	}
}
