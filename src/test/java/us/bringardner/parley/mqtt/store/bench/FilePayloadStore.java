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
import java.util.HashSet;
import java.util.Set;

import us.bringardner.parley.files.FileSource;

/**
 * One file per payload (layouts A and B). With sharding the files are spread over 256 subdirectories
 * by the low byte of the message ID, so no single directory holds them all.
 */
final class FilePayloadStore implements PayloadStore {

	private static final String SUFFIX = ".msg";

	private final boolean sharded;
	private FileSource dir;
	private final Set<Integer> madeShards = new HashSet<>();

	FilePayloadStore(boolean sharded) {
		this.sharded = sharded;
	}

	@Override
	public void open(FileSource root) throws IOException {
		dir = Io.dir(root, "payloads");
	}

	private FileSource fileFor(long id, boolean create) throws IOException {
		if (!sharded) {
			return dir.getChild(id + SUFFIX);
		}
		int shard = (int) (id & 0xff);
		FileSource shardDir = dir.getChild(String.format("%02x", shard));
		if (create && madeShards.add(shard) && !shardDir.exists()) {
			shardDir.mkdirs();
		}
		return shardDir.getChild(id + SUFFIX);
	}

	@Override
	public void put(long id, byte[] data, boolean sync) throws IOException {
		// No temporary file: nothing refers to the payload until a session queues it, so a half-written
		// file after a crash is an orphan that the startup scan removes
		Io.write(fileFor(id, true), data, false, sync);
	}

	@Override
	public byte[] read(long id) throws IOException {
		return Io.readAll(fileFor(id, false));
	}

	@Override
	public void release(long id) throws IOException {
		fileFor(id, false).delete();
	}

	@Override
	public Set<Long> scanIds() throws IOException {
		Set<Long> ret = new HashSet<>();
		if (sharded) {
			String[] shards = dir.list();
			if (shards != null) {
				for (String shard : shards) {
					collect(dir.getChild(shard), ret);
				}
			}
		} else {
			collect(dir, ret);
		}
		return ret;
	}

	private static void collect(FileSource directory, Set<Long> into) throws IOException {
		String[] names = directory.list();
		if (names == null) {
			return;
		}
		for (String name : names) {
			if (name.endsWith(SUFFIX)) {
				into.add(Long.parseLong(name.substring(0, name.length() - SUFFIX.length())));
			}
		}
	}

	@Override
	public void close() {
		madeShards.clear();
	}
}
