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

import java.io.BufferedInputStream;
import java.io.DataInputStream;
import java.io.EOFException;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.nio.ByteBuffer;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;

import us.bringardner.parley.files.FileSource;

/**
 * Payloads appended to a few large segment files (layout C). Each record is the message ID (8 bytes),
 * the length (4 bytes) and the payload. An index of message ID to segment and offset is held in memory
 * and rebuilt by the startup scan. A segment is deleted once none of its payloads is referenced; a
 * payload that stays referenced keeps its whole segment on disk (there is no compaction here, which is
 * a cost of this layout that the benchmark does not show).
 */
final class SegmentPayloadStore implements PayloadStore {

	private static final int HEADER = 12;
	private static final String PREFIX = "seg-";
	private static final String SUFFIX = ".dat";

	private final long segmentMax;
	private FileSource dir;
	/** Message ID to {segment, offset of the payload, length}. */
	private final Map<Long, long[]> index = new HashMap<>();
	/** Segment number to the number of payloads in it that are still referenced. */
	private final Map<Integer, Integer> live = new HashMap<>();
	/** The segment being appended to; 0 when none is open. */
	private int current;
	private int lastNumber;
	private OutputStream out;
	private long offset;

	SegmentPayloadStore(long segmentMax) {
		this.segmentMax = segmentMax;
	}

	@Override
	public void open(FileSource root) throws IOException {
		dir = Io.dir(root, "segments");
	}

	private FileSource segment(int number) throws IOException {
		return dir.getChild(PREFIX + number + SUFFIX);
	}

	@Override
	public void put(long id, byte[] data, boolean sync) throws IOException {
		long size = HEADER + (long) data.length;
		if (out == null || offset + size > segmentMax) {
			roll();
		}
		out.write(ByteBuffer.allocate(HEADER).putLong(id).putInt(data.length).array());
		out.write(data);
		out.flush();
		Io.syncIf(out, sync);
		index.put(id, new long[] { current, offset + HEADER, data.length });
		live.merge(current, 1, Integer::sum);
		offset += size;
	}

	/** Closes the segment being written and starts the next one. */
	private void roll() throws IOException {
		closeCurrent();
		lastNumber++;
		current = lastNumber;
		offset = 0;
		out = segment(current).getOutputStream(false);
	}

	private void closeCurrent() throws IOException {
		if (out == null) {
			return;
		}
		int finished = current;
		out.close();
		out = null;
		current = 0;
		if (live.getOrDefault(finished, 0) == 0) {
			live.remove(finished);
			segment(finished).delete();
		}
	}

	@Override
	public byte[] read(long id) throws IOException {
		long[] where = index.get(id);
		if (where == null) {
			throw new IOException("No payload " + id);
		}
		try (InputStream in = segment((int) where[0]).getInputStream(where[1])) {
			return in.readNBytes((int) where[2]);
		}
	}

	@Override
	public void release(long id) throws IOException {
		long[] where = index.remove(id);
		if (where == null) {
			return;
		}
		int number = (int) where[0];
		if (live.merge(number, -1, Integer::sum) == 0) {
			live.remove(number);
			if (number != current) {
				segment(number).delete();
			}
		}
	}

	@Override
	public Set<Long> scanIds() throws IOException {
		closeCurrent();
		index.clear();
		live.clear();
		String[] names = dir.list();
		if (names == null) {
			return new HashSet<>();
		}
		Arrays.sort(names);
		for (String name : names) {
			if (name.startsWith(PREFIX) && name.endsWith(SUFFIX)) {
				int number = Integer.parseInt(name.substring(PREFIX.length(), name.length() - SUFFIX.length()));
				lastNumber = Math.max(lastNumber, number);
				scanSegment(number);
			}
		}
		return new HashSet<>(index.keySet());
	}

	private void scanSegment(int number) throws IOException {
		long position = 0;
		try (DataInputStream in = new DataInputStream(new BufferedInputStream(segment(number).getInputStream()))) {
			while (true) {
				long id;
				int length;
				try {
					id = in.readLong();
					length = in.readInt();
				} catch (EOFException e) {
					break;
				}
				byte[] data = in.readNBytes(length);
				if (data.length < length) {
					// A record cut short by a crash: nothing was acknowledged for it
					break;
				}
				index.put(id, new long[] { number, position + HEADER, length });
				live.merge(number, 1, Integer::sum);
				position += HEADER + (long) length;
			}
		}
	}

	@Override
	public void close() throws IOException {
		closeCurrent();
	}
}
