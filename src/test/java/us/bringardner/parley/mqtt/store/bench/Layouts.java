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

import java.util.Arrays;
import java.util.Collections;
import java.util.List;

/**
 * The candidate layouts of the design doc's section "Candidate store layouts":
 * <ul>
 * <li>A: a file per payload, a rewritten file per session</li>
 * <li>A-sharded: layout A with the payload files spread over subdirectories</li>
 * <li>B: a file per payload, an append-only log per session</li>
 * <li>B-sharded: layout B with the payload files spread over subdirectories</li>
 * <li>C: payloads in segment files, an append-only log per session</li>
 * </ul>
 */
final class Layouts {

	/** Every layout name, in the order a report lists them. */
	static final List<String> ALL = Collections.unmodifiableList(Arrays.asList("A", "A-sharded", "B", "B-sharded", "C"));

	/** The size at which layout C starts a new segment file. */
	static final long DEFAULT_SEGMENT_MAX = 16L * 1024 * 1024;

	private Layouts() {
	}

	static ComposedStore create(String layout, boolean sync) {
		return create(layout, sync, DEFAULT_SEGMENT_MAX);
	}

	static ComposedStore create(String layout, boolean sync, long segmentMax) {
		switch (layout) {
		case "A":
			return new ComposedStore(layout, new FilePayloadStore(false), new RewriteSessionStore(), sync);
		case "A-sharded":
			return new ComposedStore(layout, new FilePayloadStore(true), new RewriteSessionStore(), sync);
		case "B":
			return new ComposedStore(layout, new FilePayloadStore(false), new LogSessionStore(), sync);
		case "B-sharded":
			return new ComposedStore(layout, new FilePayloadStore(true), new LogSessionStore(), sync);
		case "C":
			return new ComposedStore(layout, new SegmentPayloadStore(segmentMax), new LogSessionStore(), sync);
		default:
			throw new IllegalArgumentException("Unknown layout " + layout + "; the layouts are " + ALL);
		}
	}
}
