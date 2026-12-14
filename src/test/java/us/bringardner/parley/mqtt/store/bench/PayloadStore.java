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
import java.util.Set;

import us.bringardner.parley.files.FileSource;

/**
 * Where message payloads are kept, one copy of each, keyed by message ID (decision 15 of the design).
 * This interface exists only so the benchmark can compare layouts; the product has no store interface
 * (decision 9).
 */
interface PayloadStore {

	void open(FileSource root) throws IOException;

	/** Stores the payload; with sync it is as durable as the FileSource can make it when this returns. */
	void put(long id, byte[] data, boolean sync) throws IOException;

	byte[] read(long id) throws IOException;

	/** The last reference to the payload is gone, so the store may reclaim its space. */
	void release(long id) throws IOException;

	/** Finds every payload the store holds (a startup scan) and rebuilds whatever index the layout keeps. */
	Set<Long> scanIds() throws IOException;

	void close() throws IOException;
}
