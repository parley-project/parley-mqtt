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
import java.util.List;
import java.util.Map;

import us.bringardner.parley.files.FileSource;

/**
 * Where a session's queue of message references is kept, one place per client ID. Like
 * {@link PayloadStore}, it exists only so the benchmark can compare layouts.
 */
interface SessionStore {

	void open(FileSource root) throws IOException;

	/** Adds a reference to the client's queue. */
	void add(String client, long id, boolean sync) throws IOException;

	/** Takes a reference out of the client's queue (the message was acknowledged). */
	void remove(String client, long id, boolean sync) throws IOException;

	/** Reads the client's queue back from the store, as a connect does. */
	List<Long> load(String client) throws IOException;

	/** Reads every session (a startup scan). */
	Map<String, List<Long>> scan() throws IOException;

	void close() throws IOException;
}
