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
package us.bringardner.parley.mqtt.session;

import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * The retained messages by topic: topic name to the ID of the stored message. A new subscription finds its retained messages by
 * testing every topic against its filter, which costs time in proportion to the number of retained topics; this class is
 * separate so a topic tree can take its place if that is ever too slow.
 *
 * @author Tony Bringardner
 */
public class RetainedIndex {

	private final Map<String, Long> topics = new ConcurrentHashMap<>();

	/** Replaces everything with what the store holds */
	public void load(Map<String, Long> retained) {
		topics.clear();
		topics.putAll(retained);
	}

	public void set(String topicName, long messageId) {
		topics.put(topicName, messageId);
	}

	public void clear(String topicName) {
		topics.remove(topicName);
	}

	public int size() {
		return topics.size();
	}

	/** @return topic name to message ID for the retained topics the filter matches; a new map the caller may change */
	public Map<String, Long> match(String topicFilter) {
		Map<String, Long> ret = new HashMap<>();
		for (Map.Entry<String, Long> e : topics.entrySet()) {
			if (TopicFilters.matches(topicFilter, e.getKey())) {
				ret.put(e.getKey(), e.getValue());
			}
		}
		return ret;
	}
}
