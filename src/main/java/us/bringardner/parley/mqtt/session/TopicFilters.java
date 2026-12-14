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

/**
 * Does a topic filter match a topic name (MQTT 3.1.1 section 4.7)?
 *
 * @author Tony Bringardner
 */
public final class TopicFilters {

	private TopicFilters() {
	}

	/**
	 * @param filter a valid topic filter
	 * @param topicName a valid topic name
	 * @return true if the filter matches the name; a name that starts with $ is not matched by a filter whose first level is + or #
	 */
	public static boolean matches(String filter, String topicName) {
		String[] f = filter.split("/", -1);
		String[] t = topicName.split("/", -1);
		if (topicName.startsWith("$") && (f[0].equals("+") || f[0].equals("#"))) {
			return false;
		}
		for (int i = 0; i < f.length; i++) {
			if (f[i].equals("#")) {
				return true;
			}
			if (i >= t.length) {
				return false;
			}
			if (!f[i].equals("+") && !f[i].equals(t[i])) {
				return false;
			}
		}
		return f.length == t.length;
	}
}
