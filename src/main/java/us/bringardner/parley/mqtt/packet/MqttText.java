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
package us.bringardner.parley.mqtt.packet;

import java.nio.ByteBuffer;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.CharsetEncoder;
import java.nio.charset.CodingErrorAction;
import java.nio.charset.StandardCharsets;

/**
 * The rules for text in MQTT 3.1.1: UTF-8 strings (section 1.5.3) and topic names and filters
 * (section 4.7). Matching a topic name against a filter is not here.
 *
 * @author Tony Bringardner
 */
public class MqttText {

	/** The longest UTF-8 string, in bytes */
	public static final int MAX_STRING_BYTES = 65535;

	private MqttText() {
	}

	/**
	 * @return the UTF-8 bytes of the string
	 * @throws IllegalArgumentException if the string has a null character, is not well formed (an
	 * unpaired surrogate), or is longer than 65535 bytes in UTF-8
	 */
	public static byte[] toBytes(String s) {
		if (s.indexOf('\u0000') >= 0) {
			throw new IllegalArgumentException("An MQTT string must not contain U+0000");
		}
		CharsetEncoder enc = StandardCharsets.UTF_8.newEncoder()
				.onMalformedInput(CodingErrorAction.REPORT)
				.onUnmappableCharacter(CodingErrorAction.REPORT);
		ByteBuffer b;
		try {
			b = enc.encode(java.nio.CharBuffer.wrap(s));
		} catch (CharacterCodingException e) {
			throw new IllegalArgumentException("An MQTT string must be well-formed UTF-8: " + e.getMessage());
		}
		if (b.remaining() > MAX_STRING_BYTES) {
			throw new IllegalArgumentException("An MQTT string is at most " + MAX_STRING_BYTES + " bytes, not " + b.remaining());
		}
		byte[] ret = new byte[b.remaining()];
		b.get(ret);
		return ret;
	}

	/** @return s, when it is a valid MQTT string; the same rules as toBytes */
	public static String requireString(String s) {
		toBytes(s);
		return s;
	}

	/**
	 * @return topicName, when it can be published to: not empty, no wildcards (4.7.1, MQTT-3.3.2-2)
	 * @throws IllegalArgumentException if it can't
	 */
	public static String requireTopicName(String topicName) {
		requireString(topicName);
		if (topicName.isEmpty()) {
			throw new IllegalArgumentException("A topic name must not be empty");
		}
		if (topicName.indexOf('#') >= 0 || topicName.indexOf('+') >= 0) {
			throw new IllegalArgumentException("A topic name must not contain a wildcard: " + topicName);
		}
		return topicName;
	}

	/**
	 * @return filter, when it can be subscribed to: not empty, '#' only alone as the last level,
	 * '+' only alone as a whole level (4.7.1)
	 * @throws IllegalArgumentException if it can't
	 */
	public static String requireTopicFilter(String filter) {
		requireString(filter);
		if (filter.isEmpty()) {
			throw new IllegalArgumentException("A topic filter must not be empty");
		}
		int n = filter.length();
		for (int i = 0; i < n; i++) {
			char c = filter.charAt(i);
			boolean levelStart = i == 0 || filter.charAt(i - 1) == '/';
			boolean levelEnd = i == n - 1 || filter.charAt(i + 1) == '/';
			if (c == '#' && !(levelStart && i == n - 1)) {
				throw new IllegalArgumentException("'#' must be the last level of a topic filter, alone: " + filter);
			}
			if (c == '+' && !(levelStart && levelEnd)) {
				throw new IllegalArgumentException("'+' must be a whole level of a topic filter: " + filter);
			}
		}
		return filter;
	}
}
