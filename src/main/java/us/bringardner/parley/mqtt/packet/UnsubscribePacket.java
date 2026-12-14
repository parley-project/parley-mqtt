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

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

/**
 * UNSUBSCRIBE (MQTT 3.1.1, section 3.10)
 *
 * @author Tony Bringardner
 */
public class UnsubscribePacket extends MqttPacket {

	private final int packetId;
	private final List<String> topicFilters;

	/** @throws IllegalArgumentException if packetId is not 1 to 65535, there is no filter (MQTT-3.10.3-2) or one is not valid */
	public UnsubscribePacket(int packetId, List<String> topicFilters) {
		this(packetId, topicFilters, MqttProperties.EMPTY);
	}

	/** MQTT 5.0: with properties */
	public UnsubscribePacket(int packetId, List<String> topicFilters, MqttProperties properties) {
		super(MqttPacketType.UNSUBSCRIBE, 0, properties);
		this.packetId = requirePacketId(packetId);
		if (topicFilters == null || topicFilters.isEmpty()) {
			throw new IllegalArgumentException("An UNSUBSCRIBE needs at least one topic filter (MQTT-3.10.3-2)");
		}
		List<String> copy = new ArrayList<>(topicFilters.size());
		for (String f : topicFilters) {
			copy.add(MqttText.requireTopicFilter(f));
		}
		this.topicFilters = Collections.unmodifiableList(copy);
	}

	@Override
	public int getPacketId() {
		return packetId;
	}

	/** @return the filters, in the order the client sent them; not modifiable */
	public List<String> getTopicFilters() {
		return topicFilters;
	}

	@Override
	public String toString() {
		return "UNSUBSCRIBE id=" + packetId + " " + topicFilters;
	}
}
