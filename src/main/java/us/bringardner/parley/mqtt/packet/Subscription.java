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

/**
 * A topic filter and the maximum QoS requested for it, one entry of a SUBSCRIBE
 *
 * @author Tony Bringardner
 */
public class Subscription {

	private final String topicFilter;
	private final int qos;

	/** @throws IllegalArgumentException if the filter is not valid or qos is not 0, 1 or 2 */
	public Subscription(String topicFilter, int qos) {
		this.topicFilter = MqttText.requireTopicFilter(topicFilter);
		this.qos = MqttPacket.requireQos(qos);
	}

	public String getTopicFilter() {
		return topicFilter;
	}

	public int getQos() {
		return qos;
	}

	@Override
	public boolean equals(Object o) {
		return o instanceof Subscription && ((Subscription) o).topicFilter.equals(topicFilter) && ((Subscription) o).qos == qos;
	}

	@Override
	public int hashCode() {
		return topicFilter.hashCode() * 31 + qos;
	}

	@Override
	public String toString() {
		return topicFilter + " (QoS " + qos + ")";
	}
}
