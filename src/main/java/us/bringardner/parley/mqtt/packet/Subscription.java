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
	private final boolean noLocal;
	private final boolean retainAsPublished;
	private final int retainHandling;

	/** @throws IllegalArgumentException if the filter is not valid or qos is not 0, 1 or 2 */
	public Subscription(String topicFilter, int qos) {
		this(topicFilter, qos, false, false, 0);
	}

	/**
	 * MQTT 5.0 subscription options (section 3.8.3.1)
	 *
	 * @param noLocal true to not receive the messages this client published
	 * @param retainAsPublished true to keep the retain flag the publisher set when forwarding
	 * @param retainHandling 0 send retained messages at subscribe, 1 only if the subscription is new, 2 never
	 * @throws IllegalArgumentException if the filter is not valid, qos is not 0 to 2 or retainHandling is not 0 to 2
	 */
	public Subscription(String topicFilter, int qos, boolean noLocal, boolean retainAsPublished, int retainHandling) {
		this.topicFilter = MqttText.requireTopicFilter(topicFilter);
		this.qos = MqttPacket.requireQos(qos);
		if (retainHandling < 0 || retainHandling > 2) {
			throw new IllegalArgumentException("Retain handling is 0, 1 or 2: " + retainHandling);
		}
		this.noLocal = noLocal;
		this.retainAsPublished = retainAsPublished;
		this.retainHandling = retainHandling;
	}

	public boolean isNoLocal() {
		return noLocal;
	}

	public boolean isRetainAsPublished() {
		return retainAsPublished;
	}

	public int getRetainHandling() {
		return retainHandling;
	}

	/** @return true if this has any of the options MQTT 5.0 adds */
	public boolean hasOptions() {
		return noLocal || retainAsPublished || retainHandling != 0;
	}

	public String getTopicFilter() {
		return topicFilter;
	}

	public int getQos() {
		return qos;
	}

	@Override
	public boolean equals(Object o) {
		if (!(o instanceof Subscription)) {
			return false;
		}
		Subscription s = (Subscription) o;
		return s.topicFilter.equals(topicFilter) && s.qos == qos && s.noLocal == noLocal && s.retainAsPublished == retainAsPublished
				&& s.retainHandling == retainHandling;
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
