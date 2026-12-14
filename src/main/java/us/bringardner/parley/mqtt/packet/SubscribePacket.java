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
 * SUBSCRIBE (MQTT 3.1.1, section 3.8)
 *
 * @author Tony Bringardner
 */
public class SubscribePacket extends MqttPacket {

	private final int packetId;
	private final List<Subscription> subscriptions;

	/** @throws IllegalArgumentException if packetId is not 1 to 65535 or there is no subscription (MQTT-3.8.3-3) */
	public SubscribePacket(int packetId, List<Subscription> subscriptions) {
		this(packetId, subscriptions, MqttProperties.EMPTY);
	}

	/** MQTT 5.0: with properties */
	public SubscribePacket(int packetId, List<Subscription> subscriptions, MqttProperties properties) {
		super(MqttPacketType.SUBSCRIBE, 0, properties);
		this.packetId = requirePacketId(packetId);
		if (subscriptions == null || subscriptions.isEmpty()) {
			throw new IllegalArgumentException("A SUBSCRIBE needs at least one topic filter (MQTT-3.8.3-3)");
		}
		this.subscriptions = Collections.unmodifiableList(new ArrayList<>(subscriptions));
	}

	@Override
	public int getPacketId() {
		return packetId;
	}

	/** @return the subscriptions, in the order the client sent them; not modifiable */
	public List<Subscription> getSubscriptions() {
		return subscriptions;
	}

	@Override
	public String toString() {
		return "SUBSCRIBE id=" + packetId + " " + subscriptions;
	}
}
