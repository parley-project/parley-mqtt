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
package us.bringardner.parley.mqtt;

import us.bringardner.parley.mqtt.packet.MqttProperties;

/**
 * Receives the messages the broker sends a client. It is called on a handler thread, one message at a time, in the order the
 * broker sent them; it must not call a blocking method of the client (those throw IllegalStateException). A QoS 1 or 2 message is
 * acknowledged when this returns; if it throws, the client logs a warning and acknowledges anyway.
 *
 * @author Tony Bringardner
 */
@FunctionalInterface
public interface MqttMessageListener {

	/**
	 * @param topicName the topic the message was published on
	 * @param payload the payload, which the listener may keep
	 * @param qos the QoS it was delivered at
	 * @param retain true if this is a retained message sent because of a new subscription
	 */
	void messageArrived(String topicName, byte[] payload, int qos, boolean retain);

	/**
	 * As above, with the MQTT 5.0 properties the publisher sent (content type, response topic, correlation data, user properties,
	 * and so on); empty for a 3.1.1 connection. A listener that wants them overrides this; the default drops them.
	 */
	default void messageArrived(String topicName, byte[] payload, int qos, boolean retain, MqttProperties properties) {
		messageArrived(topicName, payload, qos, retain);
	}
}
