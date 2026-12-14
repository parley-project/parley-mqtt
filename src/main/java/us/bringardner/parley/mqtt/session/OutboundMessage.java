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

import java.util.concurrent.CompletableFuture;

import us.bringardner.parley.mqtt.packet.MqttProperties;

/**
 * A QoS 1 or 2 message a client has sent and not had completed: PUBACK for QoS 1, PUBCOMP for QoS 2. The completion is not part
 * of what a state keeps across a restart; a state that writes to a store gives a message read back from it a new, unobserved one.
 *
 * @author Tony Bringardner
 */
public class OutboundMessage {

	private final int packetId;
	private final String topicName;
	private final byte[] payload;
	private final int qos;
	private final boolean retain;
	private final CompletableFuture<Void> completion = new CompletableFuture<>();
	private volatile boolean pubrelSent;
	private volatile MqttProperties properties = MqttProperties.EMPTY;

	public OutboundMessage(int packetId, String topicName, byte[] payload, int qos, boolean retain) {
		this.packetId = packetId;
		this.topicName = topicName;
		this.payload = payload;
		this.qos = qos;
		this.retain = retain;
	}

	public int getPacketId() {
		return packetId;
	}

	public String getTopicName() {
		return topicName;
	}

	public byte[] getPayload() {
		return payload;
	}

	public int getQos() {
		return qos;
	}

	public boolean isRetain() {
		return retain;
	}

	/** @return the MQTT 5.0 properties sent with the message, so a resend carries them too; empty for none */
	public MqttProperties getProperties() {
		return properties;
	}

	public void setProperties(MqttProperties properties) {
		this.properties = properties == null ? MqttProperties.EMPTY : properties;
	}

	/** @return completes when the broker has acknowledged the message (PUBACK, or PUBCOMP for QoS 2) */
	public CompletableFuture<Void> getCompletion() {
		return completion;
	}

	/** @return true once PUBREL was sent, so only PUBCOMP is awaited and a resend is PUBREL, not PUBLISH */
	public boolean isPubrelSent() {
		return pubrelSent;
	}

	public void setPubrelSent(boolean pubrelSent) {
		this.pubrelSent = pubrelSent;
	}

	@Override
	public String toString() {
		return "message id=" + packetId + " QoS " + qos + " on " + topicName + (pubrelSent ? " (PUBREL sent)" : "");
	}
}
