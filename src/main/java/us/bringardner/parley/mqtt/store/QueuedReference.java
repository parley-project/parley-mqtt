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
package us.bringardner.parley.mqtt.store;

/**
 * One message in a subscriber's session: which message, the QoS it is delivered at, and how far
 * its delivery has got. Immutable.
 *
 * @author Tony Bringardner
 */
public class QueuedReference {

	private final long messageId;
	private final int qos;
	private final ReferenceState state;
	private final int packetId;

	public QueuedReference(long messageId, int qos, ReferenceState state, int packetId) {
		this.messageId = messageId;
		this.qos = qos;
		this.state = state;
		this.packetId = packetId;
	}

	public long getMessageId() {
		return messageId;
	}

	public int getQos() {
		return qos;
	}

	public ReferenceState getState() {
		return state;
	}

	/** @return the packet identifier of a sent message, 0 while it is queued */
	public int getPacketId() {
		return packetId;
	}

	QueuedReference with(ReferenceState newState, int newPacketId) {
		return new QueuedReference(messageId, qos, newState, newPacketId);
	}

	@Override
	public String toString() {
		return "message " + messageId + " QoS " + qos + " " + state + (packetId > 0 ? " id=" + packetId : "");
	}
}
