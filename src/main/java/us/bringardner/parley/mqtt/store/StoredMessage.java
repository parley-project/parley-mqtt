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
 * A published message as the store keeps it: one copy, shared by every session that holds a
 * reference to it. The payload array is kept as given, not copied.
 *
 * @author Tony Bringardner
 */
public class StoredMessage {

	private final long id;
	private final String topicName;
	private final int qos;
	private final boolean retain;
	private final long publishedAt;
	private final byte[] payload;

	public StoredMessage(long id, String topicName, int qos, boolean retain, long publishedAt, byte[] payload) {
		this.id = id;
		this.topicName = topicName;
		this.qos = qos;
		this.retain = retain;
		this.publishedAt = publishedAt;
		this.payload = payload;
	}

	public long getId() {
		return id;
	}

	public String getTopicName() {
		return topicName;
	}

	/** @return the QoS the publisher used */
	public int getQos() {
		return qos;
	}

	public boolean isRetain() {
		return retain;
	}

	/** @return wall-clock milliseconds */
	public long getPublishedAt() {
		return publishedAt;
	}

	public byte[] getPayload() {
		return payload;
	}

	@Override
	public String toString() {
		return "message " + id + " " + topicName + " QoS " + qos + (retain ? " retain" : "") + " " + payload.length + " bytes";
	}
}
