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

import java.util.function.LongSupplier;

/**
 * What a broker may be tuned with, besides where it keeps its data. The defaults are the broker's; {@link MqttServer} fills
 * one from its settings when it makes its own broker.
 *
 * @author Tony Bringardner
 */
public class MqttBrokerOptions {

	/** What happens to a message for a client whose queue is full */
	public enum QueueFullPolicy {
		/** the oldest queued message that has not been sent goes (the default) */
		DROP_OLDEST,
		/** the new message is not queued */
		DROP_NEWEST,
		/**
		 * as DROP_NEWEST for a 3.1.1 publisher, which cannot be told; an MQTT 5.0 publisher is told with the reason code
		 * quota exceeded
		 */
		REJECT
	}

	public static final int DEFAULT_MAX_INFLIGHT = 20;
	public static final int DEFAULT_MAX_QUEUED_MESSAGES = 1000;
	public static final QueueFullPolicy DEFAULT_QUEUE_FULL_POLICY = QueueFullPolicy.DROP_OLDEST;
	/** 7 days */
	public static final long DEFAULT_SESSION_EXPIRY = 7L * 24 * 60 * 60 * 1000;
	public static final int DEFAULT_MAX_OFFLINE_SESSIONS = 10000;

	private int maxInflight = DEFAULT_MAX_INFLIGHT;
	private int maxQueuedMessages = DEFAULT_MAX_QUEUED_MESSAGES;
	private QueueFullPolicy queueFullPolicy = DEFAULT_QUEUE_FULL_POLICY;
	private long sessionExpiry = DEFAULT_SESSION_EXPIRY;
	private int maxOfflineSessions = DEFAULT_MAX_OFFLINE_SESSIONS;
	private LongSupplier clock = System::currentTimeMillis;

	/** @return the most QoS 1 and 2 messages sent to a client and not yet acknowledged */
	public int getMaxInflight() {
		return maxInflight;
	}

	/** @param v 1 to 65535 */
	public MqttBrokerOptions setMaxInflight(int v) {
		if (v < 1 || v > 65535) {
			throw new IllegalArgumentException("maxInflight is 1 to 65535: " + v);
		}
		maxInflight = v;
		return this;
	}

	/** @return the most QoS 1 and 2 messages held for one client, sent or not */
	public int getMaxQueuedMessages() {
		return maxQueuedMessages;
	}

	/** @param v 1 or more */
	public MqttBrokerOptions setMaxQueuedMessages(int v) {
		if (v < 1) {
			throw new IllegalArgumentException("maxQueuedMessages is at least 1: " + v);
		}
		maxQueuedMessages = v;
		return this;
	}

	public QueueFullPolicy getQueueFullPolicy() {
		return queueFullPolicy;
	}

	public MqttBrokerOptions setQueueFullPolicy(QueueFullPolicy v) {
		if (v == null) {
			throw new IllegalArgumentException("queueFullPolicy is required");
		}
		queueFullPolicy = v;
		return this;
	}

	/** @return milliseconds a client may stay offline before its session is deleted */
	public long getSessionExpiry() {
		return sessionExpiry;
	}

	/** @param v milliseconds, 1 or more */
	public MqttBrokerOptions setSessionExpiry(long v) {
		if (v < 1) {
			throw new IllegalArgumentException("sessionExpiry is at least 1 millisecond: " + v);
		}
		sessionExpiry = v;
		return this;
	}

	/** @return the most offline sessions kept in memory; the others are read from the store when needed */
	public int getMaxOfflineSessions() {
		return maxOfflineSessions;
	}

	/** @param v 1 or more */
	public MqttBrokerOptions setMaxOfflineSessions(int v) {
		if (v < 1) {
			throw new IllegalArgumentException("maxOfflineSessions is at least 1: " + v);
		}
		maxOfflineSessions = v;
		return this;
	}

	/** @return wall-clock milliseconds, as {@link System#currentTimeMillis()} gives it */
	public LongSupplier getClock() {
		return clock;
	}

	/** @param v the time, in milliseconds; a test gives its own */
	public MqttBrokerOptions setClock(LongSupplier v) {
		if (v == null) {
			throw new IllegalArgumentException("clock is required");
		}
		clock = v;
		return this;
	}
}
