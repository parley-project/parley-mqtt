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
 * Where a queued message is in its delivery to one subscriber
 *
 * @author Tony Bringardner
 */
public enum ReferenceState {
	/** Waiting to be sent (the subscriber is offline, or the in-flight limit is reached) */
	QUEUED(0),
	/** Sent as a PUBLISH with a packet identifier; QoS 1 waits for PUBACK, QoS 2 for PUBREC */
	SENT(1),
	/** QoS 2 only: PUBREC arrived and PUBREL was sent; waits for PUBCOMP */
	PUBREL_SENT(2);

	private final int code;

	ReferenceState(int code) {
		this.code = code;
	}

	int getCode() {
		return code;
	}

	static ReferenceState forCode(int code) {
		return code >= 0 && code < values().length ? values()[code] : null;
	}
}
