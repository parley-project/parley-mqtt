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

import java.util.List;

/**
 * What a client must remember to keep the QoS promises across a reconnect: the packet identifiers in use, the QoS 1 and 2
 * messages it sent and the broker has not completed, and the QoS 2 messages it received and the broker has not released. This is
 * the seam for a state that is kept in a store; {@link MemoryClientState} keeps it in memory.
 * <p>
 * An implementation must be safe for several threads.
 *
 * @author Tony Bringardner
 */
public interface ClientState {

	/**
	 * @return a packet identifier, 1 to 65535, no packet in flight uses, the next after the last given
	 * @throws IllegalStateException if all 65535 are in use
	 */
	int reserveId();

	/** Makes an identifier from {@link #reserveId()} free again (a SUBSCRIBE or UNSUBSCRIBE was answered) */
	void releaseId(int packetId);

	/** Makes a message of QoS 1 or 2 with a new packet identifier, which is in use until {@link #complete} */
	OutboundMessage begin(String topicName, byte[] payload, int qos, boolean retain);

	/** @return the message sent under the identifier, or null */
	OutboundMessage get(int packetId);

	/** @return the message sent under the identifier, now forgotten and its identifier free, or null */
	OutboundMessage complete(int packetId);

	/** @return the messages sent and not completed, in the order they were sent */
	List<OutboundMessage> unacknowledged();

	/** @return true if the QoS 2 message with this identifier is new; false for a repeat (DUP) of one not yet released */
	boolean markReceived(int packetId);

	/** The broker sent PUBREL: the identifier may be used again by the broker */
	void release(int packetId);

	/** Forgets everything, as a clean session does
	 * @return the messages that were awaiting completion */
	List<OutboundMessage> clear();
}
