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

import java.io.IOException;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * One connected client, as the broker sees it: its client ID, whether its session ends at
 * disconnect, the QoS 2 messages it published that wait for PUBREL, and the link to write to it.
 * The link is an interface so the broker can be tested without sockets.
 *
 * @author Tony Bringardner
 */
public class ClientSession {

	/** How the broker writes to a client */
	public interface Link {
		/** Queues bytes to be sent; the link does not keep the array */
		void send(byte[] data) throws IOException;

		/** @return bytes queued and not yet sent, to stop sending to a client that is slow to read */
		long getPendingBytes();

		/** Closes the connection */
		void close();
	}

	private final String clientId;
	private final boolean cleanSession;
	private final Link link;
	private final long maxPendingBytes;
	// packet identifier to message ID, QoS 2 messages published by the client, not yet released
	private final Map<Integer, Long> inbound = new ConcurrentHashMap<>();
	private volatile boolean takenOver;

	/**
	 * @param maxPendingBytes a QoS 0 message is not sent to the client while more than this many bytes
	 * wait to be written to it
	 */
	public ClientSession(String clientId, boolean cleanSession, Link link, long maxPendingBytes) {
		this.clientId = clientId;
		this.cleanSession = cleanSession;
		this.link = link;
		this.maxPendingBytes = maxPendingBytes;
	}

	public String getClientId() {
		return clientId;
	}

	public boolean isCleanSession() {
		return cleanSession;
	}

	/** @return packet identifier to message ID; the broker and the connection's handler change it */
	public Map<Integer, Long> getInbound() {
		return inbound;
	}

	/** @return true once another connection has used this client ID */
	public boolean isTakenOver() {
		return takenOver;
	}

	/** Marks this session as replaced by a newer connection with the same client ID */
	public void takeOver() {
		takenOver = true;
	}

	/** Writes to the client */
	public void send(byte[] data) throws IOException {
		link.send(data);
	}

	/**
	 * Writes a message the client may do without (QoS 0)
	 *
	 * @return false if the client was too slow to read and the message was left out
	 */
	public boolean sendOptional(byte[] data) throws IOException {
		if (link.getPendingBytes() > maxPendingBytes) {
			return false;
		}
		link.send(data);
		return true;
	}

	/** Closes the connection */
	public void close() {
		link.close();
	}

	@Override
	public String toString() {
		return "client " + clientId;
	}
}
