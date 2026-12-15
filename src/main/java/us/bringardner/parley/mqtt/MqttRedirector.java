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

/**
 * Decides whether a MQTT 5.0 client that is connecting is sent to another server (reason codes 0x9C, use another server, and
 * 0x9D, server moved). The broker has no policy of its own: with no redirector set it serves every client. An application sets
 * one when it knows more, for example that this node is being retired or is full.
 *
 * @author Tony Bringardner
 */
public interface MqttRedirector {

	/** Where a client is sent */
	final class Redirect {
		private final String serverReference;
		private final boolean permanent;

		/**
		 * @param serverReference the new server, as the client is to use it: host, host:port, or a list the client may choose from (MQTT 5.0, 4.13)
		 * @param permanent true for "server moved" (0x9D), false for "use another server" (0x9C)
		 */
		public Redirect(String serverReference, boolean permanent) {
			if (serverReference == null || serverReference.isEmpty()) {
				throw new IllegalArgumentException("A redirect needs a server reference");
			}
			this.serverReference = serverReference;
			this.permanent = permanent;
		}

		public String getServerReference() {
			return serverReference;
		}

		public boolean isPermanent() {
			return permanent;
		}
	}

	/**
	 * Called after the client is authenticated, before its session is made, for MQTT 5.0 clients only (a 3.1.1 client can't be told).
	 *
	 * @param clientId the client ID, the one the broker assigned if the client sent none
	 * @param userName the authenticated user name, or null for an anonymous client
	 * @return where to send the client, or null to serve it here
	 */
	Redirect redirect(String clientId, String userName);
}
