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
 * Told when a client loses its connection or gets it back. Both methods do nothing unless a listener overrides them. They are
 * called on a handler thread.
 *
 * @author Tony Bringardner
 */
public interface MqttConnectionListener {

	/**
	 * The connection ended other than by {@link MqttClient#disconnect()}.
	 *
	 * @param cause why, or null if the broker closed it
	 * @param willReconnect true if the client will try to connect again
	 */
	default void connectionLost(Throwable cause, boolean willReconnect) {
	}

	/**
	 * Automatic reconnect succeeded
	 *
	 * @param sessionPresent the broker still had the client's session
	 */
	default void reconnected(boolean sessionPresent) {
	}
}
