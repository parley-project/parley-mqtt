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
package us.bringardner.parley.mqtt.packet;

/**
 * The return codes of CONNACK (MQTT 3.1.1, table 3.1)
 *
 * @author Tony Bringardner
 */
public enum ConnectReturnCode {
	ACCEPTED(0),
	UNACCEPTABLE_PROTOCOL_VERSION(1),
	IDENTIFIER_REJECTED(2),
	SERVER_UNAVAILABLE(3),
	BAD_USER_NAME_OR_PASSWORD(4),
	NOT_AUTHORIZED(5);

	private final int code;

	ConnectReturnCode(int code) {
		this.code = code;
	}

	public int getCode() {
		return code;
	}

	/** @return the return code with that number, or null for 6 to 255, which are reserved */
	public static ConnectReturnCode forCode(int code) {
		return code >= 0 && code < values().length ? values()[code] : null;
	}
}
