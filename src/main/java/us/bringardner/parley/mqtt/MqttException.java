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

import java.io.IOException;

import us.bringardner.parley.mqtt.packet.ReasonCode;

/**
 * A failure the broker reported with an MQTT 5.0 reason code: a refused connection, a refused publish, or a disconnect.
 *
 * @author Tony Bringardner
 */
public class MqttException extends IOException {

	private static final long serialVersionUID = 1L;

	private final int reasonCode;
	private final String reasonString;

	/**
	 * @param reasonCode the reason code the broker sent
	 * @param reasonString the Reason String property the broker sent, or null
	 */
	public MqttException(String message, int reasonCode, String reasonString) {
		super(message + ": " + describe(reasonCode) + (reasonString == null ? "" : " (" + reasonString + ")"));
		this.reasonCode = reasonCode;
		this.reasonString = reasonString;
	}

	private static String describe(int code) {
		ReasonCode rc = ReasonCode.forCode(code);
		return rc == null ? "reason 0x" + Integer.toHexString(code) : rc + " (0x" + Integer.toHexString(code) + ")";
	}

	/** @return the MQTT 5.0 reason code, 0x80 or more for a failure */
	public int getReasonCode() {
		return reasonCode;
	}

	/** @return the text the broker gave with the code, or null */
	public String getReasonString() {
		return reasonString;
	}
}
