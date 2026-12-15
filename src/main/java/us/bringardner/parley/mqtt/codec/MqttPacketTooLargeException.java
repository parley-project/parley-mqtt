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
package us.bringardner.parley.mqtt.codec;

/**
 * A packet longer than the receiver accepts (MQTT 5.0 reason code 0x95, packet too large).
 *
 * @author Tony Bringardner
 */
public class MqttPacketTooLargeException extends MqttProtocolException {

	private static final long serialVersionUID = 1L;

	public MqttPacketTooLargeException(String message) {
		super(message);
	}
}
