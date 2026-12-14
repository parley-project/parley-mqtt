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

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

/**
 * SUBACK (MQTT 3.1.1, section 3.9): one return code for each filter of the SUBSCRIBE, in the
 * same order: the maximum QoS granted, 0 to 2, or {@link #FAILURE}
 *
 * @author Tony Bringardner
 */
public class SubAckPacket extends MqttPacket {

	/** The return code of a subscription that was refused */
	public static final int FAILURE = 0x80;

	private final int packetId;
	private final List<Integer> returnCodes;

	/** @throws IllegalArgumentException if packetId is not 1 to 65535, there is no code, or a code is not 0, 1, 2 or 0x80 */
	public SubAckPacket(int packetId, List<Integer> returnCodes) {
		this(packetId, returnCodes, MqttProperties.EMPTY);
	}

	/**
	 * MQTT 5.0: with properties; the codes may be any reason code a SUBACK may have
	 *
	 * @throws IllegalArgumentException as above, or if a code is not one a SUBACK may have
	 */
	public SubAckPacket(int packetId, List<Integer> returnCodes, MqttProperties properties) {
		super(MqttPacketType.SUBACK, 0, properties);
		this.packetId = requirePacketId(packetId);
		if (returnCodes == null || returnCodes.isEmpty()) {
			throw new IllegalArgumentException("A SUBACK needs at least one return code");
		}
		for (Integer code : returnCodes) {
			if (code == null || !(code >= 0 && code <= 2 || ReasonCode.isAllowed(code, MqttPacketType.SUBACK))) {
				throw new IllegalArgumentException("SUBACK return code " + code + " is not 0, 1, 2 or a failure code");
			}
		}
		this.returnCodes = Collections.unmodifiableList(new ArrayList<>(returnCodes));
	}

	@Override
	public int getPacketId() {
		return packetId;
	}

	/** @return the return codes; not modifiable */
	public List<Integer> getReturnCodes() {
		return returnCodes;
	}

	@Override
	public String toString() {
		return "SUBACK id=" + packetId + " " + returnCodes;
	}
}
