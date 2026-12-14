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

import java.io.ByteArrayOutputStream;
import java.nio.ByteBuffer;
import java.util.Arrays;

import us.bringardner.parley.mqtt.packet.MqttProperties;
import us.bringardner.parley.mqtt.packet.PropertyScope;

/**
 * Properties as bytes without the property length, which is how the store keeps the properties of a message.
 *
 * @author Tony Bringardner
 */
public final class PropertyBytes {

	private static final byte[] NONE = new byte[0];

	private PropertyBytes() {
	}

	/** @return the properties as on the wire after the property length; empty for none */
	public static byte[] toBytes(MqttProperties props, PropertyScope scope) {
		if (props == null || props.isEmpty()) {
			return NONE;
		}
		ByteArrayOutputStream out = new ByteArrayOutputStream();
		PropertyCodec.encode(out, props, scope);
		byte[] all = out.toByteArray();
		int skip = 1;
		while ((all[skip - 1] & 0x80) != 0) {
			skip++;
		}
		return Arrays.copyOfRange(all, skip, all.length);
	}

	/** @throws MqttProtocolException if the bytes are not valid properties for the scope */
	public static MqttProperties fromBytes(byte[] bytes, PropertyScope scope) throws MqttProtocolException {
		if (bytes == null || bytes.length == 0) {
			return MqttProperties.EMPTY;
		}
		ByteArrayOutputStream out = new ByteArrayOutputStream(bytes.length + 4);
		Wire.writeVarInt(out, bytes.length);
		out.write(bytes, 0, bytes.length);
		return PropertyCodec.decode(ByteBuffer.wrap(out.toByteArray()), scope);
	}
}
