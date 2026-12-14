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

import java.io.IOException;
import java.nio.ByteBuffer;

import us.bringardner.parley.mqtt.packet.MqttPacketType;
import us.bringardner.parley.net.nio.IFrameDecoder;

/**
 * Cuts the input of an MQTT connection into packets for NioServer: a fixed header (one byte, then
 * the remaining length in one to four bytes) followed by that many bytes. Each frame is a whole
 * packet, fixed header included, for MqttDecoder.
 * <p>
 * A packet whose remaining length is over the maximum is refused as soon as its length is known,
 * before any of it is buffered, so one connection can't use up the memory of the broker. A first
 * byte with a reserved packet type is refused at once too.
 *
 * @author Tony Bringardner
 */
public class MqttFrameDecoder implements IFrameDecoder {

	/** The longest packet (remaining length, in bytes) accepted by default: 1 MB */
	public static final int DEFAULT_MAX_PACKET_SIZE = 1024 * 1024;

	private final int maxPacketSize;

	public MqttFrameDecoder() {
		this(DEFAULT_MAX_PACKET_SIZE);
	}

	/**
	 * @param maxPacketSize the largest remaining length accepted, in bytes; the specification
	 * allows up to 268,435,455
	 */
	public MqttFrameDecoder(int maxPacketSize) {
		if (maxPacketSize < 0 || maxPacketSize > Wire.MAX_REMAINING_LENGTH) {
			throw new IllegalArgumentException("The maximum packet size " + maxPacketSize + " is not 0 to " + Wire.MAX_REMAINING_LENGTH);
		}
		this.maxPacketSize = maxPacketSize;
	}

	public int getMaxPacketSize() {
		return maxPacketSize;
	}

	/**
	 * @return one whole packet, or null when the input doesn't hold one yet (nothing is consumed)
	 * @throws MqttProtocolException if the packet type is reserved, the remaining length is longer
	 * than four bytes, or the packet is over the maximum size
	 */
	@Override
	public ByteBuffer decode(ByteBuffer in) throws IOException {
		int pos = in.position();
		int end = in.limit();
		if (pos >= end) {
			return null;
		}
		int first = in.get(pos) & 0xff;
		if (MqttPacketType.forCode(first >> 4) == null) {
			throw new MqttProtocolException("Packet type " + (first >> 4) + " is reserved (MQTT-2.2.1)");
		}
		long length = 0;
		int lengthBytes = 0;
		int shift = 0;
		while (true) {
			if (pos + 1 + lengthBytes >= end) {
				return null;
			}
			int b = in.get(pos + 1 + lengthBytes) & 0xff;
			lengthBytes++;
			length |= (long) (b & 0x7f) << shift;
			if ((b & 0x80) == 0) {
				break;
			}
			if (lengthBytes == 4) {
				throw new MqttProtocolException("The remaining length is longer than four bytes");
			}
			shift += 7;
		}
		if (length > maxPacketSize) {
			throw new MqttProtocolException("The packet length " + length + " is over the maximum " + maxPacketSize);
		}
		int total = 1 + lengthBytes + (int) length;
		if (in.remaining() < total) {
			return null;
		}
		return IFrameDecoder.copy(in, total);
	}
}
