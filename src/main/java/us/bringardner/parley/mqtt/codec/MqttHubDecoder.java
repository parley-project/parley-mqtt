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
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;

import us.bringardner.parley.core.hub.HubDecoder;
import us.bringardner.parley.core.hub.HubFrame;

/**
 * Cuts the bytes of an MQTT connection into packets for a hub: the message of each frame is a {@link ByteBuffer} holding one
 * whole packet (or {@link MqttFrameDecoder#TOO_LARGE_FRAME} for one over the largest size), the same frames
 * {@link MqttFrameDecoder} finds. It remembers if it is discarding an oversized packet, so each connection has its own.
 */
public class MqttHubDecoder implements HubDecoder {

	/** A packet's type byte and its length, at most */
	private static final int MAX_HEADER = 5;

	private final MqttFrameDecoder frames;
	private int needed;

	public MqttHubDecoder(int maxPacketSize) {
		frames = new MqttFrameDecoder(maxPacketSize);
	}

	/** @throws UncheckedIOException (the cause is the MqttProtocolException) when the bytes aren't MQTT */
	@Override
	public HubFrame decode(byte[] data, int length) {
		ByteBuffer in = ByteBuffer.wrap(data, 0, length);
		ByteBuffer frame;
		try {
			frame = frames.decode(in);
		} catch (IOException e) {
			throw new UncheckedIOException(e);
		}
		needed = 0;
		if (frame == null) {
			needed = packetLength(data, length);
			return null;
		}
		return new HubFrame(frame, Math.max(1, in.position()));
	}

	/** A packet may be far longer than what a hub keeps by default */
	@Override
	public int getMaxMessageSize() {
		return frames.getMaxPacketSize() + MAX_HEADER;
	}

	@Override
	public int getBytesNeeded() {
		return needed;
	}

	/** The whole length of the packet that starts data, or 0 while its length hasn't all arrived */
	private static int packetLength(byte[] data, int length) {
		int size = 0;
		for (int i = 1, shift = 0; i < MAX_HEADER && i < length; i++, shift += 7) {
			size |= (data[i] & 0x7f) << shift;
			if ((data[i] & 0x80) == 0) {
				return 1 + i + size;
			}
		}
		return 0;
	}
}
