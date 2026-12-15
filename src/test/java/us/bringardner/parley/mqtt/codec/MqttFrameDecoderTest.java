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

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.nio.ByteBuffer;

import org.junit.jupiter.api.Test;

import us.bringardner.parley.mqtt.packet.MqttPacket;
import us.bringardner.parley.mqtt.packet.PingReqPacket;
import us.bringardner.parley.mqtt.packet.PublishPacket;

/**
 * Cutting a byte stream into packets
 *
 * @author Tony Bringardner
 */
class MqttFrameDecoderTest {

	private final MqttEncoder encoder = new MqttEncoder();

	private static byte[] array(ByteBuffer b) {
		byte[] ret = new byte[b.remaining()];
		b.get(ret);
		return ret;
	}

	private byte[] packet(int payloadSize) {
		return array(encoder.encode(new PublishPacket(false, 0, false, "t", 0, new byte[payloadSize])));
	}

	@Test
	void incompleteInputConsumesNothing() throws Exception {
		MqttFrameDecoder d = new MqttFrameDecoder();
		byte[] p = packet(200);
		// every prefix of the packet, including the ones that end inside the length
		for (int n = 0; n < p.length; n++) {
			ByteBuffer in = ByteBuffer.wrap(p, 0, n).slice();
			assertNull(d.decode(in), "prefix " + n);
			assertEquals(0, in.position());
			assertEquals(n, in.remaining());
		}
		ByteBuffer in = ByteBuffer.wrap(p);
		assertArrayEquals(p, array(d.decode(in)));
		assertEquals(0, in.remaining());
	}

	@Test
	void packetsOneAfterAnother() throws Exception {
		MqttFrameDecoder d = new MqttFrameDecoder();
		byte[] a = packet(5);
		byte[] b = packet(300);
		byte[] ping = array(encoder.encode(new PingReqPacket()));
		ByteBuffer in = ByteBuffer.allocate(a.length + b.length + ping.length + 1);
		in.put(a).put(b).put(ping).put((byte) 0x30); // and the start of another
		in.flip();
		assertArrayEquals(a, array(d.decode(in)));
		assertArrayEquals(b, array(d.decode(in)));
		assertArrayEquals(ping, array(d.decode(in)));
		assertNull(d.decode(in));
		assertEquals(1, in.remaining());
	}

	@Test
	void theDecoderReadsWhatTheFrameDecoderCuts() throws Exception {
		MqttFrameDecoder d = new MqttFrameDecoder();
		MqttPacket p = new MqttDecoder().decode(d.decode(ByteBuffer.wrap(packet(7))));
		assertEquals(7, ((PublishPacket) p).getPayloadLength());
	}

	@Test
	void maximumSize() throws Exception {
		MqttFrameDecoder d = new MqttFrameDecoder(100);
		byte[] ok = packet(97); // remaining length 100: 2 + 1 + 97
		assertArrayEquals(ok, array(d.decode(ByteBuffer.wrap(ok))));
		// refused when the length is known, before the packet is all there
		ByteBuffer big = ByteBuffer.wrap(new byte[] { 0x30, 101 });
		assertArrayEquals(MqttFrameDecoder.TOO_LARGE_FRAME, array(d.decode(big)));
		// the rest of that packet, and anything after it, is ignored
		ByteBuffer more = ByteBuffer.wrap(packet(10));
		assertEquals(null, d.decode(more));
		assertEquals(0, more.remaining());
		assertEquals(268_435_455, new MqttFrameDecoder(268_435_455).getMaxPacketSize());
		assertThrows(IllegalArgumentException.class, () -> new MqttFrameDecoder(-1));
		assertThrows(IllegalArgumentException.class, () -> new MqttFrameDecoder(268_435_456));
		assertEquals(1024 * 1024, new MqttFrameDecoder().getMaxPacketSize());
	}

	@Test
	void badHeaders() {
		MqttFrameDecoder d = new MqttFrameDecoder();
		assertThrows(MqttProtocolException.class, () -> d.decode(ByteBuffer.wrap(new byte[] { 0x00, 0 })));
		assertThrows(MqttProtocolException.class, () -> d.decode(ByteBuffer.wrap(new byte[] { (byte) 0xf0, 0 })));
		assertThrows(MqttProtocolException.class, () -> d.decode(ByteBuffer.wrap(new byte[] { 0x30, (byte) 0x80, (byte) 0x80, (byte) 0x80, (byte) 0x80, 1 })));
	}

	@Test
	void largestLength() throws Exception {
		MqttFrameDecoder d = new MqttFrameDecoder(268_435_455);
		// the length 268,435,455 is four bytes; only the header is there, so the packet is not complete
		assertNull(d.decode(ByteBuffer.wrap(new byte[] { 0x30, (byte) 0xff, (byte) 0xff, (byte) 0xff, 0x7f })));
	}
}
