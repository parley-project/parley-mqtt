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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.UncheckedIOException;
import java.nio.ByteBuffer;

import org.junit.jupiter.api.Test;

import us.bringardner.parley.core.hub.HubFrame;
import us.bringardner.parley.mqtt.MqttServer;

/** The decoder a hub uses for MQTT connections, and the settings of a server on a hub that MQTT depends on */
class MqttHubDecoderTest {

	private static final byte[] PINGREQ = { (byte) 0xC0, 0 };
	private static final byte[] DISCONNECT = { (byte) 0xE0, 0 };

	private static byte[] join(byte[]... parts) {
		int n = 0;
		for (byte[] p : parts) {
			n += p.length;
		}
		byte[] ret = new byte[n];
		int at = 0;
		for (byte[] p : parts) {
			System.arraycopy(p, 0, ret, at, p.length);
			at += p.length;
		}
		return ret;
	}

	@Test
	void itSaysHowLongAPacketIsSoTheHubCanWaitForIt() {
		MqttHubDecoder d = new MqttHubDecoder(1000);
		assertEquals(1005, d.getMaxMessageSize());
		assertNull(d.decode(new byte[] { 0x30 }, 1));
		assertEquals(0, d.getBytesNeeded(), "the length hasn't arrived");
		assertNull(d.decode(new byte[] { 0x30, (byte) 0xAC, 2, 0 }, 4));
		assertEquals(303, d.getBytesNeeded(), "type, two bytes of length, 300 bytes");
	}

	@Test
	void aWholePacketIsOneFrameAndUsesItsBytes() {
		HubFrame f = new MqttHubDecoder(1000).decode(PINGREQ.clone(), 2);
		assertNotNull(f);
		assertEquals(2, f.getConsumed());
		ByteBuffer message = (ByteBuffer) f.getMessage();
		assertEquals(2, message.remaining());
		assertEquals((byte) 0xC0, message.get(0));
	}

	@Test
	void halfAPacketWaitsForTheRest() {
		MqttHubDecoder d = new MqttHubDecoder(1000);
		assertNull(d.decode(new byte[] { (byte) 0xC0 }, 1));
		assertNull(d.decode(new byte[] { 0x30, 5, 0, 1 }, 4));
		assertNotNull(d.decode(new byte[] { 0x30, 3, 0, 1, 't' }, 5));
	}

	@Test
	void twoPacketsInOneReadComeOneAtATime() {
		MqttHubDecoder d = new MqttHubDecoder(1000);
		byte[] both = join(PINGREQ, DISCONNECT);
		HubFrame first = d.decode(both, both.length);
		assertEquals(2, first.getConsumed());
		assertEquals((byte) 0xC0, ((ByteBuffer) first.getMessage()).get(0));
		byte[] rest = { both[2], both[3] };
		HubFrame second = d.decode(rest, 2);
		assertEquals(2, second.getConsumed());
		assertEquals((byte) 0xE0, ((ByteBuffer) second.getMessage()).get(0));
	}

	@Test
	void aPacketOverTheLimitIsTheTooLargeFrameThatUsesAllTheBytes() {
		MqttHubDecoder d = new MqttHubDecoder(10);
		byte[] big = join(new byte[] { 0x30, 50 }, new byte[10]);
		HubFrame f = d.decode(big, big.length);
		assertEquals(big.length, f.getConsumed());
		ByteBuffer message = (ByteBuffer) f.getMessage();
		assertEquals(MqttFrameDecoder.TOO_LARGE_FRAME.length, message.remaining());
		assertEquals((byte) 0xFF, message.get(0));
	}

	@Test
	void aReservedPacketTypeIsAnErrorTheHubReports() {
		UncheckedIOException e = assertThrows(UncheckedIOException.class, () -> new MqttHubDecoder(10).decode(new byte[] { 0x00, 0 }, 2));
		assertTrue(e.getCause() instanceof MqttProtocolException);
	}

	@Test
	void aClientMayStaySilentForever() {
		// a keep alive of 0 means no timeout (MQTT-3.1.2-10): the server's idle time, 24 hours by default, doesn't apply
		assertEquals(0, new MqttServer().getMaxIdleTime());
	}
}
