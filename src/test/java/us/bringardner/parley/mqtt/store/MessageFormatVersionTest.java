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
package us.bringardner.parley.mqtt.store;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.ByteArrayOutputStream;
import java.io.IOException;

import org.junit.jupiter.api.Test;

import us.bringardner.parley.mqtt.codec.PropertyBytes;
import us.bringardner.parley.mqtt.packet.MqttProperties;
import us.bringardner.parley.mqtt.packet.PropertyScope;

/**
 * The message file: version 1 for a message without MQTT 5.0 properties, version 2 with them, and what is done with a file of a
 * version this broker does not know.
 *
 * @author Tony Bringardner
 */
class MessageFormatVersionTest {

	private static final byte[] PAYLOAD = { 1, 2, 3, 4 };

	@Test
	void aMessageWithoutPropertiesIsWrittenAsVersion1AndReadBack() throws Exception {
		StoredMessage m = new StoredMessage(7, "a/b", 1, true, 1234L, PAYLOAD);
		byte[] file = StoreFormat.message(m);
		assertEquals(1, file[4]);
		StoredMessage back = StoreFormat.readMessage(file, "7.msg");
		assertEquals("a/b", back.getTopicName());
		assertArrayEquals(PAYLOAD, back.getPayload());
		assertEquals(0, back.getProperties().length);
		assertTrue(back.isRetain());
		assertEquals(1234L, back.getPublishedAt());
	}

	@Test
	void aMessageWithPropertiesIsWrittenAsVersion2AndReadBack() throws Exception {
		MqttProperties props = MqttProperties.builder().contentType("x/y").userProperty("a", "b").correlationData(new byte[] { 9 }).build();
		byte[] bytes = PropertyBytes.toBytes(props, PropertyScope.PUBLISH);
		StoredMessage m = new StoredMessage(8, "t", 2, false, 99L, PAYLOAD, bytes);
		byte[] file = StoreFormat.message(m);
		assertEquals(2, file[4]);
		StoredMessage back = StoreFormat.readMessage(file, "8.msg");
		assertArrayEquals(PAYLOAD, back.getPayload());
		assertArrayEquals(bytes, back.getProperties());
		assertEquals(props, PropertyBytes.fromBytes(back.getProperties(), PropertyScope.PUBLISH));
	}

	@Test
	void aVersionTheBrokerDoesNotKnowIsRefusedNotMisread() throws Exception {
		byte[] file = StoreFormat.message(new StoredMessage(9, "t", 0, false, 1L, PAYLOAD,
				PropertyBytes.toBytes(MqttProperties.builder().contentType("c").build(), PropertyScope.PUBLISH)));
		byte[] body = java.util.Arrays.copyOf(file, file.length - 4);
		body[4] = 3;
		ByteArrayOutputStream out = new ByteArrayOutputStream();
		out.write(body, 0, body.length);
		byte[] v3 = StoreFormat.withCrc(out);
		assertThrows(StoreVersionException.class, () -> StoreFormat.readMessage(v3, "9.msg"));
	}

	@Test
	void aPropertiesLengthThatDoesNotFitIsDamage() throws Exception {
		byte[] file = StoreFormat.message(new StoredMessage(10, "t", 0, false, 1L, PAYLOAD,
				PropertyBytes.toBytes(MqttProperties.builder().contentType("c").build(), PropertyScope.PUBLISH)));
		byte[] body = java.util.Arrays.copyOf(file, file.length - 4);
		// the four bytes after the topic: 5 header + 8 id + 1 qos + 1 retain + 8 time + 2+1 topic
		int at = 5 + 8 + 1 + 1 + 8 + 2 + 1;
		body[at] = 0x7f;
		ByteArrayOutputStream out = new ByteArrayOutputStream();
		out.write(body, 0, body.length);
		byte[] bad = StoreFormat.withCrc(out);
		assertThrows(IOException.class, () -> StoreFormat.readMessage(bad, "10.msg"));
	}
}
