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

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.Arrays;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.zip.CRC32;

import us.bringardner.parley.mqtt.packet.MqttText;

/**
 * The binary formats of the files in the store, and the names of the files. Every file starts with a
 * four-letter magic number and a version byte. Numbers are big-endian.
 * <ul>
 * <li>Session log, name hash(clientId).session: magic MQSS, version, client ID, then records: a type
 * byte, a length (two bytes), the body, and a CRC-32 of the three (four bytes).</li>
 * <li>Message, name messageId.msg: magic MQMG, version, message ID, QoS, retain flag, time published,
 * topic name, [version 2 only: properties length (four bytes), the MQTT 5.0 properties as on the wire], payload length
 * (four bytes), payload, CRC-32 of all before it. Version 2 is written only for a message that has properties.</li>
 * <li>Retained entry, name hash(topic).ret: magic MQRT, version, topic name, message ID, CRC-32.</li>
 * </ul>
 *
 * @author Tony Bringardner
 */
class StoreFormat {

	static final int VERSION = 1;
	/** A message file with a block of MQTT 5.0 properties after the topic name */
	static final int MESSAGE_VERSION_PROPERTIES = 2;
	static final byte[] MAGIC_SESSION = { 'M', 'Q', 'S', 'S' };
	static final byte[] MAGIC_MESSAGE = { 'M', 'Q', 'M', 'G' };
	static final byte[] MAGIC_RETAINED = { 'M', 'Q', 'R', 'T' };

	static final int REC_CREATED = 1;
	static final int REC_SUB_ADDED = 2;
	static final int REC_SUB_REMOVED = 3;
	/** A subscription with its MQTT 5.0 options: filter, QoS, option bits, identifier (4 bytes) */
	static final int REC_SUB_ADDED2 = 13;
	static final int REC_QUEUED = 4;
	static final int REC_UPDATED = 5;
	/** In the QoS byte of a queued record: the message is sent with the retain flag set */
	static final int QUEUED_RETAIN = 0x10;
	static final int REC_RELEASED = 6;
	static final int REC_DISCONNECTED = 7;
	static final int REC_INBOUND_HELD = 8;
	static final int REC_INBOUND_RELEASED = 9;
	/** The session's own expiry in milliseconds (MQTT 5.0 Session Expiry Interval, capped by the broker) */
	static final int REC_EXPIRY = 10;
	/** A will waiting for its Will Delay Interval: message ID, time to publish it */
	static final int REC_WILL_SET = 11;
	static final int REC_WILL_CLEARED = 12;

	/** A file that can't be read: the store moves it aside */
	static class DamagedException extends IOException {
		private static final long serialVersionUID = 1L;

		DamagedException(String message) {
			super(message);
		}
	}

	private StoreFormat() {
	}

	static String hash(String text) {
		try {
			byte[] digest = MessageDigest.getInstance("SHA-256").digest(text.getBytes(StandardCharsets.UTF_8));
			StringBuilder ret = new StringBuilder(digest.length * 2);
			for (byte b : digest) {
				ret.append(Character.forDigit((b >> 4) & 0xf, 16)).append(Character.forDigit(b & 0xf, 16));
			}
			return ret.toString();
		} catch (NoSuchAlgorithmException e) {
			// SHA-256 is required of every Java platform
			throw new IllegalStateException(e);
		}
	}

	static String messageName(long id) {
		return String.format("%016x.msg", id);
	}

	/** @return the message ID in a message file name, or -1 when it isn't one */
	static long messageId(String name) {
		if (name.length() != 20 || !name.endsWith(".msg")) {
			return -1;
		}
		try {
			return Long.parseUnsignedLong(name.substring(0, 16), 16);
		} catch (NumberFormatException e) {
			return -1;
		}
	}

	static long crc(byte[] b, int off, int len) {
		CRC32 c = new CRC32();
		c.update(b, off, len);
		return c.getValue();
	}

	// ---------------------------------------------------------------- writing

	static void putString(ByteArrayOutputStream out, String s) {
		byte[] b = MqttText.toBytes(s);
		out.write(b.length >> 8);
		out.write(b.length);
		out.write(b, 0, b.length);
	}

	static void putLong(ByteArrayOutputStream out, long v) {
		for (int shift = 56; shift >= 0; shift -= 8) {
			out.write((int) (v >> shift));
		}
	}

	static void putInt(ByteArrayOutputStream out, int v) {
		for (int shift = 24; shift >= 0; shift -= 8) {
			out.write(v >> shift);
		}
	}

	static void putShort(ByteArrayOutputStream out, int v) {
		out.write(v >> 8);
		out.write(v);
	}

	static byte[] withCrc(ByteArrayOutputStream out) {
		byte[] b = out.toByteArray();
		byte[] ret = new byte[b.length + 4];
		System.arraycopy(b, 0, ret, 0, b.length);
		long c = crc(b, 0, b.length);
		for (int i = 0; i < 4; i++) {
			ret[b.length + i] = (byte) (c >> (24 - 8 * i));
		}
		return ret;
	}

	static byte[] sessionHeader(String clientId) {
		ByteArrayOutputStream out = new ByteArrayOutputStream();
		out.write(MAGIC_SESSION, 0, 4);
		out.write(VERSION);
		putString(out, clientId);
		return out.toByteArray();
	}

	static byte[] record(int type, byte[] body) {
		ByteArrayOutputStream out = new ByteArrayOutputStream(body.length + 7);
		out.write(type);
		putShort(out, body.length);
		out.write(body, 0, body.length);
		return withCrc(out);
	}

	static byte[] message(StoredMessage m) {
		ByteArrayOutputStream out = new ByteArrayOutputStream(m.getPayload().length + 64);
		boolean props = m.getProperties().length > 0;
		out.write(MAGIC_MESSAGE, 0, 4);
		out.write(props ? MESSAGE_VERSION_PROPERTIES : VERSION);
		putLong(out, m.getId());
		out.write(m.getQos());
		out.write(m.isRetain() ? 1 : 0);
		putLong(out, m.getPublishedAt());
		putString(out, m.getTopicName());
		if (props) {
			putInt(out, m.getProperties().length);
			out.write(m.getProperties(), 0, m.getProperties().length);
		}
		putInt(out, m.getPayload().length);
		out.write(m.getPayload(), 0, m.getPayload().length);
		return withCrc(out);
	}

	static byte[] retained(String topic, long messageId) {
		ByteArrayOutputStream out = new ByteArrayOutputStream();
		out.write(MAGIC_RETAINED, 0, 4);
		out.write(VERSION);
		putString(out, topic);
		putLong(out, messageId);
		return withCrc(out);
	}

	// ---------------------------------------------------------------- reading

	private static void need(ByteBuffer in, int n) throws DamagedException {
		if (in.remaining() < n) {
			throw new DamagedException("it ends early");
		}
	}

	static String getString(ByteBuffer in) throws DamagedException {
		need(in, 2);
		int len = in.getShort() & 0xffff;
		need(in, len);
		byte[] b = new byte[len];
		in.get(b);
		return new String(b, StandardCharsets.UTF_8);
	}

	/** Checks the magic number and the version; leaves the position after them */
	static int checkHeader(ByteBuffer in, byte[] magic, String fileName) throws IOException {
		need(in, 5);
		for (byte m : magic) {
			if (in.get() != m) {
				throw new DamagedException("it does not start with the magic number " + new String(magic, StandardCharsets.US_ASCII));
			}
		}
		int version = in.get() & 0xff;
		int known = Arrays.equals(magic, MAGIC_MESSAGE) ? MESSAGE_VERSION_PROPERTIES : VERSION;
		if (version > known) {
			throw new StoreVersionException(fileName + " has the format version " + version + ", and this broker knows up to " + known
					+ ": start a newer broker, or move the file away");
		}
		return version;
	}

	/** Checks the CRC-32 in the last four bytes of the whole buffer */
	static void checkCrc(byte[] all) throws DamagedException {
		if (all.length < 9) {
			throw new DamagedException("it is too short");
		}
		long expected = crc(all, 0, all.length - 4);
		long stored = ByteBuffer.wrap(all, all.length - 4, 4).getInt() & 0xffffffffL;
		if (expected != stored) {
			throw new DamagedException("its checksum does not match");
		}
	}

	static StoredMessage readMessage(byte[] all, String fileName) throws IOException {
		ByteBuffer in = ByteBuffer.wrap(all);
		int version = checkHeader(in, MAGIC_MESSAGE, fileName);
		checkCrc(all);
		in.limit(all.length - 4);
		need(in, 18);
		long id = in.getLong();
		int qos = in.get() & 0xff;
		boolean retain = in.get() != 0;
		long time = in.getLong();
		String topic = getString(in);
		byte[] properties = new byte[0];
		if (version >= MESSAGE_VERSION_PROPERTIES) {
			need(in, 4);
			int plen = in.getInt();
			if (plen < 0 || plen > in.remaining()) {
				throw new DamagedException("its properties length does not fit");
			}
			properties = new byte[plen];
			in.get(properties);
		}
		need(in, 4);
		int len = in.getInt();
		if (len < 0 || len != in.remaining()) {
			throw new DamagedException("its payload length does not fit");
		}
		byte[] payload = new byte[len];
		in.get(payload);
		return new StoredMessage(id, topic, qos, retain, time, payload, properties);
	}

	/** @return the topic, and the message ID in the first element of ids */
	static String readRetained(byte[] all, String fileName, long[] ids) throws IOException {
		ByteBuffer in = ByteBuffer.wrap(all);
		checkHeader(in, MAGIC_RETAINED, fileName);
		checkCrc(all);
		in.limit(all.length - 4);
		String topic = getString(in);
		need(in, 8);
		ids[0] = in.getLong();
		return topic;
	}
}
