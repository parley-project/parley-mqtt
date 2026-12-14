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

import java.nio.ByteBuffer;
import java.nio.CharBuffer;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.CodingErrorAction;
import java.nio.charset.StandardCharsets;

/**
 * The data representations of MQTT 3.1.1 (section 1.5): two-byte integers, UTF-8 strings, binary
 * data and the variable-length "remaining length".
 *
 * @author Tony Bringardner
 */
class Wire {

	/** The largest value of the remaining length (four bytes of seven bits) */
	static final int MAX_REMAINING_LENGTH = 268_435_455;

	private Wire() {
	}

	private static void need(ByteBuffer in, int n, String what) throws MqttProtocolException {
		if (in.remaining() < n) {
			throw new MqttProtocolException("The packet ends inside " + what + ": needs " + n + " bytes, has " + in.remaining());
		}
	}

	static int readByte(ByteBuffer in, String what) throws MqttProtocolException {
		need(in, 1, what);
		return in.get() & 0xff;
	}

	static int readShort(ByteBuffer in, String what) throws MqttProtocolException {
		need(in, 2, what);
		return in.getShort() & 0xffff;
	}

	static byte[] readBinary(ByteBuffer in, String what) throws MqttProtocolException {
		int len = readShort(in, what);
		need(in, len, what);
		byte[] ret = new byte[len];
		in.get(ret);
		return ret;
	}

	/** @throws MqttProtocolException if the string is not well-formed UTF-8 or has U+0000 (MQTT-1.5.3-1, -2) */
	static String readString(ByteBuffer in, String what) throws MqttProtocolException {
		int len = readShort(in, what);
		need(in, len, what);
		ByteBuffer bytes = in.slice();
		bytes.limit(len);
		in.position(in.position() + len);
		CharBuffer chars;
		try {
			chars = StandardCharsets.UTF_8.newDecoder()
					.onMalformedInput(CodingErrorAction.REPORT)
					.onUnmappableCharacter(CodingErrorAction.REPORT)
					.decode(bytes);
		} catch (CharacterCodingException e) {
			throw new MqttProtocolException(what + " is not well-formed UTF-8", e);
		}
		for (int i = 0; i < chars.length(); i++) {
			if (chars.charAt(i) == '\u0000') {
				throw new MqttProtocolException(what + " has a null character (MQTT-1.5.3-2)");
			}
		}
		return chars.toString();
	}

	/** @return the value; the position is after the length bytes */
	static int readRemainingLength(ByteBuffer in) throws MqttProtocolException {
		int value = 0;
		int shift = 0;
		for (int i = 0; i < 4; i++) {
			int b = readByte(in, "the remaining length");
			value |= (b & 0x7f) << shift;
			if ((b & 0x80) == 0) {
				return value;
			}
			shift += 7;
		}
		throw new MqttProtocolException("The remaining length is longer than four bytes");
	}

	/** @return a four-byte unsigned integer; the position is after it */
	static long readInt(ByteBuffer in, String what) throws MqttProtocolException {
		need(in, 4, what);
		return in.getInt() & 0xffffffffL;
	}

	/** @return a variable byte integer (MQTT 5.0, section 1.5.5), at most four bytes */
	static int readVarInt(ByteBuffer in, String what) throws MqttProtocolException {
		int value = 0;
		int shift = 0;
		for (int i = 0; i < 4; i++) {
			int b = readByte(in, what);
			value |= (b & 0x7f) << shift;
			if ((b & 0x80) == 0) {
				return value;
			}
			shift += 7;
		}
		throw new MqttProtocolException(what + " is a variable byte integer longer than four bytes");
	}

	static void writeShort(java.io.ByteArrayOutputStream out, int v) {
		out.write(v >> 8);
		out.write(v);
	}

	static void writeInt(java.io.ByteArrayOutputStream out, long v) {
		out.write((int) (v >> 24));
		out.write((int) (v >> 16));
		out.write((int) (v >> 8));
		out.write((int) v);
	}

	static void writeBinary(java.io.ByteArrayOutputStream out, byte[] b) {
		writeShort(out, b.length);
		out.write(b, 0, b.length);
	}

	static void writeString(java.io.ByteArrayOutputStream out, String s) {
		writeBinary(out, us.bringardner.parley.mqtt.packet.MqttText.toBytes(s));
	}

	static void writeVarInt(java.io.ByteArrayOutputStream out, int value) {
		if (value < 0 || value > MAX_REMAINING_LENGTH) {
			throw new IllegalArgumentException("Variable byte integer " + value + " is not 0 to " + MAX_REMAINING_LENGTH);
		}
		do {
			int b = value & 0x7f;
			value >>>= 7;
			out.write(value > 0 ? b | 0x80 : b);
		} while (value > 0);
	}

	static int varIntSize(int value) {
		return remainingLengthSize(value);
	}

	static int remainingLengthSize(int value) {
		if (value < 128) {
			return 1;
		}
		if (value < 16384) {
			return 2;
		}
		return value < 2_097_152 ? 3 : 4;
	}

	static void writeRemainingLength(ByteBuffer out, int value) {
		if (value < 0 || value > MAX_REMAINING_LENGTH) {
			throw new IllegalArgumentException("Remaining length " + value + " is not 0 to " + MAX_REMAINING_LENGTH);
		}
		do {
			int b = value & 0x7f;
			value >>>= 7;
			out.put((byte) (value > 0 ? b | 0x80 : b));
		} while (value > 0);
	}
}
