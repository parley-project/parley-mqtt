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
package us.bringardner.parley.mqtt.server;

import java.io.EOFException;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.Socket;
import java.net.SocketException;
import java.net.SocketTimeoutException;
import java.nio.ByteBuffer;

import us.bringardner.parley.mqtt.codec.MqttDecoder;
import us.bringardner.parley.mqtt.codec.MqttEncoder;
import us.bringardner.parley.mqtt.packet.ConnAckPacket;
import us.bringardner.parley.mqtt.packet.ConnectPacket;
import us.bringardner.parley.mqtt.packet.MqttPacket;

/**
 * A bare MQTT client on a socket for the tests: it sends and reads packets and does nothing else.
 *
 * @author Tony Bringardner
 */
class MqttTestClient implements AutoCloseable {

	private static final MqttEncoder ENCODER = new MqttEncoder();
	private static final MqttDecoder DECODER = new MqttDecoder();
	private static final MqttEncoder ENCODER5 = new MqttEncoder(5);
	private static final MqttDecoder DECODER5 = new MqttDecoder(5);

	private MqttEncoder encoder = ENCODER;
	private MqttDecoder decoder = DECODER;

	private final Socket socket;
	private final InputStream in;
	private final OutputStream out;

	MqttTestClient(int port) throws IOException {
		socket = new Socket("127.0.0.1", port);
		socket.setSoTimeout(5000);
		in = socket.getInputStream();
		out = socket.getOutputStream();
	}

	void send(MqttPacket p) throws IOException {
		ByteBuffer b = encoder.encode(p);
		byte[] a = new byte[b.remaining()];
		b.get(a);
		sendRaw(a);
	}

	void sendRaw(byte[] data) throws IOException {
		out.write(data);
		out.flush();
	}

	/** @return the next packet; throws EOFException if the server closed the connection, SocketTimeoutException after 5 seconds */
	MqttPacket read() throws IOException {
		int first = in.read();
		if (first < 0) {
			throw new EOFException("The server closed the connection");
		}
		int length = 0;
		int shift = 0;
		int digit;
		do {
			digit = in.read();
			if (digit < 0) {
				throw new EOFException("The server closed the connection");
			}
			length |= (digit & 0x7f) << shift;
			shift += 7;
		} while ((digit & 0x80) != 0);
		byte[] all = new byte[1 + (shift / 7) + length];
		all[0] = (byte) first;
		int n = shift / 7;
		// rebuild the remaining length bytes as they came
		int rest = length;
		for (int i = 0; i < n; i++) {
			int d = rest % 128;
			rest /= 128;
			if (rest > 0) {
				d |= 0x80;
			}
			all[1 + i] = (byte) d;
		}
		int off = 1 + n;
		while (off < all.length) {
			int r = in.read(all, off, all.length - off);
			if (r < 0) {
				throw new EOFException("The server closed the connection");
			}
			off += r;
		}
		return decoder.decode(ByteBuffer.wrap(all));
	}

	/** @return the next packet, or null if none comes within the time */
	MqttPacket readOrNull(int millis) throws IOException {
		socket.setSoTimeout(millis);
		try {
			return read();
		} catch (SocketTimeoutException e) {
			return null;
		} finally {
			socket.setSoTimeout(5000);
		}
	}

	/** @return true if the server closes the connection within the time; packets that arrive first are read and dropped */
	boolean closedWithin(int millis) throws IOException {
		long end = System.currentTimeMillis() + millis;
		while (true) {
			long left = end - System.currentTimeMillis();
			if (left <= 0) {
				return false;
			}
			try {
				if (readOrNull((int) left) == null) {
					return false;
				}
			} catch (EOFException | SocketException e) {
				return true;
			}
		}
	}

	/** Sends and reads MQTT 5.0 (5) or 3.1.1 (4) from now on */
	void useVersion(int version) {
		encoder = version >= 5 ? ENCODER5 : ENCODER;
		decoder = version >= 5 ? DECODER5 : DECODER;
	}

	ConnAckPacket connect(ConnectPacket c) throws IOException {
		useVersion(c.getProtocolLevel());
		send(c);
		return (ConnAckPacket) read();
	}

	@Override
	public void close() throws IOException {
		socket.close();
	}
}
