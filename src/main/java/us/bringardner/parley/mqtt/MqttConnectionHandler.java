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
package us.bringardner.parley.mqtt;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.UUID;

import us.bringardner.parley.iam.AuthenticationResult;
import us.bringardner.parley.iam.credential.PasswordCredential;
import us.bringardner.parley.mqtt.codec.MqttDecoder;
import us.bringardner.parley.mqtt.packet.ConnAckPacket;
import us.bringardner.parley.mqtt.packet.ConnectPacket;
import us.bringardner.parley.mqtt.packet.ConnectReturnCode;
import us.bringardner.parley.mqtt.packet.MqttPacket;
import us.bringardner.parley.mqtt.packet.PingRespPacket;
import us.bringardner.parley.mqtt.packet.PublishPacket;
import us.bringardner.parley.mqtt.packet.SubAckPacket;
import us.bringardner.parley.mqtt.packet.SubscribePacket;
import us.bringardner.parley.mqtt.packet.UnsubAckPacket;
import us.bringardner.parley.mqtt.packet.UnsubscribePacket;
import us.bringardner.parley.mqtt.packet.PubRelPacket;
import us.bringardner.parley.mqtt.session.ClientSession;
import us.bringardner.parley.net.nio.INioConnection;
import us.bringardner.parley.net.nio.INioHandler;

/**
 * Handles the packets of one connection. The framework runs a connection's handler calls one at a
 * time, in order, on the server's handler executor, so nothing here needs a lock.
 *
 * @author Tony Bringardner
 */
public class MqttConnectionHandler implements INioHandler {

	private static final int PROTOCOL_LEVEL = 4;
	private static final long KEEP_ALIVE_GRACE_PERCENT = 150;

	private final MqttServer server;
	private final MqttDecoder decoder = new MqttDecoder();
	private ClientSession session;
	private long keepAliveMillis;
	private boolean refused;

	public MqttConnectionHandler(MqttServer server) {
		this.server = server;
	}

	@Override
	public void onConnect(INioConnection connection) throws Exception {
		long timeout = server.getConnectTimeout();
		if (timeout > 0) {
			connection.setDeadline(timeout);
		}
	}

	@Override
	public void onMessage(INioConnection connection, ByteBuffer frame) throws Exception {
		if (refused) {
			return;
		}
		MqttPacket p = decoder.decode(frame);
		if (session == null) {
			if (!(p instanceof ConnectPacket)) {
				// MQTT-3.1.0-1: the first packet must be CONNECT
				connection.close();
				return;
			}
			connect(connection, (ConnectPacket) p);
			return;
		}
		if (keepAliveMillis > 0) {
			connection.setDeadline(keepAliveMillis);
		}
		MqttBroker broker = server.getBroker();
		switch (p.getType()) {
		case PUBLISH:
			reply(connection, broker.publish(session, (PublishPacket) p));
			break;
		case PUBREL:
			reply(connection, broker.release(session, ((PubRelPacket) p).getPacketId()));
			break;
		case PUBACK:
		case PUBREC:
		case PUBCOMP:
			broker.acknowledge(session, p);
			break;
		case SUBSCRIBE: {
			SubscribePacket s = (SubscribePacket) p;
			List<Integer> granted = broker.subscribe(session, s.getSubscriptions());
			reply(connection, new SubAckPacket(s.getPacketId(), granted));
			// after SUBACK, so the client knows the subscription before the retained messages arrive
			broker.sendRetained(session, s.getSubscriptions(), granted);
			break;
		}
		case UNSUBSCRIBE: {
			UnsubscribePacket u = (UnsubscribePacket) p;
			broker.unsubscribe(session, u.getTopicFilters());
			reply(connection, new UnsubAckPacket(u.getPacketId()));
			break;
		}
		case PINGREQ:
			reply(connection, new PingRespPacket());
			break;
		case DISCONNECT:
			session.discardWill();
			connection.close();
			break;
		default:
			// a second CONNECT (MQTT-3.1.0-2) or a packet only a server sends
			connection.close();
			break;
		}
	}

	private void connect(INioConnection connection, ConnectPacket c) throws IOException {
		if (c.getProtocolLevel() != PROTOCOL_LEVEL) {
			refuse(connection, ConnectReturnCode.UNACCEPTABLE_PROTOCOL_VERSION);
			return;
		}
		String clientId = c.getClientId();
		if (clientId.isEmpty()) {
			if (!c.isCleanSession()) {
				refuse(connection, ConnectReturnCode.IDENTIFIER_REJECTED);
				return;
			}
			clientId = "parley-mqtt-" + UUID.randomUUID().toString().replace("-", "");
		}
		ConnectReturnCode denied = authenticate(connection, c);
		if (denied != null) {
			refuse(connection, denied);
			return;
		}
		MqttBroker broker = server.getBroker();
		ClientSession s = new ClientSession(clientId, c.isCleanSession(), new Link(connection), server.getMaxPendingWriteBytes());
		// nothing is sent to the client until CONNACK is written
		s.setReady(false);
		if (c.hasWill()) {
			s.setWill(new ClientSession.Will(c.getWillTopic(), c.getWillMessage(), c.getWillQos(), c.isWillRetain()));
		}
		boolean present;
		try {
			present = broker.connect(s);
		} catch (IOException e) {
			server.logError("Could not make the session of " + clientId, e);
			refuse(connection, ConnectReturnCode.SERVER_UNAVAILABLE);
			return;
		}
		session = s;
		long seconds = c.getKeepAliveSeconds();
		keepAliveMillis = seconds * 1000 * KEEP_ALIVE_GRACE_PERCENT / 100;
		if (keepAliveMillis > 0) {
			connection.setDeadline(keepAliveMillis);
		} else {
			connection.clearDeadline();
		}
		reply(connection, new ConnAckPacket(present, ConnectReturnCode.ACCEPTED));
		try {
			broker.resume(s);
		} catch (IOException e) {
			server.logError("Could not send the queued messages to " + clientId, e);
			connection.close();
		}
	}

	/** @return null if the client may connect, else the return code to refuse it with */
	private ConnectReturnCode authenticate(INioConnection connection, ConnectPacket c) {
		String user = c.getUserName();
		if (user == null) {
			return server.isAllowAnonymous() ? null : ConnectReturnCode.NOT_AUTHORIZED;
		}
		byte[] raw = c.getPassword();
		char[] password = raw == null ? new char[0] : new String(raw, StandardCharsets.UTF_8).toCharArray();
		PasswordCredential credential = new PasswordCredential(user, password, connection.getRequester());
		try {
			AuthenticationResult result = connection.authenticate(credential);
			switch (result.getStatus()) {
			case AUTHENTICATED:
				return null;
			case REFUSED:
				return ConnectReturnCode.BAD_USER_NAME_OR_PASSWORD;
			default:
				return ConnectReturnCode.SERVER_UNAVAILABLE;
			}
		} catch (IllegalStateException e) {
			// no user registry is set up
			server.logError("A client sent a user name but the server can't check it: " + e.getMessage());
			return ConnectReturnCode.SERVER_UNAVAILABLE;
		} finally {
			credential.clear();
			Arrays.fill(password, '\0');
			if (raw != null) {
				Arrays.fill(raw, (byte) 0);
			}
		}
	}

	private void refuse(INioConnection connection, ConnectReturnCode code) throws IOException {
		refused = true;
		connection.write(ByteBuffer.wrap(MqttBroker.bytes(new ConnAckPacket(false, code))));
		connection.closeAfterFlush();
	}

	private void reply(INioConnection connection, MqttPacket packet) throws IOException {
		if (packet != null) {
			connection.write(ByteBuffer.wrap(MqttBroker.bytes(packet)));
		}
	}

	/** The keep alive deadline and the connect timeout close the connection; the idle time does not apply */
	@Override
	public void onIdle(INioConnection connection) throws Exception {
	}

	@Override
	public void onError(INioConnection connection, Throwable error) {
		String who = session == null ? "A connection from " + connection.getRemoteAddress() : String.valueOf(session);
		server.logWarn(who + " is closed because of an error: " + error);
	}

	@Override
	public void onClose(INioConnection connection) {
		if (session != null) {
			MqttBroker broker = server.getBroker();
			if (broker != null) {
				broker.disconnected(session);
			}
		}
	}

	private static class Link implements ClientSession.Link {
		private final INioConnection connection;

		Link(INioConnection connection) {
			this.connection = connection;
		}

		@Override
		public void send(byte[] data) throws IOException {
			connection.write(data);
		}

		@Override
		public long getPendingBytes() {
			return connection.getPendingWriteBytes();
		}

		@Override
		public void close() {
			connection.close();
		}
	}
}
