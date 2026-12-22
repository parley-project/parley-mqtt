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
import us.bringardner.parley.mqtt.codec.MqttFrameDecoder;
import us.bringardner.parley.mqtt.codec.MqttPacketTooLargeException;
import us.bringardner.parley.mqtt.codec.MqttProtocolException;
import us.bringardner.parley.mqtt.packet.MqttProperties;
import us.bringardner.parley.mqtt.packet.PropertyId;
import us.bringardner.parley.mqtt.packet.ReasonCode;
import us.bringardner.parley.mqtt.packet.ConnAckPacket;
import us.bringardner.parley.mqtt.packet.ConnectPacket;
import us.bringardner.parley.mqtt.packet.ConnectReturnCode;
import us.bringardner.parley.mqtt.packet.MqttPacket;
import us.bringardner.parley.mqtt.packet.PingRespPacket;
import us.bringardner.parley.mqtt.packet.PublishPacket;
import us.bringardner.parley.mqtt.packet.SubAckPacket;
import us.bringardner.parley.mqtt.packet.SubscribePacket;
import us.bringardner.parley.mqtt.packet.Subscription;
import us.bringardner.parley.mqtt.packet.UnsubAckPacket;
import us.bringardner.parley.mqtt.packet.UnsubscribePacket;
import us.bringardner.parley.mqtt.packet.PubRelPacket;
import us.bringardner.parley.mqtt.session.ClientSession;
import us.bringardner.parley.core.hub.HubConnection;
import us.bringardner.parley.net.server.AbstractEventProcessor;
import us.bringardner.parley.mqtt.codec.MqttHubDecoder;
import us.bringardner.parley.net.IConnection;
import us.bringardner.parley.net.sasl.ISaslMechanism;
import us.bringardner.parley.net.sasl.ISaslServer;
import us.bringardner.parley.net.sasl.SaslStep;
import us.bringardner.parley.net.sasl.ServerSaslAuthenticator;
import us.bringardner.parley.mqtt.packet.AuthPacket;

/**
 * Handles the packets of one connection. The framework runs a connection's handler calls one at a
 * time, in order, on the server's handler executor, so nothing here needs a lock.
 *
 * @author Tony Bringardner
 */
public class MqttConnectionHandler extends AbstractEventProcessor {

	private static final long serialVersionUID = 1L;

	private static final long KEEP_ALIVE_GRACE_PERCENT = 150;

	private final MqttServer server;
	private MqttDecoder decoder = new MqttDecoder();
	private int version = 4;
	// MQTT 5.0 topic aliases the client has set on this connection
	private final java.util.Map<Integer, String> aliases = new java.util.HashMap<>();
	private ClientSession session;
	// enhanced authentication (MQTT 5.0): the CONNECT that waits for the exchange, and the exchange
	private ConnectPacket pendingConnect;
	private String pendingClientId;
	private boolean pendingAssigned;
	private ServerSaslAuthenticator saslAuth;
	private ISaslServer sasl;
	private int saslRounds;
	// the Authentication Method the client connected with, and whether it is re-authenticating now
	private String enhancedMethod;
	private boolean reauthenticating;
	private String authUser;
	private long keepAliveMillis;
	private boolean refused;

	public MqttConnectionHandler(MqttServer server) {
		this.server = server;
	}

	@Override
	public void setConnection(IConnection connection) {
		super.setConnection(connection);
		getHubConnection().setDecoder(new MqttHubDecoder(server.getMaxPacketSize()));
	}

	/** An exception a packet's handling threw that is not a RuntimeException, passed on to {@link #onError} */
	private static final class Failure extends RuntimeException {
		private static final long serialVersionUID = 1L;

		Failure(Throwable cause) {
			super(cause);
		}
	}

	@Override
	public void onConnect(HubConnection connection) {
		long timeout = server.getConnectTimeout();
		if (timeout > 0) {
			connection.setDeadline(System.currentTimeMillis() + timeout);
		}
	}

	@Override
	public void onMessage(HubConnection connection, Object message) {
		try {
			handle(connection, (ByteBuffer) message);
		} catch (RuntimeException e) {
			throw e;
		} catch (Exception e) {
			throw new Failure(e);
		}
	}

	private void handle(HubConnection connection, ByteBuffer frame) throws Exception {
		if (frame.remaining() == MqttFrameDecoder.TOO_LARGE_FRAME.length && (frame.get(frame.position()) & 0xff) == 0xFF) {
			if (session != null && version >= 5) {
				server.logWarn(session + " sent a packet over " + server.getMaxPacketSize() + " bytes");
				server.getBroker().disconnect(session, ReasonCode.PACKET_TOO_LARGE.getCode());
				return;
			}
			throw new MqttPacketTooLargeException("A packet is over the maximum of " + server.getMaxPacketSize());
		}
		if (refused) {
			return;
		}
		MqttPacket p;
		try {
			p = decoder.decode(frame);
		} catch (MqttProtocolException e) {
			if (session != null && version >= 5) {
				disconnect(ReasonCode.MALFORMED_PACKET, e.getMessage());
				return;
			}
			throw e;
		}
		if (session == null && pendingConnect != null) {
			continueEnhanced(connection, p);
			return;
		}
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
			connection.setDeadline(System.currentTimeMillis() + keepAliveMillis);
		}
		MqttBroker broker = server.getBroker();
		switch (p.getType()) {
		case PUBLISH: {
			PublishPacket pub = (PublishPacket) p;
			if (version >= 5) {
				if (pub.getProperties().has(PropertyId.SUBSCRIPTION_IDENTIFIER)) {
					disconnect(ReasonCode.PROTOCOL_ERROR, "A client may not send a subscription identifier in PUBLISH (MQTT-3.3.4-6)");
					return;
				}
				if (pub.getProperties().has(PropertyId.TOPIC_ALIAS)) {
					pub = resolveAlias(pub);
					if (pub == null) {
						return;
					}
				}
				if (pub.getQos() == 2 && !session.getInbound().containsKey(pub.getPacketId())
						&& session.getInbound().size() >= server.getMaxInflight()) {
					disconnect(ReasonCode.RECEIVE_MAXIMUM_EXCEEDED, "More than " + server.getMaxInflight() + " QoS 2 messages wait for PUBREL");
					return;
				}
			}
			reply(connection, broker.publish(session, pub));
			break;
		}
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
			for (Subscription sub : s.getSubscriptions()) {
				if (sub.isNoLocal() && sub.getTopicFilter().startsWith("$share/")) {
					disconnect(ReasonCode.PROTOCOL_ERROR, "No Local is not allowed on a shared subscription (MQTT-3.8.3-4)");
					return;
				}
			}
			Integer identifier = s.getProperties().getSubscriptionIdentifier();
			List<Boolean> existed = new ArrayList<>();
			List<Integer> granted = broker.subscribe(session, s.getSubscriptions(), identifier == null ? 0 : identifier, existed);
			reply(connection, new SubAckPacket(s.getPacketId(), granted));
			// after SUBACK, so the client knows the subscription before the retained messages arrive
			broker.sendRetained(session, s.getSubscriptions(), granted, existed);
			break;
		}
		case UNSUBSCRIBE: {
			UnsubscribePacket u = (UnsubscribePacket) p;
			List<Integer> codes = broker.unsubscribe(session, u.getTopicFilters());
			reply(connection, version >= 5 ? new UnsubAckPacket(u.getPacketId(), codes, MqttProperties.EMPTY) : new UnsubAckPacket(u.getPacketId()));
			break;
		}
		case PINGREQ:
			reply(connection, new PingRespPacket());
			break;
		case AUTH:
			reauthenticate(connection, (AuthPacket) p);
			break;
		case DISCONNECT:
			if (version >= 5 && p.getProperties().getSessionExpiryInterval() != null) {
				long wanted = p.getProperties().getSessionExpiryInterval();
				if (session.getExpiryMillis() == 0 && wanted != 0) {
					disconnect(ReasonCode.PROTOCOL_ERROR, "The Session Expiry Interval may not change from 0 to more (MQTT-3.14.2-2)");
					return;
				}
				broker.updateExpiry(session, cap(wanted));
			}
			// MQTT 5.0: the reason 0x04 asks for the will to be published anyway
			if (p.getReasonCode() != ReasonCode.DISCONNECT_WITH_WILL_MESSAGE.getCode()) {
				session.discardWill();
			}
			connection.close();
			break;
		default:
			// a second CONNECT (MQTT-3.1.0-2) or a packet only a server sends
			connection.close();
			break;
		}
	}

	private void connect(HubConnection connection, ConnectPacket c) throws IOException {
		int level = c.getProtocolLevel();
		if (!server.isProtocolSupported(level)) {
			// a client that asks for 5.0 is answered in 5.0, any other in 3.1.1
			version = level == 5 ? 5 : 4;
			refuse(connection, ConnectReturnCode.UNACCEPTABLE_PROTOCOL_VERSION);
			return;
		}
		version = level;
		boolean five = level == 5;
		String clientId = c.getClientId();
		boolean assigned = false;
		if (clientId.isEmpty()) {
			if (!five && !c.isCleanSession()) {
				refuse(connection, ConnectReturnCode.IDENTIFIER_REJECTED);
				return;
			}
			clientId = "parley-mqtt-" + UUID.randomUUID().toString().replace("-", "");
			assigned = true;
		}
		// a login, by password or by an Authentication Method, is not taken without TLS where the client's port requires it
		boolean login = c.getUserName() != null || c.getPassword() != null
				|| five && c.getProperties().getAuthenticationMethod() != null;
		if (login && isRequireTls() && !connection.isSecure()) {
			server.logInfo("A login was refused: TLS is required");
			if (five) {
				refuse5(connection, ReasonCode.NOT_AUTHORIZED.getCode(), MqttProperties.builder().reasonString("TLS is required").build());
			} else {
				refuse(connection, ConnectReturnCode.NOT_AUTHORIZED);
			}
			return;
		}
		if (five && c.getProperties().getAuthenticationMethod() != null) {
			startEnhanced(connection, c, clientId, assigned);
			return;
		}
		ConnectReturnCode denied = authenticate(connection, c);
		if (denied != null) {
			refuse(connection, denied);
			return;
		}
		authUser = c.getUserName();
		finishConnect(connection, c, clientId, assigned, null);
	}

	/**
	 * The client is authenticated: sends it elsewhere if the redirector says so, else makes its session and answers CONNACK
	 *
	 * @param method the Authentication Method the client connected with, or null
	 */
	private void finishConnect(HubConnection connection, ConnectPacket c, String clientId, boolean assigned, String method) throws IOException {
		int level = c.getProtocolLevel();
		boolean five = level == 5;
		MqttRedirector redirector = server.getRedirector();
		if (five && redirector != null) {
			MqttRedirector.Redirect r = redirector.redirect(clientId, authUser);
			if (r != null) {
				refuse5(connection, (r.isPermanent() ? ReasonCode.SERVER_MOVED : ReasonCode.USE_ANOTHER_SERVER).getCode(),
						MqttProperties.builder().serverReference(r.getServerReference()).build());
				return;
			}
		}
		MqttBroker broker = server.getBroker();
		// MQTT 5.0: Clean Start discards the old session; the session lasts past the connection if it has a Session Expiry Interval
		// (the length of that time is handled with step A7b)
		Long expiry = c.getProperties().getSessionExpiryInterval();
		long grantedSeconds = 0;
		boolean ephemeral = c.isCleanSession();
		if (five) {
			long asked = expiry == null ? 0 : expiry;
			ephemeral = asked == 0;
			grantedSeconds = cap(asked) / 1000;
		}
		ClientSession s = new ClientSession(clientId, c.isCleanSession(), ephemeral, level, new Link(connection),
				server.getMaxPendingWriteBytes());
		if (five) {
			s.setExpiryMillis(cap(expiry == null ? 0 : expiry));
			if (c.getProperties().getReceiveMaximum() != null) {
				s.setReceiveMaximum(c.getProperties().getReceiveMaximum());
			}
			if (c.getProperties().getMaximumPacketSize() != null) {
				s.setMaxPacketSize(c.getProperties().getMaximumPacketSize());
			}
		}
		// nothing is sent to the client until CONNACK is written
		s.setReady(false);
		if (c.hasWill()) {
			s.setWill(new ClientSession.Will(c.getWillTopic(), c.getWillMessage(), c.getWillQos(), c.isWillRetain(),
					c.getWillProperties()));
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
		if (five) {
			decoder = new MqttDecoder(5);
		}
		long seconds = c.getKeepAliveSeconds();
		keepAliveMillis = seconds * 1000 * KEEP_ALIVE_GRACE_PERCENT / 100;
		if (keepAliveMillis > 0) {
			connection.setDeadline(System.currentTimeMillis() + keepAliveMillis);
		} else {
			connection.setDeadline(0);
		}
		if (five) {
			MqttProperties.Builder pb = MqttProperties.builder();
			if (method != null) {
				enhancedMethod = method;
				pb.authenticationMethod(method);
			}
			if (Boolean.TRUE.equals(c.getProperties().getRequestResponseInformation()) && !server.getResponseInformation().isEmpty()) {
				pb.responseInformation(server.getResponseInformation());
			}
			if (assigned) {
				pb.assignedClientIdentifier(clientId);
			}
			long asked = expiry == null ? 0 : expiry;
			if (grantedSeconds != asked) {
				pb.sessionExpiryInterval(grantedSeconds);
			}
			if (server.getMaxInflight() < 65535) {
				pb.receiveMaximum(server.getMaxInflight());
			}
			pb.maximumPacketSize(server.getMaxPacketSize());
			if (server.getTopicAliasMaximum() > 0) {
				pb.topicAliasMaximum(server.getTopicAliasMaximum());
			}
			reply(connection, new ConnAckPacket(present, 0, pb.build()));
		} else {
			reply(connection, new ConnAckPacket(present, ConnectReturnCode.ACCEPTED));
		}
		try {
			broker.resume(s);
		} catch (IOException e) {
			server.logError("Could not send the queued messages to " + clientId, e);
			connection.close();
		}
	}

	/** @return null if the client may connect, else the return code to refuse it with */
	private ConnectReturnCode authenticate(HubConnection connection, ConnectPacket c) {
		String user = c.getUserName();
		if (user == null) {
			return server.isAllowAnonymous() ? null : ConnectReturnCode.NOT_AUTHORIZED;
		}
		byte[] raw = c.getPassword();
		char[] password = raw == null ? new char[0] : new String(raw, StandardCharsets.UTF_8).toCharArray();
		PasswordCredential credential = new PasswordCredential(user, password, getRequester());
		try {
			AuthenticationResult result = authenticate(credential);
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

	/** Refuses a MQTT 5.0 client with a reason code (and properties), then closes after CONNACK is written */
	private void refuse5(HubConnection connection, int reasonCode, MqttProperties properties) throws IOException {
		refused = true;
		pendingConnect = null;
		connection.write(MqttBroker.bytes(new ConnAckPacket(false, reasonCode, properties), 5));
		connection.closeAfterFlush();
	}

	// ------------------------------------------------------------------ enhanced authentication

	private void startEnhanced(HubConnection connection, ConnectPacket c, String clientId, boolean assigned) throws IOException {
		String method = c.getProperties().getAuthenticationMethod();
		// AUTH is a MQTT 5.0 packet: from here on the packets are read as such
		decoder = new MqttDecoder(5);
		ServerSaslAuthenticator auth = new ServerSaslAuthenticator(server, this);
		ISaslMechanism mechanism = server.getSaslMechanisms().find(method);
		try {
			if (mechanism == null || !server.getSaslMechanisms().offered(auth, connection.isSecure()).contains(mechanism.getName())) {
				refuse5(connection, ReasonCode.BAD_AUTHENTICATION_METHOD.getCode(), MqttProperties.EMPTY);
				return;
			}
		} catch (IllegalStateException e) {
			// no user registry is set up
			server.logError("A client asked for " + method + " but the server can't check logins: " + e.getMessage());
			refuse5(connection, ReasonCode.UNSPECIFIED_ERROR.getCode(), MqttProperties.EMPTY);
			return;
		}
		pendingConnect = c;
		pendingClientId = clientId;
		pendingAssigned = assigned;
		enhancedMethod = mechanism.getName();
		saslAuth = auth;
		sasl = mechanism.newServer(auth);
		saslRounds = 0;
		advance(connection, sasl.start(c.getProperties().getAuthenticationData()));
	}

	/** A packet from a client whose CONNECT waits for the exchange: only AUTH with the same method continues it */
	private void continueEnhanced(HubConnection connection, MqttPacket p) throws IOException {
		if (!(p instanceof AuthPacket) || p.getReasonCode() != ReasonCode.CONTINUE_AUTHENTICATION.getCode() || !methodMatches(p)) {
			refuse5(connection, ReasonCode.PROTOCOL_ERROR.getCode(), MqttProperties.EMPTY);
			return;
		}
		byte[] data = p.getProperties().getAuthenticationData();
		advance(connection, sasl.respond(data == null ? new byte[0] : data));
	}

	private boolean methodMatches(MqttPacket p) {
		String m = p.getProperties().getAuthenticationMethod();
		return m != null && m.equalsIgnoreCase(enhancedMethod);
	}

	/** An AUTH packet from a connected client: re-authentication (MQTT 5.0, 4.12.1) */
	private void reauthenticate(HubConnection connection, AuthPacket p) throws IOException {
		String used = enhancedMethod;
		if (used == null || !methodMatches(p)) {
			disconnect(ReasonCode.PROTOCOL_ERROR, "AUTH needs the Authentication Method the client connected with");
			return;
		}
		byte[] data = p.getProperties().getAuthenticationData();
		if (p.getReasonCode() == ReasonCode.RE_AUTHENTICATE.getCode()) {
			ISaslMechanism mechanism = server.getSaslMechanisms().find(used);
			if (mechanism == null) {
				disconnect(ReasonCode.BAD_AUTHENTICATION_METHOD, "The method " + used + " is not offered any more");
				return;
			}
			saslAuth = new ServerSaslAuthenticator(server, this);
			sasl = mechanism.newServer(saslAuth);
			saslRounds = 0;
			reauthenticating = true;
			advance(connection, sasl.start(data));
		} else if (p.getReasonCode() == ReasonCode.CONTINUE_AUTHENTICATION.getCode() && reauthenticating && sasl != null) {
			advance(connection, sasl.respond(data == null ? new byte[0] : data));
		} else {
			disconnect(ReasonCode.PROTOCOL_ERROR, "AUTH with reason 0x" + Integer.toHexString(p.getReasonCode()) + " does not fit the exchange");
		}
	}

	private void sendAuth(HubConnection connection, int reasonCode, byte[] data) throws IOException {
		MqttProperties.Builder b = MqttProperties.builder().authenticationMethod(enhancedMethod);
		if (data != null && data.length > 0) {
			b.authenticationData(data);
		}
		connection.write(MqttBroker.bytes(new AuthPacket(reasonCode, b.build()), 5));
	}

	/** Takes the next step of the exchange: a challenge goes to the client, an end finishes the connect or the re-authentication */
	private void advance(HubConnection connection, SaslStep step) throws IOException {
		switch (step.getKind()) {
		case CHALLENGE:
			if (++saslRounds > us.bringardner.parley.net.sasl.SaslServerDriver.MAX_ROUNDS) {
				failExchange(connection, ReasonCode.NOT_AUTHORIZED);
				return;
			}
			sendAuth(connection, ReasonCode.CONTINUE_AUTHENTICATION.getCode(), step.getData());
			return;
		case SUCCESS: {
			AuthenticationResult r = saslAuth.getResult();
			if (r == null) {
				// SCRAM proved the user without a password check
				r = saslAuth.verified(step.getUser());
			}
			if (r.getStatus() != AuthenticationResult.Status.AUTHENTICATED) {
				failExchange(connection, r.getStatus() == AuthenticationResult.Status.UNAVAILABLE ? ReasonCode.UNSPECIFIED_ERROR : ReasonCode.NOT_AUTHORIZED);
				return;
			}
			sasl = null;
			saslAuth = null;
			authUser = step.getUser();
			if (reauthenticating) {
				reauthenticating = false;
				sendAuth(connection, ReasonCode.SUCCESS.getCode(), null);
			} else {
				ConnectPacket c = pendingConnect;
				pendingConnect = null;
				finishConnect(connection, c, pendingClientId, pendingAssigned, enhancedMethod);
			}
			return;
		}
		default:
			if (saslAuth.getResult() == null) {
				if (saslAuth.isUnavailable()) {
					failExchange(connection, ReasonCode.UNSPECIFIED_ERROR);
					return;
				}
				// a wrong SCRAM proof or an unknown user: counted as a refused login
				refuseLogin(enhancedMethod + " failed: " + step.getReason());
			}
			failExchange(connection, ReasonCode.NOT_AUTHORIZED);
		}
	}

	private void failExchange(HubConnection connection, ReasonCode code) throws IOException {
		sasl = null;
		saslAuth = null;
		reauthenticating = false;
		if (session == null) {
			refuse5(connection, code.getCode(), MqttProperties.EMPTY);
		} else {
			disconnect(code, "Authentication failed");
		}
	}

	private void refuse(HubConnection connection, ConnectReturnCode code) throws IOException {
		refused = true;
		connection.write(MqttBroker.bytes(new ConnAckPacket(false, code), version));
		connection.closeAfterFlush();
	}

	private void reply(HubConnection connection, MqttPacket packet) throws IOException {
		if (packet != null) {
			connection.write(MqttBroker.bytes(packet, version));
		}
	}

	/** @return the Session Expiry Interval in seconds as milliseconds, capped by the broker's setting for how long a session is kept */
	private long cap(long seconds) {
		return Math.min(seconds * 1000L, server.getBroker().getOptions().getSessionExpiry());
	}

	/** Replaces a topic alias with the topic name it stands for, or sets it; null if the client was disconnected for misusing it */
	private PublishPacket resolveAlias(PublishPacket pub) {
		int alias = pub.getProperties().getTopicAlias();
		int max = server.getTopicAliasMaximum();
		if (alias == 0 || alias > max) {
			disconnect(ReasonCode.TOPIC_ALIAS_INVALID, "The topic alias " + alias + " is not 1 to " + max);
			return null;
		}
		String topic = pub.getTopicName();
		if (topic.isEmpty()) {
			topic = aliases.get(alias);
			if (topic == null) {
				disconnect(ReasonCode.PROTOCOL_ERROR, "The topic alias " + alias + " was not set");
				return null;
			}
		} else {
			aliases.put(alias, topic);
		}
		MqttProperties.Builder b = MqttProperties.builder();
		MqttProperties props = pub.getProperties();
		for (PropertyId id : props.ids()) {
			if (id != PropertyId.TOPIC_ALIAS) {
				for (Object v : props.getAll(id)) {
					b.add(id, v);
				}
			}
		}
		return new PublishPacket(pub.isDup(), pub.getQos(), pub.isRetain(), topic, pub.getPacketId(), pub.getPayloadBytes(), b.build());
	}

	/** Tells an MQTT 5.0 client why it is disconnected, and closes the connection; an MQTT 3.1.1 client is just closed */
	private void disconnect(ReasonCode reason, String text) {
		server.logWarn(session + " is disconnected: " + text);
		server.getBroker().disconnect(session, reason.getCode());
	}

	/** A connection past its keep alive (or connect time) is closed; an MQTT 5.0 client is told why */
	@Override
	public void onDeadline(HubConnection connection) {
		if (session != null && version >= 5) {
			server.getBroker().disconnect(session, ReasonCode.KEEP_ALIVE_TIMEOUT.getCode());
		} else {
			connection.close();
		}
	}

	/** The keep alive deadline and the connect timeout close the connection; the idle time does not apply */
	@Override
	public void onIdle(HubConnection connection) {
	}

	@Override
	public void onError(HubConnection connection, Throwable error) {
		if (error instanceof Failure || error instanceof java.io.UncheckedIOException) {
			error = error.getCause();
		}
		String who = session == null ? "A connection from " + getRemoteAddress() : String.valueOf(session);
		server.logWarn(who + " is closed because of an error: " + error);
		// the hub only reports a failure of a packet's handling: ending the connection is this protocol's rule
		connection.close();
	}

	@Override
	public void onClose(HubConnection connection) {
		if (session != null) {
			MqttBroker broker = server.getBroker();
			if (broker != null) {
				broker.disconnected(session);
			}
		}
	}

	private static class Link implements ClientSession.Link {
		private final HubConnection connection;

		Link(HubConnection connection) {
			this.connection = connection;
		}

		@Override
		public void send(byte[] data) throws IOException {
			connection.write(data);
		}

		@Override
		public long getPendingBytes() {
			return connection.getPendingBytes();
		}

		@Override
		public void close() {
			connection.close();
		}

		@Override
		public void closeAfterFlush() {
			connection.closeAfterFlush();
		}
	}
}
