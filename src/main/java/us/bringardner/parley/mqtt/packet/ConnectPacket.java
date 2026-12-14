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
package us.bringardner.parley.mqtt.packet;

/**
 * CONNECT (MQTT 3.1.1, section 3.1): the first packet a client sends. Build one with
 * {@link #builder()}.
 *
 * @author Tony Bringardner
 */
public class ConnectPacket extends MqttPacket {

	/** The protocol name of MQTT 3.1.1 and 5.0 */
	public static final String PROTOCOL_NAME = "MQTT";
	/** The protocol level of MQTT 3.1.1 */
	public static final int PROTOCOL_LEVEL_3_1_1 = 4;
	/** The protocol level of MQTT 5.0 */
	public static final int PROTOCOL_LEVEL_5 = 5;

	private final int protocolLevel;
	private final boolean cleanSession;
	private final int keepAliveSeconds;
	private final String clientId;
	private final String willTopic;
	private final byte[] willMessage;
	private final int willQos;
	private final boolean willRetain;
	private final String userName;
	private final byte[] password;
	private final MqttProperties willProperties;

	protected ConnectPacket(Builder b) {
		super(MqttPacketType.CONNECT, 0, b.properties);
		this.willProperties = b.willProperties == null ? MqttProperties.EMPTY : b.willProperties;
		if (b.protocolLevel < 0 || b.protocolLevel > 255) {
			throw new IllegalArgumentException("Protocol level " + b.protocolLevel + " is not 0 to 255");
		}
		if (b.keepAliveSeconds < 0 || b.keepAliveSeconds > 65535) {
			throw new IllegalArgumentException("Keep alive " + b.keepAliveSeconds + " is not 0 to 65535");
		}
		this.protocolLevel = b.protocolLevel;
		this.cleanSession = b.cleanSession;
		this.keepAliveSeconds = b.keepAliveSeconds;
		this.clientId = MqttText.requireString(b.clientId == null ? "" : b.clientId);
		if (b.willTopic == null) {
			if (b.willMessage != null || b.willQos != 0 || b.willRetain) {
				throw new IllegalArgumentException("A will message, QoS or retain needs a will topic (MQTT-3.1.2-11, -13, -15)");
			}
		} else {
			MqttText.requireTopicName(b.willTopic);
			if (b.willMessage != null && b.willMessage.length > MqttText.MAX_STRING_BYTES) {
				throw new IllegalArgumentException("A will message is at most 65535 bytes");
			}
		}
		this.willTopic = b.willTopic;
		this.willMessage = b.willTopic == null ? null : (b.willMessage == null ? new byte[0] : b.willMessage.clone());
		this.willQos = requireQos(b.willQos);
		this.willRetain = b.willRetain;
		if (b.userName == null && b.password != null) {
			throw new IllegalArgumentException("A password needs a user name (MQTT-3.1.2-22)");
		}
		this.userName = b.userName == null ? null : MqttText.requireString(b.userName);
		if (b.password != null && b.password.length > MqttText.MAX_STRING_BYTES) {
			throw new IllegalArgumentException("A password is at most 65535 bytes");
		}
		this.password = b.password == null ? null : b.password.clone();
	}

	public static Builder builder() {
		return new Builder();
	}

	/** @return the protocol level the client asked for, 4 for MQTT 3.1.1 */
	public int getProtocolLevel() {
		return protocolLevel;
	}

	public boolean isCleanSession() {
		return cleanSession;
	}

	/** The same flag, under its MQTT 5.0 name */
	public boolean isCleanStart() {
		return cleanSession;
	}

	/** @return the MQTT 5.0 properties of the will, empty if there are none */
	public MqttProperties getWillProperties() {
		return willProperties;
	}

	/** @return seconds, 0 for no keep alive */
	public int getKeepAliveSeconds() {
		return keepAliveSeconds;
	}

	/** @return the client identifier, empty when the client asked the server to choose */
	public String getClientId() {
		return clientId;
	}

	public boolean hasWill() {
		return willTopic != null;
	}

	/** @return the will topic, null when there is no will */
	public String getWillTopic() {
		return willTopic;
	}

	/** @return a copy of the will message, null when there is no will */
	public byte[] getWillMessage() {
		return willMessage == null ? null : willMessage.clone();
	}

	public int getWillQos() {
		return willQos;
	}

	public boolean isWillRetain() {
		return willRetain;
	}

	/** @return the user name, null when the client sent none */
	public String getUserName() {
		return userName;
	}

	/** @return a copy of the password, null when the client sent none */
	public byte[] getPassword() {
		return password == null ? null : password.clone();
	}

	@Override
	public String toString() {
		return "CONNECT clientId=" + clientId + " cleanSession=" + cleanSession + " keepAlive=" + keepAliveSeconds
				+ (willTopic == null ? "" : " will=" + willTopic) + (userName == null ? "" : " user=" + userName);
	}

	/** Collects the fields of a CONNECT; the defaults are an MQTT 3.1.1 clean session, no keep alive, an empty client identifier */
	public static class Builder {
		private int protocolLevel = PROTOCOL_LEVEL_3_1_1;
		private boolean cleanSession = true;
		private int keepAliveSeconds;
		private String clientId = "";
		private String willTopic;
		private byte[] willMessage;
		private int willQos;
		private boolean willRetain;
		private String userName;
		private byte[] password;
		private MqttProperties properties;
		private MqttProperties willProperties;

		/** MQTT 5.0: the properties of CONNECT */
		public Builder properties(MqttProperties v) {
			properties = v;
			return this;
		}

		/** MQTT 5.0: the properties of the will */
		public Builder willProperties(MqttProperties v) {
			willProperties = v;
			return this;
		}

		public Builder protocolLevel(int v) {
			protocolLevel = v;
			return this;
		}

		public Builder cleanSession(boolean v) {
			cleanSession = v;
			return this;
		}

		public Builder keepAliveSeconds(int v) {
			keepAliveSeconds = v;
			return this;
		}

		public Builder clientId(String v) {
			clientId = v;
			return this;
		}

		/** Sets the will; a null topic means no will */
		public Builder will(String topic, byte[] message, int qos, boolean retain) {
			willTopic = topic;
			willMessage = message;
			willQos = qos;
			willRetain = retain;
			return this;
		}

		public Builder userName(String v) {
			userName = v;
			return this;
		}

		public Builder password(byte[] v) {
			password = v;
			return this;
		}

		/** @throws IllegalArgumentException if the fields break a rule of the specification */
		public ConnectPacket build() {
			return new ConnectPacket(this);
		}
	}
}
