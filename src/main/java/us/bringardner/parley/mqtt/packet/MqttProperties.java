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

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.EnumMap;
import java.util.List;
import java.util.Map;

/**
 * The properties of an MQTT 5.0 packet: an immutable map from {@link PropertyId} to a value (to a list of values, for the
 * properties that may repeat). The types of the values are given by {@link PropertyId.Type}. The getters and builder methods
 * named for each property are wrappers over the map.
 *
 * @author Tony Bringardner
 */
public final class MqttProperties {

	/** A User Property: a name and a value */
	public static final class Pair {
		private final String name;
		private final String value;

		public Pair(String name, String value) {
			this.name = MqttText.requireString(name);
			this.value = MqttText.requireString(value);
		}

		public String getName() {
			return name;
		}

		public String getValue() {
			return value;
		}

		@Override
		public boolean equals(Object o) {
			return o instanceof Pair && ((Pair) o).name.equals(name) && ((Pair) o).value.equals(value);
		}

		@Override
		public int hashCode() {
			return name.hashCode() * 31 + value.hashCode();
		}

		@Override
		public String toString() {
			return name + "=" + value;
		}
	}

	public static final MqttProperties EMPTY = new MqttProperties(new EnumMap<>(PropertyId.class));

	private final Map<PropertyId, List<Object>> values;

	private MqttProperties(Map<PropertyId, List<Object>> values) {
		this.values = values;
	}

	public static Builder builder() {
		return new Builder();
	}

	/** @return a builder that starts with these properties */
	public Builder toBuilder() {
		Builder b = new Builder();
		for (Map.Entry<PropertyId, List<Object>> e : values.entrySet()) {
			for (Object v : e.getValue()) {
				b.add(e.getKey(), v);
			}
		}
		return b;
	}

	/** @return these properties with only the ones given, in the same order */
	public MqttProperties only(PropertyId... keep) {
		if (values.isEmpty()) {
			return this;
		}
		Builder b = new Builder();
		java.util.Set<PropertyId> wanted = java.util.EnumSet.noneOf(PropertyId.class);
		wanted.addAll(Arrays.asList(keep));
		for (Map.Entry<PropertyId, List<Object>> e : values.entrySet()) {
			if (wanted.contains(e.getKey())) {
				for (Object v : e.getValue()) {
					b.add(e.getKey(), v);
				}
			}
		}
		return b.build();
	}

	public boolean isEmpty() {
		return values.isEmpty();
	}

	public boolean has(PropertyId id) {
		return values.containsKey(id);
	}

	/** @return the properties present, in the order of the table */
	public List<PropertyId> ids() {
		return Collections.unmodifiableList(new ArrayList<>(values.keySet()));
	}

	/** @return the first value of the property, or null */
	public Object get(PropertyId id) {
		List<Object> l = values.get(id);
		return l == null ? null : l.get(0);
	}

	/** @return every value of the property, in the order given; empty if it is not present */
	public List<Object> getAll(PropertyId id) {
		List<Object> l = values.get(id);
		return l == null ? List.of() : Collections.unmodifiableList(l);
	}

	// ------------------------------------------------------------------ typed getters

	private Integer integer(PropertyId id) {
		return (Integer) get(id);
	}

	private Long number(PropertyId id) {
		return (Long) get(id);
	}

	private String text(PropertyId id) {
		return (String) get(id);
	}

	private Boolean flag(PropertyId id) {
		Integer v = integer(id);
		return v == null ? null : v != 0;
	}

	/** @return 0 for unspecified bytes, 1 for UTF-8 text; null if absent */
	public Integer getPayloadFormatIndicator() {
		return integer(PropertyId.PAYLOAD_FORMAT_INDICATOR);
	}

	/** @return seconds */
	public Long getMessageExpiryInterval() {
		return number(PropertyId.MESSAGE_EXPIRY_INTERVAL);
	}

	public String getContentType() {
		return text(PropertyId.CONTENT_TYPE);
	}

	public String getResponseTopic() {
		return text(PropertyId.RESPONSE_TOPIC);
	}

	public byte[] getCorrelationData() {
		byte[] v = (byte[]) get(PropertyId.CORRELATION_DATA);
		return v == null ? null : v.clone();
	}

	/** @return the first subscription identifier, or null */
	public Integer getSubscriptionIdentifier() {
		return integer(PropertyId.SUBSCRIPTION_IDENTIFIER);
	}

	public List<Integer> getSubscriptionIdentifiers() {
		List<Integer> ret = new ArrayList<>();
		for (Object o : getAll(PropertyId.SUBSCRIPTION_IDENTIFIER)) {
			ret.add((Integer) o);
		}
		return ret;
	}

	/** @return seconds */
	public Long getSessionExpiryInterval() {
		return number(PropertyId.SESSION_EXPIRY_INTERVAL);
	}

	public String getAssignedClientIdentifier() {
		return text(PropertyId.ASSIGNED_CLIENT_IDENTIFIER);
	}

	/** @return seconds */
	public Integer getServerKeepAlive() {
		return integer(PropertyId.SERVER_KEEP_ALIVE);
	}

	public String getAuthenticationMethod() {
		return text(PropertyId.AUTHENTICATION_METHOD);
	}

	public byte[] getAuthenticationData() {
		byte[] v = (byte[]) get(PropertyId.AUTHENTICATION_DATA);
		return v == null ? null : v.clone();
	}

	public Boolean getRequestProblemInformation() {
		return flag(PropertyId.REQUEST_PROBLEM_INFORMATION);
	}

	/** @return seconds */
	public Long getWillDelayInterval() {
		return number(PropertyId.WILL_DELAY_INTERVAL);
	}

	public Boolean getRequestResponseInformation() {
		return flag(PropertyId.REQUEST_RESPONSE_INFORMATION);
	}

	public String getResponseInformation() {
		return text(PropertyId.RESPONSE_INFORMATION);
	}

	public String getServerReference() {
		return text(PropertyId.SERVER_REFERENCE);
	}

	public String getReasonString() {
		return text(PropertyId.REASON_STRING);
	}

	public Integer getReceiveMaximum() {
		return integer(PropertyId.RECEIVE_MAXIMUM);
	}

	public Integer getTopicAliasMaximum() {
		return integer(PropertyId.TOPIC_ALIAS_MAXIMUM);
	}

	public Integer getTopicAlias() {
		return integer(PropertyId.TOPIC_ALIAS);
	}

	/** @return 0 or 1; null if absent (the server then allows QoS 2) */
	public Integer getMaximumQos() {
		return integer(PropertyId.MAXIMUM_QOS);
	}

	public Boolean getRetainAvailable() {
		return flag(PropertyId.RETAIN_AVAILABLE);
	}

	public List<Pair> getUserProperties() {
		List<Pair> ret = new ArrayList<>();
		for (Object o : getAll(PropertyId.USER_PROPERTY)) {
			ret.add((Pair) o);
		}
		return ret;
	}

	public Long getMaximumPacketSize() {
		return number(PropertyId.MAXIMUM_PACKET_SIZE);
	}

	public Boolean getWildcardSubscriptionAvailable() {
		return flag(PropertyId.WILDCARD_SUBSCRIPTION_AVAILABLE);
	}

	public Boolean getSubscriptionIdentifierAvailable() {
		return flag(PropertyId.SUBSCRIPTION_IDENTIFIER_AVAILABLE);
	}

	public Boolean getSharedSubscriptionAvailable() {
		return flag(PropertyId.SHARED_SUBSCRIPTION_AVAILABLE);
	}

	@Override
	public boolean equals(Object o) {
		if (!(o instanceof MqttProperties)) {
			return false;
		}
		MqttProperties other = (MqttProperties) o;
		if (!values.keySet().equals(other.values.keySet())) {
			return false;
		}
		for (PropertyId id : values.keySet()) {
			List<Object> a = values.get(id);
			List<Object> b = other.values.get(id);
			if (a.size() != b.size()) {
				return false;
			}
			for (int i = 0; i < a.size(); i++) {
				Object x = a.get(i);
				Object y = b.get(i);
				if (x instanceof byte[] ? !Arrays.equals((byte[]) x, (byte[]) y) : !x.equals(y)) {
					return false;
				}
			}
		}
		return true;
	}

	@Override
	public int hashCode() {
		return values.keySet().hashCode();
	}

	@Override
	public String toString() {
		StringBuilder b = new StringBuilder("{");
		for (Map.Entry<PropertyId, List<Object>> e : values.entrySet()) {
			if (b.length() > 1) {
				b.append(", ");
			}
			b.append(e.getKey().getCamelName()).append('=');
			List<Object> l = e.getValue();
			for (int i = 0; i < l.size(); i++) {
				b.append(i > 0 ? "," : "").append(l.get(i) instanceof byte[] ? ((byte[]) l.get(i)).length + " bytes" : l.get(i));
			}
		}
		return b.append('}').toString();
	}

	/** Makes an {@link MqttProperties}; a value is checked against the type of its property when it is added */
	public static final class Builder {
		private final Map<PropertyId, List<Object>> values = new EnumMap<>(PropertyId.class);

		private Builder() {
		}

		/**
		 * Adds a value; for a property that may repeat the value is added to the others, for any other it replaces the one there
		 *
		 * @throws IllegalArgumentException if the value is not of the type the property has
		 */
		public Builder add(PropertyId id, Object value) {
			Object v = check(id, value);
			List<Object> l = values.computeIfAbsent(id, k -> new ArrayList<>());
			if (!l.isEmpty() && id != PropertyId.USER_PROPERTY && id != PropertyId.SUBSCRIPTION_IDENTIFIER) {
				l.clear();
			}
			l.add(v);
			return this;
		}

		/** Sets the single value of a property, replacing what was there */
		public Builder set(PropertyId id, Object value) {
			values.remove(id);
			return add(id, value);
		}

		public Builder remove(PropertyId id) {
			values.remove(id);
			return this;
		}

		private static Object check(PropertyId id, Object value) {
			if (value == null) {
				throw new IllegalArgumentException("The value of " + id + " is required");
			}
			switch (id.getType()) {
			case BYTE:
				return range(id, value, 0, 255);
			case TWO_BYTE:
				return range(id, value, 0, 65535);
			case VARIABLE:
				return range(id, value, 0, 268_435_455);
			case FOUR_BYTE:
				if (!(value instanceof Number)) {
					throw new IllegalArgumentException(id + " needs a number");
				}
				long l = ((Number) value).longValue();
				if (l < 0 || l > 0xffffffffL) {
					throw new IllegalArgumentException(id + " is 0 to 4294967295: " + l);
				}
				return l;
			case STRING:
				return MqttText.requireString(String.valueOf(value));
			case BINARY:
				if (!(value instanceof byte[]) || ((byte[]) value).length > 65535) {
					throw new IllegalArgumentException(id + " needs at most 65535 bytes");
				}
				return ((byte[]) value).clone();
			default:
				if (!(value instanceof Pair)) {
					throw new IllegalArgumentException(id + " needs a name and a value");
				}
				return value;
			}
		}

		private static Integer range(PropertyId id, Object value, int min, int max) {
			if (!(value instanceof Number)) {
				throw new IllegalArgumentException(id + " needs a number");
			}
			long v = ((Number) value).longValue();
			if (v < min || v > max) {
				throw new IllegalArgumentException(id + " is " + min + " to " + max + ": " + v);
			}
			return (int) v;
		}

		public Builder payloadFormatIndicator(int v) {
			return set(PropertyId.PAYLOAD_FORMAT_INDICATOR, v);
		}

		public Builder messageExpiryInterval(long seconds) {
			return set(PropertyId.MESSAGE_EXPIRY_INTERVAL, seconds);
		}

		public Builder contentType(String v) {
			return set(PropertyId.CONTENT_TYPE, v);
		}

		public Builder responseTopic(String v) {
			return set(PropertyId.RESPONSE_TOPIC, v);
		}

		public Builder correlationData(byte[] v) {
			return set(PropertyId.CORRELATION_DATA, v);
		}

		/** Adds a subscription identifier (1 to 268435455); may be called more than once for a PUBLISH */
		public Builder subscriptionIdentifier(int v) {
			if (v < 1) {
				throw new IllegalArgumentException("A subscription identifier is 1 or more");
			}
			return add(PropertyId.SUBSCRIPTION_IDENTIFIER, v);
		}

		public Builder sessionExpiryInterval(long seconds) {
			return set(PropertyId.SESSION_EXPIRY_INTERVAL, seconds);
		}

		public Builder assignedClientIdentifier(String v) {
			return set(PropertyId.ASSIGNED_CLIENT_IDENTIFIER, v);
		}

		public Builder serverKeepAlive(int seconds) {
			return set(PropertyId.SERVER_KEEP_ALIVE, seconds);
		}

		public Builder authenticationMethod(String v) {
			return set(PropertyId.AUTHENTICATION_METHOD, v);
		}

		public Builder authenticationData(byte[] v) {
			return set(PropertyId.AUTHENTICATION_DATA, v);
		}

		public Builder requestProblemInformation(boolean v) {
			return set(PropertyId.REQUEST_PROBLEM_INFORMATION, v ? 1 : 0);
		}

		public Builder willDelayInterval(long seconds) {
			return set(PropertyId.WILL_DELAY_INTERVAL, seconds);
		}

		public Builder requestResponseInformation(boolean v) {
			return set(PropertyId.REQUEST_RESPONSE_INFORMATION, v ? 1 : 0);
		}

		public Builder responseInformation(String v) {
			return set(PropertyId.RESPONSE_INFORMATION, v);
		}

		public Builder serverReference(String v) {
			return set(PropertyId.SERVER_REFERENCE, v);
		}

		public Builder reasonString(String v) {
			return set(PropertyId.REASON_STRING, v);
		}

		public Builder receiveMaximum(int v) {
			return set(PropertyId.RECEIVE_MAXIMUM, v);
		}

		public Builder topicAliasMaximum(int v) {
			return set(PropertyId.TOPIC_ALIAS_MAXIMUM, v);
		}

		public Builder topicAlias(int v) {
			return set(PropertyId.TOPIC_ALIAS, v);
		}

		public Builder maximumQos(int v) {
			return set(PropertyId.MAXIMUM_QOS, v);
		}

		public Builder retainAvailable(boolean v) {
			return set(PropertyId.RETAIN_AVAILABLE, v ? 1 : 0);
		}

		/** Adds a user property; may be called any number of times */
		public Builder userProperty(String name, String value) {
			return add(PropertyId.USER_PROPERTY, new Pair(name, value));
		}

		public Builder maximumPacketSize(long v) {
			return set(PropertyId.MAXIMUM_PACKET_SIZE, v);
		}

		public Builder wildcardSubscriptionAvailable(boolean v) {
			return set(PropertyId.WILDCARD_SUBSCRIPTION_AVAILABLE, v ? 1 : 0);
		}

		public Builder subscriptionIdentifierAvailable(boolean v) {
			return set(PropertyId.SUBSCRIPTION_IDENTIFIER_AVAILABLE, v ? 1 : 0);
		}

		public Builder sharedSubscriptionAvailable(boolean v) {
			return set(PropertyId.SHARED_SUBSCRIPTION_AVAILABLE, v ? 1 : 0);
		}

		public MqttProperties build() {
			if (values.isEmpty()) {
				return EMPTY;
			}
			Map<PropertyId, List<Object>> copy = new EnumMap<>(PropertyId.class);
			for (Map.Entry<PropertyId, List<Object>> e : values.entrySet()) {
				copy.put(e.getKey(), Collections.unmodifiableList(new ArrayList<>(e.getValue())));
			}
			return new MqttProperties(Collections.unmodifiableMap(copy));
		}
	}

}
