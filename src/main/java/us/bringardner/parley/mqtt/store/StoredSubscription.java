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

import java.util.Objects;

/**
 * What the store keeps for one subscription of a session: the QoS granted and the MQTT 5.0 options. A subscription made by a
 * MQTT 3.1.1 client, or read from a record written before the options existed, has the default options.
 *
 * @author Tony Bringardner
 */
public final class StoredSubscription {

	/** The QoS only; the default options */
	public static StoredSubscription of(int qos) {
		return new StoredSubscription(qos, false, false, 0, 0);
	}

	private final int qos;
	private final boolean noLocal;
	private final boolean retainAsPublished;
	private final int retainHandling;
	private final int identifier;

	/**
	 * @param retainHandling 0, 1 or 2 as in the MQTT 5.0 subscription options
	 * @param identifier the Subscription Identifier, or 0 if there is none
	 */
	public StoredSubscription(int qos, boolean noLocal, boolean retainAsPublished, int retainHandling, int identifier) {
		this.qos = qos;
		this.noLocal = noLocal;
		this.retainAsPublished = retainAsPublished;
		this.retainHandling = retainHandling;
		this.identifier = identifier;
	}

	public int getQos() {
		return qos;
	}

	public boolean isNoLocal() {
		return noLocal;
	}

	public boolean isRetainAsPublished() {
		return retainAsPublished;
	}

	public int getRetainHandling() {
		return retainHandling;
	}

	/** @return the Subscription Identifier, or 0 if there is none */
	public int getIdentifier() {
		return identifier;
	}

	/** @return true if every option has its default, so the old record can hold it */
	boolean isPlain() {
		return !noLocal && !retainAsPublished && retainHandling == 0 && identifier == 0;
	}

	@Override
	public boolean equals(Object o) {
		if (!(o instanceof StoredSubscription)) {
			return false;
		}
		StoredSubscription s = (StoredSubscription) o;
		return qos == s.qos && noLocal == s.noLocal && retainAsPublished == s.retainAsPublished
				&& retainHandling == s.retainHandling && identifier == s.identifier;
	}

	@Override
	public int hashCode() {
		return Objects.hash(qos, noLocal, retainAsPublished, retainHandling, identifier);
	}

	@Override
	public String toString() {
		return "qos " + qos + (noLocal ? " noLocal" : "") + (retainAsPublished ? " retainAsPublished" : "")
				+ (retainHandling != 0 ? " retainHandling " + retainHandling : "") + (identifier != 0 ? " id " + identifier : "");
	}
}
