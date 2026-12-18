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

import java.util.List;

import us.bringardner.parley.core.SecureBaseObject;
import us.bringardner.parley.core.setting.SettingDescriptor;
import us.bringardner.parley.core.setting.SettingSections;
import us.bringardner.parley.core.setting.SettingType;

/**
 * The descriptors of the TLS settings a broker and a client have from SecureBaseObject (the framework does not describe them), so a
 * tool that edits settings can set up the TLS port and the client certificate.
 *
 * @author Tony Bringardner
 */
final class TlsDescriptors {

	private TlsDescriptors() {
	}

	/**
	 * Adds the descriptors of the TLS settings of o
	 *
	 * @param what what the settings are for, in the descriptions: "the broker's port" or "the connection to the broker"
	 * @param fromClient false for a server: it describes whether its port uses TLS and its key store (file, password and type) once, in
	 *                     its base class, so they are not listed a second time
	 */
	static void addTo(List<SettingDescriptor> list, SecureBaseObject o, String what, boolean fromClient) {
		if (fromClient) {
			list.add(SettingDescriptor.builder(SecureBaseObject.PROPERTY_SECURE, SettingType.TRUE_FALSE)
				.section(SettingSections.TLS)
					.label("Use TLS")
					.description("Use TLS for " + what + ". It is all or nothing: a port is either TLS or plain.")
					.defaultValue("false")
					.setter(v -> o.setSecure(Boolean.parseBoolean(v.trim())))
					.getter(() -> String.valueOf(o.isSecure()))
					.build());
		}
		if (fromClient) {
			list.add(SettingDescriptor.builder(SecureBaseObject.PROPERTY_KEY_STORE_NAME, SettingType.FILE_PATH)
				.section(SettingSections.TLS)
					.label("Key store")
					.description("The key store file with the certificate and private key (a broker needs one for TLS; a client needs one only to send a certificate).")
					.setter(o::setKeyStoreFileName)
					.getter(o::getKeyStoreFileName)
					.build());
			list.add(SettingDescriptor.builder(SecureBaseObject.PROPERTY_PASS_PHRASE, SettingType.SECRET)
				.section(SettingSections.TLS)
					.label("Key store password")
					.description("The key store's password.")
					.setter(o::setKeyStorePassword)
					.getter(o::getKeyStorePassword)
					.build());
			list.add(SettingDescriptor.builder(SecureBaseObject.PROPERTY_KEY_STORE_TYPE, SettingType.TEXT)
				.section(SettingSections.TLS)
					.label("Key store type")
					.description("The type of the key store file, such as PKCS12 or JKS.")
					.defaultValue(o.getKeyStoreType())
					.advanced(true)
					.setter(o::setKeyStoreType)
					.getter(o::getKeyStoreType)
					.build());
		}
		list.add(SettingDescriptor.builder(SecureBaseObject.PROPERTY_ALGORITHM, SettingType.TEXT)
				.section(SettingSections.TLS)
				.label("Key manager algorithm")
				.description("The algorithm of the key manager factory.")
				.defaultValue(o.getAlgorithm())
				.advanced(true)
				.setter(o::setAlgorithm)
				.getter(o::getAlgorithm)
				.build());
		list.add(SettingDescriptor.builder(SecureBaseObject.PROPERTY_PROTOCOL, SettingType.TEXT)
				.section(SettingSections.TLS)
				.label("TLS protocol")
				.description("The protocol of the SSL context, such as TLS or TLSv1.3.")
				.defaultValue(o.getProtocol())
				.advanced(true)
				.setter(o::setProtocol)
				.getter(o::getProtocol)
				.build());
	}
}
