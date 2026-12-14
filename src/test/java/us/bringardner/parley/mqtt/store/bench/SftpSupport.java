/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *  http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */
package us.bringardner.parley.mqtt.store.bench;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Collections;
import java.util.Properties;

import org.apache.sshd.common.file.virtualfs.VirtualFileSystemFactory;
import org.apache.sshd.server.SshServer;
import org.apache.sshd.server.keyprovider.SimpleGeneratorHostKeyProvider;
import org.apache.sshd.sftp.server.SftpSubsystemFactory;

import us.bringardner.parley.files.FileSource;
import us.bringardner.parley.files.FileSourceFactory;
import us.bringardner.parley.files.sftp.SftpFileSourceFactory;

/**
 * Starts an Apache MINA SSHD SFTP server on the loopback address, rooted in a temporary directory,
 * and connects the parley-files-sftp FileSource to it (through its MINA provider). It stands in for
 * a remote FileSource: every call is a round trip over a real SSH channel, but the network is the
 * loopback. It is not the Parley SSH server.
 *
 * @author Tony Bringardner
 */
final class SftpSupport {

	private static SshServer server;
	private static SftpFileSourceFactory factory;

	private SftpSupport() {
	}

	/** @return a directory (not yet created) in the server's root; the server runs until the JVM ends */
	static synchronized FileSource connect() throws IOException {
		try {
			if (factory == null) {
				Path root = Files.createTempDirectory("mqttsftp");
				root.toFile().deleteOnExit();
				server = SshServer.setUpDefaultServer();
				server.setHost("127.0.0.1");
				server.setPort(0);
				server.setKeyPairProvider(new SimpleGeneratorHostKeyProvider(root.resolve("hostkey.ser")));
				server.setPasswordAuthenticator((user, password, session) -> true);
				server.setSubsystemFactories(Collections.singletonList(new SftpSubsystemFactory()));
				server.setFileSystemFactory(new VirtualFileSystemFactory(root));
				server.start();
				Runtime.getRuntime().addShutdownHook(new Thread(() -> {
					try {
						server.stop(true);
					} catch (IOException e) {
						// nothing to do at exit
					}
				}));

				factory = (SftpFileSourceFactory) FileSourceFactory.getFileSourceFactory(SftpFileSourceFactory.FACTORY_ID);
				Properties p = factory.getConnectProperties();
				p.setProperty(SftpFileSourceFactory.PROP_HOST, "127.0.0.1");
				p.setProperty(SftpFileSourceFactory.PROP_PORT, String.valueOf(server.getPort()));
				p.setProperty(SftpFileSourceFactory.PROP_USER, "bench");
				p.setProperty(SftpFileSourceFactory.PROP_PASSWORD, "bench");
				p.setProperty(SftpFileSourceFactory.PROP_AUTH, SftpFileSourceFactory.AUTH_PASSWORD);
				p.setProperty(SftpFileSourceFactory.PROP_STRICT_HOST_KEY_CHECKING, "no");
				p.setProperty(SftpFileSourceFactory.PROP_IMPLEMENTATION, "mina");
				if (!factory.connect(p)) {
					throw new IOException("Cannot connect to the SFTP server");
				}
			}
			return factory.createFileSource("/bench-" + System.nanoTime());
		} catch (IOException e) {
			throw e;
		} catch (Exception e) {
			throw new IOException(e);
		}
	}
}
