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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import us.bringardner.parley.files.FileSource;
import us.bringardner.parley.files.memory.MemoryFileSourceFactory;
import us.bringardner.parley.mqtt.MqttServer;
import us.bringardner.parley.mqtt.packet.AuthPacket;
import us.bringardner.parley.mqtt.packet.ConnAckPacket;
import us.bringardner.parley.mqtt.packet.ConnectPacket;
import us.bringardner.parley.mqtt.packet.DisconnectPacket;
import us.bringardner.parley.mqtt.packet.MqttPacket;
import us.bringardner.parley.mqtt.packet.MqttProperties;
import us.bringardner.parley.net.server.FileUserRegistry;

/**
 * What the broker does with AUTH packets that don't fit the exchange, on real sockets with the bare client.
 *
 * @author Tony Bringardner
 */
class Mqtt5AuthProtocolTest {

	private final List<MqttServer> servers = new ArrayList<>();
	private final List<MqttTestClient> clients = new ArrayList<>();

	private MqttServer start(boolean withUsers) throws IOException {
		FileSource root = new MemoryFileSourceFactory().createFileSource("/mqtt5ap-test-" + System.nanoTime());
		root.mkdirs();
		MqttServer s = new MqttServer();
		s.setPort(0);
		s.setDataStore(root);
		s.setAllowAnonymous(!withUsers);
		if (withUsers) {
			s.setUserRegistry(new FileUserRegistry() {
				{
					load(Arrays.asList("tony,secret,"));
				}
			});
		}
		servers.add(s);
		s.startAndWait(15000);
		return s;
	}

	private MqttTestClient client(MqttServer s) throws IOException {
		MqttTestClient c = new MqttTestClient(s.getLocalPort());
		clients.add(c);
		c.useVersion(5);
		return c;
	}

	@AfterEach
	void cleanUp() throws Exception {
		for (MqttTestClient c : clients) {
			c.close();
		}
		clients.clear();
		for (MqttServer s : servers) {
			if (s.isRunning()) {
				s.stop();
				long end = System.currentTimeMillis() + 15000;
				while (s.isRunning() && System.currentTimeMillis() < end) {
					Thread.sleep(20);
				}
			}
		}
		servers.clear();
	}

	private static ConnectPacket.Builder connect(String id) {
		return ConnectPacket.builder().protocolLevel(5).clientId(id).cleanSession(true).keepAliveSeconds(0);
	}

	@Test
	void anAuthPacketFromAClientThatConnectedWithoutAMethodIsAProtocolError() throws Exception {
		MqttServer s = start(false);
		MqttTestClient c = client(s);
		assertEquals(0, c.connect(connect("p1").build()).getReasonCode());
		c.send(new AuthPacket(0x19, MqttProperties.builder().authenticationMethod("SCRAM-SHA-256").build()));
		MqttPacket p = c.read();
		assertTrue(p instanceof DisconnectPacket);
		assertEquals(0x82, p.getReasonCode());
	}

	@Test
	void aWrongPacketInTheMiddleOfTheExchangeRefusesTheConnect() throws Exception {
		MqttServer s = start(true);
		MqttTestClient c = client(s);
		c.send(connect("p2").properties(MqttProperties.builder().authenticationMethod("SCRAM-SHA-256").build()).build());
		// the broker asks for the first message with an AUTH challenge
		MqttPacket first = c.read();
		assertTrue(first instanceof AuthPacket, "got " + first);
		assertEquals(0x18, first.getReasonCode());
		assertEquals("SCRAM-SHA-256", first.getProperties().getAuthenticationMethod());
		// a PINGREQ is not part of the exchange
		c.send(new us.bringardner.parley.mqtt.packet.PingReqPacket());
		MqttPacket p = c.read();
		assertTrue(p instanceof ConnAckPacket, "got " + p);
		assertEquals(0x82, p.getReasonCode());
	}

	@Test
	void anAuthPacketWithAnotherMethodInTheExchangeRefusesTheConnect() throws Exception {
		MqttServer s = start(true);
		MqttTestClient c = client(s);
		c.send(connect("p3").properties(MqttProperties.builder().authenticationMethod("SCRAM-SHA-256").build()).build());
		assertTrue(c.read() instanceof AuthPacket);
		c.send(new AuthPacket(0x18, MqttProperties.builder().authenticationMethod("SCRAM-SHA-1").authenticationData(new byte[] { 1 }).build()));
		MqttPacket p = c.read();
		assertTrue(p instanceof ConnAckPacket);
		assertEquals(0x82, p.getReasonCode());
	}
}
