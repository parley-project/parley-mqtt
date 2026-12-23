package us.bringardner.parley.mqtt;

import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.net.ServerSocket;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/** How connecting fails */
public class MqttClientConnectTest {

	@Test
	@Timeout(30)
	public void aTlsHandshakeThatNeverAnswersTimesOut() throws Exception {
		// accepts TCP (the backlog) and says nothing
		try (ServerSocket silent = new ServerSocket(0); MqttClient c = MqttClient.create("127.0.0.1", silent.getLocalPort(), "slow")) {
			c.setSecure(true);
			c.setReconnect(false);
			c.setConnectTimeout(500);
			IOException e = assertThrows(IOException.class, c::connectAndWait);
			assertTrue(e.getMessage().contains("handshake"), e.getMessage());
		}
	}

	@Test
	@Timeout(30)
	public void aPortNobodyListensOnFails() throws Exception {
		int port;
		try (ServerSocket s = new ServerSocket(0)) {
			port = s.getLocalPort();
		}
		try (MqttClient c = MqttClient.create("127.0.0.1", port, "nobody")) {
			c.setReconnect(false);
			assertThrows(IOException.class, c::connectAndWait);
		}
	}
}
