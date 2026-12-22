package us.bringardner.parley.mqtt.server;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.Arrays;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import us.bringardner.parley.files.FileSource;
import us.bringardner.parley.files.memory.MemoryFileSourceFactory;
import us.bringardner.parley.mqtt.MqttServer;
import us.bringardner.parley.mqtt.packet.ConnAckPacket;
import us.bringardner.parley.mqtt.packet.ConnectPacket;
import us.bringardner.parley.mqtt.packet.ConnectReturnCode;
import us.bringardner.parley.net.server.FileUserRegistry;
import us.bringardner.parley.net.server.ParleyListener;

/** A login on a port that requires TLS is refused in the clear; a client that doesn't log in is not. */
class MqttRequireTlsTest {

	@TempDir
	Path temp;

	private MqttServer server;

	@AfterEach
	void cleanUp() throws Exception {
		if (server != null) {
			server.stop();
			long end = System.currentTimeMillis() + 15000;
			while (server.isRunning() && System.currentTimeMillis() < end) {
				Thread.sleep(20);
			}
		}
	}

	private void start() throws Exception {
		Path keys = temp.resolve("keys.p12");
		Process keytool = new ProcessBuilder(Path.of(System.getProperty("java.home"), "bin", "keytool").toString(), "-genkeypair", "-alias", "broker",
				"-keyalg", "RSA", "-keysize", "2048", "-dname", "CN=localhost", "-validity", "2", "-storetype", "PKCS12", "-keystore", keys.toString(),
				"-storepass", "changeit").redirectErrorStream(true).start();
		keytool.getInputStream().readAllBytes();
		assertEquals(0, keytool.waitFor());
		FileSource root = new MemoryFileSourceFactory().createFileSource("/require-tls-test-" + System.nanoTime());
		root.mkdirs();
		server = new MqttServer();
		server.setPort(0);
		server.setDataStore(root);
		server.setAllowAnonymous(true);
		server.setUserRegistry(new FileUserRegistry() {
			{
				load(Arrays.asList("tony,secret,"));
			}
		});
		server.setKeyStoreType("PKCS12");
		server.setKeyStoreFileName(keys.toString());
		server.setKeyStorePassword("changeit");
		server.addListener("strict", 0, null, false).setRequireTls(true);
		server.startAndWait(15000);
	}

	private int port(String name) {
		for (ParleyListener l : server.getListeners()) {
			if (l.getName().equals(name)) {
				return l.getLocalPort();
			}
		}
		throw new AssertionError("no port " + name);
	}

	private ConnectReturnCode connect(String portName, int level, boolean login) throws IOException {
		ConnectPacket.Builder b = ConnectPacket.builder().clientId("c" + System.nanoTime()).cleanSession(true).keepAliveSeconds(0).protocolLevel(level);
		if (login) {
			b.userName("tony").password("secret".getBytes(StandardCharsets.UTF_8));
		}
		try (MqttTestClient c = new MqttTestClient(port(portName))) {
			if (level == 5) {
				c.useVersion(5);
			}
			c.send(b.build());
			return ((ConnAckPacket) c.read()).getReturnCode();
		}
	}

	@Test
	void aLoginNeedsTlsOnlyWhereThePortRequiresIt() throws Exception {
		start();
		for (int level : new int[] { 4, 5 }) {
			assertEquals(ConnectReturnCode.NOT_AUTHORIZED, connect("strict", level, true), "level " + level);
			assertEquals(ConnectReturnCode.ACCEPTED, connect("strict", level, false), "no login, level " + level);
			assertEquals(ConnectReturnCode.ACCEPTED, connect(ParleyListener.MAIN, level, true), "level " + level);
		}
	}
}
