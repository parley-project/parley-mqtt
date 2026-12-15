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
package us.bringardner.parley.mqtt.tools;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.PrintStream;
import java.net.ServerSocket;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import us.bringardner.parley.files.FileSource;
import us.bringardner.parley.files.memory.MemoryFileSourceFactory;
import us.bringardner.parley.mqtt.MqttClient;
import us.bringardner.parley.mqtt.MqttServer;
import us.bringardner.parley.net.server.FileUserRegistry;

/**
 * MqttPub and MqttSub against a broker on real sockets.
 *
 * @author Tony Bringardner
 */
class MqttToolsTest {

	@TempDir
	Path temp;

	private final List<MqttServer> servers = new ArrayList<>();
	private final List<MqttClient> clients = new ArrayList<>();

	private MqttServer start(boolean withUsers) throws IOException {
		FileSource root = new MemoryFileSourceFactory().createFileSource("/mqtt-tools-test-" + System.nanoTime());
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

	@AfterEach
	void cleanUp() throws Exception {
		for (MqttClient c : clients) {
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

	/** What a tool printed, and its exit code */
	private static final class Result {
		int code = -1;
		final ByteArrayOutputStream outBytes = new ByteArrayOutputStream();
		final ByteArrayOutputStream errBytes = new ByteArrayOutputStream();
		final PrintStream out = new PrintStream(outBytes, true, StandardCharsets.UTF_8);
		final PrintStream err = new PrintStream(errBytes, true, StandardCharsets.UTF_8);

		String out() {
			return new String(outBytes.toByteArray(), StandardCharsets.UTF_8);
		}

		String err() {
			return new String(errBytes.toByteArray(), StandardCharsets.UTF_8);
		}
	}

	private static String[] at(MqttServer s, String... args) {
		List<String> ret = new ArrayList<>(List.of("-h", "127.0.0.1", "-p", String.valueOf(s.getLocalPort())));
		ret.addAll(Arrays.asList(args));
		return ret.toArray(new String[0]);
	}

	private static Result pub(String stdin, Function<String, String> env, String... args) {
		Result r = new Result();
		r.code = MqttPub.run(args, new ByteArrayInputStream(stdin.getBytes(StandardCharsets.UTF_8)), r.out, r.err, env, null);
		return r;
	}

	private static Result pub(String... args) {
		return pub("", n -> null, args);
	}

	private static Result sub(Function<String, String> env, String... args) {
		Result r = new Result();
		r.code = MqttSub.run(args, r.out, r.err, env, null, false);
		return r;
	}

	private static Result sub(String... args) {
		return sub(n -> null, args);
	}

	/** A subscription running in its own thread */
	private static final class RunningSub {
		final Result result = new Result();
		final Thread thread;

		RunningSub(Function<String, String> env, String[] args) {
			thread = new Thread(() -> result.code = MqttSub.run(args, result.out, result.err, env, null, false), "test-sub");
			thread.start();
		}

		boolean finished(long millis) throws InterruptedException {
			thread.join(millis);
			return !thread.isAlive();
		}
	}

	/** A client that is subscribed, for checking what the tools publish in a fixed order */
	private BlockingQueue<String> listener(MqttServer s, String filter) throws IOException {
		MqttClient c = MqttClient.create("127.0.0.1", s.getLocalPort(), "listener-" + clients.size());
		clients.add(c);
		BlockingQueue<String> got = new LinkedBlockingQueue<>();
		c.setMessageListener((topic, payload, qos, retain) -> got.add(topic + "|" + new String(payload, StandardCharsets.UTF_8)));
		c.connectAndWait();
		c.subscribeAndWait(filter, 1);
		return got;
	}

	// ------------------------------------------------------------------ publishing and subscribing

	@Test
	void aRetainedMessageIsPublishedAndPrinted() throws Exception {
		MqttServer s = start(false);
		Result p = pub(at(s, "-t", "a/b", "-m", "hello", "-r", "-q", "1"));
		assertEquals(0, p.code, p.err());
		Result r = sub(at(s, "-t", "a/#", "-C", "1", "-W", "10"));
		assertEquals(0, r.code, r.err());
		assertEquals("hello\n", r.out());
	}

	@Test
	void verboseShowsTheTopicAndNoNewlineLeavesItOut() throws Exception {
		MqttServer s = start(false);
		assertEquals(0, pub(at(s, "-t", "v/x", "-m", "one", "-r")).code);
		assertEquals("v/x one\n", sub(at(s, "-t", "v/#", "-C", "1", "-W", "10", "-v")).out());
		assertEquals("one", sub(at(s, "-t", "v/#", "-C", "1", "-W", "10", "-N")).out());
		assertEquals("v/x one", sub(at(s, "-t", "v/#", "-C", "1", "-W", "10", "-vN")).out());
	}

	@Test
	void aLiveMessageReachesARunningSubscription() throws Exception {
		MqttServer s = start(false);
		RunningSub sub = new RunningSub(n -> null, at(s, "-t", "live/#", "-C", "1", "-W", "20", "-v", "-q", "1"));
		// the subscription takes a moment: publish until it has what it wants
		long end = System.currentTimeMillis() + 15000;
		while (!sub.finished(100) && System.currentTimeMillis() < end) {
			assertEquals(0, pub(at(s, "-t", "live/now", "-m", "hi")).code);
		}
		assertTrue(sub.finished(1000), "the subscription did not get a message");
		assertEquals(0, sub.result.code, sub.result.err());
		assertEquals("live/now hi\n", sub.result.out());
	}

	@Test
	void severalFiltersAreSubscribed() throws Exception {
		MqttServer s = start(false);
		assertEquals(0, pub(at(s, "-t", "f/one", "-m", "1", "-r")).code);
		assertEquals(0, pub(at(s, "-t", "g/two", "-m", "2", "-r")).code);
		Result r = sub(at(s, "-t", "f/+", "-t", "g/+", "-C", "2", "-W", "10", "-v"));
		assertEquals(0, r.code, r.err());
		List<String> lines = new ArrayList<>(Arrays.asList(r.out().split("\n")));
		lines.sort(null);
		assertEquals(List.of("f/one 1", "g/two 2"), lines);
	}

	@Test
	void theMessageComesFromAFileOrTheStandardInput() throws Exception {
		MqttServer s = start(false);
		BlockingQueue<String> got = listener(s, "src/#");
		Path f = temp.resolve("message.txt");
		Files.writeString(f, "from a file\nwith two lines\n");
		assertEquals(0, pub(at(s, "-t", "src/file", "-f", f.toString(), "-q", "1")).code);
		assertEquals("src/file|from a file\nwith two lines\n", got.poll(10, TimeUnit.SECONDS));
		assertEquals(0, pub("all of\nstdin", n -> null, at(s, "-t", "src/stdin", "-s", "-q", "1")).code);
		assertEquals("src/stdin|all of\nstdin", got.poll(10, TimeUnit.SECONDS));
		assertEquals(0, pub("one\n\ntwo\nthree", n -> null, at(s, "-t", "src/lines", "-l", "-q", "1")).code);
		assertEquals("src/lines|one", got.poll(10, TimeUnit.SECONDS));
		assertEquals("src/lines|two", got.poll(10, TimeUnit.SECONDS));
		assertEquals("src/lines|three", got.poll(10, TimeUnit.SECONDS));
		assertEquals(0, pub(at(s, "-t", "src/null", "-n", "-q", "1")).code);
		assertEquals("src/null|", got.poll(10, TimeUnit.SECONDS));
	}

	@Test
	void aFileThatIsNotThereFailsBeforeConnecting() throws Exception {
		Result p = pub("-t", "x", "-f", temp.resolve("missing").toString(), "-p", String.valueOf(freePort()));
		assertEquals(MqttPub.EXIT_FAILED, p.code);
		assertTrue(p.err().startsWith("MqttPub: "), p.err());
		assertFalse(p.err().contains("onnect"), p.err());
	}

	@Test
	void anEmptyRetainedMessageClearsTheRetainedOne() throws Exception {
		MqttServer s = start(false);
		assertEquals(0, pub(at(s, "-t", "clr/x", "-m", "old", "-r", "-q", "1")).code);
		assertEquals(0, pub(at(s, "-t", "clr/x", "-n", "-r", "-q", "1")).code);
		Result r = sub(at(s, "-t", "clr/#", "-C", "1", "-W", "1"));
		assertEquals(MqttSub.EXIT_TIMEOUT, r.code, r.err());
		assertEquals("", r.out());
	}

	@Test
	void retainedMessagesCanBeLeftOut() throws Exception {
		MqttServer s = start(false);
		assertEquals(0, pub(at(s, "-t", "ret/x", "-m", "kept", "-r", "-q", "1")).code);
		Result r = sub(at(s, "-t", "ret/#", "-C", "1", "-W", "1", "-R"));
		assertEquals(MqttSub.EXIT_TIMEOUT, r.code);
		assertEquals("", r.out());
	}

	@Test
	void timeUpWithNoCountIsNotAFailure() throws Exception {
		MqttServer s = start(false);
		Result r = sub(at(s, "-t", "quiet/#", "-W", "1"));
		assertEquals(0, r.code, r.err());
		assertEquals("", r.out());
	}

	// ------------------------------------------------------------------ logging in

	@Test
	void aUserAndPasswordLogIn() throws Exception {
		MqttServer s = start(true);
		assertEquals(0, pub(at(s, "-t", "u/x", "-m", "m", "-r", "-u", "tony", "-P", "secret")).code);
		Result r = sub(at(s, "-t", "u/#", "-C", "1", "-W", "10", "-u", "tony", "-P", "secret"));
		assertEquals(0, r.code, r.err());
		assertEquals("m\n", r.out());
	}

	@Test
	void theEnvironmentGivesThePassword() throws Exception {
		MqttServer s = start(true);
		Result p = pub("", n -> ToolConnection.PASSWORD_ENVIRONMENT_VARIABLE.equals(n) ? "secret" : null,
				at(s, "-t", "env/x", "-m", "m", "-u", "tony"));
		assertEquals(0, p.code, p.err());
	}

	@Test
	void aWrongPasswordFailsWithTheReason() throws Exception {
		MqttServer s = start(true);
		Result p = pub(at(s, "-t", "bad/x", "-m", "m", "-u", "tony", "-P", "wrong"));
		assertEquals(MqttPub.EXIT_FAILED, p.code);
		assertTrue(p.err().contains("BAD_USER_NAME_OR_PASSWORD"), p.err());
		Result r = sub(at(s, "-t", "bad/#", "-W", "5", "-u", "tony", "-P", "wrong"));
		assertEquals(MqttSub.EXIT_FAILED, r.code);
		assertTrue(r.err().contains("BAD_USER_NAME_OR_PASSWORD"), r.err());
		assertEquals(MqttPub.EXIT_FAILED, pub(at(s, "-t", "bad/x", "-m", "m")).code);
	}

	@Test
	void saslLogsInWithScram() throws Exception {
		MqttServer s = start(true);
		Result p = pub(at(s, "-t", "sasl/x", "-m", "m", "-r", "--sasl", "SCRAM-SHA-256", "-u", "tony", "-P", "secret"));
		assertEquals(0, p.code, p.err());
		Result r = sub(at(s, "-t", "sasl/#", "-C", "1", "-W", "10", "--sasl", "SCRAM-SHA-256", "-u", "tony", "-P", "secret"));
		assertEquals(0, r.code, r.err());
		assertEquals("m\n", r.out());
		Result bad = pub(at(s, "-t", "sasl/x", "-m", "m", "--sasl", "SCRAM-SHA-256", "-u", "tony", "-P", "wrong"));
		assertEquals(MqttPub.EXIT_FAILED, bad.code);
		assertTrue(bad.err().contains("NOT_AUTHORIZED"), bad.err());
	}

	// ------------------------------------------------------------------ mistakes

	@Test
	void aBrokerThatIsNotThereFails() throws Exception {
		String port = String.valueOf(freePort());
		Result p = pub("-h", "127.0.0.1", "-p", port, "-t", "x", "-m", "m", "--timeout", "5");
		assertEquals(MqttPub.EXIT_FAILED, p.code);
		assertNotNull(p.err());
		assertFalse(p.err().isEmpty());
		Result r = sub("-h", "127.0.0.1", "-p", port, "-t", "x", "--timeout", "5");
		assertEquals(MqttSub.EXIT_FAILED, r.code);
	}

	@Test
	void aWrongCommandLineIsAUsageError() {
		for (String[] args : new String[][] { {}, { "-t", "x" }, { "-m", "x" }, { "-t", "x", "-m", "a", "-n" }, { "-t", "x", "-m", "a", "-s" },
				{ "-t", "x", "-m", "a", "--nope" }, { "-t", "x", "-m", "a", "-q", "3" }, { "-t", "x", "-m", "a", "extra" }, { "-t" } }) {
			Result p = pub(args);
			assertEquals(MqttPub.EXIT_USAGE, p.code, Arrays.toString(args));
			assertTrue(p.err().contains("usage: MqttPub"), p.err());
		}
		for (String[] args : new String[][] { {}, { "-q", "1" }, { "-t", "x", "-C", "0" }, { "-t", "x", "-W", "x" }, { "-t", "x", "extra" } }) {
			Result r = sub(args);
			assertEquals(MqttSub.EXIT_USAGE, r.code, Arrays.toString(args));
			assertTrue(r.err().contains("usage: MqttSub"), r.err());
		}
	}

	@Test
	void helpIsPrintedAndIsNotAnError() {
		Result p = pub("--help");
		assertEquals(0, p.code);
		assertTrue(p.out().contains("usage: MqttPub"), p.out());
		assertTrue(p.out().contains("--topic"), p.out());
		Result r = sub("--help");
		assertEquals(0, r.code);
		assertTrue(r.out().contains("usage: MqttSub"), r.out());
		assertEquals("", p.err() + r.err());
	}

	// ------------------------------------------------------------------ TLS

	@Test
	void theToolsConnectOverTls() throws Exception {
		Path keys = temp.resolve("broker.p12");
		Process keytool = new ProcessBuilder(Path.of(System.getProperty("java.home"), "bin", "keytool").toString(), "-genkeypair", "-alias", "broker",
				"-keyalg", "RSA", "-keysize", "2048", "-validity", "2", "-dname", "CN=localhost", "-storetype", "PKCS12", "-keystore",
				keys.toString(), "-storepass", "changeit", "-keypass", "changeit").redirectErrorStream(true).start();
		keytool.getInputStream().readAllBytes();
		assertEquals(0, keytool.waitFor());

		FileSource root = new MemoryFileSourceFactory().createFileSource("/mqtt-tools-tls-" + System.nanoTime());
		root.mkdirs();
		MqttServer s = new MqttServer();
		s.setPort(0);
		s.setDataStore(root);
		s.setAllowAnonymous(true);
		s.setSecure(true);
		s.setKeyStoreFileName(keys.toString());
		s.setKeyStorePassword("changeit");
		s.setKeyStoreType("PKCS12");
		servers.add(s);
		s.startAndWait(15000);

		// the certificate is not one the JVM trusts
		Result untrusted = pub(at(s, "-t", "tls/x", "-m", "m", "--tls", "--timeout", "10"));
		assertEquals(MqttPub.EXIT_FAILED, untrusted.code);
		// a plain client does not get through a TLS port
		Result plain = pub(at(s, "-t", "tls/x", "-m", "m", "--timeout", "3"));
		assertEquals(MqttPub.EXIT_FAILED, plain.code);

		Result p = pub(at(s, "-t", "tls/x", "-m", "secret message", "-r", "--tls", "--insecure"));
		assertEquals(0, p.code, p.err());
		Result r = sub(at(s, "-t", "tls/#", "-C", "1", "-W", "10", "--tls", "--insecure"));
		assertEquals(0, r.code, r.err());
		assertEquals("secret message\n", r.out());
	}

	private static int freePort() throws IOException {
		try (ServerSocket ss = new ServerSocket(0)) {
			return ss.getLocalPort();
		}
	}
}
