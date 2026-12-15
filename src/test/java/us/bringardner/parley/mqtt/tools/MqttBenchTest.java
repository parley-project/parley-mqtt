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
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import us.bringardner.parley.files.FileSource;
import us.bringardner.parley.files.memory.MemoryFileSourceFactory;
import us.bringardner.parley.mqtt.MqttServer;

/**
 * MqttBench against a broker on real sockets.
 *
 * @author Tony Bringardner
 */
class MqttBenchTest {

	@TempDir
	Path temp;

	private final List<MqttServer> servers = new ArrayList<>();

	private MqttServer start() throws IOException {
		FileSource root = new MemoryFileSourceFactory().createFileSource("/mqtt-bench-test-" + System.nanoTime());
		root.mkdirs();
		MqttServer s = new MqttServer();
		s.setPort(0);
		s.setDataStore(root);
		s.setAllowAnonymous(true);
		servers.add(s);
		s.startAndWait(15000);
		return s;
	}

	@AfterEach
	void cleanUp() throws Exception {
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

	private static Result bench(MqttServer s, String... args) {
		List<String> all = new ArrayList<>();
		if (s != null) {
			all.addAll(List.of("-h", "127.0.0.1", "-p", String.valueOf(s.getLocalPort())));
		}
		all.addAll(Arrays.asList(args));
		Result r = new Result();
		r.code = MqttBench.run(all.toArray(new String[0]), r.out, r.err, n -> null, null);
		return r;
	}

	private static long number(String out, String label) {
		Matcher m = Pattern.compile("^" + label + "\\s+(\\d+)", Pattern.MULTILINE).matcher(out);
		assertTrue(m.find(), "no '" + label + "' line in:\n" + out);
		return Long.parseLong(m.group(1));
	}

	@Test
	void aCountedRunDeliversEveryMessageToEverySubscriber() throws Exception {
		MqttServer s = start();
		Result r = bench(s, "--publishers", "2", "--subscribers", "3", "-n", "200", "-d", "30", "-q", "1", "-z", "100");
		assertEquals(0, r.code, r.err());
		assertEquals(400, number(r.out(), "Sent"), r.out());
		assertEquals(1200, number(r.out(), "Received"), r.out());
		assertEquals(0, number(r.out(), "Lost"), r.out());
		assertTrue(r.out().contains("Latency ms"), r.out());
	}

	@Test
	void aRateLimitedRunSendsAboutTheRate() throws Exception {
		MqttServer s = start();
		Result r = bench(s, "-r", "100", "-d", "2", "-q", "0");
		assertEquals(0, r.code, r.err());
		long sent = number(r.out(), "Sent");
		assertTrue(sent >= 150 && sent <= 210, "sent " + sent + "\n" + r.out());
		assertEquals(sent, number(r.out(), "Received"), r.out());
		assertTrue(r.out().contains(" 1 s  sent"), "a progress line each second:\n" + r.out());
	}

	@Test
	void theWarmupIsNotCountedAndTheCsvHasARowForEachSecond() throws Exception {
		MqttServer s = start();
		Path csv = temp.resolve("bench.csv");
		Result r = bench(s, "-r", "50", "--warmup", "1", "-d", "1", "--csv", csv.toString());
		assertEquals(0, r.code, r.err());
		long sent = number(r.out(), "Sent");
		assertTrue(sent >= 35 && sent <= 55, "only the second after the warm-up counts: " + sent);
		List<String> rows = Files.readAllLines(csv);
		assertEquals("second,warmup,sent,received,p50_ms,p99_ms,max_ms", rows.get(0));
		assertTrue(rows.size() >= 3, rows.toString());
		assertTrue(rows.get(1).startsWith("1,true,"), rows.toString());
		assertTrue(rows.get(rows.size() - 1).startsWith("total,,"), rows.toString());
	}

	@Test
	void anUnlimitedQosZeroRunMovesMessagesAndNothingIsLost() throws Exception {
		MqttServer s = start();
		Result r = bench(s, "-d", "1", "-z", "32");
		assertEquals(0, r.code, r.err());
		assertTrue(number(r.out(), "Sent") > 100, r.out());
		assertEquals(0, number(r.out(), "Lost"), r.out());
	}

	@Test
	void badOptionsAreUsageErrors() {
		Result r = bench(null, "-z", "8");
		assertEquals(MqttBench.EXIT_USAGE, r.code);
		assertTrue(r.err().contains("MqttBench"), r.err());
		assertEquals(MqttBench.EXIT_USAGE, bench(null, "--publishers", "0").code);
		assertEquals(MqttBench.EXIT_USAGE, bench(null, "-q", "3").code);
		assertEquals(MqttBench.EXIT_USAGE, bench(null, "extra").code);
		assertEquals(MqttBench.EXIT_USAGE, bench(null, "--nonsense").code);
	}

	@Test
	void helpListsTheOptions() {
		Result r = bench(null, "--help");
		assertEquals(0, r.code);
		assertTrue(r.out().contains("--publishers") && r.out().contains("--csv") && r.out().contains("--warmup"), r.out());
	}

	@Test
	void noBrokerIsAFailure() throws Exception {
		Result r = bench(null, "-h", "127.0.0.1", "-p", "1", "-d", "1", "--timeout", "2");
		assertEquals(MqttBench.EXIT_FAILED, r.code, r.out());
		assertTrue(r.err().startsWith("MqttBench:"), r.err());
	}
}
