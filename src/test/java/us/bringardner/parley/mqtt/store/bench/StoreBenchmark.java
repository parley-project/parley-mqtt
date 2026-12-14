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
package us.bringardner.parley.mqtt.store.bench;

import java.io.IOException;
import java.io.PrintWriter;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;

import us.bringardner.parley.files.FileSource;
import us.bringardner.parley.files.fileproxy.FileProxyFactory;
import us.bringardner.parley.files.memory.MemoryFileSourceFactory;

/**
 * Times the candidate store layouts (see {@link Layouts}) on a FileSource as the number of stored files
 * grows (open items O1 and O2 of the design). It is run from the command line, not by the unit tests:
 * <pre>
 * java -cp target/test-classes:target/classes:$(cat target/cp.txt) \
 *     us.bringardner.parley.mqtt.store.bench.StoreBenchmark fs=local sizes=100,1000,10000 sync=true
 * </pre>
 * Options (name=value): fs (memory, local, jdbc or sftp, which is a MINA SSHD server on loopback; jdbc uses url, an in-process HSQLDB by default), dir (where the local files go; a temporary directory when
 * not given), sizes (the numbers of payload files already stored, comma separated), layouts (names, or
 * all), sync (true to sync every write before it returns, as an acknowledgment requires), ops (how many
 * messages are timed at each size), fanout (subscribers of a timed message), refs (subscribers of each
 * stored payload), bytes (payload size) and csv (a file to write the table to).
 * <p>
 * At each size, the store is first filled with that many payloads, each queued for {@code refs} of
 * {@code sizes/100} sessions, so every session queue holds about the same number of references
 * (refs times 100) at every size and only the number of files grows. Then it times:
 * <ul>
 * <li>publish: a message arrives and is queued for {@code fanout} subscribers, each write durable before the next</li>
 * <li>deliver: one subscriber is sent the message (the payload is read) and acknowledges it</li>
 * <li>load: a client connects and its queue is read back</li>
 * <li>scan: a new store is opened over the files, as at broker start, and rebuilds its counts</li>
 * </ul>
 */
public final class StoreBenchmark {

	private StoreBenchmark() {
	}

	/** The settings of one run. */
	private static final class Config {
		String fs = "memory";
		boolean sync = true;
		int ops = 200;
		int fanout = 3;
		int refs = 2;
		int bytes = 512;
	}

	/** The timings of one layout at one size. */
	private static final class Result {
		final String layout;
		final int files;
		final int sessions;
		double fillMs;
		double publishMean;
		double publishP99;
		double deliverMean;
		double deliverP99;
		double loadMean;
		double scanMs;
		int found;
		int deadFound;

		Result(String layout, int files, int sessions) {
			this.layout = layout;
			this.files = files;
			this.sessions = sessions;
		}
	}

	public static void main(String[] args) throws IOException {
		Map<String, String> opts = new HashMap<>();
		for (String arg : args) {
			int eq = arg.indexOf('=');
			if (eq < 1) {
				throw new IllegalArgumentException("Options are name=value, not " + arg);
			}
			opts.put(arg.substring(0, eq), arg.substring(eq + 1));
		}
		Set<String> known = new HashSet<>(Arrays.asList("fs", "dir", "sizes", "layouts", "sync", "ops", "fanout", "refs", "bytes", "csv", "url"));
		for (String name : opts.keySet()) {
			if (!known.contains(name)) {
				throw new IllegalArgumentException("Unknown option " + name + "; the options are " + known);
			}
		}

		Config config = new Config();
		config.fs = opts.getOrDefault("fs", config.fs);
		config.sync = Boolean.parseBoolean(opts.getOrDefault("sync", "true"));
		config.ops = Integer.parseInt(opts.getOrDefault("ops", "200"));
		config.fanout = Integer.parseInt(opts.getOrDefault("fanout", "3"));
		config.refs = Integer.parseInt(opts.getOrDefault("refs", "2"));
		config.bytes = Integer.parseInt(opts.getOrDefault("bytes", "512"));
		List<Integer> sizes = new ArrayList<>();
		for (String size : opts.getOrDefault("sizes", "100,1000,10000").split(",")) {
			sizes.add(Integer.parseInt(size.trim()));
		}
		List<String> layouts = Layouts.ALL;
		if (opts.containsKey("layouts") && !"all".equals(opts.get("layouts"))) {
			layouts = Arrays.asList(opts.get("layouts").split(","));
		}

		FileSource base;
		boolean ownBase = true;
		if ("memory".equals(config.fs)) {
			base = new MemoryFileSourceFactory().createFileSource("/bench-" + System.nanoTime());
			base.mkdirs();
		} else if ("local".equals(config.fs)) {
			FileProxyFactory factory = new FileProxyFactory();
			if (opts.containsKey("dir")) {
				base = factory.createFileSource(opts.get("dir"));
				base.mkdirs();
				ownBase = false;
			} else {
				base = factory.createTempDirectory("mqttbench");
			}
		} else if ("jdbc".equals(config.fs)) {
			base = JdbcSupport.connect(opts.get("url"));
			base.mkdirs();
		} else if ("sftp".equals(config.fs)) {
			base = SftpSupport.connect();
			base.mkdirs();
		} else {
			throw new IllegalArgumentException("fs is memory, local, jdbc or sftp, not " + config.fs);
		}

		List<Result> results = new ArrayList<>();
		try {
			// Warm the JIT with a small run of every layout; the numbers are thrown away
			for (String layout : layouts) {
				run(base, layout, 200, config);
			}
			header(config);
			for (int size : sizes) {
				for (String layout : layouts) {
					Result result = run(base, layout, size, config);
					results.add(result);
					System.out.println(row(config, result));
				}
			}
		} finally {
			if (ownBase) {
				Io.deleteTree(base);
			}
		}
		if (opts.containsKey("csv")) {
			writeCsv(opts.get("csv"), config, results);
		}
	}

	private static Result run(FileSource base, String layout, int files, Config config) throws IOException {
		FileSource root = base.getChild("run-" + layout + "-" + files);
		Io.deleteTree(root);
		root.mkdirs();
		try {
			Random random = new Random(42);
			int sessions = Math.max(10, files / 100);
			String[] clients = new String[sessions];
			for (int idx = 0; idx < sessions; idx++) {
				clients[idx] = "client-" + idx;
			}
			byte[] payload = new byte[config.bytes];
			random.nextBytes(payload);
			Result result = new Result(layout, files, sessions);

			try (ComposedStore store = Layouts.create(layout, config.sync)) {
				store.open(root);

				long start = System.nanoTime();
				for (long id = 0; id < files; id++) {
					store.publish(id, payload, pick(random, clients, config.refs));
				}
				result.fillMs = millis(System.nanoTime() - start);

				long[] publish = new long[config.ops];
				List<List<String>> targets = new ArrayList<>();
				for (int op = 0; op < config.ops; op++) {
					List<String> to = pick(random, clients, config.fanout);
					targets.add(to);
					start = System.nanoTime();
					store.publish(files + op, payload, to);
					publish[op] = System.nanoTime() - start;
				}

				long[] deliver = new long[config.ops * config.fanout];
				int next = 0;
				for (int op = 0; op < config.ops; op++) {
					for (String client : targets.get(op)) {
						start = System.nanoTime();
						store.deliver(client, files + op);
						deliver[next++] = System.nanoTime() - start;
					}
				}

				long[] load = new long[config.ops];
				for (int op = 0; op < config.ops; op++) {
					String client = clients[random.nextInt(sessions)];
					start = System.nanoTime();
					store.load(client);
					load[op] = System.nanoTime() - start;
				}
				result.publishMean = micros(mean(publish));
				result.publishP99 = micros(percentile(publish, 0.99));
				result.deliverMean = micros(mean(deliver));
				result.deliverP99 = micros(percentile(deliver, 0.99));
				result.loadMean = micros(mean(load));
			}

			try (ComposedStore store = Layouts.create(layout, config.sync)) {
				store.open(root);
				long start = System.nanoTime();
				ComposedStore.Scan scan = store.scan();
				result.scanMs = millis(System.nanoTime() - start);
				result.found = scan.payloads;
				result.deadFound = scan.orphans;
			}
			return result;
		} finally {
			Io.deleteTree(root);
		}
	}

	/** Picks that many different clients. */
	private static List<String> pick(Random random, String[] clients, int count) {
		List<String> ret = new ArrayList<>(count);
		Set<Integer> used = new HashSet<>();
		while (ret.size() < count) {
			int idx = random.nextInt(clients.length);
			if (used.add(idx)) {
				ret.add(clients[idx]);
			}
		}
		return ret;
	}

	private static double mean(long[] nanos) {
		long sum = 0;
		for (long n : nanos) {
			sum += n;
		}
		return (double) sum / nanos.length;
	}

	private static double percentile(long[] nanos, double fraction) {
		long[] sorted = nanos.clone();
		Arrays.sort(sorted);
		return sorted[Math.min(sorted.length - 1, (int) Math.ceil(fraction * sorted.length) - 1)];
	}

	private static double micros(double nanos) {
		return nanos / 1000.0;
	}

	private static double millis(long nanos) {
		return nanos / 1_000_000.0;
	}

	private static void header(Config config) {
		System.out.println("# fs=" + config.fs + " sync=" + config.sync + " ops=" + config.ops + " fanout=" + config.fanout
				+ " refs=" + config.refs + " bytes=" + config.bytes);
		System.out.println("# java " + System.getProperty("java.version") + ", " + System.getProperty("os.name") + " "
				+ System.getProperty("os.arch") + ", " + Runtime.getRuntime().availableProcessors() + " cpus");
		System.out.println(String.format("%-10s %8s %8s %10s %10s %10s %10s %10s %10s %10s %8s", "layout", "files", "sessions",
				"fill ms", "pub us", "pub p99", "deliv us", "dlv p99", "load us", "scan ms", "dead"));
	}

	private static String row(Config config, Result r) {
		return String.format("%-10s %8d %8d %10.1f %10.1f %10.1f %10.1f %10.1f %10.1f %10.1f %8d", r.layout, r.files, r.sessions,
				r.fillMs, r.publishMean, r.publishP99, r.deliverMean, r.deliverP99, r.loadMean, r.scanMs, r.deadFound);
	}

	private static void writeCsv(String path, Config config, List<Result> results) throws IOException {
		try (PrintWriter out = new PrintWriter(Files.newBufferedWriter(Paths.get(path), StandardCharsets.UTF_8))) {
			out.println("fs,sync,layout,files,sessions,fill_ms,publish_mean_us,publish_p99_us,deliver_mean_us,deliver_p99_us,load_mean_us,scan_ms,found,dead");
			for (Result r : results) {
				out.println(String.join(",", config.fs, String.valueOf(config.sync), r.layout, String.valueOf(r.files),
						String.valueOf(r.sessions), fmt(r.fillMs), fmt(r.publishMean), fmt(r.publishP99), fmt(r.deliverMean),
						fmt(r.deliverP99), fmt(r.loadMean), fmt(r.scanMs), String.valueOf(r.found), String.valueOf(r.deadFound)));
			}
		}
	}

	private static String fmt(double value) {
		return String.format("%.2f", value);
	}
}
