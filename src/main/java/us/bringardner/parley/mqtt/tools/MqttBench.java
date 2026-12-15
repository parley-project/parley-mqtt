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

import java.io.IOException;
import java.io.OutputStream;
import java.io.PrintStream;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.UUID;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.atomic.LongAdder;
import java.util.concurrent.locks.LockSupport;
import java.util.function.Function;
import java.util.function.Supplier;

import us.bringardner.parley.files.FileSource;
import us.bringardner.parley.mqtt.MqttClient;

/**
 * Measures a broker: publishers send messages and subscribers receive them, all in this process, and the tool reports how many
 * messages a second went in and came out, how many were lost, and how long a message took from being sent to being delivered.
 * <p>
 * The shape is fixed. Each publisher sends to its own topic {@code bench/<run>/<n>}, and every subscriber subscribes to
 * {@code bench/<run>/#}, so each message goes to all the subscribers. The broker is one that is already running (the connection
 * options are those of {@link ToolConnection}). A message holds the time it was due to be sent, a publisher number and a sequence
 * number in its first 16 bytes. With a rate ({@code -r}) a publisher sends at fixed intervals, and the latency of a message is
 * measured from the time it was due, so a broker or a client that falls behind shows up as latency; without one, from the actual
 * send. The messages sent more than a millisecond after they were due are counted as late.
 * <p>
 * It prints a line every second and a summary at the end, and {@code --csv} writes one row for each second and a row for the whole run.
 * Messages sent during the warm-up are not counted in the summary.
 * <p>
 * Exit codes: 0 done, 1 a connection or a send failed, 2 the command line is wrong.
 *
 * @author Tony Bringardner
 */
public final class MqttBench {

	public static final int EXIT_OK = 0;
	public static final int EXIT_FAILED = 1;
	public static final int EXIT_USAGE = 2;

	/** The smallest message: the due time, the publisher and the sequence number */
	public static final int MIN_SIZE = 16;
	/** A message sent this long after it was due is late */
	static final long LATE_NANOS = TimeUnit.MILLISECONDS.toNanos(1);
	/** A publisher waits while more than this many bytes wait to be written to the broker */
	static final long MAX_PENDING_WRITE_BYTES = 1024 * 1024;
	/** QoS 1 and 2: how many messages a publisher has without an answer from the broker */
	static final int WINDOW = 256;
	/** After the last message is sent: how long to wait for the last ones to arrive when nothing new comes */
	static final long DRAIN_IDLE_NANOS = TimeUnit.SECONDS.toNanos(1);
	/** and the longest wait */
	static final long DRAIN_MAX_NANOS = TimeUnit.SECONDS.toNanos(10);

	private MqttBench() {
	}

	public static void main(String[] args) {
		System.exit(run(args, System.out, System.err, System::getenv, ToolConnection.consolePrompt()));
	}

	/** @return the exit code */
	public static int run(String[] args) {
		return run(args, System.out, System.err, System::getenv, ToolConnection.consolePrompt());
	}

	/**
	 * @param out where the progress, the summary and the help go
	 * @param err where the problems go
	 * @param env the environment variables
	 * @param passwordPrompt asks for a password; null if there is nobody to ask
	 * @return the exit code
	 */
	public static int run(String[] args, PrintStream out, PrintStream err, Function<String, String> env, Supplier<String> passwordPrompt) {
		ToolOptions o = new ToolOptions(specs());
		try {
			o.parse(args);
			if (o.has("help")) {
				out.print(usage(o));
				return EXIT_OK;
			}
			if (!o.getPositional().isEmpty()) {
				throw new UsageException("Not an option: " + o.getPositional().get(0));
			}
			Settings s = new Settings();
			s.publishers = o.getInt("publishers", 1, 1, 10000);
			s.subscribers = o.getInt("subscribers", 1, 1, 10000);
			s.size = o.getInt("size", 64, MIN_SIZE, 100 * 1024 * 1024);
			s.qos = o.getInt("qos", 0, 0, 2);
			s.subQos = o.getInt("sub-qos", s.qos, 0, 2);
			s.rate = o.getInt("rate", 0, 0, 10_000_000);
			s.duration = o.getInt("duration", 10, 1, 86400);
			s.count = o.getInt("count", 0, 1, Integer.MAX_VALUE);
			s.warmup = o.getInt("warmup", 0, 0, 3600);
			s.csv = o.get("csv");
			// one prompt for all the connections
			Supplier<String> once = passwordPrompt == null ? null : memoize(passwordPrompt);
			String idPrefix = o.get("id");
			s.runId = UUID.randomUUID().toString().substring(0, 8);
			List<MqttClient> subs = new ArrayList<>();
			List<MqttClient> pubs = new ArrayList<>();
			try {
				for (int i = 0; i < s.subscribers; i++) {
					MqttClient c = ToolConnection.create(o, env, once);
					c.setClientId((idPrefix != null ? idPrefix : "bench-" + s.runId) + "-s" + i);
					subs.add(c);
				}
				for (int i = 0; i < s.publishers; i++) {
					MqttClient c = ToolConnection.create(o, env, once);
					c.setClientId((idPrefix != null ? idPrefix : "bench-" + s.runId) + "-p" + i);
					pubs.add(c);
				}
				return new Run(s, subs, pubs, out, err).execute();
			} finally {
				for (MqttClient c : subs) {
					c.close();
				}
				for (MqttClient c : pubs) {
					c.close();
				}
			}
		} catch (UsageException e) {
			err.println("MqttBench: " + e.getMessage());
			err.print(usage(o));
			return EXIT_USAGE;
		} catch (IOException | RuntimeException e) {
			err.println("MqttBench: " + (e.getMessage() != null ? e.getMessage() : e.toString()));
			return EXIT_FAILED;
		}
	}

	private static Supplier<String> memoize(Supplier<String> s) {
		AtomicReference<String> value = new AtomicReference<>();
		AtomicBoolean asked = new AtomicBoolean();
		return () -> {
			synchronized (asked) {
				if (!asked.get()) {
					value.set(s.get());
					asked.set(true);
				}
			}
			return value.get();
		};
	}

	static List<ToolOptions.Spec> specs() {
		List<ToolOptions.Spec> ret = new ArrayList<>();
		ret.add(ToolOptions.Spec.value((char) 0, "publishers", "N", "how many publishers (1)"));
		ret.add(ToolOptions.Spec.value((char) 0, "subscribers", "N", "how many subscribers; each gets every message (1)"));
		ret.add(ToolOptions.Spec.value('z', "size", "BYTES", "the size of a message, at least " + MIN_SIZE + " (64)"));
		ret.add(ToolOptions.Spec.value('q', "qos", "QOS", "the QoS of the messages, 0, 1 or 2 (0)"));
		ret.add(ToolOptions.Spec.value((char) 0, "sub-qos", "QOS", "the QoS the subscribers ask for (the QoS of the messages)"));
		ret.add(ToolOptions.Spec.value('r', "rate", "PER_SECOND", "messages a second from each publisher; 0 is as fast as the broker takes them (0)"));
		ret.add(ToolOptions.Spec.value('d', "duration", "SECONDS", "how long the counted part of the run lasts (10)"));
		ret.add(ToolOptions.Spec.value('n', "count", "N", "stop when each publisher has sent this many counted messages, if that comes before the duration ends"));
		ret.add(ToolOptions.Spec.value((char) 0, "warmup", "SECONDS", "run this long first and do not count it (0)"));
		ret.add(ToolOptions.Spec.value((char) 0, "csv", "FILE", "write a row for each second, and one for the run, to this file"));
		ret.addAll(ToolConnection.specs());
		ret.add(ToolOptions.Spec.flag((char) 0, "help", "show this help"));
		return ret;
	}

	static String usage(ToolOptions o) {
		return "usage: MqttBench [options]   (a broker must be running; -h host -p port)\n" + o.help();
	}

	/** What the command line asked for */
	private static final class Settings {
		int publishers;
		int subscribers;
		int size;
		int qos;
		int subQos;
		int rate;
		int duration;
		int count;
		int warmup;
		String csv;
		String runId;
	}

	/** A run: the connections, the counters and the threads */
	private static final class Run {
		private final Settings s;
		private final List<MqttClient> subs;
		private final List<MqttClient> pubs;
		private final PrintStream out;
		private final PrintStream err;

		// counted: sent or due after the warm-up
		private final LongAdder sentCounted = new LongAdder();
		private final LongAdder receivedCounted = new LongAdder();
		private final LongAdder lateCounted = new LongAdder();
		private final LongAdder failed = new LongAdder();
		private final LatencyHistogram total = new LatencyHistogram();
		// all, for the progress lines
		private final LongAdder sentInterval = new LongAdder();
		private final LongAdder receivedInterval = new LongAdder();
		private final AtomicReference<LatencyHistogram> interval = new AtomicReference<>(new LatencyHistogram());
		private final AtomicReference<String> firstProblem = new AtomicReference<>();
		private final AtomicLong lastSend = new AtomicLong();
		private final AtomicBoolean stop = new AtomicBoolean();
		private final List<String> csvRows = new ArrayList<>();

		private volatile long measureStart = Long.MAX_VALUE;
		private volatile long end;

		Run(Settings s, List<MqttClient> subs, List<MqttClient> pubs, PrintStream out, PrintStream err) {
			this.s = s;
			this.subs = subs;
			this.pubs = pubs;
			this.out = out;
			this.err = err;
		}

		int execute() throws IOException {
			String filter = "bench/" + s.runId + "/#";
			for (MqttClient c : subs) {
				c.setMessageListener((topic, payload, qos, retain) -> received(payload));
				c.connectAndWait();
				List<Integer> codes = c.subscribeAndWait(filter, s.subQos);
				if (codes.isEmpty() || codes.get(0) >= 0x80) {
					throw new IOException("The broker refused the subscription to " + filter + " (reason " + (codes.isEmpty() ? "none" : Integer.toHexString(codes.get(0))) + ")");
				}
			}
			for (MqttClient c : pubs) {
				c.connectAndWait();
			}
			out.println("Publishers " + s.publishers + ", subscribers " + s.subscribers + ", message " + s.size + " bytes, QoS " + s.qos + " (subscribed at "
					+ s.subQos + "), " + (s.rate == 0 ? "no rate limit" : s.rate + " a second from each publisher") + ", warm-up " + s.warmup + " s, run "
					+ s.duration + " s" + (s.count > 0 ? ", up to " + s.count + " each" : ""));

			long t0 = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(50);
			measureStart = t0 + TimeUnit.SECONDS.toNanos(s.warmup);
			end = measureStart + TimeUnit.SECONDS.toNanos(s.duration);
			lastSend.set(measureStart);
			Reporter reporter = new Reporter(t0);
			Thread reporterThread = new Thread(reporter, "mqttbench-report");
			List<Thread> threads = new ArrayList<>();
			for (int i = 0; i < pubs.size(); i++) {
				final int n = i;
				threads.add(new Thread(() -> publish(pubs.get(n), n, t0), "mqttbench-pub-" + i));
			}
			try {
				reporterThread.start();
				for (Thread t : threads) {
					t.start();
				}
				for (Thread t : threads) {
					join(t);
				}
				drain();
			} finally {
				stop.set(true);
				for (Thread t : threads) {
					join(t);
				}
				reporter.stop();
				join(reporterThread);
			}
			for (MqttClient c : pubs) {
				disconnect(c);
			}
			for (MqttClient c : subs) {
				disconnect(c);
			}
			summary();
			writeCsv();
			if (firstProblem.get() != null) {
				err.println("MqttBench: " + failed.sum() + " messages could not be sent; the first problem: " + firstProblem.get());
				return EXIT_FAILED;
			}
			return EXIT_OK;
		}

		private static void join(Thread t) {
			try {
				t.join();
			} catch (InterruptedException e) {
				Thread.currentThread().interrupt();
			}
		}

		private static void disconnect(MqttClient c) {
			try {
				if (c.isConnected()) {
					c.disconnectAndWait();
				}
			} catch (IOException | RuntimeException e) {
				// closing anyway
			}
		}

		private void received(byte[] payload) {
			if (payload.length < MIN_SIZE) {
				return;
			}
			long due = ByteBuffer.wrap(payload).getLong(0);
			long latency = System.nanoTime() - due;
			receivedInterval.increment();
			interval.get().record(latency);
			if (due >= measureStart) {
				receivedCounted.increment();
				total.record(latency);
			}
		}

		private void publish(MqttClient c, int number, long t0) {
			String topic = "bench/" + s.runId + "/" + number;
			long period = s.rate > 0 ? 1_000_000_000L / s.rate : 0;
			long next = t0;
			Semaphore window = s.qos > 0 ? new Semaphore(WINDOW) : null;
			int sequence = 0;
			long counted = 0;
			while (!stop.get()) {
				long due;
				if (period > 0) {
					due = next;
					next += period;
					if (due >= end) {
						break;
					}
					if (!waitUntil(due)) {
						break;
					}
				} else {
					if (System.nanoTime() >= end) {
						break;
					}
					due = 0;
				}
				if (counted >= s.count && s.count > 0) {
					break;
				}
				if (!c.isConnected()) {
					problem("a publisher lost its connection");
					break;
				}
				while (c.getPendingWriteBytes() > MAX_PENDING_WRITE_BYTES && !stop.get()) {
					LockSupport.parkNanos(50_000);
				}
				if (window != null && !acquire(window)) {
					break;
				}
				long now = System.nanoTime();
				if (period == 0) {
					due = now;
				}
				boolean isCounted = due >= measureStart;
				byte[] payload = new byte[s.size];
				ByteBuffer b = ByteBuffer.wrap(payload);
				b.putLong(due).putInt(number).putInt(sequence++);
				try {
					c.publish(topic, payload, s.qos, false).whenComplete((v, e) -> {
						if (window != null) {
							window.release();
						}
						if (e != null) {
							failed.increment();
							problem(e.getMessage() != null ? e.getMessage() : e.toString());
						}
					});
				} catch (RuntimeException e) {
					if (window != null) {
						window.release();
					}
					failed.increment();
					problem(e.toString());
					break;
				}
				sentInterval.increment();
				if (isCounted) {
					counted++;
					sentCounted.increment();
					if (now - due > LATE_NANOS) {
						lateCounted.increment();
					}
				}
				lastSend.accumulateAndGet(now, Math::max);
			}
		}

		private boolean acquire(Semaphore window) {
			try {
				while (!window.tryAcquire(20, TimeUnit.MILLISECONDS)) {
					if (stop.get()) {
						return false;
					}
				}
				return true;
			} catch (InterruptedException e) {
				Thread.currentThread().interrupt();
				return false;
			}
		}

		/** @return false if the run was stopped while waiting */
		private boolean waitUntil(long nanoTime) {
			long left;
			while ((left = nanoTime - System.nanoTime()) > 0) {
				if (stop.get()) {
					return false;
				}
				LockSupport.parkNanos(Math.min(left, 5_000_000L));
			}
			return true;
		}

		private void problem(String text) {
			firstProblem.compareAndSet(null, text);
		}

		/** After the last send: waits for the messages that are still on their way, until none comes for a while */
		private void drain() {
			long expected = sentCounted.sum() * s.subscribers;
			long started = System.nanoTime();
			long lastChange = started;
			long seen = receivedCounted.sum();
			while (seen < expected) {
				long now = System.nanoTime();
				if (now - lastChange > DRAIN_IDLE_NANOS || now - started > DRAIN_MAX_NANOS) {
					break;
				}
				LockSupport.parkNanos(10_000_000L);
				long r = receivedCounted.sum();
				if (r != seen) {
					seen = r;
					lastChange = System.nanoTime();
				}
			}
		}

		private void summary() {
			long sent = sentCounted.sum();
			long received = receivedCounted.sum();
			long expected = sent * s.subscribers;
			double seconds = Math.max(0.001, (lastSend.get() - measureStart) / 1e9);
			out.println();
			out.println("Counted " + String.format(Locale.ROOT, "%.1f", seconds) + " s");
			out.println("Sent       " + sent + String.format(Locale.ROOT, "   %.1f a second", sent / seconds));
			out.println("Received   " + received + String.format(Locale.ROOT, "   %.1f a second (%d subscribers)", received / seconds, s.subscribers));
			long lost = Math.max(0, expected - received);
			out.println("Lost       " + lost + String.format(Locale.ROOT, "   %.2f %%", expected == 0 ? 0.0 : 100.0 * lost / expected));
			out.println("Late sends " + lateCounted.sum() + " (more than 1 ms after they were due)");
			out.println("Latency ms min " + ms(total.min()) + "  mean " + ms((long) total.mean()) + "  median " + ms(total.percentile(50)) + "  p95 "
					+ ms(total.percentile(95)) + "  p99 " + ms(total.percentile(99)) + "  max " + ms(total.max()));
			synchronized (csvRows) {
				csvRows.add("total,," + sent + "," + received + "," + ms(total.percentile(50)) + "," + ms(total.percentile(99)) + "," + ms(total.max()));
			}
		}

		private void writeCsv() throws IOException {
			if (s.csv == null) {
				return;
			}
			try (OutputStream o = FileSource.of(s.csv).getOutputStream()) {
				StringBuilder b = new StringBuilder("second,warmup,sent,received,p50_ms,p99_ms,max_ms\n");
				synchronized (csvRows) {
					for (String r : csvRows) {
						b.append(r).append('\n');
					}
				}
				o.write(b.toString().getBytes(StandardCharsets.UTF_8));
			}
		}

		/** Prints a line every second */
		private final class Reporter implements Runnable {
			private final long t0;
			private final AtomicBoolean done = new AtomicBoolean();

			Reporter(long t0) {
				this.t0 = t0;
			}

			void stop() {
				done.set(true);
			}

			@Override
			public void run() {
				long second = 1;
				while (!done.get()) {
					long tick = t0 + second * 1_000_000_000L;
					long left;
					while ((left = tick - System.nanoTime()) > 0 && !done.get()) {
						LockSupport.parkNanos(Math.min(left, 20_000_000L));
					}
					if (done.get()) {
						return;
					}
					long sent = sentInterval.sumThenReset();
					long received = receivedInterval.sumThenReset();
					LatencyHistogram h = interval.getAndSet(new LatencyHistogram());
					boolean warm = tick <= measureStart;
					out.println(String.format(Locale.ROOT, "%4d s  sent %9d  received %9d  p50 %s ms  p99 %s ms%s", second, sent, received,
							ms(h.percentile(50)), ms(h.percentile(99)), warm ? "  (warm-up)" : ""));
					synchronized (csvRows) {
						csvRows.add(second + "," + warm + "," + sent + "," + received + "," + ms(h.percentile(50)) + "," + ms(h.percentile(99)) + "," + ms(h.max()));
					}
					second++;
				}
			}
		}

		private static String ms(long nanos) {
			return String.format(Locale.ROOT, "%.3f", nanos / 1e6);
		}
	}
}
