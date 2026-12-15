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
import java.io.PrintStream;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;
import java.util.function.Supplier;

import us.bringardner.parley.mqtt.MqttClient;
import us.bringardner.parley.mqtt.MqttConnectionListener;
import us.bringardner.parley.mqtt.MqttMessageListener;
import us.bringardner.parley.mqtt.packet.Subscription;

/**
 * Subscribes to topic filters and prints the messages as they arrive, with the options of mosquitto_sub: -t (the filter, as often as
 * wanted), -q, -v (the topic before each message), -C (stop after this many messages), -W (stop after this many seconds), -R (not
 * the retained messages) and -N (no new line after a message). It reconnects if the connection is lost, and subscribes again.
 * The connection options are those of {@link ToolConnection}.
 * <p>
 * Exit codes: 0 done (the count was reached, or the time was up with no count asked for), 1 the broker could not be reached,
 * refused, or the connection was lost for good, 2 the command line is wrong, 3 the time was up before the count was reached.
 *
 * @author Tony Bringardner
 */
public final class MqttSub {

	public static final int EXIT_OK = 0;
	public static final int EXIT_FAILED = 1;
	public static final int EXIT_USAGE = 2;
	public static final int EXIT_TIMEOUT = 3;

	private MqttSub() {
	}

	public static void main(String[] args) {
		System.exit(run(args, System.out, System.err, System::getenv, ToolConnection.consolePrompt(), true));
	}

	/** @return the exit code */
	public static int run(String[] args) {
		return run(args, System.out, System.err, System::getenv, ToolConnection.consolePrompt(), false);
	}

	/**
	 * @param out where the messages and the help go
	 * @param err where the problems go
	 * @param env the environment variables
	 * @param passwordPrompt asks for a password; null if there is nobody to ask
	 * @param stopOnShutdown true to disconnect cleanly when the JVM is stopped (Ctrl-C), as main does
	 * @return the exit code
	 */
	public static int run(String[] args, PrintStream out, PrintStream err, Function<String, String> env, Supplier<String> passwordPrompt,
			boolean stopOnShutdown) {
		ToolOptions o = new ToolOptions(specs());
		try {
			o.parse(args);
			if (o.has("help")) {
				out.print(usage(o));
				return EXIT_OK;
			}
			List<String> filters = o.getAll("topic");
			if (filters.isEmpty()) {
				throw new UsageException("At least one topic filter is required: -t");
			}
			if (!o.getPositional().isEmpty()) {
				throw new UsageException("Not an option: " + o.getPositional().get(0));
			}
			int qos = o.getInt("qos", 0, 0, 2);
			int count = o.getInt("count", 0, 1, Integer.MAX_VALUE);
			int seconds = o.getInt("wait", 0, 1, Integer.MAX_VALUE);
			boolean verbose = o.has("verbose");
			boolean noRetained = o.has("no-retained");
			boolean noNewline = o.has("no-newline");
			MqttClient c = ToolConnection.create(o, env, passwordPrompt);
			return subscribe(c, filters, qos, count, seconds, verbose, noRetained, noNewline, out, err, stopOnShutdown);
		} catch (UsageException e) {
			err.println("MqttSub: " + e.getMessage());
			err.print(usage(o));
			return EXIT_USAGE;
		} catch (IOException | RuntimeException e) {
			err.println("MqttSub: " + (e.getMessage() != null ? e.getMessage() : e.toString()));
			return EXIT_FAILED;
		}
	}

	private static int subscribe(MqttClient c, List<String> filters, int qos, int count, int seconds, boolean verbose, boolean noRetained,
			boolean noNewline, PrintStream out, PrintStream err, boolean stopOnShutdown) throws IOException {
		CountDownLatch done = new CountDownLatch(1);
		AtomicInteger received = new AtomicInteger();
		AtomicReference<Throwable> lost = new AtomicReference<>();
		Object printLock = new Object();
		Thread hook = null;
		try {
			c.setReconnect(true);
			c.setConnectionListener(new MqttConnectionListener() {
				@Override
				public void connectionLost(Throwable cause, boolean willReconnect) {
					if (!willReconnect) {
						lost.set(cause != null ? cause : new IOException("The broker closed the connection"));
						done.countDown();
					}
				}
			});
			c.setMessageListener(new MqttMessageListener() {
				@Override
				public void messageArrived(String topicName, byte[] payload, int qos, boolean retain) {
					if (noRetained && retain) {
						return;
					}
					synchronized (printLock) {
						if (done.getCount() == 0) {
							return;
						}
						if (verbose) {
							byte[] t = (topicName + " ").getBytes(java.nio.charset.StandardCharsets.UTF_8);
							out.write(t, 0, t.length);
						}
						out.write(payload, 0, payload.length);
						if (!noNewline) {
							out.println();
						}
						out.flush();
						if (count > 0 && received.incrementAndGet() >= count) {
							done.countDown();
						}
					}
				}
			});
			if (stopOnShutdown) {
				hook = new Thread(() -> {
					try {
						c.disconnectAndWait();
					} catch (IOException | RuntimeException e) {
						// the process is ending
					}
				}, "mqttsub-shutdown");
				Runtime.getRuntime().addShutdownHook(hook);
			}
			c.connectAndWait();
			List<Subscription> subs = new ArrayList<>();
			for (String f : filters) {
				subs.add(new Subscription(f, qos));
			}
			List<Integer> codes = c.subscribeAndWait(subs);
			for (int i = 0; i < codes.size() && i < filters.size(); i++) {
				if (codes.get(i) >= 0x80) {
					err.println("MqttSub: the broker refused the subscription to " + filters.get(i) + " (reason " + Integer.toHexString(codes.get(i)) + ")");
					c.disconnectAndWait();
					return EXIT_FAILED;
				}
			}
			boolean finished;
			try {
				finished = seconds > 0 ? done.await(seconds, TimeUnit.SECONDS) : awaitForever(done);
			} catch (InterruptedException e) {
				Thread.currentThread().interrupt();
				finished = true;
			}
			synchronized (printLock) {
				done.countDown();
			}
			if (lost.get() != null) {
				Throwable t = lost.get();
				err.println("MqttSub: the connection was lost: " + (t.getMessage() != null ? t.getMessage() : t.toString()));
				return EXIT_FAILED;
			}
			try {
				c.disconnectAndWait();
			} catch (IOException e) {
				// it is closing anyway
			}
			if (!finished && count > 0 && received.get() < count) {
				return EXIT_TIMEOUT;
			}
			return EXIT_OK;
		} finally {
			if (hook != null) {
				try {
					Runtime.getRuntime().removeShutdownHook(hook);
				} catch (IllegalStateException e) {
					// the JVM is already shutting down
				}
			}
			c.close();
		}
	}

	private static boolean awaitForever(CountDownLatch done) throws InterruptedException {
		done.await();
		return true;
	}

	static List<ToolOptions.Spec> specs() {
		List<ToolOptions.Spec> ret = new ArrayList<>();
		ret.add(ToolOptions.Spec.value('t', "topic", "FILTER", "a topic filter to subscribe to; as often as wanted (required)"));
		ret.add(ToolOptions.Spec.value('q', "qos", "QOS", "the QoS to subscribe at, 0, 1 or 2 (0)"));
		ret.add(ToolOptions.Spec.flag('v', "verbose", "print the topic before each message"));
		ret.add(ToolOptions.Spec.value('C', "count", "COUNT", "stop after this many messages"));
		ret.add(ToolOptions.Spec.value('W', "wait", "SECONDS", "stop after this many seconds"));
		ret.add(ToolOptions.Spec.flag('R', "no-retained", "do not print retained messages"));
		ret.add(ToolOptions.Spec.flag('N', "no-newline", "no new line after a message"));
		ret.addAll(ToolConnection.specs());
		ret.add(ToolOptions.Spec.flag((char) 0, "help", "show this help"));
		return ret;
	}

	static String usage(ToolOptions o) {
		return "usage: MqttSub -t filter [-t filter ...] [options]\n" + o.help();
	}
}
