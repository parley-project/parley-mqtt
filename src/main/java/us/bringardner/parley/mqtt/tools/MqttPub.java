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

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.function.Function;
import java.util.function.Supplier;

import us.bringardner.parley.files.FileSource;
import us.bringardner.parley.mqtt.MqttClient;

/**
 * Publishes messages to an MQTT broker, with the options of mosquitto_pub: the message is one of -m (text), -f (a file), -s (all of
 * the standard input), -l (a message for each line of the standard input) or -n (no payload, which with -r clears a retained
 * message). The connection options are those of {@link ToolConnection}.
 * <p>
 * Exit codes: 0 done, 1 the broker could not be reached or refused, 2 the command line is wrong.
 *
 * @author Tony Bringardner
 */
public final class MqttPub {

	public static final int EXIT_OK = 0;
	public static final int EXIT_FAILED = 1;
	public static final int EXIT_USAGE = 2;

	private MqttPub() {
	}

	public static void main(String[] args) {
		System.exit(run(args));
	}

	/** @return the exit code */
	public static int run(String[] args) {
		return run(args, System.in, System.out, System.err, System::getenv, ToolConnection.consolePrompt());
	}

	/**
	 * @param in the standard input, for -s and -l (not closed)
	 * @param out where the help goes
	 * @param err where the problems go
	 * @param env the environment variables
	 * @param passwordPrompt asks for a password; null if there is nobody to ask
	 * @return the exit code
	 */
	public static int run(String[] args, InputStream in, PrintStream out, PrintStream err, Function<String, String> env,
			Supplier<String> passwordPrompt) {
		ToolOptions o = new ToolOptions(specs());
		try {
			o.parse(args);
			if (o.has("help")) {
				out.print(usage(o));
				return EXIT_OK;
			}
			String topic = o.get("topic");
			if (topic == null) {
				throw new UsageException("The topic is required: -t");
			}
			if (!o.getPositional().isEmpty()) {
				throw new UsageException("Not an option: " + o.getPositional().get(0));
			}
			String[] sources = { "message", "file", "stdin-file", "stdin-line", "null-message" };
			int given = 0;
			for (String s : sources) {
				if (o.has(s)) {
					given++;
				}
			}
			if (given != 1) {
				throw new UsageException("Give the message with one of -m, -f, -s, -l or -n");
			}
			int qos = o.getInt("qos", 0, 0, 2);
			boolean retain = o.has("retain");
			MqttClient c = ToolConnection.create(o, env, passwordPrompt);
			try {
				List<byte[]> messages = messages(o, in);
				c.connectAndWait();
				for (byte[] m : messages) {
					c.publishAndWait(topic, m, qos, retain);
				}
				c.disconnectAndWait();
				return EXIT_OK;
			} finally {
				c.close();
			}
		} catch (UsageException e) {
			err.println("MqttPub: " + e.getMessage());
			err.print(usage(o));
			return EXIT_USAGE;
		} catch (IOException | RuntimeException e) {
			err.println("MqttPub: " + (e.getMessage() != null ? e.getMessage() : e.toString()));
			return EXIT_FAILED;
		}
	}

	/** Reads what is to be published before the connection is made, so a bad file is found first */
	private static List<byte[]> messages(ToolOptions o, InputStream in) throws IOException {
		List<byte[]> ret = new ArrayList<>();
		if (o.has("message")) {
			ret.add(o.get("message").getBytes(StandardCharsets.UTF_8));
		} else if (o.has("file")) {
			try (InputStream f = FileSource.of(o.get("file")).getInputStream()) {
				ret.add(f.readAllBytes());
			}
		} else if (o.has("stdin-file")) {
			ret.add(in.readAllBytes());
		} else if (o.has("stdin-line")) {
			BufferedReader r = new BufferedReader(new InputStreamReader(in, StandardCharsets.UTF_8));
			String line;
			while ((line = r.readLine()) != null) {
				if (!line.isEmpty()) {
					ret.add(line.getBytes(StandardCharsets.UTF_8));
				}
			}
		} else {
			ret.add(new byte[0]);
		}
		return ret;
	}

	static List<ToolOptions.Spec> specs() {
		List<ToolOptions.Spec> ret = new ArrayList<>();
		ret.add(ToolOptions.Spec.value('t', "topic", "TOPIC", "the topic to publish to (required)"));
		ret.add(ToolOptions.Spec.value('m', "message", "TEXT", "the message"));
		ret.add(ToolOptions.Spec.value('f', "file", "FILE", "the contents of the file are the message"));
		ret.add(ToolOptions.Spec.flag('s', "stdin-file", "all of the standard input is the message"));
		ret.add(ToolOptions.Spec.flag('l', "stdin-line", "each line of the standard input is a message"));
		ret.add(ToolOptions.Spec.flag('n', "null-message", "publish an empty message (with -r, clears the retained message)"));
		ret.add(ToolOptions.Spec.value('q', "qos", "QOS", "the QoS, 0, 1 or 2 (0)"));
		ret.add(ToolOptions.Spec.flag('r', "retain", "the broker retains the message"));
		ret.addAll(ToolConnection.specs());
		ret.add(ToolOptions.Spec.flag((char) 0, "help", "show this help"));
		return ret;
	}

	static String usage(ToolOptions o) {
		return "usage: MqttPub -t topic (-m message | -f file | -s | -l | -n) [options]\n" + o.help();
	}
}
