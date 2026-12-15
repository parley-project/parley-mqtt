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

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * The options of the command-line tools, in the style of mosquitto_pub and mosquitto_sub: a short option ({@code -h host}, flags
 * may be written together as {@code -rv}) and a long alias ({@code --host host} or {@code --host=host}) for each. An option is known
 * by its long name. {@code --} ends the options.
 *
 * @author Tony Bringardner
 */
public class ToolOptions {

	/** One option: a short name (0 for none), a long name, whether it takes a value, and its help line */
	public static final class Spec {
		private final char shortName;
		private final String longName;
		private final boolean hasValue;
		private final String valueName;
		private final String help;

		private Spec(char shortName, String longName, boolean hasValue, String valueName, String help) {
			this.shortName = shortName;
			this.longName = longName;
			this.hasValue = hasValue;
			this.valueName = valueName;
			this.help = help;
		}

		/** A flag */
		public static Spec flag(char shortName, String longName, String help) {
			return new Spec(shortName, longName, false, null, help);
		}

		/** An option with a value */
		public static Spec value(char shortName, String longName, String valueName, String help) {
			return new Spec(shortName, longName, true, valueName, help);
		}

		public String getLongName() {
			return longName;
		}

		public char getShortName() {
			return shortName;
		}

		public boolean hasValue() {
			return hasValue;
		}

		String usage() {
			StringBuilder ret = new StringBuilder("  ");
			if (shortName != 0) {
				ret.append('-').append(shortName).append(", ");
			} else {
				ret.append("    ");
			}
			ret.append("--").append(longName);
			if (hasValue) {
				ret.append(' ').append(valueName);
			}
			return ret.toString();
		}
	}

	private final List<Spec> specs = new ArrayList<>();
	private final Map<String, List<String>> values = new LinkedHashMap<>();
	private final List<String> positional = new ArrayList<>();

	public ToolOptions(List<Spec> specs) {
		this.specs.addAll(specs);
		for (int i = 0; i < this.specs.size(); i++) {
			Spec a = this.specs.get(i);
			for (int j = i + 1; j < this.specs.size(); j++) {
				Spec b = this.specs.get(j);
				if (a.longName.equals(b.longName) || (a.shortName != 0 && a.shortName == b.shortName)) {
					throw new IllegalArgumentException("The option is defined twice: " + a.longName + " and " + b.longName);
				}
			}
		}
	}

	/**
	 * @throws UsageException if an option is unknown or has no value
	 */
	public void parse(String[] args) throws UsageException {
		values.clear();
		positional.clear();
		int i = 0;
		boolean optionsEnded = false;
		while (i < args.length) {
			String a = args[i++];
			if (optionsEnded || a.equals("-") || !a.startsWith("-")) {
				positional.add(a);
			} else if (a.equals("--")) {
				optionsEnded = true;
			} else if (a.startsWith("--")) {
				String name = a.substring(2);
				String attached = null;
				int eq = name.indexOf('=');
				if (eq >= 0) {
					attached = name.substring(eq + 1);
					name = name.substring(0, eq);
				}
				Spec s = byLong(name);
				if (s == null) {
					throw new UsageException("Unknown option: --" + name);
				}
				if (s.hasValue) {
					if (attached == null) {
						if (i >= args.length) {
							throw new UsageException("The option --" + name + " needs a value");
						}
						attached = args[i++];
					}
					add(s, attached);
				} else {
					if (attached != null) {
						throw new UsageException("The option --" + name + " takes no value");
					}
					add(s, "true");
				}
			} else {
				// -abc: flags together; the last may take a value
				for (int k = 1; k < a.length(); k++) {
					char c = a.charAt(k);
					Spec s = byShort(c);
					if (s == null) {
						throw new UsageException("Unknown option: -" + c);
					}
					if (s.hasValue) {
						String v;
						if (k + 1 < a.length()) {
							throw new UsageException("The option -" + c + " needs a value, so it must come last when options are written together");
						}
						if (i >= args.length) {
							throw new UsageException("The option -" + c + " needs a value");
						}
						v = args[i++];
						add(s, v);
					} else {
						add(s, "true");
					}
				}
			}
		}
	}

	private void add(Spec s, String value) {
		values.computeIfAbsent(s.longName, k -> new ArrayList<>()).add(value);
	}

	private Spec byLong(String name) {
		for (Spec s : specs) {
			if (s.longName.equals(name)) {
				return s;
			}
		}
		return null;
	}

	private Spec byShort(char c) {
		for (Spec s : specs) {
			if (s.shortName == c) {
				return s;
			}
		}
		return null;
	}

	/** @return true if the option was given */
	public boolean has(String longName) {
		check(longName);
		return values.containsKey(longName);
	}

	/** @return the value of the option, the last one if it was given more than once; null if it was not given */
	public String get(String longName) {
		check(longName);
		List<String> v = values.get(longName);
		return v == null ? null : v.get(v.size() - 1);
	}

	public String get(String longName, String defaultValue) {
		String v = get(longName);
		return v == null ? defaultValue : v;
	}

	/** @return every value given for the option, in order; empty if none */
	public List<String> getAll(String longName) {
		check(longName);
		List<String> v = values.get(longName);
		return v == null ? new ArrayList<>() : new ArrayList<>(v);
	}

	/**
	 * @return the value as a whole number in a range
	 * @throws UsageException if it is not one
	 */
	public int getInt(String longName, int defaultValue, int min, int max) throws UsageException {
		String v = get(longName);
		if (v == null) {
			return defaultValue;
		}
		try {
			int ret = Integer.parseInt(v.trim());
			if (ret < min || ret > max) {
				throw new UsageException("The option --" + longName + " is a number from " + min + " to " + max + ": " + v);
			}
			return ret;
		} catch (NumberFormatException e) {
			throw new UsageException("The option --" + longName + " is a number from " + min + " to " + max + ": " + v);
		}
	}

	/** @return what is left after the options */
	public List<String> getPositional() {
		return new ArrayList<>(positional);
	}

	private void check(String longName) {
		if (byLong(longName) == null) {
			throw new IllegalArgumentException("Not an option of this tool: " + longName);
		}
	}

	/** @return one line per option, for the help */
	public String help() {
		StringBuilder ret = new StringBuilder();
		int width = 0;
		for (Spec s : specs) {
			width = Math.max(width, s.usage().length());
		}
		for (Spec s : specs) {
			String u = s.usage();
			ret.append(u);
			for (int i = u.length(); i < width + 2; i++) {
				ret.append(' ');
			}
			ret.append(s.help).append('\n');
		}
		return ret.toString();
	}
}
