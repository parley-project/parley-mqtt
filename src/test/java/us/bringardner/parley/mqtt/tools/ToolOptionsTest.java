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
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.List;

import org.junit.jupiter.api.Test;

import us.bringardner.parley.mqtt.tools.ToolOptions.Spec;

/**
 * @author Tony Bringardner
 */
class ToolOptionsTest {

	private static ToolOptions options() {
		return new ToolOptions(List.of(Spec.value('h', "host", "HOST", "the host"), Spec.value('t', "topic", "TOPIC", "a topic"),
				Spec.flag('r', "retain", "retain"), Spec.flag('v', "verbose", "verbose"), Spec.value('q', "qos", "QOS", "the qos"),
				Spec.flag((char) 0, "tls", "use TLS")));
	}

	@Test
	void shortAndLongOptionsAreTheSame() throws Exception {
		ToolOptions o = options();
		o.parse(new String[] { "-h", "a", "--topic", "x/y", "--qos=2", "-r", "--tls" });
		assertEquals("a", o.get("host"));
		assertEquals("x/y", o.get("topic"));
		assertEquals(2, o.getInt("qos", 0, 0, 2));
		assertTrue(o.has("retain"));
		assertTrue(o.has("tls"));
		assertFalse(o.has("verbose"));
		assertNull(o.get("verbose"));
		assertEquals("dflt", o.get("verbose", "dflt"));
	}

	@Test
	void flagsMayBeWrittenTogetherAndTheLastMayTakeAValue() throws Exception {
		ToolOptions o = options();
		o.parse(new String[] { "-rvt", "a/b" });
		assertTrue(o.has("retain"));
		assertTrue(o.has("verbose"));
		assertEquals("a/b", o.get("topic"));
		assertThrows(UsageException.class, () -> options().parse(new String[] { "-tr", "a" }));
	}

	@Test
	void anOptionMayBeGivenMoreThanOnce() throws Exception {
		ToolOptions o = options();
		o.parse(new String[] { "-t", "a", "-t", "b/#", "--topic=c" });
		assertEquals(List.of("a", "b/#", "c"), o.getAll("topic"));
		assertEquals("c", o.get("topic"));
		assertEquals(List.of(), o.getAll("host"));
	}

	@Test
	void aValueMayStartWithADashAndTwoDashesEndTheOptions() throws Exception {
		ToolOptions o = options();
		o.parse(new String[] { "-t", "-odd", "--", "-r", "rest", "-" });
		assertEquals("-odd", o.get("topic"));
		assertFalse(o.has("retain"));
		assertEquals(List.of("-r", "rest", "-"), o.getPositional());
	}

	@Test
	void wrongOptionsAreUsageErrors() {
		assertEquals("Unknown option: --nope", assertThrows(UsageException.class, () -> options().parse(new String[] { "--nope" })).getMessage());
		assertEquals("Unknown option: -z", assertThrows(UsageException.class, () -> options().parse(new String[] { "-z" })).getMessage());
		assertThrows(UsageException.class, () -> options().parse(new String[] { "--host" }));
		assertThrows(UsageException.class, () -> options().parse(new String[] { "-h" }));
		assertThrows(UsageException.class, () -> options().parse(new String[] { "--tls=yes" }));
	}

	@Test
	void numbersAreChecked() throws Exception {
		ToolOptions o = options();
		o.parse(new String[] { "-q", "3" });
		assertThrows(UsageException.class, () -> o.getInt("qos", 0, 0, 2));
		o.parse(new String[] { "-q", "x" });
		assertThrows(UsageException.class, () -> o.getInt("qos", 0, 0, 2));
		o.parse(new String[] {});
		assertEquals(7, o.getInt("qos", 7, 0, 2));
	}

	@Test
	void parsingAgainStartsOver() throws Exception {
		ToolOptions o = options();
		o.parse(new String[] { "-r", "x" });
		o.parse(new String[] { "-v" });
		assertFalse(o.has("retain"));
		assertEquals(List.of(), o.getPositional());
	}

	@Test
	void anOptionTwiceDefinedIsAProgrammingError() {
		assertThrows(IllegalArgumentException.class, () -> new ToolOptions(List.of(Spec.flag('a', "one", "x"), Spec.flag('a', "two", "y"))));
		assertThrows(IllegalArgumentException.class, () -> new ToolOptions(List.of(Spec.flag('a', "one", "x"), Spec.flag('b', "one", "y"))));
		assertThrows(IllegalArgumentException.class, () -> options().has("unknown"));
	}

	@Test
	void theHelpListsEveryOption() {
		String help = options().help();
		assertTrue(help.contains("-h, --host HOST"), help);
		assertTrue(help.contains("--tls"), help);
		assertEquals(6, help.split("\n").length);
	}
}
