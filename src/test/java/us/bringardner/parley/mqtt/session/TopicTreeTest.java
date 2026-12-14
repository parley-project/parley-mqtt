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
package us.bringardner.parley.mqtt.session;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.Map;
import java.util.Set;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.ArrayList;
import java.util.List;

import org.junit.jupiter.api.Test;

/**
 * @author Tony Bringardner
 */
class TopicTreeTest {

	private static Set<String> clients(TopicTree t, String topic) {
		return t.match(topic).keySet();
	}

	@Test
	void exactAndSingleLevel() {
		TopicTree t = new TopicTree();
		t.subscribe("a", "sport/tennis/player1", 0);
		t.subscribe("b", "sport/+/player1", 1);
		t.subscribe("c", "+/+", 0);
		assertEquals(Set.of("a", "b"), clients(t, "sport/tennis/player1"));
		assertEquals(Set.of("c"), clients(t, "sport/tennis"));
		assertEquals(Set.of(), clients(t, "sport"));
		assertEquals(Set.of(), clients(t, "sport/tennis/player2"));
	}

	@Test
	void multiLevelMatchesParent() {
		TopicTree t = new TopicTree();
		t.subscribe("a", "sport/tennis/player1/#", 0);
		t.subscribe("b", "#", 0);
		assertEquals(Set.of("a", "b"), clients(t, "sport/tennis/player1"));
		assertEquals(Set.of("a", "b"), clients(t, "sport/tennis/player1/ranking"));
		assertEquals(Set.of("a", "b"), clients(t, "sport/tennis/player1/score/wimbledon"));
		assertEquals(Set.of("b"), clients(t, "sport/tennis"));
	}

	@Test
	void emptyLevels() {
		TopicTree t = new TopicTree();
		t.subscribe("a", "/finance", 0);
		t.subscribe("b", "+/+", 0);
		t.subscribe("c", "+", 0);
		assertEquals(Set.of("a", "b"), clients(t, "/finance"));
		assertEquals(Set.of("c"), clients(t, "finance"));
		assertEquals(Set.of(), clients(t, "//"));
		t.subscribe("d", "a//b", 0);
		assertEquals(Set.of("d"), clients(t, "a//b"));
		assertEquals(Set.of("b"), clients(t, "a/b")); // only +/+ matches it, not a//b
	}

	@Test
	void systemTopicsAreNotMatchedByFirstLevelWildcards() {
		TopicTree t = new TopicTree();
		t.subscribe("hash", "#", 0);
		t.subscribe("plus", "+/monitor/Clients", 0);
		t.subscribe("sys", "$SYS/#", 0);
		t.subscribe("sysplus", "$SYS/+/x", 0);
		t.subscribe("exact", "$SYS/monitor/Clients", 0);
		assertEquals(Set.of("sys", "exact"), clients(t, "$SYS/monitor/Clients"));
		assertEquals(Set.of("sys", "sysplus"), clients(t, "$SYS/b/x"));
		assertEquals(Set.of("hash", "plus"), clients(t, "other/monitor/Clients"));
	}

	@Test
	void highestQosWinsAndClientIsListedOnce() {
		TopicTree t = new TopicTree();
		t.subscribe("a", "x/#", 0);
		t.subscribe("a", "x/y", 2);
		t.subscribe("a", "+/y", 1);
		Map<String, Integer> m = t.match("x/y");
		assertEquals(1, m.size());
		assertEquals(2, m.get("a"));
	}

	@Test
	void subscribingAgainReplacesQos() {
		TopicTree t = new TopicTree();
		t.subscribe("a", "x", 0);
		t.subscribe("a", "x", 1);
		assertEquals(1, t.match("x").get("a"));
		assertEquals(1, t.size());
	}

	@Test
	void unsubscribeRemovesAndPrunes() {
		TopicTree t = new TopicTree();
		t.subscribe("a", "x/y/z", 0);
		t.subscribe("b", "x/y/z", 0);
		t.unsubscribe("a", "x/y/z");
		assertEquals(Set.of("b"), clients(t, "x/y/z"));
		t.unsubscribe("a", "x/y/z"); // nothing to do
		t.unsubscribe("b", "x/y/z");
		assertTrue(t.isEmpty());
		assertEquals(0, t.size());
	}

	@Test
	void removeClientRemovesAllItsSubscriptions() {
		TopicTree t = new TopicTree();
		t.subscribe("a", "x/#", 0);
		t.subscribe("a", "y/+", 1);
		t.subscribe("b", "x/#", 0);
		t.removeClient("a");
		assertEquals(Set.of("b"), clients(t, "x/1"));
		assertEquals(Set.of(), clients(t, "y/1"));
		assertEquals(1, t.size());
		t.removeClient("a"); // already gone
		t.removeClient("b");
		assertTrue(t.isEmpty());
	}

	@Test
	void concurrentUse() throws Exception {
		TopicTree t = new TopicTree();
		ExecutorService pool = Executors.newFixedThreadPool(4);
		try {
			List<Future<?>> all = new ArrayList<>();
			for (int w = 0; w < 4; w++) {
				final int id = w;
				all.add(pool.submit(() -> {
					for (int i = 0; i < 2000; i++) {
						String c = "c" + id;
						t.subscribe(c, "a/" + (i % 10) + "/+", 1);
						t.match("a/" + (i % 10) + "/z");
						t.unsubscribe(c, "a/" + (i % 10) + "/+");
					}
				}));
			}
			for (Future<?> f : all) {
				f.get(30, TimeUnit.SECONDS);
			}
		} finally {
			pool.shutdownNow();
			assertTrue(pool.awaitTermination(10, TimeUnit.SECONDS));
		}
		assertTrue(t.isEmpty());
	}
}
