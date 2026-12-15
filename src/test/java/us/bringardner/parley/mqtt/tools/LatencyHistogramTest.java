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

import org.junit.jupiter.api.Test;

/**
 * @author Tony Bringardner
 */
class LatencyHistogramTest {

	@Test
	void anEmptyHistogramReportsZero() {
		LatencyHistogram h = new LatencyHistogram();
		assertEquals(0, h.count());
		assertEquals(0, h.min());
		assertEquals(0, h.max());
		assertEquals(0, h.percentile(99));
		assertEquals(0.0, h.mean());
	}

	@Test
	void smallValuesAreKeptExactly() {
		LatencyHistogram h = new LatencyHistogram();
		for (int i = 1; i <= 50; i++) {
			h.record(i);
		}
		assertEquals(50, h.count());
		assertEquals(1, h.min());
		assertEquals(50, h.max());
		assertEquals(25, h.percentile(50));
		assertEquals(50, h.percentile(100));
		assertEquals(25.5, h.mean(), 0.0001);
	}

	@Test
	void largeValuesAreWithinAFewPercent() {
		LatencyHistogram h = new LatencyHistogram();
		for (int i = 1; i <= 100_000; i++) {
			h.record(i * 1000L);
		}
		check(50_000_000L, h.percentile(50));
		check(95_000_000L, h.percentile(95));
		check(99_000_000L, h.percentile(99));
		assertEquals(100_000_000L, h.max());
		assertEquals(1000, h.min());
	}

	private static void check(long wanted, long got) {
		assertTrue(got >= wanted * 0.97 && got <= wanted * 1.04, "wanted about " + wanted + " but got " + got);
	}

	@Test
	void aNegativeTimeIsZeroAndTheTopIsNeverPassed() {
		LatencyHistogram h = new LatencyHistogram();
		h.record(-5);
		h.record(1_000_000_007L);
		assertEquals(0, h.min());
		assertEquals(1_000_000_007L, h.percentile(100));
	}

	@Test
	void everyValueFallsInABucketThatContainsIt() {
		long[] values = { 0, 1, 63, 64, 65, 127, 128, 1000, 123_456_789L, Long.MAX_VALUE / 3, Long.MAX_VALUE };
		for (long v : values) {
			int i = LatencyHistogram.index(v);
			assertTrue(LatencyHistogram.upper(i) >= v, "upper of " + i + " is below " + v);
			if (i > 0) {
				assertTrue(LatencyHistogram.upper(i - 1) < v, "the bucket before " + i + " already holds " + v);
			}
		}
	}

	@Test
	void manyThreadsMayRecordAtOnce() throws Exception {
		LatencyHistogram h = new LatencyHistogram();
		Thread[] t = new Thread[4];
		for (int i = 0; i < t.length; i++) {
			t[i] = new Thread(() -> {
				for (int n = 0; n < 10_000; n++) {
					h.record(n);
				}
			});
			t[i].start();
		}
		for (Thread x : t) {
			x.join();
		}
		assertEquals(40_000, h.count());
	}
}
