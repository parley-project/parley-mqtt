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

import java.util.concurrent.atomic.AtomicLongArray;
import java.util.concurrent.atomic.LongAccumulator;
import java.util.concurrent.atomic.LongAdder;

/**
 * Times in nanoseconds, kept in buckets that grow by a power of two with 32 steps in each, so a percentile is right to about 3 %
 * at any size. Recording takes no lock, so many threads may record at once.
 *
 * @author Tony Bringardner
 */
public final class LatencyHistogram {

	private static final int SUB_BITS = 5;
	private static final int SUB_COUNT = 1 << SUB_BITS;
	/** values below this are kept exactly */
	private static final int EXACT = 2 * SUB_COUNT;
	private static final int BUCKETS = (64 - SUB_BITS + 1) * SUB_COUNT;

	private final AtomicLongArray counts = new AtomicLongArray(BUCKETS);
	private final LongAdder count = new LongAdder();
	private final LongAdder sum = new LongAdder();
	private final LongAccumulator min = new LongAccumulator(Math::min, Long.MAX_VALUE);
	private final LongAccumulator max = new LongAccumulator(Math::max, Long.MIN_VALUE);

	/** @param nanos a time; a negative one (clocks that disagree a little) is taken as 0 */
	public void record(long nanos) {
		long v = Math.max(0, nanos);
		counts.incrementAndGet(index(v));
		count.increment();
		sum.add(v);
		min.accumulate(v);
		max.accumulate(v);
	}

	public long count() {
		return count.sum();
	}

	/** @return the smallest time recorded, 0 if none */
	public long min() {
		return count() == 0 ? 0 : min.get();
	}

	/** @return the largest time recorded, 0 if none */
	public long max() {
		return count() == 0 ? 0 : max.get();
	}

	/** @return the mean in nanoseconds, 0 if none */
	public double mean() {
		long n = count();
		return n == 0 ? 0 : (double) sum.sum() / n;
	}

	/**
	 * @param p from 0 to 100
	 * @return the time that p percent of the recordings are at or below (the top of its bucket, never above the largest recorded); 0 if none
	 */
	public long percentile(double p) {
		long n = count();
		if (n == 0) {
			return 0;
		}
		if (p <= 0) {
			return min();
		}
		long wanted = (long) Math.ceil(Math.min(100, p) / 100.0 * n);
		long seen = 0;
		for (int i = 0; i < BUCKETS; i++) {
			seen += counts.get(i);
			if (seen >= wanted) {
				return Math.max(min(), Math.min(upper(i), max()));
			}
		}
		return max();
	}

	static int index(long v) {
		if (v < EXACT) {
			return (int) v;
		}
		int msb = 63 - Long.numberOfLeadingZeros(v);
		int shift = msb - SUB_BITS;
		return ((shift + 1) << SUB_BITS) + (int) ((v >>> shift) - SUB_COUNT);
	}

	static long upper(int index) {
		if (index < EXACT) {
			return index;
		}
		int shift = (index >> SUB_BITS) - 1;
		long lower = (long) (SUB_COUNT + (index & (SUB_COUNT - 1))) << shift;
		return lower + (1L << shift) - 1;
	}
}
