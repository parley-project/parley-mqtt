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
import java.io.InputStream;
import java.io.OutputStream;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;

import us.bringardner.parley.files.FileSource;
import us.bringardner.parley.files.Syncable;

/**
 * The few file operations every layout needs, so no layout repeats them.
 */
final class Io {

	private Io() {
	}

	/**
	 * Writes (or appends) the bytes and closes the file. With sync, an output stream that is
	 * {@link Syncable} is synced first, which is what the broker must do before it acknowledges
	 * a message (decision 10 of the design). A FileSource whose stream is not Syncable (the
	 * memory file system) has nothing to sync.
	 */
	static void write(FileSource file, byte[] data, boolean append, boolean sync) throws IOException {
		try (OutputStream out = file.getOutputStream(append)) {
			out.write(data);
			out.flush();
			syncIf(out, sync);
		}
	}

	/** Syncs the stream when asked and when it can be synced. */
	static void syncIf(OutputStream out, boolean sync) throws IOException {
		if (sync && out instanceof Syncable) {
			((Syncable) out).sync();
		}
	}

	static byte[] readAll(FileSource file) throws IOException {
		try (InputStream in = file.getInputStream()) {
			return in.readAllBytes();
		}
	}

	/** Returns the named directory under root, creating it when it is not there. */
	static FileSource dir(FileSource root, String name) throws IOException {
		FileSource ret = root.getChild(name);
		if (!ret.exists()) {
			ret.mkdirs();
		}
		return ret;
	}

	/** Deletes the file, or the directory and everything under it. */
	static void deleteTree(FileSource file) throws IOException {
		if (file.isDirectory()) {
			FileSource[] children = file.listFiles();
			if (children != null) {
				for (FileSource child : children) {
					deleteTree(child);
				}
			}
		}
		file.delete();
	}

	/** The file name for a client ID or topic: lowercase hex of SHA-256 (decision 19 of the design). */
	static String hashName(String text) {
		try {
			byte[] digest = MessageDigest.getInstance("SHA-256").digest(text.getBytes(StandardCharsets.UTF_8));
			StringBuilder ret = new StringBuilder(digest.length * 2);
			for (byte b : digest) {
				ret.append(Character.forDigit((b >> 4) & 0xf, 16)).append(Character.forDigit(b & 0xf, 16));
			}
			return ret.toString();
		} catch (NoSuchAlgorithmException e) {
			// SHA-256 is required of every Java platform
			throw new IllegalStateException(e);
		}
	}
}
