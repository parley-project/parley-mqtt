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
package us.bringardner.parley.mqtt.store;

import java.io.IOException;

/**
 * A file in the store has a newer format version than this broker knows. The file is not touched
 * and the broker doesn't start, so a newer broker's data is not damaged by an older one.
 *
 * @author Tony Bringardner
 */
public class StoreVersionException extends IOException {

	private static final long serialVersionUID = 1L;

	public StoreVersionException(String message) {
		super(message);
	}
}
