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
package us.bringardner.parley.mqtt;

import java.io.IOException;
import java.util.List;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import us.bringardner.parley.core.NamedThreadFactory;
import us.bringardner.parley.core.setting.SettingDescriptor;
import us.bringardner.parley.core.setting.SettingType;
import us.bringardner.parley.core.util.Durations;
import us.bringardner.parley.files.FileSource;
import us.bringardner.parley.mqtt.codec.MqttFrameDecoder;
import us.bringardner.parley.net.nio.NioServer;

/**
 * An MQTT 3.1.1 server on one port. A NioServer has one port, and its {@code secure} setting makes
 * the whole port TLS, so a broker that offers a plain port and a TLS port runs two of these on one
 * {@link MqttBroker}.
 * <p>
 * Without a broker the server makes its own when it starts, from the {@code dataStore} setting, which
 * it requires, and closes it when it stops. Given a broker (the constructor), it uses that one and
 * leaves opening and closing it to the caller.
 * <p>
 * Settings, with the prefix {@code parley.mqtt}: port (1883) and the other settings of NioServer,
 * and {@value #PROPERTY_SYNC_WRITES}, {@value #PROPERTY_ALLOW_ANONYMOUS}, {@value #PROPERTY_MAX_PACKET_SIZE},
 * {@value #PROPERTY_CONNECT_TIMEOUT}, {@value #PROPERTY_HANDLER_THREADS} and
 * {@value #PROPERTY_MAX_PENDING_WRITE_BYTES}. Users are checked by the server's user registry
 * (the {@code authenticationProvider} setting).
 *
 * @author Tony Bringardner
 */
public class MqttServer extends NioServer {

	public static final int DEFAULT_PORT = 1883;
	public static final String PROPERTY_PREFIX = "parley.mqtt";

	/** Setting: true to make each write to the store durable before the client is answered; used when this server makes its own broker */
	public static final String PROPERTY_SYNC_WRITES = "syncWrites";
	public static final boolean DEFAULT_SYNC_WRITES = true;
	/** Setting: true to let a client connect without a user name */
	public static final String PROPERTY_ALLOW_ANONYMOUS = "allowAnonymous";
	public static final boolean DEFAULT_ALLOW_ANONYMOUS = false;
	/** Setting: the largest packet, in bytes, a client may send */
	public static final String PROPERTY_MAX_PACKET_SIZE = "maxPacketSize";
	public static final int DEFAULT_MAX_PACKET_SIZE = MqttFrameDecoder.DEFAULT_MAX_PACKET_SIZE;
	/** Setting: how long a connection has to send CONNECT; 0 for no limit */
	public static final String PROPERTY_CONNECT_TIMEOUT = "connectTimeout";
	public static final long DEFAULT_CONNECT_TIMEOUT = 30000;
	/** Setting: how many threads handle the packets of all connections */
	public static final String PROPERTY_HANDLER_THREADS = "handlerThreads";
	public static final int DEFAULT_HANDLER_THREADS = 16;
	/** Setting: a QoS 0 message is not sent to a client while more than this many bytes wait to be written to it */
	public static final String PROPERTY_MAX_PENDING_WRITE_BYTES = "maxPendingWriteBytes";
	public static final long DEFAULT_MAX_PENDING_WRITE_BYTES = 1024 * 1024;

	private MqttBroker broker;
	private boolean ownsBroker;
	private ExecutorService ownExecutor;

	private Boolean syncWrites;
	private Boolean allowAnonymous;
	private Integer maxPacketSize;
	private Long connectTimeout;
	private Integer handlerThreads;
	private Long maxPendingWriteBytes;

	/** A server that makes its own broker from the dataStore setting */
	public MqttServer() {
		this(null);
	}

	/**
	 * @param broker the broker to serve, opened by the caller; null to make one when the server starts
	 */
	public MqttServer(MqttBroker broker) {
		super(DEFAULT_PORT);
		setName("MQTT server");
		setPropertyPrefix(PROPERTY_PREFIX);
		this.broker = broker;
		setHandlerFactory(() -> new MqttConnectionHandler(this));
		setDecoderFactory(() -> new MqttFrameDecoder(getMaxPacketSize()));
	}

	/** @return the broker, or null if this server makes its own and has not started */
	public synchronized MqttBroker getBroker() {
		return broker;
	}

	@Override
	protected boolean isLoginRequired() {
		// a client may stay connected without a user, so the framework's login time limit does not apply
		return false;
	}

	@Override
	protected Throwable prepareToStart() {
		Throwable ret = super.prepareToStart();
		if (ret != null) {
			return ret;
		}
		synchronized (this) {
			if (broker == null) {
				FileSource root = getDataStore();
				if (root == null) {
					return new IllegalStateException("The MQTT server needs a place to keep its messages: set " + propertyName(PROPERTY_DATA_STORE));
				}
				MqttBroker made = new MqttBroker(root, isSyncWrites());
				try {
					made.open();
				} catch (IOException | RuntimeException e) {
					return e;
				}
				broker = made;
				ownsBroker = true;
			}
			if (getHandlerExecutor() == null) {
				ownExecutor = Executors.newFixedThreadPool(Math.max(1, getHandlerThreads()), NamedThreadFactory.numbered("mqtt-handler-"));
				setHandlerExecutor(ownExecutor);
			}
		}
		return null;
	}

	@Override
	protected void afterRun() {
		super.afterRun();
		ExecutorService executor;
		MqttBroker toClose = null;
		synchronized (this) {
			executor = ownExecutor;
			ownExecutor = null;
			if (executor != null) {
				setHandlerExecutor(null);
			}
			if (ownsBroker) {
				toClose = broker;
				broker = null;
				ownsBroker = false;
			}
		}
		if (executor != null) {
			executor.shutdown();
			try {
				if (!executor.awaitTermination(10, TimeUnit.SECONDS)) {
					executor.shutdownNow();
				}
			} catch (InterruptedException e) {
				executor.shutdownNow();
				Thread.currentThread().interrupt();
			}
		}
		if (toClose != null) {
			toClose.close();
		}
	}

	// ------------------------------------------------------------------ settings

	public boolean isSyncWrites() {
		Boolean v = syncWrites;
		return v != null ? v : getBooleanProperty(propertyName(PROPERTY_SYNC_WRITES), DEFAULT_SYNC_WRITES);
	}

	public void setSyncWrites(boolean v) {
		syncWrites = v;
	}

	public boolean isAllowAnonymous() {
		Boolean v = allowAnonymous;
		return v != null ? v : getBooleanProperty(propertyName(PROPERTY_ALLOW_ANONYMOUS), DEFAULT_ALLOW_ANONYMOUS);
	}

	public void setAllowAnonymous(boolean v) {
		allowAnonymous = v;
	}

	public int getMaxPacketSize() {
		Integer v = maxPacketSize;
		return Math.max(1, v != null ? v : getIntProperty(propertyName(PROPERTY_MAX_PACKET_SIZE), DEFAULT_MAX_PACKET_SIZE));
	}

	public void setMaxPacketSize(int v) {
		maxPacketSize = v;
	}

	/** @return milliseconds a connection has to send CONNECT; 0 for no limit */
	public long getConnectTimeout() {
		Long v = connectTimeout;
		return Math.max(0, v != null ? v : getDuration(propertyName(PROPERTY_CONNECT_TIMEOUT), DEFAULT_CONNECT_TIMEOUT));
	}

	public void setConnectTimeout(long milliSeconds) {
		connectTimeout = milliSeconds;
	}

	public int getHandlerThreads() {
		Integer v = handlerThreads;
		return Math.max(1, v != null ? v : getIntProperty(propertyName(PROPERTY_HANDLER_THREADS), DEFAULT_HANDLER_THREADS));
	}

	public void setHandlerThreads(int v) {
		handlerThreads = v;
	}

	public long getMaxPendingWriteBytes() {
		Long v = maxPendingWriteBytes;
		return Math.max(0, v != null ? v : getIntProperty(propertyName(PROPERTY_MAX_PENDING_WRITE_BYTES), (int) DEFAULT_MAX_PENDING_WRITE_BYTES));
	}

	public void setMaxPendingWriteBytes(long v) {
		maxPendingWriteBytes = v;
	}

	@Override
	public List<SettingDescriptor> getSettingDescriptors() {
		List<SettingDescriptor> ret = super.getSettingDescriptors();
		ret.add(dataStoreDescriptor());
		ret.add(SettingDescriptor.builder(PROPERTY_SYNC_WRITES, SettingType.TRUE_FALSE)
				.label("Sync writes")
				.description("Make each change to the message store durable before the client is answered, so an acknowledged message survives a power failure. Off is faster and can lose recent messages.")
				.defaultValue(String.valueOf(DEFAULT_SYNC_WRITES))
				.setter(value -> setSyncWrites(Boolean.parseBoolean(value.trim())))
				.getter(() -> String.valueOf(isSyncWrites()))
				.build());
		ret.add(SettingDescriptor.builder(PROPERTY_ALLOW_ANONYMOUS, SettingType.TRUE_FALSE)
				.label("Allow anonymous")
				.description("Let a client connect without a user name. Off: a client without one is refused as not authorized.")
				.defaultValue(String.valueOf(DEFAULT_ALLOW_ANONYMOUS))
				.setter(value -> setAllowAnonymous(Boolean.parseBoolean(value.trim())))
				.getter(() -> String.valueOf(isAllowAnonymous()))
				.build());
		ret.add(SettingDescriptor.builder(PROPERTY_MAX_PACKET_SIZE, SettingType.WHOLE_NUMBER)
				.label("Largest packet")
				.description("The largest packet, in bytes, a client may send. A larger one ends the connection.")
				.defaultValue(String.valueOf(DEFAULT_MAX_PACKET_SIZE))
				.min(1)
				.setter(value -> setMaxPacketSize(Integer.parseInt(value.trim())))
				.getter(() -> String.valueOf(getMaxPacketSize()))
				.build());
		ret.add(SettingDescriptor.builder(PROPERTY_CONNECT_TIMEOUT, SettingType.TIME_SPAN)
				.label("Connect timeout")
				.description("How long a new connection has to send CONNECT before it is closed. 0 means no limit.")
				.defaultValue(Durations.format(DEFAULT_CONNECT_TIMEOUT))
				.min(0)
				.setter(value -> setConnectTimeout(Durations.parse(value)))
				.getter(() -> Durations.format(getConnectTimeout()))
				.build());
		ret.add(SettingDescriptor.builder(PROPERTY_HANDLER_THREADS, SettingType.WHOLE_NUMBER)
				.label("Handler threads")
				.description("How many threads handle the packets of all connections. The packets of one connection are always handled one at a time, in order.")
				.defaultValue(String.valueOf(DEFAULT_HANDLER_THREADS))
				.min(1)
				.advanced(true)
				.setter(value -> setHandlerThreads(Integer.parseInt(value.trim())))
				.getter(() -> String.valueOf(getHandlerThreads()))
				.build());
		ret.add(SettingDescriptor.builder(PROPERTY_MAX_PENDING_WRITE_BYTES, SettingType.WHOLE_NUMBER)
				.label("Most bytes waiting for a client")
				.description("A message that may be left out (QoS 0) is not sent to a client while more than this many bytes wait to be written to it, because it is slow to read.")
				.defaultValue(String.valueOf(DEFAULT_MAX_PENDING_WRITE_BYTES))
				.min(0)
				.advanced(true)
				.setter(value -> setMaxPendingWriteBytes(Long.parseLong(value.trim())))
				.getter(() -> String.valueOf(getMaxPendingWriteBytes()))
				.build());
		return ret;
	}
}
