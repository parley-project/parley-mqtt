/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *  http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */
package us.bringardner.parley.mqtt.store.bench;

import java.io.IOException;
import java.io.InputStream;
import java.sql.Connection;
import java.sql.Statement;
import java.util.Properties;

import us.bringardner.parley.files.FileSource;
import us.bringardner.parley.files.FileSourceFactory;
import us.bringardner.parley.files.jdbcfile.JdbcFileSourceFactory;

/**
 * Connects the parley-files-jdbc FileSource to a HSQLDB database for the benchmark and the tests,
 * creates its tables, and returns a new, empty directory in it.
 *
 * @author Tony Bringardner
 */
final class JdbcSupport {

	private static JdbcFileSourceFactory factory;

	private JdbcSupport() {
	}

	/**
	 * @param url JDBC url; null is a private in-process HSQLDB held in memory
	 * @return an empty directory (not yet created) in the database
	 */
	static synchronized FileSource connect(String url) throws IOException {
		try {
			if (factory == null) {
				if (url == null) {
					url = "jdbc:hsqldb:mem:mqttbench" + System.nanoTime();
				}
				factory = (JdbcFileSourceFactory) FileSourceFactory.getFileSourceFactory(JdbcFileSourceFactory.FACTORY_ID);
				Properties p = factory.getConnectProperties();
				p.setProperty(JdbcFileSourceFactory.JDBC_URL, url);
				p.setProperty(JdbcFileSourceFactory.JDBC_USERID, "SA");
				p.setProperty(JdbcFileSourceFactory.JDBC_PASSWORD, "");
				if (!factory.connect(p)) {
					throw new IOException("Cannot connect to " + url);
				}
				try (InputStream in = JdbcSupport.class.getResourceAsStream("/Hsqldb.ddl")) {
					String ddl = new String(in.readAllBytes());
					try (Connection con = factory.getConnection(); Statement stmt = con.createStatement()) {
						for (String sql : ddl.split(";")) {
							if (!sql.replaceAll("(?m)^\\s*--.*$", "").trim().isEmpty()) {
								stmt.executeUpdate(sql);
							}
						}
					}
				}
			}
			return factory.createFileSource("/bench-" + System.nanoTime());
		} catch (IOException e) {
			throw e;
		} catch (Exception e) {
			throw new IOException(e);
		}
	}
}
