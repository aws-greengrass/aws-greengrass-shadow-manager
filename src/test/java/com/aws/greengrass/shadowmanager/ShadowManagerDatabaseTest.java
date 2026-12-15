/*
 * Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
 * SPDX-License-Identifier: Apache-2.0
 */

package com.aws.greengrass.shadowmanager;

import com.aws.greengrass.testcommons.testutilities.GGExtension;
import org.flywaydb.core.internal.exception.FlywaySqlException;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.api.extension.ExtensionContext;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.Arrays;

import static com.aws.greengrass.testcommons.testutilities.ExceptionLogProtector.ignoreExceptionOfType;
import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.is;

@ExtendWith(GGExtension.class)
class ShadowManagerDatabaseTest {
    private static final String THING_NAME = "testThing";
    private static final String SHADOW_NAME = "testShadow";

    @TempDir
    Path rootDir;

    private ShadowManagerDatabase database;

    @BeforeEach
    void setup() {
        database = new ShadowManagerDatabase(rootDir);
    }

    @AfterEach
    void cleanup() {
        database.close();
    }

    @Test
    void GIVEN_new_database_WHEN_install_THEN_initialized_and_data_kept_across_close() throws Exception {
        assertThat(database.isInitialized(), is(false));

        database.install();
        assertThat(database.isInitialized(), is(true));
        insertDocument();
        database.close();

        database.install();
        assertThat(database.isInitialized(), is(true));
        assertThat(documentCount(), is(1));
    }

    @Test
    void GIVEN_healthy_database_WHEN_recover_THEN_data_kept() throws Exception {
        database.install();
        insertDocument();

        database.recover();

        assertThat(database.isInitialized(), is(true));
        assertThat(documentCount(), is(1));
    }

    @Test
    void GIVEN_healthy_database_WHEN_recreate_THEN_empty_usable_database() throws Exception {
        database.install();
        insertDocument();

        database.recreate();

        assertThat(database.isInitialized(), is(true));
        assertThat(documentCount(), is(0));
        insertDocument();
        assertThat(documentCount(), is(1));
    }

    @Test
    void GIVEN_corrupted_database_file_WHEN_install_THEN_recreated(ExtensionContext context) throws Exception {
        ignoreExceptionOfType(context, FlywaySqlException.class);
        database.install();
        insertDocument();
        database.close();
        corruptDatabaseFile();

        database.install();

        assertThat(database.isInitialized(), is(true));
        assertThat(documentCount(), is(0));
        insertDocument();
        assertThat(documentCount(), is(1));
    }

    private void insertDocument() throws SQLException {
        try (Connection c = database.getPool().getConnection();
             PreparedStatement st = c.prepareStatement(
                     "INSERT INTO documents (thingName, shadowName, document) VALUES (?, ?, ?)")) {
            st.setString(1, THING_NAME);
            st.setString(2, SHADOW_NAME);
            st.setBytes(3, "{\"state\":{}}".getBytes(StandardCharsets.UTF_8));
            st.execute();
        }
    }

    private int documentCount() throws SQLException {
        try (Connection c = database.getPool().getConnection();
             PreparedStatement st = c.prepareStatement("SELECT COUNT(*) FROM documents");
             ResultSet rs = st.executeQuery()) {
            rs.next();
            return rs.getInt(1);
        }
    }

    private void corruptDatabaseFile() throws IOException {
        Path file = rootDir.resolve("shadow.mv.db");
        byte[] garbage = new byte[(int) Files.size(file)];
        Arrays.fill(garbage, (byte) 0x5A);
        Files.write(file, garbage);
    }
}
