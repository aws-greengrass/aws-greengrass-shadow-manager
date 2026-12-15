/*
 * Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
 * SPDX-License-Identifier: Apache-2.0
 */

package com.aws.greengrass.integrationtests;

import com.aws.greengrass.shadowmanager.ShadowManagerDAOImpl;
import com.aws.greengrass.shadowmanager.ShadowManagerDatabase;
import com.aws.greengrass.shadowmanager.model.ShadowDocument;
import com.aws.greengrass.shadowmanager.util.JsonUtil;
import com.aws.greengrass.testcommons.testutilities.GGExtension;
import org.apache.commons.io.FileUtils;
import org.flywaydb.core.internal.exception.FlywaySqlException;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.api.extension.ExtensionContext;
import org.junit.jupiter.api.io.TempDir;
import org.mockito.junit.jupiter.MockitoExtension;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.Optional;

import static com.aws.greengrass.testcommons.testutilities.ExceptionLogProtector.ignoreExceptionOfType;
import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.is;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;

/**
 * Integration tests for the runtime self-heal rebuild of the local shadow database, exercised against a
 * real H2 database (not mocks).
 */
@ExtendWith({MockitoExtension.class, GGExtension.class})
class ShadowManagerSelfHealTest {
    private static final String THING = "thing";
    private static final String SHADOW = "shadow";
    private static final byte[] DOC =
            "{\"version\": 1, \"state\": {\"reported\": {\"name\": \"x\"}}}".getBytes(StandardCharsets.UTF_8);

    @TempDir
    Path rootDir;

    private ShadowManagerDatabase database;

    @BeforeEach
    void before() throws IOException {
        JsonUtil.loadSchema();
        database = new ShadowManagerDatabase(rootDir);
        database.install();
    }

    @AfterEach
    void after() throws IOException {
        database.close();
        FileUtils.deleteDirectory(rootDir.toFile());
    }

    @Test
    void GIVEN_populated_database_WHEN_rebuild_THEN_schema_is_recreated_empty_and_usable() {
        ShadowManagerDAOImpl dao = new ShadowManagerDAOImpl(database);
        dao.updateShadowThing(THING, SHADOW, DOC, 1);
        assertThat(dao.getShadowThing(THING, SHADOW).isPresent(), is(true));

        // WHEN the local database is rebuilt
        assertDoesNotThrow(database::rebuild);

        // THEN the database is usable again and the previous (local-only) shadow is gone
        assertThat(database.isInitialized(), is(true));
        Optional<ShadowDocument> afterRebuild = dao.getShadowThing(THING, SHADOW);
        assertThat(afterRebuild.isPresent(), is(false));

        // AND the recreated database accepts new writes
        dao.updateShadowThing(THING, SHADOW, DOC, 1);
        assertThat(dao.getShadowThing(THING, SHADOW).isPresent(), is(true));
    }

    @Test
    void GIVEN_rebuilt_database_WHEN_reads_and_writes_THEN_no_error() {
        ShadowManagerDAOImpl dao = new ShadowManagerDAOImpl(database);

        // rebuilding an empty database is safe and leaves it usable
        assertDoesNotThrow(database::rebuild);
        assertThat(database.isInitialized(), is(true));
        assertDoesNotThrow(() -> dao.getShadowThing(THING, SHADOW));
    }

    @Test
    void GIVEN_intact_database_WHEN_recover_THEN_data_is_preserved() {
        // recover() verifies before destroying: a false corruption signal on a healthy database must NOT
        // delete it. A real failure code can come from a transient cause (e.g. an interrupted query), so
        // recover() must reopen/verify the existing file and only delete if it genuinely fails to open.
        ShadowManagerDAOImpl dao = new ShadowManagerDAOImpl(database);
        dao.updateShadowThing(THING, SHADOW, DOC, 1);
        assertThat(dao.getShadowThing(THING, SHADOW).isPresent(), is(true));

        // WHEN recover() runs on an intact database
        assertDoesNotThrow(database::recover);

        // THEN the database is usable and the existing shadow is still there (not deleted)
        assertThat(database.isInitialized(), is(true));
        assertThat(dao.getShadowThing(THING, SHADOW).isPresent(), is(true));
    }

    @Test
    void GIVEN_damaged_data_pages_with_intact_header_WHEN_recover_THEN_database_is_recreated_and_usable(
            ExtensionContext context) throws Exception {
        // the verify logs the read failure it detects
        ignoreExceptionOfType(context, org.h2.jdbc.JdbcSQLNonTransientException.class);
        ignoreExceptionOfType(context, IOException.class);
        ignoreExceptionOfType(context, IllegalStateException.class);
        ShadowManagerDAOImpl dao = new ShadowManagerDAOImpl(database);
        char[] pad = new char[4096];
        java.util.Arrays.fill(pad, 'a');
        byte[] doc = ("{\"version\": 1, \"state\": {\"reported\": {\"k\": \"" + new String(pad) + "\"}}}")
                .getBytes(StandardCharsets.UTF_8);
        for (int i = 0; i < 3000; i++) {
            dao.updateShadowThing(THING + i, SHADOW, doc, 1);
        }
        database.close();
        // overwrite the last 4 KB of the file: the header and schema stay readable, shadow data does not
        Path file = rootDir.resolve("shadow.mv.db");
        try (java.io.RandomAccessFile raf = new java.io.RandomAccessFile(file.toFile(), "rw")) {
            raf.seek(raf.length() - 4096);
            raf.write(new byte[4096]);
        }
        database.install();

        assertDoesNotThrow(database::recover);

        // the verify read the data, found it unreadable, and recreated the database instead of keeping it
        assertThat(database.isInitialized(), is(true));
        assertDoesNotThrow(() -> dao.getShadowThing(THING + "0", SHADOW));
        dao.updateShadowThing(THING, SHADOW, DOC, 1);
        assertThat(dao.getShadowThing(THING, SHADOW).isPresent(), is(true));
    }

    @Test
    void GIVEN_session_left_open_WHEN_recover_THEN_recovery_succeeds_and_data_is_readable() throws Exception {
        ShadowManagerDAOImpl dao = new ShadowManagerDAOImpl(database);
        dao.updateShadowThing(THING, SHADOW, DOC, 1);
        // a connection left open, as after a failure: disposing the pool alone would not close the database
        java.sql.Connection leaked = database.getPool().getConnection();
        try {
            assertDoesNotThrow(database::recover);

            assertThat(database.isInitialized(), is(true));
            assertThat(dao.getShadowThing(THING, SHADOW).isPresent(), is(true));
        } finally {
            leaked.close();
        }
    }

    @Test
    void GIVEN_file_corrupted_while_open_WHEN_recover_THEN_recovery_succeeds_and_database_is_usable(
            ExtensionContext context) throws Exception {
        ignoreExceptionOfType(context, org.h2.jdbc.JdbcSQLNonTransientException.class);
        ignoreExceptionOfType(context, IOException.class);
        ignoreExceptionOfType(context, IllegalStateException.class);
        // logged by recover() when the corruption already breaks the open, before the row reads
        ignoreExceptionOfType(context, FlywaySqlException.class);
        ShadowManagerDAOImpl dao = new ShadowManagerDAOImpl(database);
        char[] pad = new char[4096];
        java.util.Arrays.fill(pad, 'a');
        byte[] doc = ("{\"version\": 1, \"state\": {\"reported\": {\"k\": \"" + new String(pad) + "\"}}}")
                .getBytes(StandardCharsets.UTF_8);
        for (int i = 0; i < 3000; i++) {
            dao.updateShadowThing(THING + i, SHADOW, doc, 1);
        }
        Thread.sleep(1500);
        // corrupt the middle half of the file while the database is still open
        try (java.io.RandomAccessFile raf = new java.io.RandomAccessFile(
                rootDir.resolve("shadow.mv.db").toFile(), "rw")) {
            byte[] junk = new byte[(int) (raf.length() / 2)];
            java.util.Arrays.fill(junk, (byte) 0x5A);
            raf.seek(raf.length() / 4);
            raf.write(junk);
        }
        for (int i = 0; i < 3000; i++) {
            try {
                dao.getShadowThing(THING + i, SHADOW);
            } catch (com.aws.greengrass.shadowmanager.exception.ShadowManagerDataException e) {
                // expected: reads of the corrupted pages fail
            }
        }

        // the close must not leave the file lock held, or reopening in this JVM fails
        assertDoesNotThrow(() -> dao.recoverDatabase(database::recover));

        assertThat(database.isInitialized(), is(true));
        dao.updateShadowThing(THING, SHADOW, DOC, 1);
        assertThat(dao.getShadowThing(THING, SHADOW).isPresent(), is(true));
    }
}
