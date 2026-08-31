/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.postgresql.transforms.timescaledb;

import static org.assertj.core.api.Assertions.assertThat;

import java.io.IOException;
import java.net.SocketException;
import java.sql.SQLException;
import java.sql.SQLNonTransientException;
import java.sql.SQLRecoverableException;
import java.sql.SQLSyntaxErrorException;
import java.sql.SQLTimeoutException;
import java.sql.SQLTransactionRollbackException;
import java.sql.SQLTransientConnectionException;
import java.sql.SQLTransientException;

import org.junit.jupiter.api.Test;

/**
 * Unit tests for {@link QueryInformationSchemaMetadata#isRetriable(Throwable)}.
 *
 * The transform wraps any {@link SQLException} thrown by its catalog queries in a
 * {@code DebeziumException}, which Kafka Connect's {@code RetryWithToleranceOperator} treats as
 * terminal. The fix re-throws qualifying transient failures as
 * {@link org.apache.kafka.connect.errors.RetriableException} so Connect's retry-with-backoff loop
 * kicks in. These tests pin down which exception types qualify.
 */
class QueryInformationSchemaMetadataTest {

    @Test
    void sqlTransientExceptionIsRetriable() {
        assertThat(QueryInformationSchemaMetadata.isRetriable(new SQLTransientException("temporary failure")))
                .isTrue();
    }

    @Test
    void sqlTransientConnectionExceptionIsRetriable() {
        assertThat(QueryInformationSchemaMetadata.isRetriable(new SQLTransientConnectionException("connection broken")))
                .isTrue();
    }

    @Test
    void sqlTimeoutExceptionIsRetriable() {
        assertThat(QueryInformationSchemaMetadata.isRetriable(new SQLTimeoutException("query timeout")))
                .isTrue();
    }

    @Test
    void sqlTransactionRollbackExceptionIsRetriable() {
        assertThat(QueryInformationSchemaMetadata.isRetriable(new SQLTransactionRollbackException("deadlock detected")))
                .isTrue();
    }

    @Test
    void sqlRecoverableExceptionIsRetriable() {
        assertThat(QueryInformationSchemaMetadata.isRetriable(new SQLRecoverableException("connection in invalid state")))
                .isTrue();
    }

    /**
     * Mirrors the exception shape from the bug report: the Postgres JDBC driver wraps the
     * underlying {@link SocketException} from the OS in a {@code PSQLException} ("An I/O error
     * occurred while sending to the backend") which itself extends {@link SQLException}. The
     * classifier has to walk the cause chain to find the network-level failure.
     */
    @Test
    void socketResetWrappedInSqlExceptionIsRetriable() {
        final var socketException = new SocketException("Connection reset by peer");
        final var psqlException = new SQLException("An I/O error occurred while sending to the backend", "08006");
        psqlException.initCause(socketException);

        assertThat(QueryInformationSchemaMetadata.isRetriable(psqlException)).isTrue();
    }

    @Test
    void nestedSocketExceptionDeepInChainIsRetriable() {
        var cause = new SocketException("Broken pipe");
        var intermediate = new RuntimeException("wrapper 1", cause);
        var outer = new SQLException("outer", intermediate);

        assertThat(QueryInformationSchemaMetadata.isRetriable(outer)).isTrue();
    }

    @Test
    void sqlSyntaxErrorIsNotRetriable() {
        // A bad query is a permanent failure; retrying it will keep failing identically.
        assertThat(QueryInformationSchemaMetadata.isRetriable(new SQLSyntaxErrorException("syntax error at or near \"FROM\"")))
                .isFalse();
    }

    @Test
    void sqlNonTransientExceptionIsNotRetriable() {
        assertThat(QueryInformationSchemaMetadata.isRetriable(new SQLNonTransientException("permanent failure")))
                .isFalse();
    }

    @Test
    void plainSqlExceptionWithoutTransientCauseIsNotRetriable() {
        assertThat(QueryInformationSchemaMetadata.isRetriable(new SQLException("some other failure")))
                .isFalse();
    }

    @Test
    void runtimeExceptionWithoutTransientCauseIsNotRetriable() {
        assertThat(QueryInformationSchemaMetadata.isRetriable(new RuntimeException("unexpected", new IOException("disk full"))))
                .isFalse();
    }

    @Test
    void nullThrowableIsNotRetriable() {
        assertThat(QueryInformationSchemaMetadata.isRetriable(null)).isFalse();
    }
}
