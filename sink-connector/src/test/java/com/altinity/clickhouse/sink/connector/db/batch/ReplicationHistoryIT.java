package com.altinity.clickhouse.sink.connector.db.batch;

import com.altinity.clickhouse.sink.connector.ZoneFixtures;
import com.altinity.clickhouse.sink.connector.ClickHouseSinkConnectorConfig;
import com.altinity.clickhouse.sink.connector.converters.ClickHouseConverter.CDC_OPERATION;
import com.altinity.clickhouse.sink.connector.db.DBMetadata;
import com.altinity.clickhouse.sink.connector.metadata.DataTypeRange;
import com.altinity.clickhouse.sink.connector.model.BlockMetaData;
import com.altinity.clickhouse.sink.connector.model.ClickHouseStruct;
import com.clickhouse.jdbc.ClickHouseDataSource;
import io.debezium.data.VariableScaleDecimal;
import io.debezium.time.Date;
import io.debezium.time.MicroTimestamp;
import org.apache.kafka.connect.data.Decimal;
import org.apache.commons.lang3.tuple.MutablePair;
import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.data.SchemaBuilder;
import org.apache.kafka.connect.data.Struct;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.testcontainers.containers.ClickHouseContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

import java.sql.Connection;
import java.math.BigDecimal;
import java.time.ZoneId;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

@Testcontainers
class ReplicationHistoryIT {
    @Container
    private static final ClickHouseContainer CLICKHOUSE = new ClickHouseContainer("clickhouse/clickhouse-server:24.8.8");

    @ParameterizedTest
    @ValueSource(strings = {"is_deleted", "_is_deleted", "history_deleted"})
    void updateAndDeleteLeaveSiblingAccountUntouched(String deleteColumn) throws Exception {
        String table = "accounts_" + deleteColumn;
        boolean businessFlag = !deleteColumn.equals("is_deleted");
        var config = new ClickHouseSinkConnectorConfig(ZoneFixtures.withZones(Map.of("replication.history.enable", "true",
                // The existing engine wins when its column differs from configuration.
                "replacingmergetree.delete.column", businessFlag ? "_is_deleted" : "is_deleted")));
        Map<String, String> columns = new LinkedHashMap<>();
        columns.put("organisation_id", "String"); columns.put("account_id", "String"); columns.put("name", "String");
        if (businessFlag) columns.put("is_deleted", "UInt8");
        columns.put("_valid_from", "DateTime"); columns.put("_valid_to", "DateTime");
        columns.put("_operation", "String"); columns.put("_version", "UInt64"); columns.put(deleteColumn, "UInt8");
        var builder = SchemaBuilder.struct().field("organisation_id", Schema.STRING_SCHEMA)
                .field("account_id", Schema.STRING_SCHEMA).field("name", Schema.STRING_SCHEMA);
        if (businessFlag) builder.field("is_deleted", Schema.INT8_SCHEMA);
        Schema schema = builder.build();
        try (Connection connection = new ClickHouseDataSource(CLICKHOUSE.getJdbcUrl())
                .getConnection(CLICKHOUSE.getUsername(), CLICKHOUSE.getPassword());
             var statement = connection.createStatement()) {
            String ddl = "CREATE TABLE " + table + " (" + columns.entrySet().stream()
                    .map(c -> "`" + c.getKey() + "` " + c.getValue()).collect(java.util.stream.Collectors.joining(","))
                    + ") ENGINE=ReplacingMergeTree(_version," + deleteColumn + ") ORDER BY (organisation_id,account_id,_valid_to)";
            statement.execute(ddl);
            String businessValue = businessFlag ? "1," : "";
            statement.execute("INSERT INTO " + table + " VALUES "
                    + "('org-1','account-A','Alice'," + businessValue + "'2026-01-01 00:00:00','2100-01-01 00:00:00','C',1,0),"
                    + "('org-1','account-B','Bob'," + businessValue + "'2026-01-01 00:00:00','2100-01-01 00:00:00','C',1,0)");
            Struct before = row(schema, "Alice", businessFlag);
            Struct after = row(schema, "Alicia", businessFlag);
            execute(connection, config, columns, deleteColumn, record(before, after, CDC_OPERATION.UPDATE, 1789992000L), table);
            assertSiblingUntouched(connection, table);
            assertEquals(1, count(connection, table, "account_id='account-A' AND name='Alice'"
                    + " AND _valid_to=toDateTime('2026-09-21 12:00:00') AND `" + deleteColumn + "`=0"));
            assertEquals(1, count(connection, table, "name='Alicia' AND `" + deleteColumn + "`=0"
                    + (businessFlag ? " AND is_deleted=1" : "")));

            execute(connection, config, columns, deleteColumn, record(after, null, CDC_OPERATION.DELETE, 1789992060L), table);
            assertSiblingUntouched(connection, table);
            assertEquals(1, count(connection, table, "account_id='account-A' AND _operation='D' AND `" + deleteColumn + "`=1"
                    + (businessFlag ? " AND is_deleted=1" : "")));
            if (businessFlag) assertEquals(0, count(connection, table, "is_deleted!=1"));
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void uuidAndDecimalKeysKeepExactValuesInPredicatesAndAfterImages(boolean variableScale) throws Exception {
        String table = "accounts_decimal_" + variableScale;
        String uuid = "12345678-1234-1234-1234-123456789abc";
        BigDecimal a = new BigDecimal("9007199254740993.000000000000000001");
        BigDecimal b = new BigDecimal("9007199254740993.000000000000000002");
        String decimalType = variableScale ? "Decimal(64,18)" : "Decimal(38,18)";
        var config = new ClickHouseSinkConnectorConfig(ZoneFixtures.withZones(Map.of("replication.history.enable", "true",
                "replacingmergetree.delete.column", "_is_deleted")));
        Map<String, String> columns = new LinkedHashMap<>();
        columns.put("organisation_id", "UUID"); columns.put("account_id", decimalType); columns.put("name", "String");
        columns.put("_valid_from", "DateTime"); columns.put("_valid_to", "DateTime");
        columns.put("_operation", "String"); columns.put("_version", "UInt64"); columns.put("_is_deleted", "UInt8");
        Schema schema = SchemaBuilder.struct().field("organisation_id", Schema.STRING_SCHEMA)
                .field("account_id", variableScale ? VariableScaleDecimal.schema() : Decimal.schema(18))
                .field("name", Schema.STRING_SCHEMA).build();
        Object key = variableScale ? new Struct(VariableScaleDecimal.schema())
                .put("scale", a.scale()).put("value", a.unscaledValue().toByteArray()) : a;
        Struct before = new Struct(schema).put("organisation_id", uuid).put("account_id", key).put("name", "Alice");
        Struct after = new Struct(schema).put("organisation_id", uuid).put("account_id", key).put("name", "Alicia");
        try (Connection connection = new ClickHouseDataSource(CLICKHOUSE.getJdbcUrl())
                .getConnection(CLICKHOUSE.getUsername(), CLICKHOUSE.getPassword());
             var statement = connection.createStatement()) {
            statement.execute("CREATE TABLE " + table + " (" + columns.entrySet().stream()
                    .map(c -> "`" + c.getKey() + "` " + c.getValue()).collect(java.util.stream.Collectors.joining(","))
                    + ") ENGINE=ReplacingMergeTree(_version,_is_deleted) ORDER BY (organisation_id,account_id,_valid_to)");
            statement.execute("INSERT INTO " + table + " VALUES "
                    + "('" + uuid + "','" + a + "','Alice','2026-01-01','2100-01-01','C',1,0),"
                    + "('" + uuid + "','" + b + "','Bob','2026-01-01','2100-01-01','C',1,0)");
            String keyA = "account_id=CAST('" + a + "','" + decimalType + "')";
            String keyB = "account_id=CAST('" + b + "','" + decimalType + "')";
            execute(connection, config, columns, "_is_deleted", record(before, after, CDC_OPERATION.UPDATE, 1789992000L), table);
            assertEquals(1, count(connection, table, keyA + " AND name='Alicia' AND _is_deleted=0"));
            assertEquals(0, count(connection, table, "NOT (" + keyA + " OR " + keyB + ")"), "UPDATE rounded a decimal key");
            assertEquals(1, count(connection, table, keyB));
            execute(connection, config, columns, "_is_deleted", record(after, null, CDC_OPERATION.DELETE, 1789992060L), table);
            assertEquals(1, count(connection, table, keyA + " AND _operation='D' AND _is_deleted=1"));
            assertEquals(1, count(connection, table, keyB + " AND name='Bob' AND _version=1"));
            assertEquals(1, count(connection, table, keyB));
        }
    }

    @Test
    void dateAndTimestampKeysCloseOnlyTheMatchingVersion() throws Exception {
        var config = new ClickHouseSinkConnectorConfig(ZoneFixtures.withZones(Map.of("replication.history.enable", "true",
                "connector.class", "io.debezium.connector.postgresql.PostgresConnector",
                "replacingmergetree.delete.column", "_is_deleted")));
        Map<String, String> columns = new LinkedHashMap<>();
        columns.put("day", "Date32");
        columns.put("event_time", "DateTime64(6, 'UTC')");
        columns.put("name", "String");
        columns.put("_valid_from", "DateTime");
        columns.put("_valid_to", "DateTime");
        columns.put("_operation", "String");
        columns.put("_version", "UInt64");
        columns.put("_is_deleted", "UInt8");
        Schema schema = SchemaBuilder.struct().field("day", Date.schema())
                .field("event_time", MicroTimestamp.schema()).field("name", Schema.STRING_SCHEMA).build();
        long micros = 1705276800123456L;
        Struct first = new Struct(schema).put("day", -1).put("event_time", micros).put("name", "first");
        Struct next = new Struct(schema).put("day", -1).put("event_time", micros).put("name", "next");
        Struct otherDay = new Struct(schema).put("day", 0).put("event_time", micros).put("name", "other day");
        Struct otherTime = new Struct(schema).put("day", -1).put("event_time", micros + 1).put("name", "other time");
        try (Connection connection = new ClickHouseDataSource(CLICKHOUSE.getJdbcUrl())
                .getConnection(CLICKHOUSE.getUsername(), CLICKHOUSE.getPassword());
             var statement = connection.createStatement()) {
            statement.execute("CREATE TABLE daily (" + columns.entrySet().stream()
                    .map(c -> "`" + c.getKey() + "` " + c.getValue()).collect(java.util.stream.Collectors.joining(","))
                    + ") ENGINE=ReplacingMergeTree(_version,_is_deleted) ORDER BY (day,event_time,_valid_to)");
            long start = 1789992000L;
            for (var event : List.of(record(null, first, CDC_OPERATION.CREATE, start),
                    record(null, otherDay, CDC_OPERATION.CREATE, start + 1),
                    record(null, otherTime, CDC_OPERATION.CREATE, start + 2),
                    record(first, next, CDC_OPERATION.UPDATE, start + 3),
                    record(next, null, CDC_OPERATION.DELETE, start + 4))) {
                event.setPrimaryKey(new ArrayList<>(List.of("day", "event_time")));
                execute(connection, config, columns, "_is_deleted", event, "daily");
                if (event.getCdcOperation() == CDC_OPERATION.CREATE) {
                    continue;
                }
                record Version(String day, long micros, String name, long validTo) {}
                List<Version> rows = new ArrayList<>();
                try (var result = statement.executeQuery("SELECT toString(day),toUnixTimestamp64Micro(event_time),"
                        + "name,toUnixTimestamp(_valid_to) FROM daily FINAL WHERE _is_deleted=0 ORDER BY name")) {
                    while (result.next()) {
                        rows.add(new Version(result.getString(1), result.getLong(2), result.getString(3), result.getLong(4)));
                    }
                }
                long open = DataTypeRange.DATETIME32_MAX_TTL;
                long end = event.getCdcOperation() == CDC_OPERATION.UPDATE ? open : start + 4;
                assertEquals(List.of(
                        new Version("1969-12-31", micros, "first", start + 3),
                        new Version("1969-12-31", micros, "next", end),
                        new Version("1970-01-01", micros, "other day", open),
                        new Version("1969-12-31", micros + 1, "other time", open)), rows);
            }
        }
    }

    private static void execute(Connection connection, ClickHouseSinkConnectorConfig config, Map<String, String> columns,
                                String deleteColumn, ClickHouseStruct record, String table) throws Exception {
        List<Map<MutablePair<String, Map<String, Integer>>, List<ClickHouseStruct>>> queries = new ArrayList<>();
        new GroupInsertQueryWithBatchRecords("_version", null, deleteColumn).groupQueryWithRecords(
                List.of(record), queries, new LinkedHashMap<>(), config, table, "default", connection, columns);
        var executor = new PreparedStatementExecutor(deleteColumn, true, null, "_version", "default", ZoneId.of("UTC"));
        assertTrue(executor.addToPreparedStatementBatch("test." + table, queries, new BlockMetaData(), config,
                connection, table, columns, DBMetadata.TABLE_ENGINE.REPLACING_MERGE_TREE));
    }

    private static Struct row(Schema schema, String name, boolean businessFlag) {
        var row = new Struct(schema).put("organisation_id", "org-1").put("account_id", "account-A").put("name", name);
        if (businessFlag) row.put("is_deleted", (byte) 1);
        return row;
    }

    private static ClickHouseStruct record(Struct before, Struct after, CDC_OPERATION operation, long seconds) {
        var record = new ClickHouseStruct();
        record.setTopic("test.accounts"); record.setKafkaPartition(0); record.setKafkaOffset(seconds);
        record.setPrimaryKey(new ArrayList<>(List.of("organisation_id", "account_id")));
        record.setBeforeStruct(before); record.setAfterStruct(after); record.setCdcOperation(operation);
        record.setTsSec(seconds); record.setTs_ms(seconds * 1000); record.setGtid(seconds);
        return record;
    }

    private static long count(Connection connection, String table, String predicate) throws Exception {
        try (var statement = connection.createStatement(); var result = statement.executeQuery("SELECT count() FROM " + table + " WHERE " + predicate)) {
            assertTrue(result.next()); return result.getLong(1);
        }
    }

    private static void assertSiblingUntouched(Connection connection, String table) throws Exception {
        // Read physical rows so a misplaced history close or tombstone remains visible.
        assertEquals(1, count(connection, table, "account_id='account-B'"));
        assertEquals(1, count(connection, table, "account_id='account-B' AND name='Bob' AND _version=1"
                + " AND _valid_from=toDateTime('2026-01-01 00:00:00') AND _valid_to=toDateTime('2100-01-01 00:00:00')"));
    }
}
