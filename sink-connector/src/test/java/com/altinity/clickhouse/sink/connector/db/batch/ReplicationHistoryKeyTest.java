package com.altinity.clickhouse.sink.connector.db.batch;

import com.altinity.clickhouse.sink.connector.ZoneFixtures;
import com.altinity.clickhouse.sink.connector.ClickHouseSinkConnectorConfig;
import com.altinity.clickhouse.sink.connector.converters.ClickHouseConverter.CDC_OPERATION;
import com.altinity.clickhouse.sink.connector.converters.ClickHouseDataTypeMapper;
import com.altinity.clickhouse.sink.connector.converters.DebeziumConverter;
import com.altinity.clickhouse.sink.connector.db.QueryFormatter;
import com.altinity.clickhouse.sink.connector.model.ClickHouseStruct;
import com.clickhouse.data.ClickHouseDataType;
import io.debezium.data.VariableScaleDecimal;
import io.debezium.time.Date;
import io.debezium.time.MicroTimestamp;
import io.debezium.time.Timestamp;
import io.debezium.time.ZonedTimestamp;
import org.apache.kafka.connect.data.Decimal;
import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.data.SchemaBuilder;
import org.apache.kafka.connect.data.Struct;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.math.BigDecimal;
import java.nio.ByteBuffer;
import java.time.LocalDate;
import java.time.ZoneId;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.regex.Pattern;

import static org.junit.jupiter.api.Assertions.*;

class ReplicationHistoryKeyTest {
    private static final Schema ROW = SchemaBuilder.struct()
            .field("organisation_id", Schema.STRING_SCHEMA)
            .field("account_id", Schema.OPTIONAL_STRING_SCHEMA).build();

    private ClickHouseStruct record(Struct before, Struct after) {
        ClickHouseStruct record = new ClickHouseStruct();
        record.setPrimaryKey(new ArrayList<>(java.util.List.of("organisation_id", "account_id")));
        record.setBeforeStruct(before);
        record.setAfterStruct(after);
        record.setCdcOperation(after == null ? CDC_OPERATION.DELETE : CDC_OPERATION.UPDATE);
        record.setTs_ms(1789992000000L);
        record.setTsSec(1789992000L);
        record.setGtid(12345L);
        return record;
    }

    private Struct row(String account) {
        return new Struct(ROW).put("organisation_id", "org-1").put("account_id", account);
    }

    private ReplicationHistoryHandler handler() {
        return new ReplicationHistoryHandler(new QueryFormatter(), null);
    }

    @ParameterizedTest
    @ValueSource(strings = {"Date", "Date32", "LowCardinality(Nullable(Date32))"})
    void closesOnlyTheBeforeDateOfACompositeKey(String type) {
        Schema schema = SchemaBuilder.struct().field("ref", Schema.STRING_SCHEMA)
                .field("service", Schema.STRING_SCHEMA).field("day", Date.schema()).build();
        String day = type.equals("Date") ? "2024-02-29" : "1969-12-31";
        int days = Math.toIntExact(LocalDate.parse(day).toEpochDay());
        Struct before = new Struct(schema).put("ref", "A").put("service", "B").put("day", days);
        Struct after = new Struct(schema).put("ref", "A").put("service", "B").put("day", days + 1);
        var columns = Map.of("ref", "String", "service", "String", "day", type, "_valid_to", "DateTime");
        String function = type.equals("Date") ? "toDate" : "toDate32";
        String predicate = "WHERE `ref`='A' AND `service`='B' AND `day`=" + function + "('" + day + "') AND";
        var handler = handler();
        for (Struct next : new Struct[]{before, after, null}) {
            var change = record(before, next);
            change.setPrimaryKey(new ArrayList<>(List.of("ref", "service", "day")));
            var params = handler.buildUpdateQueryParams(change);
            assertEquals(next == after, params.isKeyChanged());
            String sql = next == null ? handler.generateDeleteQuery("daily", columns, params).left
                    : handler.generateUpdateQuery("daily", schema.fields(), columns, params).left;
            assertEquals(next == before ? 2 : 3, sql.split(Pattern.quote(predicate), -1).length - 1, sql);
            if (next != null) {
                assertTrue(sql.contains(function + "(?) as `day`"), sql);
            }
        }
    }

    @Test
    void usesSourceTimestampUnitsAndTargetScaleAndZone() {
        assertTemporalKey(handler(), Timestamp.schema(), 1705276800123L, "DateTime64(6, 'UTC')",
                "toDateTime64('2024-01-15 00:00:00.123', 6, 'UTC')");
        assertTemporalKey(handler(), MicroTimestamp.schema(), 1705276800123456L, "Nullable(DateTime64(6))",
                "toDateTime64('2024-01-15 00:00:00.12345600', 6)");
        assertTemporalKey(handler(), MicroTimestamp.schema(), 1705276800123456L, "DateTime",
                "toDateTime('2024-01-15 00:00:00')");
        assertTemporalKey(handler(), ZonedTimestamp.schema(), "2026-11-01T07:30:00.123456Z",
                "DateTime64(6, 'America/Chicago')", "toDateTime64('1793518200.123456', 6, 'America/Chicago')");
        assertTemporalKey(handler(), ZonedTimestamp.schema(), "2024-01-15T00:00:00Z",
                "DateTime('Europe/Warsaw')", "toDateTime('2024-01-15 01:00:00.000000', 'Europe/Warsaw')");
        var session = new ReplicationHistoryHandler(new ClickHouseSinkConnectorConfig(ZoneFixtures.withZones(Map.of("database.connectionTimeZone", "Europe/Warsaw"))), ZoneId.of("Europe/Warsaw"));
        assertTemporalKey(session, Timestamp.schema(), 1705276800123L, "Nullable(DateTime64)",
                "toDateTime64('2024-01-15 00:00:00.123', 3)");
        var config = new ClickHouseSinkConnectorConfig(ZoneFixtures.withZones(Map.of("database.connectionTimeZone", "Europe/Warsaw")));
        assertTemporalKey(new ReplicationHistoryHandler(config, ZoneId.of("UTC")),
                Timestamp.schema(), 1705276800123L, "DateTime64(3, 'UTC')",
                "toDateTime64('1705273200.123000', 3, 'UTC')");
    }

    @Test
    void honorsDateRangePolicyAndRejectsMismatchedSchemas() {
        assertTemporalKey(handler(), Date.schema(), -1, "Date", "toDate('1970-01-01')");
        var config = new ClickHouseSinkConnectorConfig(ZoneFixtures.withZones(Map.of("clamp.out.of.range", "false")));
        var strict = new ReplicationHistoryHandler(config, ZoneId.of("UTC"));
        assertThrows(DebeziumConverter.ValueOutOfRangeException.class,
                () -> assertTemporalKey(strict, Date.schema(), -1, "Date", ""));
        assertThrows(IllegalStateException.class, () -> assertTemporalKey(handler(), Date.schema(), 1, "DateTime", ""));
        assertThrows(IllegalStateException.class, () -> assertTemporalKey(handler(), Schema.INT64_SCHEMA, 1L, "DateTime64(3)", ""));
    }

    private void assertTemporalKey(ReplicationHistoryHandler handler, Schema key, Object value,
                                   String targetType, String expected) {
        Schema schema = SchemaBuilder.struct().field("organisation_id", Schema.STRING_SCHEMA)
                .field("account_id", key).build();
        Struct before = new Struct(schema).put("organisation_id", "org-1").put("account_id", value);
        var columns = Map.of("organisation_id", "String", "account_id", targetType, "_valid_to", "DateTime");
        var params = handler.buildUpdateQueryParams(record(before, before));
        String update = handler.generateUpdateQuery("events", schema.fields(), columns, params).left;
        String delete = handler.generateDeleteQuery("events", columns, params).left;
        String predicate = Pattern.quote("WHERE `organisation_id`='org-1' AND `account_id`=" + expected + " AND");
        String placeholder = expected.replaceFirst("'[^']+'", "?");
        assertTrue(update.contains(placeholder + " as `account_id`"), update);
        assertEquals(2, update.split(predicate, -1).length - 1, update);
        assertEquals(3, delete.split(predicate, -1).length - 1, delete);
    }

    @Test
    void keepsEveryKeyComponentAndUsesBeforeImageForChangedKeys() {
        var params = handler().buildUpdateQueryParams(record(row("old-account"), row("new-account")));
        assertEquals(Map.of("organisation_id", "org-1", "account_id", "old-account"), params.getPrimaryKey());
        assertEquals(params.getPrimaryKey(), handler().buildUpdateQueryParams(record(row("old-account"), null)).getPrimaryKey());
        assertEquals("new-account", handler().buildUpdateQueryParams(record(null, row("new-account"))).getPrimaryKey().get("account_id"));
    }

    @Test
    void rejectsIncompleteKeysInsteadOfBroadeningThePredicate() {
        assertThrows(IllegalArgumentException.class, () -> handler().buildUpdateQueryParams(record(row(null), row("account-A"))));
        var missing = new Struct(SchemaBuilder.struct().field("organisation_id", Schema.STRING_SCHEMA).build())
                .put("organisation_id", "org-1");
        assertThrows(IllegalArgumentException.class, () -> handler().buildUpdateQueryParams(record(missing, null)));
        var noKey = record(null, row("account-A"));
        noKey.setPrimaryKey(new ArrayList<>());
        assertThrows(IllegalStateException.class, () -> handler().buildUpdateQueryParams(noKey));
    }

    @Test
    void quotesAllStringKeyComponentsIncludingBackslashesAndWrappedTypes() {
        var params = handler().buildUpdateQueryParams(record(row("a\\'b"), null));
        var query = handler().generateDeleteQuery("accounts",
                Map.of("organisation_id", "LowCardinality(String)", "account_id", "String"), params).left;
        String predicate = "WHERE `organisation_id`='org-1' AND `account_id`='a\\\\''b' AND";
        assertEquals(3, query.split(Pattern.quote(predicate), -1).length - 1);
        assertThrows(IllegalStateException.class, () -> handler().generateDeleteQuery("accounts",
                Map.of("organisation_id", "String"), params));
    }

    @Test
    void customDeleteColumnPreservesBusinessIsDeletedAndFiltersBothBranches() {
        var config = new ClickHouseSinkConnectorConfig(ZoneFixtures.withZones(Map.of("replacingmergetree.delete.column", "_is_deleted")));
        var custom = new ReplicationHistoryHandler(config, ZoneId.of("UTC"));
        var record = record(row("account-A"), row("account-A"));
        var params = custom.buildUpdateQueryParams(record);
        Map<String, String> columns = new LinkedHashMap<>(Map.of("organisation_id", "String", "account_id", "String",
                "is_deleted", "UInt8", "_is_deleted", "UInt8", "_valid_to", "DateTime", "_version", "UInt64"));
        var update = custom.generateUpdateQuery("accounts", ROW.fields(), columns, params);
        var delete = custom.generateDeleteQuery("accounts", columns, params);
        for (String sql : java.util.List.of(update.left, delete.left)) {
            assertTrue(sql.contains("AND `_is_deleted` = 0"));
            assertFalse(sql.contains("AND `is_deleted` = 0"));
        }
        assertTrue(update.right.containsKey("is_deleted"));
        assertFalse(update.right.containsKey("_is_deleted"));
        assertFalse(PreparedStatementFieldMapper.isUnboundByDesign("is_deleted", "_is_deleted"));
        assertTrue(PreparedStatementFieldMapper.isUnboundByDesign("_is_deleted", "_is_deleted"));
    }

    @Test
    void postgresHistoryUsesTheSameVersionAndTimestampAsPlainInserts() {
        var record = record(null, row("account-A"));
        record.setTsSec(-1);
        record.setGtid(-1);
        record.setSequenceNumber(1790586515666000001L);
        var params = handler().buildUpdateQueryParams(record);
        assertEquals(ReplicationHistoryHandler.historyVersion(record), params.getVersion());
        assertEquals("1789992000", params.getBinlogRecordTimestamp());
        record.setVersion(12345L);
        record.setTs_ms(0);
        record.setDebezium_ts_ms(1789992000000L);
        assertEquals("1789992000", handler().buildUpdateQueryParams(record).getBinlogRecordTimestamp());
    }

    @ParameterizedTest
    @ValueSource(strings = {"9007199254740993.000000000000000001", "-123.4500", "1E+20", "0.000000000000000001"})
    void decodesVariableScaleNumericKeysWithoutLosingPrecision(String number) throws Exception {
        BigDecimal value = new BigDecimal(number);
        Schema decimalSchema = VariableScaleDecimal.schema();
        Schema schema = SchemaBuilder.struct().field("organisation_id", Schema.STRING_SCHEMA)
                .field("account_id", decimalSchema).build();
        byte[] bytes = value.unscaledValue().toByteArray();
        ByteBuffer buffer = ByteBuffer.allocateDirect(bytes.length + 2);
        buffer.put((byte) 99).put(bytes).put((byte) 99).flip();
        buffer.position(1).limit(bytes.length + 1);
        for (Object carrier : java.util.List.of(bytes, buffer.asReadOnlyBuffer())) {
            Struct decimal = new Struct(decimalSchema).put("scale", value.scale()).put("value", carrier);
            Struct before = new Struct(schema).put("organisation_id", "org-1").put("account_id", decimal);
            var params = handler().buildUpdateQueryParams(record(before, before));
            assertEquals(value, params.getPrimaryKey().get("account_id"));
            var columns = Map.of("organisation_id", "String", "account_id", "Decimal(64,18)");
            String expected = "`account_id`=CAST('" + value.toPlainString() + "', 'Decimal(64,18)')";
            String delete = handler().generateDeleteQuery("accounts", columns, params).left;
            String update = handler().generateUpdateQuery("accounts", schema.fields(), columns, params).left;
            assertEquals(3, delete.split(Pattern.quote(expected), -1).length - 1);
            assertEquals(2, update.split(Pattern.quote(expected), -1).length - 1);
            for (String sql : java.util.List.of(delete, update)) {
                assertFalse(sql.contains("Struct{"));
                assertFalse(sql.contains("[B@"));
            }
            var bound = new java.util.concurrent.atomic.AtomicReference<Object>();
            var ps = (java.sql.PreparedStatement) java.lang.reflect.Proxy.newProxyInstance(
                    getClass().getClassLoader(), new Class<?>[]{java.sql.PreparedStatement.class}, (proxy, method, args) -> {
                        assertEquals("setBigDecimal", method.getName());
                        assertEquals(1, args[0]);
                        bound.set(args[1]);
                        return null;
                    });
            assertTrue(ClickHouseDataTypeMapper.convert(Schema.Type.STRUCT, VariableScaleDecimal.LOGICAL_NAME,
                    decimal, 1, ps, new ClickHouseSinkConnectorConfig(ZoneFixtures.withZones(Map.of())), ClickHouseDataType.Decimal, ZoneId.of("UTC")));
            assertEquals(value, bound.get());
            if (carrier instanceof ByteBuffer) {
                assertEquals(1, ((ByteBuffer) carrier).position());
                assertEquals(bytes.length + 1, ((ByteBuffer) carrier).limit());
            }
        }
    }

    @Test
    void fixedScaleDecimalKeyAlsoUsesAnExactTypedLiteral() {
        Schema schema = SchemaBuilder.struct().field("organisation_id", Schema.STRING_SCHEMA)
                .field("account_id", Decimal.schema(18)).build();
        BigDecimal value = new BigDecimal("9007199254740993.000000000000000001");
        Struct before = new Struct(schema).put("organisation_id", "org-1").put("account_id", value);
        var params = handler().buildUpdateQueryParams(record(before, null));
        String sql = handler().generateDeleteQuery("accounts",
                Map.of("organisation_id", "String", "account_id", "Nullable(Decimal(38,18))"), params).left;
        assertTrue(sql.contains("`account_id`=CAST('9007199254740993.000000000000000001', 'Nullable(Decimal(38,18))')"));
    }

}
