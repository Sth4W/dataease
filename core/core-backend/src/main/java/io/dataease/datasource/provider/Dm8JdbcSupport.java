package io.dataease.datasource.provider;

import io.dataease.dataset.utils.FieldUtils;
import io.dataease.datasource.type.Dm8;
import io.dataease.exception.DEException;
import io.dataease.extensions.datasource.dto.TableField;
import io.dataease.extensions.datasource.vo.DatasourceConfiguration;
import io.dataease.i18n.Translator;
import org.apache.calcite.adapter.jdbc.JdbcSchema;
import org.apache.calcite.schema.SchemaPlus;
import org.apache.calcite.sql.SqlDialect;
import org.apache.calcite.sql.dialect.OracleSqlDialect;
import org.apache.commons.dbcp2.BasicDataSource;
import org.apache.commons.lang3.StringUtils;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.ResultSetMetaData;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;

final class Dm8JdbcSupport {

    static final String SCHEMAS_SQL = """
            SELECT OWNER FROM SYS.ALL_TAB_COMMENTS WHERE TABLE_TYPE IN ('TABLE', 'VIEW')
            UNION SELECT SYS_CONTEXT('USERENV', 'CURRENT_SCHEMA') FROM DUAL
            ORDER BY 1
            """;

    private static final String TABLES_SQL = """
            SELECT TABLE_NAME, COALESCE(COMMENTS, TABLE_NAME)
            FROM SYS.ALL_TAB_COMMENTS
            WHERE OWNER = ? AND TABLE_TYPE IN ('TABLE', 'VIEW')
            ORDER BY TABLE_NAME
            """;

    private static final String COLUMNS_SQL = """
            SELECT col.COLUMN_NAME, col.DATA_TYPE, comments.COMMENTS,
                   CASE WHEN EXISTS (
                       SELECT 1 FROM SYS.ALL_CONSTRAINTS pk
                       JOIN SYS.ALL_CONS_COLUMNS keycol ON keycol.OWNER = pk.OWNER
                           AND keycol.CONSTRAINT_NAME = pk.CONSTRAINT_NAME
                           AND keycol.TABLE_NAME = pk.TABLE_NAME
                       WHERE pk.CONSTRAINT_TYPE = 'P' AND pk.OWNER = col.OWNER
                           AND pk.TABLE_NAME = col.TABLE_NAME AND keycol.COLUMN_NAME = col.COLUMN_NAME
                   ) THEN 1 ELSE 0 END
            FROM SYS.ALL_TAB_COLUMNS col
            LEFT JOIN SYS.ALL_COL_COMMENTS comments ON comments.OWNER = col.OWNER
                AND comments.TABLE_NAME = col.TABLE_NAME AND comments.COLUMN_NAME = col.COLUMN_NAME
            WHERE col.OWNER = ? AND col.TABLE_NAME = ?
            ORDER BY col.COLUMN_ID
            """;

    private static final int METADATA_QUERY_TIMEOUT_SECONDS = 30;

    @FunctionalInterface
    interface TableRowsConsumer {
        void accept(ResultSet rows) throws SQLException;
    }

    private Dm8JdbcSupport() {
    }

    static String requireSchema(DatasourceConfiguration configuration) {
        String schema = configuration.getSchema();
        if (StringUtils.isBlank(schema)) {
            DEException.throwException(Translator.get("i18n_schema_is_empty"));
        }
        return schema;
    }

    static void checkStatus(Connection connection, DatasourceConfiguration configuration) throws SQLException {
        String schema = requireSchema(configuration);
        checkSchema(connection, schema);
        queryTables(connection, schema, rows -> {});
    }

    private static void checkSchema(Connection connection, String schema) throws SQLException {
        try (Statement statement = connection.createStatement()) {
            statement.setQueryTimeout(METADATA_QUERY_TIMEOUT_SECONDS);
            try (ResultSet rows = statement.executeQuery(SCHEMAS_SQL)) {
                while (rows.next()) {
                    if (schema.equals(rows.getString(1))) {
                        return;
                    }
                }
            }
        }
        DEException.throwException("无效的 schema！");
    }

    static void queryTables(Connection connection, String schema, TableRowsConsumer consumer) throws SQLException {
        try (PreparedStatement statement = connection.prepareStatement(TABLES_SQL)) {
            statement.setQueryTimeout(METADATA_QUERY_TIMEOUT_SECONDS);
            statement.setString(1, schema);
            try (ResultSet rows = statement.executeQuery()) {
                consumer.accept(rows);
            }
        }
    }

    static String configurePool(BasicDataSource dataSource, DatasourceConfiguration configuration) {
        String schema = requireSchema(configuration);
        dataSource.setValidationQuery("SELECT 1 FROM DUAL");
        dataSource.setUsername(configuration.getUsername());
        dataSource.setPassword(configuration.getPassword());
        dataSource.setInitialSize(configuration.getInitialPoolSize());
        dataSource.setMaxTotal(configuration.getMaxPoolSize());
        dataSource.setMinIdle(configuration.getMinPoolSize());
        dataSource.setDefaultQueryTimeout(configuration.getQueryTimeout());
        dataSource.setConnectionInitSqls(List.of("SET SCHEMA " + OracleSqlDialect.DEFAULT.quoteIdentifier(schema)));
        return schema;
    }

    static JdbcSchema createSchema(SchemaPlus rootSchema, String alias, BasicDataSource dataSource,
                                   String databaseSchema, SqlDialect dialect) {
        // The DM8 driver can fail to parse the minor version during dialect detection.
        return JdbcSchema.create(rootSchema, alias, dataSource, metadata -> dialect, null, databaseSchema);
    }

    static List<TableField> getTableFields(Connection connection, String schema, String table) throws SQLException {
        Map<String, Integer> jdbcTypes = getColumnJdbcTypes(connection, schema, table);
        Map<String, TableField> fields = new LinkedHashMap<>();
        try (PreparedStatement statement = connection.prepareStatement(COLUMNS_SQL)) {
            statement.setString(1, schema);
            statement.setString(2, table);
            try (ResultSet rows = statement.executeQuery()) {
                while (rows.next()) {
                    String name = rows.getString(1);
                    String type = rows.getString(2).toUpperCase(Locale.ROOT);
                    int deType = FieldUtils.transType2DeType(type, Dm8.TYPE);
                    TableField field = new TableField();
                    field.setOriginName(name);
                    field.setType(type);
                    field.setFieldType(type);
                    field.setDeType(deType);
                    field.setDeExtractType(deType);
                    field.setName(rows.getString(3));
                    field.setPrimary(rows.getInt(4) > 0);
                    field.setTypeNumber(jdbcTypes.get(name));
                    fields.putIfAbsent(name, field);
                }
            }
        }
        return new ArrayList<>(fields.values());
    }

    private static Map<String, Integer> getColumnJdbcTypes(Connection connection, String schema, String table) throws SQLException {
        String sql = "SELECT * FROM " + OracleSqlDialect.DEFAULT.quoteIdentifier(schema) + "."
                + OracleSqlDialect.DEFAULT.quoteIdentifier(table) + " WHERE 1 = 0";
        try (Statement statement = connection.createStatement()) {
            statement.setQueryTimeout(METADATA_QUERY_TIMEOUT_SECONDS);
            try (ResultSet rows = statement.executeQuery(sql)) {
                ResultSetMetaData metadata = rows.getMetaData();
                Map<String, Integer> types = new HashMap<>();
                for (int i = 1; i <= metadata.getColumnCount(); i++) {
                    types.put(metadata.getColumnName(i), metadata.getColumnType(i));
                }
                return types;
            }
        }
    }
}
