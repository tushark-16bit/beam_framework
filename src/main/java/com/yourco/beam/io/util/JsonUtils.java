package com.yourco.beam.io.util;

import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.ObjectReader;
import org.apache.beam.sdk.schemas.Schema;
import org.apache.beam.sdk.values.Row;

import java.util.List;

/**
 * Shared JSON serialization utilities for sink transforms.
 *
 * <p>Handles Beam {@link Row} field types correctly:
 * strings are quoted and escaped, numerics and booleans are unquoted,
 * null values are emitted as JSON {@code null}.
 */
public final class JsonUtils {

    private JsonUtils() {}

    /** Strict reader: one complete JSON value, no trailing text. Thread-safe. */
    private static final ObjectReader STRICT =
        new ObjectMapper().reader().with(DeserializationFeature.FAIL_ON_TRAILING_TOKENS);

    /**
     * Serializes a {@link Row} to a JSON object string.
     *
     * <p>Type mapping:
     * <ul>
     *   <li>STRING → {@code "value"} (with {@code "} and {@code \} escaped)</li>
     *   <li>BOOLEAN, BYTE, INT16, INT32, INT64, FLOAT, DOUBLE, DECIMAL → bare value</li>
     *   <li>null → {@code null}</li>
     *   <li>All other types → quoted {@code toString()}</li>
     * </ul>
     */
    public static String rowToJson(Row row) {
        List<Schema.Field> fields = row.getSchema().getFields();
        StringBuilder sb = new StringBuilder("{");
        for (int i = 0; i < fields.size(); i++) {
            Schema.Field field = fields.get(i);
            if (i > 0) sb.append(',');
            sb.append('"').append(field.getName()).append("\":");
            appendValue(sb, row.getValue(field.getName()), field.getType());
        }
        return sb.append('}').toString();
    }

    /**
     * Serializes a row for storage in {@code DaRec}: the record itself, not the Beam row around it.
     *
     * <p>File, API, Pub/Sub, GCS and untyped-BigQuery sources emit single-field
     * {@code raw_json STRING} rows whose value is already the record as a JSON object (or a
     * marker-wrapped header legend). {@link #rowToJson} would wrap it again as
     * {@code {"raw_json":"{\"A\":...}"}}, so {@code JSON_VALUE(row, '$.A')} would return NULL
     * and the legend marker would never be recognised. Such a row is therefore stored as its
     * {@code raw_json} content; every other row (typed BigQuery) is serialized field by field.
     *
     * <p>The content is unwrapped only when it really is one complete JSON <em>object</em>. Anything
     * else (a blank or non-JSON line from a GCS source, a bare scalar or array) keeps the wrapped,
     * escaped form, which is always valid JSON — splicing it raw into a page would corrupt the
     * whole page.
     */
    public static String rowToRecordJson(Row row) {
        List<Schema.Field> fields = row.getSchema().getFields();
        if (fields.size() == 1 && "raw_json".equals(fields.get(0).getName())
                && fields.get(0).getType().getTypeName() == Schema.TypeName.STRING) {
            String content = row.getString("raw_json");
            if (content != null && isJsonObject(content)) {
                return content;
            }
        }
        return rowToJson(row);
    }

    private static boolean isJsonObject(String text) {
        String t = text.trim();
        if (t.isEmpty() || t.charAt(0) != '{') {
            return false;
        }
        try {
            JsonNode node = STRICT.readTree(t);
            return node != null && node.isObject();
        } catch (java.io.IOException e) {
            return false;
        }
    }

    private static void appendValue(StringBuilder sb, Object value, Schema.FieldType type) {
        if (value == null) {
            sb.append("null");
            return;
        }
        switch (type.getTypeName()) {
            case BOOLEAN, BYTE, INT16, INT32, INT64, FLOAT, DOUBLE, DECIMAL ->
                    sb.append(value);
            case STRING ->
                    sb.append('"')
                      .append(value.toString().replace("\\", "\\\\").replace("\"", "\\\""))
                      .append('"');
            default ->
                    sb.append('"').append(value).append('"');
        }
    }
}
