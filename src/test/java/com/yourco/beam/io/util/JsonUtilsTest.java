package com.yourco.beam.io.util;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.yourco.beam.model.pipeline.Schemas;
import org.apache.beam.sdk.schemas.Schema;
import org.apache.beam.sdk.values.Row;
import org.junit.jupiter.api.Test;

class JsonUtilsTest {

    @Test
    void rawJsonRowIsStoredAsItsContentNotWrapped() {
        String record = "{\"A\":\"USD\",\"B\":\"US Dollar\"}";
        Row row = Row.withSchema(Schemas.RAW_JSON).addValue(record).build();
        assertEquals(record, JsonUtils.rowToRecordJson(row));
        // the plain serializer still wraps it — that is what used to be stored
        assertTrue(JsonUtils.rowToJson(row).startsWith("{\"raw_json\":\""));
    }

    @Test
    void headerLegendMarkerIsStillRecognisedAfterStoring() {
        String legend = FileHeaderLegend.wrapLegend("{\"A\":\"Currency Code\"}");
        Row row = Row.withSchema(Schemas.RAW_JSON).addValue(legend).build();
        assertTrue(FileHeaderLegend.isMarkerWrapped(JsonUtils.rowToRecordJson(row)));
    }

    @Test
    void typedRowIsSerializedFieldByField() {
        Schema schema = Schema.builder().addStringField("trade_id").addInt64Field("amount").build();
        Row row = Row.withSchema(schema).addValues("T1", 42L).build();
        assertEquals("{\"trade_id\":\"T1\",\"amount\":42}", JsonUtils.rowToRecordJson(row));
    }

    @Test
    void nullRawJsonFallsBackToFieldSerialization() {
        Schema schema = Schema.builder().addNullableStringField("raw_json").build();
        Row row = Row.withSchema(schema).addValue(null).build();
        assertEquals("{\"raw_json\":null}", JsonUtils.rowToRecordJson(row));
        assertFalse(JsonUtils.rowToRecordJson(row).isEmpty());
    }

    @Test
    void nonObjectContentKeepsTheWrappedFormSoPagesStayValidJson() {
        for (String bad : new String[] {"", "   ", "plain text line", "[1,2]", "\"scalar\"", "{\"a\":1} trailing", "{\"a\":"}) {
            Row row = Row.withSchema(Schemas.RAW_JSON).addValue(bad).build();
            String stored = JsonUtils.rowToRecordJson(row);
            assertEquals(JsonUtils.rowToJson(row), stored, "input: " + bad);
            assertTrue(isValidJson("[" + stored + "]"), "page must stay valid for: " + bad);
        }
    }

    @Test
    void pagesBuiltFromStoredRowsAreValidJsonArraysOfObjectsKeyedByColumn() throws Exception {
        java.util.List<String> stored = new java.util.ArrayList<>();
        for (String rec : new String[] {"{\"A\":\"USD\",\"M\":\"20260504\"}", "{\"A\":\"EUR\",\"M\":\"20260505\"}"}) {
            stored.add(JsonUtils.rowToRecordJson(Row.withSchema(Schemas.RAW_JSON).addValue(rec).build()));
        }
        com.fasterxml.jackson.databind.ObjectMapper m = new com.fasterxml.jackson.databind.ObjectMapper();
        // flat page (BQ / API / headerless FILE)
        com.fasterxml.jackson.databind.JsonNode flat = m.readTree("[" + String.join(",", stored) + "]");
        assertEquals("USD", flat.get(0).get("A").asText());
        assertEquals("20260505", flat.get(1).get("M").asText());
        // FILE-with-header page: data rows under Data, legend kept apart under DataHeaders
        String legend = FileHeaderLegend.unwrapLegend(FileHeaderLegend.wrapLegend("{\"A\":\"Currency Code\"}"));
        com.fasterxml.jackson.databind.JsonNode withHeader = m.readTree(FileHeaderLegend.buildPage(stored, legend));
        assertEquals(2, withHeader.get("Data").size());
        assertEquals("USD", withHeader.get("Data").get(0).get("A").asText());
        assertEquals("Currency Code", withHeader.get("DataHeaders").get(0).get("A").asText());
    }

    private static boolean isValidJson(String text) {
        try {
            new com.fasterxml.jackson.databind.ObjectMapper().readTree(text);
            return true;
        } catch (java.io.IOException e) {
            return false;
        }
    }
}
