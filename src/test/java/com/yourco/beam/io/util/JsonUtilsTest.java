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
}
