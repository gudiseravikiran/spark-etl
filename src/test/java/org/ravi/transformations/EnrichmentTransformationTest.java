package org.ravi.transformations;

import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.ravi.core.config.PipelineConfig;

import java.util.HashMap;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

public class EnrichmentTransformationTest {
    static SparkSession spark;

    @BeforeAll
    public static void setup() {
        spark = SparkSession.builder().master("local[1]").appName("test-enrich").getOrCreate();
    }

    @AfterAll
    public static void tearDown() {
        if (spark != null) spark.stop();
    }

    @Test
    public void testEnrichmentAddsColumn() throws Exception {
        Dataset<Row> orders = spark.read().option("header", "true").option("inferSchema", "true").csv("examples/data/orders.csv");
        Map<String, Dataset<Row>> inputs = new HashMap<>();
        inputs.put("orders", orders);

        PipelineConfig.TransformationConfig cfg = new PipelineConfig.TransformationConfig();
        cfg.input = "orders";
        cfg.enrichments = new HashMap<>();
        cfg.enrichments.put("double_amount", "amount * 2");

        EnrichmentTransformation et = new EnrichmentTransformation();
        Dataset<Row> out = et.apply(inputs, cfg);

        assertNotNull(out);
        // ensure new column exists
        assertTrue(java.util.Arrays.asList(out.columns()).contains("double_amount"));
        // validate a value
        Row r = out.filter("order_id = 10").collectAsList().get(0);
        double val = r.getAs("double_amount");
        assertEquals(241.0, val, 0.001);
    }
}
