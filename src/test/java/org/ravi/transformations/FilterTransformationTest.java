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

public class FilterTransformationTest {
    static SparkSession spark;

    @BeforeAll
    public static void setup() {
        spark = SparkSession.builder().master("local[1]").appName("test-filter").getOrCreate();
    }

    @AfterAll
    public static void tearDown() {
        if (spark != null) spark.stop();
    }

    @Test
    public void testFilter() throws Exception {
        Dataset<Row> df = spark.read().option("header", "true").option("inferSchema", "true").csv("examples/data/orders.csv");
        Map<String, Dataset<Row>> inputs = new HashMap<>();
        inputs.put("orders", df);

        PipelineConfig.TransformationConfig cfg = new PipelineConfig.TransformationConfig();
        cfg.input = "orders";
        cfg.condition = "amount > 100";

        FilterTransformation f = new FilterTransformation();
        Dataset<Row> out = f.apply(inputs, cfg);
        assertNotNull(out);
        // original CSV has 4 rows
        assertEquals(4, df.count());
        // filtered rows with amount > 100 should be 3
        long filtered = out.count();
        assertEquals(3, filtered);
    }
}
