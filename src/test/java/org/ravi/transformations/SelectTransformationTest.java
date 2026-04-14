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

public class SelectTransformationTest {
    static SparkSession spark;

    @BeforeAll
    public static void setup() {
        spark = SparkSession.builder().master("local[1]").appName("test-select").getOrCreate();
    }

    @AfterAll
    public static void tearDown() {
        if (spark != null) spark.stop();
    }

    @Test
    public void testSelectColumns() throws Exception {
        Dataset<Row> customers = spark.read().option("header", "true").option("inferSchema", "true").csv("examples/data/customers.csv");
        Map<String, Dataset<Row>> inputs = new HashMap<>();
        inputs.put("customers", customers);

        PipelineConfig.TransformationConfig cfg = new PipelineConfig.TransformationConfig();
        cfg.input = "customers";
        cfg.selectColumns = java.util.Arrays.asList("name", "region");

        SelectTransformation st = new SelectTransformation();
        Dataset<Row> out = st.apply(inputs, cfg);

        assertNotNull(out);
        assertEquals(3, out.count());
        assertArrayEquals(new String[]{"name","region"}, out.columns());
    }
}
