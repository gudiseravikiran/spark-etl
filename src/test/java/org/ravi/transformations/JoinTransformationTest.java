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

public class JoinTransformationTest {
    static SparkSession spark;

    @BeforeAll
    public static void setup() {
        spark = SparkSession.builder().master("local[1]").appName("test-join").getOrCreate();
    }

    @AfterAll
    public static void tearDown() {
        if (spark != null) spark.stop();
    }

    @Test
    public void testJoin() throws Exception {
        Dataset<Row> customers = spark.read().option("header", "true").option("inferSchema", "true").csv("examples/data/customers.csv");
        Dataset<Row> orders = spark.read().option("header", "true").option("inferSchema", "true").csv("examples/data/orders.csv");

        Map<String, Dataset<Row>> inputs = new HashMap<>();
        inputs.put("customers", customers);
        inputs.put("orders", orders);

        PipelineConfig.TransformationConfig cfg = new PipelineConfig.TransformationConfig();
        cfg.left = "customers";
        cfg.right = "orders";
        cfg.joinType = "inner";
        cfg.condition = "customers.id = orders.customer_id";

        JoinTransformation jt = new JoinTransformation();
        Dataset<Row> out = jt.apply(inputs, cfg);

        assertNotNull(out);
        // expected 4 joined rows
        assertEquals(4, out.count());
    }
}
