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

public class AggregationTransformationTest {
    static SparkSession spark;

    @BeforeAll
    public static void setup() {
        spark = SparkSession.builder().master("local[1]").appName("test-agg").getOrCreate();
    }

    @AfterAll
    public static void tearDown() {
        if (spark != null) spark.stop();
    }

    @Test
    public void testAggregationAfterJoinAndFilter() throws Exception {
        Dataset<Row> customers = spark.read().option("header", "true").option("inferSchema", "true").csv("examples/data/customers.csv");
        Dataset<Row> orders = spark.read().option("header", "true").option("inferSchema", "true").csv("examples/data/orders.csv");

        Map<String, Dataset<Row>> inputs = new HashMap<>();
        inputs.put("customers", customers);
        inputs.put("orders", orders);

        // perform join
        PipelineConfig.TransformationConfig joinCfg = new PipelineConfig.TransformationConfig();
        joinCfg.left = "customers";
        joinCfg.right = "orders";
        joinCfg.joinType = "inner";
        joinCfg.condition = "customers.id = orders.customer_id";

        JoinTransformation jt = new JoinTransformation();
        Dataset<Row> joined = jt.apply(inputs, joinCfg);

        // filter amount > 100
        Map<String, Dataset<Row>> mid = new HashMap<>();
        mid.put("customer_orders", joined);
        PipelineConfig.TransformationConfig filterCfg = new PipelineConfig.TransformationConfig();
        filterCfg.input = "customer_orders";
        filterCfg.condition = "amount > 100";
        FilterTransformation ft = new FilterTransformation();
        Dataset<Row> filtered = ft.apply(mid, filterCfg);

        // aggregation by region
        Map<String, Dataset<Row>> aggIn = new HashMap<>();
        aggIn.put("high_value_orders", filtered);
        PipelineConfig.TransformationConfig aggCfg = new PipelineConfig.TransformationConfig();
        aggCfg.input = "high_value_orders";
        aggCfg.groupBy = java.util.Arrays.asList("region");
        aggCfg.metrics = new java.util.HashMap<>();
        aggCfg.metrics.put("total_sales", "sum(amount)");

        AggregationTransformation at = new AggregationTransformation();
        Dataset<Row> out = at.apply(aggIn, aggCfg);

        assertNotNull(out);
        // we expect two regions in aggregated output (US and APAC)
        assertEquals(2, out.count());
    }
}
