package org.ravi.core.engine;

import org.apache.spark.sql.SparkSession;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import java.nio.file.Files;
import java.nio.file.Path;

import static org.junit.jupiter.api.Assertions.assertTrue;

public class PipelineEngineIT {
    static SparkSession spark;

    @BeforeAll
    public static void setup() {
        spark = SparkSession.builder().master("local[1]").appName("pipeline-it").getOrCreate();
    }

    @AfterAll
    public static void teardown() {
        if (spark != null) spark.stop();
    }

    @Test
    public void runLocalPipeline() throws Exception {
        // cleanup output
        Path out = Path.of("examples/output/region_sales");
        if (Files.exists(out)) {
            Files.walk(out).sorted((a,b)->b.compareTo(a)).forEach(p -> p.toFile().delete());
        }

        PipelineEngine engine = new PipelineEngine(spark);
        engine.run("examples/pipelines/local_customer_orders.yaml");

        assertTrue(Files.exists(out));
    }
}
