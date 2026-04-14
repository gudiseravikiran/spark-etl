package org.ravi.cli;

import org.apache.spark.sql.SparkSession;
import org.ravi.core.engine.PipelineEngine;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class Main {
    private static final Logger LOG = LoggerFactory.getLogger(Main.class);

    public static void main(String[] args) {
        if (args == null || args.length == 0) {
            System.err.println("Usage: --pipeline <pipeline.yaml>");
            System.exit(1);
        }

        String pipelinePath = null;
        for (int i = 0; i < args.length; i++) {
            if ("--pipeline".equals(args[i]) && i + 1 < args.length) {
                pipelinePath = args[i + 1];
            }
        }

        if (pipelinePath == null) {
            System.err.println("Missing --pipeline argument");
            System.exit(2);
        }

        LOG.info("Starting pipeline: {}", pipelinePath);

        SparkSession spark = SparkSession.builder()
                .appName("spark-etl")
                .getOrCreate();

        try {
            PipelineEngine engine = new PipelineEngine(spark);
            engine.run(pipelinePath);
        } catch (Exception e) {
            LOG.error("Pipeline execution failed", e);
            System.exit(3);
        } finally {
            spark.stop();
        }
        LOG.info("Pipeline finished");
    }
}
