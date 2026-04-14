package org.ravi.transformations;

import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.functions;
import org.ravi.core.api.Transformation;
import org.ravi.core.config.PipelineConfig;

import java.util.Map;

public class EnrichmentTransformation implements Transformation {
    @Override
    public Dataset<Row> apply(Map<String, Dataset<Row>> inputs, PipelineConfig.TransformationConfig config) throws Exception {
        if (config.input == null) throw new IllegalArgumentException("Enrichment requires input");
        Dataset<Row> df = inputs.get(config.input);
        if (df == null) throw new IllegalArgumentException("Input dataset not found: " + config.input);
        if (config.enrichments == null || config.enrichments.isEmpty()) throw new IllegalArgumentException("enrichments are required");

        Dataset<Row> out = df;
        for (Map.Entry<String, String> e : config.enrichments.entrySet()) {
            String col = e.getKey();
            String expr = e.getValue();
            out = out.withColumn(col, functions.expr(expr));
        }
        return out;
    }
}
