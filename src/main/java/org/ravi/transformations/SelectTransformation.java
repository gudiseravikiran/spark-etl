package org.ravi.transformations;

import org.apache.spark.sql.Column;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.ravi.core.api.Transformation;
import org.ravi.core.config.PipelineConfig;

import java.util.Map;

public class SelectTransformation implements Transformation {
    @Override
    public Dataset<Row> apply(Map<String, Dataset<Row>> inputs, PipelineConfig.TransformationConfig config) throws Exception {
        if (config.input == null) throw new IllegalArgumentException("Select requires input");
        Dataset<Row> df = inputs.get(config.input);
        if (df == null) throw new IllegalArgumentException("Input dataset not found: " + config.input);
        if (config.selectColumns == null || config.selectColumns.isEmpty()) throw new IllegalArgumentException("selectColumns is required for select");

        Column[] cols = config.selectColumns.stream().map(c -> org.apache.spark.sql.functions.expr(c)).toArray(Column[]::new);
        return df.select(cols);
    }
}
