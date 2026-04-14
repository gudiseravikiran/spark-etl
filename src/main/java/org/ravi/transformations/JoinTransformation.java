package org.ravi.transformations;

import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.ravi.core.api.Transformation;
import org.ravi.core.config.PipelineConfig;

import java.util.Map;

public class JoinTransformation implements Transformation {
    @Override
    public Dataset<Row> apply(Map<String, Dataset<Row>> inputs, PipelineConfig.TransformationConfig config) throws Exception {
        if (config.left == null || config.right == null) throw new IllegalArgumentException("Join requires left and right");
        Dataset<Row> left = inputs.get(config.left);
        Dataset<Row> right = inputs.get(config.right);
        if (left == null) throw new IllegalArgumentException("Left dataset not found: " + config.left);
        if (right == null) throw new IllegalArgumentException("Right dataset not found: " + config.right);
        String joinType = config.joinType == null ? "inner" : config.joinType;
        if (config.condition == null) {
            throw new IllegalArgumentException("Join condition is required");
        }
        // alias datasets to allow qualified column references like left.col and right.col in condition
        Dataset<Row> leftAliased = left.alias(config.left);
        Dataset<Row> rightAliased = right.alias(config.right);
        return leftAliased.join(rightAliased, org.apache.spark.sql.functions.expr(config.condition), joinType);
    }
}
