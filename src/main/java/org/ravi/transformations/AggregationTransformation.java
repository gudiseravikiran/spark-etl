package org.ravi.transformations;

import org.apache.spark.sql.Column;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.functions;
import org.ravi.core.api.Transformation;
import org.ravi.core.config.PipelineConfig;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

public class AggregationTransformation implements Transformation {
    @Override
    public Dataset<Row> apply(Map<String, Dataset<Row>> inputs, PipelineConfig.TransformationConfig config) throws Exception {
        if (config.input == null) throw new IllegalArgumentException("Aggregation requires input");
        Dataset<Row> df = inputs.get(config.input);
        if (df == null) throw new IllegalArgumentException("Input dataset not found: " + config.input);
        if (config.groupBy == null || config.groupBy.isEmpty()) throw new IllegalArgumentException("groupBy is required for aggregation");
        if (config.metrics == null || config.metrics.isEmpty()) throw new IllegalArgumentException("metrics are required for aggregation");

        List<Column> aggCols = new ArrayList<>();
        for (Map.Entry<String, String> e : config.metrics.entrySet()) {
            String alias = e.getKey();
            String expr = e.getValue();
            // simple parsing: functions like sum(col), avg(col), min(col), max(col), count(col)
            String lower = expr.toLowerCase();
            if (lower.startsWith("sum(")) {
                String col = expr.substring(4, expr.length() - 1);
                aggCols.add(functions.sum(functions.expr(col)).alias(alias));
            } else if (lower.startsWith("avg(")) {
                String col = expr.substring(4, expr.length() - 1);
                aggCols.add(functions.avg(functions.expr(col)).alias(alias));
            } else if (lower.startsWith("min(")) {
                String col = expr.substring(4, expr.length() - 1);
                aggCols.add(functions.min(functions.expr(col)).alias(alias));
            } else if (lower.startsWith("max(")) {
                String col = expr.substring(4, expr.length() - 1);
                aggCols.add(functions.max(functions.expr(col)).alias(alias));
            } else if (lower.startsWith("count(")) {
                String col = expr.substring(6, expr.length() - 1);
                aggCols.add(functions.count(functions.expr(col)).alias(alias));
            } else {
                // fallback: use expr
                aggCols.add(functions.expr(expr).alias(alias));
            }
        }

        // build groupBy columns as Column[]
        Column[] groupCols = config.groupBy.stream().map(functions::col).toArray(Column[]::new);
        if (aggCols.size() == 1) {
            return df.groupBy(groupCols).agg(aggCols.get(0));
        } else {
            Column first = aggCols.get(0);
            Column[] rest = aggCols.subList(1, aggCols.size()).toArray(new Column[0]);
            return df.groupBy(groupCols).agg(first, rest);
        }
    }
}
