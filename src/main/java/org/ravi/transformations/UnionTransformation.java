package org.ravi.transformations;

import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.ravi.core.api.Transformation;
import org.ravi.core.config.PipelineConfig;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

public class UnionTransformation implements Transformation {
    @Override
    public Dataset<Row> apply(Map<String, Dataset<Row>> inputs, PipelineConfig.TransformationConfig config) throws Exception {
        if (config.inputs == null || config.inputs.size() < 2) throw new IllegalArgumentException("Union requires at least two inputs");
        List<Dataset<Row>> dfs = new ArrayList<>();
        for (String name : config.inputs) {
            Dataset<Row> df = inputs.get(name);
            if (df == null) throw new IllegalArgumentException("Input dataset not found: " + name);
            dfs.add(df);
        }
        Dataset<Row> result = dfs.get(0);
        for (int i = 1; i < dfs.size(); i++) result = result.unionByName(dfs.get(i), true);
        return result;
    }
}
