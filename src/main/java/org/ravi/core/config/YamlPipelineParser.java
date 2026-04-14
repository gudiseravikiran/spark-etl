package org.ravi.core.config;

import org.yaml.snakeyaml.Yaml;

import java.io.FileInputStream;
import java.io.InputStream;

public class YamlPipelineParser {

    public PipelineConfig parse(String path) throws Exception {
        try (InputStream in = new FileInputStream(path)) {
            Yaml yaml = new Yaml();
            PipelineConfig obj = yaml.loadAs(in, PipelineConfig.class);
            if (obj == null) {
                throw new IllegalArgumentException("Empty pipeline config: " + path);
            }
            return obj;
        }
    }
}
