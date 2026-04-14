package org.ravi.connectors.sinks;

import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.ravi.core.api.DataSinkConnector;
import org.ravi.core.config.PipelineConfig;
import java.io.BufferedWriter;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.List;

public class JsonSinkConnector implements DataSinkConnector {
    @Override
    public void write(Dataset<Row> dataset, PipelineConfig.SinkConfig config) throws Exception {
        String path = config.path;
        if (path == null && config.options != null) {
            Object p = config.options.get("path");
            if (p != null) path = p.toString();
        }
        if (path == null) throw new IllegalArgumentException("JSON sink missing path for " + config.name);

        String mode = config.mode == null ? "overwrite" : config.mode;

        // Determine whether to perform a driver-side write (useful for local tests)
        boolean forceDriver = false;
        if (config.options != null) {
            Object fd = config.options.get("forceDriverWrite");
            if (fd != null && ("true".equalsIgnoreCase(fd.toString()) || Boolean.TRUE.equals(fd))) {
                forceDriver = true;
            }
        }

        String master = "";
        try {
            master = dataset.sparkSession().sparkContext().master();
        } catch (Exception ignored) {
        }

        boolean isLocalMaster = master != null && master.toLowerCase().startsWith("local");

        // If running in local mode or explicitly forced, perform driver-side write to avoid
        // native Hadoop/winutils dependencies on developer machines.
        if (forceDriver || isLocalMaster || "true".equalsIgnoreCase(System.getProperty("etl.local"))) {
            List<String> json = dataset.toJSON().collectAsList();

            Path out = Paths.get(path);
            boolean isFile = path.toLowerCase().endsWith(".json");

            if (Files.exists(out)) {
                if ("overwrite".equalsIgnoreCase(mode)) {
                    deleteRecursive(out);
                }
            }

            if (isFile) {
                Path parent = out.getParent();
                if (parent != null && !Files.exists(parent)) Files.createDirectories(parent);
                try (BufferedWriter w = Files.newBufferedWriter(out)) {
                    for (String line : json) {
                        w.write(line);
                        w.newLine();
                    }
                }
            } else {
                if (!Files.exists(out)) Files.createDirectories(out);
                Path part = out.resolve("part-00000.json");
                try (BufferedWriter w = Files.newBufferedWriter(part)) {
                    for (String line : json) {
                        w.write(line);
                        w.newLine();
                    }
                }
            }
        } else {
            // Production/cluster mode: use Spark's writer which integrates with Hadoop filesystems
            dataset.write().mode(mode).json(path);
        }
    }

    private void deleteRecursive(Path p) throws IOException {
        if (!Files.exists(p)) return;
        if (Files.isDirectory(p)) {
            try (java.util.stream.Stream<Path> paths = Files.walk(p)) {
                paths.sorted(java.util.Comparator.reverseOrder()).forEach(pth -> {
                    try {
                        Files.deleteIfExists(pth);
                    } catch (IOException e) {
                        throw new RuntimeException(e);
                    }
                });
            }
        } else {
            Files.deleteIfExists(p);
        }
    }
}
