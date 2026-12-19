/*
 * Drishti Lake · Delta, Iceberg and plain files, loaded and read as one lake.
 *
 * Copyright (c) 2026 Ashutosh Sinha <ajsinha@gmail.com>.
 * All rights reserved.
 *
 * PROPRIETARY AND CONFIDENTIAL.
 *
 * This file is the confidential and proprietary property of Ashutosh Sinha.
 * Unauthorised copying, use, modification, distribution or disclosure of this
 * file, via any medium, is strictly prohibited except with the express prior
 * written permission of the copyright holder.
 *
 * See the LICENSE file in the root of this repository for the full terms.
 */
package com.ash.drishtiplatform.lake.load;

import com.ash.drishtiplatform.lake.LakeRuntime;
import com.ash.drishtiplatform.lake.iceberg.io.FileAccess;
import com.ash.drishtiplatform.lake.iceberg.read.LooseParquet;
import com.ash.drishtiplatform.lake.iceberg.table.IcebergColumns;
import com.ash.drishtiplatform.lake.iceberg.types.NestedField;
import com.ash.drishtiplatform.lake.io.S3Settings;
import java.io.BufferedOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.io.PrintStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Map;
import java.util.Set;
import java.util.zip.GZIPOutputStream;

/**
 * The {@code parquet} tool (docs/GUIDE.md, "Parquet files"): {@code to-jsonl IN.parquet OUT.jsonl[.gz]} ({@code -} for standard output), {@code to-parquet IN.jsonl[.gz]
 * OUT.parquet [--codec zstd|snappy|gzip|uncompressed] [--row-group-mb N] [--sample N]}, {@code columns IN.parquet}. Exit 0 done, 1 refused (words on
 * standard error, prefixed {@code parquet: }), 2 a command that is not understood. The Python path's {@code python -m drishti_lake parquet} runs this class.
 */
public final class ParquetTool {

    private static final Set<String> CODECS = Set.of("zstd", "snappy", "gzip", "uncompressed");

    private ParquetTool() {}

    public static void main(String[] args) {
        System.exit(run(LakeRuntime.fromProcess(), args, System.out, System.err));
    }

    /** Runs a command; the exit code. */
    public static int run(LakeRuntime runtime, String[] args, PrintStream out, PrintStream err) {
        if (args.length < 2) {
            err.println("parquet: usage: to-jsonl IN.parquet OUT.jsonl[.gz|-] | to-parquet IN.jsonl[.gz] OUT.parquet [--codec C] [--row-group-mb N] [--sample N] | columns IN.parquet");
            return 2;
        }
        try (FileAccess io = new FileAccess(runtime, S3Settings.from(runtime, Map.of()), com.ash.drishtiplatform.lake.iceberg.io.Relocation.none(), null)) {
            switch (args[0]) {
                case "to-jsonl" -> {
                    if (args.length != 3) {
                        err.println("parquet: to-jsonl takes IN.parquet and OUT.jsonl (or - for standard output)");
                        return 2;
                    }
                    return toJsonl(io, args[1], args[2], out, err);
                }
                case "to-parquet" -> {
                    return toParquet(io, args, err);
                }
                case "columns" -> {
                    return columns(io, args[1], out);
                }
                default -> {
                    err.println("parquet: unknown command " + args[0] + " (to-jsonl, to-parquet, columns)");
                    return 2;
                }
            }
        } catch (IOException | RuntimeException e) {
            err.println("parquet: " + (e.getMessage() == null ? e.toString() : e.getMessage()));
            return 1;
        }
    }

    private static int toJsonl(FileAccess io, String in, String to, PrintStream out, PrintStream err) throws IOException {
        try (InputStream lines = ParquetFiles.lines(io, where(in))) {
            boolean stdout = to.equals("-");
            OutputStream sink = stdout ? out : Files.newOutputStream(Path.of(to));
            if (!stdout && to.endsWith(".gz")) {
                sink = new GZIPOutputStream(sink, 1 << 16);
            }
            OutputStream o = new BufferedOutputStream(sink, 1 << 16);
            lines.transferTo(o);
            o.flush();
            if (!stdout) {
                o.close();
            }
        }
        return 0;
    }

    private static int toParquet(FileAccess io, String[] args, PrintStream err) throws IOException {
        if (args.length < 3) {
            err.println("parquet: to-parquet takes IN.jsonl and OUT.parquet");
            return 2;
        }
        ParquetFiles.WriteOptions d = ParquetFiles.WriteOptions.defaults();
        String codec = d.codec();
        int mb = d.rowGroupMb();
        int sample = d.sample();
        for (int i = 3; i < args.length; i++) {
            String v = i + 1 < args.length ? args[i + 1] : null;
            switch (args[i]) {
                case "--codec" -> {
                    codec = need(args[i], v);
                    if (!CODECS.contains(codec)) {
                        throw new IllegalArgumentException("--codec " + codec + ": zstd, snappy, gzip or uncompressed");
                    }
                    i++;
                }
                case "--row-group-mb" -> {
                    mb = number(args[i], need(args[i], v), 1);
                    i++;
                }
                case "--sample" -> {
                    sample = number(args[i], need(args[i], v), 0);
                    i++;
                }
                default -> throw new IllegalArgumentException("unknown option " + args[i]);
            }
        }
        long n = ParquetFiles.write(io, where(args[2]), Path.of(args[1]), new ParquetFiles.WriteOptions(codec, mb, sample));
        err.println("parquet: wrote " + n + " rows to " + args[2]);
        return 0;
    }

    /** A local path (relative ones from the working folder) as the URI it is opened by; an {@code s3://} or {@code mem://} path as it is. */
    private static String where(String path) {
        return path.startsWith("file:") || !com.ash.drishtiplatform.lake.io.LocalPaths.isLocal(path) ? path : Inputs.uri(Path.of(path).toAbsolutePath().toString());
    }

    private static String need(String option, String value) {
        if (value == null) {
            throw new IllegalArgumentException(option + " needs a value");
        }
        return value;
    }

    private static int number(String option, String text, int min) {
        try {
            int n = Integer.parseInt(text);
            if (n >= min) {
                return n;
            }
        } catch (NumberFormatException e) {
            // said below
        }
        throw new IllegalArgumentException(option + " " + text + ": a whole number of at least " + min);
    }

    private static int columns(FileAccess io, String in, PrintStream out) throws IOException {
        try (LooseParquet.Rows r = LooseParquet.open(io, where(in), -1)) {
            out.println("rows " + r.rowCount());
            for (NestedField f : r.schema().columns()) {
                out.println(f.name() + "\t" + f.type() + "\t" + IcebergColumns.type(f.type()));
            }
        }
        return 0;
    }
}
