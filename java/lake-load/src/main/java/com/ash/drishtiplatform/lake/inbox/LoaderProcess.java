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
package com.ash.drishtiplatform.lake.inbox;

import com.ash.drishtiplatform.lake.common.TempFiles;
import com.ash.drishtiplatform.lake.load.LakeLoad;
import java.io.File;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Locale;
import java.util.concurrent.TimeUnit;
import java.util.stream.Stream;
import java.util.zip.ZipFile;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * The load itself (DATA_LAKE_GUIDE.md): the parallel lake loader, {@code com.ash.drishtiplatform.lake.load.LakeLoad} (or the main the runtime's
 * catalog names, {@link com.ash.drishtiplatform.lake.spi.LakeCatalog#loaderMain}: a host's, reading with its catalog), started as a child
 * Java process of the server with its own heap ({@code loader-heap}), at a lower priority ({@code nice}) and the server's temp folder, on a
 * load file this class writes (the loader's own keys: CLI_REFERENCE.md section 4.13). A large or malformed file can never take the server's heap;
 * the loader's exit code says what happened (0 loaded, 2 loaded with rejects, 1 failed, 3 the table locked); a load past
 * {@code load-timeout} is stopped. There is no second loader: everything that reads or writes data is the loader's.
 */
public final class LoaderProcess implements LoadRunner {

    private static final Logger LOG = LoggerFactory.getLogger(LoaderProcess.class);
    private static final String MAIN = LakeLoad.class.getName();

    private final DataLoadSettings settings;
    private final List<String> launch;
    private volatile Process running;

    public LoaderProcess(DataLoadSettings settings) {
        this.settings = settings;
        String main = settings.runtime() == null ? null : settings.runtime().catalog().loaderMain();
        this.launch = launch(System.getProperty("java.class.path", ""), main == null || main.isBlank() ? MAIN : main.strip());
    }

    /**
     * How to start the loader from this process's class path: an executable server jar ({@code -jar}, its launcher told to start the
     * loader: {@code -Dloader.main}), or the plain class path (a development run, the tests).
     */
    static List<String> launch(String classPath) {
        return launch(classPath, MAIN);
    }

    /** As {@link #launch(String)}, starting {@code main} (the host catalog's {@link com.ash.drishtiplatform.lake.spi.LakeCatalog#loaderMain}). */
    static List<String> launch(String classPath, String main) {
        String[] parts = classPath.split(File.pathSeparator);
        if (parts.length == 1 && parts[0].endsWith(".jar") && bootJar(Path.of(parts[0]))) {
            return List.of("-Dloader.main=" + main, "-jar", parts[0]);
        }
        return List.of("-cp", classPath, main);
    }

    private static boolean bootJar(Path jar) {
        try (ZipFile z = new ZipFile(jar.toFile())) {
            return z.getEntry("BOOT-INF/") != null || z.getEntry("BOOT-INF/classes/") != null;
        } catch (IOException e) {
            return false;
        }
    }

    /** The load file of a routed load: {@link InboxLoads#writeConfig}. */
    public static void writeConfig(com.ash.drishtiplatform.lake.LakeRuntime runtime, Path config, Routes.Route r, List<Path> files, Path summary, Path rejects, double rejectMaxPercent, Path spill)
            throws IOException {
        InboxLoads.writeConfig(runtime, config, r, files, summary, rejects, rejectMaxPercent, spill);
    }

    static void lakeEntry(com.ash.drishtiplatform.lake.LakeRuntime runtime, Routes.Route r) throws IOException {
        InboxLoads.lakeEntry(runtime, r);
    }

    @Override
    public Result run(Path config, List<String> extra, Path log) {
        Path tmp = null;
        try {
            com.ash.drishtiplatform.lake.LakeRuntime runtime = settings.runtime();
            tmp = TempFiles.of(runtime).createDir("dataload-");
            List<String> cmd = new ArrayList<>();
            boolean windows = System.getProperty("os.name", "").toLowerCase(Locale.ROOT).startsWith("windows");
            Path nice = Path.of("/usr/bin/nice");
            if (settings.nice() && !windows && Files.isExecutable(nice)) {
                cmd.addAll(List.of(nice.toString(), "-n", "10"));
            }
            cmd.add(Path.of(System.getProperty("java.home"), "bin", windows ? "java.exe" : "java").toString());
            cmd.add("-Xmx" + settings.loaderHeap());
            cmd.add("-Djava.io.tmpdir=" + tmp.toAbsolutePath());
            cmd.add("-D" + com.ash.drishtiplatform.lake.LakeOptions.TMP_DIR + "=" + tmp.toAbsolutePath());
            cmd.add("-D" + com.ash.drishtiplatform.lake.config.Lakes.PROPERTY + "=" + com.ash.drishtiplatform.lake.config.Lakes.dir(runtime).toAbsolutePath());
            String more = com.ash.drishtiplatform.lake.config.Lakes.filesValue(runtime);
            if (!more.isEmpty()) {
                cmd.add("-D" + com.ash.drishtiplatform.lake.config.Lakes.FILES_PROPERTY + "=" + more);
            }
            // the runtime's options (lake.home, lake.config.dir, lake.settings.file, ...) and its named lakes' lake.<name>.*, not the temp
            // folder (set above): the loader takes no folder from its working folder
            java.util.Map<String, String> given = new java.util.TreeMap<>(runtime.options().given());
            given.putAll(com.ash.drishtiplatform.lake.config.NamedLakeSettings.of(runtime).all());
            given.remove(com.ash.drishtiplatform.lake.LakeOptions.TMP_DIR);
            given.remove(com.ash.drishtiplatform.lake.config.Lakes.PROPERTY);
            given.remove(com.ash.drishtiplatform.lake.config.Lakes.FILES_PROPERTY);       // passed above, absolute
            given.forEach((k, v) -> cmd.add("-D" + k + "=" + v));
            // what the host's catalog needs its child to see (its module boot's result, say)
            runtime.catalog().childProcessSettings().forEach((k, v) -> cmd.add("-D" + k + "=" + v));
            cmd.addAll(launch);
            cmd.add("--config");
            cmd.add(config.toAbsolutePath().toString());
            cmd.addAll(extra);
            ProcessBuilder pb = new ProcessBuilder(cmd).redirectErrorStream(true).redirectOutput(ProcessBuilder.Redirect.appendTo(log.toFile()));
            // the settings the lake files refer to, as this server resolves them (a DRISHTI_DELTA_ROOT given as a --setting included):
            // the loader reads the same lake files through the same reader and lands where this server's connectors read
            pb.environment().putAll(com.ash.drishtiplatform.lake.config.Lakes.environment(runtime));
            Process p = pb.start();
            running = p;
            boolean done = p.waitFor(settings.loadTimeout().toMillis(), TimeUnit.MILLISECONDS);
            if (!done) {
                stop(p);
                return new Result(LakeLoad.FAILED, true, "the load took longer than load-timeout (" + human(settings.loadTimeout()) + ") and was stopped");
            }
            return new Result(p.exitValue(), false, tail(log));
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            Process p = running;
            if (p != null) {
                stop(p);
            }
            return new Result(LakeLoad.FAILED, true, "the server stopped while the load ran");
        } catch (IOException e) {
            return new Result(LakeLoad.FAILED, false, "the loader could not be started: " + e.getMessage());
        } finally {
            running = null;
            delete(tmp);
        }
    }

    /** Stops a load that runs now (the server stopping, the engine turned off). */
    @Override
    public void stopRunning() {
        Process p = running;
        if (p != null) {
            stop(p);
        }
    }

    private static void stop(Process p) {
        p.descendants().forEach(ProcessHandle::destroy);
        p.destroy();
        try {
            if (!p.waitFor(10, TimeUnit.SECONDS)) {
                p.descendants().forEach(ProcessHandle::destroyForcibly);
                p.destroyForcibly();
            }
        } catch (InterruptedException e) {
            p.destroyForcibly();
            Thread.currentThread().interrupt();
        }
    }

    /** The log's last lines (what the loader said last: the reason of a failure). */
    static String tail(Path log) {
        try {
            List<String> lines = Files.readAllLines(log, StandardCharsets.UTF_8);
            return String.join("\n", lines.subList(Math.max(0, lines.size() - 12), lines.size())).strip();
        } catch (IOException e) {
            return "";
        }
    }

    private static String human(Duration d) {
        return d.toMinutes() >= 1 ? d.toMinutes() + " min" : d.toSeconds() + " s";
    }

    private static void delete(Path dir) {
        if (dir == null) {
            return;
        }
        try (Stream<Path> s = Files.walk(dir)) {
            s.sorted(Comparator.reverseOrder()).forEach(p -> {
                try {
                    Files.deleteIfExists(p);
                } catch (IOException e) {
                    LOG.debug("data inbox: {} could not be removed: {}", p, e.getMessage());
                }
            });
        } catch (IOException e) {
            LOG.debug("data inbox: {} could not be removed: {}", dir, e.getMessage());
        }
    }
}
