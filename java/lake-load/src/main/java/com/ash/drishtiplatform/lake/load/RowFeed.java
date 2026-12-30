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

import com.ash.drishtiplatform.lake.common.ArchiveCaps;
import com.ash.drishtiplatform.lake.common.FileDates;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.zip.GZIPInputStream;

/**
 * The input of a store loader (PostgreSQL, DuckDB, MongoDB, Redis, Cassandra, Aerospike, Iceberg, the File connector's): loader rows
 * ({@code {"domain", "kind", "id", "date", "doc", "columns"}}), one JSON object a line, filed under the business date the load rules
 * give (docs/guides/DATA_LAKE_GUIDE.md; {@link FileDates}), never a row's own {@code date}:
 *
 * <ul>
 *   <li>a <b>tar</b> ({@code .tar}, {@code .tgz}, {@code .tar.gz}) of {@code <table>/<YYYY-MM-DD>/<file>.jsonl[.gz]}: each file's rows
 *       under its folder's date, every row of the folder's table (the kind); {@code as-of} is refused for it;</li>
 *   <li>a <b>plain file</b> ({@code .jsonl}, {@code .jsonl.gz}) or standard input ({@code -}): one table and one date, {@code as-of},
 *       else its {@code .ready} file's {@code business-date}, else the date in its name ({@code trade.2026-09-30.jsonl}), else the
 *       business today; rows of a second table refuse it ("send a tar");</li>
 *   <li>a <b>folder</b>: its plain files and tars, in name order.</li>
 * </ul>
 *
 * <p>Every archive and compressed file is held to the archive caps ({@link ArchiveCaps}: the bytes it expands to in all and as a ratio
 * of its size, its entry count, the bytes of one entry), from what a tar declares before its rows are read and again as its bytes are read.
 *
 * <p>A row's own date is kept as data and only counted when it differs ({@link #notes}). Read a line with {@link #next}, then file the
 * parsed row with {@link #place}, which checks its table and returns the date to file it under.
 */
public final class RowFeed implements AutoCloseable {

    private final List<Path> files = new ArrayList<>();
    private final LocalDate asOf;
    /** Today in the business zone ({@code LakeOptions.businessZone()}), taken once when the feed opens. */
    private final LocalDate today;
    private final boolean stdin;
    private final ArchiveCaps caps;
    private int fileIndex = -1;
    private BufferedReader reader;
    private TarStream tar;
    private String label;
    private LocalDate date;
    private String table;                 // the table of the current plain file (first row's), or the tar folder's
    private boolean plain;
    private final Map<String, String> dates = java.util.Collections.synchronizedMap(new LinkedHashMap<>());
    /** Each tar's folders: the archive, then its dates (one note line per archive, not per folder). */
    private final Map<String, java.util.TreeSet<LocalDate>> tarDates = java.util.Collections.synchronizedMap(new LinkedHashMap<>());
    private final Map<String, java.util.concurrent.atomic.AtomicLong> other = java.util.Collections.synchronizedMap(new LinkedHashMap<>());
    private final Map<String, LocalDate> otherDay = java.util.Collections.synchronizedMap(new LinkedHashMap<>());
    private final Map<String, String> tables = java.util.Collections.synchronizedMap(new LinkedHashMap<>());   // label -> its table

    /** Where a line belongs: its file (or tar member), the business date it is filed under, its folder's table (null: a plain file). */
    public record Tag(String label, LocalDate date, String folder) {}

    private java.io.Reader stream;              // a stream given by the caller (stream()): one table, one date

    private RowFeed(String input, LocalDate asOf, java.time.ZoneId businessZone, ArchiveCaps caps) throws IOException {
        this.caps = caps;
        this.asOf = asOf;
        this.today = FileDates.today(businessZone);
        this.stdin = "-".equals(input);
        if (!stdin && input != null) {
            Path p = Path.of(input);
            if (Files.isDirectory(p)) {
                try (var s = Files.list(p)) {
                    s.filter(f -> Files.isRegularFile(f) && isData(f.getFileName().toString())).sorted().forEach(files::add);
                }
            } else {
                files.add(p);
            }
            for (Path f : files) {
                String name = f.getFileName().toString();
                if (FileDates.isTar(name) && asOf != null) {
                    throw new IOException(name + ": a tar archive names its own tables and dates (its <table>/<YYYY-MM-DD>/ folders): "
                            + "--as-of is refused for it");
                }
                if (FileDates.isTar(name) && !name.toLowerCase(Locale.ROOT).endsWith(".tar.zip")) {
                    checkLayout(f, name, today, caps);
                }
            }
        }
    }

    /** A tar's whole layout checked before any of its rows is read (as lake build does): one refused member refuses the archive. */
    private static void checkLayout(Path f, String name, LocalDate today, ArchiveCaps caps) throws IOException {
        List<String[]> entries = new ArrayList<>();
        try (TarStream t = TarStream.of(f, name, caps)) {
            for (String[] e = t.skip(); e != null; e = t.skip()) {
                entries.add(e);
            }
        }
        FileDates.Layout lay = FileDates.tarLayout(entries, today, null);
        if (!lay.errors().isEmpty()) {
            throw new IOException(name + ": refused (" + String.join("; ", lay.errors()) + ")");
        }
    }

    /**
     * The feed of {@code input}: a file, a folder of them, or {@code -} for standard input; {@code asOf}: the date given (or null);
     * {@code businessZone}: the zone whose calendar date is today ({@code LakeOptions.businessZone()}).
     */
    public static RowFeed open(String input, LocalDate asOf, java.time.ZoneId businessZone) throws IOException {
        return open(input, asOf, businessZone, ArchiveCaps.fromProcess());
    }

    /** As above, its archives and compressed files held to {@code caps} (not the process's settings). */
    static RowFeed open(String input, LocalDate asOf, java.time.ZoneId businessZone, ArchiveCaps caps) throws IOException {
        return new RowFeed(input, asOf, businessZone, caps);
    }

    /**
     * A stream of rows of one table and one date (a pipe, a socket): {@code date} the business date it is filed under (null: the business
     * today), as {@code --as-of} gives standard input's.
     */
    public static RowFeed stream(java.io.Reader in, LocalDate date, java.time.ZoneId businessZone) throws IOException {
        RowFeed f = new RowFeed(null, date, businessZone, ArchiveCaps.fromProcess());
        f.stream = in;
        return f;
    }

    /** {@code --as-of YYYY-MM-DD} among a loader's arguments, null without it. */
    public static LocalDate asOf(String[] args) {
        for (int i = 0; i < args.length - 1; i++) {
            if (args[i].equals("--as-of")) {
                return LocalDate.parse(args[i + 1]);
            }
        }
        return null;
    }

    private static boolean isData(String name) {
        String n = name.toLowerCase(Locale.ROOT);
        return FileDates.isTar(n) || n.endsWith(".jsonl") || n.endsWith(".jsonl.gz") || n.endsWith(".ndjson") || n.endsWith(".ndjson.gz");
    }

    /** The next line (blank ones included), null at the end; {@link #date} and {@link #label} say where it belongs. */
    public String next() throws IOException {
        while (true) {
            if (reader != null) {
                String line = reader.readLine();
                if (line != null) {
                    return line;
                }
                reader = null;
            }
            if (tar != null) {
                TarStream.Member m = tar.next();
                if (m != null) {
                    openMember(m);
                    continue;
                }
                tar.close();
                tar = null;
            }
            if (stdin || stream != null) {
                if (fileIndex >= 0) {
                    return null;
                }
                fileIndex = 0;
                if (stream != null) {
                    openPlain("the stream", null, null);
                    reader = new BufferedReader(caps.lines(stream, "the stream"), 1 << 16);
                } else {
                    // standard input: a tar stream of <table>/<YYYY-MM-DD>/ folders (rows of several dates, as lake build's Iceberg
                    // writer sends them), else one table on one date
                    java.io.BufferedInputStream in = new java.io.BufferedInputStream(System.in, 1 << 16);
                    in.mark(512);
                    byte[] head = in.readNBytes(512);
                    in.reset();
                    if (head.length == 512 && new String(head, 257, 5, StandardCharsets.US_ASCII).equals("ustar")) {
                        if (asOf != null) {
                            throw new IOException("standard input: a tar archive names its own tables and dates (its <table>/<YYYY-MM-DD>/ "
                                    + "folders): --as-of is refused for it");
                        }
                        tar = new TarStream(in, "standard input", caps, -1);
                        plain = false;
                    } else {
                        openPlain("standard input", null, in);
                    }
                }
                continue;
            }
            if (++fileIndex >= files.size()) {
                return null;
            }
            Path f = files.get(fileIndex);
            String name = f.getFileName().toString();
            if (FileDates.isTar(name)) {
                if (name.toLowerCase(Locale.ROOT).endsWith(".tar.zip")) {
                    throw new IOException(name + ": a .tar.zip is read by lake build; give the store loaders a .tar, .tgz or .tar.gz");
                }
                tar = TarStream.of(f, name, caps);
                plain = false;
            } else {
                openPlain(name, f, Files.newInputStream(f));
            }
        }
    }

    private void openPlain(String name, Path path, InputStream raw) throws IOException {
        LocalDate ready = asOf == null && path != null ? FileDates.readyDate(path.toString()) : null;
        LocalDate given = asOf != null ? asOf : ready;
        FileDates.Decided d = FileDates.decide(given, path == null ? null : FileDates.of(name, today), "auto", today, name);
        if (d.error() != null) {
            throw new IOException(d.error());
        }
        if (ready != null) {
            d = new FileDates.Decided(d.date(), "ready", null);
        }
        label = name;
        date = d.date();
        table = null;
        plain = true;
        dates.put(name, FileDates.words(d, "the command line"));
        if (raw == null) {
            return;                                                   // a stream given: its reader is set by the caller
        }
        InputStream in = name.toLowerCase(Locale.ROOT).endsWith(".gz") ? caps.expanded(new GZIPInputStream(raw, 1 << 16), Files.size(path), name) : raw;
        reader = new BufferedReader(new InputStreamReader(caps.lines(in, name), StandardCharsets.UTF_8), 1 << 20);
    }

    private void openMember(TarStream.Member m) throws IOException {
        FileDates.Layout lay = FileDates.tarLayout(List.<String[]>of(new String[] {m.name(), m.type()}), today, null);
        if (!lay.errors().isEmpty()) {
            throw new IOException(tar.name + ": refused (" + String.join("; ", lay.errors()) + ")");
        }
        if (lay.tables().isEmpty()) {
            return;                                                   // a folder entry, or litter: nothing to read
        }
        var e = lay.tables().entrySet().iterator().next();
        table = e.getKey();
        date = e.getValue().keySet().iterator().next();
        label = tar.name + "!/" + m.name();
        plain = false;
        tarDates.computeIfAbsent(tar.name, k -> new java.util.TreeSet<>()).add(date);
        InputStream in = m.data();
        if (m.name().toLowerCase(Locale.ROOT).endsWith(".gz")) {
            in = caps.member(caps.total(new GZIPInputStream(in), tar.text, tar.archiveBytes, label + "'s JSON Lines"), label + "'s JSON Lines");
        }
        reader = new BufferedReader(new InputStreamReader(caps.lines(in, label), StandardCharsets.UTF_8));
    }

    /** The business date of the current line. */
    public LocalDate date() {
        return date;
    }

    /** The file (or tar member, {@code <archive>!/<member>}) of the current line. */
    public String label() {
        return label;
    }

    /** The current line's {@link Tag}: kept with a line that is parsed later (on another thread), for {@link #place(Tag, String, LocalDate)}. */
    public Tag tag() {
        return new Tag(label, date, plain ? null : table);
    }

    /**
     * Files a parsed row of the current line: its {@code table} (the kind; a {@code domain/} before it is ignored) must be the file's one
     * table (a tar folder's, or the first row's of a plain file); its own date ({@code own}, null: none) is counted when it differs.
     * Returns the business date to file it under.
     */
    public LocalDate place(String rowTable, LocalDate own) throws IOException {
        return place(tag(), rowTable, own);
    }

    /** {@link #place(String, LocalDate)} for a line read earlier, by its {@link Tag} (call it in the lines' order). */
    public LocalDate place(Tag t, String rowTable, LocalDate own) throws IOException {
        String kind = rowTable.contains("/") ? rowTable.substring(rowTable.indexOf('/') + 1) : rowTable;   // a domain's is the row's
        if (t.folder() == null) {
            String first = tables.putIfAbsent(t.label(), kind);
            if (first != null && !first.equalsIgnoreCase(kind)) {
                throw new IOException(t.label() + ": rows of " + first + " and " + kind + ": a file is one table and one business date "
                        + "(docs/guides/DATA_LAKE_GUIDE.md): send a tar of <table>/<YYYY-MM-DD>/ folders");
            }
        } else {
            if (!t.folder().equalsIgnoreCase(kind)) {
                throw new IOException(t.label() + ": a row of " + kind + " in folder " + t.folder() + "/ (each folder is a table, and its rows name it)");
            }
        }
        if (own != null && !own.equals(t.date())) {
            other.computeIfAbsent(t.label(), k -> new java.util.concurrent.atomic.AtomicLong()).incrementAndGet();
            otherDay.put(t.label(), t.date());
        }
        return t.date();
    }

    /** What the load says of its dates: each file's business date and where it came from, then the rows that said another date. */
    public List<String> notes() {
        List<String> out = new ArrayList<>();
        synchronized (dates) {
            dates.forEach((f, w) -> out.add(f + ": business date " + w));
        }
        synchronized (tarDates) {
            tarDates.forEach((a, ds) -> out.add(a + (ds.size() == 1 ? ": business date " + ds.first() : ": business dates " + ds.first() + " to " + ds.last() + " ("
                    + ds.size() + " dates)") + " from the archive's folders"));
        }
        synchronized (other) {
            other.forEach((f, n) -> out.add(FileDates.otherDateNote(n.get(), f, "date", otherDay.get(f))));
        }
        return out;
    }

    @Override
    public void close() throws IOException {
        if (reader != null) {
            reader.close();
        }
        if (tar != null) {
            tar.close();
        }
    }

    /**
     * A plain (ustar) tar read in order, one member at a time, each member's bytes streamed (never held whole), held to the archive caps:
     * the entries counted (max-members), each one's declared size (max-member-mb) and their running total (max-mb, max-ratio) checked
     * from its header before its bytes are read, and the bytes the archive expands to counted as they are read.
     */
    static final class TarStream implements AutoCloseable {
        record Member(String name, String type, long size, InputStream data) {}

        private final InputStream in;
        final String name;
        private final ArchiveCaps caps;
        /** The archive's own size (negative: unknown, a stream). */
        final long archiveBytes;
        /** The JSON Lines text of the archive's compressed members, counted apart. */
        final long[] text = {0};
        private long count;
        private long declared;
        private long left;
        private long pad;

        TarStream(InputStream in, String name, ArchiveCaps caps, long archiveBytes) {
            this.in = caps.total(in, new long[1], archiveBytes, name);
            this.name = name;
            this.caps = caps;
            this.archiveBytes = archiveBytes;
        }

        /** The tar of a file: a {@code .tar} as it is, a {@code .tgz} or {@code .tar.gz} decompressed. */
        static TarStream of(Path f, String name, ArchiveCaps caps) throws IOException {
            InputStream raw = Files.newInputStream(f);
            try {
                return new TarStream(name.toLowerCase(Locale.ROOT).endsWith(".tar") ? raw : new GZIPInputStream(raw, 1 << 16), name, caps, Files.size(f));
            } catch (IOException | RuntimeException e) {
                raw.close();
                throw e;
            }
        }

        /** The next member's name and type, its bytes skipped; null at the end. */
        String[] skip() throws IOException {
            Member m = next();
            return m == null ? null : new String[] {m.name(), m.type()};
        }

        /** The next member (the rest of the one before skipped); null at the end. Its bytes are read from {@link Member#data()} before the next call. */
        Member next() throws IOException {
            in.skipNBytes(left + pad);
            left = 0;
            pad = 0;
            byte[] h = in.readNBytes(512);
            if (h.length < 512 || h[0] == 0) {
                return null;
            }
            String n = text(h, 0, 100);
            String prefix = text(h, 345, 155);
            if (!prefix.isEmpty()) {
                n = prefix + "/" + n;
            }
            long size = com.ash.drishtiplatform.lake.load.TarStream.size(h);   // octal, or base-256 for 8 GB and more
            if (size < 0) {
                throw new IOException(name + "!/" + n + ": a negative size in its header (a corrupt tar)");
            }
            caps.checkMembers(name, ++count);
            caps.checkMember(name + "!/" + n, size);
            declared += size;
            caps.checkTotal(name, declared, archiveBytes);
            byte type = h[156];
            left = size;
            pad = (512 - size % 512) % 512;
            String t = type == '0' || type == 0 ? "file" : type == '5' ? "dir" : type == '2' || type == '1' ? "link" : "other";
            return new Member(n, t, size, new Data());
        }

        /** The current member's bytes: at most its declared size, the archive itself left open when it is closed. */
        private final class Data extends InputStream {
            @Override
            public int read() throws IOException {
                byte[] one = new byte[1];
                return read(one, 0, 1) < 0 ? -1 : one[0] & 0xff;
            }

            @Override
            public int read(byte[] b, int off, int len) throws IOException {
                if (left <= 0) {
                    return -1;
                }
                int k = in.read(b, off, (int) Math.min(len, left));
                if (k < 0) {
                    throw new java.io.EOFException(name + ": the tar ends inside a member (a truncated file)");
                }
                left -= k;
                return k;
            }
        }

        private static String text(byte[] b, int from, int len) {
            int end = from;
            while (end < from + len && b[end] != 0) {
                end++;
            }
            return new String(b, from, end - from, StandardCharsets.US_ASCII);
        }

        @Override
        public void close() throws IOException {
            in.close();
        }
    }
}
