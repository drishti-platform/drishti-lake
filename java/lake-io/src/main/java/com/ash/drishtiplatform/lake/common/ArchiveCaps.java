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
package com.ash.drishtiplatform.lake.common;

import com.ash.drishtiplatform.lake.LakeOptions;

import java.io.IOException;
import java.io.InputStream;
import java.util.Locale;
import java.util.function.Function;

/**
 * The caps on what a loader input expands to, the one definition every reader of an archive ({@code .zip}, {@code .tar},
 * {@code .tar.gz}, {@code .tgz}, {@code .tar.zip}) or a compressed file ({@code .gz}, {@code .zst}) holds its input to
 * (docs/GUIDE.md, "Archive caps"):
 *
 * <ul>
 *   <li>{@code max-mb} ({@value LakeOptions#ARCHIVE_MAX_MB}, default {@value #DEFAULT_MAX_MB}): the bytes the input expands to in all;</li>
 *   <li>{@code max-ratio} ({@value LakeOptions#ARCHIVE_MAX_RATIO}, default 200): those bytes at most this many times the input's own size
 *       (at least {@value #FLOOR} bytes always allowed);</li>
 *   <li>{@code max-members} ({@value LakeOptions#ARCHIVE_MAX_MEMBERS}, default {@value #DEFAULT_MAX_MEMBERS}): the entries of an archive;</li>
 *   <li>{@code max-member-mb} ({@value LakeOptions#ARCHIVE_MAX_MEMBER_MB}, default {@value #DEFAULT_MAX_MEMBER_MB}): the bytes one entry
 *       expands to (its stored bytes, and its JSON Lines text when it is itself compressed);</li>
 *   <li>{@code max-line-mb} ({@value LakeOptions#ARCHIVE_MAX_LINE_MB}, default {@value #DEFAULT_MAX_LINE_MB}): the bytes of one line of
 *       text, which a reader holds whole before it parses it.</li>
 * </ul>
 *
 * <p>Each is checked from what an archive declares before a byte is decompressed, and again on the bytes as they are read. A cap passed
 * refuses the input with {@link Exceeded}, naming the cap and its setting, and the load stops: a cap checked from the listing stops it before
 * a row is read; one passed while reading stops it as any broken input does (the parallel loader commits nothing; a store loader that
 * writes as it reads keeps what its own rules keep of a stopped load). A load file's
 * {@code source.archive.*} overrides these defaults for that load.
 */
public record ArchiveCaps(long maxBytes, double maxRatio, int maxMembers, long maxMemberBytes, long maxLineBytes) {

    /** At least this many expanded bytes are always allowed, whatever the ratio (a tiny archive of a small file). */
    public static final long FLOOR = 1 << 20;
    public static final long DEFAULT_MAX_MB = 102400;
    public static final double DEFAULT_MAX_RATIO = 200;
    public static final int DEFAULT_MAX_MEMBERS = 100000;
    public static final long DEFAULT_MAX_MEMBER_MB = 20480;
    public static final long DEFAULT_MAX_LINE_MB = 256;
    private static final long MB = 1048576;

    public ArchiveCaps {
        if (maxBytes <= 0 || maxRatio <= 0 || maxMembers <= 0 || maxMemberBytes <= 0 || maxLineBytes <= 0) {
            throw new IllegalArgumentException("the archive caps (max-mb, max-ratio, max-members, max-member-mb, max-line-mb) must be more than 0");
        }
    }

    /** The three older caps, the entry and line caps at their defaults. */
    public ArchiveCaps(long maxBytes, double maxRatio, int maxMembers) {
        this(maxBytes, maxRatio, maxMembers, DEFAULT_MAX_MEMBER_MB * MB);
    }

    /** The four caps before the line cap, the line cap at its default. */
    public ArchiveCaps(long maxBytes, double maxRatio, int maxMembers, long maxMemberBytes) {
        this(maxBytes, maxRatio, maxMembers, maxMemberBytes, DEFAULT_MAX_LINE_MB * MB);
    }

    /** The product's defaults. */
    public static ArchiveCaps defaults() {
        return new ArchiveCaps(DEFAULT_MAX_MB * MB, DEFAULT_MAX_RATIO, DEFAULT_MAX_MEMBERS, DEFAULT_MAX_MEMBER_MB * MB, DEFAULT_MAX_LINE_MB * MB);
    }

    /** The caps {@code lookup} names ({@code lake.archive.*}), each one it does not name at its default. */
    public static ArchiveCaps from(Function<String, String> lookup) {
        try {
            return new ArchiveCaps((long) (num(lookup.apply(LakeOptions.ARCHIVE_MAX_MB), DEFAULT_MAX_MB) * MB),
                    num(lookup.apply(LakeOptions.ARCHIVE_MAX_RATIO), DEFAULT_MAX_RATIO),
                    (int) num(lookup.apply(LakeOptions.ARCHIVE_MAX_MEMBERS), DEFAULT_MAX_MEMBERS),
                    (long) (num(lookup.apply(LakeOptions.ARCHIVE_MAX_MEMBER_MB), DEFAULT_MAX_MEMBER_MB) * MB),
                    (long) (num(lookup.apply(LakeOptions.ARCHIVE_MAX_LINE_MB), DEFAULT_MAX_LINE_MB) * MB));
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException("lake.archive.max-mb, max-ratio, max-members, max-member-mb and max-line-mb (LAKE_ARCHIVE_MAX_MB, ...) are numbers");
        }
    }

    /** The caps of the process's settings ({@link LakeOptions#fromProcess()}): what a command-line entry point uses. */
    public static ArchiveCaps fromProcess() {
        return from(LakeOptions.fromProcess().lookup());
    }

    private static double num(String v, double dflt) {
        return v == null || v.isBlank() ? dflt : Double.parseDouble(v.trim());
    }

    /** The most bytes an input of {@code inputBytes} may expand to: max-mb, and max-ratio times its size; {@code inputBytes < 0}: unknown (max-mb). */
    public long cap(long inputBytes) {
        return inputBytes < 0 ? maxBytes : (long) Math.min(maxBytes, maxRatio * Math.max(inputBytes, FLOOR));
    }

    /** Which cap {@link #cap} is for an input of {@code inputBytes}: {@code max-mb} or {@code max-ratio}. */
    public String capName(long inputBytes) {
        return inputBytes < 0 || maxBytes <= maxRatio * Math.max(inputBytes, FLOOR) ? "max-mb" : "max-ratio";
    }

    /** The setting of a cap ({@code max-mb} → {@code lake.archive.max-mb}). */
    public static String setting(String cap) {
        return "lake.archive." + cap;
    }

    /** How a refusal names a cap: {@code max-ratio 200 (lake.archive.max-ratio, or source.archive.max-ratio in a load file)}. */
    public String words(String cap) {
        String v = switch (cap) {
            case "max-mb" -> fmt(maxBytes / (double) MB);
            case "max-ratio" -> fmt(maxRatio);
            case "max-members" -> String.format(Locale.ROOT, "%,d", maxMembers);
            case "max-member-mb" -> fmt(maxMemberBytes / (double) MB);
            case "max-line-mb" -> fmt(maxLineBytes / (double) MB);
            default -> "?";
        };
        return cap + " " + v + " (" + setting(cap) + ", or source.archive." + cap + " in a load file)";
    }

    static String fmt(double v) {
        return v == Math.rint(v) ? String.valueOf((long) v) : String.valueOf(v);
    }

    static String n(long v) {
        return String.format(Locale.ROOT, "%,d", v);
    }

    /** Refuses {@code count} entries over max-members. */
    public void checkMembers(String what, long count) throws Exceeded {
        if (count > maxMembers) {
            throw new Exceeded("max-members", what + ": more than " + n(maxMembers) + " entries, past its cap " + words("max-members")
                    + "; nothing was read");
        }
    }

    /** Refuses an entry declared to expand past max-member-mb. */
    public void checkMember(String what, long declared) throws Exceeded {
        if (declared > maxMemberBytes) {
            throw new Exceeded("max-member-mb", what + ": declared to expand to " + n(declared) + " bytes, past its cap "
                    + words("max-member-mb") + "; nothing was read");
        }
    }

    /** Refuses a line of {@code length} bytes (no newline yet) over max-line-mb. */
    public void checkLine(String what, long length) throws Exceeded {
        if (length > maxLineBytes) {
            throw new Exceeded("max-line-mb", what + ": a line longer than " + n(maxLineBytes) + " bytes, past its cap "
                    + words("max-line-mb") + "; reading stopped");
        }
    }

    /** {@code in}, text read line by line, stopped the moment one line (the bytes since the last newline) passes max-line-mb. */
    public InputStream lines(InputStream in, String what) {
        return new Lines(in, this, what);
    }

    /** {@code in}, text a caller hands over as characters, stopped the moment one line passes max-line-mb (counted in characters). */
    public java.io.Reader lines(java.io.Reader in, String what) {
        return new java.io.FilterReader(in) {
            private long run;

            @Override
            public int read() throws IOException {
                char[] one = new char[1];
                return read(one, 0, 1) < 0 ? -1 : one[0];
            }

            @Override
            public int read(char[] b, int off, int len) throws IOException {
                int n = in.read(b, off, len);
                for (int i = off; i < off + n; i++) {
                    if (b[i] == '\n') {
                        run = 0;
                    } else if (++run > maxLineBytes) {
                        checkLine(what, run);
                    }
                }
                return n;
            }
        };
    }

    /** Refuses entries declared to expand, in all, past {@link #cap} of an input of {@code inputBytes}. */
    public void checkTotal(String what, long declared, long inputBytes) throws Exceeded {
        if (declared > cap(inputBytes)) {
            String c = capName(inputBytes);
            throw new Exceeded(c, what + ": its entries expand to " + n(declared) + " bytes, more than "
                    + (c.equals("max-ratio") ? fmt(maxRatio) + " times the archive's " + n(inputBytes) + " bytes" : n(maxBytes) + " bytes")
                    + ", past its cap " + words(c) + ": a zip bomb? Nothing was read");
        }
    }

    /**
     * {@code in} counted into {@code tally} (shared by the streams of one input), stopped the moment the tally passes {@link #cap} of an
     * input of {@code inputBytes}.
     */
    public InputStream total(InputStream in, long[] tally, long inputBytes, String what) {
        String c = capName(inputBytes);
        return new Counted(in, tally, cap(inputBytes), what, c, words(c));
    }

    /** {@code in}, one entry's bytes, stopped the moment they pass max-member-mb. */
    public InputStream member(InputStream in, String what) {
        return new Counted(in, new long[1], maxMemberBytes, what, "max-member-mb", words("max-member-mb"));
    }

    /**
     * A compressed file's text (a {@code .gz} or {@code .zst} that is not an archive: one entry), held to {@link #cap} of its
     * {@code compressedBytes} (negative: unknown) and to max-member-mb.
     */
    public InputStream expanded(InputStream text, long compressedBytes, String what) {
        return member(total(text, new long[1], compressedBytes, what), what);
    }

    /** An input the archive rule refuses (an unsafe member, a layout it does not read, a cap passed); the message says which and why. */
    public static class Refused extends IOException {
        private static final long serialVersionUID = 1L;

        public Refused(String message) {
            super(message);
        }
    }

    /** An input past one of the caps: {@link #cap()} names it ({@code max-mb}, ...), {@link #setting()} its setting. */
    public static final class Exceeded extends Refused {
        private static final long serialVersionUID = 1L;
        private final String cap;

        public Exceeded(String cap, String message) {
            super(message);
            this.cap = cap;
        }

        /** {@code max-mb}, {@code max-ratio}, {@code max-members}, {@code max-member-mb} or {@code max-line-mb}. */
        public String cap() {
            return cap;
        }

        /** {@code lake.archive.<cap>}. */
        public String setting() {
            return ArchiveCaps.setting(cap);
        }
    }

    /** Counts the bytes since a stream's last newline and stops it the moment they pass the line cap. */
    static final class Lines extends InputStream {
        private final InputStream in;
        private final ArchiveCaps caps;
        private final String what;
        private long run;

        Lines(InputStream in, ArchiveCaps caps, String what) {
            this.in = in;
            this.caps = caps;
            this.what = what;
        }

        @Override
        public int read() throws IOException {
            byte[] one = new byte[1];
            return read(one, 0, 1) < 0 ? -1 : one[0] & 0xff;
        }

        @Override
        public int read(byte[] b, int off, int len) throws IOException {
            int n = in.read(b, off, len);
            long max = caps.maxLineBytes();
            for (int i = off; i < off + n; i++) {
                if (b[i] == '\n') {
                    run = 0;
                } else if (++run > max) {
                    caps.checkLine(what, run);
                }
            }
            return n;
        }

        @Override
        public long skip(long n) throws IOException {
            return in.skip(n);
        }

        @Override
        public void close() throws IOException {
            in.close();
        }
    }

    /** Counts a stream's bytes into a tally and stops it the moment the tally passes its cap. */
    static final class Counted extends InputStream {
        private final InputStream in;
        private final long[] tally;
        private final long cap;
        private final String what;
        private final String name;
        private final String words;

        Counted(InputStream in, long[] tally, long cap, String what, String name, String words) {
            this.in = in;
            this.tally = tally;
            this.cap = cap;
            this.what = what;
            this.name = name;
            this.words = words;
        }

        @Override
        public int read() throws IOException {
            byte[] one = new byte[1];
            return read(one, 0, 1) < 0 ? -1 : one[0] & 0xff;
        }

        @Override
        public int read(byte[] b, int off, int len) throws IOException {
            int n = in.read(b, off, len);
            count(n);
            return n;
        }

        /** Skipped bytes count as read ones (a decompressing stream expands them all the same). */
        @Override
        public long skip(long n) throws IOException {
            long k = in.skip(n);
            count(k);
            return k;
        }

        private void count(long n) throws Exceeded {
            if (n > 0) {
                tally[0] += n;
                if (tally[0] > cap) {
                    throw new Exceeded(name, what + " expands past " + ArchiveCaps.n(cap) + " bytes, its cap " + words
                            + ": a zip bomb? Reading stopped");
                }
            }
        }

        @Override
        public void close() throws IOException {
            in.close();
        }
    }
}
