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

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.ash.drishtiplatform.lake.common.ArchiveCaps;
import com.ash.drishtiplatform.lake.iceberg.io.FileAccess;
import com.fasterxml.jackson.databind.JsonNode;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.LocalDate;
import java.time.ZoneId;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.zip.GZIPOutputStream;
import java.util.zip.ZipEntry;
import java.util.zip.ZipOutputStream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * The archive caps ({@link ArchiveCaps}) on every archive path of the loaders: the store loaders' feed ({@link RowFeed}: tar, tar.gz, a
 * plain .gz), the archive rule ({@link Archives}: zip, tar) and the parallel loader's plain compressed files; each refusal is an
 * {@link ArchiveCaps.Exceeded} naming its cap and setting, and a normal archive still loads.
 */
class ArchiveCapsTest {

    static final ZoneId ZONE = ZoneId.of("America/New_York");
    static final long MB = 1 << 20;
    static final String DAY = "2026-10-27";

    @TempDir
    Path tmp;

    static byte[] gz(byte[] b) throws IOException {
        ByteArrayOutputStream z = new ByteArrayOutputStream();
        try (GZIPOutputStream g = new GZIPOutputStream(z)) {
            g.write(b);
        }
        return z.toByteArray();
    }

    static byte[] blankLines(long mb) {
        byte[] b = new byte[(int) (mb * MB)];
        java.util.Arrays.fill(b, (byte) '\n');
        return b;
    }

    static ArchiveCaps caps(double maxMb, double ratio, int members, double memberMb) {
        return new ArchiveCaps((long) (maxMb * MB), ratio, members, (long) (memberMb * MB));
    }

    static ArchiveCaps defaults() {
        return ArchiveCaps.defaults();
    }

    private Path write(String name, byte[] data) throws IOException {
        Path p = tmp.resolve(name);
        Files.write(p, data);
        return p;
    }

    private static long drain(RowFeed f) throws IOException {
        long n = 0;
        for (String line = f.next(); line != null; line = f.next()) {
            n += line.isBlank() ? 0 : 1;
        }
        return n;
    }

    private static ArchiveCaps.Exceeded refusal(Throwable t) {
        assertThat(t).isInstanceOf(ArchiveCaps.Exceeded.class);
        return (ArchiveCaps.Exceeded) t;
    }

    @Test
    void theDefaultsAndTheSettings() {
        ArchiveCaps d = ArchiveCaps.from(k -> null);
        assertThat(d).isEqualTo(defaults());
        assertThat(d.maxBytes()).isEqualTo(102400 * MB);
        assertThat(d.maxRatio()).isEqualTo(200);
        assertThat(d.maxMembers()).isEqualTo(100000);
        assertThat(d.maxMemberBytes()).isEqualTo(20480 * MB);
        assertThat(ArchiveCaps.from(Map.of("lake.archive.max-member-mb", "2")::get).maxMemberBytes()).isEqualTo(2 * MB);
        assertThat(d.cap(-1)).isEqualTo(d.maxBytes());
        assertThat(d.cap(10)).isEqualTo(200 * MB);                                  // the floor: 1 MB times the ratio
        assertThatThrownBy(() -> ArchiveCaps.from(Map.of("lake.archive.max-member-mb", "x")::get)).hasMessageContaining("are numbers");
        assertThatThrownBy(() -> caps(1, 1, 1, 0)).hasMessageContaining("more than 0");
    }

    @Test
    void aGzipBombIsStoppedAsItIsRead() throws Exception {
        Path bomb = write("trade." + DAY + ".jsonl.gz", gz(blankLines(8)));        // 8 MB of blank lines in a few kB
        try (RowFeed f = RowFeed.open(bomb.toString(), null, ZONE, caps(102400, 2, 100000, 20480))) {
            ArchiveCaps.Exceeded e = refusal(org.assertj.core.api.Assertions.catchThrowable(() -> drain(f)));
            assertThat(e.cap()).isEqualTo("max-ratio");
            assertThat(e.setting()).isEqualTo("lake.archive.max-ratio");
            assertThat(e.getMessage()).contains(bomb.getFileName().toString()).contains("lake.archive.max-ratio").contains("Reading stopped");
        }
        try (RowFeed f = RowFeed.open(bomb.toString(), null, ZONE, caps(102400, 200, 100000, 1))) {
            assertThat(refusal(org.assertj.core.api.Assertions.catchThrowable(() -> drain(f))).cap()).isEqualTo("max-member-mb");
        }
        try (RowFeed f = RowFeed.open(bomb.toString(), null, ZONE, defaults())) {
            assertThat(drain(f)).as("within the defaults it reads").isZero();
        }
    }

    @Test
    void aTarWithTooManyEntriesIsRefusedBeforeARowIsRead() throws Exception {
        Map<String, byte[]> m = new LinkedHashMap<>();
        for (int i = 0; i < 5; i++) {
            m.put("trade/" + DAY + "/p" + i + ".jsonl", "{\"id\":\"T\"}\n".getBytes(StandardCharsets.UTF_8));
        }
        Path tar = write("many.tar", FileDatesTest.tar(m));
        ArchiveCaps.Exceeded e = refusal(org.assertj.core.api.Assertions.catchThrowable(
                () -> RowFeed.open(tar.toString(), null, ZONE, caps(102400, 200, 3, 20480))));
        assertThat(e.cap()).isEqualTo("max-members");
        assertThat(e.getMessage()).contains("many.tar: more than 3 entries").contains("lake.archive.max-members");
        try (FileAccess io = ArchivesTest.io()) {
            assertThat(refusal(org.assertj.core.api.Assertions.catchThrowable(
                    () -> Archives.plan(io, tar.toString(), Files.size(tar), null, caps(102400, 200, 3, 20480), LocalDate.parse(DAY)))).cap())
                    .isEqualTo("max-members");
        }
    }

    @Test
    void anEntryOverTheEntryCapIsRefusedFromItsDeclaredSize() throws Exception {
        Path zip = tmp.resolve("trade." + DAY + ".zip");
        try (ZipOutputStream z = new ZipOutputStream(Files.newOutputStream(zip))) {
            z.putNextEntry(new ZipEntry("a.jsonl"));
            z.write("{\"id\":\"T1\"}\n".getBytes(StandardCharsets.UTF_8));
            z.putNextEntry(new ZipEntry("big.jsonl"));
            z.write(blankLines(2));
        }
        try (FileAccess io = ArchivesTest.io()) {
            ArchiveCaps.Exceeded e = refusal(org.assertj.core.api.Assertions.catchThrowable(
                    () -> Archives.plan(io, zip.toString(), Files.size(zip), null, caps(102400, 200, 100000, 1), LocalDate.parse(DAY))));
            assertThat(e.cap()).isEqualTo("max-member-mb");
            assertThat(e.getMessage()).contains("!/big.jsonl: declared to expand to 2,097,152 bytes").contains("lake.archive.max-member-mb");
        }
        Map<String, byte[]> m = new LinkedHashMap<>();
        m.put("trade/" + DAY + "/big.jsonl", blankLines(2));
        Path tar = write("big.tar", FileDatesTest.tar(m));
        assertThat(refusal(org.assertj.core.api.Assertions.catchThrowable(
                () -> RowFeed.open(tar.toString(), null, ZONE, caps(102400, 200, 100000, 1)))).cap()).isEqualTo("max-member-mb");
    }

    @Test
    void aHighRatioArchiveIsRefusedAndAHighRatioMemberStopped() throws Exception {
        Map<String, byte[]> m = new LinkedHashMap<>();
        m.put("trade/" + DAY + "/big.jsonl", blankLines(8));
        Path tgz = write("bomb.tar.gz", gz(FileDatesTest.tar(m)));                 // declares 8 MB in a few kB
        ArchiveCaps.Exceeded e = refusal(org.assertj.core.api.Assertions.catchThrowable(
                () -> RowFeed.open(tgz.toString(), null, ZONE, caps(102400, 2, 100000, 20480))));
        assertThat(e.cap()).isEqualTo("max-ratio");
        assertThat(e.getMessage()).contains("bomb.tar.gz: its entries expand to").contains("a zip bomb?");
        // a compressed member declares a few kB and expands to 8 MB: stopped as it is read
        Map<String, byte[]> g = new LinkedHashMap<>();
        g.put("trade/" + DAY + "/big.jsonl.gz", gz(blankLines(8)));
        Path tar = write("gzbomb.tar", FileDatesTest.tar(g));
        try (RowFeed f = RowFeed.open(tar.toString(), null, ZONE, caps(102400, 200, 100000, 1))) {
            ArchiveCaps.Exceeded x = refusal(org.assertj.core.api.Assertions.catchThrowable(() -> drain(f)));
            assertThat(x.cap()).isEqualTo("max-member-mb");
            assertThat(x.getMessage()).contains("gzbomb.tar!/trade/" + DAY + "/big.jsonl.gz's JSON Lines expands past");
        }
        try (RowFeed f = RowFeed.open(tar.toString(), null, ZONE, caps(102400, 2, 100000, 20480))) {
            assertThat(refusal(org.assertj.core.api.Assertions.catchThrowable(() -> drain(f))).cap()).isEqualTo("max-ratio");
        }
    }

    @Test
    void aTraversalOrLinkEntryIsRefused() throws Exception {
        Map<String, byte[]> m = new LinkedHashMap<>();
        m.put("../trade/" + DAY + "/a.jsonl", "{\"id\":\"T\"}\n".getBytes(StandardCharsets.UTF_8));
        Path tar = write("slip.tar", FileDatesTest.tar(m));
        assertThatThrownBy(() -> RowFeed.open(tar.toString(), null, ZONE, defaults())).isInstanceOf(IOException.class)
                .hasMessageContaining("a '..' in its path");
        Map<String, byte[]> a = new LinkedHashMap<>();
        a.put("/trade/" + DAY + "/a.jsonl", "{\"id\":\"T\"}\n".getBytes(StandardCharsets.UTF_8));
        Path abs = write("abs.tar", FileDatesTest.tar(a));
        assertThatThrownBy(() -> RowFeed.open(abs.toString(), null, ZONE, defaults())).hasMessageContaining("an absolute path");
        byte[] link = FileDatesTest.tar(Map.of("trade/" + DAY + "/a.jsonl", new byte[0]));
        link[156] = '2';                                                              // a symbolic link member
        fixChecksum(link);
        Path l = write("link.tar", link);
        assertThatThrownBy(() -> RowFeed.open(l.toString(), null, ZONE, defaults())).hasMessageContaining("link, not a file");
    }

    private static void fixChecksum(byte[] h) {
        java.util.Arrays.fill(h, 148, 156, (byte) ' ');
        int sum = 0;
        for (int i = 0; i < 512; i++) {
            sum += h[i] & 0xff;
        }
        byte[] s = String.format("%06o\0 ", sum).getBytes(StandardCharsets.US_ASCII);
        System.arraycopy(s, 0, h, 148, s.length);
    }

    @Test
    void aNormalArchiveStillLoads() throws Exception {
        Map<String, byte[]> m = new LinkedHashMap<>();
        m.put("trade/" + DAY + "/a.jsonl", "{\"id\":\"T1\"}\n{\"id\":\"T2\"}\n".getBytes(StandardCharsets.UTF_8));
        m.put("trade/" + DAY + "/b.jsonl.gz", gz("{\"id\":\"T3\"}\n".getBytes(StandardCharsets.UTF_8)));
        Path tgz = write("feed.tar.gz", gz(FileDatesTest.tar(m)));
        try (RowFeed f = RowFeed.open(tgz.toString(), null, ZONE, defaults())) {
            assertThat(drain(f)).isEqualTo(3);
        }
        try (RowFeed f = RowFeed.open(tgz.toString(), null, ZONE)) {              // the process's settings: the defaults here
            assertThat(drain(f)).isEqualTo(3);
        }
        Path plain = write("trade." + DAY + ".jsonl.gz", gz("{\"id\":\"T1\"}\n".getBytes(StandardCharsets.UTF_8)));
        try (RowFeed f = RowFeed.open(plain.toString(), null, ZONE, defaults())) {
            assertThat(drain(f)).isEqualTo(1);
        }
    }

    @Test
    void theParallelLoaderHoldsAPlainCompressedFileToTheCaps() throws Exception {
        Path in = Files.createDirectories(tmp.resolve("in"));
        Files.write(in.resolve("trade." + DAY + ".jsonl.gz"), gz(blankLines(8)));
        Path lake = tmp.resolve("lake");
        String cfg = "source:\n  files: '" + in.resolve("trade." + DAY + ".jsonl.gz") + "'\n  id: id\ntarget:\n  format: delta\n  path: '" + lake
                + "/fixture/trade'\n  domain: fixture\nparallel: {readers: 1, parsers: 1, writers: 1}\nmemory: {budget-mb: 64}\n";
        JsonNode s = LakeLoadTest.load(tmp, cfg, "source.archive.max-ratio=2");
        assertThat(s.path("exit").asInt()).isEqualTo(LakeLoad.FAILED);
        assertThat(s.path("error").asText() + s.path("said").asText()).contains("lake.archive.max-ratio").contains("a zip bomb?");
        assertThat(lake.resolve("fixture/trade/_delta_log")).doesNotExist();
        Files.write(in.resolve("ok." + DAY + ".jsonl.gz"), gz("{\"id\":\"T1\"}\n{\"id\":\"T2\"}\n".getBytes(StandardCharsets.UTF_8)));
        JsonNode ok = LakeLoadTest.load(tmp, cfg.replace("trade." + DAY + ".jsonl.gz", "ok." + DAY + ".jsonl.gz"), "source.archive.max-ratio=2");
        assertThat(ok.path("exit").asInt()).as(ok.toString()).isZero();
        assertThat(ok.path("accepted").asLong()).isEqualTo(2);
    }

    static byte[] header(String name, long size, char type) {
        byte[] h = new byte[512];
        byte[] n = name.getBytes(StandardCharsets.US_ASCII);
        System.arraycopy(n, 0, h, 0, n.length);
        System.arraycopy("0000644\0".getBytes(StandardCharsets.US_ASCII), 0, h, 100, 8);
        System.arraycopy(String.format("%011o\0", size).getBytes(StandardCharsets.US_ASCII), 0, h, 124, 12);
        h[156] = (byte) type;
        System.arraycopy("ustar\u000000".getBytes(StandardCharsets.US_ASCII), 0, h, 257, 8);
        fixChecksum(h);
        return h;
    }

    static byte[] padded(byte[] b) {
        return java.util.Arrays.copyOf(b, (b.length + 511) / 512 * 512);
    }

    static byte[] concat(byte[]... parts) {
        ByteArrayOutputStream o = new ByteArrayOutputStream();
        for (byte[] p : parts) {
            o.writeBytes(p);
        }
        return o.toByteArray();
    }

    @Test
    void aZipDirectoryLargerThanTheFileIsRefusedBeforeItIsRead() throws Exception {
        ByteBuffer end = ByteBuffer.allocate(22).order(ByteOrder.LITTLE_ENDIAN);
        end.putInt(0x06054b50).putShort((short) 0).putShort((short) 0).putShort((short) 1).putShort((short) 1)
                .putInt(0x7ffffff0).putInt(0).putShort((short) 0);
        Path zip = write("forged." + DAY + ".zip", end.array());
        ByteBuffer z64 = ByteBuffer.allocate(42).order(ByteOrder.LITTLE_ENDIAN);
        z64.putInt(0x07064b50).putInt(0).putLong(Long.MAX_VALUE - 8).putInt(1);       // the ZIP64 locator: its end record past the file
        z64.putInt(0x06054b50).putShort((short) 0).putShort((short) 0).putShort((short) -1).putShort((short) -1)
                .putInt(-1).putInt(-1).putShort((short) 0);
        Path zip64 = write("forged64." + DAY + ".zip", z64.array());
        try (FileAccess io = ArchivesTest.io()) {
            assertThatThrownBy(() -> Archives.plan(io, zip.toString(), Files.size(zip), null, defaults(), LocalDate.parse(DAY)))
                    .isInstanceOf(IOException.class).hasMessageContaining("a broken central directory");
            assertThatThrownBy(() -> Archives.plan(io, zip64.toString(), Files.size(zip64), null, defaults(), LocalDate.parse(DAY)))
                    .isInstanceOf(IOException.class).hasMessageContaining("a broken ZIP64 end record");
        }
    }

    @Test
    void aTarListingCountsEveryByteOfTheTar() throws Exception {
        byte[] pax = new byte[300_000];
        java.util.Arrays.fill(pax, (byte) 'x');                                      // a pax header body that declares nothing
        byte[] row = "{\"id\":\"T\"}\n".getBytes(StandardCharsets.UTF_8);
        byte[] tar = concat(header("PaxHeader/a", pax.length, 'x'), padded(pax), header("trade/" + DAY + "/a.jsonl", row.length, '0'),
                padded(row), new byte[1024]);
        Path t = write("pax.tar", tar);
        try (FileAccess io = ArchivesTest.io()) {
            ArchiveCaps.Exceeded e = refusal(org.assertj.core.api.Assertions.catchThrowable(
                    () -> Archives.plan(io, t.toString(), Files.size(t), null, caps(0.25, 200, 100000, 20480), LocalDate.parse(DAY))));
            assertThat(e.cap()).isEqualTo("max-mb");
            assertThat(e.getMessage()).contains("pax.tar expands past 262,144 bytes");
            assertThat(Archives.plan(io, t.toString(), Files.size(t), null, defaults(), LocalDate.parse(DAY)).members()).hasSize(1);
        }
    }

    @Test
    void aNegativeTarSizeIsRefusedAndABase256SizeRead() throws Exception {
        byte[] row = "{\"id\":\"T\"}\n".getBytes(StandardCharsets.UTF_8);
        byte[] neg = header("trade/" + DAY + "/a.jsonl", 0, '0');
        java.util.Arrays.fill(neg, 124, 136, (byte) 0xff);                             // base-256, all ones: -1
        fixChecksum(neg);
        Path n = write("neg.tar", concat(neg, new byte[1024]));
        try (FileAccess io = ArchivesTest.io()) {
            assertThatThrownBy(() -> Archives.plan(io, n.toString(), Files.size(n), null, defaults(), LocalDate.parse(DAY)))
                    .isInstanceOf(IOException.class).hasMessageContaining("negative size");
        }
        assertThatThrownBy(() -> RowFeed.open(n.toString(), null, ZONE, defaults())).isInstanceOf(IOException.class)
                .hasMessageContaining("negative size");
        byte[] b256 = header("trade/" + DAY + "/a.jsonl", 0, '0');
        java.util.Arrays.fill(b256, 124, 136, (byte) 0);
        b256[124] = (byte) 0x80;
        b256[135] = (byte) row.length;
        fixChecksum(b256);
        Path b = write("b256.tar", concat(b256, padded(row), new byte[1024]));
        try (RowFeed f = RowFeed.open(b.toString(), null, ZONE, defaults())) {
            assertThat(drain(f)).isEqualTo(1);
        }
    }

    @Test
    void aLineOverTheLineCapIsStopped() throws Exception {
        byte[] wide = new byte[(int) (3 * MB)];
        java.util.Arrays.fill(wide, (byte) ' ');                                      // three MB and no newline
        ArchiveCaps one = new ArchiveCaps(102400 * MB, 200, 100000, 20480 * MB, MB);
        Path plain = write("trade." + DAY + ".jsonl", wide);
        try (RowFeed f = RowFeed.open(plain.toString(), null, ZONE, one)) {
            ArchiveCaps.Exceeded e = refusal(org.assertj.core.api.Assertions.catchThrowable(() -> drain(f)));
            assertThat(e.cap()).isEqualTo("max-line-mb");
            assertThat(e.getMessage()).contains("a line longer than 1,048,576 bytes").contains("lake.archive.max-line-mb");
        }
        Map<String, byte[]> m = new LinkedHashMap<>();
        m.put("trade/" + DAY + "/a.jsonl.gz", gz(wide));
        Path tar = write("wide.tar", FileDatesTest.tar(m));
        try (RowFeed f = RowFeed.open(tar.toString(), null, ZONE, one)) {
            assertThat(refusal(org.assertj.core.api.Assertions.catchThrowable(() -> drain(f))).cap()).isEqualTo("max-line-mb");
        }
        try (RowFeed f = RowFeed.open(plain.toString(), null, ZONE, defaults())) {
            assertThat(drain(f)).as("within the default 256 MB it reads: one blank line").isZero();
        }
        ArchiveCaps small = new ArchiveCaps(102400 * MB, 200, 100000, 20480 * MB, 100);
        Path mid = write("mid." + DAY + ".jsonl", ("{\"id\":\"A\"}\n{\"id\":\"" + "x".repeat(200) + "\"}\n{\"id\":\"C\"}\n")
                .getBytes(StandardCharsets.UTF_8));                         // a wide line between short ones, all in one read
        try (RowFeed f = RowFeed.open(mid.toString(), null, ZONE, small)) {
            assertThat(refusal(org.assertj.core.api.Assertions.catchThrowable(() -> drain(f))).getMessage())
                    .contains("a line longer than 100 bytes");
        }
        assertThat(ArchiveCaps.from(Map.of("lake.archive.max-line-mb", "2")::get).maxLineBytes()).isEqualTo(2 * MB);
        assertThat(defaults().maxLineBytes()).isEqualTo(256 * MB);
        Path in = Files.createDirectories(tmp.resolve("wide-in"));
        Files.write(in.resolve("trade." + DAY + ".jsonl"), wide);
        Path lake = tmp.resolve("wide-lake");
        String cfg = "source:\n  files: '" + in.resolve("trade." + DAY + ".jsonl") + "'\n  id: id\ntarget:\n  format: delta\n  path: '" + lake
                + "/fixture/trade'\n  domain: fixture\nparallel: {readers: 1, parsers: 1, writers: 1}\nmemory: {budget-mb: 64}\n";
        JsonNode s = LakeLoadTest.load(tmp, cfg, "source.archive.max-line-mb=1");
        assertThat(s.path("exit").asInt()).isEqualTo(LakeLoad.FAILED);
        assertThat(s.path("error").asText() + s.path("said").asText()).contains("lake.archive.max-line-mb");
    }

    @Test
    void aTarsHeaderEntriesAreHeldToOneBudgetAndABrokenPaxRecordIsSkipped() throws Exception {
        byte[] pax = new byte[100_000];
        java.util.Arrays.fill(pax, (byte) 'x');
        byte[] row = "{\"id\":\"T\"}\n".getBytes(StandardCharsets.UTF_8);
        ByteArrayOutputStream o = new ByteArrayOutputStream();
        for (int i = 0; i < 3; i++) {
            o.writeBytes(header("PaxHeader/" + i, pax.length, 'x'));
            o.writeBytes(padded(pax));
        }
        o.writeBytes(header("a.jsonl", row.length, '0'));
        o.writeBytes(padded(row));
        o.writeBytes(new byte[1024]);
        TarStream t = new TarStream(new java.io.ByteArrayInputStream(o.toByteArray()), 256 * 1024);
        assertThatThrownBy(t::next).isInstanceOf(IOException.class).hasMessageContaining("tar header entries of more than 256 MB in all");
        TarStream ok = new TarStream(new java.io.ByteArrayInputStream(o.toByteArray()));
        assertThat(ok.next().name()).isEqualTo("a.jsonl");
        byte[] broken = "1 ".getBytes(StandardCharsets.US_ASCII);                      // a pax record shorter than its own length field
        TarStream b = new TarStream(new java.io.ByteArrayInputStream(concat(header("PaxHeader/b", broken.length, 'x'), padded(broken),
                header("b.jsonl", row.length, '0'), padded(row), new byte[1024])));
        assertThat(b.next().name()).isEqualTo("b.jsonl");
    }

    @Test
    void aJsonArrayElementOverTheLineCapIsStoppedBeforeItIsWhole() throws Exception {
        ArchiveCaps one = new ArchiveCaps(102400 * MB, 200, 100000, 20480 * MB, MB);
        byte[] wide = ("[{\"id\":\"A\"},{\"id\":\"" + "x".repeat(3 << 20) + "\"}]").getBytes(StandardCharsets.UTF_8);
        try (java.io.InputStream in = JsonArrays.lines("rows.json", new java.io.ByteArrayInputStream(wide), one)) {
            ArchiveCaps.Exceeded e = refusal(org.assertj.core.api.Assertions.catchThrowable(() -> in.transferTo(java.io.OutputStream.nullOutputStream())));
            assertThat(e.cap()).isEqualTo("max-line-mb");
            assertThat(e.getMessage()).startsWith("rows.json: a line longer than 1,048,576 bytes");
        }
        byte[] fine = "[{\"id\":\"A\"},{\"id\":\"B\"}]".getBytes(StandardCharsets.UTF_8);
        try (java.io.InputStream in = JsonArrays.lines("rows.json", new java.io.ByteArrayInputStream(fine), one)) {
            assertThat(new String(in.readAllBytes(), StandardCharsets.UTF_8)).isEqualTo("{\"id\":\"A\"}\n{\"id\":\"B\"}\n");
        }
    }

    @Test
    void oneGiantJsonStringIsRefusedByTheParsersLimitWithAClearMessage() throws Exception {
        byte[] giant = ("[{\"id\":\"A\"},{\"id\":\"" + "x".repeat(21_000_000) + "\"}]").getBytes(StandardCharsets.UTF_8);
        try (java.io.InputStream in = JsonArrays.lines("rows.json", new java.io.ByteArrayInputStream(giant), defaults())) {
            assertThatThrownBy(() -> in.transferTo(java.io.OutputStream.nullOutputStream())).isInstanceOf(IOException.class)
                    .hasMessageContaining("rows.json: element 2 of the JSON array is not JSON").hasMessageContaining("String value length");
        }
    }
}
