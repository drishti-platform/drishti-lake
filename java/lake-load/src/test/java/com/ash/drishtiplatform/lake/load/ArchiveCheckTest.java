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
import static org.assertj.core.api.Assertions.catchThrowable;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.zip.ZipEntry;
import java.util.zip.ZipOutputStream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** {@link ArchiveCheck}: a stored zip, xlsx, tar.gz and gz passes or is refused by the loader's guard and the archive caps. */
class ArchiveCheckTest {

    static final String DAY = ArchiveCapsTest.DAY;
    static final Map<String, String> RATIO_2 = Map.of("lake.archive.max-ratio", "2");

    @TempDir
    Path tmp;

    private Path zip(String name, Map<String, byte[]> entries) throws IOException {
        Path p = tmp.resolve(name);
        try (ZipOutputStream z = new ZipOutputStream(Files.newOutputStream(p))) {
            for (Map.Entry<String, byte[]> e : entries.entrySet()) {
                z.putNextEntry(new ZipEntry(e.getKey()));
                z.write(e.getValue());
            }
        }
        return p;
    }

    private static byte[] text(String s) {
        return s.getBytes(StandardCharsets.UTF_8);
    }

    private static String cap(Throwable t) {
        assertThat(t).isInstanceOf(IOException.class);
        return ArchiveCheck.cap(t).orElse("none: " + t.getMessage());
    }

    @Test
    void aZip() throws Exception {
        Map<String, byte[]> ok = new LinkedHashMap<>();
        ok.put("a.jsonl", text("{\"id\":\"A\"}\n"));
        ok.put("docs/b.csv", text("x,y\n1,2\n"));
        ArchiveCheck.Summary s = ArchiveCheck.check(zip("ok.zip", ok));
        assertThat(s).isEqualTo(new ArchiveCheck.Summary(2, 19));
        assertThatThrownBy(() -> ArchiveCheck.check(zip("slip.zip", Map.of("../escape.jsonl", text("x\n")))))
                .isInstanceOf(IOException.class).hasMessageContaining("a '..' in its path");
        Path bomb = zip("bomb.zip", Map.of("big.jsonl", ArchiveCapsTest.blankLines(8)));
        assertThat(cap(catchThrowable(() -> ArchiveCheck.check(bomb, RATIO_2::get)))).isEqualTo("max-ratio");
        assertThat(cap(catchThrowable(() -> ArchiveCheck.check(bomb, Map.of("lake.archive.max-member-mb", "1")::get)))).isEqualTo("max-member-mb");
        assertThat(cap(catchThrowable(() -> ArchiveCheck.check(zip("many.zip", ok), Map.of("lake.archive.max-members", "1")::get))))
                .isEqualTo("max-members");
    }

    @Test
    void anXlsx() throws Exception {
        Map<String, byte[]> ok = new LinkedHashMap<>();
        ok.put("[Content_Types].xml", text("<Types/>"));
        ok.put("xl/", new byte[0]);
        ok.put("xl/workbook.xml", text("<workbook/>"));
        assertThat(ArchiveCheck.check(zip("book.xlsx", ok))).isEqualTo(new ArchiveCheck.Summary(2, 19));
        assertThatThrownBy(() -> ArchiveCheck.check(zip("abs.xlsx", Map.of("/xl/workbook.xml", text("<w/>")))))
                .isInstanceOf(IOException.class).hasMessageContaining("an absolute path");
        Path bomb = zip("bomb.xlsx", Map.of("xl/sharedStrings.xml", ArchiveCapsTest.blankLines(8)));
        assertThat(cap(catchThrowable(() -> ArchiveCheck.check(bomb, RATIO_2::get)))).isEqualTo("max-ratio");
    }

    @Test
    void aTarGz() throws Exception {
        Map<String, byte[]> ok = new LinkedHashMap<>();
        ok.put("trade/" + DAY + "/a.jsonl", text("{\"id\":\"A\"}\n"));
        ok.put("notes/readme.txt", text("hello\n"));
        Path tgz = tmp.resolve("ok.tar.gz");
        Files.write(tgz, ArchiveCapsTest.gz(FileDatesTest.tar(ok)));
        assertThat(ArchiveCheck.check(tgz)).isEqualTo(new ArchiveCheck.Summary(2, 17));
        Path bomb = tmp.resolve("bomb.tgz");
        Files.write(bomb, ArchiveCapsTest.gz(FileDatesTest.tar(Map.of("big.jsonl", ArchiveCapsTest.blankLines(8)))));
        assertThat(cap(catchThrowable(() -> ArchiveCheck.check(bomb, RATIO_2::get)))).isEqualTo("max-ratio");
        byte[] link = FileDatesTest.tar(Map.of("a.jsonl", new byte[0]));
        link[156] = '2';                                                              // a symbolic link
        java.util.Arrays.fill(link, 148, 156, (byte) ' ');
        int sum = 0;
        for (int i = 0; i < 512; i++) {
            sum += link[i] & 0xff;
        }
        System.arraycopy(String.format("%06o\0 ", sum).getBytes(StandardCharsets.US_ASCII), 0, link, 148, 8);
        Path l = tmp.resolve("link.tar.gz");
        Files.write(l, ArchiveCapsTest.gz(link));
        assertThatThrownBy(() -> ArchiveCheck.check(l)).isInstanceOf(IOException.class).hasMessageContaining("is a link");
    }

    @Test
    void aGz() throws Exception {
        Path ok = tmp.resolve("rows.jsonl.gz");
        Files.write(ok, ArchiveCapsTest.gz(text("{\"id\":\"A\"}\n")));
        assertThat(ArchiveCheck.check(ok)).isEqualTo(new ArchiveCheck.Summary(1, 11));
        Path bomb = tmp.resolve("bomb.jsonl.gz");
        Files.write(bomb, ArchiveCapsTest.gz(ArchiveCapsTest.blankLines(8)));
        assertThat(cap(catchThrowable(() -> ArchiveCheck.check(bomb, RATIO_2::get)))).isEqualTo("max-ratio");
        Path other = Files.writeString(tmp.resolve("rows.txt"), "x");
        assertThatThrownBy(() -> ArchiveCheck.check(other)).isInstanceOf(IOException.class).hasMessageContaining("not an archive this check reads");
    }

    @Test
    void anUploadUnderATemporaryNameAZstAndTheRefusalTest() throws Exception {
        Path tmpName = zip("upload-1234.tmp", Map.of("xl/workbook.xml", text("<workbook/>")));
        assertThat(ArchiveCheck.check(tmpName, "book.xlsx", null)).isEqualTo(new ArchiveCheck.Summary(1, 11));
        Throwable notArchive = catchThrowable(() -> ArchiveCheck.check(tmpName));
        assertThat(notArchive).hasMessageContaining("not an archive this check reads");
        assertThat(ArchiveCheck.refused(notArchive)).isTrue();
        Path zst = tmp.resolve("rows.jsonl.zst");
        Files.write(zst, com.github.luben.zstd.Zstd.compress(text("{\"id\":\"A\"}\n")));
        assertThat(ArchiveCheck.check(zst)).isEqualTo(new ArchiveCheck.Summary(1, 11));
        Path zbomb = tmp.resolve("bomb.zst");
        Files.write(zbomb, com.github.luben.zstd.Zstd.compress(ArchiveCapsTest.blankLines(8)));
        Throwable z = catchThrowable(() -> ArchiveCheck.check(zbomb, RATIO_2::get));
        assertThat(cap(z)).isEqualTo("max-ratio");
        assertThat(ArchiveCheck.refused(z)).isTrue();
        Path corrupt = Files.write(tmp.resolve("broken.gz"), new byte[] {0x1f, (byte) 0x8b, 8, 0, 0, 0, 0, 0, 0, 0, 1, 2, 3});
        Throwable c = catchThrowable(() -> ArchiveCheck.check(corrupt));
        assertThat(ArchiveCheck.refused(c)).as(String.valueOf(c)).isTrue();
        Throwable missing = catchThrowable(() -> ArchiveCheck.check(tmp.resolve("none.zip")));
        assertThat(missing).isInstanceOf(IOException.class);
        assertThat(ArchiveCheck.refused(missing)).isFalse();
    }
}
