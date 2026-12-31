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
import com.ash.drishtiplatform.lake.common.ArchiveCaps;
import com.ash.drishtiplatform.lake.iceberg.io.FileAccess;
import com.ash.drishtiplatform.lake.iceberg.io.Relocation;
import com.ash.drishtiplatform.lake.io.S3Settings;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Map;
import java.util.Optional;
import java.util.function.Function;

/**
 * A stored archive checked as the loaders check one, before anything reads it (a host's upload, docs/GUIDE.md "Archive caps"): a
 * {@code .zip} or {@code .xlsx}, a {@code .tar}, {@code .tar.gz}, {@code .tgz} or {@code .tar.zip}, or a plain {@code .gz} or {@code .zst}
 * (the type read from the name). The loader's own
 * listing and name guard (absolute names and {@code ..}, links, devices, encrypted entries refused) and the archive caps
 * ({@code lake.archive.max-mb}, {@code max-ratio}, {@code max-members}, {@code max-member-mb}): every entry is decompressed and counted,
 * nothing is written. A refusal is an {@link IOException} whose message names the member or the cap and its setting: {@link #refused}
 * tells it from a failure to read the file, {@link #cap} says which cap it passed. The check does not parse the rows: an archive that passes
 * can still be refused at load by the line cap ({@code lake.archive.max-line-mb}) or a row rule.
 */
public final class ArchiveCheck {

    /** What a passed check found: the archive's files (folders not counted; a {@code .gz}: one), and the bytes they expand to. */
    public record Summary(int members, long expandedBytes) {}

    private ArchiveCheck() {}

    /** {@code file} checked against the caps of the process's settings ({@code lake.archive.*}, else {@code LAKE_ARCHIVE_*}, else the defaults). */
    public static Summary check(Path file) throws IOException {
        return check(file, ArchiveCaps.fromProcess());
    }

    /** {@code file} checked against the caps {@code settings} names ({@code lake.archive.max-mb}, ...; null for one: its default). */
    public static Summary check(Path file, Function<String, String> settings) throws IOException {
        return check(file, null, ArchiveCaps.from(settings));
    }

    /**
     * {@code file} checked as the archive {@code name} says it is (an upload stored under a temporary name: its original name), against the
     * caps {@code settings} names (null: the process's settings).
     */
    public static Summary check(Path file, String name, Function<String, String> settings) throws IOException {
        return check(file, name, settings == null ? ArchiveCaps.fromProcess() : ArchiveCaps.from(settings));
    }

    private static Summary check(Path file, ArchiveCaps caps) throws IOException {
        return check(file, null, caps);
    }

    private static Summary check(Path file, String name, ArchiveCaps caps) throws IOException {
        try (FileAccess io = new FileAccess(LakeRuntime.fromProcess(), S3Settings.from(Map.of()), Relocation.none(), null)) {
            Archives.Checked c = Archives.check(io, file.toAbsolutePath().toString(), name, Files.size(file), caps);
            return new Summary(c.members(), c.expandedBytes());
        }
    }

    /** Whether {@code t} is the check's refusal of the archive (an unsafe member, a broken listing, a cap passed), not a failure to read the file. */
    public static boolean refused(Throwable t) {
        return t instanceof ArchiveCaps.Refused;
    }

    /** The cap a refusal passed ({@code max-mb}, {@code max-ratio}, {@code max-members} or {@code max-member-mb}); empty for any other refusal. */
    public static Optional<String> cap(Throwable refusal) {
        return refusal instanceof ArchiveCaps.Exceeded e ? Optional.of(e.cap()) : Optional.empty();
    }
}
