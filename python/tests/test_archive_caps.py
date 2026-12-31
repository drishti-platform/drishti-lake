# Copyright (c) 2026 Ashutosh Sinha <ajsinha@gmail.com>. All rights reserved.
# Drishti Lake. Proprietary: see the LICENSE file at the root of this repository.
"""The archive caps on every archive path of the Python loader (Java: ArchiveCapsTest): a gzip file, a tar with too many entries, a zip
entry over the entry cap, a high-ratio archive and member, a traversal entry; each refusal a ``LimitError`` naming its cap and setting,
in the Java loader's words; a normal archive still loads."""
import gzip
import io
import tarfile
import zipfile
from datetime import date

import pytest

from drishti_lake import archives, inputs

DAY = "2026-10-27"
TODAY = date(2026, 11, 21)
MB = 1 << 20


def _gz(b: bytes) -> bytes:
    return gzip.compress(b, mtime=0)


def _tar(path, members: dict, mode="w"):
    with tarfile.open(path, mode) as t:
        for name, data in members.items():
            info = tarfile.TarInfo(name)
            info.size = len(data)
            t.addfile(info, io.BytesIO(data))
    return path


def _caps(**kw) -> archives.Limits:
    d = archives.Limits()
    return archives.Limits(int(kw.get("max_mb", d.max_mb) * MB), kw.get("max_ratio", d.max_ratio), kw.get("max_members", d.max_members),
                           int(kw.get("max_member_mb", d.max_member_mb) * MB))


def _count(files) -> int:
    return sum(1 for f in files for line in inputs.lines(f) if line.strip())


def _files(path, lim):
    return inputs.resolve([str(path)], False, TODAY, limits=lim)


def test_the_defaults_and_the_settings():
    d = archives.Limits.defaults({})
    assert (d.max_mb, d.max_ratio, d.max_members, d.max_member_mb) == (102400, 200, 100000, 20480)
    assert archives.Limits.defaults({"LAKE_ARCHIVE_MAX_MEMBER_MB": "2"}).max_member_bytes == 2 * MB
    assert archives.Limits.from_env({}, max_member_mb=3).max_member_bytes == 3 * MB
    with pytest.raises(ValueError, match="are numbers"):
        archives.Limits.defaults({"lake.archive.max-member-mb": "x"})
    with pytest.raises(ValueError, match="more than 0"):
        archives.Limits.from_env({}, max_member_mb=0)
    assert d.cap(-1) == d.max_bytes and d.cap(10) == 200 * MB


def test_a_gzip_bomb_is_stopped_as_it_is_read(tmp_path):
    bomb = tmp_path / f"trade.{DAY}.jsonl.gz"
    bomb.write_bytes(_gz(b"\n" * (8 * MB)))                               # 8 MB of blank lines in a few kB
    with pytest.raises(archives.LimitError) as e:
        _count(_files(bomb, _caps(max_ratio=2)))
    assert (e.value.cap, e.value.setting) == ("max-ratio", "lake.archive.max-ratio")
    assert str(e.value).startswith(f"trade.{DAY}.jsonl.gz expands past 2,097,152 bytes, its cap max-ratio 2 (lake.archive.max-ratio, ")
    assert str(e.value).endswith(": a zip bomb? Reading stopped")
    with pytest.raises(archives.LimitError) as e:
        _count(_files(bomb, _caps(max_member_mb=1)))
    assert e.value.cap == "max-member-mb"
    assert _count(_files(bomb, archives.Limits())) == 0                    # within the defaults it reads


def test_a_tar_with_too_many_entries_is_refused_before_a_row_is_read(tmp_path):
    tar = _tar(tmp_path / "many.tar", {f"trade/{DAY}/p{i}.jsonl": b'{"id":"T"}\n' for i in range(5)})
    with pytest.raises(archives.LimitError) as e:
        archives.plan(tar, limits=_caps(max_members=3), today=TODAY)
    assert e.value.cap == "max-members"
    assert str(e.value).startswith("many.tar: more than 3 entries, past its cap max-members 3 (lake.archive.max-members")


def test_an_entry_over_the_entry_cap_is_refused_from_its_declared_size(tmp_path):
    z = tmp_path / f"trade.{DAY}.zip"
    with zipfile.ZipFile(z, "w", zipfile.ZIP_DEFLATED) as w:
        w.writestr("a.jsonl", b'{"id":"T1"}\n')
        w.writestr("big.jsonl", b"\n" * (2 * MB))
    with pytest.raises(archives.LimitError) as e:
        archives.plan(z, limits=_caps(max_member_mb=1), today=TODAY)
    assert e.value.cap == "max-member-mb"
    assert f"trade.{DAY}.zip!/big.jsonl: declared to expand to 2,097,152 bytes, past its cap max-member-mb 1 (" in str(e.value)


def test_a_high_ratio_archive_is_refused_and_a_high_ratio_member_stopped(tmp_path):
    tgz = _tar(tmp_path / "bomb.tar.gz", {f"trade/{DAY}/big.jsonl": b"\n" * (8 * MB)}, "w:gz")
    with pytest.raises(archives.LimitError) as e:
        archives.plan(tgz, limits=_caps(max_ratio=2), today=TODAY)
    assert e.value.cap == "max-ratio" and "a zip bomb?" in str(e.value)
    tar = _tar(tmp_path / "gzbomb.tar", {f"trade/{DAY}/big.jsonl.gz": _gz(b"\n" * (8 * MB))})   # declares a few kB, expands to 8 MB
    with pytest.raises(archives.LimitError) as e:
        _count(_files(tar, _caps(max_member_mb=1)))
    assert e.value.cap == "max-member-mb"
    assert f"gzbomb.tar!/trade/{DAY}/big.jsonl.gz's JSON Lines expands past" in str(e.value)
    with pytest.raises(archives.LimitError) as e:
        _count(_files(tar, _caps(max_ratio=2)))
    assert e.value.cap == "max-ratio"


def test_a_traversal_or_link_entry_is_refused(tmp_path):
    slip = _tar(tmp_path / "slip.tar", {f"../trade/{DAY}/a.jsonl": b'{"id":"T"}\n'})
    with pytest.raises(archives.ArchiveError, match=r"a '\.\.' in its path"):
        archives.plan(slip, today=TODAY)
    z = tmp_path / f"slip.{DAY}.zip"
    with zipfile.ZipFile(z, "w") as w:
        w.writestr("../a.jsonl", b'{"id":"T"}\n')
    with pytest.raises(archives.ArchiveError, match="unsafe"):
        archives.plan(z, today=TODAY)
    link = tmp_path / "link.tar"
    with tarfile.open(link, "w") as t:
        info = tarfile.TarInfo(f"trade/{DAY}/a.jsonl")
        info.type, info.linkname = tarfile.SYMTYPE, "/etc/passwd"
        t.addfile(info)
    with pytest.raises(archives.ArchiveError, match="a link"):
        archives.plan(link, today=TODAY)


def test_a_normal_archive_still_loads(tmp_path):
    tgz = _tar(tmp_path / "feed.tar.gz", {f"trade/{DAY}/a.jsonl": b'{"id":"T1"}\n{"id":"T2"}\n',
                                          f"trade/{DAY}/b.jsonl.gz": _gz(b'{"id":"T3"}\n')}, "w:gz")
    assert _count(_files(tgz, archives.Limits())) == 3
    plain = tmp_path / f"trade.{DAY}.jsonl.gz"
    plain.write_bytes(_gz(b'{"id":"T1"}\n'))
    assert _count(_files(plain, archives.Limits())) == 1


def test_any_zip_a_tool_reads_is_held_to_the_caps(tmp_path):
    z = tmp_path / "download.zip"
    with zipfile.ZipFile(z, "w", zipfile.ZIP_DEFLATED) as w:
        w.writestr("data.csv", b"a,b\n" + b"1,2\n" * 10)
        w.writestr("big.csv", b"\n" * (2 * MB))
    with zipfile.ZipFile(z) as f:
        with pytest.raises(archives.LimitError) as e:
            archives.checked_zip(f, z.name, z.stat().st_size, _caps(max_member_mb=1))
        assert e.value.cap == "max-member-mb"
        with pytest.raises(archives.LimitError):
            archives.checked_zip(f, z.name, z.stat().st_size, _caps(max_members=1))
        tally = archives.checked_zip(f, z.name, z.stat().st_size, archives.Limits())
        with archives.zip_member(f, "data.csv", tally) as fh:
            assert fh.read().count(b"\n") == 11
    slip = tmp_path / "slip.zip"
    with zipfile.ZipFile(slip, "w") as w:
        w.writestr("../x.csv", b"x\n")
    with zipfile.ZipFile(slip) as f, pytest.raises(archives.ArchiveError, match="unsafe"):
        archives.checked_zip(f, slip.name, slip.stat().st_size)


def _header(name: str, size: int, typ: bytes) -> bytes:
    h = bytearray(512)
    h[0:len(name)] = name.encode()
    h[100:108] = b"0000644\0"
    h[124:136] = b"%011o\0" % size
    h[156:157] = typ
    h[257:265] = b"ustar\x0000"
    h[148:156] = b" " * 8
    h[148:156] = b"%06o\0 " % sum(h)
    return bytes(h)


def _pad(b: bytes) -> bytes:
    return b + b"\0" * (-len(b) % 512)


def test_a_tar_header_entry_is_never_read_whole(tmp_path):
    """A pax header entry of 17 MB is refused before it is read (``tarfile`` would hold it whole); the listing counts every byte."""
    body = b"x" * (17 * MB)
    row = b'{"id":"T"}\n'
    tail = _header(f"trade/{DAY}/a.jsonl", len(row), b"0") + _pad(row) + b"\0" * 1024
    big = tmp_path / "pax.tar.gz"
    big.write_bytes(_gz(_header("PaxHeader/a", len(body), b"x") + _pad(body) + tail))
    with pytest.raises(archives.ArchiveError, match="more than 16 MB"):
        archives.plan(str(big), today=TODAY)
    small = tmp_path / "pax.tar"
    small.write_bytes(_header("PaxHeader/a", 300_000, b"x") + _pad(b"x" * 300_000) + tail)
    with pytest.raises(archives.LimitError, match="pax.tar expands past 262,144 bytes") as e:
        archives.plan(str(small), limits=_caps(max_mb=0.25), today=TODAY)
    assert e.value.cap == "max-mb"
    ok = tmp_path / "ok.tar.gz"
    _tar(ok, {f"trade/{DAY}/a.jsonl": row}, "w:gz")
    assert _count(_files(ok, archives.Limits.defaults({}))) == 1


def test_a_line_over_the_line_cap_is_stopped(tmp_path):
    wide = b" " * (3 * MB)                                            # three MB and no newline
    one = archives.Limits(max_line_bytes=MB)
    plain = tmp_path / f"trade.{DAY}.jsonl"
    plain.write_bytes(wide)
    with pytest.raises(archives.LimitError, match="a line longer than 1,048,576 bytes") as e:
        _count(_files(plain, one))
    assert e.value.cap == "max-line-mb" and "lake.archive.max-line-mb" in str(e.value)
    tar = _tar(tmp_path / "wide.tar", {f"trade/{DAY}/a.jsonl.gz": _gz(wide)})
    with pytest.raises(archives.LimitError, match="max-line-mb"):
        _count(_files(tar, one))
    p = archives.plan(str(tar), limits=one, today=TODAY)
    with pytest.raises(archives.LimitError, match="max-line-mb"):
        archives.row_counts(p, one)
    assert _count(_files(plain, archives.Limits.defaults({}))) == 0      # read whole: one blank line
    mid = tmp_path / f"mid.{DAY}.jsonl"                               # a wide line between short ones, all in one read
    mid.write_bytes(b'{"id":"A"}\n{"id":"' + b"x" * 200 + b'"}\n{"id":"C"}\n')
    small = archives.Limits(max_line_bytes=100)
    with pytest.raises(archives.LimitError, match="a line longer than 100 bytes"):
        _count(_files(mid, small))
    arr = tmp_path / f"arr.{DAY}.json"                                # a JSON array on one line: each element is a line
    arr.write_bytes(b'[{"id":"A"},{"id":"B"}' + b',{"id":"C"}' * 20 + b']')
    assert _count(_files(arr, small)) == 22
    arr.write_bytes(b'[{"id":"A"},{"id":"' + b"x" * 200 + b'"}]')
    with pytest.raises(archives.LimitError, match="max-line-mb"):
        _count(_files(arr, small))
    assert archives.Limits.defaults({"LAKE_ARCHIVE_MAX_LINE_MB": "2"}).max_line_bytes == 2 * MB
    assert archives.Limits.defaults({}).max_line_bytes == 256 * MB


def _pax(records: dict) -> bytes:
    out = b""
    for k, v in records.items():
        rec = f" {k}={v}\n".encode()
        n = len(rec) + 1
        while len(str(n)) + len(rec) != n:
            n += 1
        out += str(n).encode() + rec
    return out


def test_a_sparse_entry_is_refused(tmp_path):
    body = _pax({"GNU.sparse.major": "1", "GNU.sparse.minor": "0", "GNU.sparse.name": "a.jsonl", "GNU.sparse.realsize": "4000000"})
    data = b"1\n0\n4000000\n" + b"\0" * 500
    sp = tmp_path / "sparse.tar.gz"
    sp.write_bytes(_gz(_header("PaxHeader/a", len(body), b"x") + _pad(body) + _header(f"trade/{DAY}/a.jsonl", len(data), b"0")
                       + _pad(data) + b"\0" * 1024))
    with pytest.raises(archives.ArchiveError, match="a sparse tar entry"):
        archives.plan(str(sp), today=TODAY)
    old = tmp_path / "old.tar"
    old.write_bytes(_header(f"trade/{DAY}/a.jsonl", 0, b"S") + b"\0" * 1024)
    with pytest.raises(archives.ArchiveError, match="a sparse tar entry"):
        archives.plan(str(old), today=TODAY)


def test_a_tars_header_entries_are_held_to_one_budget(tmp_path, monkeypatch):
    body = _pax({"comment": "x" * 100_000})
    row = b'{"id":"T"}\n'
    tar = tmp_path / "many-pax.tar"
    tar.write_bytes(b"".join(_header(f"PaxHeader/{i}", len(body), b"x") + _pad(body) + _header(f"trade/{DAY}/p{i}.jsonl", len(row), b"0")
                             + _pad(row) for i in range(3)) + b"\0" * 1024)
    assert len(archives.plan(str(tar), today=TODAY).members()) == 3
    monkeypatch.setattr(archives, "TAR_HEADERS_MAX", 256 * 1024)
    with pytest.raises(archives.ArchiveError, match="tar header entries of more than 256 MB in all"):
        archives.plan(str(tar), today=TODAY)


def test_a_json_array_element_is_held_to_the_line_cap_before_it_is_whole(tmp_path):
    arr = tmp_path / f"wide.{DAY}.json"
    arr.write_bytes(b'[{"id":"A"},{"id":"' + b"x" * (3 * MB) + b'"}]')
    seen = []
    one = archives.Limits(max_line_bytes=MB)
    with pytest.raises(archives.LimitError, match="a line longer than 1,048,576 bytes"):
        for line in inputs.json_array(io.StringIO(arr.read_text()), arr.name, limits=one):
            seen.append(line)
    assert seen == ['{"id":"A"}']
    assert list(inputs.json_array(io.StringIO('[{"id":"A"},{"id":"B"}]'), "a.json", limits=one)) == ['{"id":"A"}', '{"id":"B"}']


def test_a_global_pax_header_is_ignored_and_no_member_keeps_pax_records(tmp_path):
    glob = _pax({f"k{i}": "v" * 20 for i in range(5000)} | {"comment": "a commit id, as git archive writes"})
    row = b'{"id":"T"}\n'
    parts = [_header("pax_global_header", len(glob), b"g"), _pad(glob)]
    for i in range(50):
        own = _pax({"path": f"trade/{DAY}/p{i}.jsonl"})
        parts += [_header(f"PaxHeader/{i}", len(own), b"x"), _pad(own), _header(f"p{i}", len(row), b"0"), _pad(row)]
    tar = tmp_path / "global.tar"
    tar.write_bytes(b"".join(parts) + b"\0" * 1024)
    assert len(archives.plan(str(tar), today=TODAY).members()) == 50          # a git-archive-like tar still loads
    t, outer = archives.open_tar(str(tar), "tar")
    try:
        members = t.getmembers()
        assert len(members) == 50 and all(m.pax_headers == {} for m in members) and t.pax_headers == {}
        assert members[0].name == f"trade/{DAY}/p0.jsonl"
    finally:
        t.close()


def test_pax_sparse_0_0_and_0_1_are_refused(tmp_path):
    row = b"x" * 10
    for i, recs in enumerate(({"GNU.sparse.size": "100", "GNU.sparse.numblocks": "1", "GNU.sparse.offset": "0", "GNU.sparse.numbytes": "10"},
                              {"GNU.sparse.size": "100", "GNU.sparse.numblocks": "1", "GNU.sparse.map": "0,10"})):
        body = _pax(recs)
        tar = tmp_path / f"sparse{i}.tar"
        tar.write_bytes(_header("PaxHeader/a", len(body), b"x") + _pad(body) + _header(f"trade/{DAY}/a.jsonl", len(row), b"0") + _pad(row)
                        + b"\0" * 1024)
        with pytest.raises(archives.ArchiveError, match="a sparse tar entry"):
            archives.plan(str(tar), today=TODAY)


def test_a_long_json_array_element_is_read_in_growing_chunks():
    class Counting(io.StringIO):
        reads = 0

        def read(self, n=-1):
            Counting.reads += 1
            return super().read(n)
    text = Counting('[{"id":"A"},{"id":"' + "x" * (3 * MB) + '"},{"id":"C"}]')
    out = list(inputs.json_array(text, "a.json"))
    assert len(out) == 3 and out[2] == '{"id":"C"}'
    assert Counting.reads < 12                                          # 64 K chunks doubling: about log2(3 MB / 64 K), not 48


def test_a_json_array_element_never_reads_past_the_line_caps_room():
    class Counting(io.StringIO):
        chars = 0

        def read(self, n=-1):
            got = super().read(n)
            Counting.chars += len(got)
            return got
    text = Counting('[{"id":"' + "x" * (3 * MB) + '"}]')
    with pytest.raises(archives.LimitError, match="max-line-mb"):
        list(inputs.json_array(text, "a.json", limits=archives.Limits(max_line_bytes=MB)))
    assert Counting.chars <= MB + 70_000                                # the cap and the first chunk, not twice the cap


def test_a_long_chain_of_tar_header_entries_is_refused_cleanly(tmp_path):
    longname = b"x" * 100
    tar = tmp_path / "chain.tar"
    tar.write_bytes(b"".join(_header("././@LongLink", len(longname), b"L") + _pad(longname) for _ in range(3000)) + b"\0" * 1024)
    with pytest.raises(archives.ArchiveError, match="a chain of tar header entries too long"):
        archives.plan(str(tar), today=TODAY)
