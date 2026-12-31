# Copyright (c) 2026 Ashutosh Sinha <ajsinha@gmail.com>. All rights reserved.
# Drishti Lake. Proprietary: see the LICENSE file at the root of this repository.
"""Archives as loader input, read in place (nothing unpacked to disk): ONE rule for every loader, Java (``Archives``) and Python, in
the Java loader's words. The shared fixtures: tck/fixtures/archives (``expected.json``).

Two layouts (``plan(..., layout=...)``):

* ``feed`` (the default; the loaders' and the inbox's): a tar (``.tar``, ``.tar.gz``, ``.tgz``, ``.tar.zip``) is
  ``<table>/<YYYY-MM-DD>/<file>.jsonl`` and nothing else (``filedate.tar_layout``: every problem listed, the whole archive refused), each
  member dated by its folder; a ``.zip`` is one table and one business date, its JSON Lines files loose (folders refused).
* ``rows`` (a host's own rows files): no folders, the archive is one dataset named after the file (``trade.tar.gz`` -> ``trade``) unless
  ``dataset`` names it; folders exactly one level deep, each a dataset (a name that cannot be a table's, or that ``configured`` lacks, is
  refused, every one listed); JSON Lines both loose and in folders, a file deeper than one folder, no JSON Lines member: refused.

Members: ``*.jsonl``, ``*.ndjson``, ``*.json``, plain or ``.gz`` / ``.zst``, in name order; any other file is skipped with a note, and so
are hidden files and ``__MACOSX/``. The guards: absolute names, drive letters and ``..`` parts, links and devices, encrypted members and
archives inside the archive are refused; the caps (``Limits``: entries ``max-members``, the declared sizes at most ``max-mb`` and
``max-ratio`` times the archive's size, 1 MB always allowed, each entry at most ``max-member-mb``) are checked from the listing before a
byte is decompressed, and while reading, the bytes the archive expands to and, apart, the JSON Lines text of its compressed members are
held to the same caps, each member to ``max-member-mb`` (``Capped``), each line of text to ``max-line-mb`` (``lines``); a tar's
headers are read through ``open_tar``, which refuses a header entry of more than 16 MB and counts every byte of the tar. A compressed file that is not an archive (``.gz``, ``.zst``) is held to
them too (``expanded``). A cap passed raises ``LimitError`` (an ``ArchiveError`` naming the cap and its setting), in the Java loader's
words (``ArchiveCaps``). ``Archive`` reads the members of a plan through one handle; ``read_lines`` and ``row_counts`` walk them.
``LAKE_ARCHIVE_MAX_MB``, ``LAKE_ARCHIVE_MAX_RATIO``, ``LAKE_ARCHIVE_MAX_MEMBERS``, ``LAKE_ARCHIVE_MAX_MEMBER_MB`` and
``LAKE_ARCHIVE_MAX_LINE_MB`` (or ``lake.archive.*``)
change the caps' defaults."""
from __future__ import annotations

import gzip
import io
import os
import pathlib
import re
import tarfile
import zipfile
from dataclasses import dataclass, field
from datetime import date
from decimal import Decimal
from typing import Iterable, Iterator

from . import filedate

FLOOR = 1 << 20
DEFAULT_MAX_MB = 102400
DEFAULT_MAX_RATIO = 200.0
DEFAULT_MAX_MEMBERS = 100000
DEFAULT_MAX_MEMBER_MB = 20480
DEFAULT_MAX_LINE_MB = 256
TAR_HEADER_MAX = 16 << 20                              # the most bytes one read of a tar header entry may ask for (Java: TarStream)
TAR_HEADERS_MAX = 256 << 20                            # all of a tar's header entries together (long names, pax headers)
JSONL_SUFFIXES = (".jsonl", ".ndjson", ".json")
NESTED_SUFFIXES = (".zip", ".tar", ".tgz", ".tar.gz", ".tar.zst", ".tar.bz2", ".tar.xz", ".7z", ".rar")
ARCHIVE_SUFFIXES = (".tar.gz", ".tar.zst", ".tar.zip", ".tgz", ".tar", ".zip")
NAME = re.compile(r"[A-Za-z0-9][A-Za-z0-9._-]*")
LAYOUTS = ("feed", "rows")


class ArchiveError(ValueError):
    """An archive the rule refuses; the message says which member and why (printed after ``lakeload: `` as it is)."""


class LimitError(ArchiveError):
    """An input past one of the caps: ``cap`` names it (``max-mb``, ``max-ratio``, ``max-members``, ``max-member-mb``), ``setting`` its
    setting (``lake.archive.<cap>``); ``max-line-mb`` too. Java: ``ArchiveCaps.Exceeded``."""

    def __init__(self, cap: str, message: str):
        super().__init__(message)
        self.cap = cap
        self.setting = "lake.archive." + cap


def _num(v: str | None, dflt: float) -> float:
    return dflt if v is None or not str(v).strip() else float(str(v).strip())


@dataclass(frozen=True)
class Limits:
    """The caps (Java: ``ArchiveCaps``): the expanded bytes at most ``max_bytes`` and ``max_ratio`` times the input, at most
    ``max_members`` entries, each entry at most ``max_member_bytes``, each line of text at most ``max_line_bytes``."""
    max_bytes: int = DEFAULT_MAX_MB * 1048576
    max_ratio: float = DEFAULT_MAX_RATIO
    max_members: int = DEFAULT_MAX_MEMBERS
    max_member_bytes: int = DEFAULT_MAX_MEMBER_MB * 1048576
    max_line_bytes: int = DEFAULT_MAX_LINE_MB * 1048576

    @property
    def max_mb(self) -> float:
        return self.max_bytes / 1048576.0

    @property
    def max_member_mb(self) -> float:
        return self.max_member_bytes / 1048576.0

    @classmethod
    def defaults(cls, env=None) -> "Limits":
        """From ``lake.archive.max-mb``, ``max-ratio``, ``max-members``, ``max-member-mb``, ``max-line-mb`` (or ``LAKE_ARCHIVE_MAX_MB``, ...), else the
        product's."""
        env = os.environ if env is None else env

        def get(key):
            v = env.get(key)
            return v if v not in (None, "") else env.get(key.upper().replace(".", "_").replace("-", "_"))
        try:
            return cls(int(_num(get("lake.archive.max-mb"), DEFAULT_MAX_MB) * 1048576), _num(get("lake.archive.max-ratio"), DEFAULT_MAX_RATIO),
                       int(_num(get("lake.archive.max-members"), DEFAULT_MAX_MEMBERS)),
                       int(_num(get("lake.archive.max-member-mb"), DEFAULT_MAX_MEMBER_MB) * 1048576),
                       int(_num(get("lake.archive.max-line-mb"), DEFAULT_MAX_LINE_MB) * 1048576))
        except ValueError:
            raise ValueError("lake.archive.max-mb, max-ratio, max-members, max-member-mb and max-line-mb (LAKE_ARCHIVE_MAX_MB, ...) are numbers") from None

    @classmethod
    def from_env(cls, env=None, max_mb: float | None = None, max_ratio: float | None = None, max_members: int | None = None,
                 max_member_mb: float | None = None, max_line_mb: float | None = None) -> "Limits":
        """The defaults (``defaults(env)``), each overridden when given (None: no override); every cap more than 0."""
        d = cls.defaults(env)
        out = cls(int(max_mb * 1048576) if max_mb is not None else d.max_bytes, float(max_ratio) if max_ratio is not None else d.max_ratio,
                  int(max_members) if max_members is not None else d.max_members,
                  int(max_member_mb * 1048576) if max_member_mb is not None else d.max_member_bytes,
                  int(max_line_mb * 1048576) if max_line_mb is not None else d.max_line_bytes)
        if out.max_bytes <= 0 or out.max_ratio <= 0 or out.max_members <= 0 or out.max_member_bytes <= 0 or out.max_line_bytes <= 0:
            raise ValueError("the archive caps (max-mb, max-ratio, max-members, max-member-mb, max-line-mb) must be more than 0")
        return out

    def cap(self, archive_bytes: int) -> int:
        """The most bytes one stage may expand to: max-mb, and max-ratio times the input's size (at least FLOOR); negative: unknown
        (max-mb)."""
        if archive_bytes < 0:
            return self.max_bytes
        return int(min(self.max_bytes, self.max_ratio * max(archive_bytes, FLOOR)))

    def cap_name(self, archive_bytes: int) -> str:
        """Which cap ``cap`` is for an input of ``archive_bytes``: ``max-mb`` or ``max-ratio``."""
        return "max-mb" if archive_bytes < 0 or self.max_bytes <= self.max_ratio * max(archive_bytes, FLOOR) else "max-ratio"

    def words(self, cap: str) -> str:
        """How a refusal names a cap: ``max-ratio 200 (lake.archive.max-ratio, or source.archive.max-ratio in a load file)``."""
        v = {"max-mb": lambda: _fmt(self.max_bytes / 1048576.0), "max-ratio": lambda: _fmt(self.max_ratio),
             "max-members": lambda: _n(self.max_members), "max-member-mb": lambda: _fmt(self.max_member_bytes / 1048576.0),
             "max-line-mb": lambda: _fmt(self.max_line_bytes / 1048576.0)}[cap]()
        return f"{cap} {v} (lake.archive.{cap}, or source.archive.{cap} in a load file)"

    def check_members(self, what: str, count: int) -> None:
        if count > self.max_members:
            raise LimitError("max-members", f"{what}: more than {_n(self.max_members)} entries, past its cap {self.words('max-members')}; "
                                            "nothing was read")

    def check_member(self, what: str, declared: int) -> None:
        if declared > self.max_member_bytes:
            raise LimitError("max-member-mb", f"{what}: declared to expand to {_n(declared)} bytes, past its cap "
                                              f"{self.words('max-member-mb')}; nothing was read")

    def check_line(self, what: str, length: int) -> None:
        if length > self.max_line_bytes:
            raise LimitError("max-line-mb", f"{what}: a line longer than {_n(self.max_line_bytes)} bytes, past its cap "
                                            f"{self.words('max-line-mb')}; reading stopped")

    def check_total(self, what: str, declared: int, archive_bytes: int) -> None:
        if declared > self.cap(archive_bytes):
            c = self.cap_name(archive_bytes)
            more = (f"{_fmt(self.max_ratio)} times the archive's {_n(archive_bytes)} bytes" if c == "max-ratio"
                    else f"{_n(self.max_bytes)} bytes")
            raise LimitError(c, f"{what}: its entries expand to {_n(declared)} bytes, more than {more}, past its cap {self.words(c)}: "
                                "a zip bomb? Nothing was read")


def _fmt(v: float) -> str:
    """A number as the Java loader writes it: a whole number without its fraction, else Java's Double.toString (the shortest digits;
    scientific, ``9.765625E-4``, below 10^-3 and from 10^7)."""
    v = float(v)
    if v.is_integer():
        return str(int(v))
    sign, digits, exp = Decimal(repr(v)).as_tuple()
    d = "".join(map(str, digits)).rstrip("0") or "0"
    e10 = exp + len(digits) - 1                        # the exponent of the first digit
    if 1e-3 <= abs(v) < 1e7:
        return repr(v)
    return ("-" if sign else "") + d[0] + "." + (d[1:] or "0") + "E" + str(e10)


def _n(v: int) -> str:
    return f"{v:,}"


def is_archive(name) -> bool:
    return str(name).lower().endswith(ARCHIVE_SUFFIXES)


def stem(name) -> str:
    """``trade.tar.gz`` -> ``trade`` (the dataset of an archive without folders)."""
    base = os.path.basename(str(name))
    for s in ARCHIVE_SUFFIXES:
        if base.lower().endswith(s):
            return base[:-len(s)]
    return base


archive_stem = stem


def valid_name(n: str | None) -> bool:
    """A dataset name that can be a table's folder: letters, digits, '.', '_' and '-', starting with a letter or digit."""
    return n is not None and NAME.fullmatch(n) is not None


def is_jsonl(name: str) -> bool:
    n = name.lower()
    return any(n.endswith(j + c) for c in ("", ".gz", ".zst") for j in JSONL_SUFFIXES)


def is_nested(name: str) -> bool:
    return name.lower().endswith(NESTED_SUFFIXES)


def safe_parts(raw: str) -> list[str]:
    """The member's path as parts ('\\' read as '/', '.' parts and a leading './' dropped); refuses an unsafe name."""
    n = raw.replace("\\", "/")
    if "\0" in n or n.startswith("/") or re.match(r"[A-Za-z]:", n):
        raise ArchiveError(f"member '{raw}': an absolute path (unsafe; nothing was read)")
    parts = [p for p in n.split("/") if p and p != "."]
    if ".." in parts:
        raise ArchiveError(f"member '{raw}': a '..' in its path (unsafe; nothing was read)")
    return parts


class Tally:
    """One archive's running counts while it is read: the bytes it expands to, and the text of its compressed members; ``limits`` the
    caps, ``size`` the archive's own size (negative: unknown)."""

    def __init__(self, archive_name: str, limits: "Limits | None" = None, size: int = -1):
        self.archive_name, self.limits, self.size, self.expanded, self.text = archive_name, limits or Limits.defaults(), size, 0, 0
        self.cap = self.limits.cap(size)


@dataclass
class Member:
    """One JSON Lines member: its archive, its normalised name, its dataset, its declared size, its name as written and (a feed's tar)
    its folder's business date; ``tally`` is the archive's counts, shared by its members."""
    archive: pathlib.Path
    name: str
    dataset: str
    size: int
    raw: str = ""
    day: date | None = None
    tally: Tally | None = field(default=None, repr=False, compare=False)

    @property
    def date(self) -> date | None:
        return self.day

    @property
    def label(self) -> str:
        """How a reject names it: ``trade.zip!/trade/a.jsonl``."""
        return f"{self.archive.name}!/{self.name}"

    def stat(self):
        """As a file's: ``st_size`` is the member's declared (uncompressed) size."""
        import types
        return types.SimpleNamespace(st_size=self.size)

    def __str__(self) -> str:
        return f"{self.archive}!/{self.name}"


@dataclass
class Plan:
    """What an archive holds: its datasets (name to members in name order), whether they are folders, the notes, its size and kind
    (``zip``, ``tar``, ``tgz``, ``tarzip``)."""
    archive: pathlib.Path
    datasets: dict
    folders: bool
    notes: list = field(default_factory=list)
    size: int = 0
    kind: str = ""

    @property
    def archive_name(self) -> str:
        return self.archive.name

    def require(self, configured) -> None:
        """Refuses every dataset not in ``configured``, listing them all."""
        configured = list(configured)
        unknown = sorted((d for d in self.datasets if d not in configured))
        if unknown:
            what = "folder" if self.folders else "dataset"
            conf = ", ".join(configured) if configured else "none"
            raise ArchiveError(f"{self.archive_name}: {what}{'s ' if len(unknown) > 1 else ' '}{', '.join(unknown)} match"
                               f"{'' if len(unknown) > 1 else 'es'} no configured dataset ({conf}); nothing was loaded")

    def members(self) -> list:
        return [m for d in sorted(self.datasets) for m in self.datasets[d]]


def kind_of(name) -> str:
    """``zip``, ``tarzip``, ``tgz`` or ``tar``, by the name."""
    low = str(name).lower()
    if low.endswith(".tar.zip"):
        return "tarzip"
    if low.endswith(".zip"):
        return "zip"
    return "tgz" if low.endswith((".tar.gz", ".tgz")) else "tar"


def _tar_in_zip(z: zipfile.ZipFile, name: str) -> zipfile.ZipInfo:
    """The one .tar member of a .tar.zip."""
    files = [i for i in z.infolist() if not i.is_dir()]
    if len(files) != 1 or not files[0].filename.lower().endswith(".tar"):
        raise ArchiveError(f"{name}: a .tar.zip holds exactly one .tar file")
    return files[0]


class _TarInfo(tarfile.TarInfo):
    """A tar entry whose pax or GNU long-name header entry is refused past ``TAR_HEADER_MAX`` bytes before a byte of it is read, and
    all of them past ``TAR_HEADERS_MAX`` (``tarfile`` holds such an entry whole and keeps every member's name and pax records; Java:
    ``TarStream.readBody``); a sparse entry is refused (``tarfile`` builds its map in memory; Java refuses it too). A global pax header's
    records are ignored (Java ignores them; ``tarfile`` would copy them into every later member), and no member keeps its pax records."""

    def _proc_member(self, tarfile_):
        name = os.path.basename(tarfile_.name or "")
        if self.type == tarfile.GNUTYPE_SPARSE:
            _sparse(name)
        if self.type in (tarfile.GNUTYPE_LONGNAME, tarfile.GNUTYPE_LONGLINK, tarfile.XHDTYPE, tarfile.XGLTYPE, tarfile.SOLARIS_XHDTYPE):
            if not 0 <= self.size <= TAR_HEADER_MAX:
                raise ArchiveError(f"{name}: a tar header entry of {_n(self.size)} bytes (more than 16 MB): not a tar archive this loader reads")
            tarfile_._drishti_header_bytes = getattr(tarfile_, "_drishti_header_bytes", 0) + self.size
            if tarfile_._drishti_header_bytes > TAR_HEADERS_MAX:
                raise ArchiveError(f"{name}: tar header entries of more than 256 MB in all (long names, pax headers): "
                                   "not a tar archive this loader reads")
        member = super()._proc_member(tarfile_)
        member.pax_headers = {}                            # applied already (name, size); not kept for every member of the listing
        return member

    def _proc_pax(self, tarfile_):
        if self.type != tarfile.XGLTYPE:
            return super()._proc_pax(tarfile_)
        tarfile_.fileobj.read(self._block(self.size))      # a global header: its records ignored, as the Java reader does
        try:
            nxt = getattr(self, "_fromtarfile", None)
            return nxt(tarfile_, dircheck=False) if nxt else self.fromtarfile(tarfile_)
        except tarfile.HeaderError as e:
            raise tarfile.SubsequentHeaderError(str(e)) from None

    def _proc_gnusparse_00(self, *args):
        _sparse("")

    def _proc_gnusparse_01(self, *args):
        _sparse("")

    def _proc_gnusparse_10(self, *args):
        _sparse("")


def _sparse(name: str):
    raise ArchiveError(f"{name + ': ' if name else ''}a sparse tar entry: not a tar archive this loader reads")


class _TarGuard:
    """The bytes of a tar as ``tarfile`` reads them (Java: ``TarStream`` over ``ArchiveCaps.total``): one read of more than
    ``TAR_HEADER_MAX`` bytes refused (``tarfile`` reads a pax or GNU long-name header entry whole), and the position in the tar held to
    the archive's cap (``Limits.cap`` of its ``size``)."""

    def __init__(self, raw, name: str, limits: Limits, size: int):
        self.raw, self.name, self.limits = raw, name, limits
        self.limit, self.cap_name = limits.cap(size), limits.cap_name(size)

    def _check(self, pos: int) -> int:
        if pos > self.limit:
            raise LimitError(self.cap_name, f"{self.name} expands past {_n(self.limit)} bytes, its cap {self.limits.words(self.cap_name)}: "
                                            "a zip bomb? Reading stopped")
        return pos

    def read(self, n: int = -1) -> bytes:
        if n is None or n < 0 or n > TAR_HEADER_MAX:
            raise ArchiveError(f"{self.name}: a tar header entry of {'unbounded' if n is None or n < 0 else _n(n)} bytes (more than 16 MB): "
                               "not a tar archive this loader reads")
        b = self.raw.read(n)
        self._check(self.raw.tell())
        return b

    def seek(self, pos: int, whence: int = 0) -> int:
        return self._check(self.raw.seek(pos, whence))

    def tell(self) -> int:
        return self.raw.tell()

    def seekable(self) -> bool:
        return True

    def readable(self) -> bool:
        return True

    def close(self) -> None:
        self.raw.close()


def open_tar(path, kind: str, limits: Limits | None = None, size: int | None = None):
    """(the tar, the zip holding it or None): a .tar, a .tar.gz / .tgz (by its gzip magic) or a .tar.zip's one .tar, read through
    ``_TarGuard`` (``size``: the archive's own size, by default the file's)."""
    name = os.path.basename(str(path))
    limits = limits or Limits.defaults()
    size = os.path.getsize(path) if size is None else size
    if kind == "tarzip":
        z = zipfile.ZipFile(path)
        try:
            return tarfile.open(fileobj=_TarGuard(z.open(_tar_in_zip(z, name)), name, limits, size), mode="r:", tarinfo=_TarInfo), z
        except BaseException:
            z.close()
            raise
    f = open(path, "rb")
    try:
        raw = gzip.GzipFile(fileobj=f, mode="rb") if f.read(2) == b"\x1f\x8b" else f
        f.seek(0)
        return tarfile.open(fileobj=_TarGuard(raw, name, limits, size), mode="r:", tarinfo=_TarInfo), f if raw is not f else None
    except BaseException:
        f.close()
        raise


def _entries_zip(path, name: str, limits: Limits) -> list[tuple]:
    with zipfile.ZipFile(path) as z:
        infos = z.infolist()
    limits.check_members(name, len(infos))
    out = []
    for i in infos:
        mode = (i.external_attr >> 16) & 0xF000
        typ = "dir" if i.filename.endswith("/") else "a link" if mode == 0xA000 else "encrypted" if i.flag_bits & 1 else "file"
        out.append((i.filename, 0 if i.filename.endswith("/") else i.file_size, typ))
    return out


def _entries_tar(path, name: str, kind: str, limits: Limits, size: int) -> list[tuple]:
    out, declared, cap = [], 0, limits.cap(size)
    t, z = open_tar(path, kind, limits, size)
    try:
        for m in t:
            limits.check_members(name, len(out) + 1)
            typ = "file" if m.isfile() else "dir" if m.isdir() else "a link" if m.issym() or m.islnk() else "a device or special file"
            declared += m.size
            if declared > cap:
                break                                    # the declared total is refused below, before more is decompressed
            out.append((m.name, m.size, typ))
    finally:
        t.close()
        if z:
            z.close()
    if declared > cap:
        out.append(("(more)", declared - sum(e[1] for e in out), "file"))
    return out


def plan(path, dataset: str | None = None, configured: Iterable[str] | None = None, limits: Limits | None = None, layout: str = "feed",
         today: date | None = None) -> Plan:
    """The archive's datasets by the rule (module doc), every check that needs no reading made (Java: ``Archives.plan``). ``dataset``:
    the dataset of an archive without folders (the one table of a zip); ``configured`` (when given): the datasets the loader knows;
    ``layout``: ``feed`` or ``rows``; ``today``: the latest business date a tar's folder may carry (default the business today)."""
    if layout not in LAYOUTS:
        raise ValueError(f"layout {layout}: feed or rows")
    path = pathlib.Path(path)
    name = path.name
    limits = limits or Limits.defaults()
    if not is_archive(name):
        raise ArchiveError(f"{name}: not an archive (.zip, .tar, .tar.gz, .tgz, .tar.zip)")
    kind = kind_of(name)
    size = path.stat().st_size
    try:
        entries = _entries_zip(path, name, limits) if kind == "zip" else _entries_tar(path, name, kind, limits, size)
    except ArchiveError:
        raise
    except RecursionError:
        raise ArchiveError(f"{name}: a chain of tar header entries too long to read (long names, pax headers): "
                           "not a tar archive this loader reads") from None
    except (OSError, zipfile.BadZipFile, tarfile.TarError, EOFError, ValueError) as e:
        raise ArchiveError(f"{name}: not a readable {'zip' if kind == 'zip' else 'tar'} archive ({e})") from None
    limits.check_total(name, sum(e[1] for e in entries), size)
    for raw, sz, _typ in entries:
        limits.check_member(f"{name}!/{raw}", sz)
    tally = Tally(name, limits, size)
    if kind != "zip" and layout == "feed":
        p = _tar_feed(path, size, kind, entries, today, configured, tally)
    else:
        p = _loose_or_folders(path, size, kind, entries, dataset, layout, tally)
    if configured is not None:
        p.require(configured)
    return p


def _loose_or_folders(path: pathlib.Path, size: int, kind: str, entries: list, dataset: str | None, layout: str, tally: Tally) -> Plan:
    """A zip (either layout), or a tar of the ``rows`` layout: loose JSON Lines, or one folder level of datasets."""
    name = path.name
    notes, loose, foldered, other = [], [], {}, set()
    for raw, sz, typ in entries:
        parts = safe_parts(raw)
        if typ == "dir" or not parts:
            continue
        if typ != "file":
            raise ArchiveError(f"{name}: member '{raw}' is {typ} (unsafe; nothing was read)")
        if any(p.startswith(".") or p == "__MACOSX" for p in parts):
            notes.append(f"{raw}: skipped (hidden)")
            continue
        if len(parts) > 2:
            raise ArchiveError(f"{name}: member '{raw}' is {len(parts) - 1} folders deep; folders are datasets, exactly one level deep")
        n = "/".join(parts)
        if is_nested(n):
            raise ArchiveError(f"{name}: member '{raw}' is an archive inside the archive; archives are read one level deep (unpack it first)")
        if not is_jsonl(n):
            notes.append(f"{n}: skipped (not JSON Lines)")
            if len(parts) == 2:
                other.add(parts[0])
            continue
        m = Member(path, n, "" if len(parts) == 1 else parts[0], sz, raw, tally=tally)
        if len(parts) == 1:
            loose.append(m)
        else:
            foldered.setdefault(parts[0], []).append(m)
    if loose and foldered:
        some = ", ".join(sorted((m.name for m in loose))[:3])
        raise ArchiveError(f"{name}: JSON Lines both loose ({some}) and in folders ({', '.join(sorted(foldered))}): "
                           "a mixed archive is refused; put every file in a folder (one per dataset) or none")
    if not loose and not foldered:
        raise ArchiveError(f"{name}: no JSON Lines member (*.jsonl, *.ndjson, *.json, plain or .gz/.zst)")
    for f in sorted(other):
        if f not in foldered:
            notes.append(f"{f}/: holds no JSON Lines member, not a dataset")
    if foldered and layout == "feed":
        raise ArchiveError(f"{name}: a .zip is one table and one business date, its JSON Lines files loose; this one has folders ("
                           f"{', '.join(sorted(foldered))}): several tables or dates go in a .tar of "
                           "<table>/<YYYY-MM-DD>/ folders")
    if foldered:
        if dataset and dataset.strip():
            raise ArchiveError(f"{name}: --dataset names the one dataset of an archive without folders; this one has folders "
                               f"({', '.join(sorted(foldered))}), each a dataset")
        bad = sorted(f for f in foldered if not valid_name(f))
        if bad:
            raise ArchiveError(f"{name}: folder{'s' if len(bad) > 1 else ''} {', '.join(bad)} cannot name a table "
                               "(letters, digits, '.', '_' and '-')")
        datasets = {d: sorted(ms, key=lambda m: m.name) for d, ms in sorted(foldered.items())}
        return Plan(path, datasets, True, notes, size, kind)
    ds = dataset if dataset and dataset.strip() else stem(name)
    members = sorted((Member(path, m.name, ds, m.size, m.raw, tally=tally) for m in loose), key=lambda m: m.name)
    return Plan(path, {ds: members}, False, notes, size, kind)


def _tar_feed(path: pathlib.Path, size: int, kind: str, entries: list, today, configured, tally: Tally) -> Plan:
    """A feed's tar: one dataset per table, each member dated by its folder (``filedate.tar_layout``); any problem refuses the archive."""
    name = path.name
    listed, by_name = [], {}
    for raw, sz, typ in entries:
        parts = safe_parts(raw)                       # the guards first: an unsafe member refuses the archive before anything else
        listed.append((raw, typ))
        if typ == "file":
            by_name["/".join(parts)] = (raw, sz)
    lay = filedate.tar_layout(listed, today, None if configured is None else list(configured))
    if lay.errors:
        n = len(lay.errors)
        raise ArchiveError(f"{name}: refused, nothing was loaded ({n} problem{'s' if n > 1 else ''}): " + "; ".join(lay.errors))
    datasets = {}
    for table in sorted(lay.tables):
        ms = []
        for day, names in sorted(lay.tables[table].items()):
            for n in names:
                raw, sz = by_name[n]
                if is_nested(n):
                    raise ArchiveError(f"{name}: member '{raw}' is an archive inside the archive; archives are read one level deep")
                ms.append(Member(path, n, table, sz, raw, day, tally))
        datasets[table] = ms
    return Plan(path, datasets, True, [f"{r}: skipped (litter)" for r in lay.ignored], size, kind)


class Capped(io.RawIOBase):
    """A stream counted into a counter (``counts``' attribute ``which``), stopped the moment it passes ``cap`` (Java: ``ArchiveCaps.Counted``):
    the refusal names the cap ``name`` and its setting."""

    def __init__(self, raw, counts, which: str, what: str, cap: int, name: str, limits: Limits):
        super().__init__()
        self.raw, self.counts, self.which, self.what, self.limit, self.name, self.limits = raw, counts, which, what, cap, name, limits

    def readable(self) -> bool:
        return True

    def readinto(self, b) -> int:
        data = self.raw.read(len(b))
        n = len(data)
        b[:n] = data
        if n:
            setattr(self.counts, self.which, getattr(self.counts, self.which) + n)
            if getattr(self.counts, self.which) > self.limit:
                raise LimitError(self.name, f"{self.what} expands past {_n(self.limit)} bytes, its cap {self.limits.words(self.name)}: "
                                            "a zip bomb? Reading stopped")
        return n

    def close(self):
        try:
            self.raw.close()
        finally:
            super().close()


class _Count:
    """One stream's own count (an entry's bytes)."""

    def __init__(self):
        self.n = 0


def total(raw, tally: Tally, which: str, what: str):
    """``raw`` counted into the archive's ``tally`` (``expanded`` or ``text``), held to max-mb and max-ratio."""
    return io.BufferedReader(Capped(raw, tally, which, what, tally.cap, tally.limits.cap_name(tally.size), tally.limits), 1 << 16)


def member(raw, limits: Limits, what: str):
    """``raw``, one entry's bytes, held to max-member-mb."""
    return io.BufferedReader(Capped(raw, _Count(), "n", what, limits.max_member_bytes, "max-member-mb", limits), 1 << 16)


class _Lines(io.RawIOBase):
    """A stream of text stopped the moment one line (the bytes since the last newline) passes max-line-mb (Java: ``ArchiveCaps.lines``)."""

    def __init__(self, raw, what: str, limits: Limits):
        super().__init__()
        self.raw, self.what, self.limits, self.run = raw, what, limits, 0

    def readable(self) -> bool:
        return True

    def readinto(self, b) -> int:
        data = self.raw.read(len(b))
        n = len(data)
        b[:n] = data
        start = 0
        while start < n:
            nl = data.find(b"\n", start)
            self.run += (n if nl < 0 else nl) - start
            self.limits.check_line(self.what, self.run)
            if nl < 0:
                break
            self.run, start = 0, nl + 1
        return n

    def close(self):
        try:
            self.raw.close()
        finally:
            super().close()


def lines(raw, what: str, limits: Limits | None = None):
    """``raw``, text read line by line, each line held to max-line-mb."""
    return io.BufferedReader(_Lines(raw, what, limits or Limits.defaults()), 1 << 16)


def decompressed(raw, member_name: str):
    """A member's bytes decompressed by its name (``.gz``, ``.zst``), else as they are."""
    low = member_name.lower()
    if low.endswith(".gz"):
        return gzip.GzipFile(fileobj=raw, mode="rb")
    if low.endswith(".zst"):
        try:
            from compression import zstd              # Python 3.14
            return zstd.ZstdFile(raw)
        except ImportError:
            try:
                import zstandard                       # earlier Pythons: the zstandard package
            except ImportError:
                raise ArchiveError(f"{member_name}: a .zst member needs the zstandard package (pip install zstandard), "
                                   "or load it with the Java loader") from None
            return zstandard.ZstdDecompressor().stream_reader(raw, read_across_frames=True)
    return raw


def capped(raw, m: Member, tally: Tally):
    """A member's JSON Lines bytes held to the caps: the bytes it expands to, and apart the text of a compressed member; each to
    max-member-mb."""
    entry = member(total(raw, tally, "expanded", tally.archive_name), tally.limits, m.label)
    if not m.name.lower().endswith((".gz", ".zst")):
        return entry
    what = f"{m.label}'s JSON Lines"
    return member(total(decompressed(entry, m.name), tally, "text", what), tally.limits, what)


def expanded(raw, name: str, size: int, limits: Limits | None = None):
    """A file that is not an archive, its bytes decompressed by its name (``.gz``, ``.zst``) and held to the caps of an input of
    ``size`` bytes (negative: unknown) and to max-member-mb; a plain file as it is (Java: ``ArchiveCaps.expanded``)."""
    if not name.lower().endswith((".gz", ".zst")):
        return raw
    limits = limits or Limits.defaults()
    return member(total(decompressed(raw, name), Tally(name, limits, size), "text", name), limits, name)


def checked_zip(z: zipfile.ZipFile, name: str, size: int, limits: Limits | None = None) -> Tally:
    """Any zip a tool reads (a download of CSV or XML as well as a loader's JSON Lines), its listing held to the guards (absolute and
    ``..`` names, links, encrypted entries) and the caps (entries, each entry's and the total declared size); returns the tally its
    entries are read through (``zip_member``). ``size``: the zip's own size in bytes."""
    limits = limits or Limits.defaults()
    infos = z.infolist()
    limits.check_members(name, len(infos))
    for i in infos:
        safe_parts(i.filename)
        mode = (i.external_attr >> 16) & 0xF000
        if mode == 0xA000 or i.flag_bits & 1:
            raise ArchiveError(f"{name}: member '{i.filename}' is {'a link' if mode == 0xA000 else 'encrypted'} (unsafe; nothing was read)")
        limits.check_member(f"{name}!/{i.filename}", i.file_size)
    limits.check_total(name, sum(i.file_size for i in infos), size)
    return Tally(name, limits, size)


def zip_member(z: zipfile.ZipFile, entry: str, tally: Tally):
    """One entry of a zip ``checked_zip`` passed, its bytes held to the caps as they are read."""
    return member(total(z.open(entry), tally, "expanded", tally.archive_name), tally.limits, f"{tally.archive_name}!/{entry}")


class Archive:
    """An archive open for reading its members in turn (one handle, so a .tar.gz is not decompressed once per member)."""

    def __init__(self, plan_: Plan, limits: Limits | None = None):
        self.plan = plan_
        self.tally = Tally(plan_.archive_name, limits or Limits.defaults(), plan_.size)
        self._z = self._t = self._outer = None

    def __enter__(self):
        if self.plan.kind == "zip":
            self._z = zipfile.ZipFile(self.plan.archive)
        else:
            self._t, self._outer = open_tar(self.plan.archive, self.plan.kind, self.tally.limits, self.plan.size)
        return self

    def __exit__(self, *exc):
        (self._z or self._t).close()
        if self._outer:
            self._outer.close()

    def open(self, m: Member):
        """The member's bytes as JSON Lines (decompressed when it is .gz or .zst), held to the caps."""
        try:
            raw = self._z.open(m.raw) if self._z else self._t.extractfile(m.raw)
        except (KeyError, RuntimeError, NotImplementedError) as e:
            raise ArchiveError(f"{m.label}: cannot be read ({e})") from None
        return capped(raw, m, m.tally or self.tally)

    def lines(self, m: Member) -> Iterator[str]:
        """The member's lines as text (UTF-8, a byte-order mark dropped), newline kept off."""
        with io.TextIOWrapper(lines(self.open(m), m.label, self.tally.limits), encoding="utf-8-sig", newline="") as fh:
            for line in fh:
                yield line.rstrip("\r\n")


def read_lines(plan_: Plan, limits: Limits | None = None) -> Iterator[tuple[str, Member, int, str]]:
    """Every line of every dataset, datasets by name and members in name order: (dataset, member, line number, text)."""
    with Archive(plan_, limits) as a:
        for d in sorted(plan_.datasets):
            for m in plan_.datasets[d]:
                for n, line in enumerate(a.lines(m), 1):
                    yield d, m, n, line


def row_counts(plan_: Plan, limits: Limits | None = None) -> dict[str, int]:
    """Non-blank lines per dataset (what a loader reads as rows)."""
    out = {d: 0 for d in plan_.datasets}
    for d, _m, _n, line in read_lines(plan_, limits):
        if line.strip():
            out[d] += 1
    return out
