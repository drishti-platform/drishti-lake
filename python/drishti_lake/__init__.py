# Copyright (c) 2026 Ashutosh Sinha <ajsinha@gmail.com>. All rights reserved.
# Drishti Lake. Proprietary: see the LICENSE file at the root of this repository.
"""Drishti Lake's Python path (LK-7): the Java loader's rules, configuration and summary, writing Delta tables through delta-rs (Polars
when installed). Modules: ``filedate`` (names, dates, the business today), ``rowrule`` (one line to one row), ``inputs`` (files and
archives), ``config`` (the loader's configuration file), ``delta`` (the writer), ``load`` (the load: ``python -m drishti_lake load``),
``contracts`` (data contracts: schema, reader, checks, pages), ``source`` (the one source API for Python: tables, columns, vectors,
scans as the caller, over Flight or a mapped file; ``_flight`` is its only wire)."""

__version__ = "0.11.0"
