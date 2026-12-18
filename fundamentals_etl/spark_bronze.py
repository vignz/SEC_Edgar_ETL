"""Spark-native bronze ingestion.

The Python parsers in :mod:`fundamentals_etl.bronze` stream every SEC archive
through a single process. That is the bronze bottleneck (~2-7k rows/s). This
module keeps the same explicit output schemas and parity rules, but:

1. extracts the ZIP members once into a staging directory (idempotent, keyed
   on the archive's size + mtime);
2. lets Spark read and explode companyfacts/submissions JSON and TSV members
   in parallel across executors;
3. writes each bronze table once instead of once per 50k-row batch.

pyspark is imported lazily so the module (and its helpers) stay importable
without Spark for unit tests.
"""

from __future__ import annotations

import json
import os
import shutil
import tempfile
import zipfile
from contextlib import contextmanager
from datetime import date
from pathlib import Path
from typing import Dict, Iterable, Optional, Tuple

from . import bronze
from .config import SETTINGS
from .schemas import to_spark_schema


# ---------------------------------------------------------------------------
# Archive extraction
# ---------------------------------------------------------------------------

def _archive_stamp(path: Path) -> Dict[str, int]:
    stat = path.stat()
    return {"size": stat.st_size, "mtime_ns": stat.st_mtime_ns}


def _one_line_json(raw: bytes) -> Optional[bytes]:
    """Return one NDJSON line for a ZIP member, or None if it is unusable.

    SEC bulk members are normally minified single-line objects. Fast path:
    strip a UTF-8 BOM and return the stripped bytes directly, avoiding a
    decode+re-encode round trip per member (the dominant CPU cost across
    hundreds of thousands of members). Pretty-printed members are parsed and
    re-serialized; the repack reports how many needed that. Output is identical
    to the previous decode/strip/re-encode implementation.
    """
    if raw.startswith(b"\xef\xbb\xbf"):  # UTF-8 BOM (utf-8-sig)
        raw = raw[3:]
    if b"\n" not in raw and b"\r" not in raw:
        stripped = raw.strip()
        if not stripped:
            return None
        try:
            stripped.decode("utf-8")  # validate; skip invalid (matches old behavior)
        except UnicodeDecodeError:
            return None
        return stripped
    try:
        text = raw.decode("utf-8").strip()
    except UnicodeDecodeError:
        return None
    if not text:
        return None
    try:
        return json.dumps(json.loads(text), separators=(",", ":")).encode("utf-8")
    except json.JSONDecodeError:
        return None


@contextmanager
def _readable_zip(zip_path: Path):
    """Yield a path to read the ZIP from.

    A ZIP on a UC Volume / DBFS is copied to driver-local disk first: hundreds
    of thousands of random member reads over FUSE are far slower than local
    random reads. Best-effort — on any OSError (e.g. disk space) it falls back
    to reading the original path, so behavior is never worse than before. The
    member bytes are identical either way; only read latency changes.
    """
    s = str(zip_path)
    tmp = None
    if s.startswith("/Volumes/") or s.startswith("/dbfs/"):
        try:
            fd, tmp = tempfile.mkstemp(suffix=".zip", prefix="repack_")
            os.close(fd)
            shutil.copyfile(zip_path, tmp)
        except OSError:
            if tmp:
                try:
                    os.unlink(tmp)
                except OSError:
                    pass
            tmp = None
    try:
        yield Path(tmp) if tmp else zip_path
    finally:
        if tmp:
            try:
                os.unlink(tmp)
            except OSError:
                pass


def repack_zip(zip_path: Path, dest: Path, *, parts: int = 128,
               limit: Optional[int] = None, force: bool = False,
               max_workers: Optional[int] = None) -> Path:
    """Stream ZIP members into a bounded set of NDJSON part files.

    Spark cannot read ZIPs, and extracting one file per member is
    pathological for the submissions archive (hundreds of thousands of
    members). A single streaming pass writes ``parts`` splittable NDJSON
    files instead. The marker records archive size/mtime, part count and
    member limit, so an unchanged archive is not repacked.
    """
    stamp = {**_archive_stamp(zip_path), "parts": parts, "limit": limit}
    marker = dest / ".repack.json"
    if not force and marker.exists():
        try:
            if json.loads(marker.read_text(encoding="utf-8")) == stamp:
                return dest
        except (OSError, ValueError):
            pass

    shutil.rmtree(dest, ignore_errors=True)
    dest.mkdir(parents=True, exist_ok=True)
    n_parts = max(1, parts)

    # Read from driver-local disk when the ZIP is on a Volume/DBFS (fast random
    # member reads vs FUSE). Output bytes are identical; only latency changes.
    with _readable_zip(zip_path) as src:
        if limit is not None:
            # Smoke-test path: preserve the exact original semantics (limit counts
            # USABLE members in archive order). Sequential, bounded, deterministic.
            handles = [(dest / f"part-{index:04d}.ndjson").open("wb")
                       for index in range(n_parts)]
            written = reserialized = 0
            try:
                with zipfile.ZipFile(src) as zf:
                    for info in zf.infolist():
                        if info.is_dir():
                            continue
                        if not info.filename.lower().endswith(".json"):
                            continue
                        if written >= limit:
                            break
                        raw = zf.read(info)
                        line = _one_line_json(raw)
                        if line is None:
                            continue
                        handles[written % n_parts].write(line + b"\n")
                        written += 1
                        stripped = raw.strip()
                        if b"\n" in stripped or b"\r" in stripped:
                            reserialized += 1
            finally:
                for handle in handles:
                    handle.close()
        else:
            # Production path: parallel member decompression (plan 1.3 / M1). zlib
            # releases the GIL, so threads give a real speedup. Each worker owns one
            # part file and its own ZipFile handle (zipfile is not thread-safe on a
            # shared handle). Member bytes are identical to the sequential pass;
            # only the part-file distribution changes (bronze has no row-order
            # contract; silver sorts explicitly).
            with zipfile.ZipFile(src) as zf:
                infos = [i for i in zf.infolist()
                         if not i.is_dir() and i.filename.lower().endswith(".json")]
            assignments: list = [[] for _ in range(n_parts)]
            for idx, info in enumerate(infos):
                assignments[idx % n_parts].append(info.filename)

            workers = max_workers or min(n_parts, (os.cpu_count() or 4) * 2, 32)

            def write_part(part_index: int):
                written = reserialized = 0
                out_path = dest / f"part-{part_index:04d}.ndjson"
                with zipfile.ZipFile(src) as zf, out_path.open("wb") as out:
                    for name in assignments[part_index]:
                        raw = zf.read(name)
                        line = _one_line_json(raw)
                        if line is None:
                            continue
                        out.write(line + b"\n")
                        written += 1
                        stripped = raw.strip()
                        if b"\n" in stripped or b"\r" in stripped:
                            reserialized += 1
                return written, reserialized

            from concurrent.futures import ThreadPoolExecutor

            with ThreadPoolExecutor(max_workers=workers) as ex:
                results = list(ex.map(write_part, range(n_parts)))
            written = sum(r[0] for r in results)
            reserialized = sum(r[1] for r in results)

        marker.write_text(json.dumps(stamp), encoding="utf-8")
        print(f"repack {zip_path.name}: {written} members, "
              f"{reserialized} reserialized, {n_parts} parts")
        return dest


def extract_zip(zip_path: Path, dest: Path, *, force: bool = False,
                limit: Optional[int] = None) -> Path:
    """Extract ``zip_path`` into ``dest`` once per archive version.

    Conditional GETs leave unchanged archives untouched, so the archive's
    size + mtime identify the version. A hidden marker records it; when it
    matches, extraction is skipped. Extraction is redone from scratch when
    the archive changes or ``force`` is set. ``limit`` caps the number of
    members (smoke tests) and is part of the marker so a later full run
    re-extracts everything.
    """
    stamp = {**_archive_stamp(zip_path), "limit": limit}
    marker = dest / ".source.json"
    if not force and marker.exists():
        try:
            if json.loads(marker.read_text(encoding="utf-8")) == stamp:
                return dest
        except (OSError, ValueError):
            pass

    shutil.rmtree(dest, ignore_errors=True)
    dest.mkdir(parents=True, exist_ok=True)
    root = dest.resolve()

    extracted = 0
    with zipfile.ZipFile(zip_path) as zf:
        for info in zf.infolist():
            if info.is_dir():
                continue
            if limit is not None and extracted >= limit:
                break
            target = (dest / info.filename).resolve()
            if not target.is_relative_to(root):
                continue  # zip-slip guard
            target.parent.mkdir(parents=True, exist_ok=True)
            with zf.open(info) as src, target.open("wb") as out:
                shutil.copyfileobj(src, out, length=1024 * 1024)
            extracted += 1

    marker.write_text(json.dumps(stamp), encoding="utf-8")
    return dest


# ---------------------------------------------------------------------------
# Input schemas (SEC JSON shapes, not the flat bronze output)
# ---------------------------------------------------------------------------

def _companyfacts_schema():
    from pyspark.sql import types as T

    entry = T.StructType([
        T.StructField("start", T.StringType()),
        T.StructField("end", T.StringType()),
        T.StructField("val", T.DoubleType()),
        T.StructField("accn", T.StringType()),
        T.StructField("fy", T.IntegerType()),
        T.StructField("fp", T.StringType()),
        T.StructField("form", T.StringType()),
        T.StructField("filed", T.StringType()),
        T.StructField("frame", T.StringType()),
        T.StructField("decimals", T.IntegerType()),
    ])
    # facts[taxonomy][tag] is an object {label, description, units}; only
    # units is needed, and it maps unit -> [entries].
    tag_data = T.StructType([
        T.StructField("units", T.MapType(T.StringType(), T.ArrayType(entry))),
    ])
    return T.StructType([
        T.StructField("cik", T.LongType()),
        T.StructField("facts", T.MapType(
            T.StringType(),
            T.MapType(T.StringType(), tag_data),
        )),
    ])


def _submissions_schema():
    from pyspark.sql import types as T

    recent = T.StructType([
        T.StructField("accessionNumber", T.ArrayType(T.StringType())),
        T.StructField("filingDate", T.ArrayType(T.StringType())),
        T.StructField("reportDate", T.ArrayType(T.StringType())),
        T.StructField("form", T.ArrayType(T.StringType())),
        T.StructField("primaryDocument", T.ArrayType(T.StringType())),
        T.StructField("isXBRL", T.ArrayType(T.IntegerType())),
    ])
    files = T.ArrayType(T.StructType([
        T.StructField("name", T.StringType()),
        T.StructField("filingDate", T.StringType()),
        T.StructField("accessionNumber", T.StringType()),
        T.StructField("form", T.StringType()),
        T.StructField("reportDate", T.StringType()),
        T.StructField("acceptanceDateTime", T.StringType()),
        T.StructField("act", T.StringType()),
        T.StructField("size", T.LongType()),
        T.StructField("isXBRL", T.IntegerType()),
        T.StructField("isInlineXBRL", T.IntegerType()),
        T.StructField("primaryDocument", T.StringType()),
        T.StructField("primaryDocDescription", T.StringType()),
    ]))
    return T.StructType([
        # submissions JSON carries cik as a zero-padded string; a LongType
        # field would read it as null, so parse the string explicitly.
        T.StructField("cik", T.StringType()),
        T.StructField("name", T.StringType()),
        T.StructField("entityName", T.StringType()),
        T.StructField("sic", T.StringType()),
        T.StructField("sicDescription", T.StringType()),
        T.StructField("fiscalYearEnd", T.StringType()),
        T.StructField("fye", T.StringType()),
        T.StructField("tickers", T.ArrayType(T.StringType())),
        T.StructField("exchanges", T.ArrayType(T.StringType())),
        T.StructField("filings", T.StructType([
            T.StructField("recent", recent),
            T.StructField("files", files),
        ])),
    ])


# ---------------------------------------------------------------------------
# Parity-preserving casts
# ---------------------------------------------------------------------------

def _try_date(name: str, fmt: Optional[str] = None):
    from pyspark.sql import functions as F

    # Pass the format as a literal column, NOT embedded in a SQL string: a
    # pattern like yyyy-MM-dd'T'HH:mm:ss.SSS contains single quotes that would
    # break F.expr("...'{fmt}'") (PARSE_SYNTAX_ERROR at 'T').
    col = F.col(name)
    return F.try_to_date(col) if fmt is None else F.try_to_date(col, F.lit(fmt))


def _try_timestamp(name: str, fmt: Optional[str] = None):
    from pyspark.sql import functions as F

    col = F.col(name)
    return F.try_to_timestamp(col) if fmt is None else F.try_to_timestamp(col, F.lit(fmt))


def _cik_from_path():
    """CIK from a ``CIK##########.json`` member path, tolerant of bad names."""
    from pyspark.sql import functions as F

    return F.expr(
        r"try_cast(regexp_extract(_metadata.file_path, 'CIK([0-9]+)', 1) as long)"
    )


def _safe_date(expr: str):
    """``try_to_date`` over an arbitrary SQL column expression."""
    from pyspark.sql import functions as F

    return F.expr(f"try_to_date({expr})")


def _try_cast(name: str, dtype: str):
    """SQL ``try_cast``; PySpark has no ``functions.try_cast`` here."""
    from pyspark.sql import functions as F

    return F.expr(f"try_cast(`{name}` as {dtype})")


_PRUNE_KINDS = {"date", "timestamp", "long", "integer"}


def _can_prune_cast(src_type_name: Optional[str], target_type_name: str) -> bool:
    """True when the read schema already produced the target type, so the
    parity converter is an idempotent no-op (plan 1.2 / M2).

    Only date/timestamp/long/integer are pruned: strings must keep trim +
    empty->null, doubles must keep the isnan guard. For companyfacts the
    explicit read schema already parsed dates (try_to_date) and typed
    cik/decimals/fy; re-running the 6-way date coalesce / long->double->long
    round-trip on them is provably identical (CIK < 2^53) but wastes CPU.
    """
    return (src_type_name is not None
            and src_type_name == target_type_name
            and target_type_name in _PRUNE_KINDS)


def _convert_col(name: str, dtype, src_dtype=None):
    """Cast ``name`` to ``dtype`` with the Python converters' null rules."""
    from pyspark.sql import functions as F

    kind = dtype.typeName()
    if src_dtype is not None and _can_prune_cast(src_dtype.typeName(), kind):
        return F.col(name)
    col = F.col(name)

    if kind == "string":
        value = F.trim(col.cast("string"))
        return F.when(value == "", F.lit(None).cast("string")).otherwise(value)

    if kind in ("long", "integer"):
        value = _try_cast(name, "double")
        return F.when(value.isNull(), F.lit(None).cast(dtype)).otherwise(
            value.cast(dtype)
        )

    if kind == "double":
        value = _try_cast(name, "double")
        return F.when(F.isnan(value), F.lit(None).cast("double")).otherwise(value)

    if kind == "date":
        return F.coalesce(
            _try_date(name, "yyyyMMdd"),
            _try_date(name, "yyyy-MM-dd"),
            _try_date(name, "dd-MMM-yyyy"),
            _try_date(name, "dd-MMMM-yyyy"),
            _try_date(name, "dd-MM-yyyy"),
            _try_date(name),
        )

    if kind == "timestamp":
        return F.coalesce(
            _try_timestamp(name),
            _try_timestamp(name, "yyyy-MM-dd'T'HH:mm:ss.SSS"),
            _try_timestamp(name, "yyyy-MM-dd'T'HH:mm:ss"),
            _try_timestamp(name, "yyyy-MM-dd HH:mm:ss.SSS"),
            _try_timestamp(name, "yyyy-MM-dd HH:mm:ss"),
            _try_timestamp(name, "yyyyMMddHHmmss"),
        )

    if kind == "boolean":
        value = F.lower(F.trim(col.cast("string")))
        return (
            F.when(value.isin("1", "true", "y", "yes"), F.lit(True))
            .when(value.isin("0", "false", "n", "no"), F.lit(False))
            .otherwise(_try_cast(name, "boolean"))
        )

    return col.cast(dtype)


def _to_bronze(df, table: str):
    """Select the exact bronze columns in DDL order with explicit casts.

    Passes each input column's dtype so already-typed columns (the companyfacts/
    submissions read schema, or a second pass over TSV-converted columns) skip
    redundant idempotent conversions (plan 1.2).
    """
    from pyspark.sql import functions as F

    fields = to_spark_schema(table).fields
    src_types = {f.name: f.dataType for f in df.schema.fields}
    return df.select(*[
        _convert_col(field.name, field.dataType, src_types.get(field.name)).alias(field.name)
        for field in fields
    ])


# ---------------------------------------------------------------------------
# Writers
# ---------------------------------------------------------------------------

def _rows_written(spark, table: str) -> int:
    try:
        row = spark.sql(f"DESCRIBE HISTORY {table} LIMIT 1").collect()[0]
        metrics = row["operationMetrics"] or {}
        return int(metrics.get("numOutputRows") or 0)
    except Exception:
        return 0


def _write(spark, table: str, df, mode: str) -> int:
    delta_table, _ = bronze.resolve_bronze_table(table)
    # optimizeWrite balances file sizes on every append (complements liquid
    # clustering by cik; avoids the skewed form-keyed write + small files).
    (_to_bronze(df, table).write
     .option("optimizeWrite", "true")
     .mode(mode).saveAsTable(delta_table))
    return _rows_written(spark, delta_table)


# ---------------------------------------------------------------------------
# Source builders
# ---------------------------------------------------------------------------

def _companyfacts(spark, raw_dir: Path, staging: Path, manifest_id: str,
                  cutoff: Optional[date], mode: str,
                  limit_files: Optional[int] = None,
                  repack_parts: int = 128,
                  marker_dir: Optional[Path] = None, gate: Optional[Dict] = None) -> int:
    from pyspark.sql import functions as F

    zip_path = raw_dir / "companyfacts.zip"
    if not zip_path.exists():
        return 0
    g = {**(gate or {}), "source": "companyfacts"}
    if marker_dir is not None and bronze.already_parsed(marker_dir, zip_path, **g):
        return 0
    parts_dir = repack_zip(zip_path, staging / "companyfacts_ndjson",
                           parts=repack_parts, limit=limit_files)

    raw = spark.read.schema(_companyfacts_schema()).json(str(parts_dir))
    # input_file_name() is not supported in Unity Catalog; use _metadata.
    file_name = F.regexp_extract(F.col("_metadata.file_path"), r"([^/]+)$", 1)
    cik = F.coalesce(F.col("cik"), _cik_from_path())

    df = raw.select(cik.alias("cik"), file_name.alias("source_file"),
                    F.explode("facts").alias("taxonomy", "tags"))
    df = df.select("cik", "source_file", "taxonomy",
                   F.explode("tags").alias("tag", "tag_data"))
    df = df.select("cik", "source_file", "taxonomy", "tag",
                   F.explode("tag_data.units").alias("unit", "entries"))
    df = df.select("cik", "source_file", "taxonomy", "tag", "unit",
                   F.explode("entries").alias("entry"))
    df = df.select(
        "cik", "taxonomy", "tag", "unit",
        _safe_date("entry.start").alias("start_date"),
        _safe_date("entry.`end`").alias("end_date"),
        F.col("entry.val").cast("double").alias("val"),
        F.col("entry.decimals").cast("int").alias("decimals"),
        F.col("entry.accn").alias("accn"),
        F.col("entry.fy").cast("int").alias("fy"),
        F.col("entry.fp").alias("fp"),
        F.col("entry.form").alias("form"),
        _safe_date("entry.filed").alias("filed"),
        F.col("entry.frame").alias("frame"),
        "source_file",
    )
    df = df.filter(F.col("cik").isNotNull()
                   & F.col("end_date").isNotNull()
                   & F.col("val").isNotNull())
    if cutoff is not None:
        df = df.filter(F.col("end_date") >= F.lit(cutoff))
    df = df.withColumn("manifest_id", F.lit(manifest_id))
    rows = _write(spark, "bronze.cf_fact", df, mode)
    if marker_dir is not None:
        bronze.mark_parsed(marker_dir, zip_path, rows, **g)
    return rows


def _submissions(spark, raw_dir: Path, staging: Path, manifest_id: str,
                 cutoff: Optional[date], mode: str,
                 limit_files: Optional[int] = None,
                 repack_parts: int = 128,
                 marker_dir: Optional[Path] = None, gate: Optional[Dict] = None) -> int:
    from pyspark.sql import functions as F

    zip_path = raw_dir / "submissions.zip"
    if not zip_path.exists():
        return 0
    g = {**(gate or {}), "source": "submissions"}
    if marker_dir is not None and bronze.already_parsed(marker_dir, zip_path, **g):
        return 0
    parts_dir = repack_zip(zip_path, staging / "submissions_ndjson",
                           parts=repack_parts, limit=limit_files)

    raw = spark.read.schema(_submissions_schema()).json(str(parts_dir))
    file_name = F.regexp_extract(F.col("_metadata.file_path"), r"([^/]+)$", 1)
    # Repacked parts have no CIK in the file name, so the JSON value is the
    # only source; keep the path fallback for extracted/legacy layouts.
    cik = F.coalesce(_try_cast("cik", "long"), _cik_from_path())
    raw = raw.withColumn("cik", cik).filter(F.col("cik").isNotNull())

    # One metadata row per CIK. filings_json keeps the archive's filings
    # struct (recent + files); bronze.filing below applies the date cutoff.
    subs = raw.select(
        "cik",
        F.coalesce(F.col("name"), F.col("entityName")).alias("name"),
        _try_cast("sic", "int").alias("sic"),
        F.coalesce(F.col("fiscalYearEnd"), F.col("fye")).alias("fye"),
        F.col("tickers").alias("tickers"),
        F.col("exchanges").alias("exchanges"),
        F.to_json(F.col("filings")).alias("filings_json"),
        F.lit(manifest_id).alias("manifest_id"),
        F.col("sicDescription").alias("sic_description"),
    )
    total = _write(spark, "bronze.submissions", subs, mode)

    recent = F.col("filings.recent")
    entries = F.arrays_zip(
        recent.getField("accessionNumber"),
        recent.getField("filingDate"),
        recent.getField("reportDate"),
        recent.getField("form"),
        recent.getField("primaryDocument"),
        recent.getField("isXBRL"),
    )
    filings = raw.select("cik", F.explode(entries).alias("entry"))
    filings = filings.select(
        "cik",
        F.col("entry.accessionNumber").alias("accession"),
        F.col("entry.form").alias("form"),
        _safe_date("entry.filingDate").alias("filing_date"),
        _safe_date("entry.reportDate").alias("report_date"),
        F.col("entry.primaryDocument").alias("primary_document"),
        F.col("entry.isXBRL").cast("boolean").alias("is_xbrl"),
    )
    if cutoff is not None:
        filings = filings.filter(F.col("filing_date").isNull()
                                 | (F.col("filing_date") >= F.lit(cutoff)))
    filings = filings.withColumn("manifest_id", F.lit(manifest_id))
    total += _write(spark, "bronze.filing", filings, mode)
    if marker_dir is not None:
        bronze.mark_parsed(marker_dir, zip_path, total, **g)
    return total


def _company_tickers(spark, raw_dir: Path, manifest_id: str) -> int:
    """Parse the weekly ticker <-> CIK index into ref.company_ticker.

    A snapshot, not append-only bronze: overwrite so the mapping stays current.
    """
    path = raw_dir / "company_tickers_exchange.json"
    if not path.exists():
        return 0
    rows = bronze.parse_company_tickers(path, manifest_id)
    if not rows:
        return 0
    spark.createDataFrame(
        rows, schema=to_spark_schema("ref.company_ticker")
    ).write.mode("overwrite").saveAsTable(f"{SETTINGS.ref}.company_ticker")
    return len(rows)


def _tsv_source(spark, raw_dir: Path, source: str, staging: Path,
                manifest_id: str, cutoff: Optional[date], mode: str,
                mapping: Dict[str, str],
                marker_dir: Optional[Path] = None, gate: Optional[Dict] = None) -> int:
    """Read every matching SEC data-set ZIP (history seeds included)."""
    zips = []
    for candidate in sorted(raw_dir.glob("*.zip")):
        name = candidate.name.lower()
        matches = (
            (source == "f13" and name.endswith("_form13f.zip"))
            or (source == "insider" and name.endswith("_form345.zip"))
            or (source == "fsnds" and "notes" in name)
            or (source == "fsds" and bronze.is_fsds_name(name))
        )
        if matches:
            zips.append(candidate)
    if not zips:
        return 0

    from pyspark.sql import functions as F

    total = 0
    g = {**(gate or {}), "source": source}
    for zip_path in zips:
        if marker_dir is not None and bronze.already_parsed(marker_dir, zip_path, **g):
            continue
        # One staging directory per archive; stems are unique (2026q3,
        # 2026_11_notes, <range>_form13f, ...).
        dest = extract_zip(zip_path, staging / source / zip_path.stem)
        zip_rows = 0
        for table, member in mapping.items():
            member_path = dest / member
            if not member_path.exists():
                continue
            df = _read_tsv(spark, member_path, table)
            fields = to_spark_schema(table).fields
            source_map = (bronze._INSIDER_MAPS.get(table)
                          or bronze._F13_MAPS.get(table))
            exprs = []
            for field in fields:
                if field.name == "manifest_id":
                    exprs.append(F.lit(manifest_id).alias("manifest_id"))
                    continue
                source_name = (source_map or {}).get(field.name, field.name)
                if source_name not in df.columns:
                    exprs.append(F.lit(None).cast(field.dataType)
                                 .alias(field.name))
                else:
                    exprs.append(_convert_col(source_name, field.dataType)
                                 .alias(field.name))
            df = df.select(*exprs)
            date_col = bronze._DATE_COLUMNS.get(table)
            if cutoff is not None and date_col:
                df = df.filter(F.col(date_col).isNull()
                               | (F.col(date_col) >= F.lit(cutoff)))
            zip_rows += _write(spark, table, df, mode)
        total += zip_rows
        if marker_dir is not None:
            bronze.mark_parsed(marker_dir, zip_path, zip_rows, **g)
    return total


def _read_tsv(spark, path: Path, table: str):
    """Read a SEC TSV member as strings, keeping the header as column names."""
    from pyspark.sql import functions as F

    # Only the FSNDS text table needs multiLine. Enabling it on num.txt
    # (875 MB) or INFOTABLE.tsv (396 MB) prevents Spark from splitting the
    # file across tasks, which is a major throughput loss.
    multi_line = table == "bronze.fsnds_txt"
    reader = (
        spark.read
        .option("sep", "\t")
        .option("header", True)
        .option("inferSchema", False)
        .option("multiLine", multi_line)
        .option("quote", '"')
        # Python's csv module does not treat backslashes as escapes; use a
        # control character that cannot occur in the data instead of "\\".
        .option("escape", "\u001f")
        .option("encoding", "UTF-8")
        .csv(str(path))
    )
    return reader.toDF(*[c.replace("﻿", "").strip() for c in reader.columns])


# ---------------------------------------------------------------------------
# Entry point
# ---------------------------------------------------------------------------

def run(spark, *, raw_dir: Path, source: str, manifest_id: str,
        cutoff: Optional[date], staging_dir: Optional[Path] = None,
        mode: str = "append", limit_files: Optional[int] = None,
        repack_parts: int = 128, marker_dir: Optional[Path] = None,
        gate_params: Optional[Dict] = None) -> int:
    """Parse any subset of the raw archives into bronze using Spark.

    marker_dir/gate_params enable the idempotency gate (plan 1.4): an unchanged
    archive already parsed with identical parameters is skipped, so a second
    run writes 0 rows.
    """
    staging = Path(staging_dir) if staging_dir else Path(raw_dir) / "_extracted"
    markers = Path(marker_dir) if marker_dir else staging / ".parse_markers"
    gate = dict(gate_params or {})
    gate.setdefault("engine", "spark")
    gate.setdefault("mode", mode)
    gate.setdefault("manifest_id", manifest_id)
    gate.setdefault("limit_files", limit_files)
    gate.setdefault("repack_parts", repack_parts)
    # NOTE: the rolling cutoff/--years is intentionally not part of the gate
    # (append-only bronze; see _bronze). limit_files/repack_parts are structural
    # smoke-test params, so changing them legitimately forces a re-parse.
    total = 0
    if source in ("all", "tickers"):
        total += _company_tickers(spark, Path(raw_dir), manifest_id)
    if source in ("all", "companyfacts"):
        total += _companyfacts(spark, Path(raw_dir), staging, manifest_id,
                               cutoff, mode, limit_files, repack_parts,
                               marker_dir=markers, gate=gate)
    if source in ("all", "submissions"):
        total += _submissions(spark, Path(raw_dir), staging, manifest_id,
                              cutoff, mode, limit_files, repack_parts,
                              marker_dir=markers, gate=gate)
    for name, mapping in (
        ("fsds", bronze._FSDS_TABLES),
        ("fsnds", bronze._FSNDS_TABLES),
        ("insider", bronze._INSIDER_TABLES),
        ("f13", bronze._F13_TABLES),
    ):
        if source in ("all", name):
            total += _tsv_source(spark, Path(raw_dir), name, staging,
                                 manifest_id, cutoff, mode, mapping,
                                 marker_dir=markers, gate=gate)
    return total