import json
import zipfile

from fundamentals_etl import spark_bronze


def _make_zip(path, files):
    with zipfile.ZipFile(path, "w") as zf:
        for name, data in files.items():
            zf.writestr(name, data)
    return path


def test_extract_zip_writes_members_and_marker(tmp_path):
    zip_path = _make_zip(tmp_path / "a.zip", {
        "x/one.txt": "one",
        "two.txt": "two",
    })
    dest = tmp_path / "out"

    spark_bronze.extract_zip(zip_path, dest)

    assert (dest / "x" / "one.txt").read_text() == "one"
    assert (dest / "two.txt").read_text() == "two"
    assert (dest / ".source.json").exists()


def test_extract_zip_skips_unchanged_archive(tmp_path):
    zip_path = _make_zip(tmp_path / "a.zip", {"two.txt": "two"})
    dest = tmp_path / "out"
    spark_bronze.extract_zip(zip_path, dest)

    # Simulate a local edit: an unchanged archive must not overwrite it.
    (dest / "two.txt").write_text("edited")
    spark_bronze.extract_zip(zip_path, dest)
    assert (dest / "two.txt").read_text() == "edited"


def test_extract_zip_reextracts_changed_archive(tmp_path):
    zip_path = _make_zip(tmp_path / "a.zip", {"two.txt": "two"})
    dest = tmp_path / "out"
    spark_bronze.extract_zip(zip_path, dest)

    _make_zip(zip_path, {"two.txt": "two-version-2"})
    spark_bronze.extract_zip(zip_path, dest)
    assert (dest / "two.txt").read_text() == "two-version-2"


def test_extract_zip_rejects_path_traversal(tmp_path):
    zip_path = _make_zip(tmp_path / "a.zip", {"../escape.txt": "no"})
    dest = tmp_path / "out"

    spark_bronze.extract_zip(zip_path, dest)

    assert not (tmp_path / "escape.txt").exists()


def _repacked(paths):
    rows = []
    for path in paths:
        for line in path.read_text(encoding="utf-8").splitlines():
            if line.strip():
                rows.append(json.loads(line))
    return rows


def test_repack_zip_writes_ndjson_parts(tmp_path):
    zip_path = _make_zip(tmp_path / "cf.zip", {
        "a.json": '{"cik": 1, "facts": {}}',
        "b.json": '{"cik": 2, "facts": {}}\n',
    })
    dest = tmp_path / "parts"

    spark_bronze.repack_zip(zip_path, dest, parts=4)

    rows = _repacked(sorted(dest.glob("part-*.ndjson")))
    assert sorted(row["cik"] for row in rows) == [1, 2]
    assert (dest / ".repack.json").exists()


def test_repack_zip_reserializes_multiline_members(tmp_path):
    pretty = json.dumps({"cik": 7, "facts": {}}, indent=2)
    zip_path = _make_zip(tmp_path / "cf.zip", {"a.json": pretty})
    dest = tmp_path / "parts"

    spark_bronze.repack_zip(zip_path, dest, parts=2)

    rows = _repacked(sorted(dest.glob("part-*.ndjson")))
    assert rows == [{"cik": 7, "facts": {}}]


def test_repack_zip_limit_and_marker(tmp_path):
    members = {f"{index}.json": json.dumps({"cik": index}) for index in range(6)}
    zip_path = _make_zip(tmp_path / "cf.zip", members)
    dest = tmp_path / "parts"

    spark_bronze.repack_zip(zip_path, dest, parts=2, limit=3)
    assert len(_repacked(sorted(dest.glob("part-*.ndjson")))) == 3

    # Unchanged archive + same limit: parts are not rebuilt.
    (dest / "part-0000.ndjson").write_text('{"cik": 99}\n', encoding="utf-8")
    spark_bronze.repack_zip(zip_path, dest, parts=2, limit=3)
    assert {"cik": 99} in _repacked(sorted(dest.glob("part-*.ndjson")))

    # A different limit changes the marker and forces a rebuild.
    spark_bronze.repack_zip(zip_path, dest, parts=2, limit=6)
    assert len(_repacked(sorted(dest.glob("part-*.ndjson")))) == 6