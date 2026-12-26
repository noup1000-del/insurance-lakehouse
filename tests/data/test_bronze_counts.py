"""Every landing file must be in bronze completely, and only once.

Place in the flow: compares landing with bronze (ADR 0002).

Steps:
1. Count the lines of every landing file, minus the header of a CSV file.
2. Count the rows per file in bronze.
3. Compare per file.

Exam: Data Transformation, Cleansing, and Quality (reconciliation).
"""

import pytest

from common.reconciliation import count_differences

# Marks all tests in this file as data tests, which a plain `pytest` skips.
pytestmark = pytest.mark.data


# Proves that Auto Loader loaded each file exactly once. A missing file, a file loaded twice (for
# example after renaming a flow) and lost rows all give a difference.
def test_bronze_has_every_row_of_every_landing_file(spark, bundle_vars, request):
    v = bundle_vars
    first = request.config.getoption("--from-date")
    last = request.config.getoption("--to-date")

    def in_range(path):
        return first <= path.split("ingest_date=")[1][:10] <= last

    # Count plain lines, so the source side does not depend on how bronze parses the files.
    lines = (
        # recursiveFileLookup reads all subfolders and switches off partition discovery, so that the
        # ingest_date folders do not become a column.
        spark.read.option("recursiveFileLookup", True)
        .text(f"/Volumes/{v['catalog']}/{v['landing_schema']}/{v['landing_volume']}")
        .groupBy("_metadata.file_path")
        .count()
        .collect()
    )
    source = {
        # Batch reads give dbfs:/Volumes/..., Auto Loader gives /Volumes/...
        path.removeprefix("dbfs:"): count - path.endswith(".csv")  # minus the header line
        for path, count in lines
        if in_range(path)
    }
    table = spark.table(f"{v['catalog']}.{v['bronze_schema']}.raw_events")
    bronze = {
        path: count
        for path, count in table.groupBy("_file_path").count().collect()
        if in_range(path)
    }

    assert source, "no landing files in this date range"
    differences = count_differences(source, bronze)
    assert not differences, "\n".join(differences[:20])
    print(f"{len(source)} files, {sum(source.values())} rows match")
