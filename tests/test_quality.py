from quality.validation import (
    build_report,
    check_accepted_values,
    check_min_rows,
    check_not_null,
    check_range,
    check_unique,
)


def test_check_not_null(spark):
    df = spark.createDataFrame([(1, "a"), (None, "b")], ["id", "name"])
    result = check_not_null(df, "t", ["id"])[0]
    assert result["status"] == "FAIL"
    assert result["details"]["nulls"] == 1


def test_check_unique(spark):
    df = spark.createDataFrame([(1,), (1,), (2,)], ["id"])
    result = check_unique(df, "t", ["id"])[0]
    assert result["status"] == "FAIL"
    assert result["details"]["duplicates"] == 1


def test_check_range(spark):
    df = spark.createDataFrame([(1,), (7,)], ["score"])
    result = check_range(df, "t", "score", 1, 5)[0]
    assert result["status"] == "FAIL"
    assert result["details"]["out_of_range"] == 1


def test_check_accepted_values(spark):
    df = spark.createDataFrame([("ok",), ("bad",)], ["status"])
    result = check_accepted_values(df, "t", "status", ["ok"])[0]
    assert result["status"] == "FAIL"
    assert result["details"]["invalid"] == 1


def test_check_min_rows(spark):
    df = spark.createDataFrame([(1,), (2,)], ["id"])
    result = check_min_rows(df, "t", 3)[0]
    assert result["status"] == "FAIL"


def test_build_report_summary():
    results = [
        {"status": "PASS", "severity": "critical"},
        {"status": "FAIL", "severity": "warning"},
    ]
    report = build_report(results)
    assert report["summary"] == {
        "total": 2,
        "passed": 1,
        "failed": 1,
        "critical_failures": 0,
        "warnings": 1,
    }