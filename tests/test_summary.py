def test_summary(sample_df, expected_schema):
    from dq.checks import dq_check
    results = dq_check(sample_df, expected_schema, checks=["summary"])
    summary = results["summary"]

    assert summary["total_rows"] == 4
    assert summary["duplicated_rows"] == 1