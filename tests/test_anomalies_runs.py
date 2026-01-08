def test_anomalies_runs(sample_df, expected_schema):
    from dq.checks import dq_check

    results = dq_check(
        sample_df,
        col_expected=expected_schema,
        checks=["anomalies"],
        freq_threshold=1.0,
        rows_threshold=100
    )

    assert "anomalies" in results
    assert isinstance(results["anomalies"], list)