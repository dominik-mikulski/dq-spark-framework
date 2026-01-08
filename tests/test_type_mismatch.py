def test_type_mismatch(sample_df, expected_schema):
    from dq.checks import dq_check

    results = dq_check(
        sample_df,
        col_expected=expected_schema,
        checks=["type_mismatch"]
    )

    mismatch = results["type_mismatch"]

    assert mismatch["total_mismatch"] >= 0
    assert isinstance(mismatch["by_columns"], dict)