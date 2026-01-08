def test_dq_check(sample_df, expected_schema):
    from dq.checks import dq_check

    results = dq_check(
        sample_df,
        col_expected=expected_schema,
        checks=["summary", "schema", "nulls"]
    )

    # Verify all requested checks are present
    assert set(results.keys()) == {"summary", "schema", "nulls"}

    # Sanity-check structure of each result
    assert isinstance(results["summary"], dict)
    assert isinstance(results["schema"], dict)
    assert isinstance(results["nulls"], dict)