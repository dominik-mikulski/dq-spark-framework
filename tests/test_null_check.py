def test_null_check(sample_df, expected_schema):
    from dq.checks import dq_check
    results = dq_check(sample_df, expected_schema, checks=["nulls"])
    nulls = results["nulls"]

    assert nulls["total_nulls"] > 0
    assert "product_id" in nulls["null_columns"]
    assert "user_id" in nulls["non_null_columns"]
