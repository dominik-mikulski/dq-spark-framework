def test_schema_validation(sample_df):
    from dq.checks import dq_check
    from pyspark.sql.types import (
    StringType, DoubleType, IntegerType)

    # lets define a schema missing some columns to trigger schema validation failure
    bad_schema={
        "user_id": IntegerType(), # wrong type should land in col_with_wrong_type
        "product_id": StringType(), # correct
        # "price": DoubleType(), is missing in expected schema but present in DF - should land in unexpected_columns
        "quantity_bad": IntegerType() # quantity is in DF and quantity bad is not. Quantity should land in unexpected columns, quantity_bad in missing_columns
    }
    
    results = dq_check(sample_df, col_expected=bad_schema, checks=["schema"])
    schema = results["schema"]

    assert schema["schema_pass"] == False
    # present in DF but not expected
    assert set(schema["unexpected_columns"]) == {"price", "quantity"}
    # expected but missing in DF
    assert schema["missing_columns"] == ["quantity_bad"]
    # type mismatch on user_id
    assert schema["col_with_wrong_type"] == ["user_id"]