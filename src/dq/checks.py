from pyspark.sql.types import (
    StringType, IntegerType, DoubleType, TimestampType, StructType, StructField
)
from pyspark.sql import functions as F
from typing import Dict, List, Tuple, Optional, Union, Any
from pyspark.sql import DataFrame

def _summary_check (df: DataFrame) -> Dict[str,Any]:
    """Perform dq validation on row count, duplicate, distinct row counts.
    Args: Spark Dataframe
    Returns: Dictionary with DQ metrics row count, duplicatd rows count, distinct record count.
    """ 
    row_count = df.count()
    distinct_count = df.dropDuplicates().count()
    result = {
        'total_rows': row_count,
        'distinct_rows': distinct_count,
        'duplicated_rows': row_count - distinct_count,
        'duplicated_rows_rate': 0 if row_count == 0 else(row_count - distinct_count) / row_count}
    return result

def _schema_check (df: DataFrame, col_expected: Dict[str,Any]) -> Dict [str,Any]:
    """ Perform dq validaton of schema
    
    Args: 
    df: Spark Dataframe
    expected_schema: Dictionary mapping column names to expected Spark DataTypes 
            Example: {'user_id': StringType(), 'product_id': StringType()}
    
    Returns:
    Dictionary with DQ metrics: missing columns, unexpected columns, columns with type not matching expected one"""

    #Check for missing or unexpected columns 
    actual_cols = set(df.columns) 
    expected_cols = set(col_expected.keys()) 
    missing_cols= expected_cols - actual_cols 
    unexpected_cols = actual_cols - expected_cols    

    #check if received columns datatypes match those expected
    wrong_type_col=[f.name for f in df.schema.fields if f.name in expected_cols and f.dataType!=col_expected[f.name]]
     
    schema= {
        'actual_cols': list(actual_cols),
        'expected_cols': list(expected_cols),
        'missing_columns': list(missing_cols),
        'unexpected_columns': list(unexpected_cols),
        'col_with_wrong_type': wrong_type_col,
        'schema_pass': len(unexpected_cols)==0 and len(missing_cols)==0 and len(wrong_type_col)==0
    }
    # print(dq_results['schema'])
    return schema

def _null_check (df: DataFrame, col_expected: Dict[str,Any]) -> Dict[str,Any]:
    """ Perform null checking 
    
    Args: 
    df: Spark Dataframe
    expected_schema: Dictionary mapping column names to expected Spark DataTypes 
            Example: {'user_id': StringType(), 'product_id': StringType()}
    
    Returns:
    Dictionary with DQ metrics: columns with nand without nulls, total count of nulls"""
   #null part - checks for nulls. 
    #generate expressions (as many as in expected_schema) and store 1 in case of null otherwise 0
    expressions=[]
    for col,expected_type in col_expected.items():
        if col in df.columns:
            xpr=F.sum(df[col].isNull().cast(IntegerType())).alias(f"{col}")
            expressions.append(xpr)
    
    # Aggregate the expressions results as dict
    null_counts = df.agg(*expressions).collect()[0].asDict()
    nulls = {
        'by_columns': null_counts,
        'total_nulls': sum(null_counts.values()),
        'null_columns': [col for col,val in null_counts.items() if val>0],
        'non_null_columns': [col for col,val in null_counts.items() if val==0]
        }
    # print(dq_results["nulls"])
    return nulls

def _type_check (df: DataFrame, col_expected: Dict[str,Any]) -> Dict[str,Any]:
    """ Perform record type checking vs expected. 
    
    LIMITATION: This check relies on Spark's '.cast()' method, which is designed 
    for data conversion rather than strict type validation.
    
    The function **WILL NOT** detect:
    1. Successful conversions of values that are semantically a mismatch (e.g., 
       a numeric value '123' stored as a string, or a double '45.67' casting 
       successfully to integer '45' but losing precision).
    2. Any loss of precision or information during a successful cast (e.g., 
       truncation of decimals or time components).
       
    It **WILL ONLY** detect instances where a non-null value fails to convert 
    to the target data type (e.g., casting the string 'abc' to IntegerType).
    
    Args: 
    df: Spark Dataframe
    expected_schema: Dictionary mapping column names to expected Spark DataTypes 
            Example: {'user_id': StringType(), 'product_id': StringType()}
    
    Returns:
    Dictionary with DQ metrics: columns with nand without nulls, total count of nulls"""
    expressions=[]
    for col, expected_type in col_expected.items():
        if col in df.columns:
            xpr=F.sum((df[col].cast(expected_type).isNull()&df[col].isNotNull()).cast(IntegerType())).alias(f"{col}")
            expressions.append(xpr)
    
    # Aggregate over expression above and save as dict
    type_mismatch_count = df.agg(*expressions).collect()[0].asDict()
    type_mismatch = {
        'by_columns': type_mismatch_count,
        'total_mismatch': sum(type_mismatch_count.values()),
        'mismatch_columns': [col for col,val in type_mismatch_count.items() if val>0],
        'non_mismatch_columns': [col for col,val in type_mismatch_count.items() if val==0]
        }
    # print(dq_results["type_mismatch"])
    # result = df.agg(*expressions)
    # result.show(vertical=True)
    return type_mismatch

def _anomalies_check (df: DataFrame, freq_threshold: float=0.001,rows_threshold: int=10) -> Dict[str,Any]:
    """ Run check to detect rare data patterns indicating an anomaly.
   
    Args:
    df: Spark Dataframe
    freq_threshold: patterns occuring with rarer frequency then thresholds will be flagged as anomaly
    rows_threshold: pattersn occuring in less rows than thresholds will be flagged as anomaly

    Returns: dictionary of columns, records count, freq less than freq or rows thresholds indicating anomalies
    """ 
    # NOTE: This operation is computationally expensive and not recommended for very large datasets (> million rows)
    # Import necessary functions
    from pyspark.sql.functions import mask #mask translates strings to patterns letters become X or x, numbers n, special characters remain.
    from pyspark.sql import Window 
    from pyspark.sql.functions import stack #stack allows restacking wide tables to long tables on which spark is more performant 
    
    #lets build a DataFrame with original columns ("*") and a mask column (i.e. U032-a45 is masked as Xnnn-x-nn)
    df_mask=df.select("*",
                      *[mask(df[f"{col}"].cast(StringType())).alias(f"{col}_mask") for col in df.columns]
                     )
    # turn the wide table df_mask to long table for performance. We will use stack function.
    # generate pairs of col name and value for stack function. 
    expressions=[]
    for col in df.columns:
        xpr=F.lit(col)
        expressions.append(xpr)
        xpr=F.col(f"{col}_mask")
        expressions.append(xpr)
    
    # lets restack the wide table to long one with col name and pattern
    df_mask_long=df_mask.select(F.stack(F.lit(len(df.columns)),*expressions).alias('col','pattern'))
    
    # lets group by col name & values with a count
    df_grouped = df_mask_long.groupBy("col","pattern").count().orderBy("col",F.desc("count"))
    
    # for each col occurence calculate total, freq (count/total) 
    w_total = Window.partitionBy("col")
    df_grouped = df_grouped.withColumn("total", F.sum("count").over(w_total))
    df_grouped = df_grouped.withColumn("freq", F.col("count") / F.col("total"))
    # filter down to patterns with below thresholds occurence
    anomalies=df_grouped.filter((df_grouped["freq"]<freq_threshold)|(df_grouped["count"]<rows_threshold)).collect()
    
    result = [{
        'column': row["col"],
        'pattern': row['pattern'],
        'count': row['count'],
        'frequency': row['freq']} for row in anomalies];
    return result
    
def dq_check(df: DataFrame,col_expected: Dict[str,Any], checks: Optional[List[str]] = None, freq_threshold: float=0.001,rows_threshold: int=10) -> Dict[str,Any]:
    """Run comprehensive data quality checks on Spark DataFrame
    
    Performs validations:
    1. Overall row count, duplicate & distinct row counts
    2. Schema validation (missing, unexpected columns)
    3. Nulls count
    4. Type mismatch. Records which do not meet expected schema types. 
    5. Rare data patterns in each column indicating anomalies and potential DQ
    
    Args:
    df: Spark Dataframe
    expected_schema: Dictionary mapping column names to expected Spark DataTypes 
            Example: {'user_id': StringType(), 'product_id': StringType()}
    freq_threshold: patterns occuring with rarer frequency then thresholds will be flagged as anomaly
    rows_threshold: pattersn occuring in less rows than thresholds will be flagged as anomaly

    Returns:
    Nested dictionary with DQ metrics and details:
    - summary: row count, duplicate rows, distinct rows, duplicate rows rate
    - schema: missing columns, unexpected columns, schema_pass
    - nulls: count of records with nulls
    - type_mismatch: count of records with incorrect type
    - anomalies: count of records which occur less than thresholds indicating anomalies
""" 
# In case of empty dataset skip all checks and return empty results
    if df.rdd.isEmpty():
        return {
            "skipped": True,
            "reason": "empty_dataset"
        }
    
# In case no specific checks are provided run all
    if checks is None:
        checks = ["summary", "schema", "nulls", "type_mismatch", "anomalies"]

    #dictionary for storing dq results
    results={}
    df_cached = df.cache()

# Define mapping of check names to functions    
    CHECKS = {
    "summary": _summary_check,
    "schema": _schema_check,
    "nulls": _null_check,
    "type_mismatch": _type_check,
    "anomalies": _anomalies_check
    }
  
    for check_name in checks:
       check_fn = CHECKS[check_name]
       if check_name in ["schema","nulls","type_mismatch"]:
           results[check_name] = check_fn(df_cached, col_expected)
       elif check_name == "summary":
           results[check_name] = check_fn(df_cached)
       elif check_name == "anomalies":
            results[check_name] = check_fn(df_cached, freq_threshold, rows_threshold)

# Release cache and free memory
    df_cached.unpersist() 
    return results 
   
# Pretty print results
def print_dq_summary(results: Dict[str, Any]) -> None:
    """Print a formatted summary of DQ check results"""
    print("\n" + "="*60)
    print("DATA QUALITY REPORT")
    print("="*60)
    
    # Summary
    if 'summary' in results.keys():
        summary = results['summary']
        print(f"\n📊 Summary:")
        print(f"   Total Rows: {summary['total_rows']:,}")
        print(f"   Distinct Rows: {summary['distinct_rows']:,}")
        print(f"   Duplicated Rows: {summary['duplicated_rows']:,} ({summary['duplicated_rows_rate']:.2%})")
    
    # Schema
    if 'schema' in results.keys():
        schema = results['schema']
        status = "✅ PASS" if schema['schema_pass'] else "❌ FAIL"
        print(f"\n📋 Schema Validation: {status}")
        if schema['missing_columns']:
            print(f"   Missing Columns: {', '.join(schema['missing_columns'])}")
        if schema['unexpected_columns']:
            print(f"   Unexpected Columns: {', '.join(schema['unexpected_columns'])}")
    
    # Nulls
    if 'nulls'  in results.keys():
        nulls = results['nulls']
        print(f"\n🔍 Null Values:")
        print(f"   Total Nulls: {nulls['total_nulls']:,}")
        if nulls['null_columns']:
            print(f"   Columns with Nulls ({len(nulls['null_columns'])}): {', '.join(nulls['null_columns'][:5])}")
    
    # Type Mismatches
    if 'type_mismatch' in results.keys():
        type_mismatch = results['type_mismatch']
        print(f"\n⚠️  Type Mismatches:")
        print(f"   Total Mismatches: {type_mismatch['total_mismatch']:,}")
        if type_mismatch['mismatch_columns']:
            print(f"   Columns with Mismatches: {', '.join(type_mismatch['mismatch_columns'])}")
    
    # Anomalies
    if 'anomalies'  in results.keys():
        anomalies = results['anomalies']
        print(f"\n🎯 Pattern Anomalies:")
        print(f"   Total Anomaly Patterns: {len(anomalies)}")
        if anomalies:
            # Group by column
            cols_with_anomalies = set(a['column'] for a in anomalies)
            print(f"   Affected Columns: {', '.join(sorted(cols_with_anomalies))}")
    
    print("\n" + "="*60 + "\n")  

if __name__ == "__main__":
    # example usage ONLY when run as script
    schema= {'user_id': StringType(), 
    'product_id': StringType(), 
    'timestamp': TimestampType(), 
    'session_id': StringType(), 
    'interaction_type': StringType(), 
    'device_type': StringType(), 
    'location': StringType(), 
    'price': DoubleType(), 
    'discount': IntegerType(), 
    'product_category': StringType(), 
    'brand': StringType(), 
    'user_age': IntegerType(), 
    'user_gender': StringType(), 
    'loyalty_score': IntegerType(), 
    'previous_purchase_count': IntegerType(), 
    'avg_purchase_value': DoubleType(), 
    'search_keywords': StringType(), 
    'rating': DoubleType(), 
    'purchase': IntegerType()}

    print_dq_summary(
        dq_check(df, schema, ["summary","schema","nulls","type_mismatch","anomalies"], 0.001, 10)
    )