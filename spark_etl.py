"""
PySpark ETL Pipeline
-------------------
This script demonstrates an end-to-end ETL pipeline using PySpark.

Steps:
1. Create SparkSession
2. Create input DataFrames (sample data)
3. Clean column names
4. Filter completed orders
5. Handle null values
6. Aggregate total order amount per customer
7. Join customer and order data
8. Select final output
"""

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, sum


def clean_columns(df):
    """
    Standardize column names to lowercase with underscores.
    """
    for c in df.columns:
        df = df.withColumnRenamed(c, c.lower().replace(" ", "_"))
    return df


def main():
    # Create Spark session
    spark = SparkSession.builder.appName("CustomerOrderETL").getOrCreate()

    # -------------------------------
    # Create sample input DataFrames
    # -------------------------------

    customers_data = [
        (1, "Ravi", "Bangalore"),
        (2, "Neha", "Hyderabad"),
        (3, "Amit", "Delhi"),
        (4, "Sneha", "Bangalore"),
        (5, "Arjun", "Mumbai"),
        (6, "Pooja", "Chennai"),
        (7, "Kiran", "Bangalore"),
    ]

    orders_data = [
        (101, 1, 5000, "Completed"),
        (102, 1, 7500, "Completed"),
        (103, 2, 7000, "Completed"),
        (104, 3, None, "Pending"),
        (105, 4, 4000, "Completed"),
        (106, 5, 8000, "Completed"),
        (107, 6, 3500, "Completed"),
        (108, 7, 6000, "Completed"),
    ]

    customers_df = spark.createDataFrame(
        customers_data,
        ["customer_id", "customer_name", "city"]
    )

    orders_df = spark.createDataFrame(
        orders_data,
        ["order_id", "customer_id", "order_amount", "payment_status"]
    )

    # -------------------------------
    # Data Cleaning
    # -------------------------------

    customers_df = clean_columns(customers_df)
    orders_df = clean_columns(orders_df)

    # Filter completed orders
    completed_orders_df = orders_df.filter(
        col("payment_status") == "Completed"
    )

    # Handle null order amounts
    completed_orders_df = completed_orders_df.fillna(
        {"order_amount": 0}
    )

    # -------------------------------
    # Aggregation
    # -------------------------------

    customer_agg_df = (
        completed_orders_df
        .groupBy("customer_id")
        .agg(
            sum("order_amount").alias("total_order_amount")
        )
    )

    # -------------------------------
    # Join with customer data
    # -------------------------------

    final_df = customer_agg_df.join(
        customers_df,
        on="customer_id",
        how="inner"
    )

    # -------------------------------
    # Final Output
    # -------------------------------

    final_output_df = final_df.select(
        "customer_id",
        "customer_name",
        "city",
        "total_order_amount"
    )

    final_output_df.show()


if __name__ == "__main__":
    main()
