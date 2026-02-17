from pyspark.sql import SparkSession
from pyspark.sql.functions import col, sum, count, when

def main():

    spark = SparkSession.builder \
        .appName("Financial ETL Pipeline") \
        .getOrCreate()

    # Extract
    clients_df = spark.read.json("data/raw/clients.json")
    transactions_df = spark.read.json("data/raw/transactions.json")

    # Transform

    # Filtrar solo compras
    purchases_df = transactions_df.filter(col("type") == "purchase")

    # Agrupar por cliente
    agg_df = purchases_df.groupBy("client_id") \
        .agg(
            sum("amount").alias("total_spent"),
            count("transaction_id").alias("total_transactions")
        )

    # Join con clientes
    final_df = clients_df.join(agg_df, on="client_id", how="left")

    # Reemplazar nulos
    final_df = final_df.fillna({
        "total_spent": 0,
        "total_transactions": 0
    })

    # Load
    final_df.write.mode("overwrite").parquet("data/processed/client_summary")

    final_df.show()

    spark.stop()

if __name__ == "__main__":
    main()
