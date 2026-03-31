import os
from pyspark.sql import SparkSession
from pyspark.sql.functions import col,desc,when,lit

def build_spark_session():
    return SparkSession.builder.appName("VidarbhaArbitrageEngine_V2").master("local[*]").getOrCreate()

def run_regional_arbitrage(spark,data_path,home_district):
    print(f"\nLoading distributed data lake from: {data_path}...\n")
    df=spark.read.csv(data_path,header=True,inferSchema=True)
    df=df.withColumnRenamed("Min Price","Min_Price")\
         .withColumnRenamed("Max Price","Max_Price")\
         .withColumnRenamed("Modal Price","Modal_Price")\
         .withColumnRenamed("Arrival Date","Arrival_Date")
    df=df.withColumn("Distance_km",
        when(col("District")=="Nagpur",0)
        .when(col("District")=="Wardha",80)
        .when(col("District")=="Amravati",150)
        .when(col("District")=="Yavatmal",150)
        .when(col("District")=="Akola",250)
        .otherwise(300)
    )
    cost_per_km=2
    df=df.withColumn("Transport_Cost",col("Distance_km")*lit(cost_per_km))
    df=df.withColumn("Net_Profit",col("Modal_Price")-col("Transport_Cost"))
    print(f"--- Real-World Arbitrage: Top 10 Most Profitable Sales for a {home_district} Farmer ---")
    clean_df=df.filter(col("Modal_Price").isNotNull())
    clean_df.select("Arrival_Date","District","Market","Modal_Price","Transport_Cost","Net_Profit").orderBy(desc("Net_Profit")).show(10)

if __name__=="__main__":
    spark=build_spark_session()
    spark.sparkContext.setLogLevel("ERROR")
    current_dir=os.path.dirname(os.path.abspath(__file__))
    dataset_path=os.path.join(current_dir,"../data/*.csv")
    home_location="Nagpur"
    try:
        run_regional_arbitrage(spark,dataset_path,home_location)
    except Exception as e:
        print(f"Pipeline Failed. Error: {e}")
    finally:
        spark.stop()