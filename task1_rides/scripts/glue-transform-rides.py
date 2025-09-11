from awsglue.context import GlueContext
from pyspark.context import SparkContext
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType
import sys

sc = SparkContext()
glueContext = GlueContext(sc)
spark = glueContext.spark_session

s3_input = "s3://data-engineering-aip15/raw/"      
s3_output = "s3://data-engineering-aip15/processed/rides/"  
csv_filename = "ncr_ride_bookings.csv"   

df = (spark.read
      .option("header", "true")
      .option("multiLine", "false")
      .option("encoding", "UTF-8")
      .csv(s3_input + csv_filename))

for c in df.columns:
    df = df.withColumn(c, F.when((F.col(c).isin("null","NULL","")), None).otherwise(F.col(c)))

for old in df.columns:
    new = old.strip().replace(" ", "_").replace("/", "_")
    df = df.withColumnRenamed(old, new)

numeric_cols = ["Avg_VTAT","Avg_CTAT","Booking_Value","Ride_Distance","Driver_Ratings","Customer_Rating"]
for col in numeric_cols:
    if col in df.columns:
        df = df.withColumn(col, F.col(col).cast(DoubleType()))


if "Date" in df.columns and "Time" in df.columns:
    df = df.withColumn("timestamp", F.to_timestamp(F.concat_ws(" ", F.col("Date"), F.col("Time")), "yyyy-MM-dd HH:mm:ss"))
else:
    pass

df = df.withColumn("date", F.date_format(F.col("timestamp"), "yyyy-MM-dd"))

# Feature engineering
df = df.withColumn("hour_of_day", F.hour("timestamp"))
df = df.withColumn("day_of_week", F.date_format(F.col("timestamp"), "E"))  # Mon/Tue
df = df.withColumn("is_weekend", F.when(F.col("day_of_week").isin("Sat", "Sun"), 1).otherwise(0))

# price_per_km with guard
df = df.withColumn("price_per_km",
    F.when( (F.col("Ride_Distance").isNull()) | (F.col("Ride_Distance") == 0) | (F.col("Booking_Value").isNull()),
            None)
     .otherwise(F.col("Booking_Value") / F.col("Ride_Distance")))

# is_completed flag from Booking_Status
if "Booking_Status" in df.columns:
    df = df.withColumn("is_completed", F.when(F.col("Booking_Status") == "Completed", 1).otherwise(0))
else:
    df = df.withColumn("is_completed", F.lit(None))

# driver_rating_bucket (handle nulls)
df = df.withColumn("driver_rating_bucket",
    F.when(F.col("Driver_Ratings").isNull(), "unknown")
     .when(F.col("Driver_Ratings") >= 4.5, "high")
     .when(F.col("Driver_Ratings") >= 3.0, "medium")
     .otherwise("low"))

# Reduction: drop extremely sparse columns if they exist
sparse_to_drop = ["Incomplete_Rides_Reason","Reason_for_cancelling_by_Customer","Driver_Cancellation_Reason"]
existing_drop = [c for c in sparse_to_drop if c in df.columns]
df = df.drop(*existing_drop)

keep_cols = ["date","timestamp","Booking_ID","Customer_ID","Vehicle_Type",
             "Pickup_Location","Drop_Location","Avg_VTAT","Avg_CTAT",
             "Booking_Value","Ride_Distance","price_per_km","is_completed",
             "hour_of_day","day_of_week","is_weekend","driver_rating_bucket",
             "Driver_Ratings","Customer_Rating","Payment_Method"]
existing_keep = [c for c in keep_cols if c in df.columns]
df_out = df.select(*existing_keep)

(df_out.repartition(1)  
 .write
 .mode("overwrite")
 .partitionBy("date")
 .option("compression", "snappy")
 .parquet(s3_output))

print("Wrote processed data to:", s3_output)