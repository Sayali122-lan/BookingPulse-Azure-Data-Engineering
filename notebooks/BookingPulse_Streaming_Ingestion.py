# BOOKINGPULSE - STREAMING INGESTION
# STEP 1: INITIALIZE CLEAN STREAMING ENVIRONMENT

from pyspark.sql import functions as F
from pyspark.sql.types import *

# Base project path
base_path = "/Volumes/workspace/default/bookingpulse_bronze_vol"

# Dedicated streaming folders
stream_root = f"{base_path}/streaming"
input_path = f"{stream_root}/input"
output_path = f"{stream_root}/output"
checkpoint_path = f"{stream_root}/checkpoint"

# Clean only the previous streaming demo
dbutils.fs.rm(stream_root, True)

# Recreate clean input folder
dbutils.fs.mkdirs(input_path)

# Define sample booking events
events = [
    (1001, "BKG1001", "HTL01", "India", 12500.0, "CONFIRMED"),
    (1002, "BKG1002", "HTL02", "Netherlands", 18000.0, "PENDING"),
    (1003, "BKG1003", "HTL01", "India", 9500.0, "CANCELLED"),
    (1004, "BKG1004", "HTL03", "UK", 22000.0, "CONFIRMED"),
    (1005, "BKG1005", "HTL02", "Netherlands", 15000.0, "CONFIRMED")
]

# Define schema
schema = StructType([
    StructField("event_id", IntegerType(), False),
    StructField("booking_id", StringType(), False),
    StructField("hotel_id", StringType(), False),
    StructField("country", StringType(), True),
    StructField("booking_amount", DoubleType(), False),
    StructField("booking_status", StringType(), True)
])

# Create DataFrame
events_df = spark.createDataFrame(events, schema)

# Add event timestamp
events_df = events_df.withColumn(
    "event_timestamp", F.current_timestamp()
)

# Write exactly one JSON data file
events_df.coalesce(1).write.mode("overwrite").json(input_path)

# Verify source files
json_files = [
    f for f in dbutils.fs.ls(input_path)
    if f.name.endswith(".json")
]

print("BOOKINGPULSE STREAMING SOURCE CREATED")
print("Expected records:", events_df.count())
print("JSON files created:", len(json_files))
print("Input path:", input_path)

assert events_df.count() == 5
assert len(json_files) == 1

print("SOURCE VALIDATION: PASSED")

# STEP 2: CONFIGURE STRUCTURED STREAMING

stream_schema = StructType([
    StructField("event_id", IntegerType(), True),
    StructField("booking_id", StringType(), True),
    StructField("hotel_id", StringType(), True),
    StructField("country", StringType(), True),
    StructField("booking_amount", DoubleType(), True),
    StructField("booking_status", StringType(), True),
    StructField("event_timestamp", TimestampType(), True)
])

booking_stream = (
    spark.readStream
    .schema(stream_schema)
    .option("maxFilesPerTrigger", 1)
    .json(input_path)
)

print("Structured Streaming configured")
print("Is streaming:", booking_stream.isStreaming)

assert booking_stream.isStreaming

# STEP 3: STREAMING DATA QUALITY VALIDATION

validated_stream = (
    booking_stream
    .withColumn(
        "validation_status",
        F.when(
            F.col("booking_id").isNull() |
            F.col("hotel_id").isNull() |
            F.col("booking_amount").isNull() |
            (F.col("booking_amount") <= 0),
            "INVALID"
        ).otherwise("VALID")
    )
    .withColumn(
        "processing_timestamp",
        F.current_timestamp()
    )
)

valid_stream = validated_stream.filter(
    F.col("validation_status") == "VALID"
)

invalid_stream = validated_stream.filter(
    F.col("validation_status") == "INVALID"
)

print("Streaming validation configured")
print("Validation columns:", validated_stream.columns)

# STEP 4: STREAMING WRITE WITH CHECKPOINTING

stream_query = (
    valid_stream.writeStream
    .format("delta")
    .outputMode("append")
    .option("checkpointLocation", checkpoint_path)
    .trigger(availableNow=True)
    .start(output_path)
)

stream_query.awaitTermination()

print("STREAMING INGESTION COMPLETED")
print("Query status:", stream_query.status)
print("Output path:", output_path)
print("Checkpoint path:", checkpoint_path)

# STEP 5: VERIFY STREAMING OUTPUT

stream_result = (
    spark.read
    .format("delta")
    .load(output_path)
)

total_records = stream_result.count()

distinct_events = (
    stream_result
    .select("event_id")
    .distinct()
    .count()
)

duplicate_events = (
    stream_result
    .groupBy("event_id")
    .count()
    .filter(F.col("count") > 1)
    .count()
)

print("STREAMING RECONCILIATION")
print("------------------------")
print("Total records:", total_records)
print("Distinct event IDs:", distinct_events)
print("Duplicate event IDs:", duplicate_events)

assert total_records == 5
assert distinct_events == 5
assert duplicate_events == 0

print("STREAMING VALIDATION: PASSED")

display(stream_result.orderBy("event_id"))

# STEP 6: CHECKPOINT VERIFICATION

checkpoint_files = dbutils.fs.ls(checkpoint_path)

print("Checkpoint directory:", checkpoint_path)
print("Checkpoint entries:", len(checkpoint_files))

for item in checkpoint_files:
    print(item.name)

assert len(checkpoint_files) > 0

print("CHECKPOINT VERIFICATION: PASSED")
