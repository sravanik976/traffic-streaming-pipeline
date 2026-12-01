from pyspark.sql.types import (
    DoubleType,
    IntegerType,
    StringType,
    StructField,
    StructType,
)

VEHICLE_EVENT = StructType([
    StructField("event_id", StringType(), False),
    StructField("event_ts", StringType(), False),
    StructField("sensor_id", StringType()),
    StructField("segment_id", StringType(), False),
    StructField("corridor", StringType()),
    StructField("direction", StringType()),
    StructField("lane", IntegerType()),
    StructField("vehicle_class", StringType()),
    StructField("axle_count", IntegerType()),
    StructField("speed_mph", DoubleType()),
    StructField("vehicle_hash", StringType()),
    StructField("toll_plaza", StringType()),
    StructField("toll_amount", DoubleType()),
    StructField("payment_method", StringType()),
])

SEGMENT = StructType([
    StructField("segment_id", StringType(), False),
    StructField("direction", StringType()),
    StructField("start_mp", DoubleType()),
    StructField("end_mp", DoubleType()),
    StructField("lanes", IntegerType()),
    StructField("free_flow_mph", IntegerType()),
    StructField("toll_plaza", StringType()),
    StructField("base_volume_vph", IntegerType()),
])
