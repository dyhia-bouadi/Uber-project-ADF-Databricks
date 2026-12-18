from pyspark import pipelines as dp

#Auto CDC in Databricks automatically captures inserts, updates, and deletes from source data and applies them to target tables. It reduces the need for custom MERGE logic and helps implement SCD Type 1 or SCD Type 2 data pipelines more easily.
#
#It handles:

#✅ New records (INSERT)
#✅ Updated records (UPDATE)
#✅ Deleted records (DELETE)
#✅ Historical tracking (SCD Type 1 or Type 2)


# create a view od the passaenger information 
@dp.view
def dim_passenger_view():
  df=spark.readStream.table("silver_opt")
  df=df.select("passenger_id","passenger_name","passenger_email","passenger_phone")
  df=df.dropDuplicates(subset=["passenger_id"])
  return df

# Dim passenger 
dp.create_streaming_table(
    name="Dim_passenger"
)
dp.create_auto_cdc_flow(
  target = "Dim_passenger",
  source = "dim_passenger_view",
  keys = ["passenger_id"],
  sequence_by = "passenger_id",
  stored_as_scd_type = "1", # optional

)


# create a view for the vehicle information 
@dp.view
def dim_vehicle_view():
  df=spark.readStream.table("silver_opt")
  df = df.select( 
    "vehicle_id",
    "vehicle_make_id",
    "vehicle_type_id",
    "vehicle_model",
    "vehicle_color",
    "license_plate",
    "vehicle_make",
    "vehicle_type"
  )
  df=df.dropDuplicates(subset=["vehicle_id"])
  return df

# 

# Dim vehicle 
dp.create_streaming_table(
    name="Dim_vehicle"
)
dp.create_auto_cdc_flow(
  target = "Dim_vehicle",
  source = "dim_vehicle_view",
  keys = ["vehicle_id"],
  sequence_by = "vehicle_id",
  stored_as_scd_type = "1", # optional

)


# create a view for the payment  information 
@dp.view
def dim_payment_view():
  df=spark.readStream.table("silver_opt")
  df=df.select("payment_method_id","payment_method","is_card","requires_auth")
  df=df.dropDuplicates(subset=["payment_method_id"])
  return df

# 

# Dim payment 
dp.create_streaming_table(
    name="Dim_payment"
)
dp.create_auto_cdc_flow(
  target = "Dim_payment",
  source = "dim_payment_view",
  keys = ["payment_method_id"],
  sequence_by = "payment_method_id",
  stored_as_scd_type = "1", # optional

)

# create a view for the booking  information 
@dp.view
def dim_booking_view():
  df=spark.readStream.table("silver_opt")
  df=df.select(
    "ride_id",
    "confirmation_number",
    "dropoff_location_id",
    "ride_status_id",
    "dropoff_city_id",
    "cancellation_reason_id",
    "dropoff_address",
    "dropoff_latitude",
    "dropoff_longitude",
    "booking_timestamp",
    "dropoff_timestamp",
    "pickup_address",
    "pickup_latitude",
    "pickup_longitude",
    "pickup_location_id"
)
  df=df.dropDuplicates(subset=["ride_id"])
  return df

# 

# Dim booking 
dp.create_streaming_table(
    name="Dim_booking "
)
dp.create_auto_cdc_flow(
  target = "Dim_booking",
  source = "dim_booking_view",
  keys = ["ride_id"],
  sequence_by = "ride_id",
  stored_as_scd_type = "1", # optional

)


# create a view for the Location information 
@dp.table
def dim_location_view():
  df=spark.readStream.table("silver_opt")
  df=df.select("pickup_city_id","pickup_city","city_update_at","region","state")

  df=df.dropDuplicates(subset=["pickup_city_id","city_update_at"])
  return df

# 

# Dim booking 
dp.create_streaming_table(
    name="Dim_location "
)
dp.create_auto_cdc_flow(
  target = "Dim_location",
  source = "dim_location_view",
  keys = ["pickup_city_id"],
  sequence_by = "city_update_at",
  stored_as_scd_type = "2",

)



# Fact Table
@dp.view
def fact_view():
    df = spark.readStream.table("uber.bronze.silver_opt")
    df = spark.readStream.table("uber.bronze.silver_opt")
    df = df.select("ride_id","pickup_city_id","payment_method_id","driver_id","passenger_id","vehicle_id","distance_miles","duration_minutes","base_fare","distance_fare","time_fare","surge_multiplier","total_fare","tip_amount","rating","base_rate","per_mile","per_minute")
    return df

dp.create_streaming_table("fact")
dp.create_auto_cdc_flow(
  target = "fact",
  source = "fact_view",
  keys = ["ride_id","pickup_city_id","payment_method_id","driver_id","passenger_id","vehicle_id"],
  sequence_by = "ride_id",
  stored_as_scd_type = 1,
)