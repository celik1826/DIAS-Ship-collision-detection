
"""
Data Integration and Large-scale Analysis Exercise 2026/2027
Technische Universitaet Berlin

@author{ywcb00}

Adapted from Robertas Jurkus et al.
https://github.com/RobJur/rnn-vessels-trajectory-prediction
https://doi.org/10.1016/j.engappai.2023.106448
"""

import glob
import numpy as np
from pyproj import Geod
from pyspark.sql import SparkSession, Window
from pyspark.sql.functions import col, desc, lag, least, udf
import pyspark.sql.types as pstypes
import pyspark.pandas as pspd

spark = SparkSession.builder.master("local[*]").config("spark.driver.memory", "4g").getOrCreate()

RESAMPLE_FREQUENCY = '60s'
DISTANCE_THRESHOLD = 100 # meters
LOOKAHEAD_TIME = 5 * 60 # seconds

def loadData() -> pspd.DataFrame:
    # === Data Loading ===
    # Path to the data (folders)
    path = ['data']
    print(f'=== Reading AIS data from the following paths: {",".join(path)} ===')
    frames = []
    for p in path:
        # Get data file names
        allFiles = glob.glob(p + "/*.csv")
        for filename in allFiles:
            dfFile = pspd.read_csv(filename, header=0, sep=',', index_col=None)
            frames.append(dfFile)
    # Concatenate all data into one DataFrame
    data = pspd.concat(frames)
    return data

def preprocess(data: pspd.DataFrame) -> pspd.DataFrame:
    from pyspark.sql import functions as F

    features = ["MMSI", "# Timestamp", "Longitude", "Latitude", "SOG", "Heading"]
    reports = (
        data.spark.frame()
        .select(*features)
        .dropna()
        .withColumn("InputOrder", F.monotonically_increasing_id())
    )
    timestamp = F.col("# Timestamp")
    firstTimestamp = reports.agg(F.min_by(timestamp, "InputOrder").alias("FirstTimestamp"))
    leadingField = F.regexp_extract("FirstTimestamp", r"^(\d{1,2})/", 1)
    # Match the template's pandas date inference for slash-delimited AIS timestamps.
    # It defaults to month first unless the first report requires day first.
    reports = (
        reports.crossJoin(F.broadcast(firstTimestamp))
        .withColumn(
            "DateTime",
            F.when(leadingField == "", timestamp.cast("timestamp"))
            .when(leadingField.cast("int") > 12, F.to_timestamp(timestamp, "d/M/yyyy HH:mm:ss"))
            .otherwise(F.to_timestamp(timestamp, "M/d/yyyy HH:mm:ss")),
        )
        .withColumn("ReportSecond", F.unix_seconds("DateTime"))
    )
    atSameTime = Window.partitionBy("MMSI", "DateTime").orderBy("InputOrder")
    reports = reports.withColumn("Rank", F.row_number().over(atSameTime)).where("Rank = 1")

    frequency = int(RESAMPLE_FREQUENCY.removesuffix("s"))
    reports = reports.withColumn("Minute", F.floor(F.col("ReportSecond") / frequency))
    vessel = Window.partitionBy("MMSI")
    reports = reports.withColumn("LastMinute", F.max("Minute").over(vessel))
    # nearest(limit=1) lets each report compete at the grid points immediately
    # before and after it. The grid stops at the last report's floored minute.
    nextMinute = F.ceil(F.col("ReportSecond") / frequency)
    reports = reports.withColumn("GridMinute", F.explode(F.sequence("Minute", nextMinute)))
    reports = reports.where(F.col("GridMinute") <= F.col("LastMinute"))
    distance = F.abs(F.col("GridMinute") * frequency - F.col("ReportSecond"))
    byGridPoint = Window.partitionBy("MMSI", "GridMinute").orderBy(
        distance, F.col("ReportSecond").desc()
    )
    retained = (
        reports.withColumn("Rank", F.row_number().over(byGridPoint))
        .where("Rank = 1")
        .select(*features, "DateTime", "ReportSecond")
        .dropDuplicates(["MMSI", "DateTime"])
    )
    byTime = vessel.orderBy("ReportSecond")
    nextReport = F.lead("ReportSecond").over(byTime)
    return retained.select(
        *features,
        "DateTime",
        F.least(F.lit(LOOKAHEAD_TIME), nextReport - F.col("ReportSecond")).alias("LookaheadTime"),
    ).pandas_api()

def getData() -> pspd.DataFrame:
    data = loadData()
    data = preprocess(data)
    return data

geod = Geod(ellps='WGS84', proj="utm", zone=33)
def getFuturePosition(lon, lat, azi, dist):
    futLon, futLat, bckAzi = geod.fwd(lon, lat, azi, dist)
    return futLon, futLat

def distanceBetweenCoordinates(thisPos, thatPos):
    azi12, azi21, dist = geod.inv(thisPos[0], thisPos[1], thatPos[0], thatPos[1])
    return dist

# convert knots to meters per second
def ktsToMps(velocityKnots):
    return velocityKnots * 1_852 / (60 * 60)
ktsToMps_udf = udf(ktsToMps, pstypes.DoubleType())

def partitionData(data: pspd.DataFrame):
    import pandas as pd
    from pyspark.sql import functions as F

    projection = geod

    @F.pandas_udf("struct<longitude:double,latitude:double>")
    def velocity(
        longitude: pd.Series, latitude: pd.Series, heading: pd.Series, speed: pd.Series
    ) -> pd.DataFrame:
        lon, lat = longitude.to_numpy(), latitude.to_numpy()
        nextLon, nextLat, _ = projection.fwd(
            lon, lat, heading.to_numpy(), speed.to_numpy() * 1_852 / 3_600
        )
        return pd.DataFrame({"longitude": nextLon - lon, "latitude": nextLat - lat})

    reports = data.spark.frame().select(
        "MMSI", "DateTime", "Longitude", "Latitude", "SOG", "Heading", "LookaheadTime"
    )
    reports = (
        reports.withColumn("Velocity", velocity("Longitude", "Latitude", "Heading", "SOG"))
        .withColumn("VelocityLon", F.col("Velocity.longitude"))
        .withColumn("VelocityLat", F.col("Velocity.latitude"))
        .withColumn("StartSecond", F.unix_seconds("DateTime"))
        .withColumn("EndSecond", F.col("StartSecond") + F.col("LookaheadTime"))
    )
    endLatitude = F.col("Latitude") + F.col("VelocityLat") * F.col("LookaheadTime")
    # Pad the swept latitude by the largest angular separation within 100 m.
    latitudeMargin = DISTANCE_THRESHOLD / 110_000
    cellHeight = 8 * latitudeMargin
    reports = (
        reports.withColumn("LowLatitude", F.least("Latitude", endLatitude))
        .withColumn("HighLatitude", F.greatest("Latitude", endLatitude) + latitudeMargin)
        .withColumn("FirstLatitudeCell", F.floor(F.col("LowLatitude") / cellHeight))
        .withColumn("LastLatitudeCell", F.floor(F.col("HighLatitude") / cellHeight))
        .withColumn("StartTimeCell", F.floor(F.col("StartSecond") / LOOKAHEAD_TIME))
        .withColumn("EndTimeCell", F.floor(F.col("EndSecond") / LOOKAHEAD_TIME))
    )
    return (
        reports.withColumn("TimeCell", F.explode(F.sequence("StartTimeCell", "EndTimeCell")))
        .withColumn("LatitudeCell", F.explode(F.sequence("FirstLatitudeCell", "LastLatitudeCell")))
        .drop("Heading", "LookaheadTime", "Velocity", "EndTimeCell", "LastLatitudeCell")
        .repartition("TimeCell", "LatitudeCell")
    )

def process(partitions) -> pspd.DataFrame:
    import pandas as pd
    from pyspark.sql import functions as F

    earlier = partitions.alias("earlier")
    later = partitions.where(F.col("TimeCell") == F.col("StartTimeCell")).alias("later")
    earlierStart, laterStart = F.col("earlier.StartSecond"), F.col("later.StartSecond")
    earlierVessel, laterVessel = F.col("earlier.MMSI"), F.col("later.MMSI")
    # Use the later report's start cell and the first common latitude cell.
    # Together with chronological ordering, these select one copy of each pair.
    timeOrder = (earlierStart < laterStart) | (
        (earlierStart == laterStart) & (earlierVessel < laterVessel)
    )
    firstCommonCell = F.greatest("earlier.FirstLatitudeCell", "later.FirstLatitudeCell")
    candidates = earlier.join(
        later,
        (F.col("earlier.TimeCell") == F.col("later.TimeCell"))
        & (F.col("earlier.LatitudeCell") == F.col("later.LatitudeCell"))
        & (F.col("later.LatitudeCell") == firstCommonCell)
        & timeOrder
        & (earlierVessel != laterVessel)
        & (F.col("earlier.EndSecond") >= laterStart)
        & ((F.col("earlier.SOG") != 0) | (F.col("later.SOG") != 0))
        & (F.col("earlier.LowLatitude") <= F.col("later.HighLatitude"))
        & (F.col("later.LowLatitude") <= F.col("earlier.HighLatitude")),
    )
    earlierIsA = earlierVessel < laterVessel
    pairedColumns = ["MMSI", "DateTime", "Longitude", "Latitude", "VelocityLon", "VelocityLat"]
    pairs = candidates.select(
        *(
            F.when(earlierIsA, F.col(f"earlier.{name}")).otherwise(F.col(f"later.{name}"))
            .alias(f"A_{name}") for name in pairedColumns
        ),
        *(
            F.when(earlierIsA, F.col(f"later.{name}")).otherwise(F.col(f"earlier.{name}"))
            .alias(f"B_{name}") for name in pairedColumns
        ),
        F.when(earlierIsA, laterStart - earlierStart).otherwise(0).alias("A_Elapsed"),
        F.when(earlierIsA, 0).otherwise(laterStart - earlierStart).alias("B_Elapsed"),
        (F.least("earlier.EndSecond", "later.EndSecond") - laterStart).alias("Duration"),
    )
    projection = geod

    @F.pandas_udf("boolean")
    def collides(
        aLon: pd.Series, aLat: pd.Series, aLonRate: pd.Series, aLatRate: pd.Series, aElapsed: pd.Series,
        bLon: pd.Series, bLat: pd.Series, bLonRate: pd.Series, bLatRate: pd.Series, bElapsed: pd.Series,
        duration: pd.Series,
    ) -> pd.Series:
        # Match the supplied pandas predicate's formula and numerical edge cases.
        avx, avy = aLonRate.to_numpy(), aLatRate.to_numpy()
        bvx, bvy = bLonRate.to_numpy(), bLatRate.to_numpy()
        ax = aLon.to_numpy() + avx * aElapsed.to_numpy()
        ay = aLat.to_numpy() + avy * aElapsed.to_numpy()
        bx = bLon.to_numpy() + bvx * bElapsed.to_numpy()
        by = bLat.to_numpy() + bvy * bElapsed.to_numpy()
        horizon = duration.to_numpy()
        with np.errstate(divide="ignore", invalid="ignore"):
            closest = -(
                ax * avx - avx * bx - (ax - bx) * bvx
                + ay * avy - avy * by - (ay - by) * bvy
            ) / (np.power(avx - bvx, 2) + np.power(avy - bvy, 2))
        closest = np.where(np.isnan(closest), 0, np.where(np.isinf(closest), horizon, closest))
        closest = np.clip(closest, 0, horizon)
        _, _, distance = projection.inv(
            ax + avx * closest, ay + avy * closest, bx + bvx * closest, by + bvy * closest
        )
        return pd.Series(distance < DISTANCE_THRESHOLD)

    result = pairs.where(
        collides(
            "A_Longitude", "A_Latitude", "A_VelocityLon", "A_VelocityLat", "A_Elapsed",
            "B_Longitude", "B_Latitude", "B_VelocityLon", "B_VelocityLat", "B_Elapsed",
            "Duration",
        )
    ).select(
        F.col("A_MMSI").alias("A.MMSI"),
        F.col("A_DateTime").alias("A.DateTime"),
        F.col("B_MMSI").alias("B.MMSI"),
        F.col("B_DateTime").alias("B.DateTime"),
    ).pandas_api()
    # The supplied main uses the Spark SQL spelling of this conversion.
    object.__setattr__(result, "toPandas", result.to_pandas)
    return result

def main():
    data = getData()
    partitions = partitionData(data)
    collisions = process(partitions)

    collisions = collisions.toPandas()
    collisions = collisions.sort_values(["A.MMSI", "A.DateTime", "B.MMSI", "B.DateTime"]).reset_index(drop=True)
    collisions.to_pickle("collisions_spark.pkl")
    try:
        import pandas as pd
        collisionsPandas = pd.read_pickle("collisions_pandas.pkl")
        if(collisions.shape[0] != collisionsPandas.shape[0]):
            print(f'ERROR: Different numbers of collisions: {collisionsPandas.shape[0]} (Pandas) vs. {collisions.shape[0]} (Spark).')
            exit(-2)
        else:
            collisionsDiff = collisions.compare(collisionsPandas)
            if(collisionsDiff.empty):
                print("Spark results and Pandas results are equivalent.")
            else:
                print(f'ERROR: Spark results differ from Pandas results.\n Difference:\n{collisionsDiff}')
                exit(-1)
    except FileNotFoundError:
        print("Could not find Pandas results to compare against.")
        exit(1)

if __name__ == "__main__":
    main()
