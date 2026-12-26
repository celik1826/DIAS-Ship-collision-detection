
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
    print("=== Transforming the data ===")

    # Select relevant features and clean the data
    data = data[["MMSI", "# Timestamp", "Longitude", "Latitude", "SOG", "Heading"]]
    data = data.dropna()
    data = data.drop_duplicates()
    data["DateTime"] = pspd.to_datetime(data["# Timestamp"])
    data = data.drop_duplicates(subset=["MMSI", "DateTime"])

    # Convert to native Spark DataFrame
    sdf = data.to_spark()
    originalColumns = sdf.columns
    frequency = int(RESAMPLE_FREQUENCY[:-1])

    # Represent timestamps numerically
    sdf = sdf.selectExpr("*", "CAST(DateTime AS BIGINT) AS ReportTime")

    # Round down to the nearest grid position
    sdf = sdf.selectExpr(
        "*",
        f"FLOOR(ReportTime / {frequency}) * {frequency} AS RoundedTime"
    )

    # Define grid boundaries for each vessel
    sdf = sdf.selectExpr(
        "*",
        "MIN(RoundedTime) OVER (PARTITION BY MMSI) AS MinGridTime",
        "MAX(RoundedTime) OVER (PARTITION BY MMSI) AS MaxGridTime"
    )

    # Generate only relevant neighboring grid positions
    sdf = sdf.selectExpr(
        "*",
        f"""
        EXPLODE(
            CASE
                WHEN ReportTime = RoundedTime THEN ARRAY(RoundedTime)
                ELSE ARRAY(RoundedTime, RoundedTime + {frequency})
            END
        ) AS GridTime
        """
    )

    # Calculate temporal distance
    sdf = sdf.selectExpr(
        "*",
        "ABS(ReportTime - GridTime) AS TimeDifference"
    )

    # Retain valid candidate observations
    sdf = sdf.filter(
        f"TimeDifference <= {frequency} AND GridTime >= MinGridTime AND GridTime <= MaxGridTime"
    )

    # Select the nearest observation per vessel and grid position
    sdf = sdf.selectExpr(
        "*",
        "ROW_NUMBER() OVER (PARTITION BY MMSI, GridTime ORDER BY TimeDifference ASC, ReportTime DESC) AS ResampleRank"
    )
    sdf = sdf.filter("ResampleRank = 1")

    # Retain original columns and remove duplicated observations
    sdf = sdf.select(*originalColumns)
    sdf = sdf.dropDuplicates(["MMSI", "DateTime"])

    # Identify the next observation of each vessel
    sdf = sdf.selectExpr(
        "*",
        "LEAD(DateTime) OVER (PARTITION BY MMSI ORDER BY DateTime ASC) AS NextDateTime"
    )

    # Calculate lookahead time in seconds
    sdf = sdf.selectExpr(
        "*",
        f"""
        LEAST(
            {LOOKAHEAD_TIME},
            CAST(NextDateTime AS BIGINT) - CAST(DateTime AS BIGINT)
        ) AS LookaheadTime
        """
    )

    # Remove temporary column
    sdf = sdf.drop("NextDateTime")

    return sdf.pandas_api()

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
    # Convert to native Spark DataFrame
    sdf = data.to_spark()

    # Calculate prediction intervals
    sdf = sdf.selectExpr(
        "*",
        "CAST(DateTime AS BIGINT) AS ReportTime"
    )

    sdf = sdf.selectExpr(
        "*",
        "ReportTime + LookaheadTime AS PredictionEnd"
    )

    # Assign observations to fixed-duration time intervals
    sdf = sdf.selectExpr(
        "*",
        f"FLOOR(ReportTime / {LOOKAHEAD_TIME}) AS CorePartition",
        f"FLOOR(PredictionEnd / {LOOKAHEAD_TIME}) AS LastPartition"
    )

    # Replicate observations across relevant time intervals
    sdf = sdf.selectExpr(
        "*",
        "EXPLODE(SEQUENCE(CorePartition, LastPartition)) AS PartitionID"
    )

    sdf = sdf.drop("LastPartition")

    # Distribute records according to partition ID
    return sdf.repartition("PartitionID")

def process(partitions) -> pspd.DataFrame:
    # Generate candidate pairs using chronological ordering
    earlier = partitions.alias("earlier")

    later = partitions.filter(
        col("PartitionID") == col("CorePartition")
    ).alias("later")

    candidates = earlier.join(
        later,
        (col("earlier.PartitionID") == col("later.PartitionID")) &
        (
            (col("earlier.ReportTime") < col("later.ReportTime")) |
            (
                (col("earlier.ReportTime") == col("later.ReportTime")) &
                (col("earlier.MMSI") < col("later.MMSI"))
            )
        ) &
        (col("earlier.MMSI") != col("later.MMSI")) &
        (col("earlier.PredictionEnd") >= col("later.ReportTime")) &
        (col("later.PredictionEnd") >= col("earlier.ReportTime")) &
        ((col("earlier.SOG") != 0) | (col("later.SOG") != 0)),
        "inner"
    )

    # Restore ascending MMSI order
    pairedColumns = [
        "MMSI", "DateTime", "Longitude", "Latitude",
        "SOG", "Heading", "ReportTime", "PredictionEnd"
    ]

    pairs = candidates.selectExpr(
        *[
            f"""
            CASE WHEN earlier.MMSI < later.MMSI
                 THEN earlier.{name}
                 ELSE later.{name}
            END AS A_{name}
            """
            for name in pairedColumns
        ],
        *[
            f"""
            CASE WHEN earlier.MMSI < later.MMSI
                 THEN later.{name}
                 ELSE earlier.{name}
            END AS B_{name}
            """
            for name in pairedColumns
        ]
    )

    localGeod = geod
    distanceThreshold = DISTANCE_THRESHOLD

    # Calculate potential collisions
    def checkPair(lonA, latA, sogA, headingA, timeA, endA,
                  lonB, latB, sogB, headingB, timeB, endB):

        a1 = np.array([lonA, latA])
        b1 = np.array([lonB, latB])

        speedA = sogA * 1852 / 3600
        speedB = sogB * 1852 / 3600

        futureLonA, futureLatA, _ = localGeod.fwd(
            lonA, latA, headingA, speedA
        )
        futureLonB, futureLatB, _ = localGeod.fwd(
            lonB, latB, headingB, speedB
        )

        at = np.array([futureLonA, futureLatA]) - a1
        bt = np.array([futureLonB, futureLatB]) - b1

        # Determine common prediction interval
        t0 = max(timeA, timeB)
        t1 = min(endA, endB)

        if t1 < t0:
            return False

        # Preserve Pandas reference behaviour
        a0 = a1 + at * ((timeA - t0) % 86400)
        b0 = b1 + bt * ((timeB - t0) % 86400)

        # Calculate time of closest approach
        with np.errstate(divide="ignore", invalid="ignore"):
            mintime = -(
                a0[0] * at[0] - at[0] * b0[0]
                - (a0[0] - b0[0]) * bt[0]
                + a0[1] * at[1] - at[1] * b0[1]
                - (a0[1] - b0[1]) * bt[1]
            ) / np.sum(np.power(at - bt, 2))

        if np.isnan(mintime):
            mintime = 0
        elif np.isinf(mintime):
            mintime = (t1 - t0) % 86400

        mintime = max(mintime, 0)
        mintime = min(mintime, (t1 - t0) % 86400)

        # Determine vessel positions at closest approach
        positionA = a0 + mintime * at
        positionB = b0 + mintime * bt

        _, _, mindist = localGeod.inv(
            positionA[0], positionA[1],
            positionB[0], positionB[1]
        )

        return bool(mindist < distanceThreshold)

    # Register collision detection as a Spark UDF
    checkPair_udf = udf(checkPair, pstypes.BooleanType())

    # Retain collision pairs
    pairs = pairs.filter(checkPair_udf(
        col("A_Longitude"),
        col("A_Latitude"),
        col("A_SOG"),
        col("A_Heading"),
        col("A_ReportTime"),
        col("A_PredictionEnd"),
        col("B_Longitude"),
        col("B_Latitude"),
        col("B_SOG"),
        col("B_Heading"),
        col("B_ReportTime"),
        col("B_PredictionEnd")
    ))

    # Return the required collision DataFrame
    return pairs.select(
        col("A_MMSI").alias("A.MMSI"),
        col("A_DateTime").alias("A.DateTime"),
        col("B_MMSI").alias("B.MMSI"),
        col("B_DateTime").alias("B.DateTime")
    ).pandas_api()

def main():
    data = getData()

    partitions = partitionData(data)

    collisions = process(partitions)

    collisions = collisions.to_pandas()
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
