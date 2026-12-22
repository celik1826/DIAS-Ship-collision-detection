
"""
Data Integration and Large-scale Analysis Exercise 2026/2027
Technische Universitaet Berlin

@author{ywcb00}

Adapted from Robertas Jurkus et al.
https://github.com/RobJur/rnn-vessels-trajectory-prediction
https://doi.org/10.1016/j.engappai.2023.106448
"""

import glob
import multiprocessing as mp
import numpy as np
import pandas as pd
from pyproj import Geod


RESAMPLE_FREQUENCY = '60s'
DISTANCE_THRESHOLD = 100 # meters
LOOKAHEAD_TIME = pd.Timedelta(5 * 60, "sec")

def loadData() -> pd.DataFrame:
    # === Data Loading ===
    # Path to the data (folders)
    path = ['data']
    print(f'=== Reading AIS data from the following paths: {", ".join(path)} ===')
    frames = []
    for p in path:
        # Get data file names
        allFiles = glob.glob(p + "/*.csv")
        for filename in allFiles:
            dfFile = pd.read_csv(filename, header=0, sep=',', index_col=None)
            frames.append(dfFile)
    # Concatenate all data into one DataFrame
    data = pd.concat(frames)
    return data

def preprocess(data: pd.DataFrame) -> pd.DataFrame:
    # === Data Transformations ===
    print(f'=== Transforming the data (i.e., feature selection, resampling, etc.) ===')
    # select interested features
    data = data[["MMSI", "# Timestamp", "Longitude", "Latitude", "SOG", "Heading"]]
    data = data.dropna()
    data = data.drop_duplicates()
    data['DateTime'] = pd.to_datetime(data['# Timestamp'])
    # resample the data with the specified frequency
    data = data.groupby("MMSI").apply(lambda dfGroup: dfGroup.drop_duplicates(subset=['DateTime'])
            .set_index("DateTime").resample(RESAMPLE_FREQUENCY).nearest(limit=1).dropna(how='all')
        ).drop_duplicates().reset_index(drop=True)
    # retain original timestamp as datetime type
    data['DateTime'] = pd.to_datetime(data['# Timestamp'])
    data = data.drop_duplicates() # resampling strategy 'nearest' might duplicate entries

    data.sort_values(["MMSI", "DateTime"], inplace=True)
    lookaheadTimesList = list()
    for idx, (vIdx, vessel) in enumerate(data.iterrows()):
        lookaheadTime = LOOKAHEAD_TIME
        if(idx < (data.shape[0] - 1) and vessel["MMSI"] == data.iloc[idx+1]["MMSI"]):
            reportDiffTime = data.iloc[idx+1]["DateTime"] - vessel["DateTime"]
            lookaheadTime = min(lookaheadTime, reportDiffTime)
        lookaheadTimesList.append(lookaheadTime)
    data["LookaheadTime"] = lookaheadTimesList

    return data

def getData() -> pd.DataFrame:
    data = loadData()
    data = preprocess(data)
    return data

# convert knots to meters per second
def ktsToMps(velocityKnots):
    return velocityKnots * 1_852 / (60 * 60)

geod = Geod(ellps='WGS84', proj="utm", zone=33)
def getFuturePosition(p, azi, dist):
    futLon, futLat, bckAzi = geod.fwd(p[0], p[1], azi, dist)
    return np.array([futLon, futLat])

def distanceBetweenCoordinates(thisPos, thatPos):
    azi12, azi21, dist = geod.inv(thisPos[0], thisPos[1], thatPos[0], thatPos[1])
    return dist

def checkCollision(vesselA, vesselB):
    if(vesselA["MMSI"] == vesselB["MMSI"]):
        return None # avoid detecting self-collisions (A -> A)
    if(vesselA["SOG"] == 0 and vesselB["SOG"] == 0):
        return None # not moving vessels are not in a collision situation

    # coordinate positions of both vessels
    a1 = np.array([vesselA["Longitude"], vesselA["Latitude"]])
    b1 = np.array([vesselB["Longitude"], vesselB["Latitude"]])

    # get change in position after one second
    at = getFuturePosition(a1, vesselA["Heading"], ktsToMps(vesselA["SOG"])) - a1
    bt = getFuturePosition(b1, vesselB["Heading"], ktsToMps(vesselB["SOG"])) - b1
    # minimum and maximum time bounds to consider
    t0 = max(vesselA["DateTime"], vesselB["DateTime"])
    t1 = min(vesselA["DateTime"] + vesselA["LookaheadTime"], vesselB["DateTime"] + vesselB["LookaheadTime"])
    if(t1 < t0):
        return None # no collision during considered time range
    # positions at time t0
    a0 = a1 + at * (t0 - vesselA["DateTime"]).total_seconds()
    b0 = b1 + bt * (t0 - vesselB["DateTime"]).total_seconds()
    with np.errstate(divide='ignore', invalid='ignore'):
        # obtain time of minimum distance (in seconds from t0)
        # adapted from https://codepen.io/sveinatle/pen/OPqLKE
        mintime = -(a0[0]*at[0] - at[0]*b0[0] - (a0[0]-b0[0])*bt[0] + a0[1]*at[1] - at[1]*b0[1] - (a0[1]-b0[1])*bt[1]) / np.sum(np.power(at - bt, 2))
    # vessels sail parallel to each other
    if(np.isnan(mintime)):
        mintime = 0
    elif(np.isinf(mintime)):
        mintime = (t1 - t0).seconds
    mintime = max(mintime, 0) # if minimum distance is in the past, check current state
    mintime = min(mintime, (t1 - t0).seconds) # cap by maximum look ahead time
    # calculate minimum distance between vessels
    mindist = distanceBetweenCoordinates(a0 + (mintime * at), b0 + (mintime * bt))
    return (mindist < DISTANCE_THRESHOLD) # collision detected

def processSingleThreaded(aisData: pd.DataFrame) -> pd.DataFrame:
    columns = ["A.MMSI", "A.DateTime", "B.MMSI", "B.DateTime"]
    resultTypes = dict(zip(columns, [aisData["MMSI"].dtype, aisData["DateTime"].dtype] * 2))
    if len(aisData) < 2:
        return pd.DataFrame(columns=columns).astype(resultTypes)

    # sweep over time: a later report can only overlap if it starts before this lookahead ends
    data = aisData.sort_values(["DateTime", "MMSI"])
    times = data["DateTime"].to_numpy()
    endTimes = (data["DateTime"] + data["LookaheadTime"]).to_numpy()
    lastCandidates = times.searchsorted(endTimes, side="right")
    vessels = data["MMSI"].to_numpy()
    speeds = data["SOG"].to_numpy()
    latitudes = data["Latitude"].to_numpy()
    # latitude band each vessel covers during its lookahead (same linear motion as checkCollision)
    _, nextLatitudes, _ = geod.fwd(
        data["Longitude"].to_numpy(), latitudes, data["Heading"].to_numpy(), ktsToMps(speeds)
    )
    lookaheadSeconds = data["LookaheadTime"].dt.total_seconds().to_numpy()
    endLatitudes = latitudes + (nextLatitudes - latitudes) * lookaheadSeconds
    lowLatitudes = np.minimum(latitudes, endLatitudes)
    highLatitudes = np.maximum(latitudes, endLatitudes)
    # one degree of WGS84 latitude is at least 110 km, so this margin never drops a pair
    latitudeMargin = DISTANCE_THRESHOLD / 110_000
    # partitions own their leading rows; trailing rows are only candidates
    primaryCount = aisData.attrs.get("collision_primary_count", len(data))
    reports = data.to_dict("records")
    collisions = []

    for i in range(primaryCount):
        j = slice(i + 1, lastCandidates[i])
        # cheap vectorized filters before the exact (and expensive) checkCollision
        candidates = (
            (vessels[i] != vessels[j])
            & ((speeds[i] != 0) | (speeds[j] != 0))
            & (lowLatitudes[i] <= highLatitudes[j] + latitudeMargin)
            & (lowLatitudes[j] <= highLatitudes[i] + latitudeMargin)
        )
        for offset in np.flatnonzero(candidates):
            reportA, reportB = reports[i], reports[i + 1 + offset]
            # consistent pair orientation: the smaller MMSI is always vessel A
            if reportA["MMSI"] > reportB["MMSI"]:
                reportA, reportB = reportB, reportA
            if checkCollision(reportA, reportB):
                collisions.append(
                    (reportA["MMSI"], reportA["DateTime"], reportB["MMSI"], reportB["DateTime"])
                )

    return pd.DataFrame.from_records(collisions, columns=columns).astype(resultTypes)

def partitionData(data: pd.DataFrame, numPartitions: int | None) -> list[pd.DataFrame]:
    if numPartitions is None:
        # one partition per core, but not so many that process overhead dominates small inputs
        numPartitions = min(mp.cpu_count(), max(1, (len(data) + 2047) // 2048))
    if numPartitions < 1:
        raise ValueError("numPartitions must be positive")
    if data.empty:
        return [data.copy()]

    # equal-sized time ranges of primary rows; LOOKAHEAD_TIME bounds the overlap between them
    data = data.sort_values(["DateTime", "MMSI"])
    times = data["DateTime"].to_numpy()
    endTimes = (data["DateTime"] + data["LookaheadTime"]).to_numpy()
    numPartitions = min(numPartitions, len(data))
    partitionSize, remainder = divmod(len(data), numPartitions)
    partitions = []
    start = 0
    for i in range(numPartitions):
        stop = start + partitionSize + (i < remainder)
        # include every later report that can overlap any primary report
        end = times.searchsorted(endTimes[start:stop].max(), side="right")
        partition = data.iloc[start:end].copy()
        # only primary rows start pairs, so overlapping rows never yield duplicates
        partition.attrs["collision_primary_count"] = stop - start
        partitions.append(partition)
        start = stop
    return partitions

def processMultiThreaded(partitions: list[pd.DataFrame]):
    if not partitions:
        return processSingleThreaded(pd.DataFrame({
            "MMSI": pd.Series(dtype="int64"),
            "DateTime": pd.Series(dtype="datetime64[ns]"),
        }))
    if len(partitions) == 1:
        return processSingleThreaded(partitions[0]) # skip process start-up overhead

    # partitions are independent, so the results only need to be concatenated
    with mp.Pool(processes=min(len(partitions), mp.cpu_count())) as pool:
        results = pool.map(processSingleThreaded, partitions)
    return pd.concat(results, ignore_index=True)

def main():
    data = getData()

    collisions1 = processSingleThreaded(data)

    partitions = partitionData(data, None)
    collisions2 = processMultiThreaded(partitions)

    collisions1 = collisions1.sort_values(["A.MMSI", "A.DateTime", "B.MMSI", "B.DateTime"]).reset_index(drop=True)
    collisions2 = collisions2.sort_values(["A.MMSI", "A.DateTime", "B.MMSI", "B.DateTime"]).reset_index(drop=True)
    collisionsDiff = collisions1.compare(collisions2)
    if(collisionsDiff.empty):
        print("Single-threaded results and multi-threaded results are equivalent.")
    else:
        print(f'ERROR: Multi-threaded results differ from single-threaded results.\n Difference:\n{collisionsDiff}')
        exit(-1)

    collisions1.to_pickle("collisions_pandas.pkl")

if __name__ == "__main__":
    main()
