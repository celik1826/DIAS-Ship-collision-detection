// DIA exercise report, converted from the Jupyter notebook.
// Task 3.2 and the contribution percentages remain to be completed.
#set document(title: "DIA — Ship Collision Detection", author: ("Radimilahy Rado Nomena", "Kaan Celik"))
#set page(paper: "a4", margin: (x: 15mm, y: 15mm), numbering: "1")
#set text(font: "Libertinus Serif", size: 12pt, lang: "en")
#set par(justify: true, leading: 0.44em, spacing: 0.55em)
#set list(indent: 0pt, body-indent: 0.55em, spacing: 0.33em)
#show heading: set block(above: 0.9em, below: 0.5em)
#show heading.where(level: 1): set text(size: 14pt, weight: "bold")
#show heading.where(level: 2): set text(size: 12pt, weight: "bold")
#set table(stroke: (x: none, y: 0.4pt + luma(180)), inset: (x: 5pt, y: 3pt))

#align(center)[
  #text(size: 16pt, weight: "bold")[Data Integration and Large-scale Analysis] \
  *Alternative Exercise: Ship Collision Detection* \
  Technische Universität Berlin · Winter Semester 2026/2027 \
  Radimilahy Rado Nomena · Kaan Celik
]
#line(length: 100%, stroke: 0.5pt + luma(120))


= 1. Implementation with Pandas
== Task 1.1 Process Single-threaded
- Initially, we implemented a single-threaded brute-force algorithm that sequentially compares every unique pair of observations. However, this resulted in unnecessary comparisons between observations whose prediction intervals did not overlap and a quadratic time complexity of $O(n^2)$.
- To address this limitation, we implemented a temporal sweep algorithm by sorting observations chronologically and using binary search to determine the last possible candidate within each observation's prediction interval, including its endpoint.
- Observations belonging to the same vessel and pairs in which both vessels are stationary are excluded before performing the remaining collision checks sequentially. Detected collision pairs are returned in a DataFrame, with the two vessels ordered by ascending MMSI.
- We also attempted to further reduce the number of candidate pairs through latitude-based filtering. However, validation against the original brute-force algorithm revealed that this optimization could incorrectly exclude valid collision pairs, so it was discarded to preserve the completeness of the results.

== Task 1.2 Partitioning
- Initially, we used an EDA-driven time-based range partitioning strategy with equal-duration intervals, determining the number of partitions from the total observation period and average lookahead time. However, this strategy required repeated dataset filtering and introduced a considerable number of replicated observations.
- We therefore adopted chronological range partitioning with balanced primary row counts and forward overlap. If the partition count is not specified, it is dynamically determined based on the dataset size and available logical CPU cores, using approximately 2,048 observations as a partition sizing guideline.
- The chronologically ordered observations are divided into blocks containing approximately equal numbers of primary observations. Each block is extended to include subsequent observations up to and including the latest prediction endpoint of its primary observations.
- A candidate pair is processed only by the partition that owns the earlier observation, with MMSI breaking timestamp ties. This ensures that cross-boundary collisions are not missed while assigning each candidate pair to exactly one partition.
- We evaluated different partition counts and found that twice the number of available logical CPU cores reduced the median runtime by 5.20% compared to the default configuration. Given the marginal improvement and increased observation replication, we retained the original partition count heuristic.

== Task 1.3 Process Multi-threaded
- We use Python's multiprocessing module to distribute the collision detection workload across multiple worker processes. The number of workers is dynamically determined by taking the minimum of the available logical CPU cores and the number of partitions.
- Each partition is independently processed by a worker within the process pool. Although the primary observation counts are balanced, the computational workload may still vary between partitions depending on the number of potential collision candidates.
- If only one partition exists, collision detection is executed directly without creating a process pool, avoiding unnecessary process initialization and data serialization overhead.
- Finally, the resulting collision DataFrames are concatenated into a single DataFrame. The previously included duplicate removal step is no longer necessary due to the primary observation ownership strategy introduced in Task 1.2.


Both the single-threaded and multiprocessing implementations identified 2,935 unique collision pairs from 22,160 preprocessed observations. Comparing the complete resulting DataFrames confirmed their equivalence without requiring additional duplicate removal.

#pagebreak()

= 2. Implementation with Apache Spark (PySpark)
== Task 2.1 Pre-processing
- We follow the same feature selection and data cleaning approach as in the Pandas implementation but convert the resulting DataFrame into a native Spark DataFrame to perform subsequent transformations using Spark SQL.
- To implement nearest-neighbor resampling, we represent the timestamps numerically and determine their corresponding 60-second grid positions. Initially, we generated three neighboring grid positions per observation but reduced this to a maximum of two by considering only the immediately preceding and following grid positions, thereby avoiding the generation of unnecessary candidates.
- Using a window function, candidate observations are ranked for each vessel and grid position according to their temporal distance, with ties resolved in favor of the later observation. The nearest observation is selected, preserving its original timestamp, and duplicate observations introduced during resampling are removed.
- The lookahead time is calculated using a window function that identifies the next observation of the same vessel. It corresponds to the time difference between consecutive observations, capped at 300 seconds, with the maximum value assigned when no subsequent observation exists. Finally, the resulting DataFrame is converted back into a Pandas API on Spark DataFrame.

The correctness of the implementation was validated against the original Pandas preprocessing, producing equivalent results for all 22,160 observations.

== Task 2.2 Partitioning
- We retain the underlying principle of time-based partitioning from the Pandas implementation but employ a Spark-specific strategy using a single distributed DataFrame instead of creating separate DataFrames for each partition.
- Initially, we dynamically determined the partition count based on the total observation period and average lookahead time. However, calculating these statistics required an additional Spark execution step, so we switched to fixed-duration intervals of 300 seconds, corresponding to the maximum lookahead time. This reduced the measured runtime by 12.94% while preserving the collision results.
- For each observation, we determine its initial partition based on its timestamp and its last relevant partition based on the end of its prediction interval. Observations crossing partition boundaries are replicated across the relevant partitions, with the original partition identifier retained to prevent redundant comparisons. The resulting DataFrame is hash-partitioned by partition identifier to facilitate subsequent partition-based joins.
- We also considered combining temporal and spatial partitioning using latitude ranges. However, this strategy was discarded due to the risk of excluding valid collision pairs, as demonstrated by our earlier latitude-based filtering experiments.

== Task 2.3 Process
- Initially, we generated candidate pairs by joining the complete partitioned DataFrame with itself. To reduce the intermediate join workload, we restricted one side of the join to observations belonging to their original partitions and introduced chronological ordering. This ensures that each candidate pair is processed only in the original partition of the later observation and reduced the measured runtime by 17.93%.
- The eligibility conditions are applied directly during the self-join to eliminate observation pairs that cannot result in a collision before performing geographical calculations. The resulting pairs are arranged in ascending MMSI order to maintain a consistent representation of vessels A and B.
- We define an internal helper function to determine whether two vessels are on a collision course. Following the mathematical principles of the provided collision detection function, it calculates movement vectors, synchronizes vessel positions within their common prediction interval and determines their closest approach.
- The internal function is registered as a User-Defined Function (UDF), allowing Spark to perform collision calculations across its distributed partitions. Only pairs satisfying the collision threshold are retained, and the required MMSI and timestamp columns are returned as a Pandas API on Spark DataFrame.
- We also attempted to precompute movement vectors before the self-join and cache the resulting DataFrame to avoid repeated geographical calculations. However, despite the theoretical reduction in computations, the benchmark did not complete within five minutes, so this optimization was discarded.


The final PySpark implementation produces identical results to both Pandas implementations, identifying 2,935 unique collision pairs from 22,160 preprocessed observations.

#pagebreak()

= 3. Comparison
== Task 3.1 Runtime
The runtime was evaluated on the complete dataset of 22,160 preprocessed observations using a Windows machine with eight logical CPU cores and 8 GB of RAM. The measurements include data loading, preprocessing, partitioning where applicable, collision detection and materialization of the results, excluding Spark JVM initialization. Each implementation was executed three times, and the median runtime was used for comparison.
#table(
  columns: (1.8fr, 1fr, 0.8fr),
  align: (left, right, right),
  table.header([*Implementation*], [*Median runtime (s)*], [*Speedup*]),
  [Pandas single-threaded], [27.60], [1.00×],
  [Pandas multi-threaded], [13.37], [2.06×],
  [PySpark], [30.20], [0.91×],
)


We expected the Pandas multi-threaded implementation to outperform the single-threaded implementation by distributing the computational workload across multiple CPU cores. Although PySpark is designed for distributed data processing, we expected its additional scheduling, serialization and data shuffling overhead to limit its performance advantage on a relatively small dataset processed on a single machine.

The measured runtimes match our expectations. Pandas multi-threaded achieved the best performance, reducing execution time by 51.56% compared to single-threaded Pandas. PySpark was 9.42% slower than single-threaded Pandas, suggesting that its additional processing overhead outweighs the benefits of distributed execution in this experimental setting. All three implementations consistently identified the same 2,935 collision pairs.

== Task 3.2 Scalability

_=>Results and interpretation to be added after the scalability benchmark._

= 4. Contribution Statement

#table(
  columns: (2fr, 1fr, 1fr, 1fr),
  align: (left, center, center, center),
  table.header(
    [*Team member*], [*Task 1*], [*Task 2*], [*Task 3*]
  ),
  [Radimilahy Rado Nomena], [20%], [80%], [50%],
  [Kaan Celik], [80%], [20%], [50%],
)
