#set document(title: "DIA exercise – Ship collision detection")
#set page(paper: "a4", margin: (x: 24mm, y: 22mm), numbering: "1")
#set text(size: 12pt, lang: "en")
#set par(leading: 0.62em)

#align(center)[
  #text(size: 18pt, weight: "bold")[Ship collision detection] \
  TU Berlin · Data Integration and Large-scale Analysis · WiSe 2026/27
]

= 1. Pandas

- *Single-process search (1.1).* The search sorts reports chronologically and uses a binary search to find the last report within each report's lookahead. It considers that endpoint inclusive. It filters out same-vessel pairs, pairs where both vessels are stationary, and pairs whose swept latitude ranges are farther apart than a conservative allowance for 100 m. This reduces calls to the supplied `checkCollision` predicate, which makes the final decision. Results use ascending MMSI order for the two vessels.

- *Partitioning (1.2).* The sorted reports are split into blocks with nearly equal primary row counts. Each block also receives later reports through the latest ending lookahead in that block. The partition processes a pair only when it owns the earlier report, with MMSI breaking timestamp ties. This finds pairs whose intervals cross a block boundary and assigns each to one partition.

- *Multiprocessing (1.3).* A process pool runs the same detector on the blocks and concatenates the resulting pairs. Balancing primary report counts limits basic load imbalance. Candidate density can still vary by block, and copying overlapping rows and starting workers adds overhead. A single block runs directly, avoiding process startup.

*Validation.* The framework's comparison agreed on 6,356 report pairs from 22,160 retained reports. Exhaustive comparisons against the supplied predicate also matched on a 403-report sample and a separate 240-report synthetic workload.

#pagebreak()

= 2. PySpark

- *Preprocessing (2.1).* Spark SQL selects the six AIS fields, removes incomplete rows, parses the timestamps with the template's date-order convention, and keeps the first report per vessel and timestamp. Each observation competes at the adjacent minute grid points within its vessel's grid. The closest report wins and the later timestamp breaks an equal-distance tie, reproducing the template's limited nearest-neighbor resampling. The process keeps the winning reports' original times and uses a per-vessel window to cap each lookahead at the next retained report or five minutes.

- *Partitioning (2.2).* Each report is assigned to all five-minute time cells and latitude cells covered by its lookahead and padded latitude range. The latitude padding is conservative because one WGS84 degree of latitude is at least 110 km. Hash repartitioning by the two cell keys gives Spark smaller join groups and carries possible matches across cell boundaries.

- *Join and collision check (2.3).* A self-join uses both cell keys. A pair belongs to the later report's start cell and the first latitude cell shared by the two reports. These ownership rules prevent duplicate pairs when a report spans several cells. The join also requires overlapping lookahead intervals, distinct vessels, and at least one moving vessel. Arrow-backed UDFs batch the WGS84 calculations and apply the same closest-approach formula and strict 100 m cutoff as the pandas predicate.

*Validation.* The Spark results matched the pandas result for the full input. The retained preprocessing rows and lookahead values also agreed. Synthetic checks covered duplicates, resampling ties, long gaps, and pairs meeting at time and latitude cell boundaries.

#pagebreak()

= 3. Runtime and scalability

Timings include preprocessing, partitioning and collision detection through materialization of the pandas result. CSV reads, input frame construction and Spark JVM startup were outside the timed interval. Each reported time is the median of three runs on a Windows machine with an Intel Core Ultra 9 275HX. Pandas used eight workers for its parallel runs. Local Spark was limited to eight task slots and configured with 16 shuffle partitions.

The larger workloads combine copies of the original reports on distinct dates with distinct vessel identifiers. This increases the report count while keeping the density within active time and latitude cells comparable. All three methods agreed on the report pairs at every size.

#table(
  columns: (1.2fr, 1fr, 1fr, 1fr),
  align: (right, right, right, right),
  inset: 5pt,
  table.header([*Raw reports*], [*Pandas single*], [*Pandas parallel*], [*PySpark*]),
  [22,740], [2.573 s], [2.964 s], [6.863 s],
  [45,480], [5.069 s], [5.312 s], [9.272 s],
  [90,960], [10.909 s], [9.211 s], [15.370 s],
)

*Expectations and results.* We expected single-process pandas to lead on the small sample and parallel execution to improve as startup and scheduling costs were spread over more reports. At four times the input, multiprocessing took 16% less time than single-process pandas. Runtime grew by 4.24× for single-process pandas, 3.11× for multiprocessing and 2.24× for Spark. Spark had the smallest relative growth but the highest absolute time at every tested size, consistent with higher fixed costs on this local setup.

*Scaling limits.* Higher density within a time cell increases the number of candidate pairs. Pandas is bounded by the memory of one machine, with extra copies and serialization in the multiprocessing version. Spark can distribute preprocessing and joins across machines, but hot cells can produce skew and shuffle spill. Collecting all results on the driver also limits the size of the evaluation. The runs measure input-size scaling on one machine.

== Contribution statement

#table(
  columns: (2fr, 1fr, 1fr, 1fr),
  inset: 5pt,
  table.header([*Team member*], [*Task 1*], [*Task 2*], [*Task 3*]),
  [Pending name], [—], [—], [—],
)
