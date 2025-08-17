# Results  
## Частина 1  
![alt text](./img/p_1_read_csv.png)

- Job 0 and Job 1 - Reading the CSV. Spark reads your CSV dataset in two separate jobs.  
Because Spark first infers schema one job scans data to guess types.  
Then Spark reads data again with that schema - second job actually loads the dataset.  
- Job 2. This is the first full run of your pipeline. Nothing cached yet, so Spark must read the CSV and shuffle.  
- Job 3. Executes the aggregation (groupBy ... count) and the second filter (where("count > 2")).  
Shuffle for preparing collect().  
- Job 4. Final processing for collect().  
The reason Spark UI shows multiple Jobs instead of one because Adaptive Query Execution (AQE) makes Spark re-run the query multiple times with different optimized plans.  

## Частина 2  
![alt text](./img/p_2_intermediate_step.png)  

Each collect() triggered three jobs, because AQE (Adaptive Query Execution) is enabled and Spark re-optimizes after each run.  
Spark re-executes again using AQEShuffleRead (final optimized plan).  
So one logical collect() action = 3 physical jobs in Spark UI.  
Adaptive Query Execution (AQE) is a feature in Spark SQL (since Spark 3.0) that allows Spark to dynamically optimize a query while it is running.  
Normally, Spark builds a physical plan before execution. But with AQE Spark runs parts of the query, collects runtime statistics  
rewrites the plan to be more efficient, continues running with the improved plan.  
This means Spark may re-run some stages or even the whole job if it discovers a better execution strategy.  

## Частина 3  
![alt text](./img/p_3_cache.png)  

First collect Spark computes the pipeline, and writes results into cache.  
Second collect Spark doesn’t recompute the pipeline. It just scans the cached in-memory table (InMemoryTableScan).  
The second collect() skips all expensive recomputation. It just reads from memory.  
Even though data is cached, Spark still needs to scan the cached RDD partitions.  
Apply the new filter (count > 2) in parallel and send the data to the driver for collect().  
With Adaptive Query Execution (AQE) enabled Spark often executes the query plan in multiple iterations to refine partitioning, even for cached data.  
So, without cache the second collect() starts again from Scan csv and with cache the second collect() starts from InMemoryTableScan.  
Without cache the second collect() retriggered the entire lineage (CSV - filter - groupBy - shuffle - count), AQE caused it to run 3 times.  
With cache the second collect() skips all expensive recomputation, it just reads from memory. AQE still optimizes, but Spark doesn’t need the “extra initial job” that scanned CSV again. So instead of 3 jobs, the second collect takes only 2. That’s why 1 job less overall.
