
# Context

The automated benchmark definitions provides a framework for evaluating and comparing feature branches and catching regressions prior letting them into the master branch.

To be able to run local benchmarks you need `redisbench_admin>=0.1.64` [[tool repo for full details](https://github.com/redis-performance/redisbench-admin)] and the benchmark tool specified on each configuration file . You can install redisbench-admin via PyPi as any other package. 
```
pip3 install redisbench_admin>=0.1.64
```

**Note:** to be able to run remote benchmarks triggered from your machine you need `terraform`.

Bellow, we dive deeper into the benchmark definition file.

# Benchmark definition

Each benchmark requires a benchmark definition yaml file to present on the current directory. 
A benchmark definition will then consist of:

- mandatory test name (`name`), which must be unique across all the benchmark definition files of a run. If two files share the same `name`, both files and the test name are logged as an error, none of the definitions with that name is run, and `run-local`/`run-remote` exit with a non-zero code (immediately when `--fail_fast` is set, otherwise after running the remaining tests).

- optional db configuration (`dbconfig`) with the proper dataset definition. If no db config is passed then no dataset is loaded during the system setup. You can specify both local ( path to rdb ) and remote rdb files ( example: ` "https://s3.amazonaws.com/benchmarks.redislabs/redistimeseries/tsbs/datasets/devops/functional/scale-100-redistimeseries_data.rdb"`. As soon as you run the benchmark one on your machine the remote URL is translated to a local path `./datasets/<filename>` within the benchmarks folder. **Please do not push large RDB files to git!!!.**

- mandatory client configuration (`clientconfig`) specifing the parameters to pass to the benchmark tool tool. The properties allowed here are: `tool`, `min-tool-version`, `tool_source`, `parameters`. If you don't have the required tools and the `tool_source` property is specified then the benchmark client will be downloaded once to a local path `./binaries/<tool>`. 

- optional ci remote definition (`remote`), with the proper terraform deployment configurations definition. The properties allowed here are `type` and `setup`. Both properties are used to find the proper benchmark specification folder within [redis-performance/testing-infrastructure](https://github.com/redis-performance/testing-infrastructure). As an example, if you specify ` - type: oss-standalone` and `- setup: redistimeseries-m5` the used terraform setup will be described by the setup at [`testing-infrastructure/tree/terraform/oss-standalone-redistimeseries-m5`](https://github.com/redis-performance/testing-infrastructure/tree/master/terraform/oss-standalone-redistimeseries-m5)

- optional list of setups (`setups`) to run the benchmark on. Each name must match a setup `name` under `spec.setups` in the defaults file (`--defaults_filename`, `defaults.yml` by default). A setup name that is not defined there is skipped and logged as an error listing the available setups; the run still executes the test on its known setups but is marked as failed: `run-local`/`run-remote` exit with a non-zero code (immediately when `--fail_fast` is set, otherwise after running the remaining tests). A test that does not list any setup runs on a default `oss-standalone` setup.

- optional KPIs definition (`kpis`), specifying the target upper or lower bounds for each relevant performance metric. If specified the KPIs definitions constraints the tests passing/failing. 

- optional metric exporters definition ( `exporter`: currently only `redistimeseries`), specifying which metrics to parse after each benchmark run and push to remote stores.

- optional `metadata` map (or `metadata.labels` map), whose key/values are added as labels to every time-series pushed for the benchmark. The same `metadata` section is honored in the `--exporter-spec-file` of `redisbench-admin export` (see [export.md](export.md)), with `--extra-tags` taking precedence on clashing keys.

Sample benchmark definition:
```yml
version: 0.2
name: "json_get_sub_doc_pass_100_json"
description: "JSON.GET pass-100 sub_doc.sclr || {Full document: pass-100.json} https://oss.redislabs.com/redisjson/performance/"
remote:
 - type: oss-standalone
 - setup: redisearch-m5d
dbconfig:
  - dataset: "https://s3.amazonaws.com/benchmarks.redislabs/redisjson/performance.docs/performance.docs.rdb"
clientconfig:
  - tool: redis-benchmark
  - min-tool-version: "6.2.0"
  - parameters:
    - clients: 16
    - requests: 2000000
    - threads: 2
    - pipeline: 1
    - command: 'JSON.GET pass-100 sub_doc.sclr'
exporter:
  redistimeseries:
    break_by:
      - version
      - commit
    timemetric: "$.StartTime"
    metrics:
      - "$.Tests.Overall.rps"
      - "$.Tests.Overall.avg_latency_ms"
      - "$.Tests.Overall.p50_latency_ms"
      - "$.Tests.Overall.p95_latency_ms"
      - "$.Tests.Overall.p99_latency_ms"
      - "$.Tests.Overall.max_latency_ms"
      - "$.Tests.Overall.min_latency_ms"

```

## CPU consumption

Local and remote benchmark reports include the Redis server CPU consumed while
the client workload ran. The value is stored under `Measurements` in the JSON
result artifact:

```json
{
  "Measurements": {
    "total_shards_used_cpu_pct": 250.0,
    "shards_count": 4,
    "shards_cpu_usage_min_pct": 40.0,
    "shards_cpu_usage_max_pct": 90.0,
    "shards_cpu_usage_avg_pct": 62.5,
    "shards_cpu_usage_median_pct": 60.0
  }
}
```

Each shard is represented by the 75th percentile of its CPU usage intervals
sampled from Redis `INFO`. The report preserves `total_shards_used_cpu_pct`, the
sum of those per-shard values, and adds their minimum, maximum, average, and
median to show the distribution across shards. `shards_count` is the number of
shards that contributed a valid p75 CPU value to those calculations. The total
can exceed 100% on a multi-shard deployment; each distribution metric describes
one shard and can also exceed 100% when a Redis process uses multiple CPU cores.
A report omits the measurements when the run is too short to produce two
samples. Remote benchmarks also report them when they reuse an existing
environment because the sampler is reset independently before every benchmark.
Benchmark definitions can export or compare them through JSONPath like other
result metrics:

```yml
exporter:
  redistimeseries:
    metrics:
      - "$.Measurements.total_shards_used_cpu_pct"
      - "$.Measurements.shards_count"
      - "$.Measurements.shards_cpu_usage_min_pct"
      - "$.Measurements.shards_cpu_usage_max_pct"
      - "$.Measurements.shards_cpu_usage_avg_pct"
      - "$.Measurements.shards_cpu_usage_median_pct"
  comparison:
    metrics:
      - "$.Measurements.shards_cpu_usage_max_pct"
    mode: lower-better
```

## Concurrent background client

A benchmark can run a second benchmark client alongside its primary client by
defining `background_clientconfig`. Supported background tools are
`memtier_benchmark` and `redis-benchmark` (they must also be in the configured
allowed-tools list); tools that require a results file, such as `ftsb_*` or
`tsbs_*`, are rejected. The primary client's result is the benchmark report and the
only source for KPIs. The background client does not produce, transfer, or
post-process a report, and its normal output is discarded to minimize overhead.

Both clients are part of one benchmark run: a non-zero exit status from either
client fails the run. The background client starts first and both processes
then run concurrently.

The background workload must be bounded and configured to finish within the
primary client's expected duration. The runner waits for both clients, so a
background workload that outlives the primary extends CPU collection and the
reported client-tool duration. A warning is logged when the primary finishes
first. If the primary fails, the background client is terminated immediately.

For example, this runs a fixed number of HSET operations at a controlled rate
while measuring only the time-limited query workload:

```yml
clientconfig:
  benchmark_type: mixed
  tool: memtier_benchmark
  arguments: "--test-time 180 -c 16 -t 4 --command 'FT.SEARCH idx ...'"

background_clientconfig:
  tool: memtier_benchmark
  arguments: "-c 1 -t 1 --requests 99875 --rate-limiting 555 --command 'HSET __key__ update_date_ts 1450000000'"
```

`benchmark_type: mixed` describes the dataset lifecycle: the benchmark mutates
the dataset and therefore must not be treated as read-only for environment
reuse. It is independent of whether one client mixes several commands or two
separate clients generate the read and write traffic.

## Capping Redis `maxmemory` (`dbconfig.maxmemory_pct`, `--maxmemory-pct`)

A benchmark whose dataset outgrows the DB host normally ends with the kernel OOM
killer, which can leave the host unresponsive and the run without results. To get
Redis OOM errors instead, a benchmark can ask for `maxmemory` to be capped to a
percentage of the host memory:

```yml
dbconfig:
  - maxmemory_pct: 80
  - tool: ftsb_redisearch
  # ...
  - init_commands:
    - '"FT.CREATE" "idx" ...'
```

The same can be set for a whole run with `--maxmemory-pct <N>` ( on both
`run-local` and `run-remote` ), which takes precedence over the spec field.
`--maxmemory-pct 0` disables the cap even for benchmarks whose spec asks for one.

- this is opt-in. With neither the flag nor the spec field set, nothing is sent to
  Redis and `maxmemory` keeps whatever the server was started with.
- the host budget is `N%` of `total_system_memory`; the remaining `(100 - N)%`
  is the headroom left for the OS and the benchmark tooling, so pick `N` with the
  host size in mind. That budget is split evenly across the shards, as every topology redisbench-admin
  spins up places all of its primaries on the same DB host: on an `oss-cluster`
  with 4 shards and `maxmemory_pct: 80`, each shard gets 20% of the host.
- it is applied once the DB is up, before the data load ( `dbconfig` preload tool
  or `dataset` rdb ) and before the `init_commands`, whatever the
  `create_before_load` ordering. An rdb that the local runner loads when it starts
  `redis-server` is loaded before the cap; if it is already above it, a warning is
  logged and writes are rejected or keys evicted as per `maxmemory-policy`.
- it only ever lowers the limit: a shard already started with a non-zero
  `maxmemory` at or below its share keeps it. What was done is logged per shard.
- `total_system_memory` is the memory of the host as Redis reports it, **not** a
  cgroup / container memory limit. When Redis runs in a container with a memory
  limit below the host memory, size the percentage accordingly, or set
  `maxmemory` explicitly via `dbconfig.configuration-parameters` instead.
- an invalid spec value ( not an integer in `[0, 100]` ) is logged as a warning and
  no cap is applied, it does not fail the run. An invalid `--maxmemory-pct` is
  rejected on the command line.
- a test that reuses the environment of a previous test keeps the cap that was
  applied when that environment was spun up.
- the cap is applied with `CONFIG SET` and is not reverted at the end of the run.
  When pointing redisbench-admin at a server it did not start ( e.g.
  `--skip-redis-spin` / `--skip-db-setup` ), the lowered `maxmemory` stays on
  that server afterwards.

## Secondary index build time (`Measurements.index_time_secs`)

Before handing over to the client tool, the runners always block until every
RediSearch secondary index reports `indexing: 0`, so that no benchmark ever runs
against a half built index. That wait is now timed, and the duration is recorded
as `index_time_secs` / `index_time_ms` under `Measurements` on the benchmark
results, reachable from the `exporter` and `comparison` sections via jsonpath
like any client tool metric:

```yml
exporter:
  redistimeseries:
    metrics:
      - "$.Measurements.index_time_secs"
  comparison:
    metrics:
      - "$.Measurements.index_time_secs"
    mode: lower-better
    baseline-branch: master
```

What decides whether the number is meaningful is *when* the index gets created
relative to the documents:

- **documents first, index second** -- `FT.CREATE` in `dbconfig.init_commands`
  with the documents coming from the `dbconfig` preload tool ( the dominant
  pattern in the RediSearch specs ) or from `dbconfig.dataset` ( rdb ). Both run
  before the `init_commands`, so RediSearch registers a background scan and
  `index_time_secs` is its wall clock time. Pair it with `check.keyspacelen`,
  which runs in between, to enforce the ordering. See
  [tests/test_data/search-background-indexing.yml](../tests/test_data/search-background-indexing.yml).
- **index first, documents second** -- the documents are ingested by the
  `clientconfig` tool, or `SEARCH_CLUSTERSET` / `SEARCH_CREATE_BEFORE_LOAD` says
  to run `init_commands` before the data load. RediSearch registers no scan at
  all when the keyspace is empty, indexing happens inline with the writes, and
  **no measurement is recorded**: the metric is absent rather than 0, so a
  benchmark that does not build an index in the background produces no
  datapoint instead of a misleading one.

The ordering is normally an environment decision ( `SEARCH_CREATE_BEFORE_LOAD`,
falling back to whether `SEARCH_CLUSTERSET` is set at all -- see
[`search_create_before_load`](../redisbench_admin/utils/utils.py) ), since it's
usually the same for every benchmark a given CI job runs. A benchmark that
needs the opposite ordering from the job running it can override this
explicitly with `dbconfig.create_before_load` ( `true` / `false` ), which takes
precedence over both env vars -- a benchmark's own requirement shouldn't depend
on how the job invoking it happens to be wired:

```yml
dbconfig:
  - create_before_load: false
  - tool: ftsb_redisearch
  # ...
```

Strictly, an absent measurement means *no index build outlived the first
`FT.INFO` round trip*, which is the same thing in practice but not identical: a
genuine background scan over a tiny keyspace can finish before the first poll and
be reported the same way as the index-first case.

Notes:

- `FT.INFO` is polled once per second while indexing is in progress, overridable
  with `SEARCH_INDEXING_POLL_INTERVAL_SECS`, or per benchmark with
  `dbconfig.indexing_poll_interval_secs` ( takes precedence over the env var, same
  as `create_before_load` above ):

  ```yml
  dbconfig:
    - indexing_poll_interval_secs: 0.1
    - tool: ftsb_redisearch
    # ...
  ```

  Kept coarse on purpose: `FT.INFO` takes the spec lock, and polling harder would
  perturb the thing being measured. The recorded duration runs until the first
  poll that observes `indexing: 0`, so it is an upper bound quantised to that
  interval -- a benchmark whose build is only a second or two long may need a
  tighter interval to get a meaningful measurement at all.
- the clock starts when the `init_commands` return, not at the `FT.CREATE` itself.
  With the index created by the last init command those are the same instant; with
  further commands after it, their duration lands outside the measurement.
- the wait is bounded by `SEARCH_INDEXING_TIMEOUT_SECS` ( 3 hours by default, far
  above any real build so that it only catches a genuine hang ) and raises when
  exceeded, naming the index and its last observed `indexing` value.
  A value that cannot be read as a number is treated as still indexing rather
  than as done, so an unexpected reply surfaces as that timeout instead of a
  bogus fast measurement.
- the wait covers every index returned by `FT._LIST`, so with more than one
  index the duration is until the last one finished.
- only `redis_conns[0]` is polled. On `oss-cluster` that is enough because
  `FT.INFO` is served by the coordinator, which aggregates `indexing` as a sum
  across shards ( `InfoField_WholeSum` in `src/coord/info_command.c` ), so
  `indexing: 0` means every shard finished. This single-connection behaviour
  predates the measurement.
- the measurement is only taken when the db is spun up. A test that reuses the
  environment of a previous test records none.
- this is a measurement, not a gate. Nothing here fails a run.

## Extra INFO fields at the end of the run (`info_metrics`)

A benchmark can ask for Redis `INFO` fields that are not collected by default, for
example a RediSearch counter that explains a result. After the benchmark completes the
runners read them once, log them as `INFO metrics: {...}`, and export them with the
other end of run metrics (`used_memory`, the CPU summary) to RedisTimeSeries.

```yml
info_metrics:
  - section: search_vector_index
    fields:
      - search_hnsw_direct_main_thread_insertions
      - search_tiered_index_frontend_buffer_size
```

- `section` is the `INFO` section as the server reports it. A module prefixes both its
  sections and its fields with its name, as in `INFO search_vector_index`.
- The metric name is `<section>_<field>`, and numeric scalar values are summed across
  shards (a dict-valued field is flattened per shard instead, as for the other INFO
  metrics).
- Only numeric fields are collected. A section or field the server does not report is
  left out, and a malformed entry, a value that is not a list, or an error while reading `INFO` is
  logged as a warning, so this never fails a run. If one shard of a cluster fails to
  answer, the values of the other shards are still reported.
- The values are read after the client tool finished, so they describe the whole run
  (counters accumulate from the start of the server).

# Running benchmarks

The benchmark automation currently allows running benchmarks in various environments:

- completely locally, if the framework is supported on the local system.

- on AWS, distributing the tasks to multiple EC2 instances as defined on each benchmark specification. To run a benchmark on AWS you additionally need to have a configured AWS account. The application is using the boto3 Python package to exchange files through S3 and create EC2 instances. Triggering of this type of benchmarks can be done from a local machine or via CI on each push to the repo. The results visualization utilities and credentials should have been provide to each team member.

## Run benchmarks locally 

To run a benchmark locally call the `make benchmark` rule.
The `redisbench-admin` tool will detect if all requirements are set and if not will download the required benchmark utilities. 

## Run benchmarks remotely on steady stable VMs with sustained performance

To run a benchmark remotely call  `make benchmark REMOTE=1`. 

Some considerations:
- To run a benchmark on AWS you additionally need to have a configured AWS account. You can easily configure it by having the `AWS_ACCESS_KEY_ID`, `AWS_DEFAULT_REGION`, `AWS_SECRET_ACCESS_KEY` variables set.
- You are required to have EC2 instances private key used to connect to the created EC2 instances set via the `EC2_PRIVATE_PEM` environment variable. 
- The git sha, git actor, git org, git repo, and git branch information are required to properly deploy the required EC2 instances. By default that information will be automatically retrieved and can be override by passing the corresponding arguments. 
- Apart from relying on a configured AWS account, the remote benchmarks require terraform to be installed on your local system. Within `./remote/install_deps.sh` you find automation to easily install terraform on linux systems.
- Optionally, at the end of each remote benchmark you push the results json file to the `ci.benchmarks.redislabs` S3 bucket. The pushed results will have a public read ACL. 
- Optionally, at the end of each remote benchmark you can chose the export the key metrics of the benchmark definition to a remote storage like RedisTimeSeries. To do so, you will need the following env variables defined (`PERFORMANCE_RTS_AUTH`, `PERFORMANCE_RTS_HOST`, `PERFORMANCE_RTS_PORT`) or to pass the corresponding arguments.
- By default all benchmark definitions will be run.
- Each benchmark definition will spawn one or multiple EC2 instances as defined on each benchmark specification 
a standalone redis-server, copy the dataset and module files to the DB VM and make usage of the tool to run the query variations. 
- After each benchmark the defined KPIs limits are checked and will influence the exit code of the runner script. Even if we fail a benchmark variation, all other benchmark definitions are run.
- At the end of each benchmark an output json file is stored with this benchmarks folder and will be named like `<start time>-<deployment type>-<git org>-<git repo>-<git branch>-<test name>-<git sha>.json`
- In the case of a uncaught exception after we've deployed the environment the benchmark script will always try to teardown the created environment. 

## Separating results per platform (`--running_platform`)

Both `run-local` and `run-remote` accept `--running_platform <name>`, for example the
instance class the benchmark ran on (`--running_platform x86-aws-m7i.metal-24xl`).

Without it, runs of the same test, deployment and branch push to a single time-series
no matter which machine they ran on. Labels belong to the series, not to each sample,
so the latest push overwrites them and results from different hardware can no longer
be told apart. With it, the platform name is added to the time-series key
(`.../<test name>/<platform>/<deployment>/...`) and as a `running_platform` label, so
each platform gets its own series. When the flag is not passed, the keys and labels
are exactly what they were before the flag existed.

The flag covers the benchmark result series, the `benchmark_duration` and
`dataset_load_duration` series, and the per-project `total_success` counter. The
`total_failures` counter and the server-side INFO metrics pushed at the end of a run
(the `benchmark_end` series) don't carry the platform yet.

To compare one platform's results, pass the same `--running_platform` to `compare`
(see below).

# Comparing feature branches

You can use the data stored in redistimeseries of different branches to portray a differential analysis between them.
To be able to fetch the RedisTimeseries data, you need to pass either the `--redistimeseries_host,--redistimeseries_port,--redistimeseries_auth,--redistimeseries_user` 
or the equivalent `PERFORMANCE_RTS_HOST,PERFORMANCE_RTS_PORT,PERFORMANCE_RTS_AUTH,PERFORMANCE_RTS_USER`. 
**To have them, you should ask the performance team for the read-only access keys.**

Depending on the metric type ( example of latency / throughput ) the improvement is checked either via `higher-better` 
mode or `lower-better` mode. 

By default, the metric used is `Tests.Overall.rps` and the metric mode is `higher-better`. 
You can change the metric and metric mode via `--metric_name` and `--metric_mode` parameters.

**Important Note:** The current differential analysis focus only on the last datapoint of result of each branch 
( meaning this can and will be improved in the future to take into account multi-datapoints per branch ).

By default, the tool checks for the last week datapoints, and uses the most recent one per branch.
You can control the time-range of the comparison using `--from_timestamp` and `--to_timestamp` arguments.
To discard only the comparison branch samples taken before a given point in time (e.g. after the branch code
changed significantly), use `--comparison_from_timestamp` (ms since epoch): the baseline window is left untouched,
and the PR comment notes from when the comparison samples are taken.

`--running_platform <name>` restricts the comparison to the series pushed with that
platform (see [Separating results per platform](#separating-results-per-platform---running_platform)).
Without it, `compare` doesn't filter on platform: it matches every platform's series
of a test, as well as the series pushed without a platform. When more than one series
matches, it keeps only one of them, so the baseline and the comparison values may come
from different machines. If the project pushes results from more than one platform,
always pass `--running_platform` to `compare`.

Bellow, you can find an example comparing RedisJSON 1.0 vs master branch:

**Command:**
```
TRIGGERING_ENV=circleci redisbench-admin compare \
    --baseline-branch 1.0 --comparison-branch master \
    --github_repo RedisJSON --github_org RedisJSON \
    --redistimeseries_host ${REDISTIMESERIES_HOST} \
    --redistimeseries_port ${REDISTIMESERIES_PORT} \
    --redistimeseries_pass ${REDISTIMESERIES_PASS} \
    --redistimeseries_user ${REDISTIMESERIES_USER}
```

**Output:**
```
WARNING:root:Unable to fill git vars. caught the following error: 
Effective log level set to INFO
INFO:root:Using: redisbench-admin 0.4.7
2021-08-12 12:01:40,213 INFO Using: redisbench-admin 0.4.7
INFO:root:Checking connection to RedisTimeSeries with user: (....), host: (....), port: (....)
WARNING:root:Based on test-cases set (key=ci.benchmarks.redislabs/circleci/RedisJSON/RedisJSON:testcases) we have 35 distinct benchmarks. 
2021-08-12 12:01:40,613 WARNING Based on test-cases set (key=ci.benchmarks.redislabs/circleci/RedisJSON/RedisJSON:testcases) we have 35 distinct benchmarks. 
INFO:root:Printing differential analysis between branches
2021-08-12 12:01:47,591 INFO Printing differential analysis between branches
# Comparison between 1.0 and master for metric: Tests.Overall.rps
|                           Test Case                            |Baseline value|Comparison Value|% change (higher-better)|
|----------------------------------------------------------------|-------------:|----------------|-----------------------:|
|json_arrappend_geojson                                          |       77811.3|         64503.6|                 -17.102|
|json_get_ResultSet.totalResultsAvailable_jsonsl-yahoo2_json     |      145972.6|        137919.6|                  -5.517|
|json_get_[0]_jsonsl-1                                           |      142849.0|        131568.6|                  -7.897|
|json_get_[7]_jsonsl-1                                           |      139852.3|        127382.0|                  -8.917|
|json_get_[8].zero_jsonsl-1                                      |      153841.4|        137923.4|                 -10.347|
|json_get_[web-app].servlet[0][servlet-name]_json-parser-0000    |      135584.0|        117633.2|                 -13.240|
|json_get_[web-app].servlet[0]_json-parser-0000                  |       42183.1|         84735.7|                 100.876|
|json_get_[web-app].servlet_json-parser-0000                     |       31091.2|         78730.2|                 153.223|
|json_get_array_of_docs[1]_pass_100_json                         |      103084.3|        130712.1|                  26.801|
|json_get_array_of_docs[1]sclr_pass_100_json                     |      125776.7|        119751.9|                  -4.790|
|json_get_array_of_docs_pass_100_json                            |       88484.6|        125776.7|                  42.145|
|json_get_fulldoc_json-parser-0000                               |       27572.5|         81956.5|                 197.240|
|json_get_fulldoc_jsonsl-1                                       |       31632.8|         94777.7|                 199.619|
|json_get_fulldoc_jsonsl-yahoo2_json                             |        6278.8|         27770.1|                 342.286|
|json_get_fulldoc_jsonsl-yelp_json                               |        2760.9|         13879.2|                 402.715|
|json_get_fulldoc_pass_100_json                                  |       71676.4|        123450.7|                  72.233|
|json_get_key_empty                                              |      144919.1|        160266.7|                  10.590|
|json_get_message.code_jsonsl-yelp_json                          |      139848.4|        143876.6|                   2.880|
|json_get_sclr_pass_100_json                                     |      141835.9|        151506.0|                   6.818|
|json_get_sub_doc.sclr_pass_100_json                             |      135127.8|        144919.1|                   7.246|
|json_get_sub_doc_pass_100_json                                  |      109880.4|        127382.0|                  15.928|
|json_numincrby_num_1                                            |      131568.6|        133322.7|                   1.333|
|json_set_ResultSet.totalResultsAvailable_1_jsonsl-yahoo2_json   |      135124.2|        119039.1|                 -11.904|
|json_set_[0]foo_jsonsl-1                                        |      134221.0|        124217.4|                  -7.453|
|json_set_[web-app].servlet[0][servlet-name]_bar_json-parser-0000|      139852.3|         98029.6|                 -29.905|
|json_set_fulldoc_pass_100_json                                  |       72192.8|         87325.6|                  20.962|
|json_set_key_empty                                              |      143876.6|        156240.2|                   8.593|
|json_set_message.code_1_jsonsl-yelp_json                        |      141831.9|        117638.8|                 -17.058|
|json_set_num_0                                                  |      149244.8|        156240.2|                   4.687|
|json_set_sclr_1_pass_100_json                                   |      130708.7|        127382.0|                  -2.545|
|json_set_sclr_pass_100_json                                     |      141835.9|        129863.4|                  -8.441|
INFO:root:Detected a total of 7 stable tests between versions.
2021-08-12 12:01:47,683 INFO Detected a total of 7 stable tests between versions.
INFO:root:Detected a total of 16 improvements above the improvement water line (> 5.0 %%)
2021-08-12 12:01:47,683 INFO Detected a total of 16 improvements above the improvement water line (> 5.0 %%)
WARNING:root:Detected a total of 11 regressions bellow the regression water line (< -5.0 %%)
2021-08-12 12:01:47,684 WARNING Detected a total of 11 regressions bellow the regression water line (< -5.0 %%)
WARNING:root:Printing BENCHMARK env var compatible list
2021-08-12 12:01:47,684 WARNING Printing BENCHMARK env var compatible list
WARNING:root:BENCHMARK=json_arrappend_geojson.yml,json_get_ResultSet.totalResultsAvailable_jsonsl-yahoo2_json.yml,json_get_[0]_jsonsl-1.yml,json_get_[7]_jsonsl-1.yml,json_get_[8].zero_jsonsl-1.yml,json_get_[web-app].servlet[0][servlet-name]_json-parser-0000.yml,json_set_ResultSet.totalResultsAvailable_1_jsonsl-yahoo2_json.yml,json_set_[0]foo_jsonsl-1.yml,json_set_[web-app].servlet[0][servlet-name]_bar_json-parser-0000.yml,json_set_message.code_1_jsonsl-yelp_json.yml,json_set_sclr_pass_100_json.yml
2021-08-12 12:01:47,684 WARNING BENCHMARK=json_arrappend_geojson.yml,json_get_ResultSet.totalResultsAvailable_jsonsl-yahoo2_json.yml,json_get_[0]_jsonsl-1.yml,json_get_[7]_jsonsl-1.yml,json_get_[8].zero_jsonsl-1.yml,json_get_[web-app].servlet[0][servlet-name]_json-parser-0000.yml,json_set_ResultSet.totalResultsAvailable_1_jsonsl-yahoo2_json.yml,json_set_[0]foo_jsonsl-1.yml,json_set_[web-app].servlet[0][servlet-name]_bar_json-parser-0000.yml,json_set_message.code_1_jsonsl-yelp_json.yml,json_set_sclr_pass_100_json.yml
```

# Attaching profiling tools/probers ( perf (a.k.a. perf_events), bpf tooling, vtune ) while running local benchmarks

**Note:** This part of the guide is only valid for Linux based machines, 
and requires at least perf( and ideally Using pprof with Linux Perf + perf_to_profile + graphviz ).

As soon we enable bpf tooling automation this will be valid for darwin based systems as well ( MacOs ), **so sit tight!**

While running benchmarks locally you attach profilers ( currently only related on on-cpu time ) to understand exactly what are the functions that that more cpu cycles to complete.
Currently, the benchmark automation supports two profilers:
- perf perf (a.k.a. perf_events), enabled by default and with the profiler key: `perf:record`
- Intel (R) Vtune (TM) (`vtune`) with the profiler key: `vtune`


## Trigger a profile
To trigger a profile while running a benchmark you just need to add `PROFILE=1` to the previous env variables.

Here's an example within RedisTimeSeries project:
```
make benchmark PROFILE=1 BENCHMARK=tsbs-scale100_single-groupby-1-1-1.yml
```

Depending on the used profiler you will get:
- 1) Table of Top CPU entries in text form for the profiled process(es)
  
![Table of Top CPU entries](top-entries-table.png)

- 2) Call graph identifying the top hotspots 
  
![Call graph identifying the top hotspots ](call-graph-sample.png)

- 3) FlameGraph – convert profiling data to a flamegraph

![Flame graph ](flame-graph-sample.png)


If you run the benchmark automation without specifying a benchmark ( example : `make benchmark PROFILE=1` )
the automation will trigger all benchmarks and consequently profile each individual one. 

At the end, you should have an artifact table like the following:

```bash
# Profiler artifacts
|       Test Case        | Profiler  |                                                     Artifact                                                      |                                                                                     Local file                                                                                      |s3 link|
|------------------------|-----------|-------------------------------------------------------------------------------------------------------------------|-------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|-------|
|tsbs-scale100_high-cpu-1|perf:record|Flame Graph (primary 1 of 1)                                                                                       |/home/fco/redislabs/RedisTimeSeries/tests/benchmarks/profile_oss-standalone__primary-1-of-1__tsbs-scale100_high-cpu-1_perf:record_2021-07-14-10-04-38.out.flamegraph.svg             |       |
|tsbs-scale100_high-cpu-1|perf:record|perf output (primary 1 of 1)                                                                                       |/home/fco/redislabs/RedisTimeSeries/tests/benchmarks/profile_oss-standalone__primary-1-of-1__tsbs-scale100_high-cpu-1_perf:record_2021-07-14-10-04-38.out                            |       |
|tsbs-scale100_high-cpu-1|perf:record|perf report top self-cpu (primary 1 of 1)                                                                          |/home/fco/redislabs/RedisTimeSeries/tests/benchmarks/profile_oss-standalone__primary-1-of-1__tsbs-scale100_high-cpu-1_perf:record_2021-07-14-10-04-38.out.perf-report.top-cpu.txt    |       |
|tsbs-scale100_high-cpu-1|perf:record|perf report top self-cpu (dso=/home/fco/redislabs/RedisTimeSeries/bin/linux-x64-release-profile/redistimeseries.so)|/home/fco/redislabs/RedisTimeSeries/tests/benchmarks/profile_oss-standalone__primary-1-of-1__tsbs-scale100_high-cpu-1_perf:record_2021-07-14-10-04-38.out.perf-report.top-cpu.dso.txt|       |
|tsbs-scale100_high-cpu-1|perf:record|Top entries in text form                                                                                           |/home/fco/redislabs/RedisTimeSeries/tests/benchmarks/profile_oss-standalone__primary-1-of-1__tsbs-scale100_high-cpu-1_perf:record_2021-07-14-10-04-38.out.pprof.txt                  |       |
|tsbs-scale100_high-cpu-1|perf:record|Output graph image in PNG format                                                                                   |/home/fco/redislabs/RedisTimeSeries/tests/benchmarks/profile_oss-standalone__primary-1-of-1__tsbs-scale100_high-cpu-1_perf:record_2021-07-14-10-04-38.out.pprof.png                  |       |
```

## Further Notes

### Further notes on using perf (a.k.a. perf_events) in non-root user

If running in non-root user please confirm that you have:
 - **access to Kernel address maps**.

    Check if `0` ( disabled ) appears from the output of `cat /proc/sys/kernel/kptr_restrict`
   
    If not then fix via: `sudo sh -c " echo 0 > /proc/sys/kernel/kptr_restrict"`
 

 - **permission to collect stats**.
    
    Check if `-1` appears from the output of `cat /proc/sys/kernel/perf_event_paranoid`
    
    If not then fix via: `sudo sh -c 'echo -1 > /proc/sys/kernel/perf_event_paranoid'`

### Further note on profiling in Rust

Due to Rust symbol (de)mangling still being unstable we're not able to properly 
demangle symbols if we use perf default's `fp` (frame-pointer based walking on the stack to understand for a sample).

Therefore, when profiling Rust you need to set the env variable `PERF_CALLGRAPH_MODE` to `dwarf`. Further notes on the different perf 
`call-graph` modes [here](https://stackoverflow.com/a/57432063). 

Here's an example of RedisJson profile run:
```bash
make build benchmark PROFILE=1 BENCHMARK=json_get_array_of_docs[1]sclr_pass_100_json.yml PERF_CALLGRAPH_MODE=dwarf
```


### Using pprof with Linux Perf

[pprof](https://github.com/google/pprof/) is a tool for visualization and analysis of profiling data. 

It can read `perf.data` files generated by the [Linux perf](https://perf.wiki.kernel.org/index.php/Main_Page) tool by using the
`perf_to_profile` program from the [perf_data_converter](https://github.com/google/perf_data_converter) package. 

You can follow both install steps [here for pprof](https://github.com/google/pprof#building-pprof) and [here for perf_data_converter](https://github.com/google/perf_data_converter#prerequisites-to-build).
