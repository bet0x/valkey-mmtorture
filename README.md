# valkey-mmtorture

A load and check harness for Valkey multi-master (MM). It has one command line with one mode for each kind of lab run:

| Mode | What it does |
|---|---|
| `torture` | Starts local MM nodes, sends mixed commands to all nodes at the same time, then checks that all nodes have the same data. `--bench` gives a per-type table of latency, visibility, convergence and integrity. |
| `soak` | Hours of sustained load on a local mesh or on two local MM clusters, with checks each 60 s, convergence checks, benign events (BGSAVE, BGREWRITEAOF, a kill of an MM link) and memory slopes. |
| `jepsen` | Partitions, link delays, clock skew, kill, SIGTERM and SIGSTOP of nodes in Docker containers, with a history checker (registers, counters, lists). |
| `wan` | 3 MM nodes and 1 plain replica in Docker, with `tc netem` on the peer links: steady load, a cut, a restart, a full sync with merge, flow control. |
| `remote` | Nodes on other hosts, with TLS and a password: status, load on one site with a history of all writes, and a check that finds each lost write. It starts no node. |
| `check` | Checks the history of a jepsen run again. |
| `image` | Builds the Docker lab image of the `jepsen` and `wan` modes. |
| `tool` | Helpers of the lab runs (reports, key diffs, op streams, TTL probes). |

```
python3 mmtorture.py <mode> [options]
python3 mmtorture.py <mode> --help
```

All modes use the same node start and stop code (`mmt/nodes.py` for local nodes, `mmt/containers.py` for Docker),
the same checker (`mmt/check.py`: digests and convergence, registers, counters, lists, node logs) and the same result
format (see [Results](#results)). Without a mode name, the `torture` mode runs: `python3 mmtorture.py --topology
mesh` operates as before.

A unit test sends a few frames in a known order. This harness acts like an application. Each node gets several
threads, each thread uses a pipeline, and two nodes often write the same key at the same time. Use it to find:

- nodes that keep different data after the load stops
- commutative writes that are lost or applied twice
- slow answers and event loop stalls
- crashes, assertions and errors that a normal Valkey does not give
- links that do not come back with a partial resync, full syncs and merges that must not occur

The harness uses only the Python 3 standard library. It has its own RESP2 client with pipelining.

## Requirements

- Python 3.8 or later on Linux.
- A build of Valkey with multi-master support: [bet0x/valkey-multimaster](https://github.com/bet0x/valkey-multimaster), branch `unstable`.
  Upstream Valkey does not have multi-master.
- Free local ports. The default range of the local modes is 7801 to 7899.
- `jepsen` and `wan`: Docker, and the lab image (see [Lab image](#lab-image)). The containers get `--cap-add
  NET_ADMIN` for `iptables` and `tc` in their own network namespace. The host needs no root.

## Results

Each run writes one run directory and appends one line to `results.jsonl` in the output directory (`--out`, default
`runs/`). Each run directory has:

| File | Contents |
|---|---|
| `summary.json` | All data of the run, for scripts. It always has `mode`, `run` and `verdict`. |
| `summary.txt` | The result, for people |

The line in `results.jsonl` has `mode`, `run`, `verdict`, `start`, `end`, `duration_s` and the short figures of the
mode. Verdicts:

| Verdict | Meaning |
|---|---|
| `PASS` | All checks passed |
| `FAIL` | A check failed. `torture` gives the names of the failed checks: `FAIL (model, logs)`. |
| `CHECK` | `soak` only: the checks passed, but a memory counter grows or the clients got errors. A person must look. |
| `ERROR` | The setup or the harness failed |

Exit codes of all modes: 0 `PASS` (and `CHECK`), 1 `FAIL`, 2 setup or config error, 3 internal error of the harness.
Exception: `remote check` gives 4 for `CHECK`, because a doubtful case is not a pass.

To also append the progress lines to a file, set `MMTORTURE_LOG=/path/to/file`. The lines of the `soak`, `jepsen` and
`wan` modes have the tag in `MMTORTURE_TAG` (default `mmtorture`): `<time> <tag>: <text>`.

## Torture mode

Give the directory with `valkey-server` and `valkey-cli` with `--src`, or set `VALKEY_SRC`. If you do neither, the
harness uses the `valkey-server` in your `PATH`.

```
export VALKEY_SRC=/path/to/valkey/src
python3 mmtorture.py torture --topology mesh --duration 60
python3 mmtorture.py torture --topology tester --duration 60
python3 mmtorture.py torture --topology mesh --duration 90 --faults --rate 400
python3 mmtorture.py torture --topology chain --nodes 4 --duration 60
```

To measure the latency, the visibility, the convergence and the integrity of each data type, use `--bench`. See
[Bench mode](#bench-mode).

Exit codes:

| Code | Meaning |
|---|---|
| 0 | PASS |
| 1 | FAIL: a check found a problem, or a node was not ready. See [Nodes that are not ready](#nodes-that-are-not-ready). |
| 2 | ERROR: the nodes did not start or did not link |
| 3 | FAIL: the harness had an internal error (a bug of mmtorture). See `harness-error.txt`. |

The harness stops the nodes at the end. Use `--keep` to leave them running.

Each run writes to `runs/<YYYYmmdd-HHMMSS>-<topology>/` (and one line to `runs/results.jsonl`):

| File | Contents |
|---|---|
| `summary.txt` | The result of each check, for people |
| `summary.json` | The same data, for scripts |
| `samples.jsonl` | `INFO multimaster`, `INFO replication` and `INFO memory` of each node, every 5 seconds |
| `config.json` | The options of the run and the server version |
| `nodes/<name>/log` | The log of each node |
| `harness-error.txt` | Only after an internal error of the harness: the traceback |

## Topologies

| Name | Links |
|---|---|
| `mesh` | Each node replicates from all other nodes (`REPLICAOF ADD`). |
| `chain` | Each node and its neighbour replicate from each other: a and b, b and c, and so on. |
| `tester` | a replicates from b, b from c, and c from b. Node b is the hub. 3 nodes. |
| `pair` | Two nodes that replicate from each other. |

## Options

| Option | Default | Meaning |
|---|---|---|
| `--nodes N` | 3 (`pair`: 2) | Number of nodes |
| `--base-port P` | 7801 | Port of the first node. The other nodes use the next ports. |
| `--duration S` | 120 | Seconds of load |
| `--workers W` | 4 | Worker threads for each node |
| `--depth D` | 8 | Commands in each pipeline |
| `--rate R` | 0 | Maximum ops per second for each worker. 0 is no limit. |
| `--model-ratio F` | 0.55 | Part of the ops that go to model keys |
| `--model-keys N` | 24 | Keys in each model family |
| `--chaos-keys N` | 40 | Chaos keys of each type |
| `--chaos-ttl S` | 20 | Maximum TTL of a chaos key |
| `--slow-ms MS` | 500 | A probe that takes longer than this fails the run |
| `--hll-tol F` | 0.02 | Allowed error of `PFCOUNT` on model HyperLogLog keys |
| `--converge-timeout S` | 120 | Seconds to wait for equal digests after the load. The time while a node is not ready does not count. |
| `--node-wait S` | 300 | Seconds that a check, or the start of a node, waits for a node that is not ready. Then the run fails. See [Nodes that are not ready](#nodes-that-are-not-ready). |
| `--faults` | off | Cause faults during the load |
| `--fault-interval S` | 15 | Seconds between two faults |
| `--fault-kinds LIST` | `kill,link,sleep,bgsave` | The faults to use. `fullsync` is also available. |
| `--kill-loss-window S` | 1.5 | Seconds before a `kill -9` in which the acked writes of the killed node can be lost. See [Checks](#checks). |
| `--prefill-mb N` | 0 | Write about N MB to all nodes before the load. See [Faults](#faults). |
| `--only LIST` | all | Send only these chaos write commands. `MULTI` and `EVAL` are toggles. See [Select commands](#select-commands). |
| `--hll-reads` | off | Also send `PFCOUNT` to chaos HyperLogLog keys |
| `--seed N` | time | Seed of the random generator |
| `--server-args "..."` | none | More `valkey-server` arguments for each node |
| `--out DIR` | `runs/` | Output directory. A relative path is relative to the current directory. |
| `--keep` | off | Do not stop the nodes at the end |

### Select commands

To find which commands cause a divergence, send only some of them and no model keys:

```
python3 mmtorture.py --topology mesh --duration 20 --model-ratio 0 --only RPUSH,RENAME
```

`--only` uses the command name, for example `PEXPIRE` or `XGROUP`. Some generators make more than one command, for
example `EXPIRE`, `PEXPIRE` and `EXPIREAT`. The harness keeps only the commands in the list. Reads are off with `--only`.

Some commands have more rules:

- `FLUSHALL` runs only if `--only` has it. Then the harness sets `--model-ratio` to 0.
- `FLUSHDB` and `SWAPDB` use db 0 only with `--only` and `--model-ratio 0`. Else they use db 1 to 3.
- `FUNCTION FLUSH` runs only with `--only` and `--model-ratio 0`, because the model keys use a function library.

`--hll-reads` is off by default. `PFCOUNT` writes a cached count into the HyperLogLog string. The cache goes to plain
replicas but not to MM peers. Thus the raw bytes and `DEBUG DIGEST` of the peers can differ while the registers are
equal.

## Workload

Each node has its own process with W worker threads. Each thread has one connection and a pipeline of D commands.

### Model keys

The model keys are `m:<family>:<n>`. They get only commutative writes, so their final value does not depend on the order
of the writes. The harness records each write that the server accepts and calculates the expected final value:

| Family | Writes | Expected value |
|---|---|---|
| Counters | `INCR`, `INCRBY`, `DECR`, `DECRBY`, `INCREX ... BYINT` | The sum of the accepted writes |
| Hash fields | `HINCRBY` | The sum for each field |
| Sets | `SADD` | The union of the members |
| Lists | `RPUSH` of unique elements | The same elements, in any order, no duplicates |
| Sorted sets | `ZINCRBY`, `ZADD INCR` | The sum of the increments for each member |
| Streams | `XADD *` | The same entries, no duplicates |
| HyperLogLog | `PFADD` of unique elements | `PFCOUNT` within `--hll-tol` of the true count |
| Strings | `APPEND` of unique tokens | The same tokens, no duplicates |
| Functions | `FCALL mmt_m`: `INCRBY` of a counter key and `SADD` of a unique token to a set key | As counters and sets |

A write that returns an error did not change the data, so the harness does not count it. If the connection closes
before the reply comes, the result is unknown. The check then accepts both results.

### Chaos keys

The chaos keys are `c:<type>:<n>`, a few hundred keys in all. They get commands that do not commute, so the harness
cannot calculate their value. It only checks that all nodes have the same value at the end. The commands include:

- strings: `SET` with its options, `GETSET`, `GETDEL`, `GETEX`, `SETRANGE`, `APPEND`, `SETBIT`, `BITFIELD`, `BITOP`,
  `MSET`, `MSETNX`, `MSETEX`, `SETEX`, `PSETEX`, `SETNX`, `INCR`, `DECR`, `INCRBYFLOAT`, `INCREX`, `DELEX`, `DELIFEQ`
- keys: `DEL`, `UNLINK`, `EXPIRE`, `PEXPIRE`, `EXPIREAT`, `PEXPIREAT`, `PERSIST`, `RENAME`, `RENAMENX`, `COPY` (also
  with `DB`), `MOVE`, `SWAPDB`, `FLUSHDB`, `FLUSHALL`, `RESTORE` (see below), `SORT ... STORE`
- hashes: `HSET`, `HMSET`, `HSETNX`, `HDEL`, `HGETDEL`, `HINCRBY`, `HINCRBYFLOAT`, and the field TTL commands `HEXPIRE`,
  `HPEXPIRE`, `HEXPIREAT`, `HPEXPIREAT`, `HPERSIST`, `HGETEX`, `HSETEX`
- lists: `LPUSH`, `RPUSH`, `LPUSHX`, `RPUSHX`, `LPOP`, `RPOP`, `LMPOP`, `LSET`, `LINSERT`, `LREM`, `LTRIM`, `LMOVE`,
  `RPOPLPUSH`, and the blocking pops `BLPOP`, `BRPOP`, `BLMOVE`, `BLMPOP`, `BRPOPLPUSH`
- sets: `SADD`, `SREM`, `SMOVE`, `SPOP`, `SINTERSTORE`, `SUNIONSTORE`, `SDIFFSTORE`
- sorted sets: `ZADD` with its options, `ZREM`, `ZPOPMIN`, `ZPOPMAX`, `ZMPOP`, `BZPOPMIN`, `BZPOPMAX`, `BZMPOP`,
  `ZREMRANGEBYSCORE`, `ZREMRANGEBYLEX`, `ZREMRANGEBYRANK`, `ZUNIONSTORE`, `ZINTERSTORE`, `ZDIFFSTORE`, `ZRANGESTORE`
- streams: `XADD`, `XDEL`, `XDELEX`, `XTRIM`, `XSETID`, `XGROUP` (`CREATE`, `DESTROY`, `SETID`, `CREATECONSUMER`,
  `DELCONSUMER`), `XREADGROUP`, `XACK`, `XACKDEL`, `XCLAIM`, `XAUTOCLAIM`
- path hashes: `PHSET`, `PHMSET`, `PHDEL`, `PHPATHDEL`
- HyperLogLog: `PFADD`, `PFMERGE`
- geo: `GEOADD`, `GEOSEARCHSTORE`, `GEORADIUS` and `GEORADIUSBYMEMBER` with `STORE` or `STOREDIST`
- `MULTI`/`EXEC` with 2 to 5 writes, and `EVAL` of a script with 2 writes
- `FCALL` of a function with 2 or 3 writes, and `FUNCTION` (`LOAD REPLACE`, `RESTORE ... REPLACE`, `DELETE`, `FLUSH`)
- reads: `GET`, `HGETALL`, `LRANGE`, `ZRANGE`, `XRANGE`, `PHGETALL`, `SCAN`

About 4% of the commands use a key of another type, to cause type conflicts.

The blocking pops use a timeout of 5 to 20 ms, so a worker does not stop for a long time. A blocked client can get an
element that a peer pushed.

`RESTORE` sends `DUMP` of a chaos key in the same op, and keeps the payload. A later `RESTORE` writes a payload to a key
of the same type. It uses `REPLACE` or not, and a relative TTL or an `ABSTTL`. Some `RESTORE` commands also have
`IDLETIME` or `FREQ`.

### Databases

The chaos keys and the model keys are in db 0. `MOVE` and `COPY ... DB` move chaos keys to db 1, 2 and 3, and `MOVE`
also moves them back. `FLUSHDB` uses db 1 to 3. Thus the model keys stay correct. The key diff reads db 0 to 3.

`SWAPDB` does not replicate between MM nodes. The server refuses it with `MMNOREPL`, also in `MULTI`, and the harness
counts this error as expected.

On an MM node, a client `XSETID` that is lower than the last ID of the stream gets an error that names
multi-master. The harness counts this error as expected.

### Functions

At the start, the harness loads two libraries on node a: `mmtm` (for the model keys) and `mmt` (for the chaos keys).
MM replicates `FUNCTION LOAD`, so the harness waits until all nodes have the libraries. If they do not come in 15
seconds, the harness loads them on each node. During the load, `FUNCTION` ops change only the library `mmt`, except
`FUNCTION FLUSH`. `FCALL` of a function that a `FUNCTION DELETE` removed gives `Function not found`, an expected error.

### Errors

On chaos keys, the harness expects errors such as `WRONGTYPE`, `no such key`, `NOGROUP`, `BUSYKEY` and
`not an integer`. All other errors fail the run, for example:

- any error on a model key
- an error that names MM, replay, clock or multi-master (but the harness expects `MMNOREPL` of `SWAPDB` and the MM error of a lower `XSETID`)
- a closed connection

With `--faults`, `LOADING` and `MASTERDOWN` count as fault errors, and `Function not found` on a model key also counts
as a fault error. A node that restarts has no data and no functions until its full sync ends.

## Checks

1. **Probes.** A separate connection to each node sends `PING` and `INFO multimaster` every 200 ms. A probe that takes
   longer than `--slow-ms` fails the run. A probe during a fault on that node does not count.
2. **Convergence.** After the load stops, all nodes must show the same `mm_digest` and `DEBUG DIGEST` in 3 polls in a
   row, 1 second apart.
3. **Model keys.** The harness compares the value on each node with the expected value. The nodes have no
   persistence, so a node that the harness kills (`kill`, `fullsync` wipe) loses the writes that it accepted but did
   not send yet. Each worker keeps the send time of its tokens (one mark each 2 ms). After a `kill -9` the check
   warns only if each lost token is a token of the killed node, sent in the `--kill-loss-window` seconds before its
   kill. It fails for a lost token of another node, an older token, or a token sent after the restart, and for a
   duplicate or an element that no write added. The summary shows, for each kill, the number of lost tokens and how
   long before the kill they were sent. The lost counts, hash fields and sorted set scores have no token: with a kill
   they only warn.
4. **Key diff.** The harness reads all keys of db 0 to 3 of all nodes with `SCAN`, and compares `TYPE` and
   `DEBUG DIGEST-VALUE`. It checks a key that differs up to 3 more times, because a key can expire between two reads.
   Then it writes the first 20 elements and the `PTTL` of the key on each node. A hash field with a TTL shows as
   `value@<expire time in ms>`. A path hash shows as (path, field, value). A key outside db 0 shows as `<db>/<key>`.
   HyperLogLog keys with equal registers (`PFDEBUG GETREG`) that differ only in the cached count do not fail the run.
5. **Functions.** All nodes must have the same libraries and code (`FUNCTION LIST WITHCODE`) in 30 seconds.
6. **Logs.** The harness counts the lines with `WATCHDOG`, `crashed`, `Assertion`, `panic`, `MASTER aborted`,
   `Unexpected`, `divergence` or `digests are different` in the log of each node. To find event loop stalls, each node starts with
   `--watchdog-period 1000`. A `WATCHDOG` line during a fault on that node does not count. The harness reads the
   stack of the main thread in the trace after a `WATCHDOG` line:
   - With `rdbLoad`, the line is a blocking RDB load of a full sync. The load serves events, but it does not reset the
     watchdog timer. The harness counts these lines apart and does not fail the run for them. The probes find a real
     stall.
   - With `debugCommand` and one of `computeDatasetDigest` (`DEBUG DIGEST`), `xorObjectDigest` (`DEBUG DIGEST-VALUE`
     of the key diff) or `replicationMMDigestCheck` (`DEBUG MM-DIGEST-CHECK`), the line is a `DEBUG` command that the
     harness sends in its check phase (after the load stops). The harness counts these lines apart, shows their
     number in the summary, and does not fail the run for them. A line of this kind before the check phase, or of
     another `debugCommand`, fails the run.
   - Any other `WATCHDOG` line fails the run, also a stall in the merge after the RDB load.
7. **Errors.** See [Errors](#errors).

The key diff runs before the model check, because the `PFCOUNT` of the model check writes the HyperLogLog cache.

`summary.txt` also has the check `nodes`. It fails if a node was not ready for a check. See the next section.

### Nodes that are not ready

A node can be not ready for a check. For example, it loads a large RDB file after a full sync or a restart, or a
script or `DEBUG SLEEP` stops it. A node is not ready when it:

- answers `LOADING`, `BUSY`, `MASTERDOWN` or `TRYAGAIN`
- gives no reply
- refuses the connection or closes it

Each read of a check starts with a `PING`. The reason: a node that loads its data answers `INFO`, `SELECT` and
`DEBUG DIGEST` with the loaded part of the data, but it answers `PING` with `LOADING`. The checks only read, so the
harness can send a read again.

When a node is not ready, the harness waits and sends the read again every second. It writes a progress line when
the wait starts, every 15 seconds during the wait, and when the node answers again. The wait for a node starts at its
first failure. It ends when the node answers, or after `--node-wait` seconds (default 300). The convergence timeout
does not count the time while a node is not ready.

After `--node-wait` seconds, the node is lost:

- The run is `FAIL`. The check `nodes` gives the node, the reason (for example the `LOADING` reply) and the check
  that waited.
- Each later read of that node fails at once. A check that needs the node is `FAIL` with `not done` and the reason.
  The model check checks the other nodes.
- The harness writes `summary.txt` and `summary.json` as usual.

A reply that is an error, but not one of the replies above (for example `WRONGTYPE` on a model key), fails the
check of that key. The check continues with the next key.

The start of a node (at the start of the run, and after a `kill` or `fullsync` fault) uses the same limit. The
harness sends `PING` every 0.1 seconds until the node answers `PONG`. A node that refuses the connection or answers
`LOADING` (it loads its RDB or AOF) is starting, and the wait continues for at most `--node-wait` seconds. The
harness writes a progress line every 15 seconds of the wait. The start fails at once when the `valkey-server`
process of the node stops, or when the harness cannot find that process (`/proc`, title with `:<port>`) 15 seconds
after the start.

## Faults

With `--faults`, the harness causes one fault every `--fault-interval` seconds during the load:

| Fault | What the harness does |
|---|---|
| `kill` | `kill -9` of a node, then a start with the same port, directory and links |
| `link` | `CLIENT KILL TYPE master` or `TYPE replica` on a node |
| `sleep` | `DEBUG SLEEP 2` on a node. The same pipeline sets `watchdog-period 0` before the sleep and the old period after it: the `SIGALRM` of the watchdog (`--watchdog-period 1000`) ends `DEBUG SLEEP` early, also in Valkey without multi-master, and the node stopped for about 1 s only. The multi-master branch sleeps the full time since its `DEBUG SLEEP` fix, but `--src` can name stock Valkey or an older build, so the pipeline stays; it also keeps a `WATCHDOG` stack trace of each sleep fault out of the node log. The fault detail shows the measured stop time. |
| `bgsave` | `BGSAVE` on a node |
| `fullsync` | A full sync of a node, in one of two modes. `wipe`: `kill -9`, remove the data files of the node (not the log, `mm-node.local` and `repl-masters.local`), then a start with the same port and links. `relink`: `REPLICAOF REMOVE` and `REPLICAOF ADD` of the upstream of the primary link of the node (`master_port` in `INFO replication`). The node keeps its data, so the full sync merges the data. A `REMOVE` of another upstream only connects a forwarding link again, with no sync. The `tester` topology has no `ADD` links, so it uses only `wipe`. The fault waits up to 60 seconds until the sum of `sync_full` of the other nodes increases. |

`--prefill-mb N` writes about N MB before the load, split over all nodes. It sends strings of 1000 bytes (`MSET`) and
hashes of 8 fields (`HSET`) in pipelines. The keys are `f:<node>:<n>` and `f:h:<node>:<n>`. The harness waits until the
nodes converge, then starts the load. The key diff also compares these keys. Use `--prefill-mb` with `fullsync` to test
a full sync of a large dataset. `DEBUG POPULATE` is not used, because it does not replicate.

A `wipe` and a `kill` can lose writes that the node accepted but did not send. Thus with these faults the model check
only warns, if the lost tokens are from the killed node and from the `--kill-loss-window` seconds before the kill
(see [Checks](#checks)). With flow control (`mm-flow-max-lag`, 500 ms) the unsent writes of a node are at most some
hundred milliseconds of its writes: s220 lost from 0 to about 0.1 s of writes of the killed node.

Without `--rate`, a long run with faults can make a dataset of several GB. Then the full syncs after each `kill` take a
long time. Use `--rate` to keep the dataset small.

## Bench mode

With `--bench`, the harness does not send the torture load. It measures each data type, one type after the other, and
writes one table:

```
python3 mmtorture.py --bench --base-port 7801
python3 mmtorture.py --bench --types hash,zset --ops 90000 --keys 16 --fields 256
python3 mmtorture.py --bench --slow-nodes c --slow-cpu 3 --slow-duty 20:80
python3 mmtorture.py --bench --unique --keys 1 --types hash,zset,bitmap,bitfield --ops 20000 --max-local-max-ms 1000 --max-converge-ms 1000
```

```
Type       Status  OK      Err  Local p50  Local p99  Local max   Vis p50     Vis p99     Timeouts  Converge    Integrity
string     PASS    90000   0    0.100 ms   0.218 ms   1.162 ms    0.258 ms    0.632 ms    0         13.198 ms   PASS
counter    PASS    90000   0    0.100 ms   0.218 ms   0.870 ms    n/a         n/a         -         1.868 ms    PASS
```

For each type, all nodes write to the same keys at the same time. This is the conflict case of multi-master. The
nodes start empty. The keys are `bench:<type>:<n>`. The types run one after the other on the same nodes. If a type
does not converge, the next type first waits until `DEBUG DIGEST` and `mm_digest` are equal on all nodes, at most
`--converge-timeout` seconds. `bench.txt` shows this wait.

### Columns

| Column | Meaning |
|---|---|
| `OK` | Writes with a reply that is not an error, on all nodes (ops x nodes) |
| `Err` | Writes with an error reply or a network error in the load, for example a timeout of `--cmd-timeout-ms` |
| `Local p50`, `Local p99`, `Local max` | Round trip time of a write from the client to the node that it writes to. `Local max` is the slowest write. |
| `Vis p50`, `Vis p99` | Time from the reply of a sampled write until the write is visible on all other nodes |
| `Timeouts` | Sampled writes that were not visible on all other nodes before `--vis-timeout` |
| `Converge` | Time from the end of the load until all nodes have the complete state. `-`: not before `--converge-timeout` |
| `Integrity` | The check of the final state of each node against the acknowledged writes, and the compare of the nodes |

`n/a` in the `Vis` columns: one write of this type cannot be found exactly on a node (counters, HyperLogLog). Then
`Timeouts` is `-`.

A type is `FAIL` for each of these:

- a write has an error
- a sampled write is not visible in time
- the integrity check fails
- a value is above a bound (`--max-local-p99-ms`, `--max-local-max-ms`, `--max-vis-p99-ms`, `--max-converge-ms`)

The run is `FAIL` if a type is `FAIL`. It is also `FAIL` if `DEBUG DIGEST` or `mm_digest` is not equal on all nodes at
the end, or if a node log has a suspect line (see [Checks](#checks)). A `WATCHDOG` line from before the first type (the start and the links of the nodes) does not
fail the run, but `bench.txt` shows it. A type that the server does not have (`INCREX`, path hashes) is `SKIP`.

The checks of the bench wait for a node that is not ready, as in the torture mode. See
[Nodes that are not ready](#nodes-that-are-not-ready). The `Converge` time includes the wait for the node, but the
convergence timeout does not count it. If a node is lost:

- The type is `FAIL`.
- The next types do not run. Their status is `FAIL` with `not run`.
- The line `Nodes:` of `bench.txt` gives the node and the reason.
- The harness writes `bench.txt` and `bench.json` as usual.

The run writes these files to `runs/<YYYYmmdd-HHMMSS>-<topology>-bench/`:

| File | Contents |
|---|---|
| `bench.txt` | The table, the mix, and the details of each type. The details are the load time, the writes per second, the probe counts and the CPU seconds of each node. They also show the errors and examples of each integrity problem. |
| `bench.json` | The same data, for scripts |
| `samples.jsonl` | `INFO multimaster`, `replication`, `memory`, `cpu` and `stats` of each node every second, with the type of the load in `label` |
| `config.json` | The options of the run and the server version |
| `nodes/<name>/log` | The log of each node |

### Types and write mix

| Type | Default mix | Visibility probe |
|---|---|---|
| `string` | `SET` 80, `MSET` 10, `DEL` 10 | `SET` of a new key `bench:string:p:<token>`, then `GET` |
| `counter` | `INCR` 40, `INCRBY` 30, `DECR` 10, `DECRBY` 20 | n/a |
| `increx` | `INCREX.BYINT` 70, `INCREX` 30 | n/a |
| `hash` | `HSET` 55, `HINCRBY` 25, `HDEL` 20 | `HSET` of a new field, then `HGET` |
| `list` | `RPUSH` 35, `LPUSH` 25, `LPOP` 20, `RPOP` 20 | the sampled push, then `LPOS` |
| `set` | `SADD` 70, `SREM` 30 | `SADD` of a new member, then `SISMEMBER` |
| `zset` | `ZADD` 55, `ZINCRBY` 25, `ZREM` 20 | `ZADD` of a new member, then `ZSCORE` |
| `stream` | `XADD` 90, `XDEL` 10 | the sampled `XADD`, then `XRANGE` of its ID |
| `bitmap` | `SETBIT.1` 80, `SETBIT.0` 20 | `SETBIT` of a new offset to 1, then `GETBIT` |
| `bitfield` | `BITFIELD.INCRBY` 65, `BITFIELD.SET` 35 (`u16`) | `BITFIELD SET` of a new slot, then `BITFIELD_RO GET` |
| `hll` | `PFADD` 100 | n/a |
| `geo` | `GEOADD` 80, `ZREM` 20 | `GEOADD` of a new member, then `ZSCORE` |
| `pathhash` | `PHSET` 75, `PHDEL` 25 | `PHSET` of a new field in the path `/probe`, then `PHGET` |
| `append` | `APPEND` 100 | `APPEND` to a new key `bench:append:p:<token>`, then `GET` |

`SETBIT.1` and `SETBIT.0` set a bit to 1 or 0. `INCREX` has no option (an increment of 1). `INCREX.BYINT` has
`BYINT`. Each write that adds a value has a token that is unique in the run.

To change the mix of a type, use `--mix TYPE=WRITE:WEIGHT,...`. The writes that you do not give get the weight 0.
Example: `--mix hash=HSET:50,HDEL:50 --mix list=RPUSH:1`.

The elements of a key are from `--fields`: `f<n>` (hash), `m<n>` (set, sorted set, geo), offsets `0` to `F-1`
(bitmap), and `u16` slots `#0` to `#F-1` (bitfield). The counters of a hash (`n<n>`) and of a sorted set (`c<n>`) are
`F/4` other elements. The reason: a client cannot know the order of an increment and a write of the full element on
one element. A HyperLogLog gets unique tokens and elements from a pool of `16 x F` elements. A path hash spreads the
`F` fields over 8 paths.

### Unique mode

With `--unique`, each write adds a new element that no other write changes. Thus a key grows by one element for each
write. With `--keys 1`, all nodes write to one hot key. An external tool found the slow visibility of hashes and
sorted sets with this load. It has 4 clients for each node and one write at a time on each client. It has one shared
key for each type and a new field for each write.

| Type | Mix with `--unique` | New element of a write |
|---|---|---|
| `string` | `SET` 100 | a new key |
| `hash` | `HSET` 25, `HSETNX` 25, `HINCRBY` 25, `HINCRBYFLOAT` 25 | a new field |
| `list` | `RPUSH` 60, `LPUSH` 40 | a new token |
| `set` | `SADD` 100 | a new member |
| `zset` | `ZADD` 50, `ZINCRBY` 50 | a new member |
| `stream` | `XADD` 100 | a new entry |
| `bitmap` | `SETBIT.1` 100 | a new offset |
| `bitfield` | `BITFIELD.SET` 50, `BITFIELD.INCRBY` 50 (`u8`) | a new `u8` slot |
| `hll` | `PFADD` 100 | new tokens |
| `geo` | `GEOADD` 100 | a new member |
| `pathhash` | `PHSET` 100 | a new field in one of 8 paths |
| `append` | `APPEND` 100 | a new token |

`counter` and `increx` have one value for each key, so they use the default mix. `--fields` has no effect in this
mode. `--mix` can change the mix with the writes of the table. A probe reads the element of its own write. The
integrity check is the same as in the default mode, thus each node must show the element of each acknowledged write.

### Visibility probe

A part of the writes (`--vis-sample`, default 0.01) is a probe. A probe writes a new element (or key) that no other
write changes. After the reply, a separate prober process of each other node reads this element until it is there.
The prober sends all its reads in one pipeline. It reads a probe again after `--vis-poll-ms` (default 1 ms) or after
1/20 of the age of the probe. The longer time applies, but not more than 200 ms. Thus a slow node does not get a
large read load. The visibility time is
the time of the first reply that shows the element, on the node that shows it last. A probe that a node shows only
after `--vis-timeout` is a timeout, also if the reply comes late because the throttle stopped the node.

A `LPOP` or `RPOP` can remove a probe token before all nodes show it. The probe then does not count. `bench.txt`
shows this number as "removed before seen".

### Integrity check

After the load, the harness reads all keys of the type on all nodes (`SCAN MATCH bench:<type>:*`) and compares
each node with the acknowledged writes:

| Rule | Types | Check |
|---|---|---|
| Last write wins for each element | `SET` and `DEL` of a string, hash fields, members of a set, a sorted set or geo, bits, `BITFIELD SET` slots, path hash fields | The value must be the value of one of the last writes. A write is not a last write if the same node has a newer acknowledged write to the same element. A newer write is a later write on the same connection. It is also a write that the node got after its reply to the first write. Geo positions compare as the 52-bit geohash score. |
| Sum | `INCR` family, `INCREX`, `HINCRBY`, `ZINCRBY`, `BITFIELD INCRBY` (modulo 65536) | The value must be the sum of the acknowledged increments |
| Each token one time | list, stream, `APPEND` | All acknowledged tokens are there one time, except tokens that an acknowledged pop or `XDEL` removed. A popped token or a removed entry is not there. No unknown token. A stream entry has the fields of its `XADD`. |
| Order | list, `APPEND` | The tokens of one connection keep their order: tail pushes and appends in the order of the writes, head pushes in the reverse order |
| Registers | `hll` | The harness computes the 16384 registers of the acknowledged elements (MurmurHash64A, as the server) and reads the registers from the dense or sparse value. Each register must be equal. |

A key or element that no write made is an unexpected entry. A write with a lost reply (a timeout or a closed
connection) is a "maybe" write. The check accepts the state with it and the state without it. A pop with a lost reply allows one
missing token.

The check also requires that all nodes have the same data (the same read result), and the same `TYPE` and
`DEBUG DIGEST-VALUE` for each key of the type.

After the load, the harness reads `TYPE` and `DEBUG DIGEST-VALUE` of the written keys on all nodes again and again.
When all nodes give the same result, it runs the full check. The check must pass, and the digests must not change
during the check. Then `Converge` is the time from the end of the load until the end of that digest read. Else the reads continue
until `--converge-timeout` ends. The smallest value is the time of one digest read of all keys, a few milliseconds.

### Slow nodes

To act like a small board (for example a Raspberry Pi Zero, one slow core), give the slow nodes with `--slow-nodes`
and one or both of:

- `--slow-cpu N`: pin all threads of the node to CPU `N` (as `taskset -a -c -p`). Other processes can also use this
  CPU.
- `--slow-duty RUN_MS:STOP_MS`: the node runs for `RUN_MS`, then it stops (`SIGSTOP`) for `STOP_MS`, then it
  continues (`SIGCONT`). `20:80` gives the node about 20% of the time. A stop longer than the timeouts of the links
  (`repl-timeout`) disconnects the node.

The throttle stays on during the load and the checks of all types. A stop also stops the event loop, so the node
can log `WATCHDOG` lines. These lines do not fail the run, but `bench.txt` shows their number.

### Bench options

| Option | Default | Meaning |
|---|---|---|
| `--bench` | off | Run the bench mode |
| `--types LIST` | all | The types to run, in this order |
| `--ops N` | 20000 | Writes of each node for each type |
| `--keys N` | 8 | Shared keys of each type |
| `--fields N` | 64 | Fields, members, bits or slots of each key |
| `--unique` | off | Each write adds a new element (see [Unique mode](#unique-mode)) |
| `--clients C` | 4 | Connections of each node. Each connection is a separate process. |
| `--pipeline P` | 1 | Writes in each pipeline. With more than 1, the local latency is the time of the pipeline. |
| `--node-rate R` | 0 | Maximum writes per second of each node. 0 is no limit. |
| `--cmd-timeout-ms MS` | 5000 | Reply timeout of a write |
| `--vis-sample F` | 0.01 | Part of the writes that are probes |
| `--vis-timeout S` | 60 | Seconds until a probe that is not visible is a timeout |
| `--vis-poll-ms MS` | 1 | Shortest poll interval of a probe |
| `--converge-timeout S` | 120 | Seconds to wait for a check that passes |
| `--node-wait S` | 300 | Seconds that a check, or the start of a node, waits for a node that is not ready |
| `--max-local-p99-ms MS` | 0 | Bound of the local p99. 0 is no bound. |
| `--max-local-max-ms MS` | 0 | Bound of the local max. 0 is no bound. |
| `--max-vis-p99-ms MS` | 0 | Bound of the visibility p99. 0 is no bound. |
| `--max-converge-ms MS` | 0 | Bound of the convergence time. 0 is no bound. |
| `--mix TYPE=WRITE:W,...` | see above | The write mix of a type. Repeat it for more types. |
| `--slow-nodes LIST` | none | Names of the slow nodes (`a`, `b`, ...) |
| `--slow-cpu N` | none | Pin the slow nodes to CPU `N` |
| `--slow-duty RUN_MS:STOP_MS` | none | Duty cycle of the slow nodes |

`--nodes`, `--topology`, `--base-port`, `--seed`, `--server-args`, `--out`, `--keep` and `--src` apply as in the torture
mode.

The clients and the probers use CPU on the same host as the nodes. The latency includes the scheduling delay of the
host.

## Soak mode

Hours of sustained load on local nodes, with a check each 60 s (a tick). `--src` and `VALKEY_SRC` operate as in the
torture mode.

```
python3 mmtorture.py soak --topology mesh --base-port 7861 --duration 14400
python3 mmtorture.py soak --topology cluster --base-port 7871 --duration 14400
```

Topologies:

| Topology | Nodes |
|---|---|
| `mesh` | n1, n2, n3: a closed 3-node MM mesh (`REPLICAOF ADD`), ports BASE to BASE+2. r1: a plain replica of n1, port BASE+3. n2 has `appendonly yes`. |
| `cluster` | Two MM clusters A and B, 3 shards each with 1 replica each, linked as peer clusters (`multi-master-peers`). A primaries BASE to BASE+2, A replicas BASE+3 to BASE+5, B primaries BASE+10 to BASE+12, B replicas BASE+13 to BASE+15. The cluster bus is the port + 10000. a2 has `appendonly yes`. |

Load: `--loaders` processes for each primary (default 1), `--rate` ops/s for each primary (default 3000) in pipelines of
`--depth` (10). The loaders of a primary share the rate: use more for a high rate, about 5000 ops/s for each loader. The
mix: GET, SET, SET EX, EXPIRE, PERSIST, DEL, APPEND, SETRANGE, SETBIT, INCR, INCRBY, DECR, INCRBYFLOAT, HSET, HDEL, HINCRBY, LPUSH,
RPUSH, LPOP, RPOP, LTRIM, SADD, SREM, ZADD, ZINCRBY, ZREM, XADD, XTRIM, DEL and EXPIRE of collections, MSET (mesh
only). 20000 string keys, 2000 hashes, 1000 lists, 1000 sets, 1000 zsets, 500 streams. All primaries write the same
keys (cluster: a_i and b_i, the owners of the same slots), so LWW conflicts occur. A probe connection of each primary
sends one SET each 100 ms and measures its round trip.

Checks of each tick (a failure stops the soak; `--keep-on-fail` leaves the nodes up):

- each node answers, its process runs, and its log has no crash text
- `mm_divergence_detected` does not increase
- no full sync and no merge after the setup (`sync_full`, the MM merge counters, the full sync lines of the log)
- the replication offset of each node moves under load
- the roles do not change (no failover)

Each `--quiesce` ticks (default 5) the load pauses, and the nodes must converge in `--qtimeout` seconds (120): no
pending or waiting frames, equal `mm_digest` (mesh: the MM nodes; cluster: a_i and b_i) and equal `DEBUG DIGEST`
(mesh: all nodes and the plain replica; cluster: a_i, b_i and each replica with its primary).

Events: one each `--event-every` ticks (default 5, at ticks 2, 7, 12, ...), in turn from `--events` (default
`bgsave,bgrewriteaof,clientkill`):

| Event | What |
|---|---|
| `bgsave` | BGSAVE on a node, all nodes in turn |
| `bgrewriteaof` | BGREWRITEAOF on the AOF node |
| `clientkill` | A kill (`CLIENT KILL ID`) of one MM link of a primary, the primaries in turn. The link must come back with a partial resync in `--link-timeout` seconds (30), else the soak fails. |

The MM link of the `clientkill` event:

- `mesh`: the primary link of the node (`CLIENT LIST TYPE master`). Partial resync: the node logs "Successful partial
  resynchronization with primary" and no "Partial resynchronization not possible", `master_link_status` is `up`, and
  the primary link is a new connection (a new local address; the cached primary client keeps its ID).
- `cluster`: in turn, the forward link of the node to the peer cluster node (an outgoing client to the address of
  the peer), or the peer link that the peer cluster node opened to it (an incoming client from the local address of the
  forward link of the peer). Cluster primaries have no link of type `master`. Partial resync: the forward link (of
  the node, or of the peer) is a new connection, its `master_<i>` entry is `state=up`, its frames get ACKs again
  (`replay_last_acked` goes above its value before the kill), and the two nodes do no merge and no full sync (the
  counters of the tick check, `replay_fullsync_requests` of the link).

At the end: a final convergence, the idle drain check, a convergence again, the slope of each memory counter, and the
growth check. The slope is a linear fit over the last `--slope-window` seconds after `--warmup`. The slope table is
information only. It gives no flag, because counters that move with the load also give slopes.

Two checks find leaks:

- The growth check finds leaks of steady counters (memory, key clocks) during the run.
- The idle drain check finds leaks of the GC structures at the end of the run.

The idle drain check finds a slow leak of a noisy counter under load (for example `mm_ops_entries`). The growth check
does not find it.

The idle drain check: the soak stops the load, the nodes converge, and the soak waits `--idle` seconds (60). Then it
takes one sample of each node and examines these INFO fields:

| Field | Limit after the idle window |
|---|---|
| `mm_ops_entries` | 0 |
| `mm_ops_keys` | 0 |
| `mvcc_key_elems_entries` | 0 |
| `mm_list_tombstones` | 0 |
| `mm_pending_frames` | 0 |
| `mvcc_key_clock_entries` | `dbsize` or less |
| `mvcc_key_tie_break_entries` | `dbsize` or less |

`dbsize` is the number of keys in all DBs, from the `dbN` lines of `INFO keyspace`.

A value above its limit is a residue. The GC can need a full pass to remove an entry. Thus, if a residue stays, the
soak waits `--idle` seconds again and takes a new sample, 2 times maximum. A residue in the last sample is an idle
residue flag. A field that a node does not have is not examined. In the soaks of 2026-12-27 (mesh and cluster), all
these counters are 0 on all nodes after the idle window, and the key clock counters are less than `dbsize`. Thus a
leak of these structures leaves a residue, and the noise under load has no effect on the check.

An idle residue flag gives the verdict `CHECK`. `summary.txt`, `summary.json` (`idle_check`, `idle_flags`,
`idle_sample`) and the END progress line show the node, the field and the value of each residue. `events.log` shows
the residue of each idle window.

The growth check uses the samples under load after `--warmup`. It examines these counters of each node:
`used_memory`, `mvcc_key_clock_entries`, `mvcc_key_elems_entries`, `mm_list_ids`, `mm_ops_entries`,
`rreplay_dedupe_entries` and `dbsize`. It splits the samples into blocks of 10 minutes. If the samples span less than
2 hours, each block is 1/12 of the span. The check calculates the mean of each block. Block means have less
correlation than the samples of 60 s. The check fits a least-squares line through the block means against the time in
hours. It calculates the slope in percent per hour of the first window mean, the standard error of the slope (SE), and
t = slope / SE. The first window is the first hour. The last window is the last hour. If the samples span less than
2 hours, the windows are the first third and the last third of the samples. A counter is a growth flag when all of
these conditions are true:

- The slope is more than `--max-growth-pct-h` percent per hour (0.5).
- t is `--growth-t` (3) or more. A counter with much noise needs a long soak to get a high t.
- The mean of the last window is higher than the mean of the first window by more than the limit. The limit is
  `--max-growth-pct-h` percent for each hour between the centers of the two windows. The limit is 2 % minimum.
  Example: in a 4 h soak, the centers are 2.5 h apart, so the limit is 2 %.

A growth flag gives the verdict `CHECK`. An idle residue flag and load errors also give `CHECK`. `summary.txt` shows,
for each counter of the check, the first window mean, the last window mean, the rise in percent, the slope in percent
per hour, t and the mean of each hour (or third). `FLAG` marks a growth flag.

The noise of a counter sets the smallest leak that the check can find. In the 4 h mesh soak of 2026-12-27,
`mm_ops_entries` of one node has a sample spread of 26 % of its mean. The SE of its slope is about 2 %/h. A leak of
5 %/h of this counter gives t = 2.7 and no flag. A leak of 8 %/h gives t = 3.8 and a flag. The SE decreases with the
span of the samples to the power 1.5. The idle drain check finds a leak of the GC counters at the end of the run,
whatever the noise under load. Use a longer soak to find a smaller leak of a noisy counter that the idle drain check
does not examine.

To do the growth check and the idle drain check again on a run directory without a server, use
`python3 mmtorture.py tool soakcheck RUN`. It examines the `idle_sample` of `summary.json`. A summary of an older
version does not have all the fields. The tool examines the fields that it has and lists the fields that are not
there.

Files of the run directory `runs/<time>-soak-<topology>[-<tag>]/`: `summary.json`, `summary.txt`, `events.log` (setup,
events, link kills, quiesce results, warnings), `samples.jsonl` (INFO fields, latency and DB size of each node, each
tick), `load-<node>.jsonl` (ops, errors and latency percentiles of each loader, each 60 s), `nodes/<node>/log`, and
after a failure `fail.txt` (the reason and INFO of all nodes). One progress line each `--summary-every` seconds (1800).

Other options: `--no-aof` (no AOF node), `--seed` (122), `--server-args`, `--node-wait`, `--monitor TEXT` (record the
MONITOR lines of each node that contain TEXT), `--tag`.

## Jepsen mode

A partition test in Docker containers. The nodes run in containers of the lab image (see [Lab image](#lab-image)) on
an own bridge network (`--subnet`, the first three octets of a /24; `--prefix` names the containers and the network).
The host connects to the container IPs, so the mode uses no host port.

```
python3 mmtorture.py jepsen --image valkey-mm:lab --nodes 3 --duration 600 --seed 1 --aof yes
python3 mmtorture.py jepsen --image valkey-mm:lab --clusters 2 --cluster-size 3 --duration 600 --seed 21 --aof yes
python3 mmtorture.py check runs/<run>
```

- Mesh (`--nodes N`): each node does `REPLICAOF ADD` of all others. Cluster (`--clusters C --cluster-size S`): C
  clusters of S primaries, the same slot split, `multi-master-peers` to the first node of each other cluster.
- Server: `active-replica yes`, `multi-master yes`, `repl-timeout 10`, `appendonly` from `--aof yes|no|mixed` (mixed:
  every second node), `appendfsync everysec`.
- Nemesis (`--fault-kinds`, default all; `--no-faults` for none): partitions with iptables in the network namespace of
  each container (halves, isolate, pair, one way, bridge with 5 or more nodes, cluster sides; DROP or REJECT, held 3 to
  30 s), delay and jitter with tc netem, `kill -9` and a start (only after a stable point), SIGTERM and a start,
  SIGSTOP and SIGCONT, and combinations. The clock nemesis sets a skew of up to `--max-skew-ms` (3000) for each node
  with the clock skew shim (`SKEW_FILE=/skew/<node>`). The harness writes the iptables rules again after a start of a
  container, because the rules go away with the network namespace.
- Load: `--workers` (3) local workers and 1 roaming worker for each node (cluster: for each cluster, routed by slot),
  `--rate` (60) ops/s each: SET, SET PX, DEL, SET on keys of one worker, INCRBY, SADD, SREM, DEL of sets, HSET, HDEL,
  DEL of hashes, RPUSH, DEL of lists, GET. Each operation is recorded with its invoke and complete time and its result
  (ok, fail, unknown). Sentinel writes (`ck:<node>`) show how far the writes of a node reached its peers.
- End: heal all, wait for convergence (all `mm_status ok`, equal `DEBUG DIGEST` and `mm_digest` in each group of nodes
  with the same slots, two times in a row; at most `--converge-timeout` s), wait `--ttl-wait` s (12) for the TTLs,
  dump all keys of each node, save INFO, CLIENT LIST and the state of each container, then check.

The checker (`mmt/check.py`, also `mmtorture.py check RUN`):

- Registers (string values, hash fields, set members, list elements): LWW. The final value must come from a write that
  no acknowledged durable write certainly follows. The order is certain when the clock bounds do not overlap (lower:
  the invoke time + the lowest skew of the node; upper: the highest wall clock + skew of any node up to the complete
  time, because the HLC takes the highest clock; margin 5 ms, a skew change takes effect within 0.15 s), or when the
  two writes went to one node process one after the other.
- Deletes and expires are writes of "absent". An expire is a delete at the TTL clock. A DEL, SREM or HDEL that removed
  nothing is not propagated (upstream dirty rule) and is skipped.
- Durable: acknowledged, and its node process was not killed before a sentinel written after it was seen on a peer, or
  with AOF not killed within 2.5 s. SIGTERM with AOF is durable.
- Counters: on each node, the durable sum <= the value <= the sum of all increments that can have applied.
- Lists: no duplicates, no unknown elements, the push order of one worker on one node process.
- All sides: the same key dump; convergence; the same DEBUG DIGEST after the TTL wait; no key with a TTL left.
- Node logs: `ASSERTION FAILED`, `crashed by signal`, `BUG REPORT` or `Guru Meditation` fail the run; `WATCHDOG` and
  `divergence` lines are counted.

Files of the run directory `runs/<--name or time-jepsen-<kind>-s<seed>>/`: `summary.json`, `summary.txt`,
`config.json`, `history.jsonl`, `events.json` (faults, skew log, sentinels), `samples.jsonl` (`mm_status` of each node
each second), `converge.json`, `dumps.json`, `run.log`, `nodes/<node>/` (`valkey.log`, `info.txt`, `clients.txt`,
`container-state.txt`). `--keep` leaves the containers running.

## Wan mode

3 MM nodes (n1, n2, n3, full mesh) and 1 plain replica (r1 of n1) in Docker containers of the lab image. Each container
has two networks: `<prefix>-cli` (clients, host ports `--host-port`+1 to +4 on 127.0.0.1, no netem) and
`<prefix>-wan` (internal: peer and replica links). tc netem on the egress of the WAN interface of each container. So
the client latency shows only the server side (for example flow control holds), and the WAN cost is on the links
between the nodes.

```
python3 mmtorture.py wan <scenario> <profile> [key=value ...] [--tag T] [--image I] [--dry-run]
python3 mmtorture.py wan cut wan --tag m --dry-run
```

- Profiles: `lan` (no netem) and `wan`: one-way delay n1 50 ms, n2 75 ms, n3 100 ms, r1 50 ms, jitter 10, 15, 20, 10
  ms (normal distribution), loss 0.5 %, rate 20 mbit, limit 5000.
- Server: `save "3600 1"`, `appendonly no`, `repl-timeout 10`, `repl-backlog-size 10mb` (1mb in `fullsync`),
  `multi-master-flow-control yes`, `multi-master-flow-max-lag 500`, `multi-master-no-forward no`, fixed origin IDs.
- Load: 2 threads for each MM node, 250 commands/s each, one command for each round trip: SET of 200-byte values,
  INCRBY on 1000 shared counters, HSET, SADD, ZINCRBY on shared keys.
- Scenarios:

  | Scenario | What |
  |---|---|
  | `steady` | 60 s of load |
  | `cut` | WAN egress of n3 100 % loss for 25 s at t=15 s; time until all links are up after the heal |
  | `restart` | `docker restart` of n2 at t=15 s (SIGTERM, save, PSYNC); time until it is ready |
  | `fullsync` | 150000 preloaded keys of 256 bytes. `mode=overflow`: cut of n3 for 40 s with a 1mb backlog, so the PSYNC after the heal fails. `mode=relink`: `REPLICAOF REMOVE` and `ADD` of the primary of n3. Time until the full sync with merge is done, WAN bytes of the window, merge log lines. |
  | `flow` | 4 threads x 400/s with 1 KB values (more than the links carry) |

- Parameters (`key=value`): `rate`, `threads`, `vsize`, `keys`, `dur`, `max_lag`, `flow`, `repl_timeout`, `backlog`,
  `conv_limit`, `cut_at`, `cut_s`, `restart_at`, `relink_at`, `preload`, `pvsize`, `nofwd`, `loss`, `cap` (rate),
  `jitter`, `mode`.
- Measures: client latency (p50, p99, max), writes done, errors; convergence after the load stops (the 3 MM nodes
  synced with equal `mm_digest` and all 4 nodes with equal `DEBUG DIGEST`, 3 polls in a row); full syncs served and
  partial syncs; flow control holds; WAN bytes (tx of the WAN interface, per second and per client write); log lines
  of a crash, an assertion, a WATCHDOG, a divergence.
- Verdict: `PASS` when the nodes converged and the logs have no such line, else `FAIL`; `ERROR` after an exception.
  Most wan runs are measures: read the figures, not only the verdict.
- `--dry-run` starts nothing. It prints the containers, addresses, server arguments, netem commands, load and events
  of the run, and checks docker, the image, the container names, the subnets and the host ports.

Files of the run directory `runs/<scenario>-<profile>-<tag>/`: `summary.json` (all figures and the parameters),
`summary.txt`, `samples.jsonl` (INFO fields and WAN bytes of each node each second), `<node>.log`.

## Remote mode

For multi-master nodes that run on other hosts, for example 3 regions with one node, one plain replica and one load host
each. The mode starts no node and makes no fault. The operator makes the faults (a cut of the region link, a restart, a
hard kill) while the load runs. The load continues and records what occurs.

### Inventory

```json
{"tls": {"ca": "/etc/valkey/tls/ca.crt", "cert": "/etc/valkey/tls/client.crt", "key": "/etc/valkey/tls/client.key"},
 "auth": {"user": "", "password_file": "/etc/valkey/password"},
 "sites": [
  {"name": "virginia", "region": "us-east-1", "node": {"host": "10.10.1.10", "port": 6379}, "replica": {"host": "10.10.2.10", "port": 6379}},
  {"name": "ireland", "region": "eu-west-1", "node": {"host": "10.20.1.10", "port": 6379}, "replica": {"host": "10.20.2.10", "port": 6379}},
  {"name": "tokyo", "region": "ap-northeast-1", "node": {"host": "10.30.1.10", "port": 6379}, "replica": {"host": "10.30.2.10", "port": 6379}}]}
```

- `tls`, `auth` and `replica` are optional. An empty `user` is the default user. A relative file name is relative to the
  directory of the inventory.
- The password is only in its file. It is not on a command line, in a log or in a result file.
- The server must have a certificate of the CA. The name in the certificate is not compared with `host`, as in Valkey.
  With `--tls-verify-host` it is.
- Do the load with a user that can run the data commands and `INFO`, `TIME`, `SCAN` and `MULTIMASTER KEYINFO`.

### Test with 3 sites

All load hosts have the same inventory. Use a new run ID for each run.

```
# On one load host: all nodes must be GOOD.
python3 mmtorture.py remote status --inventory /etc/valkey/inventory.json

# At the same time, one command on each load host.
python3 mmtorture.py remote load --inventory /etc/valkey/inventory.json --site virginia --run r1 --duration 600 --rate 500 --out runs
python3 mmtorture.py remote load --inventory /etc/valkey/inventory.json --site ireland --run r1 --duration 600 --rate 500 --out runs
python3 mmtorture.py remote load --inventory /etc/valkey/inventory.json --site tokyo --run r1 --duration 600 --rate 500 --out runs

# After the end of the 3 loads: copy the 3 history files to one load host, then check.
python3 mmtorture.py remote check --inventory /etc/valkey/inventory.json --out runs --history \
    history-r1-virginia.tsv history-r1-ireland.tsv history-r1-tokyo.tsv
```

The history of a site is `runs/remote-load-<run>-<site>/history-<run>-<site>.tsv` (about 1.4 MB for each minute at 500
commands/s). Give the histories of all sites that had a load. The check refuses to start if one is absent. Do not write
to the nodes during the check, and do the check before the long TTLs end (`--ttl-long`, 24 h).

| `remote` | Exit code 0 | 1 | 4 |
|---|---|---|---|
| `status` | All nodes and replicas are good | A node is down, or is not in sync | - |
| `load` | The load ran to its end, also with errors | - | - |
| `check` | `PASS` | `FAIL`: a lost write or a difference | `CHECK`: no loss is proven, but there is a doubtful case |

All: 2 for a setup or usage error, 3 for an internal error.

### What the load does

It writes only to the node of its site. Each worker has one connection and one command at a time.

| Key `mmt:<run>:...` | Data |
|---|---|
| `o`, `p`, `e`, `eh` | Strings and hashes with one writer in the full mesh: `SET` and `DEL`, long TTL, short TTL |
| `oh`, `os`, `ol`, `ph` | Hashes, sets and lists with one writer, also `DEL` of the full key and a hash with a long TTL |
| `c`, `t`, `x` | Strings that all sites write: `SET` and `DEL`, long TTL, short TTL |
| `n`, `nh` | Counters that all sites write: `INCRBY`, `HINCRBY`, also negative increments |
| `h` | Hashes that all sites write: fields that all sites write, and fields with one writer |
| `s`, `l` | Sets and lists that all sites write: members with one writer, elements that are written one time |
| `b` | One key for each site, for the visibility time |

- The result of a write is OK, refused (an error such as `MMQUEUEFULL` or `LOADING`: the node did not run it) or not
  known (`--op-timeout` ended, or the connection was lost). After a delete, a set member or a TTL of unknown result, the
  worker writes the same element again. Thus the final state has no doubt.
- Reads (`--reads`): the node must give the last OK write of a key with one writer.
- The latency is measured on the load host. Behind a slow or stopped node, the load sends fewer commands: see
  `not sent` in the summary.
- The visibility time: the load host writes a number each 0.2 s and reads it at each other site each 10 ms, without a
  wait for the replies. It uses only its own clock and takes the middle of each round trip as the time of the read.
  The error is at most half a round trip plus 10 ms.
- `summary.txt` and `summary.json` have the totals. `timeline.tsv` has one line for each second. The history also has
  the events: lost connections, restarts, changes of `mm_status`, divergences that a node found.

### What the check does

1. It waits for the end of the short TTLs and for the convergence: each node `mm_status:ok` and in sync, the same
   `mm_digest` on all nodes and replicas, and no replica behind (`--timeout`, 600 s). `mm_digest` also contains the
   clocks of deleted keys. Each node removes them at its own time, so the wait can be 10 to 80 s after a load.
2. It compares all keys of database 0 of all nodes and replicas: type, value and expire time. It also compares
   `DEBUG DIGEST` if the nodes permit it.
3. It examines each write with OK. The write is in the final state, or a newer write, a newer delete or the end of its
   TTL explains why it is not. Else the write is lost.
4. A counter must be the sum of all increments with OK, plus any part of the increments of unknown result.
5. It also finds values that no write made, elements that are there twice, a wrong order of the list elements of one
   worker and a wrong expire time.

`problems.jsonl` has all lost writes, differences and doubtful cases.

The clocks. The check says that a write is newer than another one only if one of these rules proves it:

1. The same node made both writes, and the second one started after the OK of the first one.
2. The exact clocks that the nodes gave to the writes. The load reads the clock of its write directly after the write
   (`MULTIMASTER KEYINFO`). These are the clocks that the nodes compare, so the clocks of the load hosts do not matter.
3. The range of the clock of a write. The load measures the clock of each node against its own clock each second, with
   an error of at most one round trip. The two ranges must not overlap.

If no rule proves the order, the write is doubtful. An exact clock that is not in its measured range proves nothing.
The check reports the doubtful cases apart, and the verdict is then `CHECK`, not `PASS`. These are also doubtful: a
history that is not complete (the load host stopped), a divergence that a node repaired, a read that did not give the
last OK write.

### Limits of the remote mode

- A loss that a later write replaced is not visible in the final state. The reads of the keys with one writer find a part
  of these cases.
- A write with a short TTL is not examined after the end of its TTL.
- With `appendfsync everysec`, a hard stop of a host can lose about 1 s of writes that got OK and did not reach another
  node. The check reports them as lost, with the time until the restart. This is correct: the client had an OK.
- A set member and a list element have one writer. Conflicts on the same set member, sorted sets, streams and cluster
  mode are not in the load.
- One load process sends a limited rate (Python, one CPU core; 4000 commands/s with 32
  workers in a local test). If `OK/s` stays below `--rate` on a node that is not slow,
  the load host is the limit. A site can have only one load for each run.
- The check reads large histories in parts, but it keeps the data of all nodes in memory.

## Lab image

The `jepsen` and `wan` modes use one image: the `valkey-server` and `valkey-cli` of a host build, the clock skew shim
of the test suite (`tests/helpers/clock_skew.c`), iptables and iproute2 (`docker/Dockerfile`). The base image must
have the glibc of the host (default `ubuntu:26.04`, `--base`).

```
make -C /path/to/valkey/src -j8 valkey-server valkey-cli
python3 mmtorture.py image --src /path/to/valkey --tag valkey-mm:lab
```

The image has the label `org.opencontainers.image.revision` and the environment variable `VALKEY_REV` with the git
revision of the tree (`-dirty` with changes). The jepsen mode writes it to `config.json`, the wan mode to
`summary.json`. `MMTORTURE_IMAGE` sets the default `--image`.

## Tools

`python3 mmtorture.py tool <name> ...`:

| Tool | What |
|---|---|
| `report RUN` | The text summary of a run directory of any mode |
| `soakcheck RUN` | Soak: the slopes, the growth check, the idle drain check and the verdict again from `samples.jsonl` and `summary.json`. It writes no file and needs no server. Exit code: 0 for `PASS`, 1 for another verdict, 2 for a usage error. |
| `keydiff PORT PORT ...` | The keys whose `DEBUG DIGEST-VALUE` or type differ on local nodes, with the values, the TTLs and `DEBUG MM-KEYINFO` |
| `opsof RUN KEY [SEED]` | The commands of each soak loader on one key, from the seed again, with the minute of each command |
| `opsplit --base-port P [--only ops] [--without ops]` | A 3-node mesh with a part of the soak load; divergences and convergence |
| `ttlwatch --base-port P` | A 3-node mesh with the list load: the TTLs that go away while the key stays |
| `edgettl BASE N [HSET\|HINCRBY]` | Hash writes on n2 at -4 to +4 ms around the expire time of the key on n1 |
| `opttl BASE` | The TTL of a key that a write on another node makes again after an element delete emptied it |
| `aofgrep FILE KEY` | The commands of an AOF file that contain the key |
| `holds RUN HH:MM:SS` | Wan: the seconds each node held the client writes after the heal of a cut |
| `wantable [TAG ...]` | Wan: a markdown table of the newest run of each name in `--out` |

## Reproduce the lab runs of 2026-12-22

The lab runs of 2026-12-22 used copies of these modes in separate scripts. These commands give the same load, events,
checks and pass rules. Set the progress file and tag as the labs did:

```
export VALKEY_SRC=/path/to/valkey/src MMTORTURE_LOG=/path/to/PROGRESS.log
```

Soak (`MMTORTURE_TAG=T-122`): the two 4 h runs ran at the same time on one host. Default options (3000 ops/s for each primary,
events each 5 min, a convergence check each 5 min, 30 min warmup, 3 h slope window):

```
python3 mmtorture.py soak --topology mesh --base-port 7861 --duration 14400 --tag 4h-b
python3 mmtorture.py soak --topology cluster --base-port 7871 --duration 14400 --tag 4h-c
python3 mmtorture.py soak --topology mesh --base-port 7861 --duration 900          # the 15 min checks
python3 mmtorture.py soak --topology cluster --base-port 7871 --duration 900
```

The 2026-12-22 cluster runs had a `clientkill` event that did nothing (no link of type `master` on a cluster primary).
This version kills the forward and the peer links in cluster mode, so a cluster run has 16 link kills in 4 h.

Jepsen (`MMTORTURE_TAG=T-123`), 600 s each, in three lanes (own prefix and subnet), image of the build under test:

```
J="python3 mmtorture.py jepsen --image valkey-mm:lab --duration 600"
# lane a: 10.123.7 / t123a, lane b: 10.123.8 / t123b, lane c: 10.123.9 / t123c
$J --prefix t123a --subnet 10.123.7 --nodes 3 --seed 1 --aof yes --name 3n-s1
$J --prefix t123a --subnet 10.123.7 --nodes 3 --seed 2 --aof no --name 3n-s2
$J --prefix t123a --subnet 10.123.7 --nodes 3 --seed 3 --aof mixed --name 3n-s3
$J --prefix t123a --subnet 10.123.7 --nodes 3 --seed 4 --aof yes --name 3n-s4
$J --prefix t123a --subnet 10.123.7 --nodes 3 --seed 5 --aof no --name 3n-s5
$J --prefix t123b --subnet 10.123.8 --nodes 3 --seed 6 --aof mixed --name 3n-s6
$J --prefix t123b --subnet 10.123.8 --nodes 3 --seed 7 --aof yes --name 3n-s7
$J --prefix t123b --subnet 10.123.8 --nodes 3 --seed 8 --aof no --name 3n-s8
$J --prefix t123b --subnet 10.123.8 --nodes 3 --seed 9 --aof mixed --name 3n-s9
$J --prefix t123b --subnet 10.123.8 --nodes 3 --seed 10 --aof yes --name 3n-s10
$J --prefix t123a --subnet 10.123.7 --nodes 5 --seed 11 --aof yes --name 5n-s11
$J --prefix t123b --subnet 10.123.8 --nodes 5 --seed 12 --aof no --name 5n-s12
$J --prefix t123a --subnet 10.123.7 --nodes 5 --seed 13 --aof mixed --name 5n-s13
python3 mmtorture.py jepsen --image valkey-mm:lab --prefix t123c --subnet 10.123.9 --clusters 2 --cluster-size 3 \
    --duration 150 --seed 5 --aof no --fault-kinds kill,term,pause,sides --name c2x3-repairstuck-rerun-s5
$J --prefix t123c --subnet 10.123.9 --clusters 2 --cluster-size 3 --seed 21 --aof yes --name c2x3-s21
$J --prefix t123c --subnet 10.123.9 --clusters 2 --cluster-size 3 --seed 22 --aof no --name c2x3-s22
$J --prefix t123c --subnet 10.123.9 --clusters 2 --cluster-size 3 --seed 23 --aof mixed --name c2x3-s23
```

The seed gives the same nemesis and worker choices; the timing of the host changes the history.

Wan (`MMTORTURE_TAG=T-339`), the matrix, each run one time (host ports 7951-7954, networks 10.93.1/10.93.2):

```
W="python3 mmtorture.py wan --image valkey-mm:lab --prefix t339 --cli-subnet 10.93.1 --wan-subnet 10.93.2 --host-port 7950"
$W steady lan --tag m;    $W steady wan --tag m
$W steady wan max_lag=2000 --tag lag2000;    $W steady wan nofwd=yes --tag nofwd
$W cut lan --tag m;       $W cut wan --tag m
$W restart lan --tag m;   $W restart wan --tag m
$W fullsync lan --tag m;  $W fullsync wan --tag m
$W fullsync lan mode=relink --tag relink;    $W fullsync wan mode=relink --tag relink
$W flow lan --tag m;      $W flow wan --tag m
$W flow wan max_lag=2000 --tag lag2000;      $W flow wan flow=no --tag off
python3 mmtorture.py tool wantable
```

The relink check with the fix (`MMTORTURE_TAG=T-414`, host ports 7961-7964, networks 10.94.1/10.94.2) and the cut
with the catch-up budget (`MMTORTURE_TAG=T-443`, host ports 7961-7964, networks 10.96.11/10.96.12):

```
python3 mmtorture.py wan fullsync wan mode=relink dur=200 --tag relink-fix2 --image valkey-mm:lab \
    --prefix t414 --cli-subnet 10.94.1 --wan-subnet 10.94.2 --host-port 7960
python3 mmtorture.py wan cut wan --tag m --image valkey-mm:lab \
    --prefix t443 --cli-subnet 10.96.11 --wan-subnet 10.96.12 --host-port 7960
python3 mmtorture.py tool holds runs/cut-wan-m <heal time HH:MM:SS>
```

Add `--dry-run` to a wan command to check its config first. The 2026-12-22 WAN images had the binaries built in a
Debian container; the lab image has host binaries. The server code is the same.

## Limits

- Torture mode: not covered: persistence, restart with data, cluster mode. The soak mode covers AOF and cluster mode,
  the jepsen mode covers AOF, restarts, kills and cluster mode.
- Not sent: the internal MM commands (`MMNEXTID`, `MMOP`, `MMFOLD`, `MVCCXADD`, `MVCCRESTORE`, `LISTOP`,
  `RESTORE-ASKING`). Also not sent: `MIGRATE` and `CLUSTER FLUSHSLOT`, because they need cluster mode or a second
  server.
- Consumer group state (`XGROUP`, `XACK`, `XCLAIM`, `XAUTOCLAIM`, the pending entries) is local to each node in MM.
  The harness sends these commands, but only the entries of the stream must be equal.
- The harness uses about one CPU core for each node. The probe times include the scheduling delay of the harness host.

## License

MIT. See [LICENSE](LICENSE).
