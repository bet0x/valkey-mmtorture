# valkey-mmtorture

A load and check harness for Valkey multi-master (MM). It starts local MM nodes, sends mixed commands to all nodes at
the same time, and then checks that all nodes have the same data.

A unit test sends a few frames in a known order. This harness acts like an application. Each node gets several
threads, each thread uses a pipeline, and two nodes often write the same key at the same time. Use it to find:

- nodes that keep different data after the load stops
- commutative writes that are lost or applied twice
- slow answers and event loop stalls
- crashes, assertions and errors that a normal Valkey does not give

The harness uses only the Python 3 standard library. It has its own RESP2 client with pipelining.

## Requirements

- Python 3.8 or later on Linux.
- A build of Valkey with multi-master support: [bet0x/valkey](https://github.com/bet0x/valkey), branch `unstable`.
  Upstream Valkey does not have multi-master.
- Free local ports. The default range is 7801 to 7899.

## Run

Give the directory with `valkey-server` and `valkey-cli` with `--src`, or set `VALKEY_SRC`. If you do neither, the
harness uses the `valkey-server` in your `PATH`.

```
export VALKEY_SRC=/path/to/valkey/src
python3 mmtorture.py --topology mesh --duration 60
python3 mmtorture.py --topology tester --duration 60
python3 mmtorture.py --topology mesh --duration 90 --faults --rate 400
python3 mmtorture.py --topology chain --nodes 4 --duration 60
```

Exit codes:

| Code | Meaning |
|---|---|
| 0 | PASS |
| 1 | FAIL: a check found a problem |
| 2 | ERROR: the nodes did not start or did not link |

The harness stops the nodes at the end. Use `--keep` to leave them running.

Each run writes to `runs/<YYYYmmdd-HHMMSS>-<topology>/`:

| File | Contents |
|---|---|
| `summary.txt` | The result of each check, for people |
| `summary.json` | The same data, for scripts |
| `samples.jsonl` | `INFO multimaster`, `INFO replication` and `INFO memory` of each node, every 5 seconds |
| `config.json` | The options of the run and the server version |
| `nodes/<name>/log` | The log of each node |

To also append the progress lines to a file, set `MMTORTURE_LOG=/path/to/file`.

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
| `--converge-timeout S` | 120 | Seconds to wait for equal digests after the load |
| `--faults` | off | Cause faults during the load |
| `--fault-interval S` | 15 | Seconds between two faults |
| `--fault-kinds LIST` | `kill,link,sleep,bgsave` | The faults to use |
| `--only LIST` | all | Send only these chaos write commands. `MULTI` and `EVAL` are toggles. |
| `--hll-reads` | off | Also send `PFCOUNT` to chaos HyperLogLog keys |
| `--seed N` | time | Seed of the random generator |
| `--server-args "..."` | none | More `valkey-server` arguments for each node |
| `--out DIR` | `runs/` | Output directory |
| `--keep` | off | Do not stop the nodes at the end |

To find which commands cause a divergence, send only some of them and no model keys:

```
python3 mmtorture.py --topology mesh --duration 20 --model-ratio 0 --only RPUSH,RENAME
```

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
| Counters | `INCR`, `INCRBY`, `DECR`, `DECRBY` | The sum of the accepted writes |
| Hash fields | `HINCRBY` | The sum for each field |
| Sets | `SADD` | The union of the members |
| Lists | `RPUSH` of unique elements | The same elements, in any order, no duplicates |
| Sorted sets | `ZINCRBY` | The sum of the increments for each member |
| Streams | `XADD *` | The same entries, no duplicates |
| HyperLogLog | `PFADD` of unique elements | `PFCOUNT` within `--hll-tol` of the true count |
| Strings | `APPEND` of unique tokens | The same tokens, no duplicates |

A write that returns an error did not change the data, so the harness does not count it. If the connection closes
before the reply comes, the result is unknown. The check then accepts both results.

### Chaos keys

The chaos keys are `c:<type>:<n>`, a few hundred keys in all. They get commands that do not commute, so the harness
cannot calculate their value. It only checks that all nodes have the same value at the end. The commands include:

- strings: `SET` with its options, `GETSET`, `GETDEL`, `GETEX`, `SETRANGE`, `APPEND`, `SETBIT`, `BITFIELD`, `MSET`,
  `MSETNX`, `INCRBYFLOAT`
- keys: `DEL`, `UNLINK`, the `EXPIRE` family, `PERSIST`, `RENAME`, `RENAMENX`, `COPY`, `SORT ... STORE`
- hashes, lists, sets, sorted sets, streams with consumer groups, HyperLogLog, `GEOADD`
- `MULTI`/`EXEC` with 2 to 5 writes, and `EVAL` of a script with 2 writes
- reads: `GET`, `HGETALL`, `LRANGE`, `ZRANGE`, `XRANGE`, `SCAN`

About 4% of the commands use a key of another type, to cause type conflicts.

### Errors

On chaos keys, errors such as `WRONGTYPE`, `no such key`, `NOGROUP` and `not an integer` are expected. All other errors
are unexpected and fail the run, for example:

- any error on a model key
- an error that names MM, replay, clock or multi-master
- a closed connection

## Checks

1. **Probes.** A separate connection to each node sends `PING` and `INFO multimaster` every 200 ms. A probe that takes
   longer than `--slow-ms` fails the run. A probe during a fault on that node does not count.
2. **Convergence.** After the load stops, all nodes must show the same `mm_digest` and `DEBUG DIGEST` in 3 polls in a
   row, 1 second apart.
3. **Model keys.** The harness compares the value on each node with the expected value. With `kill` faults this check
   only warns. The nodes have no persistence, so a node that the harness kills loses the writes that it accepted but
   did not send yet.
4. **Key diff.** The harness reads all keys of all nodes with `SCAN`, and compares `TYPE` and `DEBUG DIGEST-VALUE`. It
   checks a key that differs up to 3 more times, because a key can expire between two reads. Then it writes the first
   20 elements and the `PTTL` of the key on each node. HyperLogLog keys with equal registers (`PFDEBUG GETREG`) that
   differ only in the cached count do not fail the run.
5. **Logs.** The harness counts the lines with `WATCHDOG`, `crashed`, `Assertion`, `panic`, `MASTER aborted`,
   `Unexpected` or `divergence` in the log of each node. To find event loop stalls, each node starts with
   `--watchdog-period 1000`. A `WATCHDOG` line during a fault on that node does not count.
6. **Errors.** See [Errors](#errors).

The key diff runs before the model check, because the `PFCOUNT` of the model check writes the HyperLogLog cache.

## Faults

With `--faults`, the harness causes one fault every `--fault-interval` seconds during the load:

| Fault | What the harness does |
|---|---|
| `kill` | `kill -9` of a node, then a start with the same port, directory and links |
| `link` | `CLIENT KILL TYPE master` or `TYPE replica` on a node |
| `sleep` | `DEBUG SLEEP 2` on a node |
| `bgsave` | `BGSAVE` on a node |

Without `--rate`, a long run with faults can make a dataset of several GB. Then the full syncs after each `kill` take a
long time. Use `--rate` to keep the dataset small.

## Limits

- Not covered: `FUNCTION`, persistence, restart with data, cluster mode.
- The harness uses about one CPU core for each node. The probe times include the scheduling delay of the harness host.

## License

MIT. See [LICENSE](LICENSE).
