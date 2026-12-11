#!/usr/bin/env python3
import argparse
import json
import os
import sys
import time
from urllib.error import HTTPError
from urllib.request import urlopen

STAGES = {"mongo-sharding": 1, "mongo-sharding-repl": 3, "sharding-repl-cache": 3}
SHARDS = {"shard1", "shard2"}
BASE_URL = f"http://127.0.0.1:{os.environ.get('APP_PORT') or '8080'}"


def require(condition, message):
    if not condition:
        raise ValueError(message)


def get(path, timeout=5):
    start = time.perf_counter()
    with urlopen(BASE_URL + path, timeout=timeout) as response:
        body = response.read()
        elapsed = time.perf_counter() - start
        require(response.status == 200, f"{path}: HTTP {response.status}")
        return json.loads(body), response.headers, elapsed


def wait_for_api():
    deadline = time.monotonic() + 45
    while True:
        try:
            return get("/", timeout=min(2, max(0.01, deadline - time.monotonic())))[0]
        except HTTPError:
            raise  # The API is listening; its failure is not a readiness delay.
        except OSError:
            if time.monotonic() >= deadline:
                raise
            time.sleep(0.25)


def verify_cache():
    path = "/helloDoc/users"
    baseline, _, elapsed = get(path)
    require(len(baseline["users"]) == 1000, "Expected 1000 users")
    print(f"{path}: first {elapsed * 1000:.1f} ms, {len(baseline['users'])} users")
    deadline = time.perf_counter() + 60
    warm_times = []
    for i in range(1, 4):
        body, headers, elapsed = get(path)
        print(f"{path}: repeat {i}: {elapsed * 1000:.1f} ms")
        require(time.perf_counter() < deadline, "Cache repeats exceeded the 60 s window")
        require(body == baseline, "Cache repeat returned different users")
        require(headers.get("ETag"), "Cache repeat lacks ETag")
        require("max-age=" in headers.get("Cache-Control", ""), "Cache repeat lacks max-age")
        warm_times.append(elapsed)
    require(all(elapsed < 0.100 for elapsed in warm_times), "Every repeat must be below 100 ms")


def verify(stage):
    root = wait_for_api()
    count = get("/helloDoc/count")[0]["items_count"]
    hello_doc = root["collections"]["helloDoc"]
    owned = hello_doc["documents_by_shard"]
    require(root["mongo_topology_type"] == "Sharded", "Expected sharded topology")
    require(root["mongo_is_mongos"] is True, "API is not connected to mongos")
    require(count == hello_doc["documents_count"] == 1000, "Expected 1000 documents on both endpoints")
    require(set(owned) == SHARDS and min(owned.values()) > 0 and sum(owned.values()) == count,
            f"Invalid distribution: {owned}; count={count}")
    replicas = root["replica_sets"]
    require(set(replicas) == SHARDS == set(root["shards"]), "Expected shard1 and shard2")
    for shard, replica in sorted(replicas.items()):
        expected_members = {f"{shard}-{i}:27018" for i in range(1, STAGES[stage] + 1)}
        require(replica["member_count"] == len(replica["members"]) == STAGES[stage]
                and set(replica["members"]) == expected_members,
                f"Invalid {shard} members: {replica}")
    cache = stage == "sharding-repl-cache"
    require(root["cache_enabled"] is cache, f"Expected cache_enabled={cache}")
    print(f"{stage}: {count} documents, {owned}, members per shard={STAGES[stage]}, cache={cache}")
    if cache:
        verify_cache()


def main():
    parser = argparse.ArgumentParser(description="Verify a running Compose stage on loopback")
    parser.add_argument("stage", choices=STAGES)
    args = parser.parse_args()
    try:
        verify(args.stage)
    except (OSError, ValueError, KeyError, TypeError) as error:
        print(f"{BASE_URL}: {error}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
