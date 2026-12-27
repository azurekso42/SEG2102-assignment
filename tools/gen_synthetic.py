"""Generate a seeded random-walk time series and write it to InfluxDB 2.x.

Matches the authors' synthetic schema: measurement synthetic<N>, fields value_1..value_5.
The original generator notebook is behind a SharePoint link, so this reimplements it:
same span for every size (sampling interval shrinks as N grows), random walk per field.

Usage: python -I gen_synthetic.py <n_points> <measurement> [--seed 42] [--dry-run]
Reads INFLUX_URL / INFLUX_ORG / INFLUX_BUCKET / INFLUX_TOKEN from ../local.env.
"""
import argparse
import pathlib
import random
import urllib.request

SPAN_MS = 365 * 24 * 3600 * 1000  # one year, fixed across dataset sizes
START_MS = 1_672_531_200_000      # 2023-01-01T00:00:00Z
FIELDS = 5
BATCH = 50_000


def load_env():
    env = {}
    for line in (pathlib.Path(__file__).parent.parent / "local.env").read_text().splitlines():
        k, _, v = line.partition("=")
        env[k.strip()] = v.strip()
    return env


def lines(n, measurement, seed):
    rng = random.Random(seed)
    step = SPAN_MS // n
    vals = [0.0] * FIELDS
    for i in range(n):
        for f in range(FIELDS):
            vals[f] += rng.gauss(0, 1)
        fields = ",".join(f"value_{f + 1}={vals[f]:.6f}" for f in range(FIELDS))
        yield f"{measurement} {fields} {START_MS + i * step}"


def delete_measurement(env, measurement):
    import json
    url = f"{env['INFLUX_URL']}/api/v2/delete?org={env['INFLUX_ORG']}&bucket={env['INFLUX_BUCKET']}"
    body = json.dumps({"start": "1970-01-01T00:00:00Z", "stop": "2100-01-01T00:00:00Z",
                       "predicate": f'_measurement="{measurement}"'}).encode()
    req = urllib.request.Request(url, data=body, method="POST", headers={
        "Authorization": f"Token {env['INFLUX_TOKEN']}", "Content-Type": "application/json"})
    with urllib.request.urlopen(req) as r:
        assert r.status == 204, r.status


def write(env, body):
    url = f"{env['INFLUX_URL']}/api/v2/write?org={env['INFLUX_ORG']}&bucket={env['INFLUX_BUCKET']}&precision=ms"
    req = urllib.request.Request(url, data=body.encode(), method="POST",
                                 headers={"Authorization": f"Token {env['INFLUX_TOKEN']}"})
    with urllib.request.urlopen(req) as r:
        assert r.status == 204, r.status


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("n", type=int)
    ap.add_argument("measurement")
    ap.add_argument("--seed", type=int, default=42)
    ap.add_argument("--dry-run", action="store_true")
    ap.add_argument("--reset", action="store_true", help="delete the measurement first (used before update experiments)")
    a = ap.parse_args()
    assert a.n > 0 and a.measurement.isidentifier()

    gen = lines(a.n, a.measurement, a.seed)
    if a.dry_run:  # self-check: deterministic output, monotonic timestamps
        first = [next(gen) for _ in range(3)]
        again = list(__import__("itertools").islice(lines(a.n, a.measurement, a.seed), 3))
        assert first == again
        ts = [int(l.rsplit(" ", 1)[1]) for l in first]
        assert ts == sorted(ts) and len(set(ts)) == 3
        print("\n".join(first))
        return

    env = load_env()
    if a.reset:
        delete_measurement(env, a.measurement)
    buf, done = [], 0
    for line in gen:
        buf.append(line)
        if len(buf) == BATCH:
            write(env, "\n".join(buf)); done += len(buf); buf = []
            if done % 500_000 == 0:
                print(f"{done:,} points", flush=True)
    if buf:
        write(env, "\n".join(buf)); done += len(buf)
    print(f"done: {done:,} points into {a.measurement}")


if __name__ == "__main__":
    main()
