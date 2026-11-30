"""A fake Airbyte source, for dagron-step-connector's tests.

Speaks the protocol a source image's entrypoint speaks: `spec`, `check`,
`discover`, `read --config FILE --catalog FILE`, each answering with JSON
messages on stdout. What it does is the config's to say:

- `records`: how many records each stream read sends (default 2).
- `mode`: `ok` (default); `fail` (a TRACE error, then exit 1); `stray` (a
  record of a stream not asked for); `big` (records of 1 MB each); `hang`
  (sends one record, then sleeps); `noise` (a line that is no message);
  `endless` (a record whose line never ends); `nodata` (a record with no
  data); `precise` (a record whose numbers no float holds, its keys unsorted);
  `oddtrace` (a TRACE error with a `record` field of no record's shape);
  `cutrecord` (a record, then a RECORD line cut short, then exit 0);
  `cutfirst` (the same, the cut line's `record` before its `type`);
  `cutdiscover` (`discover` sends a LOG cut short, then its catalog);
  `namespaced` (its streams in the namespace `shop`; a record of `orders`
  there, one naming none, as Airbyte's Python CDK writes them, and then one
  in another); `otherns` (its streams in none, and a record of `orders` in
  the namespace `other`); `badkey` (`check` says FAILED, naming the key, and
  `discover` would say so if asked); `checknoise` (`check` prints a line that
  is no message before its status).
- `seen`: a file it writes what it was given to: its config, the catalog,
  the state, and its environment's names.

Given `--state` (a list of per-stream states), a stream read `incremental`
goes on from its cursor: its records' ids start where the last read's ended.
Each stream's read ends with a STATE holding its cursor, unless `mode` is
`nostate`.

It logs its `api_key` as a careless connector might, so a test sees it masked.
The standard library only.
"""

import json
import os
import sys
import time

STREAMS = [
    {"name": "orders", "json_schema": {}, "supported_sync_modes": ["full_refresh", "incremental"], "default_cursor_field": ["id"]},
    {"name": "customers", "json_schema": {}, "supported_sync_modes": ["full_refresh"]},
    {"name": "events", "json_schema": {}, "supported_sync_modes": ["incremental"], "default_cursor_field": ["ts"]},
]

SPEC = {
    "connectionSpecification": {
        "type": "object",
        "required": ["api_key"],
        "properties": {
            "api_key": {"type": "string", "airbyte_secret": True},
            # A secret by the connector's word, under a name that says nothing.
            "partner_code": {"type": "string", "airbyte_secret": True},
            "start_date": {"type": "string"},
            "records": {"type": "integer"},
            "mode": {"type": "string"},
            "seen": {"type": "string"},
            "credentials": {
                "oneOf": [
                    {"properties": {"auth_type": {"const": "oauth"}, "refresh_token": {"airbyte_secret": True}}},
                    {"properties": {"auth_type": {"const": "none"}}},
                ]
            },
        },
    }
}


def say(message):
    print(json.dumps(message), flush=True)


def log(level, text):
    say({"type": "LOG", "log": {"level": level, "message": text}})


def arg(name):
    args = sys.argv[1:]
    return args[args.index(name) + 1]


def main():
    command = sys.argv[1]
    if command == "spec":
        say({"type": "SPEC", "spec": SPEC})
        return 0
    with open(arg("--config")) as f:
        config = json.load(f)
    if command == "check":
        if config.get("mode") == "checknoise":
            print(f"checking with key {config.get('api_key')}", flush=True)
        if config.get("mode") == "badkey":
            status = {"status": "FAILED", "message": f"401 Unauthorized: the key {config.get('api_key')} is not valid"}
        else:
            status = {"status": "SUCCEEDED"}
        say({"type": "CONNECTION_STATUS", "connectionStatus": status})
        return 0
    if command == "discover":
        log("INFO", "discovering")
        if config.get("mode") == "badkey":
            log("ERROR", "discover was asked after a failed check")
        if config.get("mode") == "cutdiscover":
            print('{"type":"LOG","log":{"level":"INFO","message":"discovering with key ' + config.get("api_key", ""), flush=True)
        streams = STREAMS
        if config.get("mode") == "namespaced":
            streams = [dict(s, namespace="shop") for s in STREAMS]
        say({"type": "CATALOG", "catalog": {"streams": streams}})
        return 0
    if command != "read":
        print(f"unknown command {command}", file=sys.stderr)
        return 2
    with open(arg("--catalog")) as f:
        catalog = json.load(f)
    given = None
    if "--state" in sys.argv:
        with open(arg("--state")) as f:
            given = json.load(f)
    cursors = {}
    for m in given if isinstance(given, list) else []:
        if m.get("type") == "STREAM":
            cursors[m["stream"]["stream_descriptor"]["name"]] = m["stream"].get("stream_state", {}).get("cursor", 0)
    if config.get("seen"):
        with open(config["seen"], "w") as f:
            json.dump({"config": config, "catalog": catalog, "state": given, "env": sorted(os.environ)}, f)
    mode = config.get("mode", "ok")
    log("INFO", f"reading with key {config.get('api_key')}")
    print(f"warning: the key {config.get('api_key')} is about to expire", file=sys.stderr, flush=True)
    if mode == "noise":
        print("this line is no message", flush=True)
        print({"note": "a dict, as Python prints one"}, flush=True)
    if mode == "cutrecord":
        say({"type": "RECORD", "record": {"stream": "orders", "data": {"id": 1}, "emitted_at": 0}})
        print('{"type":"RECORD","record":{"stream":"orders","data":{"id":2,"na', flush=True)
        return 0
    if mode == "cutfirst":
        say({"type": "RECORD", "record": {"stream": "orders", "data": {"id": 1}, "emitted_at": 0}})
        print('{"record":{"stream":"orders","data":{"id":2', flush=True)
        return 0
    if mode == "namespaced":
        say({"type": "RECORD", "record": {"stream": "orders", "namespace": "shop", "data": {"id": 0}, "emitted_at": 0}})
        say({"type": "RECORD", "record": {"stream": "orders", "data": {"id": 1}, "emitted_at": 0}})
        say({"type": "RECORD", "record": {"stream": "orders", "namespace": "other", "data": {"id": 2}, "emitted_at": 0}})
    if mode == "otherns":
        say({"type": "RECORD", "record": {"stream": "orders", "data": {"id": 0}, "emitted_at": 0}})
        say({"type": "RECORD", "record": {"stream": "orders", "namespace": "other", "data": {"id": 1}, "emitted_at": 0}})
    if mode == "oddtrace":
        say({"type": "TRACE", "record": 5, "trace": {"type": "ERROR", "error": {"message": "Rate limited"}}})
    if mode == "precise":
        print('{"type":"RECORD","record":{"stream":"orders","data":'
              '{"amount":12345678901234567890123,"price":0.12345678901234567890,"b":1,"a":2},"emitted_at":0}}',
              flush=True)
    if mode == "nodata":
        say({"type": "RECORD", "record": {"stream": "orders", "emitted_at": 0}})
    if mode == "endless":
        sys.stdout.write('{"type":"RECORD","record":{"stream":"orders","data":{"pad":"')
        chunk = "x" * (1 << 20)
        while True:
            sys.stdout.write(chunk)
    for configured in catalog["streams"]:
        name = configured["stream"]["name"]
        start = cursors.get(name, 0) if configured["sync_mode"] == "incremental" else 0
        end = start + config.get("records", 2)
        for i in range(start, end):
            data = {"id": i, "stream": name, "start": config.get("start_date"), "note": "a \"quoted\"\nline"}
            if mode == "big":
                data["pad"] = "x" * 1_000_000
            say({"type": "RECORD", "record": {"stream": name, "data": data, "emitted_at": 0}})
            if mode == "hang":
                time.sleep(3600)
        if mode != "nostate":
            say({"type": "STATE", "state": {"type": "STREAM", "stream": {
                "stream_descriptor": {"name": name}, "stream_state": {"cursor": end}}, "sourceStats": {"recordCount": end - start}}})
    if mode == "stray":
        say({"type": "RECORD", "record": {"stream": "refunds", "data": {"id": 1}, "emitted_at": 0}})
    if mode == "fail":
        say({"type": "TRACE", "trace": {"type": "ERROR", "error": {
            "message": "Invalid API key", "internal_message": f"401 for key {config.get('api_key')}"}}})
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
