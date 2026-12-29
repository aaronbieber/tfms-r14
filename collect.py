#!/usr/bin/env python3
"""Save raw TFMS R14 messages from the SWIM queue to disk, then acknowledge them.

Each message is written to raw/YYYY-MM-DD/ and fsynced BEFORE it is acknowledged, so a
crash cannot lose a message the queue has already deleted. Settings come from .env.
The password is never printed.

    .venv/bin/python collect.py --max 20          # first look
    .venv/bin/python collect.py --seconds 3600
"""
import argparse, gzip, json, os, sys, time, datetime
from solace.messaging.messaging_service import MessagingService
from solace.messaging.config.transport_security_strategy import TLS
from solace.messaging.resources.queue import Queue
from solace.messaging.errors.pubsubplus_client_error import PubSubPlusClientError

HERE = os.path.dirname(os.path.abspath(__file__))


def load_env(path):
    env = {}
    for line in open(path):
        line = line.strip()
        if line and not line.startswith("#") and "=" in line:
            k, v = line.split("=", 1)
            env[k.strip()] = v.strip()
    return env


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--max", type=int, default=0, help="stop after this many messages (0 = no limit)")
    ap.add_argument("--seconds", type=int, default=0, help="stop after this many seconds (0 = no limit)")
    ap.add_argument("--wait-ms", type=int, default=5000)
    a = ap.parse_args()
    e = load_env(os.path.join(HERE, ".env"))
    for k in ("SOLACE_HOST", "SOLACE_VPN", "SOLACE_USERNAME", "SOLACE_PASSWORD", "SOLACE_QUEUE"):
        if not e.get(k):
            sys.exit("missing %s in .env" % k)

    props = {
        "solace.messaging.transport.host": e["SOLACE_HOST"],
        "solace.messaging.service.vpn-name": e["SOLACE_VPN"],
        "solace.messaging.authentication.scheme.basic.username": e["SOLACE_USERNAME"],
        "solace.messaging.authentication.scheme.basic.password": e["SOLACE_PASSWORD"],
    }
    tls = TLS.create().with_certificate_validation(True, True, "/etc/ssl/certs")
    service = MessagingService.builder().from_properties(props).with_transport_security_strategy(tls).build()
    service.connect()
    print("connected")
    receiver = (service.create_persistent_message_receiver_builder()
                .with_message_client_acknowledgement()
                .build(Queue.durable_exclusive_queue(e["SOLACE_QUEUE"])))
    receiver.start()
    print("bound to queue; receiving")

    t0 = time.time(); n = 0; nbytes = 0
    try:
        while True:
            if a.max and n >= a.max: break
            if a.seconds and time.time() - t0 >= a.seconds: break
            msg = receiver.receive_message(a.wait_ms)
            if msg is None:
                continue
            payload = msg.get_payload_as_bytes()
            if payload is None:
                payload = (msg.get_payload_as_string() or "").encode()
            now = datetime.datetime.now(datetime.timezone.utc)
            d = os.path.join(HERE, "raw", now.strftime("%Y-%m-%d"))
            os.makedirs(d, exist_ok=True)
            base = os.path.join(d, now.strftime("%H%M%S.%f") + "-%06d" % n)
            meta = {"received_utc": now.isoformat(), "bytes": len(payload)}
            for name, fn in (("message_id", lambda: msg.message_id),
                             ("destination", lambda: msg.get_destination_name()),
                             ("redelivered", lambda: msg.is_redelivered() if hasattr(msg, "is_redelivered") else None),
                             ("class_of_service", lambda: msg.get_class_of_service()),
                             ("sender_timestamp", lambda: msg.get_sender_timestamp()),
                             ("properties", lambda: msg.get_properties() if hasattr(msg, "get_properties") else None)):
                try:
                    v = fn()
                    json.dumps(v)
                    meta[name] = v
                except Exception:
                    pass
            with gzip.open(base + ".payload.gz", "wb") as f:
                f.write(payload); f.flush(); os.fsync(f.fileno())
            with open(base + ".meta.json", "w") as f:
                json.dump(meta, f); f.flush(); os.fsync(f.fileno())
            receiver.ack(msg)          # only after the message is safely on disk
            n += 1; nbytes += len(payload)
            if n % 50 == 0:
                print("%d messages, %d bytes, %.0f s" % (n, nbytes, time.time() - t0))
    finally:
        print("done: %d messages, %d payload bytes, %.0f s" % (n, nbytes, time.time() - t0))
        try: receiver.terminate()
        except Exception: pass
        service.disconnect()


if __name__ == "__main__":
    try:
        main()
    except PubSubPlusClientError as ex:
        sys.exit("Solace error: %s" % ex)
