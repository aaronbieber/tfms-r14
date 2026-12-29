# tfms-r14

A small service that turns the FAA's **TFMS R14 flight data feed** (from SWIM) into a route lookup: give it a callsign, get back the origin and destination of the flight in the air now, from filed flight plans.

It was written for the [tar1090 Nearby Flights](https://github.com/aaronbieber/overhead-flights) Tronbyt app, and any client on your network can use it.

## How it works

- Consumes your SWIM queue over Solace and keeps one row per flight in SQLite.
- Keeps flights seen in the last 36 hours, and at most the newest 2 per callsign. Raw messages are not stored.
- Acknowledges messages only after they are committed to disk, and reconnects after failures.
- Converts the feed's airport codes (ICAO or FAA identifiers) to IATA using [OurAirports](https://ourairports.com/data/) data.

## Before you start: the FAA agreement

You need your own SWIM subscription to TFMS flight data, requested through the FAA's [SWIFT portal](https://portal.swim.faa.gov/). **No FAA data is included in this repository.** Your agreement with the FAA governs what you may store, display and redistribute, including any rules about aircraft whose owners have asked not to be shown (LADD). This software does **not** apply the LADD list or any other filtering. Read your agreement; complying with it is your responsibility.

The lookup has **no authentication**. Run it only on a trusted network and do not expose it to the internet.

## Requirements

- Docker with Docker Compose.
- SWIM connection details: host, message VPN, user name, password and queue name.
- Outbound access to your SWIM broker (usually TCP 55443). The feed is busy, so use a machine that stays on.

## Installation

```sh
git clone https://github.com/aaronbieber/tfms-r14.git
cd tfms-r14

cp .env.example .env && chmod 600 .env
$EDITOR .env                       # your SWIM connection details

mkdir -p data
curl -fL -o data/airports.csv https://davidmegginson.github.io/ourairports-data/airports.csv

docker compose up -d --build
docker compose logs -f             # expect "connected and bound to the queue"
```

The container runs as user ID 1000, which must be able to write to `data/`. If your user ID differs, run `sudo chown 1000 data`.

Check it:

```sh
curl http://localhost:8099/health
curl 'http://localhost:8099/lookup?acid=UAL1'
```

## Configuration

Set in `.env`, or under `environment:` in `docker-compose.yml`.

| Variable | Default | Meaning |
|---|---|---|
| `SOLACE_HOST` | required | Broker URL, for example `tcps://host:55443`. |
| `SOLACE_VPN` | required | Message VPN. |
| `SOLACE_USERNAME`, `SOLACE_PASSWORD` | required | Credentials. |
| `SOLACE_QUEUE` | required | Your queue name. |
| `TFMS_DB` | `data/flights.db` | SQLite database. |
| `TFMS_AIRPORTS` | `data/airports.csv` | OurAirports CSV. |
| `TFMS_PORT` | `8099` | HTTP port. If you change it, change the port mapping and health check too. |
| `TFMS_KEEP_HOURS` | `36` | Drop flights not seen for this long. |
| `TFMS_KEEP_PER_ACID` | `2` | Flights kept per callsign. |

## API

### `GET /lookup?acid=<callsign>`

Returns 404 if there is no current flight. A flight that has not departed counts only if it is due within an hour.

```json
{
  "acid": "EXA123",
  "origin": "BOS",
  "destination": "DEN",
  "iata_complete": true,
  "origin_feed_code": "KBOS",
  "destination_feed_code": "KDEN",
  "state": "tracked",
  "aircraft_type": "B738",
  "etd": "2030-01-01T12:00:00Z",
  "etd_actual": true,
  "eta": "2030-01-01T16:30:00Z",
  "progress_time_based": 0.42,
  "position": {"lat": 41.9, "lon": -78.1, "alt_fl": 350, "speed_kt": 440, "age_s": 12},
  "flight_ref": "000000000"
}
```

(Illustrative values, not real data.) `origin` and `destination` are IATA codes, or `null` for airfields that have none. `state` is `tracked` (position under 10 minutes old), `departed` or `scheduled`.

### `GET /health`

Counters and the age of the last message. Returns 503 until messages arrive, and again if none has arrived for 2 minutes.

## Keeping airport data current

`update_airports.py` downloads a fresh CSV, sanity-checks it, restarts the container if it changed, and restores the old file if the service does not come back healthy. Run it on the Docker host from cron, for example quarterly:

```
0 4 15 3,6,9,12 * cd /path/to/tfms-r14 && /usr/bin/python3 -B update_airports.py >> update_airports.log 2>&1
```

Add `--dry-run` to check without changing anything. For failure alerts, put a webhook URL in a file named `notify-url` beside the script (or point `TFMS_NOTIFY_FILE` at one).

## Looking at the raw feed

`collect.py` saves raw messages to `raw/` for inspection. It **consumes** them from your queue, so stop the service first (`docker compose stop`).

```sh
python3 -m venv .venv && .venv/bin/pip install solace-pubsubplus
.venv/bin/python collect.py --max 20
```

## License

[MIT](LICENSE)
