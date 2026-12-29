"""Map airport codes seen in the TFMS feed (ICAO, or FAA location identifiers) to IATA.

Source: OurAirports airports.csv (public domain). Rules, in order:
  1. A code equal to an airport's icao_code, gps_code or ident (closed airports skipped) -> that airport.
  2. A 3-character code equal to a US airport's local_code (FAA identifier) -> that airport.
Ties go to the larger airport type, then to one that has an IATA code. No match, or an airport
with no IATA code, gives None. Nothing is guessed from the shape of the code.
"""
import csv

RANK = {"large_airport": 5, "medium_airport": 4, "small_airport": 3, "seaplane_base": 2, "heliport": 1}


def build(path):
    by_icao, by_faa = {}, {}

    def better(cur, row):
        if cur is None: return True
        a = (RANK.get(row["type"], 0), bool(row["iata_code"]))
        b = (RANK.get(cur["type"], 0), bool(cur["iata_code"]))
        return a > b

    with open(path, encoding="utf-8", newline="") as fh:
        for row in csv.DictReader(fh):
            if row["type"] == "closed":
                continue
            for k in {row["icao_code"], row["gps_code"], row["ident"]}:
                if k and better(by_icao.get(k), row):
                    by_icao[k] = row
            if row["iso_country"] == "US" and row["local_code"] and better(by_faa.get(row["local_code"]), row):
                by_faa[row["local_code"]] = row
    return by_icao, by_faa


def to_iata(tables, code):
    """IATA code for a feed airport code, or None."""
    if not code:
        return None
    code = code.strip().upper()
    by_icao, by_faa = tables
    row = by_icao.get(code)
    if row is None and len(code) == 3:
        row = by_faa.get(code)
    return (row["iata_code"] or None) if row else None
