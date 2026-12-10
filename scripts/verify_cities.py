"""Refresh the Indian city catalog from the GeoNames data export."""
import argparse
from math import hypot
from pathlib import Path

from zipfile import ZipFile

from config import CITIES
from src.storage import write_json

NAMES = (
    ("Bengaluru", "Bangalore", "Karnataka"), ("Mysuru", "Mysore", "Karnataka"),
    ("Mumbai", "Mumbai", "Maharashtra"), ("Delhi", "Delhi", "Delhi"), ("Chennai", "Chennai", "Tamil Nadu"),
    ("Hyderabad", "Hyderabad", "Telangana"), ("Kolkata", "Kolkata", "West Bengal"),
    ("Ahmedabad", "Ahmedabad", "Gujarat"), ("Pune", "Pune", "Maharashtra"), ("Surat", "Surat", "Gujarat"),
    ("Jaipur", "Jaipur", "Rajasthan"), ("Lucknow", "Lucknow", "Uttar Pradesh"),
    ("Kanpur", "Kanpur", "Uttar Pradesh"), ("Nagpur", "Nagpur", "Maharashtra"),
    ("Indore", "Indore", "Madhya Pradesh"), ("Bhopal", "Bhopal", "Madhya Pradesh"),
    ("Patna", "Patna", "Bihar"), ("Ranchi", "Ranchi", "Jharkhand"),
    ("Bhubaneswar", "Bhubaneswar", "Odisha"), ("Cuttack", "Cuttack", "Odisha"),
    ("Visakhapatnam", "Visakhapatnam", "Andhra Pradesh"), ("Vijayawada", "Vijayawada", "Andhra Pradesh"),
    ("Tirupati", "Tirupati", "Andhra Pradesh"), ("Kochi", "Kochi", "Kerala"),
    ("Thiruvananthapuram", "Thiruvananthapuram", "Kerala"), ("Kozhikode", "Kozhikode", "Kerala"),
    ("Coimbatore", "Coimbatore", "Tamil Nadu"), ("Madurai", "Madurai", "Tamil Nadu"),
    ("Mangaluru", "Mangalore", "Karnataka"), ("Hubballi", "Hubli", "Karnataka"),
    ("Belagavi", "Belgaum", "Karnataka"), ("Panaji", "Panaji", "Goa"),
    ("Nashik", "Nashik", "Maharashtra"), ("Aurangabad", "Aurangabad", "Maharashtra"),
    ("Rajkot", "Rajkot", "Gujarat"), ("Bhuj", "Bhuj", "Gujarat"),
    ("Jaisalmer", "Jaisalmer", "Rajasthan"), ("Jodhpur", "Jodhpur", "Rajasthan"),
    ("Udaipur", "Udaipur", "Rajasthan"), ("Shimla", "Shimla", "Himachal Pradesh"),
    ("Dehradun", "Dehradun", "Uttarakhand"), ("Srinagar", "Srinagar", "Jammu and Kashmir"),
    ("Leh", "Leh", "Ladakh"), ("Chandigarh", "Chandigarh", "Chandigarh"),
    ("Amritsar", "Amritsar", "Punjab"), ("Guwahati", "Guwahati", "Assam"),
    ("Shillong", "Shillong", "Meghalaya"), ("Imphal", "Imphal", "Manipur"),
    ("Aizawl", "Aizawl", "Mizoram"), ("Sri Vijaya Puram", "Port Blair", "Andaman and Nicobar"),
)
def geocode(item, rows, regions):
    name, query, region = item
    match_names = {name.casefold(), query.casefold()}
    matches = [row for row in rows if region.casefold() in regions.get(row[10], "").casefold()
               and match_names.intersection(value.casefold() for value in (*row[1:3], *row[3].split(",")))]
    if not matches:
        raise ValueError(f"No Indian settlement found for {query} in {region}.")
    match = max(matches, key=lambda row: int(row[14] or 0))
    geo_lat, geo_lon = float(match[4]), float(match[5])
    lat, lon = CITIES.get(name, (geo_lat, geo_lon))
    if name in CITIES and hypot(lat - geo_lat, lon - geo_lon) > 0.15:
        raise ValueError(f"Existing coordinates for {name} differ materially from GeoNames.")
    return {"name": name, "latitude": lat, "longitude": lon, "region": regions[match[10]],
            "geonames_id": int(match[0]), "geonames_name": match[1],
            "geonames_latitude": geo_lat, "geonames_longitude": geo_lon}


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("output", type=Path)
    parser.add_argument("dump", type=Path)
    parser.add_argument("regions", type=Path)
    args = parser.parse_args()
    with ZipFile(args.dump) as archive:
        data = archive.read("cities15000.txt").decode("utf-8")
    rows = [line.split("\t") for line in data.splitlines()]
    indian = [row for row in rows if row[8] == "IN" and row[6] == "P"]
    regions = {key[3:]: label for key, label, *_ in
               (line.split("\t") for line in args.regions.read_text(encoding="utf-8").splitlines())
               if key.startswith("IN.")}
    cities = [geocode(item, indian, regions) for item in NAMES]
    if len({city["geonames_id"] for city in cities}) != len(cities):
        raise ValueError("Multiple configured names resolve to one settlement.")
    write_json(args.output, cities)
    print(f"Verified {len(cities)} Indian city coordinates against GeoNames.")