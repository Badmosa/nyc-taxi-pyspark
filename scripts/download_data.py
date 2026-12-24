"""Download the six 2025 yellow taxi files and the zone lookup into data/ (skips files already there)."""
import pathlib
import urllib.request

BASE = "https://d37ci6vzurychx.cloudfront.net"
FILES = {f"yellow_tripdata_2025-{m:02d}.parquet": f"{BASE}/trip-data/yellow_tripdata_2025-{m:02d}.parquet"
         for m in range(1, 7)}
FILES["taxi_zone_lookup.csv"] = f"{BASE}/misc/taxi_zone_lookup.csv"

data = pathlib.Path(__file__).resolve().parent.parent / "data"
data.mkdir(exist_ok=True)

for name, url in FILES.items():
    target = data / name
    if target.exists():
        print(f"have      {name}")
        continue
    print(f"download  {name}")
    tmp = target.with_suffix(target.suffix + ".part")
    urllib.request.urlretrieve(url, tmp)
    tmp.rename(target)
