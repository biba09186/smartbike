"""Téléchargement de l'historique des trajets Citi Bike -> zone d'atterrissage (landing) de MinIO.

Pour chaque mois demandé :
  1. télécharge le ZIP officiel (https://s3.amazonaws.com/tripdata/) ;
  2. lit chaque CSV du ZIP en flux (sans tout décompresser sur le disque) ;
  3. écrit des fichiers Parquet dans s3://lakehouse/landing/trips/month=AAAA-MM/
     (toutes les colonnes en texte : la landing zone garde la donnée telle quelle) ;
  4. écrit un extrait CSV de 1 000 lignes (séparateur ;) pour l'ouvrir dans Excel ;
  5. supprime le ZIP temporaire et pose un marqueur _SUCCESS (idempotence : un mois déjà
     chargé n'est pas retéléchargé, sauf avec --force).

docker compose run --rm trips-tools /app/ingestion/download_trips.py --months 2026-09
"""
import argparse
import csv
import io
import json
import os
import tempfile
import time
import zipfile

import pyarrow as pa
import pyarrow.csv as pacsv
import pyarrow.parquet as pq
import requests
from pyarrow import fs

BASE_URL = "https://s3.amazonaws.com/tripdata"
BUCKET = os.getenv("LAKEHOUSE_BUCKET", "lakehouse")
SAMPLE_DIR = os.getenv("SAMPLE_DIR", "/app/samples")


def s3() -> fs.S3FileSystem:
    endpoint = os.getenv("MINIO_ENDPOINT", "http://minio:9000")
    scheme, host = endpoint.split("://")
    return fs.S3FileSystem(endpoint_override=host, scheme=scheme,
                           access_key=os.environ["MINIO_ROOT_USER"],
                           secret_key=os.environ["MINIO_ROOT_PASSWORD"])


def landing_dir(month: str) -> str:
    return f"{BUCKET}/landing/trips/month={month}"


def already_loaded(s3fs, month: str) -> bool:
    return s3fs.get_file_info(f"{landing_dir(month)}/_SUCCESS").type == fs.FileType.File


def download(month: str, dest: str) -> str:
    yyyymm = month.replace("-", "")
    # Selon les années, le fichier s'appelle .zip ou .csv.zip
    for name in (f"{yyyymm}-citibike-tripdata.zip", f"{yyyymm}-citibike-tripdata.csv.zip"):
        url = f"{BASE_URL}/{name}"
        r = requests.get(url, stream=True, timeout=60)
        if r.status_code == 200:
            total = int(r.headers.get("content-length", 0))
            path = os.path.join(dest, name)
            done, next_pct, t0 = 0, 10, time.time()
            with open(path, "wb") as f:
                for chunk in r.iter_content(chunk_size=4 * 1024 * 1024):
                    f.write(chunk)
                    done += len(chunk)
                    if total and done * 100 / total >= next_pct:
                        print(f"  téléchargement {month} : {next_pct}% "
                              f"({done / 1e6:.0f}/{total / 1e6:.0f} Mo, {time.time() - t0:.0f} s)", flush=True)
                        next_pct += 10
            return path
        r.close()
    raise FileNotFoundError(f"Aucun fichier de trajets trouvé pour {month} sur {BASE_URL}")


def csv_members(zf: zipfile.ZipFile) -> list[str]:
    return sorted(n for n in zf.namelist()
                  if n.lower().endswith(".csv") and not n.startswith("__MACOSX") and "/._" not in n)


def convert(zip_path: str, month: str, s3fs) -> int:
    total_rows = 0
    sample_written = False
    with zipfile.ZipFile(zip_path) as zf:
        members = csv_members(zf)
        print(f"  {len(members)} fichier(s) CSV dans le ZIP", flush=True)
        for i, member in enumerate(members):
            with zf.open(member) as raw:
                header = raw.readline().decode("utf-8-sig").strip()
            columns = next(csv.reader([header]))
            # Toutes les colonnes en texte (aucune perte : ex. identifiant de station "5114.08")
            convert_opts = pacsv.ConvertOptions(column_types={c: pa.string() for c in columns},
                                                strings_can_be_null=True)
            read_opts = pacsv.ReadOptions(block_size=64 * 1024 * 1024)
            out = f"{landing_dir(month)}/part-{i:03d}.parquet"
            rows = 0
            with zf.open(member) as raw, s3fs.open_output_stream(out) as sink:
                reader = pacsv.open_csv(raw, read_options=read_opts, convert_options=convert_opts)
                writer = None
                for batch in reader:
                    if writer is None:
                        writer = pq.ParquetWriter(sink, batch.schema, compression="zstd")
                    writer.write_batch(batch)
                    if not sample_written:
                        write_sample(batch, month)
                        sample_written = True
                    rows += batch.num_rows
                if writer:
                    writer.close()
            total_rows += rows
            print(f"  {member} -> s3://{out} : {rows:,} lignes", flush=True)
    return total_rows


def write_sample(batch: pa.RecordBatch, month: str, n: int = 1000) -> None:
    os.makedirs(SAMPLE_DIR, exist_ok=True)
    path = os.path.join(SAMPLE_DIR, f"trajets_{month}_extrait.csv")
    rows = batch.slice(0, n).to_pylist()
    with open(path, "w", newline="", encoding="utf-8-sig") as f:
        w = csv.DictWriter(f, fieldnames=batch.schema.names, delimiter=";")
        w.writeheader()
        w.writerows(rows)
    print(f"  extrait Excel : {path} ({len(rows)} lignes)", flush=True)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--months", nargs="+", required=True, help="ex. 2026-08 2026-09")
    ap.add_argument("--force", action="store_true", help="recharger même si déjà présent")
    args = ap.parse_args()

    s3fs = s3()
    for month in args.months:
        if already_loaded(s3fs, month) and not args.force:
            print(f"[{month}] déjà chargé (marqueur _SUCCESS présent) -> ignoré", flush=True)
            continue
        print(f"[{month}] début", flush=True)
        t0 = time.time()
        with tempfile.TemporaryDirectory() as tmp:
            zip_path = download(month, tmp)
            rows = convert(zip_path, month, s3fs)
        with s3fs.open_output_stream(f"{landing_dir(month)}/_SUCCESS") as f:
            f.write(json.dumps({"month": month, "rows": rows, "loaded_at": time.time()}).encode())
        print(f"[{month}] terminé : {rows:,} trajets en {time.time() - t0:.0f} s", flush=True)


if __name__ == "__main__":
    main()
