import os
from urllib.parse import urlparse, unquote

import requests

API_URL = "https://data.gov.au/data/api/3/action/package_show"
DATASET_ID = "australian-government-organisations-register"
OUT_DIR = os.path.join("data", "agor")


def human_size(num_bytes: float) -> str:
    for unit in ("B", "KB", "MB", "GB"):
        if num_bytes < 1024:
            return f"{num_bytes:.2f} {unit}"
        num_bytes /= 1024
    return f"{num_bytes:.2f} TB"


def get_resources():
    resp = requests.get(API_URL, params={"id": DATASET_ID}, timeout=60)
    resp.raise_for_status()
    payload = resp.json()
    if not payload.get("success"):
        raise RuntimeError(f"package_show failed: {payload}")
    return payload["result"]["resources"]


def download(url: str, path: str) -> int:
    total = 0
    with requests.get(url, stream=True, timeout=120) as r:
        r.raise_for_status()
        with open(path, "wb") as f:
            for chunk in r.iter_content(chunk_size=1024 * 256):
                if chunk:
                    f.write(chunk)
                    total += len(chunk)
    return total


def main():
    os.makedirs(OUT_DIR, exist_ok=True)
    resources = get_resources()
    n = len(resources)
    print(f"{n} datasets found")

    for i, res in enumerate(resources, start=1):
        url = res.get("url")
        if not url:
            print("No URL found for resource, skipping")
            continue

        # Some files share the same name, so prefix with position to keep them unique
        original_name = os.path.basename(unquote(urlparse(url).path)) or f"file_{i}.csv"
        filename = f"{i:02d}_{original_name}"
        path = os.path.join(OUT_DIR, filename)
        
        try:
            size = download(url, path)
            print(f"Downloaded file {i} of {n} ({filename}) with size {human_size(size)}")
        except requests.RequestException as e:
            print(f"Failed to download file {i} ({filename}): {e}")

if __name__ == "__main__":
    main()