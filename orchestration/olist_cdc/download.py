"""Download the six Olist CSVs used as the CDC source.

Source: "Brazilian E-Commerce Public Dataset by Olist" (Kaggle, olistbr/brazilian-ecommerce,
CC BY-NC-SA 4.0). Kaggle API is used when KAGGLE_USERNAME/KAGGLE_KEY are set; otherwise a
public GitHub mirror of the same files is used. Every mirror file is checked against a pinned
SHA-256 of the original Kaggle file, so a re-saved/altered copy is rejected.
"""
from __future__ import annotations

import base64
import hashlib
import io
import logging
import os
import shutil
import urllib.request
import zipfile
from pathlib import Path

LOGGER = logging.getLogger(__name__)

KAGGLE_URL = "https://www.kaggle.com/api/v1/datasets/download/olistbr/brazilian-ecommerce"
MIRROR_BASE = ("https://media.githubusercontent.com/media/RodrigoTorazo/"
               "olist-ecommerce-analytics/HEAD/data/raw")

# table -> (file name, sha256 of the original Kaggle file)
FILES: dict[str, tuple[str, str]] = {
    "customers": ("olist_customers_dataset.csv",
                  "983a422239e1712ded753b3bf9ecf47dc73f144d306029dcfa99e70a226883d2"),
    "sellers": ("olist_sellers_dataset.csv",
                "1f643d2b950373b85735e7794b20986f528d7a000432e7c6f9bcbb44d0846a0e"),
    "products": ("olist_products_dataset.csv",
                 "3e6569628a17fbc75fd206ee357b59e20364b9afa90f5b6cd5b4d624c58aa9cc"),
    "orders": ("olist_orders_dataset.csv",
               "8df58ef3d2d7e9944010f7beecd9b75367f5588ec6e3c91cec19ae3345ef9ecf"),
    "order_items": ("olist_order_items_dataset.csv",
                    "0bc4d068c4fe38cbb01bd90e8746e3c613fe7b4baef75fab7b0e329701c3e279"),
    "order_payments": ("olist_order_payments_dataset.csv",
                       "4f713964f2815dbbaa40b9488268c55aac3627bfce5aa96cf58d1f3616de3cc0"),
}


def sha256_of(path: Path) -> str:
    digest = hashlib.sha256()
    with open(path, "rb") as handle:
        for chunk in iter(lambda: handle.read(1 << 20), b""):
            digest.update(chunk)
    return digest.hexdigest()


def _verify(path: Path, expected: str) -> bool:
    return path.exists() and sha256_of(path) == expected


def _from_kaggle(out_dir: Path) -> None:
    token = base64.b64encode(f"{os.environ['KAGGLE_USERNAME']}:{os.environ['KAGGLE_KEY']}".encode())
    req = urllib.request.Request(KAGGLE_URL, headers={"Authorization": f"Basic {token.decode()}"})
    with urllib.request.urlopen(req, timeout=300) as resp:
        payload = resp.read()
    wanted = {name for name, _ in FILES.values()}
    with zipfile.ZipFile(io.BytesIO(payload)) as archive:
        for name in archive.namelist():
            if name in wanted:
                with archive.open(name) as src, open(out_dir / name, "wb") as dst:
                    shutil.copyfileobj(src, dst)


def _from_mirror(out_dir: Path, name: str) -> None:
    url = f"{MIRROR_BASE}/{name}"
    LOGGER.info("Downloading %s", url)
    with urllib.request.urlopen(url, timeout=300) as resp, open(out_dir / name, "wb") as dst:
        shutil.copyfileobj(resp, dst)


def download_olist(out_dir: Path) -> dict[str, str]:
    """Ensure all six CSVs exist in out_dir with the pinned hashes. Returns table -> path."""
    out_dir.mkdir(parents=True, exist_ok=True)
    if all(_verify(out_dir / n, h) for n, h in FILES.values()):
        LOGGER.info("All Olist files already present and verified")
    else:
        if os.getenv("KAGGLE_USERNAME") and os.getenv("KAGGLE_KEY"):
            try:
                _from_kaggle(out_dir)
            except Exception as exc:  # network/auth failure -> mirror
                LOGGER.warning("Kaggle download failed (%s); using mirror", exc)
        for name, expected in FILES.values():
            if not _verify(out_dir / name, expected):
                _from_mirror(out_dir, name)
    for name, expected in FILES.values():
        actual = sha256_of(out_dir / name)
        if actual != expected:
            raise ValueError(f"{name}: sha256 {actual} does not match pinned {expected}")
    return {table: str(out_dir / name) for table, (name, _) in FILES.items()}
