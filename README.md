# Olist CDC Lakehouse

[![cdc-e2e](https://github.com/IkfanPutraMaesruDwiPradana/olist-cdc-lakehouse/actions/workflows/e2e.yml/badge.svg)](https://github.com/IkfanPutraMaesruDwiPradana/olist-cdc-lakehouse/actions/workflows/e2e.yml)

Pipeline **Change Data Capture (CDC)** end-to-end di atas dataset e-commerce Olist yang asli:
setiap `INSERT`, `UPDATE`, dan `DELETE` di Postgres ditangkap Debezium, dialirkan lewat Redpanda
(Kafka API), divalidasi oleh **data contract**, ditulis ke lakehouse **Apache Iceberg**, lalu
dimodelkan dengan **dbt** (termasuk **SCD Type 2** lewat snapshots) dan diorkestrasi **Dagster**.

Seluruh stack jalan dengan satu `docker compose`, dan diuji end-to-end otomatis di GitHub Actions
(dari stack kosong sampai laporan rekonsiliasi), tanpa langkah manual.

## Arsitektur

```mermaid
flowchart LR
    CSV[(Olist CSV<br/>Kaggle, SHA-256 pinned)] -->|COPY| PG[(Postgres 16<br/>wal_level=logical)]
    SIM[simulate_changes<br/>insert/update/delete] -->|SQL| PG
    PG -->|pgoutput slot| DBZ[Debezium 2.7<br/>Kafka Connect]
    DBZ -->|olist.olist.*| RP[[Redpanda]]
    RP -->|bronze_cdc_ingest| DC{Data contract<br/>contracts/olist_cdc.yml}
    DC -->|valid| BR[(bronze.*<br/>changelog Iceberg)]
    DC -->|violation| DLQ[(bronze.dead_letter)]
    BR --> SIL[(silver.stg_*<br/>current state)]
    SIL --> SNP[(snapshots.snp_*<br/>SCD Type 2)]
    SIL --> GOLD[(gold.*)]
    SNP --> GOLD
    subgraph Lakehouse [Iceberg REST catalog + S3 SeaweedFS, query via Trino]
      BR
      DLQ
      SIL
      SNP
      GOLD
    end
    DAG((Dagster)) -.orkestrasi.-> SIM
    DAG -.-> DC
    DAG -.dbt build.-> SIL
```

| Lapisan | Komponen | Isi |
|---|---|---|
| Sumber OLTP | Postgres 16.4 | 6 tabel Olist (`customers`, `sellers`, `products`, `orders`, `order_items`, `order_payments`), `REPLICA IDENTITY FULL` |
| Capture | Debezium 2.7.3 (Kafka Connect) | snapshot awal + streaming WAL, `ExtractNewRecordState` (`__op`, `__lsn`, `__deleted`) |
| Transport | Redpanda 24.2 | satu topic per tabel, key = primary key |
| Contract | `contracts/olist_cdc.yml` | tipe, nullability, enum, regex, nilai minimum, larangan kolom baru (schema drift) |
| Bronze | Iceberg `bronze.<tabel>` | changelog append-only: 1 baris per event + koordinat Kafka |
| Silver | dbt `silver.stg_*` | state terkini per primary key (event terbaru menang, delete dibuang) |
| Snapshots | dbt `snapshots.snp_customers`, `snp_orders` | SCD Type 2 (`check` strategy, `hard_deletes: invalidate`) |
| Gold | dbt `gold.*` | `dim_customers_scd2`, `fct_order_status_history`, `fct_orders`, `cdc_event_audit` (model contract `enforced`) |
| Query engine | Trino 476 | koneksi dbt ke Iceberg |
| Orkestrasi | Dagster 1.11 + dagster-dbt | job `bootstrap`, `cdc_sync`, `simulate_changes`, `verify`; schedule `cdc_sync` tiap 10 menit (default off) |

## Cara menjalankan

### Tanpa laptop (GitHub Actions)

Setiap push ke `main` menjalankan workflow [`cdc-e2e`](.github/workflows/e2e.yml):

1. **unit**: tes data contract (`pytest`) + `dbt parse`.
2. **e2e**: `./scripts/e2e.sh` menyalakan seluruh stack, menjalankan pipeline, lalu memverifikasi.
   Ringkasan tampil di *Summary* run, dan `e2e_report.json` diunggah sebagai artifact.

Untuk menjalankan ulang secara manual: tab **Actions** → **cdc-e2e** → **Run workflow**.

### Di mesin mana pun yang punya Docker (opsional)

```bash
./scripts/e2e.sh                     # stack baru dari nol sampai laporan terverifikasi
# atau langkah per langkah:
docker compose up -d --build --wait
docker compose exec dagster dagster job execute -m olist_cdc.definitions -j bootstrap
docker compose exec dagster dagster job execute -m olist_cdc.definitions -j cdc_sync
docker compose exec dagster dagster job execute -m olist_cdc.definitions -j simulate_changes
docker compose exec dagster dagster job execute -m olist_cdc.definitions -j cdc_sync
docker compose exec dagster dagster job execute -m olist_cdc.definitions -j verify
```

UI: Dagster `http://localhost:3000`, Trino `http://localhost:8080`, Kafka Connect `http://localhost:8083`.
Butuh sekitar 6 GB RAM untuk seluruh container.

## Alur `scripts/e2e.sh`

| Langkah | Job Dagster | Yang terjadi |
|---|---|---|
| 1 | `bootstrap` | unduh 6 CSV Olist (hash SHA-256 dicek), `COPY` ke Postgres, buat bucket + namespace Iceberg, daftarkan konektor Debezium, tunggu snapshot awal selesai (offset topic = jumlah baris sumber) |
| 2 | `cdc_sync` | konsumsi event baru → validasi contract → append ke bronze → `dbt build` (silver, snapshots, gold, semua tes) |
| 3 | `simulate_changes` | terapkan batch perubahan sintetis (seed 42) ke Postgres, tunggu semua event terbit di Redpanda |
| 4 | `cdc_sync` | tangkap perubahan; snapshot dbt menutup versi lama dan membuka versi baru |
| 5 | `verify` | rekonsiliasi lakehouse vs Postgres dan vs manifest simulasi (39 cek) |
| 6 | `cdc_sync` + `verify` | sync tanpa event baru: bronze, silver, dan snapshots tidak boleh berubah (idempotensi) |

### Simulasi perubahan (sintetis, deterministik)

Data dasarnya asli; **perubahannya disimulasikan** hanya untuk menguji CDC. Semua dicatat di
`ops.simulation_runs` (manifest JSON) agar `verify` bisa mencocokkan per primary key.

| Skenario | Operasi | Jumlah |
|---|---|---:|
| order `shipped` → `delivered` (+ tanggal terkirim) | UPDATE `orders` | 200 |
| order `created/approved/invoiced/processing` → `canceled` | UPDATE `orders` | 50 |
| pelanggan pindah ke (zip, kota, negara bagian) pelanggan lain yang nyata, beda negara bagian | UPDATE `customers` | 300 |
| order baru dengan 1-3 item (kombinasi produk/seller/harga nyata) + 1 pembayaran | INSERT | 100 order |
| order `unavailable` dihapus beserta item & pembayarannya | DELETE | 30 order |
| order dengan `order_status='teleported'` (melanggar contract) | INSERT → dead letter | 1 |

## Hasil run nyata

Dari [`reports/e2e_report.json`](reports/e2e_report.json) (run lokal 2026-12-01 dengan `scripts/e2e.sh`;
CI menghasilkan laporan yang sama sebagai artifact): **39/39 cek lolos**, re-sync idempoten.

| Tabel | Baris Postgres | Baris silver | Dikarantina | Event bronze (r = snapshot, c/u/d) |
|---|---:|---:|---:|---|
| customers | 99,441 | 99,441 | 0 | r 99,441 · u 300 |
| sellers | 3,095 | 3,095 | 0 | r 3,095 |
| products | 32,951 | 32,951 | 0 | r 32,951 |
| orders | 99,512 | 99,511 | 1 | r 99,441 · c 100 · u 250 · d 30 |
| order_items | 112,852 | 112,852 | 0 | r 112,650 · c 203 · d 1 |
| order_payments | 103,956 | 103,956 | 0 | r 103,886 · c 100 · d 30 |

- **SCD Type 2**: `snp_customers` 99,741 baris = 99,441 versi aktif + 300 versi lama tertutup; tepat 300
  pelanggan punya riwayat, dan nilai lama/baru tiap versi cocok dengan manifest. `snp_orders` 99,791 baris;
  250 order punya riwayat; 200 transisi `shipped → delivered` terverifikasi; 30 order terhapus tidak punya
  versi aktif tetapi riwayatnya tetap tersimpan.
- **Checksum nilai** silver = Postgres: `sum(price)` 13,617,434.52, `sum(freight_value)` 2,255,855.09,
  `sum(payment_value)` 16,034,062.50, dan distribusi `order_status` identik.
- **Data contract**: 1 event (`order_status: 'teleported' not in allowed values`) masuk `bronze.dead_letter`
  dan tidak muncul di silver/gold (dijaga juga oleh tes dbt `assert_no_contract_violations_in_silver`).
- `dbt build`: semua model, snapshot, dan tes lolos; 1 tes berstatus `warn` yang sengaja informatif
  (`assert_payments_cover_items`): 250 order punya total pembayaran yang berbeda lebih dari 1 BRL dari item + ongkir.
  Selisih ini berasal dari data asli Olist, bukan dari pipeline.

## Kualitas data & contract

1. **Saat ingest** (Python, `orchestration/olist_cdc/contract.py`): tiap event dicek terhadap
   `contracts/olist_cdc.yml`. Pelanggaran tidak menghentikan pipeline; event dikarantina ke
   `bronze.dead_letter` lengkap dengan alasan, versi contract, dan offset Kafka.
   Aturan nilai (enum/regex/min) tidak diberlakukan pada before-image event delete.
2. **Di dbt**: `unique`, `not_null`, `accepted_values`, `relationships` antar tabel silver,
   uji kombinasi primary key, `scd2_integrity` (maksimal satu versi aktif per key, rentang tidak tumpang tindih),
   dan **model contract enforced** di gold (tipe kolom + `not null`).
3. **Rekonsiliasi** (`verify`): himpunan primary key, jumlah baris, checksum nilai, jumlah event per operasi,
   dan isi tiap versi SCD2 dibandingkan dengan Postgres dan manifest.
4. **Unit test** (`tests/test_contract.py`): contract sama persis dengan DDL Postgres, dan aturan validasi bekerja.

## Keputusan desain & batasan

- **Exactly-once efektif di bronze**: offset Kafka disimpan di tabel Iceberg itu sendiri
  (`max(_kafka_offset)` per partisi), jadi batch yang diulang tidak menulis ulang event. Silver memakai
  event terbaru per key (urutan offset), sehingga aman walau ada duplikat.
- **SCD2 berbasis waktu pemrosesan**: `dbt_valid_from/to` adalah waktu snapshot dijalankan, bukan waktu bisnis.
  Perubahan ganda pada key yang sama di antara dua sync hanya tercatat sebagai satu versi; riwayat lengkap
  per event tetap ada di bronze.
- **SeaweedFS, bukan MinIO**: image MinIO tidak lagi tersedia di Docker Hub, jadi object store S3-compatible
  memakai SeaweedFS. Iceberg REST catalog memakai `apache/iceberg-rest-fixture` dengan SQLite (cukup untuk demo, bukan produksi).
- Kredensial di repo (`olist/olist`, `lakehouse/lakehouse-secret`) hanya untuk stack lokal/CI.
- Data geolokasi dan ulasan Olist tidak dipakai (ulasan punya `review_id` duplikat sehingga tidak bisa jadi primary key).

## Sumber data

[Brazilian E-Commerce Public Dataset by Olist](https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce)
(Kaggle, lisensi CC BY-NC-SA 4.0). Jika `KAGGLE_USERNAME`/`KAGGLE_KEY` tersedia, data diambil dari Kaggle API;
jika tidak, dari mirror GitHub publik dengan hash SHA-256 setiap file dikunci ke file Kaggle asli
(`orchestration/olist_cdc/download.py`), sehingga salinan yang berubah akan ditolak.

## Struktur repo

```
contracts/olist_cdc.yml          data contract event CDC
infra/postgres/01_schema.sql     DDL sumber + tabel audit simulasi
infra/debezium/                  konfigurasi konektor Debezium
infra/trino/catalog/             katalog Iceberg untuk Trino
orchestration/olist_cdc/         paket Dagster (download, seed, connector, ingest, simulate, verify)
dbt/                             model silver/gold, snapshots SCD2, tes
scripts/e2e.sh                   jalankan + verifikasi seluruh pipeline
tests/                           unit test contract
reports/e2e_report.json          laporan verifikasi dari run nyata
```
