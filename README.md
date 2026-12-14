# sqlite-luna

[English](#english) | [Türkçe](#türkçe)

---

<a name="english"></a>

## English

**sqlite-luna** is a zero-dependency (`std`-only Rust) dual-core (**OLTP + OLAP**) embedded and multiplayer database engine designed for modern hardware, AI/RAG workloads, and fast single-binary deployment.

### Key Features

* **Zero External Dependencies:** Pure Rust standard library (`luna-core`, `luna-server`, `luna-client`) plus dependency-free SDKs for **Python, JavaScript, Go, and C#**.
* **Dual-Core Execution (OLTP + OLAP):**
  * **OLTP-Core:** Fast transactional writes, `BEGIN` / `COMMIT` / `ROLLBACK`, Copy-on-Write MVCC (`Arc<Table>`), and WAL persistence.
  * **OLAP-Core:** Aggregations (`COUNT`, `SUM`, `AVG`, `MIN`, `MAX`), `GROUP BY` + `HAVING`, `INNER` / `LEFT JOIN`, and analytical scans.
* **Rich SQL & JSON Support:**
  * Compound `WHERE` (`AND`, `OR`, `=`, `!=`, `<`, `>`, `<=`, `>=`, `LIKE`, `IN (...)`, JSON `->>`), `ORDER BY`, `LIMIT`, `OFFSET`.
  * Constraints (`PRIMARY KEY`, `NOT NULL`, `UNIQUE`, `FOREIGN KEY ... REFERENCES`) and `INSERT ... ON CONFLICT DO UPDATE` (UPSERT).
  * Subqueries (`WHERE col IN (SELECT ...)`), `CREATE VIEW` / `DROP VIEW`, `ALTER TABLE ... ADD COLUMN`, `EXPLAIN` / `EXPLAIN ANALYZE`.
* **Built-in AI & Search Indexes:**
  * **Secondary Index:** `CREATE INDEX` for fast equality lookups.
  * **HNSW Vector Index:** `CREATE VECTOR INDEX` + `VECTOR_SEARCH(table, '[...]', top_k)` (cosine similarity).
  * **BM25 Full-Text Search:** `CREATE FTS INDEX` + `FULLTEXT_SEARCH(table, 'query', top_k)`.
* **Security & Crash Durability:**
  * **Authenticated WAL Encryption (`LUNA_DB_KEY`):** Per-line random-nonce **ChaCha20 + HMAC-SHA256** (`ENC2:`).
  * **Integrity & Locking:** IEEE **CRC32** (`CHK:`) WAL checksums, `fsync` (`sync_data()`), exclusive `.lock` file per process, and `0600` Unix file permissions.
  * **4 KB Binary Pager & LRU Buffer Pool (`pager.rs`):** Slotted 4096-byte pages with CRC32 verification and dirty-page writeback.
* **MVCC Time-Travel:** `SELECT ... FROM table AS OF VERSION <n>` and `SHOW VERSIONS`.
* **Multiplayer Server, Web Studio & Replication:**
  * Built-in **Web Studio UI** (`http://127.0.0.1:7432`), **HTTP/1.1 Keep-Alive**, **WAF** (path traversal/XSS/payload/rate-limit), fixed-size `ThreadPool` (`LUNA_WORKERS`), Prometheus **`/metrics`**, **`/api/health`**, and async **Leader-Follower Replication** (`LUNA_REPLICA_PEERS` -> `/api/replicate`).
  * TCP server (`127.0.0.1:7433`) and CLI REPL (`sqlite-luna-client`) with `LUNA_API_KEY` authentication (`AUTH <key>`) and multi-line SQL support.

### Quick Start

```bash
# Build & run all tests
cargo test --workspace

# Start the server (Web Studio + HTTP API on :7432, TCP on :7433)
cargo run --release --bin sqlite-luna-server -- luna.db

# Connect with the interactive CLI client
cargo run --release --bin sqlite-luna-client -- 127.0.0.1:7433
```

#### Docker (Leader + Follower Cluster)

```bash
docker compose up --build
```

#### Environment Variables

| Variable | Description | Default |
| :--- | :--- | :--- |
| `LUNA_DB_KEY` | Enables ChaCha20+HMAC-SHA256 WAL & backup encryption | *(disabled)* |
| `LUNA_API_KEY` | Enforces `X-API-Key` / `Bearer` (HTTP) and `AUTH` (TCP) | *(disabled)* |
| `LUNA_WORKERS` | Fixed `ThreadPool` worker count | `32` |
| `LUNA_REPLICA_PEERS` | Comma-separated follower URLs (e.g. `http://luna-follower:7432`) | *(disabled)* |
| `LUNA_AUTO_BACKUP_SECS` | Periodic automatic backup interval in seconds | *(disabled)* |
| `LUNA_AUTO_BACKUP_PATH` | Target file path for automatic backups | `luna_auto_backup.db` |
| `LUNA_MAX_MEMORY_MB` | Soft in-memory data quota in MB | *(unlimited)* |
| `LUNA_QUERY_TIMEOUT_MS` | Per-query execution timeout in ms | *(unlimited)* |
| `LUNA_GROUP_COMMIT_MS` | Optional WAL `fsync` batching window in ms | `0` (strict) |

### SDKs

Ready-to-use, zero-dependency clients are available in [`sdk/`](sdk/):
* Python: [`sdk/sqlite_luna.py`](sdk/sqlite_luna.py)
* JavaScript (ESM): [`sdk/sqlite_luna.js`](sdk/sqlite_luna.js)
* Go: [`sdk/sqlite_luna.go`](sdk/sqlite_luna.go)
* C#: [`sdk/SqliteLunaClient.cs`](sdk/SqliteLunaClient.cs)

---

<a name="türkçe"></a>

## Türkçe

**sqlite-luna**, harici bağımlılık içermeyen (yalnızca Rust `std`), modern donanımlar, yapay zeka/RAG iş yükleri ve tek ikili dosya ile hızlı dağıtım için sıfırdan tasarlanmış çift çekirdekli (**OLTP + OLAP**) bir gömülü ve çok oyunculu (multiplayer) veritabanı motorudur.

### Temel Özellikler

* **Sıfır Harici Bağımlılık:** Saf Rust standart kütüphanesi (`luna-core`, `luna-server`, `luna-client`) ve **Python, JavaScript, Go, C#** için bağımlılıksız SDK'lar.
* **Çift Çekirdekli Yürütme (OLTP + OLAP):**
  * **OLTP-Core:** Hızlı işlemsel yazmalar, `BEGIN` / `COMMIT` / `ROLLBACK`, Copy-on-Write MVCC (`Arc<Table>`) ve WAL kalıcılığı.
  * **OLAP-Core:** Agregasyonlar (`COUNT`, `SUM`, `AVG`, `MIN`, `MAX`), `GROUP BY` + `HAVING`, `INNER` / `LEFT JOIN` ve analitik taramalar.
* **Zengin SQL & JSON Desteği:**
  * Bileşik `WHERE` (`AND`, `OR`, `=`, `!=`, `<`, `>`, `<=`, `>=`, `LIKE`, `IN (...)`, JSON `->>`), `ORDER BY`, `LIMIT`, `OFFSET`.
  * Kısıtlamalar (`PRIMARY KEY`, `NOT NULL`, `UNIQUE`, `FOREIGN KEY ... REFERENCES`) ve `INSERT ... ON CONFLICT DO UPDATE` (UPSERT).
  * Alt sorgular (`WHERE col IN (SELECT ...)`), `CREATE VIEW` / `DROP VIEW`, `ALTER TABLE ... ADD COLUMN`, `EXPLAIN` / `EXPLAIN ANALYZE`.
* **Yerleşik Yapay Zeka & Arama İndeksleri:**
  * **İkincil İndeks:** Hızlı eşitlik aramaları için `CREATE INDEX`.
  * **HNSW Vektör İndeksi:** `CREATE VECTOR INDEX` + `VECTOR_SEARCH(tablo, '[...]', top_k)` (kosinüs benzerliği).
  * **BM25 Tam Metin Arama:** `CREATE FTS INDEX` + `FULLTEXT_SEARCH(tablo, 'sorgu', top_k)`.
* **Güvenlik & Çökme Dayanıklılığı:**
  * **Kimlik Doğrulamalı WAL Şifreleme (`LUNA_DB_KEY`):** Her satırda rastgele nonce kullanan **ChaCha20 + HMAC-SHA256** (`ENC2:`).
  * **Bütünlük & Kilitleme:** IEEE **CRC32** (`CHK:`) WAL doğrulaması, `fsync` (`sync_data()`), süreç bazlı `.lock` kilidi ve `0600` Unix dosya izinleri.
  * **4 KB İkili Sayfa Motoru & LRU Buffer Pool (`pager.rs`):** CRC32 korumalı 4096 baytlık slotted sayfalar ve kirli sayfa önbellek yönetimi.
* **MVCC Zaman Yolculuğu (Time-Travel):** `SELECT ... FROM tablo AS OF VERSION <n>` ve `SHOW VERSIONS`.
* **Multiplayer Sunucu, Web Studio & Replikasyon:**
  * Yerleşik **Web Studio Arayüzü** (`http://127.0.0.1:7432`), **HTTP/1.1 Keep-Alive**, **WAF** (path traversal/XSS/boyut/hız sınırı), sabit boyutlu `ThreadPool` (`LUNA_WORKERS`), Prometheus **`/metrics`**, **`/api/health`** ve asenkron **Leader-Follower Replikasyonu** (`LUNA_REPLICA_PEERS` -> `/api/replicate`).
  * `LUNA_API_KEY` doğrulamalı (`AUTH <key>`) ve çok satırlı SQL destekli TCP sunucusu (`127.0.0.1:7433`) ve CLI istemcisi (`sqlite-luna-client`).

### Hızlı Başlangıç

```bash
# Tüm testleri derle ve çalıştır
cargo test --workspace

# Sunucuyu başlat (Web Studio + HTTP API :7432, TCP :7433)
cargo run --release --bin sqlite-luna-server -- luna.db

# Etkileşimli CLI istemcisi ile bağlan
cargo run --release --bin sqlite-luna-client -- 127.0.0.1:7433
```

#### Docker (Leader + Follower Kümesi)

```bash
docker compose up --build
```

#### Ortam Değişkenleri

| Değişken | Açıklama | Varsayılan |
| :--- | :--- | :--- |
| `LUNA_DB_KEY` | ChaCha20+HMAC-SHA256 WAL ve yedek şifrelemesini açar | *(kapalı)* |
| `LUNA_API_KEY` | HTTP (`X-API-Key` / `Bearer`) ve TCP (`AUTH`) doğrulamasını zorunlu kılar | *(kapalı)* |
| `LUNA_WORKERS` | Sabit `ThreadPool` işçi thread sayısı | `32` |
| `LUNA_REPLICA_PEERS` | Virgülle ayrılmış follower adresleri (örn. `http://luna-follower:7432`) | *(kapalı)* |
| `LUNA_AUTO_BACKUP_SECS` | Otomatik yedekleme aralığı (saniye) | *(kapalı)* |
| `LUNA_AUTO_BACKUP_PATH` | Otomatik yedekleme dosya yolu | `luna_auto_backup.db` |
| `LUNA_MAX_MEMORY_MB` | Bellek kullanım kotası (MB) | *(sınırsız)* |
| `LUNA_QUERY_TIMEOUT_MS` | Sorgu başına zaman aşımı (ms) | *(sınırsız)* |
| `LUNA_GROUP_COMMIT_MS` | İsteğe bağlı WAL `fsync` gruplama penceresi (ms) | `0` (sıkı) |

### SDK'lar

[`sdk/`](sdk/) dizininde sıfır bağımlılıklı istemciler yer alır:
* Python: [`sdk/sqlite_luna.py`](sdk/sqlite_luna.py)
* JavaScript (ESM): [`sdk/sqlite_luna.js`](sdk/sqlite_luna.js)
* Go: [`sdk/sqlite_luna.go`](sdk/sqlite_luna.go)
* C#: [`sdk/SqliteLunaClient.cs`](sdk/SqliteLunaClient.cs)