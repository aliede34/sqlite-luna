# sqlite-luna

[English](#english) | [Türkçe](#türkçe)

---

<a name="english"></a>

## English

**sqlite-luna** is a zero-dependency (`std`-only Rust) dual-core (**OLTP + OLAP**) embedded database engine with a client-server mode, designed for modern hardware, AI/RAG workloads, and fast single-binary deployment.

### Key Features

* **Zero External Dependencies:** Pure Rust standard library (`luna-core`, `luna-server`, `luna-client`) plus dependency-free SDKs for **Python, JavaScript, Go, and C#**.
* **Dual-Core Execution (OLTP + OLAP) & Fast Paths:**
  * **OLTP-Core:** Session-isolated transactions (`BEGIN` / `COMMIT` / `ROLLBACK`) with named `SAVEPOINT` / `ROLLBACK TO` / `RELEASE`; a standalone savepoint starts an implicit transaction, and releasing its outermost savepoint commits it. Also includes **Chunked Copy-on-Write MVCC** (`ChunkedRows` with 1024-row `Arc` chunks for O(log N) writes), WAL persistence, and optional group-commit batching.
  * **OLAP-Core:** Aggregations (`COUNT`, `SUM`, `AVG`, `MIN`, `MAX`), `GROUP BY` + `HAVING`, `INNER` / `LEFT JOIN`, `SELECT DISTINCT`, `UNION` / `UNION ALL`, and `WITH` Common Table Expressions (CTEs).
  * **Query Engine Fast Paths:** `O(1)` unfiltered `SELECT COUNT(*)`, ID range index scans (`WHERE id BETWEEN ...`, `>=`, `<=`, `>`, `<`), and early-exit `LIMIT` / `OFFSET` scans (including reverse `ORDER BY id DESC` without sorting).
  * **MVCC-Aware LRU Query Cache & Prepared Statements:** Automatic version-stamped LRU read cache (`SHOW CACHE STATS`, `CLEAR CACHE`) invalidated on any write, plus injection-safe `PREPARE <name> AS <sql>`, `EXECUTE <name>(...)` (`?` / `$1` placeholders), and `DEALLOCATE [PREPARE] <name>`.
* **Rich SQL, Scalar Functions & JSON Support:**
  * Compound `WHERE` (`AND`, `OR`, `=`, `!=`, `<`, `>`, `<=`, `>=`, `BETWEEN`, `IS [NOT] NULL`, `LIKE`, `IN (...)`, JSON `->>`), `ORDER BY`, `LIMIT`, `OFFSET`.
  * Scalar functions & expressions: `UPPER()`, `LOWER()`, `LENGTH()`, `COALESCE()`, `ABS()`, `ROUND()`, `SUBSTR()`/`SUBSTRING()`, `CONCAT()`, `CASE WHEN ... THEN ... ELSE ... END`, and `AS <alias>` column projections.
  * Constraints (`PRIMARY KEY`, `NOT NULL`, `UNIQUE`, `FOREIGN KEY ... REFERENCES`) and `INSERT ... ON CONFLICT DO UPDATE` (UPSERT).
  * Subqueries (`WHERE col IN (SELECT ...)`), `CREATE VIEW` / `DROP VIEW`, `ALTER TABLE ... ADD / DROP / RENAME COLUMN`, `EXPLAIN` / `EXPLAIN ANALYZE`.
* **Built-in AI & Search Indexes:**
  * **Secondary Index:** `CREATE INDEX` for fast equality lookups.
  * **HNSW Vector Index:** `CREATE VECTOR INDEX` + `VECTOR_SEARCH(table, '[...]', top_k)` (cosine similarity).
  * **BM25 Full-Text Search:** `CREATE FTS INDEX` + `FULLTEXT_SEARCH(table, 'query', top_k)`.
* **Security & Crash Durability:**
  * **Safe Network Defaults:** Binds to `127.0.0.1` by default (`LUNA_BIND_ADDR`); non-loopback binds require `LUNA_API_KEY` + explicit plaintext acknowledgement (or a TLS reverse proxy).
  * **Authenticated WAL Encryption (`LUNA_DB_KEY`):** Per-line random-nonce **ChaCha20 + HMAC-SHA256** (`ENC2:`).
  * **Integrity & Locking:** IEEE **CRC32** (`CHK:`) WAL checksums, strict `fsync` (`sync_data()`), exclusive `.lock` file with PID liveness checks, and `0600` Unix file permissions.
  * **4 KB Binary Pager & LRU Buffer Pool (`pager.rs`):** Slotted 4096-byte pages with CRC32 verification, dirty-page writeback, `SHOW PAGER STATS`, and `VERIFY PAGER`.
* **MVCC Time-Travel:** `SELECT ... FROM table AS OF VERSION <n>` and `SHOW VERSIONS`.
* **Server, Web Studio PRO & Replication:**
  * Built-in **Web Studio PRO** (`http://127.0.0.1:7432`) with Bootstrap 5.3 Dark/Light themes, Multi-DB switcher, `.db`-persisted **Saved Queries** (`/api/saved-queries`) & **Panel Settings** (`/api/settings`), live **Schema & SVG ER Diagram** (`/api/schema`), **Batch Processing** (`/api/batch`), **Performance Profiler** (P50/P95/P99 sparkline, Slow Query Log, MVCC Query Cache stats, and split Engine µs vs. Network RTT Mini Benchmark).
  * **HTTP/1.1 Keep-Alive**, **WAF** (path traversal/XSS/payload/rate-limit), fixed-size `ThreadPool` (`LUNA_WORKERS`), Prometheus **`/metrics`**, **`/api/health`**, and bounded-queue **Leader-Follower Replication** with retries (`LUNA_REPLICA_PEERS` -> `/api/replicate`).
  * TCP server (`127.0.0.1:7433`) and interactive CLI REPL (`sqlite-luna-client`) with `LUNA_API_KEY` (`AUTH <key>`), multi-line SQL, `--mode table|csv|json`, and `.tables`, `.stats`, `.cache`, `.pager`, `.versions`, `.timing`, `.mode`, `.export <file.csv>` meta-commands.

### Quick Start

```bash
# Build & run all tests
cargo test --workspace

# Start the server (Web Studio PRO + HTTP API on :7432, TCP on :7433)
cargo run --release --bin sqlite-luna-server -- luna.db

# Connect with the interactive CLI client
cargo run --release --bin sqlite-luna-client -- 127.0.0.1:7433

# One-shot CSV export from CLI
cargo run --release --bin sqlite-luna-client -- --mode=csv 127.0.0.1:7433 "SHOW TABLES;"
```

If no database path is supplied, the server uses `LUNA_DB_PATH` when set; otherwise it creates `luna.db` in the platform's user data directory (`%LOCALAPPDATA%\sqlite-luna` on Windows, `$XDG_DATA_HOME/sqlite-luna` or `~/.local/share/sqlite-luna` on Linux, and `~/Library/Application Support/sqlite-luna` on macOS). The database remains a separate writable file; pass an explicit path to keep it beside a portable executable.

#### Docker (Leader + Follower Cluster)

```bash
docker compose up --build
```

#### Environment Variables

| Variable | Description | Default |
| :--- | :--- | :--- |
| `LUNA_DB_PATH` | Database file path when no command-line path is supplied | Platform user data directory |
| `LUNA_BIND_ADDR` | Bind address (`127.0.0.1` loopback by default for safety) | `127.0.0.1` |
| `LUNA_DB_KEY` | Enables ChaCha20+HMAC-SHA256 WAL & backup encryption | *(disabled)* |
| `LUNA_API_KEY` | Enforces `X-API-Key` / `Bearer` (HTTP) and `AUTH` (TCP) | *(disabled)* |
| `LUNA_ALLOW_INSECURE_PLAINTEXT` | Required (`1`/`true`) to bind non-loopback without TLS proxy | `false` |
| `LUNA_ALLOW_UNAUTHENTICATED_REMOTE` | Allows non-loopback bind without `LUNA_API_KEY` (not recommended) | `false` |
| `LUNA_WORKERS` | Fixed `ThreadPool` worker count | `32` |
| `LUNA_REPLICA_PEERS` | Comma-separated follower URLs (e.g. `http://luna-follower:7432`) | *(disabled)* |
| `LUNA_AUTO_BACKUP_SECS` | Periodic automatic backup interval in seconds | *(disabled)* |
| `LUNA_AUTO_BACKUP_PATH` | Target file path for automatic backups | `luna_auto_backup.db` |
| `LUNA_MAX_MEMORY_MB` | Soft in-memory data quota in MB | *(unlimited)* |
| `LUNA_QUERY_TIMEOUT_MS` | Per-query execution timeout in ms | *(unlimited)* |
| `LUNA_GROUP_COMMIT_MS` | Optional WAL `fsync` batching window in ms | `0` (strict) |

### SDKs

Ready-to-use, zero-dependency clients with full API parity (`query`, `batch`, `tables`, `stats`, `vector_search`, `fulltext_search`, `explain`, `cluster`, `perf`, `databases`) are available in [`sdk/`](sdk/):
* Python: [`sdk/sqlite_luna.py`](sdk/sqlite_luna.py)
* JavaScript (ESM): [`sdk/sqlite_luna.js`](sdk/sqlite_luna.js)
* Go: [`sdk/sqlite_luna.go`](sdk/sqlite_luna.go)
* C#: [`sdk/SqliteLunaClient.cs`](sdk/SqliteLunaClient.cs)

---

<a name="türkçe"></a>

## Türkçe

**sqlite-luna**, harici bağımlılık içermeyen (yalnızca Rust `std`), modern donanımlar, yapay zeka/RAG iş yükleri ve tek ikili dosya ile hızlı dağıtım için sıfırdan tasarlanmış çift çekirdekli (**OLTP + OLAP**) bir gömülü veritabanı motorudur ve istemci-sunucu modunu destekler.

### Temel Özellikler

* **Sıfır Harici Bağımlılık:** Saf Rust standart kütüphanesi (`luna-core`, `luna-server`, `luna-client`) ve **Python, JavaScript, Go, C#** için bağımlılıksız SDK'lar.
* **Çift Çekirdekli Yürütme (OLTP + OLAP) & Hızlandırma Yolları:**
  * **OLTP-Core:** Adlandırılmış `SAVEPOINT` / `ROLLBACK TO` / `RELEASE` desteğiyle oturum bazlı yalıtılmış işlemler (`BEGIN` / `COMMIT` / `ROLLBACK`); tek başına kullanılan savepoint örtük işlem başlatır ve en dıştaki savepoint’in bırakılması işlemi commit eder. Ayrıca 1024 satırlık `Arc` parçalarıyla **Chunked Copy-on-Write MVCC** (`ChunkedRows`), WAL kalıcılığı ve isteğe bağlı group-commit toplu `fsync`.
  * **OLAP-Core:** Agregasyonlar (`COUNT`, `SUM`, `AVG`, `MIN`, `MAX`), `GROUP BY` + `HAVING`, `INNER` / `LEFT JOIN`, `SELECT DISTINCT`, `UNION` / `UNION ALL` ve `WITH` Ortak Tablo İfadeleri (CTE).
  * **Sorgu Motoru Hızlı Yolları:** Filtresiz `SELECT COUNT(*)` için `O(1)` yanıt, `WHERE id` aralık taramaları (`BETWEEN`, `>=`, `<=`, `>`, `<`) ve `ORDER BY id DESC` dahil erken çıkışlı `LIMIT` / `OFFSET` taraması.
  * **MVCC Uyumlu LRU Sorgu Önbelleği & Hazırlanmış Sorgular:** Her yazmada otomatik geçersiz kılınan sürüm damgalı LRU okuma önbelleği (`SHOW CACHE STATS`, `CLEAR CACHE`) ve SQL enjeksiyonuna dayanıklı `PREPARE <ad> AS <sql>`, `EXECUTE <ad>(...)` (`?` / `$1`) ile `DEALLOCATE [PREPARE] <ad>`.
* **Zengin SQL, Skaler Fonksiyonlar & JSON Desteği:**
  * Bileşik `WHERE` (`AND`, `OR`, `=`, `!=`, `<`, `>`, `<=`, `>=`, `BETWEEN`, `IS [NOT] NULL`, `LIKE`, `IN (...)`, JSON `->>`), `ORDER BY`, `LIMIT`, `OFFSET`.
  * Skaler fonksiyonlar ve ifadeler: `UPPER()`, `LOWER()`, `LENGTH()`, `COALESCE()`, `ABS()`, `ROUND()`, `SUBSTR()`/`SUBSTRING()`, `CONCAT()`, `CASE WHEN ... THEN ... ELSE ... END` ve `AS <takma_ad>` sütun projeksiyonları.
  * Kısıtlamalar (`PRIMARY KEY`, `NOT NULL`, `UNIQUE`, `FOREIGN KEY ... REFERENCES`) ve `INSERT ... ON CONFLICT DO UPDATE` (UPSERT).
  * Alt sorgular (`WHERE col IN (SELECT ...)`), `CREATE VIEW` / `DROP VIEW`, `ALTER TABLE ... ADD / DROP / RENAME COLUMN`, `EXPLAIN` / `EXPLAIN ANALYZE`.
* **Yerleşik Yapay Zeka & Arama İndeksleri:**
  * **İkincil İndeks:** Hızlı eşitlik aramaları için `CREATE INDEX`.
  * **HNSW Vektör İndeksi:** `CREATE VECTOR INDEX` + `VECTOR_SEARCH(tablo, '[...]', top_k)` (kosinüs benzerliği).
  * **BM25 Tam Metin Arama:** `CREATE FTS INDEX` + `FULLTEXT_SEARCH(tablo, 'sorgu', top_k)`.
* **Güvenlik & Çökme Dayanıklılığı:**
  * **Güvenli Ağ Varsayılanları:** Varsayılan olarak yalnızca `127.0.0.1` arayüzüne bağlanır (`LUNA_BIND_ADDR`); dış ağ yayını için `LUNA_API_KEY` ve açık plaintext onayı (veya TLS reverse proxy) gerekir.
  * **Kimlik Doğrulamalı WAL Şifreleme (`LUNA_DB_KEY`):** Her satırda rastgele nonce kullanan **ChaCha20 + HMAC-SHA256** (`ENC2:`).
  * **Bütünlük & Kilitleme:** IEEE **CRC32** (`CHK:`) WAL doğrulaması, sıkı `fsync` (`sync_data()`), PID canlılık kontrollü süreç `.lock` kilidi ve `0600` Unix dosya izinleri.
  * **4 KB İkili Sayfa Motoru & LRU Buffer Pool (`pager.rs`):** CRC32 korumalı 4096 baytlık slotted sayfalar, kirli sayfa önbellek yönetimi, `SHOW PAGER STATS` ve `VERIFY PAGER`.
* **MVCC Zaman Yolculuğu (Time-Travel):** `SELECT ... FROM tablo AS OF VERSION <n>` ve `SHOW VERSIONS`.
* **Sunucu, Web Studio PRO & Replikasyon:**
  * Yerleşik **Web Studio PRO** (`http://127.0.0.1:7432`): Bootstrap 5.3 Karanlık/Aydınlık tema, Çoklu Veritabanı yönetimi, `.db` dosyasına kaydedilen **Kayıtlı Sorgular** (`/api/saved-queries`) ve **Panel Ayarları** (`/api/settings`), canlı **Şema & SVG ER Diyagramı** (`/api/schema`), **Toplu İşlem / Batch Processing** (`/api/batch`), **Performans Profiler** (P50/P95/P99 sparkline, Slow Query Log, MVCC Sorgu Önbelleği kartı ve Motor µs / Ağ RTT ayrımlı Mini Benchmark).
  * **HTTP/1.1 Keep-Alive**, **WAF** (path traversal/XSS/boyut/hız sınırı), sabit boyutlu `ThreadPool` (`LUNA_WORKERS`), Prometheus **`/metrics`**, **`/api/health`** ve yeniden denemeli sınırlı kuyruklu **Leader-Follower Replikasyonu** (`LUNA_REPLICA_PEERS` -> `/api/replicate`).
  * `LUNA_API_KEY` doğrulamalı (`AUTH <key>`), çok satırlı SQL, `--mode table|csv|json` ve `.tables`, `.stats`, `.cache`, `.pager`, `.versions`, `.timing`, `.mode`, `.export <dosya.csv>` meta komutlarına sahip TCP sunucusu (`127.0.0.1:7433`) ve CLI istemcisi (`sqlite-luna-client`).

### Hızlı Başlangıç

```bash
# Tüm testleri derle ve çalıştır
cargo test --workspace

# Sunucuyu başlat (Web Studio PRO + HTTP API :7432, TCP :7433)
cargo run --release --bin sqlite-luna-server -- luna.db

# Etkileşimli CLI istemcisi ile bağlan
cargo run --release --bin sqlite-luna-client -- 127.0.0.1:7433

# CLI üzerinden tek komutluk CSV çıktısı al
cargo run --release --bin sqlite-luna-client -- --mode=csv 127.0.0.1:7433 "SHOW TABLES;"
```

Veritabanı yolu komut satırında verilmezse önce `LUNA_DB_PATH`, o da ayarlı değilse platformun kullanıcı veri dizini kullanılır (Windows: `%LOCALAPPDATA%\sqlite-luna`, Linux: `$XDG_DATA_HOME/sqlite-luna` veya `~/.local/share/sqlite-luna`, macOS: `~/Library/Application Support/sqlite-luna`). Veritabanı yazılabilir ayrı bir dosyadır; taşınabilir EXE yanında tutmak için açık yol belirtin.

#### Docker (Leader + Follower Kümesi)

```bash
docker compose up --build
```

#### Ortam Değişkenleri

| Değişken | Açıklama | Varsayılan |
| :--- | :--- | :--- |
| `LUNA_DB_PATH` | Komut satırında yol verilmediğinde kullanılacak veritabanı dosyası | Platform kullanıcı veri dizini |
| `LUNA_BIND_ADDR` | Sunucu dinleme adresi (güvenlik için varsayılan loopback) | `127.0.0.1` |
| `LUNA_DB_KEY` | ChaCha20+HMAC-SHA256 WAL ve yedek şifrelemesini açar | *(kapalı)* |
| `LUNA_API_KEY` | HTTP (`X-API-Key` / `Bearer`) ve TCP (`AUTH`) doğrulamasını zorunlu kılar | *(kapalı)* |
| `LUNA_ALLOW_INSECURE_PLAINTEXT` | TLS proxy olmadan dış ağ dinlemesi için açık onay (`1`/`true`) | `false` |
| `LUNA_ALLOW_UNAUTHENTICATED_REMOTE` | `LUNA_API_KEY` olmadan dış ağ dinlemesine izin verir (önerilmez) | `false` |
| `LUNA_WORKERS` | Sabit `ThreadPool` işçi thread sayısı | `32` |
| `LUNA_REPLICA_PEERS` | Virgülle ayrılmış follower adresleri (örn. `http://luna-follower:7432`) | *(kapalı)* |
| `LUNA_AUTO_BACKUP_SECS` | Otomatik yedekleme aralığı (saniye) | *(kapalı)* |
| `LUNA_AUTO_BACKUP_PATH` | Otomatik yedekleme dosya yolu | `luna_auto_backup.db` |
| `LUNA_MAX_MEMORY_MB` | Bellek kullanım kotası (MB) | *(sınırsız)* |
| `LUNA_QUERY_TIMEOUT_MS` | Sorgu başına zaman aşımı (ms) | *(sınırsız)* |
| `LUNA_GROUP_COMMIT_MS` | İsteğe bağlı WAL `fsync` gruplama penceresi (ms) | `0` (sıkı) |

### SDK'lar

[`sdk/`](sdk/) dizininde tam API eşitliğine (`query`, `batch`, `tables`, `stats`, `vector_search`, `fulltext_search`, `explain`, `cluster`, `perf`, `databases`) sahip sıfır bağımlılıklı istemciler yer alır:
* Python: [`sdk/sqlite_luna.py`](sdk/sqlite_luna.py)
* JavaScript (ESM): [`sdk/sqlite_luna.js`](sdk/sqlite_luna.js)
* Go: [`sdk/sqlite_luna.go`](sdk/sqlite_luna.go)
* C#: [`sdk/SqliteLunaClient.cs`](sdk/SqliteLunaClient.cs)
