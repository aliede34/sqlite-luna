# sqlite-luna

**sqlite-luna**, SQLite'ın tek-dosyalı gömülü sadeliğini koruyarak modern donanım, yüksek eşzamanlılık ve yapay zeka/analitik iş yükleri için sıfırdan tasarlanan yeni nesil bir gömülü veritabanı motorudur.

## Hedeflenen Özellikler

- **Tek Dosya + Sıfır Kurulum:** SQLite gibi gömülü, sunucusuz mimari.
- **Gerçek Çoklu Yazıcı (MVCC + Page-Level Locking):** SQLite'daki tek-yazıcı kilidini aşan MVCC tabanlı eşzamanlı yazma desteği.
- **Hibrit Depolama (Row + Columnar):** Hem OLTP (hızlı satır okuma/yazma) hem OLAP (analitik taramalar) için optimize edilmiş sayfa yapısı.
- **Yerleşik Vektör & Full-Text Arama:** AI/RAG uygulamaları için yerel HNSW vektör indeksi ve BM25 tam metin araması.
- **Asenkron I/O & Modern C/Rust/C++ Çekirdek:** `io_uring` / sıfır-kopya (zero-copy) tampon havuzu.
- **Şifreleme & Zaman Yolculuğu (Time-Travel):** Sayfa düzeyinde AES-GCM/ChaCha20 şifreleme ve anlık snapshot/MVCC geçmiş sorguları.