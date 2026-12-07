# R123 Property Agent Collector (1-Agent Production Foundation)

Implementasi sistem pengumpulan, resolusi identitas, pencocokan akun Rumah123, dan ekspor handoff terkendali berbasis `PLAN.md` versi 1.0. Dirancang mulai dari **1 scraping agent (`agent-01`)** dengan fondasi antrean transaksional yang siap diskalakan ke multi-worker PostgreSQL (`sql/postgres_schema.sql`).

## Fitur Utama Sesuai PLAN.md

- **Antrean Transaksional & Pemulihan Crash (`r123_collector/db.py`):**
  - `job_key` kanonis deterministik (mencegah tugas ganda saat banyak sumber menemukan grup yang sama).
  - Atomic lease claim (`BEGIN IMMEDIATE`), `lease_generation` fencing (hasil worker basi/stale ditolak), heartbeat berkala, reclaim lease kedaluwarsa, dan **transactional outbox** untuk pekerjaan discovery hilir.
  - Skema PostgreSQL 16 siap pakai dengan `FOR UPDATE SKIP LOCKED` di `sql/postgres_schema.sql`.
- **Browser Broker 1-Agent & Reservasi Tab (`r123_collector/browser_broker.py`):**
  - Mendukung **Mode Persistent Chrome Profile** (login 1 kali di profil khusus `profiles/r123_agent_01`, tanpa popup Allow berulang) maupun **Mode CDP** (`--cdp-url http://127.0.0.1:9222`).
  - Reservasi 1 tab kerja aktif (`browser_reservation`), verifikasi origin sebelum baca, stop aman bila tab ditutup/dipindah, serta healthcheck otomatis (`LOGIN_REQUIRED` exit `2`, `CHECKPOINT_OR_CHALLENGE` exit `3`, tanpa bypass CAPTCHA).
- **Adaptor Facebook v2 & Direktori Agensi Publik (`r123_collector/adapters/`):**
  - Menangkap seluruh variasi DOM pesan Facebook: `data-ad-preview="message"`, `data-ad-comet-preview="message"`, dan `data-ad-rendering-role="story_message"`, lengkap dengan monitor cakupan ekstraksi (`paused_quality` jika struktur halaman berubah).
  - Adaptor `agency_web` untuk halaman direktori agensi resmi publik sebagai sumber lintas kanal.
- **Pemisahan Entitas, Kontak Bersama, & Deduplikasi Properti (`r123_collector/resolver.py`):**
  - Normalisasi nomor seluler (`628...`) sekaligus telepon kantor tetap (`6221...`, dst.) tanpa menggabungkan angka harga/luas ke nomor.
  - Satu nomor yang dipakai beberapa orang otomatis ditandai `is_shared_contact = true` dan masuk antrean **Human Review** (tidak menggabungkan orang yang berbeda secara paksa).
  - Memisahkan tiga metrik: `observed_posts`, `unique_offers`, dan `estimated_property_clusters` agar repost tidak menggelembungkan inventaris.
  - Memisahkan peran `agent`, `agency_office`, `developer_inhouse`, `direct_owner`, `vendor`, dan mendeteksi posting "mencari agen" agar tidak salah dianggap penulisnya adalah agen.
- **Pencocokan Indeks Rumah123 Berversi & Fail-Closed (`r123_collector/account_index.py`):**
  - Membaca indeks SHA-256 lokal secara baca-saja (`known-phone-sha256.txt` + `known-phone-meta.json`), memvalidasi manifest & checksum, dan menahan ekspor jika indeks basi (`> 36 jam` untuk koleksi, `> 24 jam` untuk handoff).
  - Membedakan status `known_individual_account`, `shared_business_contact`, `no_match_in_lbhub`, `ambiguous_identity`, `lookup_stale`, dan `lookup_unavailable`.
- **Ekspor Handoff Terkendali (`r123_collector/exporter.py`):**
  - Pengecekan ulang indeks akun + daftar suppression/DNC + idempotensi handoff per `(entity_id, campaign, policy_period)`.
  - Memisahkan `prospects-ready-<batch>.csv/.jsonl`, `needs-review-<batch>.csv`, dan `batch-manifest-<batch>.json` (checksum SHA-256 + catatan batas cakupan).
  - Perlindungan **CSV Formula Injection** (`=`, `+`, `-`, `@`) dan dukungan opsional push webhook HMAC untuk integrasi AI Call / Chatbot.

---

## Cara Pakai (Quickstart 1 Scraping Agent)

### 1. Setup Environment
```powershell
cd C:\Users\diedr\fb-scrapper
python -m venv .venv
.\.venv\Scripts\pip.exe install -r requirements.txt
.\.venv\Scripts\pip.exe install --no-deps -e .
.\.venv\Scripts\playwright.exe install chromium
```

### 2. Verifikasi Indeks Rumah123 (Read-Only Lokal)
Sesuaikan path di `config/config.yaml` (default sudah mengarah ke `C:/Users/diedr/facebook-agent-research/known-phone-sha256.txt` jika ada di laptop kamu), lalu jalankan:
```powershell
.\.venv\Scripts\r123-collect.exe index --json
```

### 3. Login Facebook 1 Kali pada Profil Chrome Khusus
```powershell
.\.venv\Scripts\r123-collect.exe login
```
Login manual di jendela Chrome yang terbuka (termasuk 2FA jika ada), lalu tekan `ENTER` di terminal. Sesi tersimpan di `profiles/r123_agent_01` (ter-gitignore).

### 4. Cek Kesehatan Sesi & Indeks
```powershell
.\.venv\Scripts\r123-collect.exe health --json
```

### 5. Masukkan Target Scraping (Pilih Salah Satu atau Gabungkan)
* **Target Grup Facebook spesifik:**
  ```powershell
  .\.venv\Scripts\r123-collect.exe enqueue --url "https://www.facebook.com/groups/ID_GRUP" --region "BSD" --json
  ```
* **Seed pencarian per kota (Jabodetabek, Bandung, Surabaya, Bali, dll.):**
  ```powershell
  .\.venv\Scripts\r123-collect.exe seed --city "Jakarta" --city "Bandung" --json
  ```
* **Target halaman direktori agensi publik (tanpa Facebook):**
  ```powershell
  .\.venv\Scripts\r123-collect.exe enqueue --platform agency_web --url "https://contoh-web-agensi.co.id/agents" --region "Jakarta" --json
  ```

### 6. Spin Up 1 Scraping Agent
```powershell
.\.venv\Scripts\r123-collect.exe run --max-jobs 10 --max-scrolls 8 --json
```
*(Atau kalau ingin menempel ke Chrome debug CDP port 9222, jalankan dulu `.\scripts\launch_chrome_debug.ps1`, lalu tambahkan `--cdp-url http://127.0.0.1:9222`)*

Untuk menghentikan agent dengan aman setelah checkpoint saat ini:
```powershell
.\scripts\stop_agent.ps1
```

### 7. Cek Status, Bandingkan Unique vs Database R123, Review, & Export Handoff
```powershell
.\.venv\Scripts\r123-collect.exe status --json
.\.venv\Scripts\r123-collect.exe compare --json
.\.venv\Scripts\r123-collect.exe review list --json
.\.venv\Scripts\r123-collect.exe review decide <review_id> --decision approve --reviewer "drick"
.\.venv\Scripts\r123-collect.exe export --campaign "r123_pilot_dec2026" --json
```
Hasil ekspor muncul di folder `output/` (`prospects-ready-*.csv`, `prospects-ready-*.jsonl`, `needs-review-*.csv`, `batch-manifest-*.json`).

## Menjalankan Seluruh Test Suite (Termasuk Uji Konkurensi 20 Worker)
```powershell
.\.venv\Scripts\pytest.exe -v
```
