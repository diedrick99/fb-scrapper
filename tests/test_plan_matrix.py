from __future__ import annotations

import asyncio
import hashlib
import json
from concurrent.futures import ThreadPoolExecutor
from datetime import timedelta
from pathlib import Path

import pytest
from playwright.async_api import async_playwright

from r123_collector.account_index import AccountIndexError, AccountIndexService
from r123_collector.adapters.agency_web import (
    parse_agency_directory_html,
    parse_agency_directory_json,
    parse_xaviermarks_directory_html,
    parse_xaviermarks_vcard,
)
from r123_collector.adapters.facebook import read_facebook_snapshot
from r123_collector.config import AccountIndexConfig, AppConfig
from r123_collector.db import (
    CollectorDB,
    StaleLeaseError,
    TabReservationConflictError,
    utc_iso,
    utc_now,
)
from r123_collector.evidence import EvidenceStore
from r123_collector.exporter import HandoffExporter, sanitize_csv_cell
from r123_collector.extractors import classify_business_role, extract_property_signals, parse_observed_date
from r123_collector.normalizer import (
    build_profile_url,
    canonicalize_url,
    extract_contacts_from_text_and_links,
    fingerprint_sha256,
    mask_phone,
    normalize_contact_phone,
)
from r123_collector.resolver import EntityResolver
from r123_collector.worker import SingleAgentOrchestrator


def test_phone_normalization_landlines_and_boundary_safety() -> None:
    assert normalize_contact_phone("0812-3456-7890") == ("mobile_id", "6281234567890")
    assert normalize_contact_phone("+62 812 3456 7890") == ("mobile_id", "6281234567890")
    assert normalize_contact_phone("006281234567890") == ("mobile_id", "6281234567890")
    assert normalize_contact_phone("62081234567890") == ("mobile_id", "6281234567890")
    assert normalize_contact_phone("o81234567890") == ("mobile_id", "6281234567890")
    assert normalize_contact_phone("(021) 555-1234") == ("landline_id", "62215551234")
    assert mask_phone("6281234567890") == "62812****7890"

    text = "Dijual Rumah BSD Rp 850.000.000 LT 120 m2 LB 90 m2 Hubungi WA 0812-9999-8888 atau kantor 021-53123456"
    links = [{"url": "https://l.facebook.com/l.php?u=https%3A%2F%2Fwa.me%2F6281377776666"}]
    contacts = extract_contacts_from_text_and_links(text, links)
    by_val = {c["canonical_value"]: c["contact_type"] for c in contacts}
    assert by_val["6281299998888"] == "mobile_id"
    assert by_val["6281377776666"] == "mobile_id"
    assert by_val["622153123456"] == "landline_id"
    assert "62850000000" not in by_val

    kept = canonicalize_url("https://www.facebook.com/profile.php?id=10001234567&__cft__[0]=abc&fbclid=xyz")
    assert "id=10001234567" in kept
    assert "fbclid" not in kept and "__cft__" not in kept

    assert build_profile_url("facebook", "user:10001234567") == "https://www.facebook.com/profile.php?id=10001234567"
    assert build_profile_url("facebook", "id:61589273981281") == "https://www.facebook.com/profile.php?id=61589273981281"
    assert build_profile_url("facebook", "path:/marketplace/profile/100072947083243") == "https://www.facebook.com/marketplace/profile/100072947083243"


def test_role_classification_and_unknown_dates() -> None:
    agent_v = classify_business_role("Budi Property", "Saya agen properti Ray White BSD. Dijual rumah cluster 2 lantai.")
    assert agent_v["role_class"] == "agent" and agent_v["identity_quality"] == "verified"

    seeking_v = classify_business_role("Andi", "Dicari agen properti untuk bantu jual rumah pribadi saya di Bintaro.")
    assert seeking_v["identity_quality"] != "verified"
    assert seeking_v["needs_review"] is True

    dev_v = classify_business_role("Sinta", "Marketing in-house developer resmi Cluster Sakura. Dijual rumah baru.")
    assert dev_v["role_class"] == "developer_inhouse"

    owner_v = classify_business_role("Rudi", "Dijual rumah milik sendiri tanpa perantara di Bekasi.")
    assert owner_v["role_class"] == "direct_owner" and owner_v["identity_quality"] == "rejected"

    vendor_v = classify_business_role("Promo", "Jasa iklan Facebook & Instagram untuk bisnis anda.")
    assert vendor_v["role_class"] == "vendor" and vendor_v["identity_quality"] == "rejected"

    # Real-world calibration cases observed on Indonesian Facebook property groups.
    curtain_v = classify_business_role("PgordenJakarta", "Gorden mewah dari @pgordenjakarta siap mengubah tampilan hunian anda.")
    assert curtain_v["role_class"] == "vendor" and curtain_v["identity_quality"] == "rejected"

    transit_v = classify_business_role("", "Transit/perjam..harian..mingguan..bulanan Booking APARTEMEN GREEN LAKE VIEW.")
    assert transit_v["role_class"] == "vendor" and transit_v["identity_quality"] == "rejected"

    owner_fast = classify_business_role("Yachinda Elma", "DIJUAL CEPAT RUMAH PRIBADI di Tangerang SHM LT 100.")
    assert owner_fast["role_class"] == "direct_owner" and owner_fast["identity_quality"] == "rejected"

    owner_milik = classify_business_role("Evan", "Rumah dijual di tangerang kutabumi LT120m2 SHM milik pribadi harga 450jt.")
    assert owner_milik["role_class"] == "direct_owner" and owner_milik["identity_quality"] == "rejected"

    owner_no_broker = classify_business_role("Vanesa", "DiJual Rumah Minimalis Khusus Peminat langsung, Maaf tidak melayani makelar atau perantara.")
    assert owner_no_broker["role_class"] == "direct_owner" and owner_no_broker["identity_quality"] == "rejected"

    seeker_v = classify_business_role("Sewa Kamar Kost Apartment Rumah - Serpong, BSD, Alam Sutera, Gading Serpong", "Halo semuanya, saya lagi cari sewaan rumah 2 bedroom di area Serpong.")
    assert seeker_v["identity_quality"] == "rejected"

    bantu_owner = classify_business_role("Khair Abdul", "Bantu owner Jual rumah mewah lokasi di cluster the green BSD LT 205 LB 380 Harga 5,5 miliar.")
    assert bantu_owner["role_class"] == "agent" and bantu_owner["identity_quality"] == "verified"

    netpro_agent = classify_business_role("Yudi NetPro", "Dijual Rumah secondary siap huni di Pamulang Tangerang Selatan SHM.")
    assert netpro_agent["role_class"] == "agent" and netpro_agent["identity_quality"] == "verified"

    jualan_rumah = classify_business_role("Berkah Jualan Rumah", "DIJUAL RUMAH FULL FURNISHED PORIS INDAH TANGERANG LT 140 LB 225.")
    assert jualan_rumah["role_class"] == "agent" and jualan_rumah["identity_quality"] == "verified"

    # Regression guards: owners seeking agents and scraped Facebook group names must NEVER become verified agents.
    seeking_self = classify_business_role(
        "LAND & VILLA FOR SALE/RENT IN BALI",
        "Saya sedang mencari agen properti atau freelance agent yang memiliki jaringan luas untuk membantu memasarkan villa.",
    )
    assert seeking_self["identity_quality"] != "verified"

    seeking_please = classify_business_role(
        "Jual Beli Rumah Tanah Bintaro - BSD ( Tangerang Selatan - Jakarta Selatan )",
        "AGEN PROPERTY RESMI PLEASE BANTU JUAL. TERJUAL DALAM 30 HARI, KOMISI 3.5%.",
    )
    assert seeking_please["identity_quality"] != "verified"

    group_hdr_listing = classify_business_role(
        "JUAL BELI TANAH RUMAH PROPERTI BANDUNG",
        "HOT LISTING! Dijual Rumah Mewah Setraduta Purnama LT 714 LB 500.",
    )
    assert group_hdr_listing["identity_quality"] != "verified"

    gas_shop = classify_business_role(
        "Agen Bright Gas Jakarta",
        "Bismillah... Bantuin aku jual rumah keluarga yaa kaak Dijual Rumah 2 Lantai Rp 2,5 M.",
    )
    assert gas_shop["identity_quality"] == "rejected"

    chicken_shop = classify_business_role(
        "Penjual Ayam Potong Segar",
        "Dijual rumah cepat LT 80 SHM 450jt.",
    )
    assert chicken_shop["identity_quality"] == "rejected"

    transit_rev = classify_business_role(
        "Icha Rooms",
        "Apartemen Green Lake View Mulai dari: harian, Transit, mingguan.",
    )
    assert transit_rev["identity_quality"] == "rejected"

    owner_an = classify_business_role(
        "Dhika Nos",
        "Dijual cepat rumah Minimalis LT 50 LB 45 Sertifikat AJB a.n Sendiri.",
    )
    assert owner_an["role_class"] == "direct_owner" and owner_an["identity_quality"] == "rejected"

    pub_at, raw, prec = parse_observed_date("tanggal tidak jelas")
    assert pub_at is None and raw == "tanggal tidak jelas" and prec == "unknown"

    pub2, _, prec2 = parse_observed_date("2 jam lalu")
    assert pub2 is not None and prec2 == "relative_approx"

    sig = extract_property_signals("Dijual Rumah Secondary BSD City Rp 2,4 M LT 120 m2 LB 140 m2 KT 4 SHM Ray White BSD")
    assert sig["price_idr"] == 2_400_000_000
    assert sig["land_area_m2"] == 120 and sig["building_area_m2"] == 140 and sig["bedrooms"] == 4
    assert sig["agency_network"] == "Ray White"
    assert "BSD City" in sig["service_areas"]


def test_shared_contact_property_clustering_and_provenance(tmp_path: Path) -> None:
    db = CollectorDB(tmp_path / "collector.db")
    idx_file = tmp_path / "known.txt"
    meta_file = tmp_path / "meta.json"
    known_phone = "6281100009999"
    idx_file.write_text(fingerprint_sha256(known_phone) + "\n", encoding="utf-8")
    meta_file.write_text(json.dumps({"distinct_hashes": 1, "checked_at": utc_iso(), "source": "test"}), encoding="utf-8")

    idx_svc = AccountIndexService(db, AccountIndexConfig(min_expected_rows=1))
    idx_svc.load_from_files(idx_file, meta_file)
    resolver = EntityResolver(db, account_index=idx_svc)

    # Two distinct authors share one office mobile number -> must stay 2 entities and flag shared_contact.
    r1 = resolver.ingest_extracted_post(
        platform="facebook",
        source_id=None,
        job_id=None,
        post_url="https://www.facebook.com/groups/123/posts/1001",
        author_platform_id="id:1001",
        author_name="Rina Ray White",
        text="Saya agen properti Ray White BSD. Dijual Rumah Cluster BSD City Rp 2,5 M LT 120 LB 150 KT 4 WA 081200001111",
        links=[],
        published_at_raw="2 jam lalu",
        discovery_city="Tangerang",
        blob_id=None,
        adapter_version="fb_dom_v2",
    )
    r2 = resolver.ingest_extracted_post(
        platform="facebook",
        source_id=None,
        job_id=None,
        post_url="https://www.facebook.com/groups/123/posts/1002",
        author_platform_id="id:1002",
        author_name="Dedi Ray White",
        text="Saya property consultant Ray White BSD. Dijual Ruko BSD City Rp 3,8 M LT 90 LB 200 WA 081200001111",
        links=[],
        published_at_raw="1 jam lalu",
        discovery_city="Tangerang",
        blob_id=None,
        adapter_version="fb_dom_v2",
    )
    assert r1["entity_id"] != r2["entity_id"]

    with db.connect() as conn:
        cp = conn.execute("SELECT is_shared_contact FROM contact_point WHERE canonical_value = '6281200001111'").fetchone()
        assert cp["is_shared_contact"] == 1
        rev = conn.execute("SELECT COUNT(*) FROM review_task WHERE reason_code = 'shared_business_contact'").fetchone()[0]
        assert rev >= 1

    # Same post with changed price -> 2 observations under 1 source_post, price history preserved.
    resolver.ingest_extracted_post(
        platform="facebook",
        source_id=None,
        job_id=None,
        post_url="https://www.facebook.com/groups/123/posts/2001",
        author_platform_id="id:2001",
        author_name="Sari Property",
        text="Saya agen properti Brighton PIK. Dijual Rumah PIK 2 Rp 2,2 M LT 100 LB 130 KT 3 WA 081300002222",
        links=[],
        published_at_raw="",
        discovery_city="Jakarta",
        blob_id=None,
        adapter_version="fb_dom_v2",
    )
    resolver.ingest_extracted_post(
        platform="facebook",
        source_id=None,
        job_id=None,
        post_url="https://www.facebook.com/groups/123/posts/2001",
        author_platform_id="id:2001",
        author_name="Sari Property",
        text="Saya agen properti Brighton PIK. Dijual Rumah PIK 2 Turun Harga Rp 2,0 M LT 100 LB 130 KT 3 WA 081300002222",
        links=[],
        published_at_raw="",
        discovery_city="Jakarta",
        blob_id=None,
        adapter_version="fb_dom_v2",
    )
    with db.connect() as conn:
        sp_cnt = conn.execute("SELECT COUNT(*) FROM source_post WHERE platform_post_id = 'facebook:post:2001'").fetchone()[0]
        obs_cnt = conn.execute(
            "SELECT COUNT(*) FROM post_observation po JOIN source_post sp ON sp.source_post_id = po.source_post_id WHERE sp.platform_post_id = 'facebook:post:2001'"
        ).fetchone()[0]
        assert sp_cnt == 1 and obs_cnt == 2


def test_20_worker_concurrency_fencing_reclaim_outbox_and_tab_reservation(tmp_path: Path) -> None:
    """Implements PLAN.md Section 16.4 parallel fixture stress test."""
    db = CollectorDB(tmp_path / "parallel.db")
    src = db.upsert_source(
        platform="facebook",
        canonical_source_id="group:999",
        canonical_url="https://www.facebook.com/groups/999",
        source_type="facebook_group",
    )

    # Duplicate discovery enqueues yield exactly one job per job_key.
    _, c1 = db.enqueue_job(source_id=src["source_id"], platform="facebook", canonical_source_id="group:999", job_type="fb_group_feed", window_key="2026-12-07")
    _, c2 = db.enqueue_job(source_id=src["source_id"], platform="facebook", canonical_source_id="group:999", job_type="fb_group_feed", window_key="2026-12-07")
    assert c1 is True and c2 is False

    for i in range(19):
        db.enqueue_job(
            source_id=src["source_id"],
            platform="facebook",
            canonical_source_id=f"group:{1000 + i}",
            job_type="fb_group_feed",
            window_key="2026-12-07",
        )

    def worker_claim(idx: int) -> str | None:
        job = db.claim_next_job(f"worker-{idx}", lease_seconds=60)
        return job["job_id"] if job else None

    with ThreadPoolExecutor(max_workers=20) as pool:
        claimed_ids = list(pool.map(worker_claim, range(20)))

    non_null = [jid for jid in claimed_ids if jid]
    assert len(non_null) == 20
    assert len(set(non_null)) == 20

    # Simulate worker crash & lease expiry -> reclaim -> stale worker commit MUST be rejected!
    target_job_id = non_null[0]
    with db.connect(immediate=True) as conn:
        past = utc_iso(utc_now() - timedelta(seconds=10))
        conn.execute("UPDATE crawl_job SET lease_expires_at = ? WHERE job_id = ?", (past, target_job_id))
        stale_row = dict(conn.execute("SELECT * FROM crawl_job WHERE job_id = ?", (target_job_id,)).fetchone())

    reclaimed = db.reclaim_expired_leases(backoff_seconds=0)
    assert reclaimed == 1

    with db.connect(immediate=True) as conn:
        conn.execute("UPDATE crawl_job SET available_at = ? WHERE job_id = ?", (utc_iso(utc_now() - timedelta(seconds=1)), target_job_id))

    new_claim = db.claim_next_job("worker-recovery", lease_seconds=120)
    assert new_claim is not None and new_claim["job_id"] == target_job_id
    assert int(new_claim["lease_generation"]) == int(stale_row["lease_generation"]) + 1

    # Stale worker heartbeat returns False & commit raises StaleLeaseError.
    assert db.heartbeat_job(target_job_id, stale_row["worker_id"], int(stale_row["lease_generation"])) is False
    with pytest.raises(StaleLeaseError):
        db.complete_job(
            job_id=target_job_id,
            worker_id=stale_row["worker_id"],
            lease_generation=int(stale_row["lease_generation"]),
            checkpoint={"bad": True},
        )

    # Tab reservation prevents two workers navigating the same work tab simultaneously.
    res1 = db.reserve_tab(
        broker_id="broker-01",
        tab_id="work-tab-01",
        job_id=new_claim["job_id"],
        worker_id="worker-recovery",
        lease_generation=int(new_claim["lease_generation"]),
        expected_url="https://www.facebook.com/groups/999",
    )
    with pytest.raises(TabReservationConflictError):
        db.reserve_tab(
            broker_id="broker-01",
            tab_id="work-tab-01",
            job_id=non_null[1],
            worker_id="other-worker",
            lease_generation=1,
            expected_url="https://www.facebook.com/groups/1000",
        )
    db.release_tab(res1)

    # Atomic completion with outbox dispatch.
    db.complete_job(
        job_id=new_claim["job_id"],
        worker_id="worker-recovery",
        lease_generation=int(new_claim["lease_generation"]),
        checkpoint={"done": True},
        outbox_events=[
            {
                "event_key": "disc:group:7777:2026-12-07",
                "event_type": "DISCOVER_SOURCE",
                "payload": {
                    "platform": "facebook",
                    "canonical_source_id": "group:7777",
                    "canonical_url": "https://www.facebook.com/groups/7777",
                    "source_type": "facebook_group",
                    "job_type": "fb_group_feed",
                    "window_key": "2026-12-07",
                },
            }
        ],
    )
    orch = SingleAgentOrchestrator(AppConfig(), db, EvidenceStore(tmp_path / "ev"))
    assert orch.dispatch_pending_outbox() == 1
    assert orch.dispatch_pending_outbox() == 0


def test_account_index_stale_gate_csv_injection_and_handoff_idempotency(tmp_path: Path) -> None:
    cfg = AppConfig()
    cfg.paths.export_dir = str(tmp_path / "out")
    db = CollectorDB(tmp_path / "export.db")

    # Empty/invalid index must fail loudly.
    empty_file = tmp_path / "empty.txt"
    empty_file.write_text("", encoding="utf-8")
    idx_svc = AccountIndexService(db, AccountIndexConfig(min_expected_rows=1))
    with pytest.raises(AccountIndexError):
        idx_svc.load_from_files(empty_file)

    # Stale index (>24h) blocks handoff export.
    stale_idx = tmp_path / "stale.txt"
    stale_meta = tmp_path / "stale_meta.json"
    stale_idx.write_text(fingerprint_sha256("6281100001111") + "\n", encoding="utf-8")
    stale_meta.write_text(
        json.dumps({"distinct_hashes": 1, "checked_at": utc_iso(utc_now() - timedelta(hours=40)), "source": "test"}),
        encoding="utf-8",
    )
    idx_svc.load_from_files(stale_idx, stale_meta)
    exporter = HandoffExporter(cfg, db, account_index=idx_svc)
    with pytest.raises(RuntimeError, match="freshness gate"):
        exporter.export_batch(campaign="test_camp")

    # Fresh index allows export; verify formula injection protection, suppression, and idempotent handoff.
    fresh_meta = tmp_path / "fresh_meta.json"
    fresh_meta.write_text(json.dumps({"distinct_hashes": 1, "checked_at": utc_iso(), "source": "test"}), encoding="utf-8")
    idx_svc.load_from_files(stale_idx, fresh_meta)

    resolver = EntityResolver(db, account_index=idx_svc)
    resolver.ingest_extracted_post(
        platform="agency_web",
        source_id=None,
        job_id=None,
        post_url="https://agency.example/a1",
        author_platform_id="web:a1",
        author_name="=CMD('calc') Agent",
        text="Saya agen properti Ray White Jakarta. Dijual Rumah Rp 3 M LT 150 LB 200 WA 081255554444",
        links=[],
        published_at_raw="2026-12-07T02:00:00Z",
        discovery_city="Jakarta",
        blob_id=None,
        adapter_version="agency_web_v1",
    )
    resolver.ingest_extracted_post(
        platform="agency_web",
        source_id=None,
        job_id=None,
        post_url="https://agency.example/a2",
        author_platform_id="web:a2",
        author_name="Suppressed Agent",
        text="Saya agen properti Brighton Bandung. Dijual Ruko Rp 2 M WA 081366665555",
        links=[],
        published_at_raw="2026-12-07T02:00:00Z",
        discovery_city="Bandung",
        blob_id=None,
        adapter_version="agency_web_v1",
    )
    db.add_suppression(contact_canonical="6281366665555", reason="dnc_request")

    batch1 = exporter.export_batch(campaign="test_camp", policy_period="2026-12")
    assert batch1["manifest"]["counts"]["ready_prospects"] == 1
    assert batch1["manifest"]["counts"]["excluded"]["suppressed"] == 1
    csv_text = Path(batch1["manifest"]["files"]["ready_csv"]["path"]).read_text(encoding="utf-8-sig")
    assert "'=CMD('calc') Agent" in csv_text
    assert '"profile_url"' in csv_text and '"unique_offers"' in csv_text
    assert "https://agency.example/a1" in csv_text
    assert sanitize_csv_cell("+123") == "'+123"

    # Re-running export in same campaign + period must NOT hand off the same entity twice.
    batch2 = exporter.export_batch(campaign="test_camp", policy_period="2026-12")
    assert batch2["manifest"]["counts"]["ready_prospects"] == 0
    assert batch2["manifest"]["counts"]["excluded"]["already_handed_off"] == 1


def test_facebook_story_message_adapter_and_agency_web_parser() -> None:
    html = """
    <html><body><main role="main">
      <div role="article">
        <h2><a href="https://www.facebook.com/groups/555/">JUAL BELI RUMAH TANGERANG</a></h2>
        <h3><a href="https://www.facebook.com/profile.php?id=9001">Nadia Property</a></h3>
        <div data-ad-rendering-role="story_message">
          Saya agen properti Brighton BSD. Dijual Rumah Cluster BSD City Rp 2,1 M WA 0812-7777-8888
        </div>
        <a href="https://www.facebook.com/groups/555/posts/8888" aria-label="2 jam lalu">2j</a>
        <form><div dir="auto">Komentar pencari rumah 089911112222</div></form>
      </div>
    </main></body></html>
    """

    async def _run() -> dict:
        async with async_playwright() as p:
            browser = await p.chromium.launch(headless=True)
            page = await browser.new_page()
            await page.set_content(html)
            snap = await read_facebook_snapshot(page)
            await browser.close()
            return snap

    snap = asyncio.run(_run())
    assert len(snap["messages"]) == 1
    assert snap["messages"][0]["author"] == "Nadia Property"
    assert "story_message" not in snap["messages"][0]["text"]
    assert "0812-7777-8888" in snap["messages"][0]["text"]
    assert "089911112222" not in snap["messages"][0]["text"]

    agency_html = """
    <html><head><title>Ray White BSD Agents</title></head><body>
      <article class="agent-card" data-agent-id="rw-1">
        <h2 class="agent-name">Hendra Wijaya</h2>
        <p>Property Consultant Ray White BSD. Hubungi 0812-3333-4444</p>
        <a href="https://wa.me/6281233334444">WhatsApp</a>
      </article>
    </body></html>
    """
    parsed = parse_agency_directory_html(agency_html, "https://raywhite.example/bsd")
    assert len(parsed["messages"]) == 1
    assert parsed["messages"][0]["author"] == "Hendra Wijaya"

    propnex_json = json.dumps(
        {
            "data": [
                {
                    "agent_hq_id": 719,
                    "actname": "CHRISTO PROPNEX",
                    "bizname": "CHRISTO",
                    "phone": "082234000340",
                    "email": "christo@example.com",
                    "branch": "Citraland",
                    "address": "Sidoarjo",
                    "active_title": "Associate",
                    "active_listing": 42,
                },
                {
                    "agent_hq_id": 999,
                    "actname": "HQ Hotline",
                    "phone": "628113009817",
                    "branch": "HQ",
                },
            ]
        }
    )
    pn = parse_agency_directory_json(propnex_json, "https://newapi.propnex.id/api/agent-search?pageno=0")
    assert len(pn["messages"]) == 1
    assert pn["messages"][0]["author"] == "CHRISTO PROPNEX"
    assert pn["messages"][0]["declared_listing_count"] == 42
    assert "propnexplus.com/citraland/christo" in pn["messages"][0]["profile_url"]


def test_multi_offer_behavioral_promotion_and_owner_guard(tmp_path: Path) -> None:
    db = CollectorDB(tmp_path / "promo.db")
    idx_file = tmp_path / "known.txt"
    meta_file = tmp_path / "meta.json"
    idx_file.write_text(fingerprint_sha256("6281100009999") + "\n", encoding="utf-8")
    meta_file.write_text(json.dumps({"distinct_hashes": 1, "checked_at": utc_iso(), "source": "test"}), encoding="utf-8")
    idx_svc = AccountIndexService(db, AccountIndexConfig(min_expected_rows=1))
    idx_svc.load_from_files(idx_file, meta_file)
    resolver = EntityResolver(db, account_index=idx_svc)

    # 3 distinct listings from a broker who didn't write "agen" -> auto-verified on 3rd distinct offer.
    listings = [
        ("https://www.facebook.com/groups/1/posts/101", "Dijual Rumah Cluster Bintaro Rp 2,1 M LT 120 LB 150 SHM WA 081233339999"),
        ("https://www.facebook.com/groups/1/posts/102", "Dijual Tanah Kavling BSD City Rp 1,5 M LT 200 SHM WA 081233339999"),
        ("https://www.facebook.com/groups/1/posts/103", "Disewakan Ruko Gading Serpong Rp 120 juta LT 75 LB 180 WA 081233339999"),
    ]
    for url, text in listings:
        resolver.ingest_extracted_post(
            platform="facebook",
            source_id=None,
            job_id=None,
            post_url=url,
            author_platform_id="id:prino",
            author_name="Prino",
            text=text,
            links=[],
            published_at_raw="2 jam lalu",
            discovery_city="Tangerang",
            blob_id=None,
            adapter_version="fb_dom_v2",
        )

    # Direct owner seeking mediator posted 3 times -> MUST NOT be promoted to verified agent.
    for i in range(3):
        resolver.ingest_extracted_post(
            platform="facebook",
            source_id=None,
            job_id=None,
            post_url=f"https://www.facebook.com/groups/1/posts/20{i}",
            author_platform_id="id:owner1",
            author_name="Ratna Owner",
            text=f"DICARI MEDIATOR UNTUK BANTU JUAL KOST SAYA MILIK PRIBADI di Cawang Harga Rp {2 + i} M WA 081344448888",
            links=[],
            published_at_raw="1 jam lalu",
            discovery_city="Jakarta",
            blob_id=None,
            adapter_version="fb_dom_v2",
        )

    with db.connect() as conn:
        prino = conn.execute("SELECT role_class, identity_quality, role_reasons_json FROM entity WHERE display_name = 'Prino'").fetchone()
        assert prino["role_class"] == "agent" and prino["identity_quality"] == "verified"
        assert "multi_offer_behavioral_proof" in prino["role_reasons_json"]

        prino_match = conn.execute(
            "SELECT match_status FROM account_match am JOIN entity e ON e.entity_id = am.entity_id WHERE e.display_name = 'Prino' ORDER BY am.checked_at DESC, am.rowid DESC LIMIT 1"
        ).fetchone()
        assert prino_match["match_status"] == "no_match_in_lbhub"

        owner = conn.execute("SELECT role_class, identity_quality FROM entity WHERE display_name = 'Ratna Owner'").fetchone()
        assert owner["identity_quality"] != "verified" and owner["role_class"] != "agent"

    re_stats = resolver.reclassify_all_entities()
    assert re_stats["entities_evaluated"] == 2
    assert re_stats["promoted_verified"] == 1


def test_wave2_agency_web_parsers_and_hotline_scrub() -> None:
    mypro_json = json.dumps(
        {
            "data": [
                {
                    "id": "uuid-1",
                    "name": "Susi MyPro",
                    "phone": "083806757940",
                    "email": "susi@mypro.test",
                    "branch": "TAMAN PALEM",
                    "properties_count": 15,
                }
            ]
        }
    )
    mp = parse_agency_directory_json(mypro_json, "https://api.myproindonesia.com/api/v1/agents?page=1")
    assert len(mp["messages"]) == 1
    assert mp["messages"][0]["author"] == "Susi MyPro"
    assert mp["messages"][0]["declared_listing_count"] == 15
    assert mp["messages"][0]["profile_url"] == "https://myproindonesia.com/cari-agent/detail/uuid-1"

    wp_json = json.dumps(
        [
            {
                "id": 77,
                "title": {"rendered": "Tita Income"},
                "link": "https://incomerealty.id/agent/tita/",
                "agent_meta": {
                    "REAL_HOMES_whatsapp_number": "+6281277778888",
                    "REAL_HOMES_address": "Palembang",
                },
            },
            {
                "id": 78,
                "title": {"rendered": "HQ Desk"},
                "link": "https://incomerealty.id/agent/hq/",
                "agent_meta": {"REAL_HOMES_whatsapp_number": "62811782600"},
            },
        ]
    )
    wp = parse_agency_directory_json(wp_json, "https://incomerealty.id/wp-json/wp/v2/agents?per_page=100")
    assert len(wp["messages"]) == 1
    assert wp["messages"][0]["author"] == "Tita Income"

    groperti_html = (
        '<html><body><h1>Robert Property</h1>'
        '<script>self.__next_f.push([1,"{\\"display_name\\":\\"Robert Property\\",\\"phone_number\\":\\"6289611828588\\",'
        '\\"agency_name\\":\\"ERA Star\\",\\"city\\":\\"Jakarta Barat\\",\\"province\\":\\"DKI Jakarta\\",\\"total_listings\\":29}"])</script>'
        '</body></html>'
    )
    gp = parse_agency_directory_html(groperti_html, "https://groperti.com/agen/robert-property")
    assert len(gp["messages"]) == 1
    assert gp["messages"][0]["author"] == "Robert Property"
    assert gp["messages"][0]["declared_listing_count"] == 29
    assert gp["messages"][0]["links"][0]["url"] == "https://wa.me/6289611828588"

    petarumah_html = (
        '<html><body><script id="__NEXT_DATA__" type="application/json">'
        '{"props":{"pageProps":{"dataAgent":{"id":"abc1","name":"LIEPHING","phone":"+6282142745301","papCount":14}}}}'
        '</script></body></html>'
    )
    pr = parse_agency_directory_html(petarumah_html, "https://www.petarumah.com/agent/abc1")
    assert len(pr["messages"]) == 1
    assert pr["messages"][0]["author"] == "LIEPHING"
    assert pr["messages"][0]["declared_listing_count"] == 14


def test_wave3_era_ljhooker_remax_arebi_parsers() -> None:
    era_json = json.dumps(
        {
            "data": [
                {
                    "uuid": "21494",
                    "owner_name": "FIRA WIDJAYANTI",
                    "handphone": "0818-111114",
                    "telephone": "(021) 861 1788",
                    "email": "fira@era.test",
                    "title": "ERA EMERALD",
                    "city": "TANGERANG",
                    "province": "BANTEN",
                    "listing_count": 67,
                }
            ]
        }
    )
    era = parse_agency_directory_json(era_json, "https://adminera.eraindonesia.com/api/search/offices?type=ma&page=1")
    assert len(era["messages"]) == 1
    assert era["messages"][0]["author"] == "FIRA WIDJAYANTI"
    assert era["messages"][0]["declared_listing_count"] == 67
    assert era["messages"][0]["links"][0]["url"] == "https://wa.me/62818111114"

    ljh_json = json.dumps(
        {
            "extras": [
                {
                    "name": "Hanny Koswidjaja",
                    "phone_wa": "62818160969",
                    "email": "hanny@ljh.test",
                    "company": "Kelapa Gading",
                    "company_alt": "kelapagading",
                    "username": "hanny.kos",
                    "district": "Jakarta Utara",
                    "total_listing": 487,
                }
            ]
        }
    )
    ljh = parse_agency_directory_json(ljh_json, "https://connect.ljhrealty.com/rest/reborn/contact/search?q=&page=1")
    assert len(ljh["messages"]) == 1
    assert ljh["messages"][0]["author"] == "Hanny Koswidjaja"
    assert ljh["messages"][0]["declared_listing_count"] == 487
    assert ljh["messages"][0]["profile_url"] == "https://ljhrealty.com/id/office/kelapagading/agent/hanny.kos"

    remax_json = json.dumps(
        {
            "payload": {
                "results": [
                    {
                        "employeeId": "emp1",
                        "slug": "budi-remax",
                        "user": {"name": "Budi REMAX", "phone": "08211336760", "email": "budi@remax.test", "city": "Jakarta Selatan"},
                        "office": {"officeName": "RE/MAX Premier", "subdomain": "premier"},
                        "listingPublishCount": 42,
                        "nik": "SECRET_MUST_NOT_APPEAR",
                    },
                    {
                        "employeeId": "emp2",
                        "slug": "ani-double8",
                        "user": {"name": "Ani Legacy", "phone": "0882111826787", "email": "ani@remax.test", "city": "Surabaya"},
                        "office": {"officeName": "RE/MAX Eagle", "subdomain": "eagle"},
                        "listingPublishCount": 12,
                    },
                    {
                        "employeeId": "emp3",
                        "slug": "citra-smartfren",
                        "user": {"name": "Citra Smartfren", "phone": "0888296763134", "email": "citra@remax.test", "city": "Bandung"},
                        "office": {"officeName": "RE/MAX Grow", "subdomain": "grow"},
                        "listingPublishCount": 5,
                    },
                    {
                        "employeeId": "emp4",
                        "slug": "dedi-0808",
                        "user": {"name": "Dedi ZeroEight", "phone": "08081317140989", "email": "dedi@remax.test", "city": "Bekasi"},
                        "office": {"officeName": "RE/MAX Solitaire", "subdomain": "solitaire"},
                        "listingPublishCount": 3,
                    },
                    {
                        "employeeId": "emp5",
                        "slug": "eko-detail",
                        "user": {"name": "Eko Detail", "phone": "08816988622"},
                        "profile": {"firstPhoneNumber": "62816988622"},
                        "office": {"officeName": "RE/MAX Victory", "subdomain": "victory"},
                        "listingPublishCount": 9,
                    },
                ]
            }
        }
    )
    rmx = parse_agency_directory_json(remax_json, "https://api-v2.remax.co.id/employees?limit=100&offset=1500")
    assert len(rmx["messages"]) == 5
    assert rmx["messages"][0]["author"] == "Budi REMAX"
    assert "SECRET_MUST_NOT_APPEAR" not in rmx["messages"][0]["text"]
    assert rmx["messages"][0]["links"][0]["url"] == "https://wa.me/628211336760"
    assert rmx["messages"][1]["links"][0]["url"] == "https://wa.me/6282111826787"
    assert rmx["messages"][2]["links"][0]["url"] == "https://wa.me/6288296763134"
    assert rmx["messages"][3]["links"][0]["url"] == "https://wa.me/6281317140989"
    assert rmx["messages"][4]["links"][0]["url"] == "https://wa.me/62816988622"

    sekai_html = (
        '<div class="marketing-card"><h4>AYONG</h4>'
        '<a href="tel:0811766111">Tel</a>'
        '<a href="https://wa.me/62811766111?text=Halo+AYONG%2C+saya+tertarik">WA</a>'
        '</div>'
    )
    sk = parse_agency_directory_html(sekai_html, "https://sekaiproperty.id/marketing?page=1")
    assert len(sk["messages"]) == 1
    assert len(sk["messages"][0]["links"]) == 1
    assert sk["messages"][0]["links"][0]["url"] == "https://wa.me/62811766111"

    rw_html = """
    <html><head><title>Ray White Diponegoro Surabaya</title></head><body>
      <div class="card">
        <a href="https://www.raywhite.co.id/agent/23256/agus-kristiawan"><img src="avatar.jpg" alt="Agus"/></a>
        <h5 class="card-title"><a href="https://www.raywhite.co.id/agent/23256/agus-kristiawan">Agus Kristiawan</a></h5>
        <a href="www.raywhite.co.id/office/51/ray-white-diponegoro-surabaya">Ray White Diponegoro Surabaya</a>
        <a href="tel:628155176338">08155176338</a>
        <a href="mailto:agus.rwdipo@gmail.com">agus.rwdipo[at]gmail.com</a>
      </div>
      <div class="card">
        <h5 class="card-title"><a href="https://www.raywhite.co.id/agent/28018/-">-</a></h5>
        <a href="tel:"></a>
      </div>
      <div class="card">
        <h5 class="card-title"><a href="https://www.raywhite.co.id/agent/1/hq">Ray White HQ</a></h5>
        <a href="tel:622127889777">02127889777</a>
        <a href="mailto:corporate.rwi@raywhite.co.id">corporate</a>
      </div>
    </body></html>
    """
    rw = parse_agency_directory_html(rw_html, "https://www.raywhite.co.id/office/51/x")
    assert len(rw["messages"]) == 1
    assert rw["messages"][0]["author"] == "Agus Kristiawan"
    assert rw["messages"][0]["profile_url"] == "https://www.raywhite.co.id/agent/23256/agus-kristiawan"
    assert rw["messages"][0]["links"][0]["url"] == "https://wa.me/628155176338"
    assert rw["messages"][0]["links"][1]["url"] == "mailto:agus.rwdipo@gmail.com"
    assert "Ray White Diponegoro Surabaya" in rw["messages"][0]["text"]

    xm_dir_html = """
    <div class="agent-card-content">
      <h3 class="agent-name"><a href="https://www.xaviermarks.com/rhesa">Stefanus Rhesa Rahardja</a></h3>
      <div class="agent-details"><p class="agent-company">Xavier Marks<br/>Nyaman</p></div>
      <div class="agent-listing-stat"><p class="agent-listing-count">27</p></div>
    </div>
    """
    xm_meta = parse_xaviermarks_directory_html(xm_dir_html, "https://www.xaviermarks.com/agent/?page=1")
    assert xm_meta["rhesa"]["branch"] == "Xavier Marks Nyaman"
    assert xm_meta["rhesa"]["declared_listing_count"] == 27

    xm_vcard = (
        "BEGIN:VCARD\nVERSION:3.0\n"
        "N:STEFANUS RHESA RAHARDJA\\,IR;XM;;;\n"
        "FN:XM STEFANUS RHESA RAHARDJA\\,IR\n"
        "TEL:82132835970\n"
        "EMAIL:rhesa.xmny@gmail.com\n"
        "URL:https\\://www.xaviermarks.com/rhesa\n"
        "TITLE:Xaviermarks Agent\nEND:VCARD\n<!DOCTYPE HTML><html></html>"
    )
    xm = parse_xaviermarks_vcard(xm_vcard, "https://www.xaviermarks.com/qr/getvcard?id=5000", dir_meta=xm_meta)
    assert len(xm["messages"]) == 1
    assert xm["messages"][0]["author"] == "STEFANUS RHESA RAHARDJA,IR"
    assert xm["messages"][0]["profile_url"] == "https://www.xaviermarks.com/rhesa"
    assert xm["messages"][0]["declared_listing_count"] == 27
    assert xm["messages"][0]["links"][0]["url"] == "https://wa.me/6282132835970"
    assert xm["messages"][0]["links"][1]["url"] == "mailto:rhesa.xmny@gmail.com"
    assert "Xavier Marks Nyaman" in xm["messages"][0]["text"]

    xm_hq_vcard = "BEGIN:VCARD\nFN:XM HQ\nTEL:+62817787111\nEND:VCARD"
    assert parse_xaviermarks_vcard(xm_hq_vcard, "https://www.xaviermarks.com/qr/getvcard?id=99")["messages"] == []
    assert parse_xaviermarks_vcard("Something Wrong !!!", "https://www.xaviermarks.com/qr/getvcard?id=1")["messages"] == []



