from __future__ import annotations

import re
from datetime import datetime, timedelta, timezone
from typing import Any


INDONESIAN_CITIES = [
    "Jakarta Selatan", "Jakarta Barat", "Jakarta Timur", "Jakarta Utara", "Jakarta Pusat", "Jakarta",
    "Kelapa Gading", "Pantai Indah Kapuk", "PIK 2", "PIK", "Pluit", "Puri Indah", "Greenville",
    "Pondok Indah", "Kemang", "Kebayoran", "Cilandak", "Menteng", "Sunter",
    "Tangerang Selatan", "Tangerang", "BSD City", "BSD", "Bintaro", "Gading Serpong", "Alam Sutera", "Karawaci",
    "Bekasi", "Harapan Indah", "Depok", "Cinere", "Bogor", "Sentul", "Cibubur", "Cibinong", "Karawang", "Cikarang", "Serang", "Cilegon",
    "Bandung", "Cimahi", "Cirebon", "Tasikmalaya", "Sukabumi", "Purwakarta",
    "Surabaya", "Citraland", "Pakuwon", "Sidoarjo", "Gresik", "Malang", "Batu", "Kediri", "Mojokerto", "Pasuruan", "Jember",
    "Semarang", "Yogyakarta", "Jogja", "Sleman", "Bantul", "Solo", "Surakarta", "Purwokerto", "Tegal", "Magelang", "Kudus", "Salatiga",
    "Bali", "Denpasar", "Canggu", "Ubud", "Badung", "Jimbaran", "Seminyak", "Sanur", "Kuta", "Nusa Dua",
    "Medan", "Makassar", "Batam", "Pekanbaru", "Palembang", "Bandar Lampung", "Lampung", "Padang", "Jambi", "Bengkulu",
    "Balikpapan", "Samarinda", "Banjarmasin", "Pontianak", "Manado", "Lombok", "Mataram", "Kupang", "Labuan Bajo",
]

AGENCY_BRANDS = [
    "Ray White", "RayWhite", "Brighton", "PropNex", "LJ Hooker", "LJHooker", "LJH Realty",
    "Xavier Marks", "Century 21", "Century21", "Harcourts", "RE/MAX", "REMAX",
    "Gading Pro", "GadingPro", "FIDO Property", "Promex", "9Pro", "One Realty",
    "Galaxy Property", "Pillar Property", "HomeSmart", "NetPro", "GoodLand",
    "Betterland", "Winston", "First Realty", "Discovery Property", "De Realty",
    "Asia One Property", "Maxi Property", "Interpro", "Infinity Property",
    "Metro Property", "Bintang Property", "MyPro Indonesia", "DB Real Estate",
    "Properthy", "Groperti", "Masuksini", "Petarumah", "Eastons", "Quantum Property",
    "Income Realty", "Prestige Property", "MansionPro", "Unity Property",
    "AA Indonesia", "Point Property", "Jogja Realty", "PropertyHub",
    "Phinisi Property", "Mutual Property", "AREBI", "Sekai Property",
    "ProAgent", "Mirailand", "Aset Property", "StockRumah", "ERA",
]

PROPERTY_TYPES = {
    "rumah": [r"\brumah\b", r"\bcluster\b", r"\btownhouse\b", r"\bhunian\b"],
    "ruko": [r"\bruko\b", r"\brukan\b", r"\bshophouse\b"],
    "apartemen": [r"\bapartemen\b", r"\bapartment\b", r"\bcondo\b"],
    "tanah": [r"\btanah\b", r"\bkavling\b", r"\blahan\b"],
    "gudang": [r"\bgudang\b", r"\bwarehouse\b", r"\bpabrik\b"],
    "villa": [r"\bvilla\b", r"\bvila\b"],
    "kost": [r"\bkost\b", r"\bkos-kosan\b", r"\bindekos\b"],
    "kantor": [r"\bkantor\b", r"\boffice\b", r"\bgedung\b"],
}

PRICE_UNIT_RE = re.compile(
    r"(?:rp\.?\s*)?(\d+(?:[.,]\d+)?)\s*(miliar|milyar|m\b|juta|jt\b)",
    re.IGNORECASE,
)
PRICE_FULL_RE = re.compile(r"rp\.?\s*(\d{1,3}(?:[.,]\d{3}){2,4})", re.IGNORECASE)
LT_RE = re.compile(r"\b(?:lt|luas\s+tanah)\s*[:=]?\s*(\d{2,5})\s*(?:m2|m²)?\b", re.IGNORECASE)
LB_RE = re.compile(r"\b(?:lb|luas\s+bangunan)\s*[:=]?\s*(\d{2,5})\s*(?:m2|m²)?\b", re.IGNORECASE)
KT_RE = re.compile(r"\b(?:kt|kamar\s+tidur)\s*[:=]?\s*(\d{1,2})\b", re.IGNORECASE)
CERT_RE = re.compile(r"\b(SHM|SHGB|HGB|AJB|PPJB|Strata\s*Title)\b", re.IGNORECASE)

ROLE_PHRASE = (
    r"(?:agen\s+(?:properti|property|independen|rumah|tanah)|property\s+(?:agent|consultant|advisor)|"
    r"konsultan\s+properti|broker\s+properti|agent\s+property|marketing\s+properti)"
)
SEEKING_AGENT_RE = re.compile(
    r"\b(?:dicari|cari|butuh|membutuhkan|mencari|rekrut|lowongan)\s+(?:seorang\s+)?(?:agen|broker|mediator|marketing)\s*(?:properti|property)?\b|"
    r"\b(?:please|tolong|mohon|yg\s+bisa|yang\s+bisa|yg\s+mau|yang\s+mau)\s+bantu(?:in)?\s+jual(?:kan)?\b|"
    r"\bagen\s+propert[iy]\s+(?:resmi\s+)?(?:please|tolong|mohon|bantu\s+jual)\b|"
    r"\bbantu\s+jual\s+(?:rumah|kost|kos-kosan|tanah|ruko|apartemen)\s+saya\b",
    re.IGNORECASE,
)
SEEKING_PROPERTY_RE = re.compile(
    r"\b(?:saya\s+(?:lagi\s+)?cari|lagi\s+cari\s+(?:sewa|sewaan|rumah|kontrakan|kost|kosan|apartemen|tanah)|"
    r"sedang\s+(?:cari|mencari)\s+(?:sewa|sewaan|rumah|kontrakan|kost|kosan)|"
    r"butuh\s+(?:sewa|sewaan|kontrakan|kostan)|cari\s+(?:sewaan|kontrakan)\s+(?:rumah|kost|apartemen))\b",
    re.IGNORECASE,
)
SELF_ROLE_RE = re.compile(
    rf"\b(?:saya|kami|aku|sebagai|perkenalkan)\b(?![^.\n]{{0,50}}\b(?:cari|mencari|dicari|butuh|rekrut|tolong|please)\b)[^.\n]{{0,70}}\b{ROLE_PHRASE}\b",
    re.IGNORECASE,
)
SIGNATURE_ROLE_RE = re.compile(
    rf"(?:^|\n)[^\n]{{0,60}}(?:\||:|–|-)\s*{ROLE_PHRASE}\b|(?:^|\n)\s*{ROLE_PHRASE}\b(?![^\n]{{0,45}}\b(?:please|tolong|mohon|cari|butuh|bantu\s+jual)\b)",
    re.IGNORECASE,
)
AUTHOR_ROLE_RE = re.compile(
    rf"\b{ROLE_PHRASE}\b|\b(?:properti|property|realty|broker|realtor|netpro|jualan\s+rumah|listing\s+rumah)\b",
    re.IGNORECASE,
)

DEVELOPER_RE = re.compile(
    r"\b(?:marketing\s+in[\s-]?house|in[\s-]?house\s+marketing|developer\s+resmi|marketing\s+gallery|"
    r"kantor\s+pemasaran\s+developer|resmi\s+dari\s+developer)\b",
    re.IGNORECASE,
)
OFFICE_ENTITY_RE = re.compile(
    r"\b(?:kantor\s+(?:agensi|properti|broker)|admin\s+kantor|official\s+office|cabang\s+resmi)\b",
    re.IGNORECASE,
)
DIRECT_OWNER_RE = re.compile(
    r"\b(?:pemilik\s+langsung|langsung\s+pemilik|owner\s+langsung|milik\s+sendiri|milik\s+pribadi|"
    r"tanpa\s+(?:agen|perantara|calo|makelar)|bukan\s+(?:agen|perantara|makelar)|"
    r"(?:tidak|tdk|ga|gak|nggak)\s+melayani\s+(?:makelar|perantara|agen|calo)|"
    r"khusus\s+peminat\s+langsung|peminat\s+langsung\s+saja|"
    r"(?:di\s*)?jual\s+(?:cepat\s+)?(?:rumah|tanah|kost|kos-kosan|ruko|apartemen)\s+(?:pribadi|keluarga|saya|sendiri)|"
    r"bantuin\s+(?:aku|saya)\s+jual|"
    r"rumah\s+(?:pribadi|keluarga)\s+(?:saya|sendiri|dijual)|"
    r"a\.?n\.?\s+(?:sendiri|pribadi)|"
    r"atas\s+nama\s+(?:sendiri|saya|sy)(?:\s+pribadi)?)\b",
    re.IGNORECASE,
)
NON_PROPERTY_AUTHOR_RE = re.compile(
    r"\b(?:bright\s+gas|elpiji|lpg|galon|sembako|rengginang|katering|catering|bakso|soto|"
    r"ayam\s+(?:potong|kampung|geprek|broiler|bakar|goreng)|penjual\s+ayam|warung|kedai|"
    r"bakery|laundry|barbershop|salon|bengkel|jual\s+(?:motor|mobil)|rental\s+mobil|"
    r"counter\s+hp|pulsa|gorden|kanopi|mebel|furniture|olshop|rooms)\b",
    re.IGNORECASE,
)
VENDOR_RE = re.compile(
    r"\b(?:jasa\s+(?:iklan|pembuatan\s+website|pengelolaan\s+iklan|seo|renovasi|pasang\s+kanopi|"
    r"pindahan|interior|desain|bangun|borongan|pasang|sedot\s+wc)|"
    r"freelancer\s+web|website\s+katalog|gadai\s+bpkb|gadai\s+huni|dana\s+tunai|servis\s+ac|"
    r"lowongan\s+kerja|loker|honda\s+brio|motor\s+beat|mebel\s+kayu|marketplace\s+properti\s+terbaik|"
    r"gorden|kanopi|pagar\s+besi|kitchen\s+set|wallpaper\s+dinding|plafon\s+pvc|"
    r"transit\s*/?\s*per\s*jam|sewa\s+(?:per\s*jam|harian\s*/?\s*mingguan|transit)|"
    r"pinjaman\s+online|kredit\s+hp|pijat\s+panggilan)\b|"
    r"\bper\s*jam\b[^\n]{0,40}\bharian\b|\bharian\b[^\n]{0,30}\btransit\b",
    re.IGNORECASE,
)
AGENT_SERVICE_RE = re.compile(
    r"\b(?:co[\s-]?broke|cobroke|titip\s+(?:jual|sewa)|open\s+listing|menerima\s+titipan|"
    r"membantu\s+(?:jual|beli|sewa|kpr)|siap\s+bantu\s+(?:kpr|proses\s+kpr)|"
    r"bantu\s+(?:owner|pemilik)|"
    r"(?<!bisa\s)(?<!please\s)(?<!tolong\s)(?<!mohon\s)(?<!untuk\s)(?<!mau\s)bantu\s+(?:jualkan|pasarkan)|"
    r"(?<!bisa\s)(?<!please\s)(?<!tolong\s)(?<!mohon\s)(?<!untuk\s)(?<!mau\s)bantu\s+jual\s+(?:rumah|tanah|ruko|apartemen|gudang|villa|kost)(?!\s+saya\b)|"
    r"hubungi\s+marketing|konsultasi\s+(?:kpr|properti)|spesialis\s+area|fee\s+co[\s-]?broke|buyer\s+cari)\b",
    re.IGNORECASE,
)
PROPERTY_INVENTORY_RE = re.compile(
    r"\b(?:dijual|di\s+jual|disewakan|di\s+sewakan|jual\s+beli|rumah|ruko|kavling|apartemen|gudang|tanah|villa|kost)\b",
    re.IGNORECASE,
)
NON_INDONESIA_RE = re.compile(
    r"\b(?:karachi|lahore|islamabad|mumbai|delhi|bangladesh|dhaka|pakistan|dubai|hangzhou)\b",
    re.IGNORECASE,
)
INDONESIA_MARKER_RE = re.compile(
    r"\b(?:indonesia|jakarta|surabaya|bandung|tangerang|bsd|bekasi|depok|bogor|bali|semarang|yogyakarta|medan|makassar)\b",
    re.IGNORECASE,
)


def detect_agency_and_branch(text: str) -> tuple[str | None, str]:
    haystack = text or ""
    for brand in AGENCY_BRANDS:
        pattern = (
            r"\bERA\s+([A-Z][A-Za-z0-9]+(?:\s+[A-Z][A-Za-z0-9]+)?)"
            if brand == "ERA"
            else rf"\b({re.escape(brand)})\b(?:\s+([A-Z][A-Za-z0-9]+(?:\s+[A-Z][A-Za-z0-9]+)?))?"
        )
        m = re.search(pattern, haystack, re.IGNORECASE if brand != "ERA" else 0)
        if m:
            if brand == "ERA":
                return "ERA", m.group(1).strip()
            branch = (m.group(2) or "").strip()
            if branch.lower() in {"dijual", "disewa", "rumah", "ruko", "tanah", "wa", "hp", "hubungi"}:
                branch = ""
            return brand, branch
    return None, ""


def extract_cities_from_content(text: str) -> list[str]:
    haystack = text or ""
    found: list[str] = []
    seen: set[str] = set()
    for city in INDONESIAN_CITIES:
        if re.search(rf"\b{re.escape(city)}\b", haystack, re.IGNORECASE):
            key = city.lower()
            if key not in seen:
                seen.add(key)
                found.append(city)
    return found


def parse_price_idr(text: str | int | float | None) -> tuple[int | None, str]:
    if text is None:
        return None, ""
    if isinstance(text, (int, float)) and text > 0:
        return int(text), str(text)
    raw = str(text)
    m = PRICE_UNIT_RE.search(raw)
    if m:
        num = float(m.group(1).replace(",", "."))
        unit = m.group(2).lower()
        if num > 0:
            val = int(num * 1_000_000_000) if unit.startswith("m") else int(num * 1_000_000)
            if val >= 10_000_000:
                return val, m.group(0).strip()
    m_full = PRICE_FULL_RE.search(raw)
    if m_full:
        digits = re.sub(r"\D", "", m_full.group(1))
        if digits and int(digits) >= 10_000_000:
            return int(digits), m_full.group(0).strip()
    return None, ""


def extract_property_signals(text: str) -> dict[str, Any]:
    haystack = text or ""
    ptypes: list[str] = []
    for ptype, patterns in PROPERTY_TYPES.items():
        if any(re.search(pat, haystack, re.IGNORECASE) for pat in patterns):
            ptypes.append(ptype)

    has_sell = bool(re.search(r"\b(?:dijual|di\s+jual|jual)\b", haystack, re.IGNORECASE))
    has_rent = bool(re.search(r"\b(?:disewa|disewakan|di\s+sewa|sewa|kontrak)\b", haystack, re.IGNORECASE))
    if has_sell and has_rent:
        tx = "jual_sewa"
    elif has_sell:
        tx = "jual"
    elif has_rent:
        tx = "sewa"
    else:
        tx = "unknown"

    if re.search(r"\bprimary\b|\bperdana\b|\bbaru\s+dari\s+developer\b|\bnup\b", haystack, re.IGNORECASE):
        market_seg = "primary"
    elif re.search(r"\bsecondary\b|\bsecond\b|\bsiap\s+huni\b", haystack, re.IGNORECASE):
        market_seg = "secondary"
    else:
        market_seg = "unknown"

    price_idr, price_raw = parse_price_idr(haystack)
    lt_m = LT_RE.search(haystack)
    lb_m = LB_RE.search(haystack)
    kt_m = KT_RE.search(haystack)
    cert_m = CERT_RE.search(haystack)
    agency_net, agency_branch = detect_agency_and_branch(haystack)
    cities = extract_cities_from_content(haystack)

    first_line = next((ln.strip() for ln in haystack.splitlines() if len(ln.strip()) >= 8), "")[:140]

    return {
        "property_types": ptypes,
        "primary_property_type": ptypes[0] if ptypes else "",
        "transaction_type": tx,
        "market_segment": market_seg,
        "price_idr": price_idr,
        "price_raw": price_raw,
        "land_area_m2": int(lt_m.group(1)) if lt_m else None,
        "building_area_m2": int(lb_m.group(1)) if lb_m else None,
        "bedrooms": int(kt_m.group(1)) if kt_m else None,
        "certificate": cert_m.group(1).upper() if cert_m else "",
        "agency_network": agency_net,
        "agency_branch": agency_branch,
        "service_areas": cities,
        "title_excerpt": first_line,
    }


GROUP_HEADER_RE = re.compile(
    r"\b(?:jual\s+beli\s+(?:tanah|rumah|properti|property|sewa|cari)|"
    r"dan\s+sekitarnya|for\s+sale|jaringan\s+properti|komunitas\s+agen|"
    r"bursa\s+properti|bursa\s+property|forum\s+jual\s+beli|grup\s+agen|"
    r"group\s+jual\s+beli|pusat\s+informasi\s+properti|pasar\s+property|"
    r"agen\s+properti\s+(?:surabaya|bandung|jakarta|bali|semarang|solo|jogja|malang|bekasi|bogor|depok|tangerang))\b",
    re.IGNORECASE,
)


def is_likely_group_header(author: str) -> bool:
    clean = (author or "").strip()
    if not clean:
        return False
    if GROUP_HEADER_RE.search(clean):
        return True
    if len(clean) > 35 and (" - " in clean or "," in clean):
        return True
    if clean == clean.upper() and len(clean.split()) >= 3 and re.search(r"\b(?:RUMAH|TANAH|PROPERTI|PROPERTY|VILLA)\b", clean):
        return True
    return False


def classify_business_role(author: str, text: str) -> dict[str, Any]:
    """Auditably classify business role while preventing false positives on 'seeking agent' posts."""
    author_clean = (author or "").strip()
    body_clean = (text or "").strip()
    combined = f"{author_clean}\n{body_clean}"

    reasons: list[str] = []

    if NON_INDONESIA_RE.search(combined) and not INDONESIA_MARKER_RE.search(combined):
        return {
            "role_class": "unknown",
            "identity_quality": "rejected",
            "reasons": ["outside_indonesia"],
            "needs_review": False,
        }

    if VENDOR_RE.search(combined) or (NON_PROPERTY_AUTHOR_RE.search(author_clean) and not AUTHOR_ROLE_RE.search(author_clean)):
        return {
            "role_class": "vendor",
            "identity_quality": "rejected",
            "reasons": ["service_vendor_or_non_property"],
            "needs_review": False,
        }

    is_group_hdr = is_likely_group_header(author_clean)
    has_author_role = False if is_group_hdr else bool(AUTHOR_ROLE_RE.search(author_clean))
    has_self_role = bool(SELF_ROLE_RE.search(body_clean) or SIGNATURE_ROLE_RE.search(body_clean))
    agency_net, _ = detect_agency_and_branch(combined)
    has_service = bool(AGENT_SERVICE_RE.search(body_clean))

    if SEEKING_AGENT_RE.search(body_clean) and not has_self_role and not has_author_role:
        return {
            "role_class": "direct_owner",
            "identity_quality": "ambiguous",
            "reasons": ["post_seeking_agent_not_authored_by_agent"],
            "needs_review": True,
        }

    if SEEKING_PROPERTY_RE.search(body_clean) and not (has_author_role or has_self_role or agency_net or re.search(r"\bbuyer\s+cari\b", body_clean, re.I)):
        return {
            "role_class": "unknown",
            "identity_quality": "rejected",
            "reasons": ["property_seeker_not_agent"],
            "needs_review": False,
        }

    is_direct_owner = bool(DIRECT_OWNER_RE.search(body_clean))
    is_developer = bool(DEVELOPER_RE.search(combined))
    is_office = bool(OFFICE_ENTITY_RE.search(combined))
    has_inventory = bool(PROPERTY_INVENTORY_RE.search(body_clean))

    if has_author_role:
        reasons.append("author_name_indicates_property_role")
    if has_self_role:
        reasons.append("explicit_self_role_statement")
    if agency_net:
        reasons.append(f"agency_brand:{agency_net}")
    if has_service:
        reasons.append("agent_service_offer")
    if has_inventory:
        reasons.append("property_inventory_context")

    if is_direct_owner and not (has_self_role or agency_net):
        return {
            "role_class": "direct_owner",
            "identity_quality": "rejected",
            "reasons": ["direct_owner_statement"],
            "needs_review": False,
        }

    if is_developer and not agency_net:
        reasons.append("developer_inhouse_marker")
        return {
            "role_class": "developer_inhouse",
            "identity_quality": "provisional",
            "reasons": reasons,
            "needs_review": True,
        }

    if is_office:
        reasons.append("office_entity_marker")
        return {
            "role_class": "agency_office",
            "identity_quality": "provisional",
            "reasons": reasons,
            "needs_review": True,
        }

    evidence_points = (
        (3 if (has_author_role or has_self_role) else 0)
        + (3 if agency_net else 0)
        + (3 if has_service else 0)
        + (1 if has_inventory else 0)
    )

    if evidence_points >= 4 and (has_author_role or has_self_role or agency_net or has_service):
        return {
            "role_class": "agent",
            "identity_quality": "verified",
            "reasons": reasons,
            "needs_review": False,
        }

    if has_inventory:
        return {
            "role_class": "unknown",
            "identity_quality": "ambiguous",
            "reasons": reasons or ["listing_without_agent_proof"],
            "needs_review": True,
        }

    return {
        "role_class": "unknown",
        "identity_quality": "rejected",
        "reasons": ["insufficient_property_evidence"],
        "needs_review": False,
    }


def parse_observed_date(raw_date: str | None, reference_utc: datetime | None = None) -> tuple[str | None, str, str]:
    """Parse explicit or relative date text without fabricating certainty."""
    raw = (raw_date or "").strip()
    if not raw:
        return None, "", "unknown"

    ref = reference_utc or datetime.now(timezone.utc)
    lower = raw.lower()

    try:
        dt = datetime.fromisoformat(raw.replace("Z", "+00:00"))
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        return dt.astimezone(timezone.utc).isoformat(timespec="seconds"), raw, "exact"
    except ValueError:
        pass

    if lower in {"baru saja", "just now"}:
        return ref.isoformat(timespec="seconds"), raw, "relative_approx"

    if lower in {"kemarin", "yesterday"}:
        dt = (ref - timedelta(days=1)).replace(hour=0, minute=0, second=0, microsecond=0)
        return dt.isoformat(timespec="seconds"), raw, "day"

    m_rel = re.search(
        r"(\d+)\s*(m|mnt|menit|min|mins|h|j|jam|hr|hrs|d|hr|hari|day|days|w|mgg|minggu|week|weeks)\b",
        lower,
    )
    if m_rel:
        amount = int(m_rel.group(1))
        unit = m_rel.group(2)
        if unit in {"m", "mnt", "menit", "min", "mins"}:
            dt = ref - timedelta(minutes=amount)
            return dt.isoformat(timespec="seconds"), raw, "relative_approx"
        if unit in {"h", "j", "jam", "hr", "hrs"}:
            dt = ref - timedelta(hours=amount)
            return dt.isoformat(timespec="seconds"), raw, "relative_approx"
        if unit in {"d", "hari", "day", "days"}:
            dt = (ref - timedelta(days=amount)).replace(hour=0, minute=0, second=0, microsecond=0)
            return dt.isoformat(timespec="seconds"), raw, "day"
        if unit in {"w", "mgg", "minggu", "week", "weeks"}:
            dt = (ref - timedelta(weeks=amount)).replace(hour=0, minute=0, second=0, microsecond=0)
            return dt.isoformat(timespec="seconds"), raw, "relative_approx"

    return None, raw, "unknown"
