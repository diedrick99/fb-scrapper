from __future__ import annotations

import hashlib
import re
from typing import Any
from urllib.parse import parse_qs, urlencode, urlparse, urlunparse


NORM_VERSION = "id_phone_v2"

VALID_MOBILE_PREFIXES = (
    "62811", "62812", "62813", "62814", "62815", "62816", "62817", "62818", "62819",
    "62821", "62822", "62823", "62831", "62832", "62833", "62838",
    "62851", "62852", "62853", "62855", "62856", "62857", "62858", "62859",
    "62877", "62878", "62881", "62882", "62883", "62884", "62885", "62886", "62887", "62888", "62889",
    "62895", "62896", "62897", "62898", "62899",
)

VALID_LANDLINE_PREFIXES = (
    "6221", "6222", "6224", "6231", "6261",
    "62231", "62251", "62271", "62274", "62281", "62283", "62341", "62361",
    "62411", "62431", "62511", "62541", "62542", "62561", "62711", "62721", "62751", "62761", "62778",
)

MOBILE_CANDIDATE_RE = re.compile(
    r"(?<![\dA-Za-z])(?:(?:\+?62|0062|0|o|O)[\s.\-()]?8[1-9][\d\s.\-()]{6,15}\d)(?![\dA-Za-z])"
)
LANDLINE_CANDIDATE_RE = re.compile(
    r"(?<![\dA-Za-z])(?:(?:\+?62|0)[\s.\-()]?(?:21|22|24|31|61|231|251|271|274|281|341|361|411|542|711|761|778)[\s.\-()]?\d[\d\s.\-()]{5,9}\d)(?![\dA-Za-z])"
)
EMAIL_RE = re.compile(r"\b[a-zA-Z0-9._%+\-]+@[a-zA-Z0-9.\-]+\.[a-zA-Z]{2,}\b")

TRACKING_PARAM_PREFIXES = ("__cft__", "__tn__", "utm_", "fbclid", "mibextid", "rdid", "share_url", "ref", "locale")


def normalize_contact_phone(raw: str | None) -> tuple[str, str] | None:
    """Normalize Indonesian mobile or office landline into (contact_type, '62...')."""
    if not raw:
        return None
    cleaned = str(raw).strip()
    if re.search(r"(?:rp|m2|m²|jt|juta|miliar|km|kt|lt|lb)\b", cleaned, re.IGNORECASE):
        return None

    # Only repair leading 'o8' / 'O8' user typos without corrupting alphanumeric tokens.
    cleaned = re.sub(r"^[oO](?=8)", "0", cleaned)
    digits = re.sub(r"\D", "", cleaned)
    if not digits:
        return None

    if digits.startswith("0062"):
        digits = digits[2:]
    elif digits.startswith("00"):
        digits = digits[2:]

    if digits.startswith("620"):
        digits = "62" + digits[3:]
    elif digits.startswith("0"):
        digits = "62" + digits[1:]
    elif digits.startswith("8") and 9 <= len(digits) <= 13:
        digits = "62" + digits

    if digits.startswith("628"):
        if 10 <= len(digits) <= 14 and digits.startswith(VALID_MOBILE_PREFIXES):
            return ("mobile_id", digits)
        return None

    if digits.startswith(VALID_LANDLINE_PREFIXES) and 9 <= len(digits) <= 13:
        return ("landline_id", digits)

    return None


def fingerprint_sha256(canonical_value: str) -> str:
    return hashlib.sha256(canonical_value.encode("utf-8")).hexdigest()


def mask_phone(canonical_value: str) -> str:
    if len(canonical_value) <= 7:
        return "***"
    return f"{canonical_value[:5]}****{canonical_value[-4:]}"


def build_wa_url(contact_type: str, canonical_value: str) -> str:
    if contact_type == "mobile_id":
        return f"https://wa.me/{canonical_value}"
    return ""


def _unwrap_facebook_redirect(raw_url: str) -> str:
    try:
        parsed = urlparse(raw_url)
        if parsed.hostname and parsed.hostname.lower() in {"l.facebook.com", "lm.facebook.com"}:
            qs = parse_qs(parsed.query)
            if qs.get("u"):
                return qs["u"][0]
    except Exception:
        pass
    return raw_url


def extract_contacts_from_text_and_links(
    text: str,
    links: list[Any] | None = None,
) -> list[dict[str, str]]:
    """Deterministically extract mobile, landline, and business email contacts with raw provenance."""
    found: list[dict[str, str]] = []
    seen: set[tuple[str, str]] = set()

    def add_phone(raw_val: str) -> None:
        norm = normalize_contact_phone(raw_val)
        if not norm:
            return
        ctype, canonical = norm
        if (ctype, canonical) in seen:
            return
        seen.add((ctype, canonical))
        found.append(
            {
                "contact_type": ctype,
                "canonical_value": canonical,
                "raw_value": raw_val.strip(),
                "norm_version": NORM_VERSION,
                "sha256_fingerprint": fingerprint_sha256(canonical),
            }
        )

    for link in links or []:
        url_str = link if isinstance(link, str) else str(link.get("url") or "")
        if not url_str:
            continue
        unwrapped = _unwrap_facebook_redirect(url_str)
        try:
            parsed = urlparse(unwrapped)
            host = (parsed.hostname or "").lower()
            if host == "wa.me" or host.endswith(".wa.me"):
                add_phone(parsed.path.strip("/"))
            elif "whatsapp.com" in host:
                qs = parse_qs(parsed.query)
                for p in qs.get("phone", []):
                    add_phone(p)
            elif parsed.scheme == "tel":
                add_phone(parsed.path)
            elif parsed.scheme == "mailto":
                email = parsed.path.strip().lower()
                if EMAIL_RE.fullmatch(email) and ("email", email) not in seen:
                    seen.add(("email", email))
                    found.append(
                        {
                            "contact_type": "email",
                            "canonical_value": email,
                            "raw_value": email,
                            "norm_version": NORM_VERSION,
                            "sha256_fingerprint": fingerprint_sha256(email),
                        }
                    )
        except Exception:
            continue

    source_text = text or ""
    for match in MOBILE_CANDIDATE_RE.finditer(source_text):
        # Reject numbers directly preceded by currency or area unit tokens.
        prefix_ctx = source_text[max(0, match.start() - 6) : match.start()].lower()
        if re.search(r"(?:rp\.?|idr|lt|lb)\s*$", prefix_ctx):
            continue
        add_phone(match.group(0))

    for match in LANDLINE_CANDIDATE_RE.finditer(source_text):
        prefix_ctx = source_text[max(0, match.start() - 6) : match.start()].lower()
        if re.search(r"(?:rp\.?|idr|lt|lb)\s*$", prefix_ctx):
            continue
        add_phone(match.group(0))

    for email_match in EMAIL_RE.findall(source_text):
        email = email_match.strip().lower()
        if ("email", email) in seen:
            continue
        seen.add(("email", email))
        found.append(
            {
                "contact_type": "email",
                "canonical_value": email,
                "raw_value": email_match.strip(),
                "norm_version": NORM_VERSION,
                "sha256_fingerprint": fingerprint_sha256(email),
            }
        )

    return found


def canonicalize_url(raw_url: str) -> str:
    """Strip only verified tracking params while preserving identity params like profile.php?id=..."""
    cleaned = _unwrap_facebook_redirect((raw_url or "").strip())
    parsed = urlparse(cleaned)
    if parsed.scheme not in {"http", "https"} or not parsed.netloc:
        raise ValueError(f"Invalid http/https URL: {raw_url}")

    qs = parse_qs(parsed.query, keep_blank_values=False)
    kept_params: list[tuple[str, str]] = []
    for key in sorted(qs.keys()):
        kl = key.lower()
        if any(kl == p or kl.startswith(p) for p in TRACKING_PARAM_PREFIXES):
            continue
        for val in qs[key]:
            kept_params.append((key, val))

    new_query = urlencode(kept_params)
    path = parsed.path.rstrip("/") or "/"
    return urlunparse((parsed.scheme.lower(), parsed.netloc.lower(), path, "", new_query, ""))


def build_profile_url(platform: str, author_platform_id: str = "", raw_profile_url: str = "") -> str:
    """Build a clean, clickable profile URL from platform author ID or observed profile link."""
    aid = (author_platform_id or "").strip()
    raw = (raw_profile_url or "").strip()

    if platform == "facebook":
        if aid.startswith("id:") or aid.startswith("user:"):
            uid = aid.split(":", 1)[1].strip()
            if uid.isdigit():
                return f"https://www.facebook.com/profile.php?id={uid}"
        if aid.startswith("path:"):
            path = aid.split(":", 1)[1].strip()
            if path.startswith("/"):
                if path.startswith("/marketplace/profile/"):
                    return f"https://www.facebook.com{path}"
                if not re.match(r"^/(?:groups|search|hashtag|photo|watch|reel|stories|pages)\b", path, re.I):
                    return f"https://www.facebook.com{path}"
        if raw:
            try:
                canon = canonicalize_url(raw)
                parsed = urlparse(canon)
                m_user = re.search(r"/groups/[^/]+/user/(\d+)", parsed.path)
                if m_user:
                    return f"https://www.facebook.com/profile.php?id={m_user.group(1)}"
                if re.match(r"^/groups/[^/]+/?$", parsed.path):
                    return ""
                return canon
            except ValueError:
                return ""
        return ""

    if raw:
        try:
            return canonicalize_url(raw)
        except ValueError:
            return ""
    return ""


def extract_canonical_source_id(platform: str, raw_url: str) -> tuple[str, str]:
    """Return (canonical_source_id, canonical_url) preserving meaningful query identifiers."""
    canon_url = canonicalize_url(raw_url)
    parsed = urlparse(canon_url)
    qs = parse_qs(parsed.query)

    if platform == "facebook":
        m_group = re.match(r"^/groups/([^/]+)(?:/search)?$", parsed.path)
        if m_group:
            gid = m_group.group(1)
            if parsed.path.endswith("/search") and qs.get("q"):
                return f"group_search:{gid}:{qs['q'][0].lower()}", canon_url
            return f"group:{gid}", canon_url
        if parsed.path == "/profile.php" and qs.get("id"):
            return f"profile_id:{qs['id'][0]}", canon_url
        m_search = re.match(r"^/search/(posts|groups)$", parsed.path)
        if m_search and qs.get("q"):
            return f"search:{m_search.group(1)}:{qs['q'][0].lower()}", canon_url
        return f"fb:{parsed.path}:{parsed.query}", canon_url

    return f"web:{parsed.netloc}{parsed.path}{('?' + parsed.query) if parsed.query else ''}", canon_url


def extract_platform_post_id(platform: str, post_url: str, fallback_text: str) -> str:
    if post_url:
        try:
            canon = canonicalize_url(post_url)
            parsed = urlparse(canon)
            qs = parse_qs(parsed.query)
            m = re.search(r"/(?:posts|permalink)/([^/?]+)", parsed.path)
            if m:
                return f"{platform}:post:{m.group(1)}"
            if qs.get("story_fbid"):
                return f"{platform}:story:{qs['story_fbid'][0]}"
            if platform != "facebook":
                return f"{platform}:url:{hashlib.sha256(canon.encode()).hexdigest()[:16]}"
        except Exception:
            pass
    norm_txt = re.sub(r"\s+", " ", (fallback_text or "").strip().lower())[:300]
    return f"{platform}:provisional:{hashlib.sha256(norm_txt.encode()).hexdigest()[:16]}"
