from __future__ import annotations

import json
import re
from typing import Any
from urllib.parse import urljoin, urlparse

import httpx
from bs4 import BeautifulSoup

ADAPTER_VERSION = "agency_web_v2"

# Known global corporate HQ / placeholder hotlines that must NEVER be attributed to individual agents.
CORPORATE_HOTLINE_DIGITS = {
    "628113009817",    # Brighton HQ
    "6281198895388",   # Asia One HQ
    "6281234567890",   # Harcourts global placeholder
    "628191680188",    # Harcourts HQ
    "622127889777",    # Ray White HQ
    "623199005099",    # Winston HQ
    "6281229995487",   # GadingPro HQ
    "628983773111",    # One Realty HQ
    "628973223111",    # One Realty HQ
    "6281313777134",   # Groperti HQ
    "62217945301",     # Groperti HQ landline
    "6281348881711",   # DBREI HQ
    "6282177778538",   # DBREI HQ
    "6282342828498",   # DBREI HQ
    "6285111395950",   # DBREI HQ
    "62895710448888",  # DBREI HQ
    "628113399995",    # DBREI HQ
    "62813599899",     # DBREI HQ
    "6281359989955",   # DBREI HQ
    "6282333887781",   # Properthy HQ
    "6281235082899",   # Masuksini HQ
    "6287776070217",   # Eastons HQ
    "6281244227776",   # Adsproperti HQ
    "628219880889",    # MansionPro HQ
    "62811782600",     # Income Realty HQ
    "627115556677",    # Income Realty HQ
    "6281378091771",   # Unity Property HQ
    "6285100001404",   # AA Indonesia HQ
    "6285121558551",   # RekanProperti HQ
    "6287812228443",   # Prestige Property HQ
    "62271734563",     # Point Property Solo HQ
    "6281802744646",   # Jogja Realty HQ
    "6282327376777",   # Jogja Realty HQ
    "6287834562789",   # Jogja Realty HQ
    "62818451088",     # LJH IMB HQ
    "62243584308",     # LJH IMB HQ
    "6281288690888",   # PropertyHub HQ
    "6282337883330",   # Phinisi Property HQ
    "628111822800",    # Interpro HQ
    "6282116162995",   # PrimePro HQ
    "6281386146199",   # AREBI DPP HQ
    "622125558686",    # AREBI DPP landline
    "6281280666861",   # RE/MAX HQ office
    "6281213077595",   # ERA Nusa Samarinda HQ
    "62217653888",     # ERA Graha HQ landline
    "6282221495331",   # ProAgent HQ
    "6281351918989",   # Mirailand HQ
    "6281210104537",   # Aset Property HQ/Admin
    "622287783232",    # StockRumah office landline
    "62817787111",     # Xavier Marks HQ
}


def _clean_digits(raw: str | None) -> str:
    d = re.sub(r"\D", "", str(raw or ""))
    if d.startswith("0062"):
        d = "62" + d[4:]
    elif d.startswith("620"):
        d = "62" + d[3:]
    elif d.startswith("0") and len(d) >= 9:
        d = "62" + d[1:]
    elif d.startswith("8") and 9 <= len(d) <= 13:
        d = "62" + d
    return d


def _normalize_remax_phone(raw: str | None, *, from_user_phone: bool = False) -> str:
    d = re.sub(r"\D", "", str(raw or ""))
    if from_user_phone:
        # RE/MAX Indonesia's legacy user.phone field prepends an extra '08' onto subscriber digits
        # (e.g. 62816988622 -> '08816988622', Smartfren 62882... -> '08882...', 0813... -> '080813...').
        if d.startswith("0808") and len(d) >= 12:
            d = d[2:]
        elif d.startswith("088") and len(d) >= 11:
            d = "62" + d[2:]
    return _clean_digits(d)


def _is_usable_agent_phone(raw: str | None) -> bool:
    d = _clean_digits(raw)
    if len(d) < 9 or len(d) > 15:
        return False
    if not d.startswith("62"):
        return False
    return d not in CORPORATE_HOTLINE_DIGITS


def _filter_links_against_hotlines(links: list[dict[str, str]]) -> list[dict[str, str]]:
    kept: list[dict[str, str]] = []
    for lk in links:
        u = str(lk.get("url") or "")
        if any(h in re.sub(r"\D", "", u) for h in CORPORATE_HOTLINE_DIGITS):
            continue
        kept.append(lk)
    return kept


def _scrub_hotlines_from_text(text: str) -> str:
    out = text or ""
    for h in CORPORATE_HOTLINE_DIGITS:
        local = "0" + h[2:] if h.startswith("62") else h
        out = re.sub(rf"\+?{re.escape(h)}|{re.escape(local)}", "", out)
    return out


async def fetch_agency_directory_posts(url: str, timeout_sec: float = 35.0) -> dict[str, Any]:
    """Read a public brokerage/agency directory HTML or JSON API page into standard observation dicts."""
    headers = {
        "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 Chrome/131.0.0.0 Safari/537.36",
        "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,application/json;q=0.8,*/*;q=0.7",
        "Accept-Language": "id-ID,id;q=0.9,en-US;q=0.8",
    }
    async with httpx.AsyncClient(timeout=timeout_sec, follow_redirects=True, headers=headers) as client:
        resp = await client.get(url)
        if resp.status_code == 404 and "arebihome.com" in url.lower():
            return {
                "url": str(resp.url),
                "title": "404",
                "messages": [],
                "discovered_groups": [],
            }
        resp.raise_for_status()
        body = resp.text
        final_url = str(resp.url)
        content_type = (resp.headers.get("content-type") or "").lower()

    if (
        "text/x-vcard" in content_type
        or (
            "xaviermarks.com" in urlparse(final_url).netloc.lower()
            and "/qr/getvcard" in urlparse(final_url).path.lower()
        )
    ):
        return parse_xaviermarks_vcard(body, final_url)
    if (
        "application/json" in content_type
        or urlparse(final_url).netloc.lower()
        in {
            "newapi.propnex.id",
            "api.myproindonesia.com",
            "apinew.mutualproperty.co.id",
            "adminera.eraindonesia.com",
            "connect.ljhrealty.com",
            "api-v2.remax.co.id",
        }
        or "/wp-json/wp/v2/agents" in urlparse(final_url).path.lower()
    ):
        return parse_agency_directory_json(body, final_url)
    return parse_agency_directory_html(body, final_url)


def _slugify(val: str, sep: str = "-") -> str:
    return re.sub(r"[^a-z0-9]+", sep, (val or "").strip().lower()).strip(sep)


def parse_agency_directory_json(raw_json: str, page_url: str) -> dict[str, Any]:
    """Parse verified public brokerage JSON API responses (e.g., PropNex Plus agent-search)."""
    data = json.loads(raw_json)
    host = urlparse(page_url).netloc.lower()
    messages: list[dict[str, Any]] = []

    if "propnex.id" in host:
        for item in data.get("data") or []:
            if not isinstance(item, dict):
                continue
            phone_raw = str(item.get("phone") or "").strip()
            if not _is_usable_agent_phone(phone_raw):
                continue
            actname = str(item.get("actname") or "").strip()
            bizname = str(item.get("bizname") or "").strip()
            name = actname or bizname
            if not name:
                continue
            branch = str(item.get("branch") or "").strip()
            address = str(item.get("address") or "").strip()
            email = str(item.get("email") or "").strip()
            title = str(item.get("active_title") or "Property Consultant").strip()
            listings_raw = item.get("active_listing")
            listing_count = int(listings_raw) if isinstance(listings_raw, (int, float)) or (isinstance(listings_raw, str) and listings_raw.isdigit()) else None
            aid = item.get("agent_hq_id") or item.get("agentid") or _slugify(name)
            branch_slug = _slugify(branch, sep="") or "indonesia"
            biz_slug = _slugify(bizname or name, sep="_") or str(aid)
            profile_url = f"https://propnexplus.com/{branch_slug}/{biz_slug}"
            clean_phone = _clean_digits(phone_raw)
            text = (
                f"Saya agen properti PropNex {branch} ({title}). "
                f"Dijual dan disewakan properti. Alamat: {address}. "
                f"Total Listing Aktif: {listing_count if listing_count is not None else 0}. "
                f"WA {clean_phone}" + (f" Email {email}" if email else "")
            )
            links = [{"text": "WhatsApp", "url": f"https://wa.me/{clean_phone}"}]
            if email:
                links.append({"text": email, "url": f"mailto:{email}"})
            messages.append(
                {
                    "author": name,
                    "author_platform_id": f"propnex:{aid}",
                    "profile_url": profile_url,
                    "post_url": profile_url,
                    "published_at_raw": "",
                    "text": text,
                    "links": links,
                    "declared_listing_count": listing_count,
                }
            )

    elif "myproindonesia.com" in host:
        for item in data.get("data") or []:
            if not isinstance(item, dict):
                continue
            phone_raw = str(item.get("phone") or "").strip()
            if not _is_usable_agent_phone(phone_raw):
                continue
            name = str(item.get("name") or "").strip()
            if not name:
                continue
            aid = item.get("id") or _slugify(name)
            branch = str(item.get("branch") or "").strip()
            email = str(item.get("email") or "").strip()
            pc = item.get("properties_count")
            listing_count = int(pc) if isinstance(pc, (int, float)) or (isinstance(pc, str) and pc.isdigit()) else None
            clean_phone = _clean_digits(phone_raw)
            profile_url = f"https://myproindonesia.com/cari-agent/detail/{aid}"
            text = (
                f"Saya agen properti MyPro Indonesia {branch}. Wilayah: {branch}. "
                f"Dijual dan disewakan properti. Total Listing: {listing_count if listing_count is not None else 0}. "
                f"WA {clean_phone}" + (f" Email {email}" if email else "")
            )
            links = [{"text": "WhatsApp", "url": f"https://wa.me/{clean_phone}"}]
            if email:
                links.append({"text": email, "url": f"mailto:{email}"})
            messages.append(
                {
                    "author": name,
                    "author_platform_id": f"mypro:{aid}",
                    "profile_url": profile_url,
                    "post_url": profile_url,
                    "published_at_raw": "",
                    "text": text,
                    "links": links,
                    "declared_listing_count": listing_count,
                }
            )

    elif "mutualproperty.co.id" in host:
        items = (data.get("results") or {}).get("data") if isinstance(data, dict) else []
        for item in items or []:
            if not isinstance(item, dict):
                continue
            phone_raw = str(item.get("phone") or "").strip()
            if not _is_usable_agent_phone(phone_raw):
                continue
            name = str(item.get("name") or "").strip()
            if not name:
                continue
            uname = str(item.get("username") or item.get("id") or _slugify(name)).strip()
            email = str(item.get("email") or "").strip()
            addr = str(item.get("address") or "").strip()
            tp = item.get("total_products")
            listing_count = int(tp) if isinstance(tp, (int, float)) or (isinstance(tp, str) and tp.isdigit()) else None
            clean_phone = _clean_digits(phone_raw)
            profile_url = f"https://mutualproperty.co.id/agen-properti/{uname}"
            text = (
                f"Saya agen properti Mutual Property. Alamat: {addr}. "
                f"Dijual dan disewakan properti. Total Listing: {listing_count if listing_count is not None else 0}. "
                f"WA {clean_phone}" + (f" Email {email}" if email else "")
            )
            links = [{"text": "WhatsApp", "url": f"https://wa.me/{clean_phone}"}]
            if email:
                links.append({"text": email, "url": f"mailto:{email}"})
            messages.append(
                {
                    "author": name,
                    "author_platform_id": f"mutual:{uname}",
                    "profile_url": profile_url,
                    "post_url": profile_url,
                    "published_at_raw": "",
                    "text": text,
                    "links": links,
                    "declared_listing_count": listing_count,
                }
            )

    elif "adminera.eraindonesia.com" in host:
        era_type = "mb" if "type=mb" in page_url.lower() else "ma"
        for item in data.get("data") or []:
            if not isinstance(item, dict):
                continue
            phone_raw = str(item.get("handphone") or "").strip()
            clean_phone = _clean_digits(phone_raw)
            if not clean_phone.startswith("628") or not _is_usable_agent_phone(clean_phone):
                continue
            name = str(item.get("owner_name") or "").strip()
            if not name or len(name) < 2:
                continue
            branch = str(item.get("title") or "ERA Indonesia").strip()
            if not branch.upper().startswith("ERA"):
                branch = f"ERA {branch}"
            city = str(item.get("city") or "").strip()
            prov = str(item.get("province") or "").strip()
            loc = " - ".join(x for x in [city, prov] if x) or "Indonesia"
            email = str(item.get("email") or "").strip()
            lc = item.get("listing_count")
            listing_count = int(lc) if isinstance(lc, (int, float)) or (isinstance(lc, str) and lc.isdigit()) else None
            uid = str(item.get("uuid") or item.get("id") or _slugify(name)).strip()
            profile_url = f"https://eraindonesia.com/search-office/{era_type}/{uid}"
            text = (
                f"Saya agen properti {branch}. Wilayah: {loc}. "
                f"Dijual dan disewakan properti. Total Listing: {listing_count if listing_count is not None else 0}. "
                f"WA {clean_phone}" + (f" Email {email}" if email else "")
            )
            links = [{"text": "WhatsApp", "url": f"https://wa.me/{clean_phone}"}]
            if email:
                links.append({"text": email, "url": f"mailto:{email}"})
            messages.append(
                {
                    "author": name,
                    "author_platform_id": f"era_id:{uid}",
                    "profile_url": profile_url,
                    "post_url": profile_url,
                    "published_at_raw": "",
                    "text": text,
                    "links": links,
                    "declared_listing_count": listing_count,
                }
            )

    elif "connect.ljhrealty.com" in host:
        extras = data.get("extras") if isinstance(data, dict) else []
        if not isinstance(extras, list):
            extras = []
        # Detect any shared office phone repeated > 5 times inside the same batch
        phone_freq: dict[str, int] = {}
        for item in extras:
            if not isinstance(item, dict):
                continue
            for k in ("phone_wa", "phone"):
                d = _clean_digits(item.get(k))
                if d.startswith("628"):
                    phone_freq[d] = phone_freq.get(d, 0) + 1
                    break
        for item in extras:
            if not isinstance(item, dict):
                continue
            name = str(item.get("name") or "").strip()
            if not name or len(name) < 2:
                continue
            raw_phones = [item.get("phone_wa"), item.get("phone")]
            clean_phone = ""
            for rp in raw_phones:
                d = _clean_digits(rp)
                if d.startswith("628") and _is_usable_agent_phone(d) and phone_freq.get(d, 0) <= 5:
                    clean_phone = d
                    break
            if not clean_phone:
                continue
            company = str(item.get("company") or "LJ Hooker").strip()
            company_alt = str(item.get("company_alt") or _slugify(company)).strip()
            username = str(item.get("username") or item.get("id") or _slugify(name)).strip()
            district = str(item.get("district") or "").strip()
            email = str(item.get("email") or "").strip()
            tl = item.get("total_listing")
            listing_count = int(tl) if isinstance(tl, (int, float)) or (isinstance(tl, str) and tl.isdigit()) else None
            profile_url = f"https://ljhrealty.com/id/office/{company_alt}/agent/{username}"
            text = (
                f"Saya agen properti LJ Hooker {company}. Wilayah: {district or company}. "
                f"Dijual dan disewakan properti. Total Listing: {listing_count if listing_count is not None else 0}. "
                f"WA {clean_phone}" + (f" Email {email}" if email else "")
            )
            links = [{"text": "WhatsApp", "url": f"https://wa.me/{clean_phone}"}]
            if email:
                links.append({"text": email, "url": f"mailto:{email}"})
            messages.append(
                {
                    "author": name,
                    "author_platform_id": f"ljhrealty:{username}",
                    "profile_url": profile_url,
                    "post_url": profile_url,
                    "published_at_raw": "",
                    "text": text,
                    "links": links,
                    "declared_listing_count": listing_count,
                }
            )

    elif "api-v2.remax.co.id" in host:
        # Strict public-business-field whitelist ONLY (never touch private fields like nik/birthdate/religion).
        payload = data.get("payload") if isinstance(data, dict) else None
        raw_items: list[dict[str, Any]] = []
        if isinstance(payload, list):
            raw_items = [x for x in payload if isinstance(x, dict)]
        elif isinstance(payload, dict):
            if isinstance(payload.get("results"), list):
                raw_items = [x for x in payload["results"] if isinstance(x, dict)]
            elif isinstance(payload.get("data"), list):
                raw_items = [x for x in payload["data"] if isinstance(x, dict)]
            elif isinstance(payload.get("rows"), list):
                raw_items = [x for x in payload["rows"] if isinstance(x, dict)]
            else:
                raw_items = [payload]
        elif isinstance(data, dict) and isinstance(data.get("data"), list):
            raw_items = [x for x in data["data"] if isinstance(x, dict)]

        for item in raw_items:
            user = item.get("user") if isinstance(item.get("user"), dict) else {}
            prof = item.get("profile") if isinstance(item.get("profile"), dict) else {}
            office = item.get("office") if isinstance(item.get("office"), dict) else {}
            name = str(user.get("name") or item.get("name") or "").strip()
            if not name or len(name) < 2:
                continue
            cand_phones = [
                (prof.get("firstPhoneNumber"), False),
                (prof.get("secondPhoneNumber"), False),
                (user.get("phone"), True),
            ]
            clean_phone = ""
            for rp, is_user_phone in cand_phones:
                d = _normalize_remax_phone(rp, from_user_phone=is_user_phone)
                if d.startswith("628") and _is_usable_agent_phone(d):
                    clean_phone = d
                    break
            if not clean_phone:
                continue
            email = str(prof.get("remaxEmail") or user.get("email") or "").strip()
            office_name = str(office.get("officeName") or item.get("officeName") or "RE/MAX Indonesia").strip()
            if "re/max" not in office_name.lower() and "remax" not in office_name.lower():
                office_name = f"RE/MAX {office_name}"
            subdomain = str(office.get("subdomain") or "").strip()
            slug = str(item.get("slug") or _slugify(name)).strip()
            eid = str(item.get("employeeId") or item.get("id") or slug).strip()
            profile_url = (
                f"https://{subdomain}.remax.co.id/agents/{slug}"
                if subdomain
                else f"https://www.remax.co.id/agents/{slug}"
            )
            city = str(user.get("city") or "").strip()
            prov = str(user.get("province") or "").strip()
            loc = " - ".join(x for x in [city, prov] if x) or "Indonesia"
            lp = item.get("listingPublishCount")
            listing_count = int(lp) if isinstance(lp, (int, float)) or (isinstance(lp, str) and lp.isdigit()) else None
            text = (
                f"Saya agen properti {office_name}. Wilayah: {loc}. "
                f"Dijual dan disewakan properti. "
                + (f"Total Listing: {listing_count}. " if listing_count is not None else "")
                + f"WA {clean_phone}"
                + (f" Email {email}" if email else "")
            )
            links = [{"text": "WhatsApp", "url": f"https://wa.me/{clean_phone}"}]
            if email:
                links.append({"text": email, "url": f"mailto:{email}"})
            messages.append(
                {
                    "author": name,
                    "author_platform_id": f"remax:{eid}",
                    "profile_url": profile_url,
                    "post_url": profile_url,
                    "published_at_raw": "",
                    "text": text,
                    "links": links,
                    "declared_listing_count": listing_count,
                }
            )

    elif isinstance(data, list) and "/wp-json/wp/v2/agents" in page_url.lower():
        brand_label = (
            "Income Realty" if "incomerealty.id" in host
            else "Prestige Property Bandung" if "prestigeproperty.id" in host
            else "LJ Hooker Semarang Imam Bonjol" if "ljhimb.com" in host
            else host
        )
        default_city = (
            "Bandung" if "prestigeproperty.id" in host
            else "Semarang" if "ljhimb.com" in host
            else "Palembang" if "incomerealty.id" in host
            else ""
        )
        for item in data:
            if not isinstance(item, dict):
                continue
            title_obj = item.get("title") or {}
            name = BeautifulSoup(str(title_obj.get("rendered") or ""), "html.parser").get_text(" ", strip=True)
            if not name:
                continue
            meta = item.get("agent_meta") or item.get("meta") or {}
            def _meta_first(k: str) -> str:
                v = meta.get(k)
                if isinstance(v, list):
                    return str(v[0] or "").strip() if v else ""
                return str(v or "").strip()

            raw_phones = [
                _meta_first("REAL_HOMES_whatsapp_number"),
                _meta_first("REAL_HOMES_mobile_number"),
                _meta_first("fave_agent_whatsapp"),
                _meta_first("fave_agent_mobile"),
            ]
            clean_phone = next((_clean_digits(rp) for rp in raw_phones if _is_usable_agent_phone(rp)), "")
            if not clean_phone:
                continue
            email = _meta_first("REAL_HOMES_agent_email") or _meta_first("fave_agent_email")
            addr = _meta_first("REAL_HOMES_address") or _meta_first("fave_agent_address") or default_city
            profile_url = str(item.get("link") or page_url).strip()
            aid = item.get("id") or _slugify(name)
            text = (
                f"Saya agen properti {brand_label}. Wilayah: {addr}. "
                f"Dijual dan disewakan properti. WA {clean_phone}" + (f" Email {email}" if email else "")
            )
            links = [{"text": "WhatsApp", "url": f"https://wa.me/{clean_phone}"}]
            if email:
                links.append({"text": email, "url": f"mailto:{email}"})
            messages.append(
                {
                    "author": name,
                    "author_platform_id": f"wpagent:{host}:{aid}",
                    "profile_url": profile_url,
                    "post_url": profile_url,
                    "published_at_raw": "",
                    "text": text,
                    "links": links,
                    "declared_listing_count": None,
                }
            )

    return {
        "url": page_url,
        "title": f"JSON Directory ({host})",
        "visible_article_count": len(messages),
        "messages": messages,
        "discovered_groups": [],
    }


def _parse_brighton_html(html: str, page_url: str) -> list[dict[str, Any]]:
    chunks = re.findall(r'self\.__next_f\.push\(\[1,"(.*?)"\]\)', html, re.S)
    if not chunks:
        return []
    joined = "".join(chunks).encode("utf-8").decode("unicode_escape", errors="ignore")
    dec = json.JSONDecoder()
    messages: list[dict[str, Any]] = []
    seen_ids: set[str] = set()
    pos = 0
    while True:
        idx = joined.find('"URLSegment":', pos)
        if idx == -1:
            break
        start = joined.rfind("{", max(0, idx - 450), idx)
        if start != -1:
            try:
                obj, end = dec.raw_decode(joined, start)
                if isinstance(obj, dict) and ("WAPhone" in obj or "Phone" in obj):
                    pos = end
                    aid = str(obj.get("ID") or obj.get("URLSegment") or "").strip()
                    if aid and aid in seen_ids:
                        continue
                    seen_ids.add(aid)

                    raw_phones = [obj.get("WAPhone"), obj.get("Phone"), obj.get("Telephone"), obj.get("WAPhone2")]
                    valid_phones: list[str] = []
                    for rp in raw_phones:
                        if _is_usable_agent_phone(rp):
                            cp = _clean_digits(rp)
                            if cp not in valid_phones:
                                valid_phones.append(cp)
                    if not valid_phones:
                        continue

                    name = str(obj.get("Name") or "").strip()
                    if not name:
                        continue
                    position = str(obj.get("Position") or "Property Advisor").strip()
                    profile_url = str(obj.get("Link") or "").strip()
                    if not profile_url and obj.get("URLSegment"):
                        profile_url = f"https://www.brighton.co.id/{obj['URLSegment']}"
                    office = obj.get("Office") if isinstance(obj.get("Office"), dict) else {}
                    office_name = str(office.get("Name") or "Brighton").strip()
                    loc = str(office.get("LocationAndProvince") or "").strip()
                    total_l = obj.get("TotalListing")
                    sell_l = obj.get("TotalSell") or 0
                    rent_l = obj.get("TotalRent") or 0
                    listing_count = int(total_l) if isinstance(total_l, (int, float)) else None

                    phone_str = " / ".join(valid_phones)
                    text = (
                        f"Saya agen properti {office_name} ({position}). "
                        f"Wilayah: {loc}. Dijual / disewakan properti. "
                        f"Total Listing: {listing_count if listing_count is not None else 0} ({sell_l} jual, {rent_l} sewa). "
                        f"WA {phone_str}"
                    )
                    links = [{"text": "WhatsApp", "url": f"https://wa.me/{p}"} for p in valid_phones]
                    messages.append(
                        {
                            "author": name,
                            "author_platform_id": f"brighton:{aid}",
                            "profile_url": profile_url or page_url,
                            "post_url": profile_url or f"{page_url}#brighton-{aid}",
                            "published_at_raw": "",
                            "text": text,
                            "links": links,
                            "declared_listing_count": listing_count,
                        }
                    )
                    continue
            except Exception:
                pass
        pos = idx + 12
    return messages


def _parse_asiaone_html(soup: BeautifulSoup, page_url: str) -> list[dict[str, Any]]:
    messages: list[dict[str, Any]] = []
    seen: set[str] = set()
    for a in soup.select('a[href^="/property-consultant/"]'):
        href = (a.get("href") or "").strip()
        if not href or "/top" in href or href in seen:
            continue
        seen.add(href)
        card = a.find_parent("div")
        while card and len(card.get_text(" ", strip=True)) < 45 and card.parent:
            card = card.parent
        if not card:
            continue
        raw_text = _scrub_hotlines_from_text(card.get_text("\n", strip=True))
        lines = [ln.strip() for ln in raw_text.splitlines() if ln.strip()]
        name = lines[0] if lines else ""
        if not name or name.lower() == "profil selengkapnya":
            continue
        m_sell = re.search(r"(\d+)\s*Properti\s*Jual", raw_text, re.I)
        m_rent = re.search(r"(\d+)\s*Properti\s*Sewa", raw_text, re.I)
        listing_count = None
        if m_sell or m_rent:
            listing_count = (int(m_sell.group(1)) if m_sell else 0) + (int(m_rent.group(1)) if m_rent else 0)
        profile_url = urljoin(page_url, href)
        slug = href.rstrip("/").split("/")[-1]
        text = (
            f"Saya agen properti Asia One Property. Dijual / disewakan properti.\n"
            f"{raw_text}"
        )
        messages.append(
            {
                "author": name,
                "author_platform_id": f"asiaone:{slug}",
                "profile_url": profile_url,
                "post_url": profile_url,
                "published_at_raw": "",
                "text": text[:4000],
                "links": [],
                "declared_listing_count": listing_count,
            }
        )
    return messages


def _parse_discovery_html(soup: BeautifulSoup, page_url: str) -> list[dict[str, Any]]:
    messages: list[dict[str, Any]] = []
    seen: set[str] = set()
    for a in soup.select("a.pop-up-form-call[data-phone]"):
        phone_raw = (a.get("data-phone") or "").strip()
        if not _is_usable_agent_phone(phone_raw):
            continue
        name = (a.get("data-name") or "").strip()
        branch = (a.get("data-branch") or "").strip()
        permalink = (a.get("data-permalink") or "").strip()
        mid = (a.get("data-marketing") or _slugify(name)).strip()
        if not name or mid in seen:
            continue
        seen.add(mid)
        clean_phone = _clean_digits(phone_raw)
        profile_url = urljoin(page_url, permalink) if permalink else page_url
        text = (
            f"Saya agen properti Discovery Property {branch}. "
            f"Dijual dan disewakan properti. WA {clean_phone}"
        )
        messages.append(
            {
                "author": name,
                "author_platform_id": f"discovery:{mid}",
                "profile_url": profile_url,
                "post_url": profile_url,
                "published_at_raw": "",
                "text": text,
                "links": [{"text": "WhatsApp", "url": f"https://wa.me/{clean_phone}"}],
                "declared_listing_count": None,
            }
        )
    return messages


def _parse_winston_html(soup: BeautifulSoup, page_url: str) -> list[dict[str, Any]]:
    messages: list[dict[str, Any]] = []
    for idx, card in enumerate(soup.select(".agent_card"), start=1):
        name_el = card.select_one(".nama_agent")
        phone_el = card.select_one(".nomor_agent")
        office_el = card.select_one(".kantor_agent")
        link_el = card.select_one("a[href]")
        name = name_el.get_text(" ", strip=True) if name_el else ""
        phone_raw = phone_el.get_text(" ", strip=True) if phone_el else ""
        office = office_el.get_text(" ", strip=True) if office_el else "Winston"
        if not name or not _is_usable_agent_phone(phone_raw):
            continue
        clean_phone = _clean_digits(phone_raw)
        profile_url = urljoin(page_url, link_el.get("href", "")) if link_el and link_el.get("href") else page_url
        slug = _slugify(profile_url.rstrip("/").split("/")[-1] or name) or f"w{idx}"
        text = (
            f"Saya agen properti {office}. Dijual dan disewakan properti. WA {clean_phone}"
        )
        messages.append(
            {
                "author": name,
                "author_platform_id": f"winston:{slug}",
                "profile_url": profile_url,
                "post_url": profile_url,
                "published_at_raw": "",
                "text": text,
                "links": [{"text": "WhatsApp", "url": f"https://wa.me/{clean_phone}"}],
                "declared_listing_count": None,
            }
        )
    return messages


def _parse_9properti_html(soup: BeautifulSoup, page_url: str) -> list[dict[str, Any]]:
    messages: list[dict[str, Any]] = []
    for idx, card in enumerate(soup.select(".agents-grid"), start=1):
        name_el = card.select_one(".fr-can-name a, h4 a, h3 a, h5 a")
        name = name_el.get_text(" ", strip=True) if name_el else ""
        if not name:
            continue
        raw_text = _scrub_hotlines_from_text(card.get_text("\n", strip=True))
        links = _filter_links_against_hotlines(
            [{"text": a.get_text(" ", strip=True), "url": urljoin(page_url, a.get("href", ""))} for a in card.select("a[href]") if a.get("href")]
        )
        profile_url = urljoin(page_url, name_el.get("href", "")) if name_el and name_el.get("href") else page_url
        m_prop = re.search(r"(\d+)\s*(?:properties|properti|listing)", raw_text, re.I)
        listing_count = int(m_prop.group(1)) if m_prop else None
        slug = _slugify(profile_url.rstrip("/").split("/")[-1] or name) or f"9p{idx}"
        text = f"Saya agen properti 9Pro. Dijual dan disewakan properti.\n{raw_text}"
        messages.append(
            {
                "author": name,
                "author_platform_id": f"9properti:{slug}",
                "profile_url": profile_url,
                "post_url": profile_url,
                "published_at_raw": "",
                "text": text[:4000],
                "links": links[:12],
                "declared_listing_count": listing_count,
            }
        )
    return messages


def _parse_9pro_html(soup: BeautifulSoup, page_url: str) -> list[dict[str, Any]]:
    messages: list[dict[str, Any]] = []
    for idx, card in enumerate(soup.select(".media"), start=1):
        link_el = card.select_one('a[href*="/agent/"]')
        name_el = card.select_one("h2, h3, h4, h5, .agent-name") or link_el
        name = name_el.get_text(" ", strip=True) if name_el else ""
        if not name:
            continue
        raw_text = _scrub_hotlines_from_text(card.get_text("\n", strip=True))
        links = _filter_links_against_hotlines(
            [{"text": a.get_text(" ", strip=True), "url": urljoin(page_url, a.get("href", ""))} for a in card.select("a[href]") if a.get("href")]
        )
        profile_url = urljoin(page_url, link_el.get("href", "")) if link_el and link_el.get("href") else page_url
        slug = _slugify(profile_url.rstrip("/").split("/")[-1] or name) or f"9pro{idx}"
        text = f"Saya agen properti 9Pro. Dijual dan disewakan properti.\n{raw_text}"
        messages.append(
            {
                "author": name,
                "author_platform_id": f"9pro:{slug}",
                "profile_url": profile_url,
                "post_url": profile_url,
                "published_at_raw": "",
                "text": text[:4000],
                "links": links[:12],
                "declared_listing_count": None,
            }
        )
    return messages


def _parse_galaxy_profile_html(soup: BeautifulSoup, page_url: str) -> list[dict[str, Any]]:
    h1 = soup.select_one("h1")
    name = h1.get_text(" ", strip=True) if h1 else ""
    if not name:
        return []
    # Strip global header/footer before extracting contact links
    for tag in soup.select("header, footer, nav"):
        tag.decompose()
    raw_text = _scrub_hotlines_from_text(soup.get_text("\n", strip=True))
    links = _filter_links_against_hotlines(
        [
            {"text": a.get_text(" ", strip=True), "url": urljoin(page_url, a.get("href", ""))}
            for a in soup.select('a[href^="tel:"], a[href*="wa.me"], a[href*="whatsapp.com"], a[href^="mailto:"]')
            if a.get("href")
        ]
    )
    m_lst = re.search(r"(\d+)\s*Listing", raw_text, re.I)
    listing_count = int(m_lst.group(1)) if m_lst else None
    slug = page_url.rstrip("/").split("/")[-1]
    text = f"Saya agen properti Galaxy Property. Dijual dan disewakan properti.\n{raw_text[:3000]}"
    return [
        {
            "author": name,
            "author_platform_id": f"galaxy:{slug}",
            "profile_url": page_url,
            "post_url": page_url,
            "published_at_raw": "",
            "text": text,
            "links": links[:10],
            "declared_listing_count": listing_count,
        }
    ]


def _parse_harcourts_profile_html(soup: BeautifulSoup, page_url: str) -> list[dict[str, Any]]:
    for tag in soup.select("header, footer, nav"):
        tag.decompose()
    h1 = soup.select_one("h1, h2")
    name = h1.get_text(" ", strip=True) if h1 else ""
    if not name:
        return []
    raw_text = _scrub_hotlines_from_text(soup.get_text("\n", strip=True))
    links = _filter_links_against_hotlines(
        [
            {"text": a.get_text(" ", strip=True), "url": urljoin(page_url, a.get("href", ""))}
            for a in soup.select('a[href^="tel:"], a[href*="wa.me"], a[href*="whatsapp.com"], a[href^="mailto:"]')
            if a.get("href")
        ]
    )
    m_lst = re.search(r"Total\s*(\d+)", raw_text, re.I)
    listing_count = int(m_lst.group(1)) if m_lst else None
    slug = page_url.rstrip("/").split("/")[-1]
    text = f"Saya agen properti Harcourts Indonesia. Dijual dan disewakan properti.\n{raw_text[:3000]}"
    return [
        {
            "author": name,
            "author_platform_id": f"harcourts:{slug}",
            "profile_url": page_url,
            "post_url": page_url,
            "published_at_raw": "",
            "text": text,
            "links": links[:10],
            "declared_listing_count": listing_count,
        }
    ]


def _parse_gadingpro_profile_html(soup: BeautifulSoup, page_url: str) -> list[dict[str, Any]]:
    for tag in soup.select("header, footer, nav"):
        tag.decompose()
    h1 = soup.select_one("h1, h2")
    name = h1.get_text(" ", strip=True) if h1 else ""
    if not name:
        return []
    raw_text = _scrub_hotlines_from_text(soup.get_text("\n", strip=True))
    links = _filter_links_against_hotlines(
        [
            {"text": a.get_text(" ", strip=True), "url": urljoin(page_url, a.get("href", ""))}
            for a in soup.select('a[href^="tel:"], a[href*="wa.me"], a[href*="whatsapp.com"], a[href^="mailto:"]')
            if a.get("href")
        ]
    )
    m_lst = re.search(r"(\d+)\s*listing", raw_text, re.I)
    listing_count = int(m_lst.group(1)) if m_lst else None
    slug = page_url.rstrip("/").split("/")[-1]
    text = f"Saya agen properti GadingPro Surabaya. Wilayah: Surabaya. Dijual dan disewakan properti.\n{raw_text[:2500]}"
    return [
        {
            "author": name,
            "author_platform_id": f"gadingpro_sby:{slug}",
            "profile_url": page_url,
            "post_url": page_url,
            "published_at_raw": "",
            "text": text,
            "links": links[:10],
            "declared_listing_count": listing_count,
        }
    ]


def _parse_groperti_profile_html(html: str, soup: BeautifulSoup, page_url: str) -> list[dict[str, Any]]:
    chunks = re.findall(r'self\.__next_f\.push\(\[1,"(.*?)"\]\)', html, re.S)
    joined = "".join(chunks).encode("utf-8").decode("unicode_escape", errors="ignore") if chunks else html
    m_ph = re.search(r'"phone_number"\s*:\s*"([^"]+)"', joined)
    phone_raw = m_ph.group(1) if m_ph else ""
    if not _is_usable_agent_phone(phone_raw):
        return []
    clean_phone = _clean_digits(phone_raw)
    m_name = re.search(r'"display_name"\s*:\s*"([^"]+)"', joined)
    h1 = soup.select_one("h1")
    name = (m_name.group(1).strip() if m_name else "") or (h1.get_text(" ", strip=True) if h1 else "")
    if not name:
        return []
    m_ag = re.search(r'"agency_name"\s*:\s*"([^"]+)"', joined)
    m_city = re.search(r'"city"\s*:\s*"([^"]+)"', joined)
    m_prov = re.search(r'"province"\s*:\s*"([^"]+)"', joined)
    m_lst = re.search(r'"total_listings"\s*:\s*(\d+)', joined)
    ag_name = m_ag.group(1).strip() if m_ag else "Groperti"
    loc = " - ".join(x for x in [m_city.group(1).strip() if m_city else "", m_prov.group(1).strip() if m_prov else ""] if x)
    listing_count = int(m_lst.group(1)) if m_lst else None
    slug = page_url.rstrip("/").split("/")[-1]
    text = (
        f"Saya agen properti {ag_name} (Groperti). Wilayah: {loc or 'Indonesia'}. "
        f"Dijual dan disewakan properti. Total Listing: {listing_count if listing_count is not None else 0}. WA {clean_phone}"
    )
    return [
        {
            "author": name,
            "author_platform_id": f"groperti:{slug}",
            "profile_url": page_url,
            "post_url": page_url,
            "published_at_raw": "",
            "text": text,
            "links": [{"text": "WhatsApp", "url": f"https://wa.me/{clean_phone}"}],
            "declared_listing_count": listing_count,
        }
    ]


def _parse_dbrei_profile_html(soup: BeautifulSoup, page_url: str) -> list[dict[str, Any]]:
    title = soup.title.get_text(" ", strip=True) if soup.title else ""
    for tag in soup.select("header, footer, nav"):
        tag.decompose()
    name = ""
    if " - " in title:
        name = title.split(" - ", 1)[0].strip()
    if not name:
        h1 = soup.select_one("h1, h2, h3, h5")
        name = h1.get_text(" ", strip=True) if h1 else ""
    if not name:
        return []
    raw_text = _scrub_hotlines_from_text(title + "\n" + soup.get_text("\n", strip=True))
    links = _filter_links_against_hotlines(
        [
            {"text": a.get_text(" ", strip=True), "url": urljoin(page_url, a.get("href", ""))}
            for a in soup.select('a[href^="tel:"], a[href*="wa.me"], a[href*="whatsapp.com"], a[href^="mailto:"]')
            if a.get("href")
        ]
    )
    slug = page_url.rstrip("/").split("/")[-1]
    text = f"Saya agen properti DB Real Estate Indonesia. Dijual dan disewakan properti.\n{raw_text[:2500]}"
    return [
        {
            "author": name,
            "author_platform_id": f"dbrei:{slug}",
            "profile_url": page_url,
            "post_url": page_url,
            "published_at_raw": "",
            "text": text,
            "links": links[:10],
            "declared_listing_count": None,
        }
    ]


def _parse_properthy_profile_html(soup: BeautifulSoup, page_url: str) -> list[dict[str, Any]]:
    for tag in soup.select("header, footer, nav"):
        tag.decompose()
    name_el = soup.select_one("h2.pr-profile-name, h1")
    name = name_el.get_text(" ", strip=True) if name_el else ""
    if not name:
        return []
    ag_el = soup.select_one("p.pr-agency")
    ag_branch = ag_el.get_text(" ", strip=True) if ag_el else "Properthy"
    raw_text = _scrub_hotlines_from_text(soup.get_text("\n", strip=True))
    m_lst = re.search(r"Iklan\s+Properti\s*\((\d+)\)", raw_text, re.I)
    listing_count = int(m_lst.group(1)) if m_lst else None
    links = _filter_links_against_hotlines(
        [
            {"text": a.get_text(" ", strip=True), "url": urljoin(page_url, a.get("href", ""))}
            for a in soup.select('a[href^="tel:"], a[href*="wa.me"], a[href*="whatsapp.com"], a[href^="mailto:"]')
            if a.get("href")
        ]
    )
    slug = page_url.rstrip("/").split("/")[-1]
    text = f"Saya agen properti Properthy ({ag_branch}). Dijual dan disewakan properti.\n{raw_text[:2500]}"
    return [
        {
            "author": name,
            "author_platform_id": f"properthy:{slug}",
            "profile_url": page_url,
            "post_url": page_url,
            "published_at_raw": "",
            "text": text,
            "links": links[:10],
            "declared_listing_count": listing_count,
        }
    ]


def _parse_masuksini_profile_html(soup: BeautifulSoup, page_url: str) -> list[dict[str, Any]]:
    for tag in soup.select("header, footer, nav"):
        tag.decompose()
    h1 = soup.select_one("h1.h4, h1")
    name = h1.get_text(" ", strip=True) if h1 else ""
    tel_el = soup.select_one("#telpon_penjual")
    phone_raw = tel_el.get_text(" ", strip=True) if tel_el else ""
    office_el = soup.select_one('a[href^="/kantor/"]')
    office = office_el.get_text(" ", strip=True) if office_el else "Masuksini"
    raw_text = _scrub_hotlines_from_text(soup.get_text("\n", strip=True))
    links = _filter_links_against_hotlines(
        [
            {"text": a.get_text(" ", strip=True), "url": urljoin(page_url, a.get("href", ""))}
            for a in soup.select('a[href^="tel:"], a[href*="wa.me"], a[href*="whatsapp.com"]')
            if a.get("href")
        ]
    )
    if _is_usable_agent_phone(phone_raw):
        cp = _clean_digits(phone_raw)
        links.insert(0, {"text": "WhatsApp", "url": f"https://wa.me/{cp}"})
    if not name:
        return []
    slug = page_url.rstrip("/").split("/")[-1]
    text = f"Saya agen properti Masuksini ({office}). Dijual dan disewakan properti. {phone_raw}\n{raw_text[:2200]}"
    return [
        {
            "author": name,
            "author_platform_id": f"masuksini:{slug}",
            "profile_url": page_url,
            "post_url": page_url,
            "published_at_raw": "",
            "text": text,
            "links": links[:10],
            "declared_listing_count": None,
        }
    ]


def _parse_petarumah_profile_html(soup: BeautifulSoup, page_url: str) -> list[dict[str, Any]]:
    script = soup.select_one("script#__NEXT_DATA__")
    if not script or not script.string:
        return []
    try:
        data = json.loads(script.string)
        da = ((data.get("props") or {}).get("pageProps") or {}).get("dataAgent") or {}
    except Exception:
        return []
    name = str(da.get("name") or "").strip()
    phone_raw = str(da.get("phone") or "").strip()
    if not name or not _is_usable_agent_phone(phone_raw):
        return []
    clean_phone = _clean_digits(phone_raw)
    pap = da.get("papCount")
    listing_count = int(pap) if isinstance(pap, (int, float)) else None
    aid = da.get("id") or page_url.rstrip("/").split("/")[-1]
    text = (
        f"Saya agen properti Petarumah. Wilayah: Medan. Dijual dan disewakan properti. "
        f"Total Listing: {listing_count if listing_count is not None else 0}. WA {clean_phone}"
    )
    return [
        {
            "author": name,
            "author_platform_id": f"petarumah:{aid}",
            "profile_url": page_url,
            "post_url": page_url,
            "published_at_raw": "",
            "text": text,
            "links": [{"text": "WhatsApp", "url": f"https://wa.me/{clean_phone}"}],
            "declared_listing_count": listing_count,
        }
    ]


def _parse_arebi_profile_html(soup: BeautifulSoup, page_url: str) -> list[dict[str, Any]]:
    for tag in soup.select("header, footer, nav"):
        tag.decompose()
    h1 = soup.select_one("h1.text-3xl, h1")
    name = h1.get_text(" ", strip=True) if h1 else ""
    if not name or len(name) < 2:
        return []
    canon_el = soup.select_one('link[rel="canonical"]')
    profile_url = (canon_el.get("href") or page_url).strip() if canon_el else page_url
    raw_text = _scrub_hotlines_from_text(soup.get_text("\n", strip=True))
    m_lst = re.search(r"Semua\s+Properti\s*\((\d+)\)|Tayang[^\d]{0,20}(\d+)\s*Unit", raw_text, re.I)
    listing_count = int(m_lst.group(1) or m_lst.group(2)) if m_lst else None
    raw_links = []
    for a in soup.select('a[href^="tel:"], a[href*="wa.me"], a[href*="whatsapp.com"]'):
        href = (a.get("href") or "").strip()
        m_wa = re.search(r"(?:wa\.me/|whatsapp\.com/send\?[^#]*phone=|tel:)(\+?[\d\s-]+)", href, re.I)
        if m_wa:
            d = _clean_digits(m_wa.group(1))
            if d.startswith("628") and _is_usable_agent_phone(d):
                raw_links.append({"text": "WhatsApp", "url": f"https://wa.me/{d}"})
    links = _filter_links_against_hotlines(raw_links)
    if not links:
        return []
    slug = profile_url.rstrip("/").split("/")[-1]
    text = f"Saya agen properti terdaftar AREBI. Dijual dan disewakan properti.\n{raw_text[:2500]}"
    return [
        {
            "author": name,
            "author_platform_id": f"arebi:{slug}",
            "profile_url": profile_url,
            "post_url": profile_url,
            "published_at_raw": "",
            "text": text,
            "links": links[:8],
            "declared_listing_count": listing_count,
        }
    ]


def _parse_sekai_html(soup: BeautifulSoup, page_url: str) -> list[dict[str, Any]]:
    messages: list[dict[str, Any]] = []
    for idx, card in enumerate(soup.select(".marketing-card"), 1):
        name_el = card.select_one("h2, h3, h4")
        img = card.select_one("img[alt]")
        name = (name_el.get_text(" ", strip=True) if name_el else "") or (img.get("alt") or "").strip()
        if not name or len(name) < 2:
            continue
        links = []
        seen_d: set[str] = set()
        for a in card.select('a[href^="tel:"], a[href*="wa.me"]'):
            m = re.search(r"(?:wa\.me/|tel:)(\+?[\d\s-]+)", a.get("href") or "", re.I)
            if not m:
                continue
            d = _clean_digits(m.group(1))
            if d.startswith("628") and _is_usable_agent_phone(d) and d not in seen_d:
                seen_d.add(d)
                links.append({"text": "WhatsApp", "url": f"https://wa.me/{d}"})
        if not links:
            continue
        prof_el = card.select_one('a[href*="/property?email="]')
        profile_url = urljoin(page_url, prof_el.get("href")) if prof_el and prof_el.get("href") else page_url
        text = f"Saya agen properti Sekai Property Pekanbaru. Wilayah: Pekanbaru. Dijual dan disewakan properti. WA {links[0]['url'].split('/')[-1]}"
        messages.append(
            {
                "author": name,
                "author_platform_id": f"sekai:{_slugify(name)}-{idx}",
                "profile_url": profile_url,
                "post_url": profile_url,
                "published_at_raw": "",
                "text": text,
                "links": links[:4],
                "declared_listing_count": None,
            }
        )
    return messages


def _parse_erasky_html(soup: BeautifulSoup, page_url: str) -> list[dict[str, Any]]:
    messages: list[dict[str, Any]] = []
    for idx, card in enumerate(soup.select("#liagen .jet-listing-grid__item"), 1):
        raw_text = _scrub_hotlines_from_text(card.get_text("\n", strip=True))
        lines = [ln.strip() for ln in raw_text.splitlines() if ln.strip()]
        name = lines[0] if lines else ""
        if not name or len(name) < 2:
            continue
        links = []
        for a in card.select('a[href*="wa.me"], a[href^="tel:"]'):
            m = re.search(r"(?:wa\.me/|tel:)(\+?[\d]+)", a.get("href") or "", re.I)
            if m:
                d = _clean_digits(m.group(1))
                if d.startswith("628") and _is_usable_agent_phone(d):
                    links.append({"text": "WhatsApp", "url": f"https://wa.me/{d}"})
        if not links:
            continue
        prof_el = card.select_one('a[href*="erasky.id/"]')
        profile_url = prof_el.get("href") if prof_el and prof_el.get("href") else page_url
        m_sell = re.search(r"(\d+)\s*Listing\s*Jual", raw_text, re.I)
        m_rent = re.search(r"(\d+)\s*Listing\s*Sewa", raw_text, re.I)
        listing_count = ((int(m_sell.group(1)) if m_sell else 0) + (int(m_rent.group(1)) if m_rent else 0)) if (m_sell or m_rent) else None
        text = f"Saya agen properti ERA Sky Bekasi. Wilayah: Bekasi. Dijual dan disewakan properti. WA {links[0]['url'].split('/')[-1]}"
        messages.append(
            {
                "author": name,
                "author_platform_id": f"erasky:{_slugify(name)}-{idx}",
                "profile_url": profile_url,
                "post_url": profile_url,
                "published_at_raw": "",
                "text": text,
                "links": links[:4],
                "declared_listing_count": listing_count,
            }
        )
    return messages


def _parse_eragraha_html(soup: BeautifulSoup, page_url: str) -> list[dict[str, Any]]:
    messages: list[dict[str, Any]] = []
    seen_phones: set[str] = set()
    for idx, a in enumerate(soup.select('a[href^="tel:"], a[href*="wa.me"], a[href*="whatsapp.com"]'), 1):
        m = re.search(r"(?:wa\.me/|phone=|tel:)(\+?[\d\s-]+)", a.get("href") or "", re.I)
        if not m:
            continue
        d = _clean_digits(m.group(1))
        if not d.startswith("628") or not _is_usable_agent_phone(d) or d in seen_phones:
            continue
        card = a.find_parent(class_=re.compile(r"elementor-(?:inner-)?column|e-con-child|elementor-widget-wrap"))
        name = ""
        if card:
            for el in card.select("h2, h3, h4, h5, .elementor-heading-title, .elementor-image-box-title, figcaption, strong"):
                cand = el.get_text(" ", strip=True)
                if cand and len(cand) >= 2 and cand.lower() not in {"our team", "contact us", "era graha", "member broker", "team leader", "marketing associate"}:
                    name = cand
                    break
            if not name:
                img = card.select_one("img[alt]")
                if img and (img.get("alt") or "").strip():
                    name = (img.get("alt") or "").strip()
        if not name or len(name) < 2:
            continue
        seen_phones.add(d)
        text = f"Saya agen properti ERA Graha Jakarta Selatan BSD. Wilayah: Jakarta Selatan, BSD. Dijual dan disewakan properti. WA {d}"
        messages.append(
            {
                "author": name,
                "author_platform_id": f"eragraha:{_slugify(name)}-{idx}",
                "profile_url": page_url,
                "post_url": f"{page_url}#{_slugify(name)}",
                "published_at_raw": "",
                "text": text,
                "links": [{"text": "WhatsApp", "url": f"https://wa.me/{d}"}],
                "declared_listing_count": None,
            }
        )
    return messages


def _parse_mirailand_profile_html(soup: BeautifulSoup, page_url: str) -> list[dict[str, Any]]:
    for tag in soup.select("header, footer, nav"):
        tag.decompose()
    h1 = soup.select_one("h1.text-2xl, h1")
    name = h1.get_text(" ", strip=True) if h1 else ""
    if not name or len(name) < 2:
        return []
    links = []
    for a in soup.select('a[href*="wa.me"], a[href^="tel:"]'):
        m = re.search(r"(?:wa\.me/|tel:)(\+?[\d\s-]+)", a.get("href") or "", re.I)
        if m:
            d = _clean_digits(m.group(1))
            if d.startswith("628") and _is_usable_agent_phone(d):
                links.append({"text": "WhatsApp", "url": f"https://wa.me/{d}"})
    if not links:
        return []
    slug = page_url.rstrip("/").split("/")[-1]
    text = f"Saya agen properti Mirailand Semarang. Wilayah: Semarang. Dijual dan disewakan properti. WA {links[0]['url'].split('/')[-1]}"
    return [
        {
            "author": name,
            "author_platform_id": f"mirailand:{slug}",
            "profile_url": page_url,
            "post_url": page_url,
            "published_at_raw": "",
            "text": text,
            "links": links[:4],
            "declared_listing_count": None,
        }
    ]


def _parse_rekanproperti_html(soup: BeautifulSoup, page_url: str) -> list[dict[str, Any]]:
    for sc in soup.select('script[type="application/ld+json"]'):
        try:
            obj = json.loads(sc.string or "")
        except Exception:
            continue
        items = obj if isinstance(obj, list) else [obj]
        for it in items:
            if not isinstance(it, dict):
                continue
            phone_raw = str(it.get("telephone") or "").strip()
            name = str(it.get("name") or "").strip()
            if not name or not _is_usable_agent_phone(phone_raw):
                continue
            clean_phone = _clean_digits(phone_raw)
            parent = it.get("parentOrganization") if isinstance(it.get("parentOrganization"), dict) else {}
            agency = str(parent.get("name") or "Rekan Properti").strip()
            slug = _slugify(urlparse(page_url).path.strip("/") or urlparse(page_url).netloc)
            text = f"Saya agen properti {agency} (Rekan Properti). Dijual dan disewakan properti. WA {clean_phone}"
            return [
                {
                    "author": name,
                    "author_platform_id": f"rekanproperti:{slug}",
                    "profile_url": page_url,
                    "post_url": page_url,
                    "published_at_raw": "",
                    "text": text,
                    "links": [{"text": "WhatsApp", "url": f"https://wa.me/{clean_phone}"}],
                    "declared_listing_count": None,
                }
            ]
    return []


def _parse_generic_profile_or_cards(soup: BeautifulSoup, page_url: str, brand: str, default_area: str = "") -> list[dict[str, Any]]:
    for tag in soup.select("header, footer, nav"):
        tag.decompose()
    # Try known multi-card containers first (quantum, rumahcari, unity, aaindonesia, pointpropertysolo, propertyhub, jogjarealty, phinisi, kamirealty, interpro)
    cards = soup.select(
        ".agent-grid, .agent-card, .agent-card-simple, .agent-item-inner, "
        ".profile-detail-block, .agent-list-wrap, .profile-description, "
        "article.mh-agent, div.grid > div.bg-white"
    )
    if not cards and len(soup.select("article")) >= 2:
        cards = soup.select("article")
    messages: list[dict[str, Any]] = []
    if cards:
        seen_keys: set[str] = set()
        for idx, card in enumerate(cards, 1):
            name_el = card.select_one("h1, h2, h3, h4, h5, .agent-name, .agent-right h4, .agent-title a")
            name = name_el.get_text(" ", strip=True) if name_el else ""
            raw_text = _scrub_hotlines_from_text(card.get_text("\n", strip=True))
            raw_links = []
            for a in card.select("a[href]"):
                href = (a.get("href") or "").strip()
                if not href:
                    continue
                # Normalize wa.me/08... and 6208... typos in hrefs so contact extractor catches them reliably
                m_wa = re.search(r"(?:wa\.me/|whatsapp\.com/send\?[^#]*phone=)(\+?[\d]+)", href, re.I)
                if m_wa:
                    cleaned = _clean_digits(m_wa.group(1))
                    if _is_usable_agent_phone(cleaned):
                        raw_links.append({"text": "WhatsApp", "url": f"https://wa.me/{cleaned}"})
                        continue
                raw_links.append({"text": a.get_text(" ", strip=True), "url": urljoin(page_url, href)})
            links = _filter_links_against_hotlines(raw_links)
            prof_el = card.select_one('a[href*="/agent"], a[href*="/agen"], a[href*="agent_detail"]')
            profile_url = urljoin(page_url, prof_el.get("href", "")) if prof_el and prof_el.get("href") else page_url
            if not name and prof_el:
                name = prof_el.get("title") or prof_el.get("aria-label") or prof_el.get_text(" ", strip=True)
            name = re.sub(r"^Profil\s+", "", name, flags=re.I).strip()
            if not name or len(name) < 2:
                continue
            dedup_key = f"{name.lower()}|{profile_url}"
            if dedup_key in seen_keys:
                continue
            seen_keys.add(dedup_key)
            m_lst = re.search(r"(\d+)\s*(?:listing|properti|properties)", raw_text, re.I)
            listing_count = int(m_lst.group(1)) if m_lst else None
            slug = _slugify(profile_url.rstrip("/").split("/")[-1] or name) or f"c{idx}"
            text = f"Saya agen properti {brand}. Wilayah: {default_area or 'Indonesia'}. Dijual dan disewakan properti.\n{raw_text[:2000]}"
            messages.append(
                {
                    "author": name,
                    "author_platform_id": f"dir:{urlparse(page_url).netloc}:{slug}",
                    "profile_url": profile_url,
                    "post_url": profile_url,
                    "published_at_raw": "",
                    "text": text,
                    "links": links[:12],
                    "declared_listing_count": listing_count,
                }
            )
        return messages

    # Single-profile fallback (eastons, mansionpro, adsproperti, etc.)
    h1 = soup.select_one("h1, h2")
    name = h1.get_text(" ", strip=True) if h1 else ""
    name = re.sub(r"^Halo,?\s*saya\s+", "", name, flags=re.I)
    name = re.sub(r"[!\u2728\U0001F300-\U0001FAFF]+", "", name).strip()
    if not name:
        return []
    raw_text = _scrub_hotlines_from_text(soup.get_text("\n", strip=True))
    raw_links = []
    for a in soup.select('a[href^="tel:"], a[href*="wa.me"], a[href*="whatsapp.com"], a[href^="mailto:"]'):
        href = (a.get("href") or "").strip()
        if not href:
            continue
        m_wa = re.search(r"(?:wa\.me/|whatsapp\.com/send\?[^#]*phone=)(\+?[\d]+)", href, re.I)
        if m_wa:
            cleaned = _clean_digits(m_wa.group(1))
            if _is_usable_agent_phone(cleaned):
                raw_links.append({"text": "WhatsApp", "url": f"https://wa.me/{cleaned}"})
                continue
        raw_links.append({"text": a.get_text(" ", strip=True), "url": urljoin(page_url, href)})
    links = _filter_links_against_hotlines(raw_links)
    slug = page_url.rstrip("/").split("/")[-1]
    text = f"Saya agen properti {brand}. Wilayah: {default_area or 'Indonesia'}. Dijual dan disewakan properti.\n{raw_text[:2500]}"
    return [
        {
            "author": name,
            "author_platform_id": f"prof:{urlparse(page_url).netloc}:{slug}",
            "profile_url": page_url,
            "post_url": page_url,
            "published_at_raw": "",
            "text": text,
            "links": links[:10],
            "declared_listing_count": None,
        }
    ]


def _parse_raywhite_office_html(soup: BeautifulSoup, page_url: str) -> list[dict[str, Any]]:
    """Parse all Marketing Executive cards from a public Ray White Indonesia office page (/office/<id>/...)."""
    title_raw = soup.title.get_text(" ", strip=True) if soup.title else ""
    h1 = soup.select_one("h1")
    office_name = (h1.get_text(" ", strip=True) if h1 else "") or title_raw
    office_name = re.sub(r"\s*[-|]\s*Ray White Indonesia.*$", "", office_name, flags=re.I).strip() or "Ray White Indonesia"

    messages: list[dict[str, Any]] = []
    seen_ids: set[str] = set()
    for card in soup.select(".card"):
        a_title = card.select_one("h5.card-title a[href*='/agent/']") or card.select_one("a[href*='/agent/']")
        if not a_title:
            continue
        name = re.sub(r"\s+", " ", a_title.get_text(" ", strip=True)).strip()
        if not name or name in {"-", "--"} or len(name) < 2:
            continue
        href = (a_title.get("href") or "").strip()
        profile_url = urljoin(page_url, href)
        m_id = re.search(r"/agent/(\d+)", profile_url)
        agent_id = m_id.group(1) if m_id else _slugify(name)
        if agent_id in seen_ids:
            continue

        # Extract individual mobile phone from card tel:/wa.me links (skip HQ & non-mobile office landlines)
        cleaned_phone = ""
        for a_tel in card.select("a[href^='tel:'], a[href*='wa.me'], a[href*='whatsapp.com']"):
            th = (a_tel.get("href") or "").strip()
            m_wa = re.search(r"(?:wa\.me/|phone=)(\+?[\d]+)", th, re.I)
            raw_p = m_wa.group(1) if m_wa else th.replace("tel:", "")
            cand = _clean_digits(raw_p)
            if cand.startswith("628") and _is_usable_agent_phone(cand):
                cleaned_phone = cand
                break
        if not cleaned_phone:
            continue

        seen_ids.add(agent_id)
        branch_el = card.select_one("a[href*='/office/']")
        branch = re.sub(r"\s+", " ", branch_el.get_text(" ", strip=True)).strip() if branch_el else office_name
        if not branch:
            branch = office_name

        email = ""
        a_mail = card.select_one("a[href^='mailto:']")
        if a_mail:
            em = (a_mail.get("href") or "").replace("mailto:", "").split("?")[0].strip()
            if em and "@" in em and "corporate.rwi@raywhite.co.id" not in em.lower():
                email = em

        links = [{"text": "WhatsApp", "url": f"https://wa.me/{cleaned_phone}"}]
        if email:
            links.append({"text": "Email", "url": f"mailto:{email}"})

        text_parts = [
            f"Saya agen properti Ray White ({branch}).",
            f"Kantor: {branch}.",
            "Dijual dan disewakan properti rumah, tanah, apartemen, ruko, komersial.",
            f"WA: {cleaned_phone}",
        ]
        if email:
            text_parts.append(f"Email: {email}")

        messages.append(
            {
                "author": name,
                "author_platform_id": f"raywhite:{agent_id}",
                "profile_url": profile_url,
                "post_url": profile_url,
                "published_at_raw": "",
                "text": " ".join(text_parts),
                "links": links,
                "declared_listing_count": None,
            }
        )
    return messages


def parse_xaviermarks_directory_html(html: str, page_url: str) -> dict[str, dict[str, Any]]:
    """Parse Xavier Marks /agent/?page=N directory cards into slug -> {name, branch, declared_listing_count, profile_url}."""
    soup = BeautifulSoup(html, "html.parser")
    out: dict[str, dict[str, Any]] = {}
    for card in soup.select(".agent-card-content"):
        a_el = card.select_one("h3.agent-name a[href], a[href]")
        if not a_el:
            continue
        profile_url = urljoin(page_url, (a_el.get("href") or "").strip())
        slug = urlparse(profile_url).path.strip("/").lower()
        if not slug or "/" in slug:
            continue
        name = re.sub(r"\s+", " ", a_el.get_text(" ", strip=True)).strip()
        comp_el = card.select_one(".agent-company")
        branch = re.sub(r"\s+", " ", comp_el.get_text(" ", strip=True)).strip() if comp_el else "Xavier Marks Indonesia"
        cnt_el = card.select_one(".agent-listing-count")
        cnt_digits = re.sub(r"\D", "", cnt_el.get_text(strip=True)) if cnt_el else ""
        listing_count = int(cnt_digits) if cnt_digits else None
        out[slug] = {
            "name": name,
            "branch": branch or "Xavier Marks Indonesia",
            "declared_listing_count": listing_count,
            "profile_url": profile_url,
        }
    return out


def parse_xaviermarks_vcard(
    raw_text: str,
    page_url: str,
    dir_meta: dict[str, dict[str, Any]] | None = None,
) -> dict[str, Any]:
    """Parse a public Xavier Marks /qr/getvcard?id=<N> vCard response into standard message dicts."""
    text = raw_text or ""
    if "BEGIN:VCARD" not in text[:120]:
        return {
            "url": page_url,
            "title": "Xavier Marks empty vCard",
            "visible_article_count": 0,
            "messages": [],
            "discovered_groups": [],
        }

    block = text.split("END:VCARD", 1)[0]
    fields: dict[str, str] = {}
    for line in block.splitlines():
        if ":" not in line:
            continue
        k, v = line.split(":", 1)
        key = k.split(";", 1)[0].strip().upper()
        if key not in fields and v.strip():
            fields[key] = v.strip()

    def _unescape(val: str) -> str:
        return val.replace(r"\,", ",").replace(r"\:", ":").replace(r"\;", ";").strip()

    fn_raw = _unescape(fields.get("FN", ""))
    name = re.sub(r"^XM[\s\-]+", "", fn_raw, flags=re.I).strip()
    if not name and fields.get("N"):
        n_first = _unescape(fields["N"].split(";", 1)[0])
        name = re.sub(r"^XM[\s\-]+", "", n_first, flags=re.I).strip()
    name = re.sub(r"\s+", " ", name).strip()

    tel_raw = _unescape(fields.get("TEL", ""))
    cleaned_phone = _clean_digits(tel_raw)
    if not name or len(name) < 2 or not cleaned_phone.startswith("628") or not _is_usable_agent_phone(cleaned_phone):
        return {
            "url": page_url,
            "title": name or "Xavier Marks",
            "visible_article_count": 0,
            "messages": [],
            "discovered_groups": [],
        }

    email = _unescape(fields.get("EMAIL", ""))
    if "@" not in email or email.lower() in {"office@xaviermarks.com", "info@xaviermarks.com"}:
        email = ""

    prof_raw = _unescape(fields.get("URL", ""))
    profile_url = prof_raw if prof_raw.startswith("http") else page_url
    slug = urlparse(profile_url).path.strip("/").lower()
    meta = (dir_meta or {}).get(slug, {})
    branch = str(meta.get("branch") or "Xavier Marks Indonesia").strip()
    if not branch.lower().startswith("xavier marks"):
        branch = f"Xavier Marks {branch}".strip()
    listing_count = meta.get("declared_listing_count")

    m_vid = re.search(r"[?&]id=(\d+)", page_url)
    agent_key = m_vid.group(1) if m_vid else (slug or _slugify(name))

    links = [{"text": "WhatsApp", "url": f"https://wa.me/{cleaned_phone}"}]
    if email:
        links.append({"text": "Email", "url": f"mailto:{email}"})

    text_parts = [
        f"Saya agen properti Xavier Marks ({branch}).",
        f"Kantor: {branch}.",
        "Dijual dan disewakan properti rumah, tanah, apartemen, ruko, komersial.",
        f"WA: {cleaned_phone}",
    ]
    if email:
        text_parts.append(f"Email: {email}")
    if listing_count is not None:
        text_parts.append(f"Total Listing: {listing_count} properti.")

    msg = {
        "author": name,
        "author_platform_id": f"xaviermarks:{agent_key}",
        "profile_url": profile_url,
        "post_url": profile_url,
        "published_at_raw": "",
        "text": " ".join(text_parts),
        "links": links,
        "declared_listing_count": listing_count,
    }
    return {
        "url": page_url,
        "title": f"{name} - {branch}",
        "visible_article_count": 1,
        "messages": [msg],
        "discovered_groups": [],
    }


def parse_agency_directory_html(html: str, page_url: str) -> dict[str, Any]:
    """Deterministically parse public agency/agent directory HTML (site-specific + generic fallback)."""
    host = urlparse(page_url).netloc.lower()
    path = urlparse(page_url).path.lower()
    soup = BeautifulSoup(html, "html.parser")
    title = soup.title.get_text(" ", strip=True) if soup.title else ""

    messages: list[dict[str, Any]] = []
    if "brighton.co.id" in host:
        messages = _parse_brighton_html(html, page_url)
    elif "asiaone.co.id" in host:
        messages = _parse_asiaone_html(soup, page_url)
    elif "discoveryproperty.id" in host:
        messages = _parse_discovery_html(soup, page_url)
    elif "winstonindonesia.com" in host:
        messages = _parse_winston_html(soup, page_url)
    elif "9properti.co.id" in host:
        messages = _parse_9properti_html(soup, page_url)
    elif "9pro.co.id" in host:
        messages = _parse_9pro_html(soup, page_url)
    elif "galaxyproperty.co.id" in host and "/property-consultant/" in path:
        messages = _parse_galaxy_profile_html(soup, page_url)
    elif "harcourts.co.id" in host and "/agent/" in path:
        messages = _parse_harcourts_profile_html(soup, page_url)
    elif "gadingprosurabaya.com" in host and "/agents/" in path:
        messages = _parse_gadingpro_profile_html(soup, page_url)
    elif "groperti.com" in host and "/agen/" in path:
        messages = _parse_groperti_profile_html(html, soup, page_url)
    elif "dbrei.id" in host and path not in {"/", "/agent-list"}:
        messages = _parse_dbrei_profile_html(soup, page_url)
    elif "properthy.com" in host and "/agent/" in path:
        messages = _parse_properthy_profile_html(soup, page_url)
    elif "masuksini.com" in host and "/detail-agents/" in path:
        messages = _parse_masuksini_profile_html(soup, page_url)
    elif "petarumah.com" in host and "/agent/" in path:
        messages = _parse_petarumah_profile_html(soup, page_url)
    elif "eastons.co.id" in host and "/agent/" in path:
        messages = _parse_generic_profile_or_cards(soup, page_url, "Eastons")
    elif "mansionpro.id" in host and "/agents/" in path:
        messages = _parse_generic_profile_or_cards(soup, page_url, "MansionPro", "Surabaya")
    elif "quantumproperty.co.id" in host:
        messages = _parse_generic_profile_or_cards(soup, page_url, "Quantum Property")
    elif "pointpropertysolo.id" in host:
        messages = _parse_generic_profile_or_cards(soup, page_url, "Point Property", "Solo")
    elif "propertyhub.id" in host:
        messages = _parse_generic_profile_or_cards(soup, page_url, "PropertyHub", "BSD")
    elif "jogjarealty.com" in host:
        messages = _parse_generic_profile_or_cards(soup, page_url, "Jogja Realty", "Yogyakarta")
    elif "unityproperty.co.id" in host:
        messages = _parse_generic_profile_or_cards(soup, page_url, "Unity Property")
    elif "aaindonesia.co.id" in host:
        messages = _parse_generic_profile_or_cards(soup, page_url, "AA Indonesia", "Surabaya")
    elif "phinisiproperty.com" in host:
        messages = _parse_generic_profile_or_cards(soup, page_url, "Phinisi Property", "Makassar")
    elif "kamirealty.co.id" in host:
        messages = _parse_generic_profile_or_cards(soup, page_url, "KamiRealty")
    elif "interpro.id" in host:
        messages = _parse_generic_profile_or_cards(soup, page_url, "Interpro Properti", "Jakarta Barat")
    elif "adsproperti.com" in host and "/agent/" in path:
        messages = _parse_generic_profile_or_cards(soup, page_url, "AdsProperti")
    elif "rekanproperti.id" in host:
        messages = _parse_rekanproperti_html(soup, page_url)
    elif "rumahcari.com" in host:
        messages = _parse_generic_profile_or_cards(soup, page_url, "RumahCari")
    elif "arebihome.com" in host and "/agents/" in path:
        messages = _parse_arebi_profile_html(soup, page_url)
    elif "sekaiproperty.id" in host:
        messages = _parse_sekai_html(soup, page_url)
    elif "erasky.id" in host:
        messages = _parse_erasky_html(soup, page_url)
    elif "eragraha.com" in host:
        messages = _parse_eragraha_html(soup, page_url)
    elif "stockrumah.com" in host:
        messages = _parse_generic_profile_or_cards(soup, page_url, "StockRumah")
    elif "proagent.id" in host:
        messages = _parse_generic_profile_or_cards(soup, page_url, "ProAgent", "Bogor")
    elif "asetproperty.co.id" in host:
        messages = _parse_generic_profile_or_cards(soup, page_url, "Aset Property", "Pontianak")
    elif "eranusasamarinda.com" in host:
        messages = _parse_generic_profile_or_cards(soup, page_url, "ERA Nusa", "Samarinda")
    elif "mirailand.id" in host and "/agents/" in path:
        messages = _parse_mirailand_profile_html(soup, page_url)
    elif "raywhite.co.id" in host and "/office/" in path:
        messages = _parse_raywhite_office_html(soup, page_url)
    elif "xaviermarks.com" in host and "/qr/getvcard" in path:
        return parse_xaviermarks_vcard(html, page_url)
    else:
        cards = soup.select(".agent-card, .listing-card, article, [data-agent-card]")
        if cards:
            for idx, card in enumerate(cards, start=1):
                text = _scrub_hotlines_from_text(card.get_text("\n", strip=True))
                if len(text) < 15:
                    continue
                name_el = card.select_one("[data-field='agent'], .agent-name, h2, h3")
                author = name_el.get_text(" ", strip=True) if name_el else ""
                links = _filter_links_against_hotlines(
                    [
                        {"text": a.get_text(" ", strip=True), "url": urljoin(page_url, a.get("href", ""))}
                        for a in card.select("a[href]")
                        if a.get("href")
                    ]
                )
                card_id = card.get("data-agent-id") or card.get("id") or f"card-{idx}"
                messages.append(
                    {
                        "author": author,
                        "author_platform_id": f"web_agent:{card_id}",
                        "profile_url": links[0]["url"] if links else page_url,
                        "post_url": f"{page_url}#{card_id}",
                        "published_at_raw": "",
                        "text": text[:8000],
                        "links": links[:15],
                        "declared_listing_count": None,
                    }
                )
        else:
            full_text = _scrub_hotlines_from_text(soup.get_text("\n", strip=True))
            links = _filter_links_against_hotlines(
                [
                    {"text": a.get_text(" ", strip=True), "url": urljoin(page_url, a.get("href", ""))}
                    for a in soup.select("a[href]")
                    if a.get("href")
                ]
            )
            if len(full_text) >= 15:
                messages.append(
                    {
                        "author": title,
                        "author_platform_id": "",
                        "profile_url": page_url,
                        "post_url": page_url,
                        "published_at_raw": "",
                        "text": full_text[:12000],
                        "links": links[:25],
                        "declared_listing_count": None,
                    }
                )

    return {
        "url": page_url,
        "title": title,
        "visible_article_count": len(messages),
        "messages": messages,
        "discovered_groups": [],
    }
