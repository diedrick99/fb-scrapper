from __future__ import annotations

import asyncio
import random
from typing import Any

from playwright.async_api import Page

ADAPTER_VERSION = "fb_dom_v2"
FACEBOOK_ALLOWED_DOMAINS = ("facebook.com", "fb.com")


async def expand_visible_posts(page: Page) -> int:
    """Expand 'See more' / 'Lihat selengkapnya' buttons safely without blind coordinate clicks."""
    return int(
        await page.evaluate(
            """() => {
                const labels = ['see more', 'lihat selengkapnya', 'lihat lainnya'];
                const btns = Array.from(document.querySelectorAll('div[role="button"], span[role="button"]'))
                    .filter(el => {
                        const rect = el.getBoundingClientRect();
                        if (!rect.width || !rect.height) return false;
                        const txt = (el.innerText || '').trim().toLowerCase();
                        return labels.some(lbl => txt === lbl || txt.startsWith(lbl));
                    });
                let clicked = 0;
                for (const b of btns.slice(-15)) {
                    try { b.click(); clicked += 1; } catch (e) {}
                }
                return clicked;
            }"""
        )
    )


async def read_facebook_snapshot(page: Page) -> dict[str, Any]:
    """Read visible Facebook posts covering story_message, ad-preview, and comet-preview DOM variants."""
    return await page.evaluate(
        """() => {
            const main = document.querySelector('[role="main"]') || document.body;
            const clean = v => String(v || '').replace(/\\u034f/g, '').replace(/(?:Facebook\\s*){2,}/g, '').trim();
            const isHidden = el => !el || !el.getClientRects().length || Boolean(el.closest('[aria-hidden="true"]'));
            const linksOf = root => Array.from(root.querySelectorAll('a[href]')).map(a => ({
                text: clean(a.innerText).slice(0, 160),
                url: a.href || '',
                ariaLabel: clean(a.getAttribute('aria-label') || '')
            }));

            const messageSelector = [
                '[data-ad-preview="message"]',
                '[data-ad-comet-preview="message"]',
                '[data-ad-rendering-role="story_message"]'
            ].join(', ');

            const articles = Array.from(main.querySelectorAll('div[role="article"], div[data-pagelet^="FeedUnit"]'))
                .filter(el => !isHidden(el) && !el.closest('form') && !el.closest('ul[role="list"]'));

            const messageNodes = Array.from(main.querySelectorAll(messageSelector)).filter(el => !isHidden(el));
            const seenContainers = new Set();
            const messages = [];

            const extractFromContainer = (container, explicitMsgEl) => {
                if (!container || seenContainers.has(container)) return;
                seenContainers.add(container);

                let text = explicitMsgEl ? clean(explicitMsgEl.innerText) : '';
                if (!text) {
                    const fallbackDivs = Array.from(container.querySelectorAll('div[dir="auto"]'))
                        .filter(d => !isHidden(d) && !d.closest('form') && !d.closest('ul') && !d.closest('div[role="toolbar"]'));
                    text = fallbackDivs.map(d => clean(d.innerText)).filter(t => t.length >= 15).join('\\n');
                }
                if (!text || text.length < 15) return;

                const links = linksOf(container);
                const isGroupRoot = url => /^https:\\/\\/(?:www\\.)?facebook\\.com\\/groups\\/[^/]+\\/?(?:\\?|$)/.test(url || '');
                const isNoiseAuthorText = txt => !txt
                    || /^\\d{1,2}:\\d{2}(?:\\s*\\/\\s*\\d{1,2}:\\d{2})?$/.test(txt)
                    || /^\\d+\\s*(?:s|m|h|d|w|detik|menit|jam|hari|minggu|rb|k)$/i.test(txt)
                    || /^(?:see more|lihat selengkapnya|follow|ikuti|join|gabung|facebook|like|suka|comment|komentar|share|bagikan|send|kirim|reels?|videos?)$/i.test(txt);
                const profileNameLinks = Array.from(container.querySelectorAll('[data-ad-rendering-role="profile_name"] a[href], h2 a[href], h3 a[href], h4 a[href], [role="heading"] a[href]'))
                    .filter(a => !isNoiseAuthorText(clean(a.innerText)) && !isGroupRoot(a.href) && !/\\/(?:posts|permalink|videos|watch|reel|photo|search|hashtag)\\//.test(a.href || ''));
                const authorLinks = links.filter(a =>
                    !isNoiseAuthorText(a.text) &&
                    /^https:\\/\\/(www\\.)?facebook\\.com\\//.test(a.url) &&
                    !/\\/(?:search|hashtag|stories|photo|watch|reel|videos|posts|permalink|pages|commerce)\\//.test(a.url) &&
                    !isGroupRoot(a.url)
                );

                const profileNameFallback = container.querySelector('[data-ad-rendering-role="profile_name"] strong, [data-ad-rendering-role="profile_name"] span');
                const fallbackAuthorText = profileNameFallback ? clean(profileNameFallback.innerText) : '';
                const author = (profileNameLinks[0] && clean(profileNameLinks[0].innerText))
                    || (authorLinks[0] && authorLinks[0].text)
                    || (!isNoiseAuthorText(fallbackAuthorText) ? fallbackAuthorText : '')
                    || '';
                const profileLink = (profileNameLinks[0] ? { text: clean(profileNameLinks[0].innerText), url: profileNameLinks[0].href || '' } : null)
                    || authorLinks.find(a => a.text === author)
                    || authorLinks[0]
                    || null;

                let authorPlatformId = '';
                if (profileLink && profileLink.url) {
                    try {
                        const pu = new URL(profileLink.url);
                        const idParam = pu.searchParams.get('id');
                        const userMatch = pu.pathname.match(/\\/user\\/(\\d+)/);
                        if (idParam) authorPlatformId = 'id:' + idParam;
                        else if (userMatch) authorPlatformId = 'user:' + userMatch[1];
                        else authorPlatformId = 'path:' + pu.pathname.replace(/\\/+$/, '');
                    } catch (e) {}
                }

                const permalink = links.find(a =>
                    (/\\/posts\\/[^/?]+|\\/permalink\\/[^/?]+|story_fbid=/.test(a.url)) &&
                    !a.url.includes('comment_id=') &&
                    !/\\/search\\//.test(a.url)
                );

                let publishedRaw = '';
                if (permalink) {
                    publishedRaw = permalink.ariaLabel || permalink.text || '';
                }
                if (!publishedRaw) {
                    const abbr = container.querySelector('abbr[title], span[id] a[role="link"] span');
                    if (abbr) publishedRaw = clean(abbr.getAttribute('title') || abbr.innerText || '');
                }

                messages.push({
                    author,
                    author_platform_id: authorPlatformId,
                    profile_url: profileLink ? profileLink.url : '',
                    post_url: permalink ? permalink.url : (profileLink ? profileLink.url : location.href),
                    published_at_raw: publishedRaw.slice(0, 80),
                    text: text.slice(0, 12000),
                    links: links.slice(0, 25)
                });
            };

            for (const msgEl of messageNodes) {
                let container = msgEl;
                for (let i = 0; i < 16 && container.parentElement && container.parentElement !== main; i++) {
                    const parent = container.parentElement;
                    if (parent.querySelectorAll(messageSelector).length > 2) break;
                    container = parent;
                    if (
                        container.getAttribute('role') === 'article' ||
                        container.querySelector('[data-ad-rendering-role="profile_name"], h2, h3, [role="heading"]')
                    ) break;
                }
                extractFromContainer(container, msgEl);
            }

            if (messages.length === 0) {
                for (const art of articles) {
                    extractFromContainer(art, null);
                }
            }

            const discoveredGroups = [];
            const seenGroups = new Set();
            for (const a of linksOf(main)) {
                try {
                    const u = new URL(a.url);
                    if (/^\\/groups\\/[^/]+\\/?$/.test(u.pathname) && a.text.length > 3 && a.text.length < 100) {
                        const cleanG = u.origin + u.pathname.replace(/\\/+$/, '');
                        if (!seenGroups.has(cleanG)) {
                            seenGroups.add(cleanG);
                            discoveredGroups.push({ title: a.text, url: cleanG });
                        }
                    }
                } catch (e) {}
            }

            const profileLines = messages.length === 0
                ? clean(main.innerText).split('\\n')
                    .filter(ln => /propert|\\bagen\\b|consultant|broker|real estate|whatsapp|\\bwa\\b|(?:\\+?62|0)8[\\d .()-]{7,}/i.test(ln))
                    .slice(0, 60)
                    .join('\\n')
                : '';

            return {
                url: location.href,
                title: document.title || '',
                heading_preview: clean(main.innerText).slice(0, 1500),
                visible_article_count: articles.length,
                message_node_count: messageNodes.length,
                messages,
                discovered_groups: discoveredGroups.slice(0, 40),
                profile_text: profileLines.slice(0, 8000)
            };
        }"""
    )


async def gentle_scroll(page: Page, delay_min: float, delay_max: float) -> None:
    await page.evaluate("window.scrollBy(0, Math.floor(window.innerHeight * 2.4))")
    await page.keyboard.press("PageDown")
    await asyncio.sleep(random.uniform(delay_min, delay_max))
