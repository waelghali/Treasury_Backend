# app/services/weekly_bulletin_service.py
"""
Weekly Automated Executive Bulletin Service.

Delivers a <=5-minute, visually adaptive, self-evolving executive briefing to
opted-in Corporate Admins at zero external API cost (Vertex AI only):
  - Internal Week-in-Review & Action Radar (via PlatformActivityService)
  - 7-Day FX & CBE Policy Rate Deltas (via CurrencyExchangeRate + LiveMarketService)
  - Free Central Bank & Macro RSS News (CBE + Fed + ECB + BoE + MarketWatch)
  - Vertex AI Narrative + Gap-Advisor ("evolution_suggestions")
  - Rotating institutional palettes, dynamic section ordering, and 1-click feedback
"""

import asyncio
import hashlib
import hmac
import json
import logging
import re
import xml.etree.ElementTree as ET
from datetime import date, datetime, timedelta, timezone
from typing import Any, Dict, List, Optional, Tuple

import requests
from bs4 import BeautifulSoup
from sqlalchemy import desc, func
from sqlalchemy.orm import Session

from app.constants import ApprovalRequestStatusEnum
from app.core.routing import get_frontend_base_url
from app.core.security import SECRET_KEY
from app.models.models import (
    ApprovalRequest,
    CBEInterestRateHistory,
    Currency,
    CurrencyExchangeRate,
    Customer,
    GlobalConfiguration,
    SystemNotification,
    User,
)
from app.models.models_bulletin import (
    MarketNewsItem,
    WeeklyBulletinDirective,
    WeeklyBulletinSnapshot,
    WeeklyBulletinSubscription,
)
from app.models.models_issuance import AdminChangeRequest
from app.services.live_market_service import LiveMarketService
from app.services.platform_activity_service import PlatformActivityService

logger = logging.getLogger(__name__)

# Free diverse RSS feeds across Egypt/MENA, global business, trade/commodities, tech/AI, and central banks
# (100% zero cost, no API keys required)
FREE_RSS_FEEDS: List[Dict[str, str]] = [
    {
        "source": "Egypt & MENA Business",
        "category": "egypt_mena",
        "url": "https://feeds.bbci.co.uk/news/world/middle_east/rss.xml",
    },
    {
        "source": "BBC Business",
        "category": "global_business",
        "url": "https://feeds.bbci.co.uk/news/business/rss.xml",
    },
    {
        "source": "Trade & Commodities",
        "category": "trade_commodities",
        "url": "https://news.google.com/rss/search?q=oil+prices+OR+gold+prices+OR+Suez+Canal+OR+supply+chain&hl=en&gl=US&ceid=US:en",
    },
    {
        "source": "BBC Technology & AI",
        "category": "tech_fintech",
        "url": "https://feeds.bbci.co.uk/news/technology/rss.xml",
    },
    {
        "source": "Federal Reserve",
        "category": "central_bank",
        "url": "https://www.federalreserve.gov/feeds/press_all.xml",
    },
    {
        "source": "European Central Bank",
        "category": "central_bank",
        "url": "https://www.ecb.europa.eu/rss/press.html",
    },
    {
        "source": "Bank of England",
        "category": "central_bank",
        "url": "https://www.bankofengland.co.uk/rss/news",
    },
]

# 4-week rotating editorial lens so every issue feels fresh beyond FX & interest rates
EDITORIAL_LENSES: List[Dict[str, str]] = [
    {
        "key": "egypt_mena_pulse",
        "label": "Egypt & MENA Business Pulse",
        "focus": "Spotlight local business, investment, trade, and regulatory moves affecting companies operating in Egypt and MENA.",
    },
    {
        "key": "trade_commodities",
        "label": "Global Trade & Supply Chains",
        "focus": "Spotlight oil, gold, shipping routes (incl. Suez Canal), tariffs, and commodity shifts that impact corporate costs.",
    },
    {
        "key": "fintech_ai_ops",
        "label": "Tech, AI & Modern Finance",
        "focus": "Spotlight AI adoption, cybersecurity, payment modernization, and practical operational shifts for finance teams.",
    },
    {
        "key": "markets_policy",
        "label": "Markets, FX & Policy Watch",
        "focus": "Spotlight currency trends, sovereign yields, and central bank policy shifts shaping corporate funding and hedging.",
    },
]

# 4-week rotating institutional palettes (consistent brand frame, fresh weekly accent)
BULLETIN_THEMES: Dict[str, Dict[str, str]] = {
    "navy_slate": {
        "name": "Executive Navy",
        "header_bg": "#0f172a",
        "accent": "#38bdf8",
        "accent_dark": "#1e40af",
        "pill_bg": "#e0f2fe",
        "pill_text": "#0369a1",
        "spotlight_border": "#0284c7",
    },
    "charcoal_emerald": {
        "name": "Treasury Emerald",
        "header_bg": "#111827",
        "accent": "#34d399",
        "accent_dark": "#065f46",
        "pill_bg": "#d1fae5",
        "pill_text": "#065f46",
        "spotlight_border": "#059669",
    },
    "indigo_amber": {
        "name": "Sovereign Indigo",
        "header_bg": "#1e1b4b",
        "accent": "#fbbf24",
        "accent_dark": "#4338ca",
        "pill_bg": "#fef3c7",
        "pill_text": "#92400e",
        "spotlight_border": "#d97706",
    },
    "obsidian_cyan": {
        "name": "Modern Obsidian",
        "header_bg": "#09090b",
        "accent": "#22d3ee",
        "accent_dark": "#0e7490",
        "pill_bg": "#cffafe",
        "pill_text": "#155e75",
        "spotlight_border": "#0891b2",
    },
}
THEME_KEYS = list(BULLETIN_THEMES.keys())


# ──────────────────────────────────────────────────────────────────────────────
# Signed Token Helpers (for 1-click email feedback & unsubscribe)
# ──────────────────────────────────────────────────────────────────────────────

def sign_bulletin_action(subscription_id: int, action: str, snapshot_id: Optional[int] = None) -> str:
    payload = f"{subscription_id}:{action}:{snapshot_id or 0}"
    sig = hmac.new(SECRET_KEY.encode("utf-8"), payload.encode("utf-8"), hashlib.sha256).hexdigest()[:24]
    return f"{payload}:{sig}"


def verify_bulletin_action(token: str) -> Optional[Tuple[int, str, int]]:
    try:
        parts = token.split(":")
        if len(parts) != 4:
            return None
        sub_id_s, action, snap_id_s, sig = parts
        payload = f"{sub_id_s}:{action}:{snap_id_s}"
        expected = hmac.new(SECRET_KEY.encode("utf-8"), payload.encode("utf-8"), hashlib.sha256).hexdigest()[:24]
        if not hmac.compare_digest(sig, expected):
            return None
        return int(sub_id_s), action, int(snap_id_s)
    except Exception:
        return None


# ──────────────────────────────────────────────────────────────────────────────
# 1. Free Market & Central Bank News Sync
# ──────────────────────────────────────────────────────────────────────────────

def _clean_html_text(raw: Optional[str], max_len: int = 280) -> str:
    if not raw:
        return ""
    txt = BeautifulSoup(raw, "html.parser").get_text(" ", strip=True)
    txt = re.sub(r"\s+", " ", txt).strip()
    if len(txt) > max_len:
        return txt[: max_len - 1].rstrip() + "…"
    return txt


async def sync_free_market_news(db: Session) -> Dict[str, int]:
    """
    Populates MarketNewsItem from:
      1) Existing CBE news in SystemNotification (notification_type='cbe')
      2) Free official Central Bank & Macro RSS feeds
    Runs at zero API cost.
    """
    inserted = 0
    seen_urls = {r[0] for r in db.query(MarketNewsItem.url).all() if r[0]}

    # 1. Pull recent CBE news already scraped by run_hourly_cbe_news_sync
    try:
        since_dt = datetime.now(timezone.utc) - timedelta(days=14)
        cbe_notifs = (
            db.query(SystemNotification)
            .filter(
                SystemNotification.notification_type == "cbe",
                SystemNotification.is_deleted == False,
                SystemNotification.created_at >= since_dt,
            )
            .order_by(desc(SystemNotification.created_at))
            .limit(10)
            .all()
        )
        for n in cbe_notifs:
            if not n.link or not n.content:
                continue
            url_key = n.link[:1000]
            if url_key not in seen_urls:
                seen_urls.add(url_key)
                db.add(
                    MarketNewsItem(
                        source="Central Bank of Egypt (CBE)",
                        category="cbe",
                        title=n.content[:500],
                        url=url_key,
                        summary=None,
                        published_at=n.created_at,
                    )
                )
                inserted += 1
    except Exception as e:
        logger.warning(f"Bulletin CBE notification sync skipped: {e}")

    # 2. Fetch free RSS feeds concurrently
    headers = {"User-Agent": "GrowTreasuryBulletin/1.0 (RSS Reader)"}

    async def _fetch_feed(feed: Dict[str, str]) -> List[Dict[str, Any]]:
        items: List[Dict[str, Any]] = []
        try:
            resp = await asyncio.to_thread(requests.get, feed["url"], headers=headers, timeout=8)
            if resp.status_code != 200:
                return items
            root = ET.fromstring(resp.content)
            # Support RSS 2.0 (<item>) and Atom (<entry>)
            entries = root.findall(".//item")[:5]
            if not entries:
                entries = root.findall(".//{http://www.w3.org/2005/Atom}entry")[:5]

            for entry in entries:
                title_el = entry.find("title")
                if title_el is None:
                    title_el = entry.find("{http://www.w3.org/2005/Atom}title")
                link_el = entry.find("link")
                if link_el is None:
                    link_el = entry.find("{http://www.w3.org/2005/Atom}link")
                desc_el = entry.find("description")
                if desc_el is None:
                    desc_el = entry.find("{http://www.w3.org/2005/Atom}summary")
                if desc_el is None:
                    desc_el = entry.find("{http://www.w3.org/2005/Atom}content")
                title = _clean_html_text(title_el.text if title_el is not None else "", 480)
                link = ""
                if link_el is not None:
                    link = (link_el.get("href") or link_el.text or "").strip()
                summary = _clean_html_text(desc_el.text if desc_el is not None else "", 280)
                if title and link:
                    items.append(
                        {
                            "source": feed["source"],
                            "category": feed["category"],
                            "title": title,
                            "url": link[:1000],
                            "summary": summary or None,
                        }
                    )
        except Exception as exc:
            logger.debug(f"RSS fetch failed for {feed['source']}: {exc}")
        return items

    feed_results = await asyncio.gather(*[_fetch_feed(f) for f in FREE_RSS_FEEDS])
    for batch in feed_results:
        for item in batch:
            url_key = item["url"][:1000]
            if url_key not in seen_urls:
                seen_urls.add(url_key)
                db.add(
                    MarketNewsItem(
                        source=item["source"],
                        category=item["category"],
                        title=item["title"],
                        url=url_key,
                        summary=item["summary"],
                        published_at=datetime.now(timezone.utc),
                    )
                )
                inserted += 1

    if inserted > 0:
        try:
            db.commit()
        except Exception as e:
            db.rollback()
            logger.warning(f"Failed committing MarketNewsItem batch: {e}")
            inserted = 0

    return {"inserted": inserted}


# ──────────────────────────────────────────────────────────────────────────────
# 2. Data Aggregation (Internal + FX + Rates + News + Longitudinal Memory)
# ──────────────────────────────────────────────────────────────────────────────

def _compute_fx_weekly_moves(db: Session) -> Dict[str, Any]:
    """Computes 7-day FX moves from CurrencyExchangeRate + live spot drift."""
    target_codes = ["USD", "EUR", "GBP", "SAR", "AED"]
    today = date.today()
    week_ago = today - timedelta(days=7)

    live_service = LiveMarketService()
    live_usd_rates = live_service.fetch_live_rates() or {}
    live_usd_egp = float(live_usd_rates.get("EGP")) if live_usd_rates.get("EGP") else None

    pairs: List[Dict[str, Any]] = []
    for code in target_codes:
        curr = db.query(Currency).filter(func.upper(Currency.iso_code) == code).first()
        if not curr:
            continue
        latest = (
            db.query(CurrencyExchangeRate)
            .filter(CurrencyExchangeRate.currency_id == curr.id)
            .order_by(desc(CurrencyExchangeRate.rate_date))
            .first()
        )
        if not latest:
            continue
        prev = (
            db.query(CurrencyExchangeRate)
            .filter(
                CurrencyExchangeRate.currency_id == curr.id,
                CurrencyExchangeRate.rate_date <= week_ago,
            )
            .order_by(desc(CurrencyExchangeRate.rate_date))
            .first()
        )

        latest_mid = round((float(latest.buy_rate) + float(latest.sell_rate)) / 2.0, 4)
        prev_mid = round((float(prev.buy_rate) + float(prev.sell_rate)) / 2.0, 4) if prev else None
        pct_change = round(((latest_mid - prev_mid) / prev_mid) * 100.0, 2) if (prev_mid and prev_mid > 0) else None

        # Derive live spot vs EGP when available
        live_spot = None
        if live_usd_egp:
            if code == "USD":
                live_spot = round(live_usd_egp, 4)
            elif live_usd_rates.get(code):
                live_spot = round(live_usd_egp / float(live_usd_rates[code]), 4)

        drift_pct = round(((live_spot - latest_mid) / latest_mid) * 100.0, 2) if (live_spot and latest_mid) else None

        pairs.append(
            {
                "pair": f"{code}/EGP",
                "cbe_mid": latest_mid,
                "cbe_date": str(latest.rate_date),
                "prev_mid": prev_mid,
                "weekly_change_pct": pct_change,
                "live_spot": live_spot,
                "live_vs_cbe_pct": drift_pct,
            }
        )

    # CBE Policy Rates
    policy_rates: Dict[str, Any] = {}
    latest_policy = db.query(CBEInterestRateHistory).order_by(desc(CBEInterestRateHistory.rate_date)).first()
    if latest_policy:
        policy_rates = {
            "lending_rate": latest_policy.lending_rate,
            "deposit_rate": latest_policy.deposit_rate,
            "mid_corridor_rate": latest_policy.mid_corridor_rate,
            "rate_date": str(latest_policy.rate_date),
        }
    else:
        for cfg_key, field_name in [
            ("CBE_OVERNIGHT_LENDING_RATE", "lending_rate"),
            ("CBE_OVERNIGHT_DEPOSIT_RATE", "deposit_rate"),
            ("CBE_MID_CORRIDOR_RATE", "mid_corridor_rate"),
        ]:
            row = db.query(GlobalConfiguration).filter(GlobalConfiguration.key == cfg_key).first()
            if row and row.value_default:
                policy_rates[field_name] = row.value_default

    return {"pairs": pairs, "policy_rates": policy_rates}


def collect_weekly_bulletin_data(
    db: Session,
    customer_id: int,
    subscription: Optional[WeeklyBulletinSubscription] = None,
) -> Dict[str, Any]:
    """Aggregates internal 7-day activity, control attention items, FX/rates, news, and last week's snapshot."""
    today = date.today()
    week_start = today - timedelta(days=7)

    customer = db.query(Customer).filter(Customer.id == customer_id).first()
    customer_name = customer.name if customer else f"Organization #{customer_id}"

    # 1. Internal 7-day activity feed
    activity_service = PlatformActivityService()
    feed = activity_service.get_platform_activity_feed(
        db=db,
        customer_id=customer_id,
        start_date=week_start.isoformat(),
        end_date=today.isoformat(),
        limit=250,
    )
    events = feed.get("items") or feed.get("events") or []
    module_counts: Dict[str, int] = {}
    for ev in events:
        mod = ev.get("module") or "OTHER"
        module_counts[mod] = module_counts.get(mod, 0) + 1

    # 2. Control & Attention Radar
    control = activity_service.get_control_verification_workspace(db=db, customer_id=customer_id, window_days=30)
    pending_letters = control.get("pending_bank_letters") or []
    expiry_cohort = control.get("expiry_cohort") or []
    exceptions = control.get("cross_module_exceptions") or []

    pending_approvals = (
        db.query(ApprovalRequest)
        .filter(
            ApprovalRequest.customer_id == customer_id,
            ApprovalRequest.status == ApprovalRequestStatusEnum.PENDING,
        )
        .count()
    )
    pending_admin_changes = (
        db.query(AdminChangeRequest)
        .filter(
            AdminChangeRequest.customer_id == customer_id,
            AdminChangeRequest.status == "PENDING",
        )
        .count()
    )

    attention_items: List[Dict[str, Any]] = []
    if pending_approvals > 0:
        attention_items.append(
            {
                "label": "Pending Approval Requests",
                "count": pending_approvals,
                "severity": "high",
                "path": "/corporate-admin/approval-requests",
            }
        )
    if pending_admin_changes > 0:
        attention_items.append(
            {
                "label": "Pending Admin Change Requests",
                "count": pending_admin_changes,
                "severity": "high",
                "path": "/corporate-admin/issuance",
            }
        )
    if len(pending_letters) > 0:
        attention_items.append(
            {
                "label": "Bank Letters Awaiting Signature / Delivery",
                "count": len(pending_letters),
                "severity": "medium",
                "path": "/corporate-admin/platform-activity",
            }
        )
    if len(expiry_cohort) > 0:
        attention_items.append(
            {
                "label": "LGs Expiring in Next 30 Days",
                "count": len(expiry_cohort),
                "severity": "medium",
                "path": "/corporate-admin/lg-records",
            }
        )
    if len(exceptions) > 0:
        attention_items.append(
            {
                "label": "Cross-Module Control Exceptions",
                "count": len(exceptions),
                "severity": "high",
                "path": "/corporate-admin/platform-activity",
            }
        )

    # 3. FX & Policy Rates
    fx_data = _compute_fx_weekly_moves(db) if (not subscription or subscription.include_fx_summary) else {"pairs": [], "policy_rates": {}}

    # 4. Recent News (diversified across categories — max 2 per category so central banks don't dominate)
    news_items: List[Dict[str, Any]] = []
    if not subscription or subscription.include_market_news:
        recent_news = (
            db.query(MarketNewsItem)
            .filter(MarketNewsItem.fetched_at >= datetime.now(timezone.utc) - timedelta(days=10))
            .order_by(desc(MarketNewsItem.fetched_at))
            .limit(60)
            .all()
        )
        cat_counts: Dict[str, int] = {}
        # Prefer broad business/Egypt/trade/tech stories first, then central bank
        preferred_order = ["egypt_mena", "trade_commodities", "global_business", "tech_fintech", "cbe", "central_bank", "macro"]
        sorted_news = sorted(
            recent_news,
            key=lambda n: preferred_order.index(n.category) if n.category in preferred_order else 99,
        )
        for n in sorted_news:
            c = n.category or "macro"
            if cat_counts.get(c, 0) >= 2:
                continue
            cat_counts[c] = cat_counts.get(c, 0) + 1
            news_items.append(
                {
                    "source": n.source,
                    "category": c,
                    "title": n.title,
                    "url": n.url,
                    "summary": n.summary,
                }
            )
            if len(news_items) >= 10:
                break

    # 5. Previous Snapshot (longitudinal memory)
    prev_snapshot = (
        db.query(WeeklyBulletinSnapshot)
        .filter(WeeklyBulletinSnapshot.customer_id == customer_id)
        .order_by(desc(WeeklyBulletinSnapshot.issue_number))
        .first()
    )
    issue_number = (prev_snapshot.issue_number + 1) if prev_snapshot else 1
    editorial_lens = EDITORIAL_LENSES[(issue_number - 1) % len(EDITORIAL_LENSES)]

    kpis = {
        "total_events_7d": len(events),
        "module_counts": module_counts,
        "pending_approvals": pending_approvals,
        "pending_admin_changes": pending_admin_changes,
        "pending_bank_letters": len(pending_letters),
        "expiring_30d": len(expiry_cohort),
        "control_exceptions": len(exceptions),
    }

    # 5b. Load System-Owner-approved editorial directives so Vertex AI covers them automatically
    approved_directives: List[str] = []
    try:
        approved_rows = (
            db.query(WeeklyBulletinDirective.suggestion_text)
            .filter(WeeklyBulletinDirective.status == "approved")
            .order_by(desc(WeeklyBulletinDirective.decided_at))
            .limit(8)
            .all()
        )
        approved_directives = [r[0] for r in approved_rows if r[0]]
    except Exception:
        approved_directives = []

    return {
        "customer_id": customer_id,
        "customer_name": customer_name,
        "issue_number": issue_number,
        "editorial_lens": editorial_lens,
        "approved_directives": approved_directives,
        "week_start": week_start.isoformat(),
        "week_end": today.isoformat(),
        "kpis": kpis,
        "attention_items": attention_items,
        "fx": fx_data,
        "news": news_items,
        "previous_snapshot": {
            "issue_number": prev_snapshot.issue_number,
            "kpis": prev_snapshot.kpis_json,
            "spotlight_key": prev_snapshot.spotlight_key,
            "feedback_stats": prev_snapshot.feedback_stats,
        }
        if prev_snapshot
        else None,
    }


# ──────────────────────────────────────────────────────────────────────────────
# 3. Vertex AI Editorial Synthesis & Self-Evolution Gap-Advisor
# ──────────────────────────────────────────────────────────────────────────────

def _deterministic_fallback_narrative(data: Dict[str, Any], language: str = "en") -> Dict[str, Any]:
    kpis = data["kpis"]
    fx_pairs = data["fx"].get("pairs", [])
    usd_pair = next((p for p in fx_pairs if p["pair"] == "USD/EGP"), None)
    total_attention = sum(i["count"] for i in data["attention_items"])

    if language == "ar":
        usd_line = (
            f"سعر الدولار مقابل الجنيه لدى المركزي {usd_pair['cbe_mid']} ({usd_pair['weekly_change_pct']:+.2f}% أسبوعياً)."
            if usd_pair and usd_pair.get("weekly_change_pct") is not None
            else "تم تحديث أسعار الصرف اليومية من البنك المركزي المصري."
        )
        return {
            "tldr_bullets": [
                f"تم تسجيل {kpis['total_events_7d']} عملية على المنصة خلال آخر 7 أيام.",
                f"يوجد {total_attention} بند بانتظار المراجعة أو المتابعة." if total_attention else "جميع قوائم الموافقات والتسليمات مكتملة حالياً.",
                usd_line,
            ],
            "spotlight": {
                "key": "attention_radar" if total_attention > 0 else "steady_operations",
                "tag": "أبرز المتابعات" if total_attention > 0 else "نبض العمليات",
                "title": "أولوية قائمة الإجراءات" if total_attention > 0 else "سير عمل مستقر",
                "body": (
                    f"لديك {kpis['pending_approvals']} موافقة معلقة و{kpis['expiring_30d']} خطاب ضمان ينتهي خلال 30 يوماً."
                    if total_attention > 0
                    else "لا توجد موافقات متأخرة أو استثناءات رقابية هذا الأسبوع."
                ),
            },
            "market_takeaways": [
                f"{n['source']}: {n['title']}" for n in data.get("news", [])[:3]
            ] or ["لا توجد أخبار رئيسية مسجلة هذا الأسبوع."],
            "evolution_suggestions": [
                "يوصى بإضافة مؤشرات سرعة تنفيذ البنوك عند توفر بيانات 4 أسابيع أو أكثر."
            ],
        }

    usd_line = (
        f"USD/EGP CBE mid is {usd_pair['cbe_mid']} ({usd_pair['weekly_change_pct']:+.2f}% WoW)."
        if usd_pair and usd_pair.get("weekly_change_pct") is not None
        else "FX rates remain synced with daily CBE updates."
    )
    return {
        "tldr_bullets": [
            f"{kpis['total_events_7d']} platform actions recorded across your treasury modules over the past 7 days.",
            f"{total_attention} item(s) currently require admin review or follow-up." if total_attention else "All approval and delivery queues are currently clear.",
            usd_line,
        ],
        "spotlight": {
            "key": "attention_radar" if total_attention > 0 else "steady_operations",
            "tag": "CONTROL SPOTLIGHT" if total_attention > 0 else "OPERATIONAL PULSE",
            "title": "Action Queue Prioritization" if total_attention > 0 else "Smooth Treasury Operations",
            "body": (
                f"You have {kpis['pending_approvals']} pending approval(s) and {kpis['expiring_30d']} LG(s) entering the 30-day expiry window."
                if total_attention > 0
                else "No overdue approvals or control exceptions were flagged this week—an ideal time to review upcoming facility renewals."
            ),
        },
        "market_takeaways": [
            f"{n['source']}: {n['title']}" for n in data.get("news", [])[:3]
        ] or ["No major central bank announcements captured this week."],
        "evolution_suggestions": [
            "Consider adding bank-by-bank turnaround SLA scores once 4+ weeks of issuance data accumulate."
        ],
    }


async def generate_ai_bulletin_narrative(
    data: Dict[str, Any],
    include_ai: bool = True,
    language: str = "en",
) -> Dict[str, Any]:
    """
    Uses private Vertex AI (via app.core.ai_integration) to synthesize the briefing in:
      - "en": crisp executive English
      - "ar": crisp corporate/treasury Modern Standard Arabic
      - "both": returns {"en": {...}, "ar": {...}, "evolution_suggestions": [...]} in ONE AI call
    """
    lang = (language or "en").lower()
    if lang not in ("en", "ar", "both"):
        lang = "en"

    def _fallback():
        if lang == "both":
            en_fb = _deterministic_fallback_narrative(data, "en")
            ar_fb = _deterministic_fallback_narrative(data, "ar")
            return {"en": en_fb, "ar": ar_fb, "evolution_suggestions": en_fb.get("evolution_suggestions", [])}
        return _deterministic_fallback_narrative(data, lang)

    if not include_ai:
        return _fallback()

    try:
        from app.core.ai_integration import (
            GEMINI_MODEL_NAME,
            _get_genai_client,
            _safe_generate_content_async,
            genai_types,
        )

        client = _get_genai_client()
        if client is None:
            return _fallback()

        compact_context = {
            "organization": data["customer_name"],
            "issue_number": data["issue_number"],
            "weekly_editorial_lens": data.get("editorial_lens"),
            "period": f"{data['week_start']} to {data['week_end']}",
            "kpis_this_week": data["kpis"],
            "attention_items": data["attention_items"],
            "fx_moves": data["fx"].get("pairs", []),
            "cbe_policy_rates": data["fx"].get("policy_rates", {}),
            "news_headlines": [
                {"source": n["source"], "category": n["category"], "title": n["title"], "summary": n.get("summary")}
                for n in data.get("news", [])[:10]
            ],
            "approved_editorial_directives": data.get("approved_directives", []),
            "last_week_snapshot": data.get("previous_snapshot"),
        }

        lang_rule = (
            "Write ALL fields in crisp, natural corporate/banking Modern Standard Arabic (العربية الفصحى المهنية). Translate any English headlines into clear Arabic.\n"
            if lang == "ar"
            else (
                "Write BOTH a complete English edition (`en`) and a complete corporate/banking Arabic edition (`ar`). Translate headlines naturally for each language.\n"
                if lang == "both"
                else "Write ALL fields in crisp executive English. Translate any Arabic headlines into clear English.\n"
            )
        )

        schema_str = (
            '{\n'
            '  "en": {"tldr_bullets": ["...","...","..."], "spotlight": {"key": "snake_case_id", "tag": "2-3 WORD TAG", "title": "Title", "body": "2-3 sentences"}, "market_takeaways": ["..."]},\n'
            '  "ar": {"tldr_bullets": ["...","...","..."], "spotlight": {"key": "snake_case_id", "tag": "وسم قصير", "title": "عنوان", "body": "2-3 جمل"}, "market_takeaways": ["..."]},\n'
            '  "evolution_suggestions": ["concrete idea in English for what to add next"]\n'
            '}'
            if lang == "both"
            else '{\n'
            '  "tldr_bullets": ["string (max 22 words)", "string", "string"],\n'
            '  "spotlight": {"key": "snake_case_id", "tag": "2-3 WORD TAG", "title": "Short Punchy Title", "body": "2-3 insightful sentences"},\n'
            '  "market_takeaways": ["string (source + why it matters)", "..."],\n'
            '  "evolution_suggestions": ["string (concrete idea for what to add next)", "..."]\n'
            '}'
        )

        prompt = (
            "You are the Chief Editor for the Grow Executive Bulletin.\n"
            "Write a crisp, surprising, non-boring weekly executive briefing for a Corporate Admin (max 5-minute read).\n"
            f"{lang_rule}"
            "IMPORTANT EDITORIAL RULE: Do NOT make the whole bulletin just about FX and interest rates! "
            "Follow `weekly_editorial_lens` and pick DIVERSE stories across Egypt/MENA business, trade/commodities/shipping, global economy, and tech/AI/operations. "
            "At most 1 bullet in `market_takeaways` should be about FX or interest rates—make the other 3 bullets about distinct, real-world developments from `news_headlines`.\n"
            "Compare this week vs last_week_snapshot when available.\n"
            "If `approved_editorial_directives` is non-empty, weave those approved topics/angles into the spotlight or takeaways whenever relevant data/news exists.\n"
            "Also act as an AI Product Advisor: in `evolution_suggestions`, suggest 1-2 specific new topics, metrics, or external feeds "
            "that should be added to future editions based on gaps you notice.\n\n"
            f"Return STRICT JSON with this exact schema:\n{schema_str}\n\n"
            f"DATA:\n{json.dumps(compact_context, ensure_ascii=False)}"
        )

        config = genai_types.GenerateContentConfig(
            temperature=0.4,
            response_mime_type="application/json",
        )
        response = await _safe_generate_content_async(client, GEMINI_MODEL_NAME, prompt, config=config)
        raw_text = (response.text or "").strip()
        parsed = json.loads(raw_text)

        if lang == "both":
            if not isinstance(parsed.get("en"), dict) or not isinstance(parsed.get("ar"), dict):
                return _fallback()
            return parsed

        if not isinstance(parsed.get("tldr_bullets"), list) or not isinstance(parsed.get("spotlight"), dict):
            return _fallback()
        return parsed
    except Exception as e:
        logger.warning(f"Vertex AI bulletin narrative fallback triggered ({lang}): {e}")
        return _fallback()


# ──────────────────────────────────────────────────────────────────────────────
# 4. Adaptive HTML Email Renderer (Rotating Theme + Dynamic Priority Order)
# ──────────────────────────────────────────────────────────────────────────────

_LABELS: Dict[str, Dict[str, str]] = {
    "en": {
        "pulse": "10-Second Pulse",
        "attention": "Needs Your Attention",
        "all_clear": "All Clear:",
        "all_clear_msg": " No pending approvals, overdue deliveries, or control exceptions right now.",
        "week_in_review": "Week in Review",
        "actions": "Platform Actions",
        "expiring": "Expiring (30d)",
        "pending_letters": "Letters Pending",
        "review": "Review →",
        "market_heading": "Beyond Your Desk: World, Trade & Markets",
        "pair": "Pair",
        "cbe_mid": "CBE Mid",
        "live_spot": "Live Spot",
        "move_7d": "7d Move",
        "cbe_corridor": "CBE Policy Corridor:",
        "feedback_prompt": "Help this bulletin adapt to you:",
        "unsubscribe": "Unsubscribe from Weekly Bulletin",
        "eyebrow_admin": "GROW EXECUTIVE BULLETIN",
        "eyebrow_eu": "MY WEEKLY TREASURY DIGEST",
        "cta_admin": "Open Corporate Admin Desk →",
        "cta_eu": "Open My Workspace →",
        "read_suffix": "min read",
    },
    "ar": {
        "pulse": "ملخص في 10 ثوانٍ",
        "attention": "يتطلب انتباهك",
        "all_clear": "كل شيء مستقر:",
        "all_clear_msg": " لا توجد موافقات معلقة أو تسليمات متأخرة أو استثناءات رقابية حالياً.",
        "week_in_review": "ملخص الأسبوع",
        "actions": "إجراءات المنصة",
        "expiring": "ينتهي خلال 30 يوماً",
        "pending_letters": "خطابات قيد التسليم",
        "review": "مراجعة ←",
        "market_heading": "ما وراء المكتب: العالم والتجارة والأسواق",
        "pair": "الزوج",
        "cbe_mid": "وسط المركزي",
        "live_spot": "السعر الفوري",
        "move_7d": "تغير 7 أيام",
        "cbe_corridor": "ممر أسعار المركزي المصري:",
        "feedback_prompt": "ساعدنا على تخصيص النشرة لك:",
        "unsubscribe": "إلغاء الاشتراك في النشرة الأسبوعية",
        "eyebrow_admin": "نشرة Grow التنفيذية الأسبوعية",
        "eyebrow_eu": "ملخص الخزانة الأسبوعي",
        "cta_admin": "فتح لوحة الإدارة ←",
        "cta_eu": "فتح مساحة العمل ←",
        "read_suffix": "دقائق قراءة",
    },
}


def render_weekly_bulletin_html(
    data: Dict[str, Any],
    narrative: Dict[str, Any],
    subscription_id: Optional[int] = None,
    snapshot_id: Optional[int] = None,
    is_end_user: bool = False,
    language: str = "en",
) -> Tuple[str, str]:
    """
    Renders an Outlook-safe, dark-mode-aware HTML email that rotates its accent palette
    every issue and orders sections dynamically by urgency.
    Returns (html_body, theme_key).
    """
    lang = (language or "en").lower()
    if lang not in ("en", "ar", "both"):
        lang = "en"

    # Build bilingual HTML by stacking the English and Arabic blocks cleanly
    if lang == "both":
        en_narr = narrative.get("en") if isinstance(narrative.get("en"), dict) else _deterministic_fallback_narrative(data, "en")
        ar_narr = narrative.get("ar") if isinstance(narrative.get("ar"), dict) else _deterministic_fallback_narrative(data, "ar")
        en_html, theme_key = render_weekly_bulletin_html(
            data, en_narr, subscription_id=None, snapshot_id=snapshot_id, is_end_user=is_end_user, language="en"
        )
        ar_html, _ = render_weekly_bulletin_html(
            data, ar_narr, subscription_id=subscription_id, snapshot_id=snapshot_id, is_end_user=is_end_user, language="ar"
        )
        # Extract inner body cards to combine into one clean bilingual email
        m_en = re.search(r"<body[^>]*>(.*)</body>", en_html, re.S)
        m_ar = re.search(r"<body[^>]*>(.*)</body>", ar_html, re.S)
        if m_en and m_ar:
            combined = (
                '<!DOCTYPE html><html lang="en"><head><meta charset="UTF-8" />'
                '<meta name="viewport" content="width=device-width, initial-scale=1.0" /></head>'
                '<body style="margin:0;padding:0;background-color:#f1f5f9;">'
                f'{m_en.group(1)}'
                '<div style="max-width:640px;margin:0 auto;text-align:center;font-family:Tahoma,Arial,sans-serif;font-size:12px;color:#64748b;padding:4px 0;">'
                '&#8212; النسخة العربية أدناه &#8212;</div>'
                f'{m_ar.group(1)}</body></html>'
            )
            return combined, theme_key
        return en_html, theme_key

    L = _LABELS[lang]
    is_rtl = lang == "ar"
    dir_attr = "rtl" if is_rtl else "ltr"
    text_align = "right" if is_rtl else "left"
    font_stack = (
        "Tahoma,'Segoe UI',Arial,sans-serif"
        if is_rtl
        else "-apple-system,BlinkMacSystemFont,'Segoe UI',Roboto,Helvetica,Arial,sans-serif"
    )
    list_pad = "padding-right:18px;padding-left:0;" if is_rtl else "padding-left:18px;padding-right:0;"

    issue_num = data.get("issue_number", 1)
    theme_key = THEME_KEYS[(issue_num - 1) % len(THEME_KEYS)]
    theme = BULLETIN_THEMES[theme_key]
    portal_base = get_frontend_base_url().rstrip("/")

    # Estimate reading time (~180 wpm)
    word_count = len(" ".join(narrative.get("tldr_bullets", [])).split()) + len(
        (narrative.get("spotlight", {}).get("body", "")).split()
    ) + len(" ".join(narrative.get("market_takeaways", [])).split()) + 160
    read_mins = max(2, min(5, round(word_count / 150)))

    # 1. TL;DR Pulse
    tldr_html = "".join(
        f'<li style="margin-bottom:8px;color:#1e293b;font-size:14px;line-height:1.5;">{b}</li>'
        for b in narrative.get("tldr_bullets", [])[:3]
    )

    # 2. Needs Attention Section
    attention_items = data.get("attention_items", [])
    if attention_items:
        att_rows = ""
        for item in attention_items:
            sev = item.get("severity", "medium")
            badge_bg = "#fee2e2" if sev == "high" else "#fef3c7"
            badge_fg = "#b91c1c" if sev == "high" else "#92400e"
            att_rows += f"""
            <tr>
                <td style="padding:10px 12px;border-bottom:1px solid #e2e8f0;font-size:13px;color:#0f172a;font-weight:600;">{item['label']}</td>
                <td style="padding:10px 12px;border-bottom:1px solid #e2e8f0;text-align:center;">
                    <span style="display:inline-block;padding:3px 10px;border-radius:12px;background-color:{badge_bg};color:{badge_fg};font-size:12px;font-weight:700;">{item['count']}</span>
                </td>
                <td style="padding:10px 12px;border-bottom:1px solid #e2e8f0;text-align:{'left' if is_rtl else 'right'};">
                    <a href="{portal_base}{item['path']}" style="color:{theme['accent_dark']};font-size:12px;font-weight:700;text-decoration:none;">{L['review']}</a>
                </td>
            </tr>"""
        attention_block = f"""
        <div style="margin-bottom:24px;">
            <h2 style="margin:0 0 10px 0;font-size:15px;font-weight:800;color:#0f172a;text-transform:uppercase;letter-spacing:{'0' if is_rtl else '0.6px'};">{L['attention']}</h2>
            <table role="presentation" style="width:100%;border-collapse:collapse;border:1px solid #e2e8f0;border-radius:8px;overflow:hidden;">
                {att_rows}
            </table>
        </div>"""
    else:
        attention_block = """
        <div style="margin-bottom:24px;padding:14px 16px;background-color:#f0fdf4;border:1px solid #bbf7d0;border-radius:8px;">
            <strong style="color:#166534;font-size:13px;">{L['all_clear']}</strong>
            <span style="color:#15803d;font-size:13px;">{L['all_clear_msg']}</span>
        </div>"""

    # 3. Week-in-Review KPI Strip
    kpis = data["kpis"]
    prev_kpis = (data.get("previous_snapshot") or {}).get("kpis") or {}

    def _delta_badge(curr_val: int, prev_key: str) -> str:
        if prev_key not in prev_kpis:
            return '<span style="font-size:11px;color:#64748b;">7d</span>'
        diff = curr_val - int(prev_kpis.get(prev_key, 0))
        if diff > 0:
            return f'<span style="font-size:11px;color:#059669;font-weight:700;">&#9650; +{diff} vs last wk</span>'
        if diff < 0:
            return f'<span style="font-size:11px;color:#dc2626;font-weight:700;">&#9660; {diff} vs last wk</span>'
        return '<span style="font-size:11px;color:#64748b;">Flat vs last wk</span>'

    kpi_block = f"""
    <div style="margin-bottom:24px;">
        <h2 style="margin:0 0 10px 0;font-size:15px;font-weight:800;color:#0f172a;text-transform:uppercase;letter-spacing:{'0' if is_rtl else '0.6px'};">{L['week_in_review']}</h2>
        <table role="presentation" style="width:100%;border-collapse:separate;border-spacing:8px 0;">
            <tr>
                <td style="width:33%;background-color:#f8fafc;border:1px solid #e2e8f0;border-radius:8px;padding:12px;text-align:center;">
                    <div style="font-size:22px;font-weight:800;color:#0f172a;">{kpis['total_events_7d']}</div>
                    <div style="font-size:11px;color:#475569;font-weight:600;margin-top:2px;">{L['actions']}</div>
                    <div style="margin-top:4px;">{_delta_badge(kpis['total_events_7d'], 'total_events_7d')}</div>
                </td>
                <td style="width:33%;background-color:#f8fafc;border:1px solid #e2e8f0;border-radius:8px;padding:12px;text-align:center;">
                    <div style="font-size:22px;font-weight:800;color:#0f172a;">{kpis['expiring_30d']}</div>
                    <div style="font-size:11px;color:#475569;font-weight:600;margin-top:2px;">{L['expiring']}</div>
                    <div style="margin-top:4px;">{_delta_badge(kpis['expiring_30d'], 'expiring_30d')}</div>
                </td>
                <td style="width:33%;background-color:#f8fafc;border:1px solid #e2e8f0;border-radius:8px;padding:12px;text-align:center;">
                    <div style="font-size:22px;font-weight:800;color:#0f172a;">{kpis['pending_bank_letters']}</div>
                    <div style="font-size:11px;color:#475569;font-weight:600;margin-top:2px;">{L['pending_letters']}</div>
                    <div style="margin-top:4px;">{_delta_badge(kpis['pending_bank_letters'], 'pending_bank_letters')}</div>
                </td>
            </tr>
        </table>
    </div>"""

    # 4. Rotating Spotlight Card
    spot = narrative.get("spotlight", {})
    spotlight_block = f"""
    <div style="margin-bottom:24px;padding:16px 18px;background-color:#f8fafc;border-left:4px solid {theme['spotlight_border']};border-radius:0 8px 8px 0;">
        <span style="display:inline-block;padding:2px 8px;border-radius:4px;background-color:{theme['pill_bg']};color:{theme['pill_text']};font-size:10px;font-weight:800;letter-spacing:0.8px;">{spot.get('tag', 'WEEKLY SPOTLIGHT')}</span>
        <h3 style="margin:8px 0 6px 0;font-size:15px;font-weight:700;color:#0f172a;">{spot.get('title', 'Treasury Highlight')}</h3>
        <p style="margin:0;font-size:13px;line-height:1.55;color:#334155;">{spot.get('body', '')}</p>
    </div>"""

    # 5. FX & Macro Market Brief
    fx_pairs = data["fx"].get("pairs", [])
    fx_rows = ""
    for p in fx_pairs:
        chg = p.get("weekly_change_pct")
        if chg is None:
            chg_html = '<span style="color:#64748b;">—</span>'
        elif chg > 0:
            chg_html = f'<span style="color:#b91c1c;font-weight:700;">&#9650; +{chg:.2f}%</span>'
        elif chg < 0:
            chg_html = f'<span style="color:#059669;font-weight:700;">&#9660; {chg:.2f}%</span>'
        else:
            chg_html = '<span style="color:#64748b;">0.00%</span>'

        spot_str = f"{p['live_spot']:.4f}" if p.get("live_spot") else "—"
        fx_rows += f"""
        <tr>
            <td style="padding:8px 10px;border-bottom:1px solid #e2e8f0;font-size:13px;font-weight:700;color:#0f172a;">{p['pair']}</td>
            <td style="padding:8px 10px;border-bottom:1px solid #e2e8f0;font-size:13px;color:#334155;text-align:right;">{p['cbe_mid']:.4f}</td>
            <td style="padding:8px 10px;border-bottom:1px solid #e2e8f0;font-size:13px;color:#334155;text-align:right;">{spot_str}</td>
            <td style="padding:8px 10px;border-bottom:1px solid #e2e8f0;font-size:12px;text-align:right;">{chg_html}</td>
        </tr>"""

    policy = data["fx"].get("policy_rates", {})
    policy_strip = ""
    if policy.get("mid_corridor_rate"):
        policy_strip = (
            f'<div style="margin-top:8px;font-size:12px;color:#475569;">'
            f'<strong>CBE Policy Corridor:</strong> Deposit {policy.get("deposit_rate")}% | '
            f'Mid {policy.get("mid_corridor_rate")}% | Lending {policy.get("lending_rate")}%</div>'
        )

    takeaways_html = "".join(
        f'<li style="margin-bottom:6px;font-size:13px;line-height:1.5;color:#334155;">{t}</li>'
        for t in narrative.get("market_takeaways", [])[:4]
    )

    market_block = f"""
    <div style="margin-bottom:24px;">
        <h2 style="margin:0 0 10px 0;font-size:15px;font-weight:800;color:#0f172a;text-transform:uppercase;letter-spacing:{'0' if is_rtl else '0.6px'};">{L['market_heading']}</h2>
        {f'''<table role="presentation" style="width:100%;border-collapse:collapse;border:1px solid #e2e8f0;margin-bottom:12px;">
            <tr style="background-color:#f8fafc;">
                <th style="padding:8px 10px;text-align:{text_align};font-size:11px;color:#64748b;text-transform:uppercase;">{L['pair']}</th>
                <th style="padding:8px 10px;text-align:right;font-size:11px;color:#64748b;text-transform:uppercase;">{L['cbe_mid']}</th>
                <th style="padding:8px 10px;text-align:right;font-size:11px;color:#64748b;text-transform:uppercase;">{L['live_spot']}</th>
                <th style="padding:8px 10px;text-align:right;font-size:11px;color:#64748b;text-transform:uppercase;">{L['move_7d']}</th>
            </tr>
            {fx_rows}
        </table>''' if fx_rows else ''}
        {policy_strip}
        <ul style="margin:12px 0 0 0;{list_pad}">{takeaways_html}</ul>
    </div>"""

    if is_end_user:
        # Simplified digest: FX, top news, upcoming expiries (no admin governance clutter)
        ordered_sections = f"{spotlight_block}{market_block}{attention_block if data['kpis']['expiring_30d'] > 0 else ''}"
        header_eyebrow = f"{L['eyebrow_eu']} &bull; #{issue_num}"
        cta_path = "/end-user/dashboard"
        cta_label = L["cta_eu"]
    else:
        ordered_sections = (
            f"{attention_block}{spotlight_block}{kpi_block}{market_block}"
            if attention_items
            else f"{kpi_block}{spotlight_block}{market_block}{attention_block}"
        )
        header_eyebrow = f"{L['eyebrow_admin']} &bull; #{issue_num}"
        cta_path = "/corporate-admin/platform-activity"
        cta_label = L["cta_admin"]

    # 1-Click Feedback & Unsubscribe Footer
    feedback_html = ""
    if subscription_id:
        api_base = portal_base
        links = []
        for act, label in [
            ("useful", "&#128077; Useful"),
            ("too_long", "&#9201; Too Long"),
            ("more_market", "&#128200; More Market"),
            ("more_internal", "&#127970; More Internal"),
        ]:
            tok = sign_bulletin_action(subscription_id, act, snapshot_id)
            links.append(
                f'<a href="{api_base}/api/v1/public/weekly-bulletin/feedback?token={tok}" '
                f'style="display:inline-block;margin:0 4px;padding:5px 10px;border:1px solid #cbd5e1;border-radius:16px;font-size:11px;color:#334155;text-decoration:none;">{label}</a>'
            )
        unsub_tok = sign_bulletin_action(subscription_id, "unsubscribe", snapshot_id)
        feedback_html = f"""
        <div style="margin-top:20px;padding-top:16px;border-top:1px solid #e2e8f0;text-align:center;">
            <div style="font-size:11px;color:#64748b;margin-bottom:8px;">{L['feedback_prompt']}</div>
            <div>{"".join(links)}</div>
            <div style="margin-top:12px;font-size:11px;color:#94a3b8;">
                <a href="{api_base}/api/v1/public/weekly-bulletin/feedback?token={unsub_tok}" style="color:#94a3b8;text-decoration:underline;">{L['unsubscribe']}</a>
            </div>
        </div>"""

    html = f"""<!DOCTYPE html>
<html lang="{lang}" dir="{dir_attr}">
<head>
<meta charset="UTF-8" />
<meta name="viewport" content="width=device-width, initial-scale=1.0" />
<style>
@media (prefers-color-scheme: dark) {{
  body {{ background-color: #09090b !important; }}
  .bulletin-card {{ background-color: #18181b !important; border-color: #27272a !important; }}
}}
</style>
</head>
<body dir="{dir_attr}" style="margin:0;padding:0;background-color:#f1f5f9;font-family:{font_stack};color:#1e293b;text-align:{text_align};">
  <div class="bulletin-card" dir="{dir_attr}" style="max-width:640px;margin:24px auto;background-color:#ffffff;border-radius:12px;overflow:hidden;border:1px solid #e2e8f0;text-align:{text_align};">
    <div style="background-color:{theme['header_bg']};padding:24px 28px;color:#ffffff;">
      <table role="presentation" style="width:100%;border-collapse:collapse;">
        <tr>
          <td style="text-align:{text_align};">
            <div style="font-size:11px;font-weight:800;letter-spacing:{'0' if is_rtl else '1.4px'};text-transform:uppercase;color:{theme['accent']};margin-bottom:4px;">{header_eyebrow}</div>
            <h1 style="margin:0;font-size:20px;font-weight:700;color:#ffffff;">{data['customer_name']}</h1>
            <div style="font-size:12px;color:#cbd5e1;margin-top:4px;">{data['week_start']} &rarr; {data['week_end']} &bull; ~{read_mins} {L['read_suffix']}{(f" &bull; {(data.get('editorial_lens') or {}).get('label')}" if (not is_rtl and data.get('editorial_lens')) else "")}</div>
          </td>
        </tr>
      </table>
    </div>
    <div style="padding:24px 28px;">
      <div style="background-color:#f8fafc;border:1px solid #e2e8f0;border-radius:8px;padding:16px 18px;margin-bottom:24px;">
        <div style="font-size:11px;font-weight:800;letter-spacing:{'0' if is_rtl else '0.8px'};text-transform:uppercase;color:{theme['accent_dark']};margin-bottom:8px;">{L['pulse']}</div>
        <ul style="margin:0;{list_pad}">{tldr_html}</ul>
      </div>
      {ordered_sections}
      <div style="text-align:center;margin-top:20px;">
        <a href="{portal_base}{cta_path}" style="display:inline-block;background-color:{theme['accent_dark']};color:#ffffff;font-size:13px;font-weight:700;text-decoration:none;padding:12px 28px;border-radius:8px;">{cta_label}</a>
      </div>
      {feedback_html}
    </div>
  </div>
</body>
</html>"""

    return html, theme_key


async def build_and_send_bulletin_for_subscription(
    db: Session,
    subscription: WeeklyBulletinSubscription,
    send_now: bool = True,
) -> Dict[str, Any]:
    """Builds the bulletin for a subscription, optionally sends via email, and records a snapshot."""
    lang = (subscription.preferred_language or "en").lower()
    data = collect_weekly_bulletin_data(db, subscription.customer_id, subscription=subscription)
    narrative = await generate_ai_bulletin_narrative(data, include_ai=subscription.include_ai_insights, language=lang)

    spot_key = (
        (narrative.get("en") or {}).get("spotlight", {}).get("key")
        if lang == "both"
        else narrative.get("spotlight", {}).get("key")
    )
    snapshot = WeeklyBulletinSnapshot(
        customer_id=subscription.customer_id,
        issue_number=data["issue_number"],
        week_start=date.fromisoformat(data["week_start"]),
        week_end=date.fromisoformat(data["week_end"]),
        theme_key=THEME_KEYS[(data["issue_number"] - 1) % len(THEME_KEYS)],
        spotlight_key=spot_key,
        kpis_json=data["kpis"],
        fx_summary_json=data["fx"],
        ai_narrative_json=narrative,
        ai_evolution_notes=narrative.get("evolution_suggestions", []),
    )
    db.add(snapshot)
    db.flush()

    # Persist newly proposed AI Gap-Advisor ideas into weekly_bulletin_directives (deduplicated)
    try:
        suggestions = narrative.get("evolution_suggestions") or []
        if suggestions:
            existing_lower = {
                (r[0] or "").strip().lower()
                for r in db.query(WeeklyBulletinDirective.suggestion_text).all()
            }
            for raw_s in suggestions:
                clean_s = str(raw_s or "").strip()
                if len(clean_s) >= 12 and clean_s.lower() not in existing_lower:
                    existing_lower.add(clean_s.lower())
                    db.add(
                        WeeklyBulletinDirective(
                            suggestion_text=clean_s,
                            status="pending",
                            source_issue=data["issue_number"],
                        )
                    )
    except Exception as dir_err:
        logger.debug(f"Could not persist AI evolution directives: {dir_err}")

    user = db.query(User).filter(User.id == subscription.user_id).first()
    is_end_user = bool(user and str(getattr(user.role, "value", user.role)).lower() == "end_user")

    html, theme_key = render_weekly_bulletin_html(
        data=data,
        narrative=narrative,
        subscription_id=subscription.id,
        snapshot_id=snapshot.id,
        is_end_user=is_end_user,
        language=lang,
    )
    snapshot.theme_key = theme_key

    sent = False
    send_error = None
    if send_now:
        if user and user.email:
            from app.core.email_service import get_customer_email_settings, send_email

            email_settings, _ = get_customer_email_settings(db, subscription.customer_id)
            if lang == "ar":
                subj_title = "ملخص الخزانة الأسبوعي" if is_end_user else "نشرة Grow التنفيذية الأسبوعية"
            else:
                subj_title = "My Weekly Treasury Digest" if is_end_user else "Grow Weekly Executive Bulletin"
            subject_str = f"{subj_title} — #{data['issue_number']} ({data['customer_name']})"
            sent, send_error = await send_email(
                db=db,
                to_emails=[user.email],
                subject_template=subject_str,
                body_template=html,
                template_data={},
                email_settings=email_settings,
                save_copy=False,
            )
            sent = bool(sent)
            if sent:
                subscription.issue_count = (subscription.issue_count or 0) + 1
                subscription.last_sent_at = datetime.now(timezone.utc)

    db.commit()
    return {
        "snapshot_id": snapshot.id,
        "issue_number": data["issue_number"],
        "theme_key": theme_key,
        "sent": sent,
        "send_error": send_error,
        "data": data,
        "narrative": narrative,
        "html": html,
    }
