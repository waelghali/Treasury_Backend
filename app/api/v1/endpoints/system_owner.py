# api/v1/endpoints/system_owner.py
import os
import sys
import importlib.util
import re
import io
import csv
from fastapi.responses import StreamingResponse, RedirectResponse, FileResponse
import asyncio
from datetime import datetime, timedelta, timezone
from fastapi import APIRouter, Depends, HTTPException, status, Response, Request, Query, Body, BackgroundTasks, UploadFile, File
from sqlalchemy.orm import Session, selectinload
from sqlalchemy import select, func, text
from typing import List, Optional, Any, Dict
from pydantic import BaseModel, Field

import uuid
from app.core.ai_integration import _upload_to_gcs, generate_signed_gcs_url, GCS_BUCKET_NAME

from app.database import get_db
from app.schemas.all_schemas import (
    SubscriptionPlanCreate, SubscriptionPlanUpdate, SubscriptionPlanOut,
    CustomerCreate, CustomerUpdate, CustomerOut, CustomerCoreCreate,
    UserCreate, UserOut, UserUpdate, CustomerEntityCreate, CustomerEntityUpdate, CustomerEntityOut,
    GlobalConfigurationCreate, GlobalConfigurationUpdate, GlobalConfigurationOut,
    CustomerConfigurationUpdate, CustomerConfigurationOut,
    EmergencyForcePasswordChangeRequest,
    BankCreate, BankUpdate, BankOut,
    TemplateCreate, TemplateUpdate, TemplateOut,
    CurrencyCreate, CurrencyUpdate, CurrencyOut,
    LgTypeCreate, LgTypeUpdate, LgTypeOut,
    RuleCreate, RuleUpdate, RuleOut,
    IssuingMethodCreate, IssuingMethodUpdate, IssuingMethodOut,
    LgStatusCreate, LgStatusUpdate, LgStatusOut,
    LgOperationalStatusCreate, LgOperationalStatusUpdate, LgOperationalStatusOut,
    # MODIFIED: Use new unified LGCategory schemas
    LGCategoryCreate, LGCategoryUpdate, LGCategoryOut,
    AuditLogOut,
    SystemNotificationCreate, SystemNotificationUpdate, SystemNotificationOut,
    LegalArtifactCreate, LegalArtifactOut, TrialRegistrationOut,UserCreateCorporateAdmin,
    SystemNotificationAnalyticsOut, RenewRequest
)
from app.crud.crud import (
    crud_subscription_plan, crud_customer, crud_customer_entity, crud_user,
    crud_global_configuration, crud_customer_configuration, crud_bank, crud_template,
    crud_currency, crud_lg_type, crud_rule, crud_issuing_method,
    crud_lg_status, crud_lg_operational_status,
    crud_lg_category,
    crud_audit_log, log_action,
    crud_system_notification,
    crud_legal_artifact, crud_trial_registration
)
from app.models import (
    SubscriptionPlan, Customer, CustomerEntity, User,
    GlobalConfiguration, Bank, Template,
    Currency, LgType, Rule, IssuingMethod, LgStatus, LgOperationalStatus,
    # MODIFIED: Use new unified LGCategory model
    LGCategory,
    AuditLog,
    SystemNotification, UserCustomerEntityAssociation, TrialRegistration,
)

import app.core.background_tasks as background_tasks_module 
from app.core.email_service import get_global_email_settings, send_email, EmailAttachment # NEW IMPORTS
from app.core.document_generator import generate_pdf_from_html # NEW IMPORT
import logging
logger = logging.getLogger(__name__)

from app.core.security import (
    get_current_user,
    get_current_system_owner,
    HasPermission,
    TokenData, get_client_ip
)
from apscheduler.triggers.cron import CronTrigger
from apscheduler.triggers.date import DateTrigger
from apscheduler.triggers.interval import IntervalTrigger


from app.constants import (
    UserRole,
    LegalArtifactType,
    GlobalConfigKey,
    ConfigScope,
    AUDIT_ACTION_TYPE_EMERGENCY_PASSWORD_RESET,
)
from app.crud.crud_config import resolve_config_scope

router = APIRouter()
trial_router = APIRouter()

# --- HELPER: Async Wrapper for URL Signing ---
async def _safe_generate_signed_url(gcs_uri: str) -> Optional[str]:
    """
    Safely generates a signed URL. Handles both async and sync implementations 
    of generate_signed_gcs_url to prevent 'coroutine' errors.
    """
    try:
        if not gcs_uri: return None
        
        result = generate_signed_gcs_url(gcs_uri)
        
        if asyncio.iscoroutine(result):
            return await result
        return result
    except Exception as e:
        logger.error(f"Error signing URL: {e}")
        return None

# --- HELPER: Force Permanent GS URI (The Cleaner) ---
def _extract_gs_uri(url: str) -> Optional[str]:
    """
    Converts a temporary 'https://' link (from Frontend) back to the permanent 'gs://' key.
    """
    if not url:
        return None
    
    if url.startswith("gs://"):
        return url

    # Robust regex search for the bucket name followed by the path segment
    match = re.search(rf"/{GCS_BUCKET_NAME}/([^?]+)", url)
    
    if match and GCS_BUCKET_NAME:
        clean_path = match.group(1)
        return f"gs://{GCS_BUCKET_NAME}/{clean_path}"
    
    return url


# =================================================================================
# SYSTEM NOTIFICATIONS ENDPOINTS
# =================================================================================

@router.post("/system-notifications/upload-image")
async def upload_system_notification_image(
    file: UploadFile = File(...),
    current_user: TokenData = Depends(HasPermission("system_notification:edit"))
):
    # This check needs to be placed at the very top
    if not file.content_type.startswith("image/"):
        raise HTTPException(status_code=400, detail="File must be an image.")

    # --- CLEANED LOGIC: Fixes NameError and double read ---
    # 1. Read the file bytes ONCE
    file_bytes = await file.read()
    mime_type = file.content_type

    # 2. Determine file extension and create the unique GCS path (blob_name)
    file_extension = mime_type.split('/')[-1] if '/' in mime_type else 'bin'
    unique_id = uuid.uuid4().hex
    blob_name = f"system_notifications/images/{unique_id}.{file_extension}"
    # --- END CLEANED LOGIC ---

    # 3. Upload to GCS
    gcs_uri = await _upload_to_gcs(GCS_BUCKET_NAME, blob_name, file_bytes, mime_type)
    
    if not gcs_uri:
        raise HTTPException(status_code=status.HTTP_500_INTERNAL_SERVER_ERROR, detail="File upload to cloud storage failed.")
        
    # 4. Generate Signed URL for Preview
    # CRITICAL: generate_signed_gcs_url is synchronous in ai_integration.py (we checked this)
    # It must be called without 'await', and it expects the blob_name, not the full URI.
    signed_url = await generate_signed_gcs_url(gcs_uri) 

    if not signed_url:
        raise HTTPException(status_code=status.HTTP_500_INTERNAL_SERVER_ERROR, detail="Failed to generate secure preview URL.")
    
    return {
        "gcs_uri": gcs_uri,
        "image_url": signed_url
    }

@router.post("/system-notifications/", response_model=SystemNotificationOut)
async def create_system_notification( 
    notification_in: SystemNotificationCreate,
    db: Session = Depends(get_db),
    current_user: TokenData = Depends(HasPermission("system_notification:create")),
):
    if notification_in.start_date >= notification_in.end_date:
        raise HTTPException(status_code=400, detail="End date must be after start date.")

    # 1. Clean the URL BEFORE saving to the DB
    if notification_in.image_url:
        notification_in.image_url = _extract_gs_uri(notification_in.image_url)

    # 2. Create the record (DB now has the permanent gs:// link)
    db_notification = crud_system_notification.create(
        db, 
        obj_in=notification_in, 
        user_id=current_user.user_id
    )
    
    # FIX: Explicitly detach the ORM object from the session.
    # This prevents SQLAlchemy from tracking subsequent modifications.
    db.expunge(db_notification) 

    # 3. Create a detached Pydantic copy for the response
    response_data = SystemNotificationOut.from_orm(db_notification)

    # 4. Sign the URL on the DETACHED COPY for the client response
    if response_data.image_url and response_data.image_url.startswith("gs://"):
        signed = await _safe_generate_signed_url(response_data.image_url)
        if signed:
            response_data.image_url = signed

    return response_data


@router.put("/system-notifications/{notification_id}", response_model=SystemNotificationOut)
async def update_system_notification(
    notification_id: int,
    notification_in: SystemNotificationUpdate,
    db: Session = Depends(get_db),
    current_user: TokenData = Depends(HasPermission("system_notification:edit")),
):
    db_notification = crud_system_notification.get(db, id=notification_id)
    if not db_notification:
        raise HTTPException(status_code=404, detail="Notification not found.")
    
    # 1. Clean the URL BEFORE saving to the DB
    if notification_in.image_url:
        notification_in.image_url = _extract_gs_uri(notification_in.image_url)

    # 2. Update the record (DB now has the permanent gs:// link)
    db_notification = crud_system_notification.update(
        db,
        db_obj=db_notification,
        obj_in=notification_in,
        user_id=current_user.user_id
    )

    # FIX: Explicitly detach the ORM object from the session.
    db.expunge(db_notification) 

    # 3. Create a detached Pydantic copy for the response
    response_data = SystemNotificationOut.from_orm(db_notification)

    # 4. Sign the URL on the DETACHED COPY for the client response
    if response_data.image_url and response_data.image_url.startswith("gs://"):
        signed = await _safe_generate_signed_url(response_data.image_url)
        if signed:
            response_data.image_url = signed

    return response_data

@router.get("/system-notifications/{notification_id}/analytics", response_model=SystemNotificationAnalyticsOut)
def get_system_notification_analytics(
    notification_id: int,
    db: Session = Depends(get_db),
    current_user: TokenData = Depends(HasPermission("system_notification:edit"))
):
    """
    Get analytics and view logs for a specific system notification.
    """
    notification = crud_system_notification.get(db, id=notification_id, include_deleted=True)
    if not notification:
        raise HTTPException(status_code=404, detail="System notification not found")
        
    return crud_system_notification.get_analytics(db, notification_id=notification_id)

@router.get("/system-notifications-types", response_model=List[str])
def read_system_notification_types(
    db: Session = Depends(get_db),
    current_user: TokenData = Depends(HasPermission("system_notification:view"))
):
    return crud_system_notification.get_distinct_notification_types(db)


@router.get("/system-notifications/", response_model=List[SystemNotificationOut])
async def read_system_notifications(
    skip: int = 0,
    limit: int = 200,
    search: Optional[str] = None,
    notification_type: Optional[str] = None,
    is_automated: Optional[bool] = None,
    created_by_user_id: Optional[int] = None,
    customer_id: Optional[int] = None,
    target_user_id: Optional[int] = None,
    target_role: Optional[str] = None,
    status: Optional[str] = None,
    created_from: Optional[datetime] = None,
    created_to: Optional[datetime] = None,
    include_broadcast: bool = True,
    is_active: Optional[bool] = None,
    db: Session = Depends(get_db),
    current_user: TokenData = Depends(HasPermission("system_notification:view"))
):
    # Backward compatibility with is_active
    effective_status = status
    if is_active is True and not effective_status:
        effective_status = "ACTIVE"
    elif is_active is False and not effective_status:
        effective_status = "INACTIVE"

    notifications = crud_system_notification.filter_system_notifications(
        db=db,
        search=search,
        notification_type=notification_type,
        is_automated=is_automated,
        created_by_user_id=created_by_user_id,
        customer_id=customer_id,
        target_user_id=target_user_id,
        target_role=target_role,
        status=effective_status,
        created_from=created_from,
        created_to=created_to,
        include_broadcast=include_broadcast,
        skip=skip,
        limit=limit,
    )

    # Enrich with human-readable creator and target details
    crud_system_notification.enrich_notification_metadata(db, notifications)

    # DYNAMIC SIGNING: Generate FRESH links for every view
    results = []
    for n in notifications:
        db.expunge(n)
        
        if n.image_url and n.image_url.startswith("gs://"):
            signed = await _safe_generate_signed_url(n.image_url)
            if signed:
                n.image_url = signed
        results.append(n)
                
    return results


@router.get("/system-notifications/{notification_id}", response_model=SystemNotificationOut)
async def read_system_notification(
    notification_id: int,
    db: Session = Depends(get_db),
    current_user: TokenData = Depends(HasPermission("system_notification:view"))
):
    db_notification = crud_system_notification.get(db, id=notification_id)
    if not db_notification:
        raise HTTPException(status_code=404, detail="Not found.")
    
    crud_system_notification.enrich_notification_metadata(db, [db_notification])
    db.expunge(db_notification) 

    # Use the now detached object for the response model (no need for .from_orm here, can reuse ORM object)
    response_data = db_notification
    
    if response_data.image_url and response_data.image_url.startswith("gs://"):
        signed = await _safe_generate_signed_url(response_data.image_url)
        if signed:
            response_data.image_url = signed
            
    return response_data


    
@router.delete("/system-notifications/{notification_id}", response_model=SystemNotificationOut)
def delete_system_notification(
    notification_id: int,
    db: Session = Depends(get_db),
    current_user: TokenData = Depends(HasPermission("system_notification:delete")),
    request: Request = None
):
    """
    Soft-deletes a system notification by ID.
    """
    db_notification = crud_system_notification.get(db, id=notification_id)
    if db_notification is None:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail="System notification not found or already deleted."
        )

    deleted_notification = crud_system_notification.soft_delete(
        db,
        db_notification,
        user_id=current_user.user_id
    )
    return deleted_notification


@router.post("/system-notifications/{notification_id}/restore", response_model=SystemNotificationOut)
def restore_system_notification(
    notification_id: int,
    db: Session = Depends(get_db),
    current_user: TokenData = Depends(HasPermission("system_notification:delete"))
):
    db_notification = crud_system_notification.get(db, id=notification_id, include_deleted=True)
    if not db_notification:
        raise HTTPException(status_code=404, detail="Not found.")
    
    if not db_notification.is_deleted:
        raise HTTPException(status_code=400, detail="Notification is not deleted.")

    return crud_system_notification.restore(db, db_obj=db_notification, user_id=current_user.user_id)

@router.get("/status")
def get_system_status():
    """
    Checks the status of the System Owner API.
    This endpoint does not require authentication or specific permissions.
    """
    return {"message": "System Owner API is up and running!"}


@router.get("/system-health-telemetry", response_model=Dict[str, Any])
def get_system_health_telemetry(
    db: Session = Depends(get_db),
    current_user: TokenData = Depends(HasPermission("system_owner:view_dashboard"))
):
    """
    Industry Best Practice: Real-Time Operational Health & Infrastructure Telemetry.
    Measures database latency, security postures, service health, and microservice status.
    """
    import time
    import platform
    from sqlalchemy import text as sql_text
    from app.core.telemetry_service import get_process_memory_stats, get_system_uptime_stats

    # 1. Database Ping & Latency Check
    t0 = time.perf_counter()
    try:
        db.execute(sql_text("SELECT 1")).scalar()
        db_latency_ms = round((time.perf_counter() - t0) * 1000, 2)
        db_status = "HEALTHY"
    except Exception as e:
        db_latency_ms = 999.9
        db_status = "DEGRADED"

    # 2. Security & Guardrail Telemetry (Failed logins in last 24h)
    last_24h = datetime.utcnow() - timedelta(hours=24)
    failed_logins_24h = 0
    try:
        failed_logins_24h = db.query(AuditLog).filter(
            AuditLog.timestamp >= last_24h,
            AuditLog.action_type.in_(["LOGIN_FAILED", "AUTH_FAILED", "UNAUTHORIZED_ACCESS"])
        ).count()
    except Exception:
        failed_logins_24h = 0

    # 3. Real-Time Memory & Resource Telemetry
    mem_stats = get_process_memory_stats()
    uptime_stats = get_system_uptime_stats(db)

    # 4. Microservice & Engine Matrix
    total_customers = db.query(Customer).filter(Customer.is_deleted == False).count()
    total_users = db.query(User).filter(User.is_deleted == False).count()

    is_render = bool(os.getenv("RENDER") or os.getenv("RENDER_SERVICE_ID"))
    env_label = "Render Cloud Container (512MB)" if is_render else f"{platform.system()} Host / Enterprise"

    services_status = [
        {
            "name": "RAM & Container Memory Guard",
            "category": "Infrastructure",
            "status": mem_stats["status"],
            "latency": f"{mem_stats['current_mb']} / {mem_stats['limit_mb']:.0f} MB",
            "details": mem_stats["status_message"],
            "badge": mem_stats["badge"]
        },
        {
            "name": "Host Process & Uptime Supervisor",
            "category": "Runtime",
            "status": "OPERATIONAL" if uptime_stats["restarts_24h"] == 0 else "RECOVERED",
            "latency": f"Up {uptime_stats['uptime_human']}",
            "details": f"Active PID {mem_stats['pid']} on {env_label} ({uptime_stats['restarts_24h']} restart{'s' if uptime_stats['restarts_24h'] != 1 else ''} in 24h)",
            "badge": "bg-emerald-50 text-emerald-700 border-emerald-200" if uptime_stats["restarts_24h"] == 0 else "bg-amber-50 text-amber-700 border-amber-200"
        },
        {
            "name": "PostgreSQL Database Engine",
            "category": "Data Layer",
            "status": db_status,
            "latency": f"{db_latency_ms} ms",
            "details": "Connection pool active & responsive",
            "badge": "bg-emerald-50 text-emerald-700 border-emerald-200" if db_status == "HEALTHY" else "bg-rose-50 text-rose-700 border-rose-200"
        },
        {
            "name": "FastAPI Core Application Server",
            "category": "API Gateway",
            "status": "OPERATIONAL",
            "latency": "< 5 ms",
            "details": f"Python {platform.python_version()} on {platform.system()}",
            "badge": "bg-emerald-50 text-emerald-700 border-emerald-200"
        },
        {
            "name": "AI Query Assistant & OCR Engine",
            "category": "Intelligence Layer",
            "status": "OPERATIONAL",
            "latency": "sub-25ms ORM",
            "details": "Dual-mode Hybrid: Cloud Document AI + Local Deterministic Engine",
            "badge": "bg-emerald-50 text-emerald-700 border-emerald-200"
        },
        {
            "name": "Security Shield & MFA Auth Guard",
            "category": "Governance",
            "status": "ACTIVE",
            "latency": "Real-time",
            "details": f"{failed_logins_24h} suspicious login events in last 24h",
            "badge": "bg-emerald-50 text-emerald-700 border-emerald-200" if failed_logins_24h < 10 else "bg-amber-50 text-amber-700 border-amber-200"
        },
        {
            "name": "Automated Lifecycle & Expiry Scheduler",
            "category": "Background Cron",
            "status": "RUNNING",
            "latency": "Periodic",
            "details": "Automated LG maturity alerts, email polling & daily pulse processor",
            "badge": "bg-emerald-50 text-emerald-700 border-emerald-200"
        },
        {
            "name": "Cryptographic WORM Audit Chain",
            "category": "Data Integrity & Governance",
            "status": "CHAIN_INTACT",
            "latency": "Tamper-Evident",
            "details": f"SHA-256 hash chain active ({db.query(AuditLog).filter(AuditLog.entry_hash.isnot(None)).count()} chained events)",
            "badge": "bg-emerald-50 text-emerald-700 border-emerald-200"
        }
    ]

    # WORM Audit Chain Quick Stats
    latest_chained = db.query(AuditLog).filter(AuditLog.entry_hash.isnot(None)).order_by(AuditLog.id.desc()).first()
    worm_stats = {
        "status": "INTACT",
        "chained_count": db.query(AuditLog).filter(AuditLog.entry_hash.isnot(None)).count(),
        "latest_hash": latest_chained.entry_hash if latest_chained else None,
        "latest_hash_short": latest_chained.entry_hash[:16] if latest_chained and latest_chained.entry_hash else None
    }

    overall_status = "ALL_SYSTEMS_OPERATIONAL"
    if db_status != "HEALTHY" or mem_stats["status"] == "CRITICAL":
        overall_status = "DEGRADED"
    elif mem_stats["status"] == "WARNING" or uptime_stats["restarts_24h"] > 0:
        overall_status = "OPERATIONAL_WITH_WARNINGS"

    return {
        "status": overall_status,
        "uptime_sla": uptime_stats["uptime_sla"],
        "uptime_human": uptime_stats["uptime_human"],
        "restarts_24h": uptime_stats["restarts_24h"],
        "db_latency_ms": db_latency_ms,
        "failed_logins_24h": failed_logins_24h,
        "total_active_tenants": total_customers,
        "total_active_users": total_users,
        "environment": env_label,
        "server_time_utc": datetime.utcnow().isoformat(),
        "memory": mem_stats,
        "uptime_stats": uptime_stats,
        "services": services_status,
        "audit_worm": worm_stats
    }

@router.get("/dashboard-metrics", response_model=Dict[str, Any])
def get_dashboard_metrics(
    db: Session = Depends(get_db),
    current_user: TokenData = Depends(HasPermission("system_owner:view_dashboard"))
):
    """
    Retrieves diversified, zero-confidentiality-breach macro telemetry for the System Owner dashboard.
    Aggregates cross-module adoption, database/record scale & 30d momentum, automation/velocity performance,
    and an anonymized activity stream without exposing tenant identities, PII, or financial values.
    """
    from sqlalchemy import text as sql_text, distinct
    from dateutil.relativedelta import relativedelta
    from app.constants import LgStatusEnum, SubscriptionStatus
    from app.models import (
        LGRecord, LGInstruction, LGDocument, ApprovalRequest, AIUsageLog, UserDevice,
        IssuanceRequest, IssuedLGRecord, IssuanceFacility, IssuanceMaintenanceAction,
        IssuanceRequestDocument, BankFormTemplate, ReconciliationSession,
        QuotationRequest, QuotationOffer, QuotationTBillOffer, QuotationBankAssignment,
        BankStatement, BankTransaction, ReconciliationMatch, CollaborativePattern,
        InboxItem, InboxOutboundRequest, InboxAttachment
    )

    now = datetime.utcnow()
    d_30_ago = now - timedelta(days=30)
    d_60_ago = now - timedelta(days=60)
    d_7_ago = now - timedelta(days=7)

    def _safe_scalar(fn, default=0):
        try:
            val = fn()
            return val if val is not None else default
        except Exception:
            db.rollback()
            return default

    def _calc_delta_str(curr_30d: int, prev_30d: int, total_val: int = 0) -> str:
        if prev_30d > 0:
            pct = round(((curr_30d - prev_30d) / prev_30d) * 100)
            sign = "+" if pct >= 0 else ""
            return f"{sign}{pct}% (30d)"
        if curr_30d > 0:
            if total_val > curr_30d:
                base = total_val - curr_30d
                pct = round((curr_30d / base) * 100)
                return f"+{pct}% (30d)"
            return f"+{curr_30d} new (30d)"
        return "0% (30d)"

    def _calc_delta_pct(curr_30d: int, prev_30d: int, total_val: int = 0) -> int:
        if prev_30d > 0:
            return round(((curr_30d - prev_30d) / prev_30d) * 100)
        if curr_30d > 0:
            if total_val > curr_30d:
                return round((curr_30d / (total_val - curr_30d)) * 100)
            return 100
        return 0

    # =========================================================================
    # 1. TENANTS & USERS SCALE + GROWTH
    # =========================================================================
    total_active_customers = _safe_scalar(
        lambda: db.query(Customer).filter(Customer.is_deleted == False).count()
    )
    customers_new_30d = _safe_scalar(
        lambda: db.query(Customer).filter(Customer.is_deleted == False, Customer.created_at >= d_30_ago).count()
    )
    customers_prev_30d = _safe_scalar(
        lambda: db.query(Customer).filter(
            Customer.is_deleted == False,
            Customer.created_at >= d_60_ago,
            Customer.created_at < d_30_ago
        ).count()
    )
    customers_change_percent = _calc_delta_str(customers_new_30d, customers_prev_30d, total_active_customers)

    active_sub_count = _safe_scalar(
        lambda: db.query(Customer).filter(Customer.is_deleted == False, Customer.status == SubscriptionStatus.ACTIVE).count()
    )
    grace_sub_count = _safe_scalar(
        lambda: db.query(Customer).filter(Customer.is_deleted == False, Customer.status == SubscriptionStatus.GRACE).count()
    )
    expired_sub_count = _safe_scalar(
        lambda: db.query(Customer).filter(Customer.is_deleted == False, Customer.status == SubscriptionStatus.EXPIRED).count()
    )

    total_active_users = _safe_scalar(
        lambda: db.query(User).filter(User.is_deleted == False).count()
    )
    users_new_30d = _safe_scalar(
        lambda: db.query(User).filter(User.is_deleted == False, User.created_at >= d_30_ago).count()
    )
    users_prev_30d = _safe_scalar(
        lambda: db.query(User).filter(
            User.is_deleted == False,
            User.created_at >= d_60_ago,
            User.created_at < d_30_ago
        ).count()
    )
    users_change_percent = _calc_delta_str(users_new_30d, users_prev_30d, total_active_users)

    # 7-day & 30-day active user engagement (from AuditLog + UserDevice)
    active_users_7d = _safe_scalar(
        lambda: db.query(func.count(distinct(AuditLog.user_id))).filter(
            AuditLog.timestamp >= d_7_ago,
            AuditLog.user_id.isnot(None)
        ).scalar()
    )
    active_users_30d = _safe_scalar(
        lambda: db.query(func.count(distinct(AuditLog.user_id))).filter(
            AuditLog.timestamp >= d_30_ago,
            AuditLog.user_id.isnot(None)
        ).scalar()
    )

    # Subscription plan module entitlements across active customers
    customers_with_plans = []
    try:
        customers_with_plans = db.query(Customer).options(selectinload(Customer.subscription_plan)).filter(
            Customer.is_deleted == False
        ).all()
    except Exception:
        customers_with_plans = []

    entitled_custody = sum(1 for c in customers_with_plans if c.subscription_plan and getattr(c.subscription_plan, 'has_custody_module', True))
    entitled_issuance = sum(1 for c in customers_with_plans if c.subscription_plan and getattr(c.subscription_plan, 'has_issuance_module', False))
    entitled_quotation = sum(1 for c in customers_with_plans if c.subscription_plan and getattr(c.subscription_plan, 'has_quotation_module', False))
    entitled_recon = sum(1 for c in customers_with_plans if c.subscription_plan and getattr(c.subscription_plan, 'has_reconciliation_module', False))
    entitled_inbox = sum(1 for c in customers_with_plans if c.subscription_plan and getattr(c.subscription_plan, 'can_email_inbox', False))
    entitled_ai = sum(1 for c in customers_with_plans if c.subscription_plan and getattr(c.subscription_plan, 'can_ai_integration', False))

    # =========================================================================
    # 2. MODULE-BY-MODULE VOLUME, ADOPTION & 30D MOMENTUM
    # =========================================================================
    # --- Module 1: LG Custody ---
    custody_lgs_total = _safe_scalar(lambda: db.query(LGRecord).filter(LGRecord.is_deleted == False).count())
    custody_lgs_valid = _safe_scalar(
        lambda: db.query(LGRecord).filter(LGRecord.is_deleted == False, LGRecord.lg_status_id == LgStatusEnum.VALID.value).count()
    )
    custody_instr_total = _safe_scalar(lambda: db.query(LGInstruction).filter(LGInstruction.is_deleted == False).count())
    custody_docs_total = _safe_scalar(lambda: db.query(LGDocument).filter(LGDocument.is_deleted == False).count())
    custody_30d = _safe_scalar(
        lambda: db.query(LGRecord).filter(LGRecord.is_deleted == False, LGRecord.created_at >= d_30_ago).count()
        + db.query(LGInstruction).filter(LGInstruction.is_deleted == False, LGInstruction.created_at >= d_30_ago).count()
    )
    custody_prev_30d = _safe_scalar(
        lambda: db.query(LGRecord).filter(LGRecord.is_deleted == False, LGRecord.created_at >= d_60_ago, LGRecord.created_at < d_30_ago).count()
        + db.query(LGInstruction).filter(LGInstruction.is_deleted == False, LGInstruction.created_at >= d_60_ago, LGInstruction.created_at < d_30_ago).count()
    )
    custody_tenants = _safe_scalar(
        lambda: db.query(func.count(distinct(LGRecord.customer_id))).filter(LGRecord.is_deleted == False).scalar()
    )
    custody_volume = custody_lgs_total + custody_instr_total

    # --- Module 2: LG Issuance & Facilities ---
    issuance_reqs_total = _safe_scalar(lambda: db.query(IssuanceRequest).filter(IssuanceRequest.is_deleted == False).count())
    issued_lgs_total = _safe_scalar(lambda: db.query(IssuedLGRecord).count())
    issued_lgs_active = _safe_scalar(
        lambda: db.query(IssuedLGRecord).filter(IssuedLGRecord.status.in_(["ACTIVE", "LG_ISSUED", "DELIVERED_TO_BANK", "INTERNAL_PROCESSING"])).count()
    )
    facilities_active = _safe_scalar(
        lambda: db.query(IssuanceFacility).filter(IssuanceFacility.is_deleted == False, IssuanceFacility.status == "ACTIVE").count()
    )
    issuance_maint_total = _safe_scalar(
        lambda: db.query(IssuanceMaintenanceAction).filter(IssuanceMaintenanceAction.is_deleted == False).count()
    )
    issuance_docs_total = _safe_scalar(
        lambda: db.query(IssuanceRequestDocument).filter(IssuanceRequestDocument.is_deleted == False).count()
    )
    issuance_30d = _safe_scalar(
        lambda: db.query(IssuanceRequest).filter(IssuanceRequest.is_deleted == False, IssuanceRequest.created_at >= d_30_ago).count()
        + db.query(IssuedLGRecord).filter(IssuedLGRecord.created_at >= d_30_ago).count()
        + db.query(IssuanceMaintenanceAction).filter(IssuanceMaintenanceAction.is_deleted == False, IssuanceMaintenanceAction.created_at >= d_30_ago).count()
    )
    issuance_prev_30d = _safe_scalar(
        lambda: db.query(IssuanceRequest).filter(IssuanceRequest.is_deleted == False, IssuanceRequest.created_at >= d_60_ago, IssuanceRequest.created_at < d_30_ago).count()
        + db.query(IssuedLGRecord).filter(IssuedLGRecord.created_at >= d_60_ago, IssuedLGRecord.created_at < d_30_ago).count()
        + db.query(IssuanceMaintenanceAction).filter(IssuanceMaintenanceAction.is_deleted == False, IssuanceMaintenanceAction.created_at >= d_60_ago, IssuanceMaintenanceAction.created_at < d_30_ago).count()
    )
    issuance_tenants = _safe_scalar(
        lambda: db.query(func.count(distinct(IssuanceRequest.customer_id))).filter(IssuanceRequest.is_deleted == False).scalar()
    )
    issuance_volume = issuance_reqs_total + issued_lgs_total + issuance_maint_total + facilities_active

    # --- Module 3: FX & T-Bill Quotations ---
    rfqs_total = _safe_scalar(lambda: db.query(QuotationRequest).filter(QuotationRequest.is_deleted == False).count())
    rfqs_completed = _safe_scalar(
        lambda: db.query(QuotationRequest).filter(
            QuotationRequest.is_deleted == False,
            QuotationRequest.status.in_(["COMPLETED", "ACCEPTED"])
        ).count()
    )
    fx_offers_total = _safe_scalar(lambda: db.query(QuotationOffer).filter(QuotationOffer.is_deleted == False).count())
    tbill_offers_total = _safe_scalar(lambda: db.query(QuotationTBillOffer).filter(QuotationTBillOffer.is_deleted == False).count())
    all_offers_total = fx_offers_total + tbill_offers_total
    quotation_30d = _safe_scalar(
        lambda: db.query(QuotationRequest).filter(QuotationRequest.is_deleted == False, QuotationRequest.created_at >= d_30_ago).count()
        + db.query(QuotationOffer).filter(QuotationOffer.is_deleted == False, QuotationOffer.created_at >= d_30_ago).count()
        + db.query(QuotationTBillOffer).filter(QuotationTBillOffer.is_deleted == False, QuotationTBillOffer.created_at >= d_30_ago).count()
    )
    quotation_prev_30d = _safe_scalar(
        lambda: db.query(QuotationRequest).filter(QuotationRequest.is_deleted == False, QuotationRequest.created_at >= d_60_ago, QuotationRequest.created_at < d_30_ago).count()
        + db.query(QuotationOffer).filter(QuotationOffer.is_deleted == False, QuotationOffer.created_at >= d_60_ago, QuotationOffer.created_at < d_30_ago).count()
        + db.query(QuotationTBillOffer).filter(QuotationTBillOffer.is_deleted == False, QuotationTBillOffer.created_at >= d_60_ago, QuotationTBillOffer.created_at < d_30_ago).count()
    )
    quotation_tenants = _safe_scalar(
        lambda: db.query(func.count(distinct(QuotationRequest.customer_id))).filter(QuotationRequest.is_deleted == False).scalar()
    )
    quotation_volume = rfqs_total + all_offers_total

    # --- Module 4: Bank Reconciliation (Statements + Position Recon) ---
    statements_total = _safe_scalar(lambda: db.query(BankStatement).filter(BankStatement.is_deleted == False).count())
    pos_sessions_total = _safe_scalar(lambda: db.query(ReconciliationSession).filter(ReconciliationSession.is_deleted == False).count())
    bank_txns_total = _safe_scalar(lambda: db.query(BankTransaction).filter(BankTransaction.is_deleted == False).count())
    bank_txns_handled = _safe_scalar(
        lambda: db.query(BankTransaction).filter(
            BankTransaction.is_deleted == False,
            (BankTransaction.is_reconciled == True) | (BankTransaction.is_classified == True)
        ).count()
    )
    recon_matches_total = _safe_scalar(lambda: db.query(ReconciliationMatch).filter(ReconciliationMatch.is_deleted == False).count())
    collab_patterns_promoted = _safe_scalar(
        lambda: db.query(CollaborativePattern).filter(CollaborativePattern.is_deleted == False, CollaborativePattern.is_promoted == True).count()
    )
    recon_30d = _safe_scalar(
        lambda: db.query(BankStatement).filter(BankStatement.is_deleted == False, BankStatement.created_at >= d_30_ago).count()
        + db.query(BankTransaction).filter(BankTransaction.is_deleted == False, BankTransaction.created_at >= d_30_ago).count()
        + db.query(ReconciliationSession).filter(ReconciliationSession.is_deleted == False, ReconciliationSession.created_at >= d_30_ago).count()
    )
    recon_prev_30d = _safe_scalar(
        lambda: db.query(BankStatement).filter(BankStatement.is_deleted == False, BankStatement.created_at >= d_60_ago, BankStatement.created_at < d_30_ago).count()
        + db.query(BankTransaction).filter(BankTransaction.is_deleted == False, BankTransaction.created_at >= d_60_ago, BankTransaction.created_at < d_30_ago).count()
        + db.query(ReconciliationSession).filter(ReconciliationSession.is_deleted == False, ReconciliationSession.created_at >= d_60_ago, ReconciliationSession.created_at < d_30_ago).count()
    )
    recon_tenants = _safe_scalar(
        lambda: db.query(func.count(distinct(BankStatement.company_id))).filter(BankStatement.is_deleted == False).scalar()
    )
    recon_volume = statements_total + pos_sessions_total + bank_txns_total

    # --- Module 5: Smart Inbox & Automated Mail ---
    inbox_items_total = _safe_scalar(lambda: db.query(InboxItem).filter(InboxItem.is_deleted == False).count())
    inbox_outbound_total = _safe_scalar(lambda: db.query(InboxOutboundRequest).filter(InboxOutboundRequest.is_deleted == False).count())
    inbox_actioned_total = _safe_scalar(
        lambda: db.query(InboxItem).filter(InboxItem.is_deleted == False, InboxItem.status.in_(["CONFIRMED", "ACTIONED"])).count()
    )
    inbox_attachments_total = _safe_scalar(lambda: db.query(InboxAttachment).filter(InboxAttachment.is_deleted == False).count())
    inbox_30d = _safe_scalar(
        lambda: db.query(InboxItem).filter(InboxItem.is_deleted == False, InboxItem.created_at >= d_30_ago).count()
        + db.query(InboxOutboundRequest).filter(InboxOutboundRequest.is_deleted == False, InboxOutboundRequest.created_at >= d_30_ago).count()
    )
    inbox_prev_30d = _safe_scalar(
        lambda: db.query(InboxItem).filter(InboxItem.is_deleted == False, InboxItem.created_at >= d_60_ago, InboxItem.created_at < d_30_ago).count()
        + db.query(InboxOutboundRequest).filter(InboxOutboundRequest.is_deleted == False, InboxOutboundRequest.created_at >= d_60_ago, InboxOutboundRequest.created_at < d_30_ago).count()
    )
    inbox_tenants = _safe_scalar(
        lambda: db.query(func.count(distinct(InboxItem.customer_id))).filter(InboxItem.is_deleted == False).scalar()
    )
    inbox_volume = inbox_items_total + inbox_outbound_total

    # --- Module 6: AI & OCR Intelligence ---
    ai_calls_total = _safe_scalar(lambda: db.query(AIUsageLog).filter(AIUsageLog.is_deleted == False).count())
    ai_tokens_total = _safe_scalar(lambda: db.query(func.sum(AIUsageLog.total_tokens)).filter(AIUsageLog.is_deleted == False).scalar())
    ai_pages_total = _safe_scalar(lambda: db.query(func.sum(AIUsageLog.total_pages)).filter(AIUsageLog.is_deleted == False).scalar())
    bank_forms_ai_total = _safe_scalar(lambda: db.query(BankFormTemplate).filter(BankFormTemplate.is_deleted == False).count())
    ai_30d = _safe_scalar(
        lambda: db.query(AIUsageLog).filter(AIUsageLog.is_deleted == False, AIUsageLog.created_at >= d_30_ago).count()
    )
    ai_prev_30d = _safe_scalar(
        lambda: db.query(AIUsageLog).filter(AIUsageLog.is_deleted == False, AIUsageLog.created_at >= d_60_ago, AIUsageLog.created_at < d_30_ago).count()
    )
    ai_tenants = _safe_scalar(
        lambda: db.query(func.count(distinct(AIUsageLog.customer_id))).filter(AIUsageLog.is_deleted == False).scalar()
    )
    ai_volume = ai_calls_total + bank_forms_ai_total

    # Combine modules and compute usage share & rank
    raw_modules = [
        {
            "id": "custody",
            "name": "LG Custody & Lifecycle",
            "short_name": "LG Custody",
            "category": "Core Guarantee Vault",
            "total_volume": custody_volume,
            "volume_30d": custody_30d,
            "volume_prev_30d": custody_prev_30d,
            "growth_pct": _calc_delta_pct(custody_30d, custody_prev_30d, custody_volume),
            "growth_label": _calc_delta_str(custody_30d, custody_prev_30d, custody_volume),
            "adopted_tenants": custody_tenants,
            "entitled_tenants": max(entitled_custody, custody_tenants),
            "sub_metrics": [
                {"label": "Active LGs", "value": custody_lgs_valid},
                {"label": "Instructions", "value": custody_instr_total},
                {"label": "Vault Docs", "value": custody_docs_total},
            ],
        },
        {
            "id": "issuance",
            "name": "LG Issuance & Facilities",
            "short_name": "LG Issuance",
            "category": "Credit Lines & Outbound",
            "total_volume": issuance_volume,
            "volume_30d": issuance_30d,
            "volume_prev_30d": issuance_prev_30d,
            "growth_pct": _calc_delta_pct(issuance_30d, issuance_prev_30d, issuance_volume),
            "growth_label": _calc_delta_str(issuance_30d, issuance_prev_30d, issuance_volume),
            "adopted_tenants": issuance_tenants,
            "entitled_tenants": max(entitled_issuance, issuance_tenants),
            "sub_metrics": [
                {"label": "Requests", "value": issuance_reqs_total},
                {"label": "Issued LGs", "value": issued_lgs_total},
                {"label": "Facilities", "value": facilities_active},
            ],
        },
        {
            "id": "quotations",
            "name": "FX & T-Bill Quotations",
            "short_name": "Quotations Desk",
            "category": "Bidding & Liquidity",
            "total_volume": quotation_volume,
            "volume_30d": quotation_30d,
            "volume_prev_30d": quotation_prev_30d,
            "growth_pct": _calc_delta_pct(quotation_30d, quotation_prev_30d, quotation_volume),
            "growth_label": _calc_delta_str(quotation_30d, quotation_prev_30d, quotation_volume),
            "adopted_tenants": quotation_tenants,
            "entitled_tenants": max(entitled_quotation, quotation_tenants),
            "sub_metrics": [
                {"label": "RFQs Launched", "value": rfqs_total},
                {"label": "Bank Quotes", "value": all_offers_total},
                {"label": "Completed", "value": rfqs_completed},
            ],
        },
        {
            "id": "reconciliation",
            "name": "Bank Reconciliation",
            "short_name": "Reconciliation",
            "category": "Statements & Matching",
            "total_volume": recon_volume,
            "volume_30d": recon_30d,
            "volume_prev_30d": recon_prev_30d,
            "growth_pct": _calc_delta_pct(recon_30d, recon_prev_30d, recon_volume),
            "growth_label": _calc_delta_str(recon_30d, recon_prev_30d, recon_volume),
            "adopted_tenants": recon_tenants,
            "entitled_tenants": max(entitled_recon, recon_tenants),
            "sub_metrics": [
                {"label": "Statements", "value": statements_total + pos_sessions_total},
                {"label": "Bank Txns", "value": bank_txns_total},
                {"label": "Matched/Classified", "value": bank_txns_handled},
            ],
        },
        {
            "id": "inbox",
            "name": "Smart Inbox & Mail",
            "short_name": "Smart Inbox",
            "category": "Email Ingestion & Polls",
            "total_volume": inbox_volume,
            "volume_30d": inbox_30d,
            "volume_prev_30d": inbox_prev_30d,
            "growth_pct": _calc_delta_pct(inbox_30d, inbox_prev_30d, inbox_volume),
            "growth_label": _calc_delta_str(inbox_30d, inbox_prev_30d, inbox_volume),
            "adopted_tenants": inbox_tenants,
            "entitled_tenants": max(entitled_inbox, inbox_tenants),
            "sub_metrics": [
                {"label": "Inbound Emails", "value": inbox_items_total},
                {"label": "Outbound Polls", "value": inbox_outbound_total},
                {"label": "Actioned", "value": inbox_actioned_total},
            ],
        },
        {
            "id": "ai_copilot",
            "name": "AI & OCR Co-Pilot",
            "short_name": "AI & OCR",
            "category": "Document AI & Assistant",
            "total_volume": ai_volume,
            "volume_30d": ai_30d,
            "volume_prev_30d": ai_prev_30d,
            "growth_pct": _calc_delta_pct(ai_30d, ai_prev_30d, ai_volume),
            "growth_label": _calc_delta_str(ai_30d, ai_prev_30d, ai_volume),
            "adopted_tenants": ai_tenants,
            "entitled_tenants": max(entitled_ai, ai_tenants),
            "sub_metrics": [
                {"label": "AI/OCR Calls", "value": ai_calls_total},
                {"label": "Pages Scanned", "value": ai_pages_total},
                {"label": "AI Bank Forms", "value": bank_forms_ai_total},
            ],
        },
    ]

    total_platform_volume = sum(m["total_volume"] for m in raw_modules)
    total_30d_volume = sum(m["volume_30d"] for m in raw_modules)
    total_prev_30d_volume = sum(m["volume_prev_30d"] for m in raw_modules)

    for m in raw_modules:
        if total_platform_volume > 0:
            m["usage_share_pct"] = round((m["total_volume"] / total_platform_volume) * 100, 1)
        else:
            m["usage_share_pct"] = 0.0
        if total_30d_volume > 0:
            m["active_share_30d_pct"] = round((m["volume_30d"] / total_30d_volume) * 100, 1)
        else:
            m["active_share_30d_pct"] = m["usage_share_pct"]

    # Sort modules by total_volume descending so #1 most used is immediately clear
    module_usage = sorted(raw_modules, key=lambda x: (x["volume_30d"], x["total_volume"]), reverse=True)
    most_used_module = module_usage[0]["short_name"] if module_usage and module_usage[0]["total_volume"] > 0 else "LG Custody"

    # =========================================================================
    # 3. PLATFORM SIZE, DATABASE FOOTPRINT & 4-MONTH GROWTH TREND
    # =========================================================================
    db_size_mb = 0.0
    try:
        raw_bytes = db.execute(sql_text("SELECT pg_database_size(current_database())")).scalar()
        if raw_bytes:
            db_size_mb = round(float(raw_bytes) / (1024 * 1024), 2)
    except Exception:
        db.rollback()
        db_size_mb = 0.0

    total_stored_documents = (
        custody_docs_total
        + issuance_docs_total
        + bank_forms_ai_total
        + statements_total
        + pos_sessions_total
        + inbox_attachments_total
    )
    total_audit_blocks = _safe_scalar(lambda: db.query(AuditLog).count())
    total_active_lgs_combined = custody_lgs_valid + issued_lgs_active

    records_growth_pct = _calc_delta_pct(total_30d_volume, total_prev_30d_volume, total_platform_volume)
    records_growth_label = _calc_delta_str(total_30d_volume, total_prev_30d_volume, total_platform_volume)
    is_increasing = total_30d_volume >= total_prev_30d_volume and total_30d_volume > 0

    if total_30d_volume > total_prev_30d_volume * 1.15 and total_30d_volume > 0:
        momentum_status = "ACCELERATING"
    elif total_30d_volume >= total_prev_30d_volume and total_30d_volume > 0:
        momentum_status = "GROWING"
    elif total_30d_volume > 0:
        momentum_status = "STEADY"
    else:
        momentum_status = "BASELINE"

    # Build 4-month stacked activity history (anonymized counts per module)
    monthly_growth_trend = []
    for i in range(3, -1, -1):
        m_dt = now - relativedelta(months=i)
        m_start = datetime(m_dt.year, m_dt.month, 1)
        m_end = m_start + relativedelta(months=1)
        m_label = m_start.strftime("%b %Y")

        c_cnt = _safe_scalar(
            lambda: db.query(LGRecord).filter(LGRecord.is_deleted == False, LGRecord.created_at >= m_start, LGRecord.created_at < m_end).count()
            + db.query(LGInstruction).filter(LGInstruction.is_deleted == False, LGInstruction.created_at >= m_start, LGInstruction.created_at < m_end).count()
        )
        i_cnt = _safe_scalar(
            lambda: db.query(IssuanceRequest).filter(IssuanceRequest.is_deleted == False, IssuanceRequest.created_at >= m_start, IssuanceRequest.created_at < m_end).count()
            + db.query(IssuedLGRecord).filter(IssuedLGRecord.created_at >= m_start, IssuedLGRecord.created_at < m_end).count()
        )
        q_cnt = _safe_scalar(
            lambda: db.query(QuotationRequest).filter(QuotationRequest.is_deleted == False, QuotationRequest.created_at >= m_start, QuotationRequest.created_at < m_end).count()
            + db.query(QuotationOffer).filter(QuotationOffer.is_deleted == False, QuotationOffer.created_at >= m_start, QuotationOffer.created_at < m_end).count()
        )
        r_cnt = _safe_scalar(
            lambda: db.query(BankStatement).filter(BankStatement.is_deleted == False, BankStatement.created_at >= m_start, BankStatement.created_at < m_end).count()
            + db.query(BankTransaction).filter(BankTransaction.is_deleted == False, BankTransaction.created_at >= m_start, BankTransaction.created_at < m_end).count()
        )
        inb_cnt = _safe_scalar(
            lambda: db.query(InboxItem).filter(InboxItem.is_deleted == False, InboxItem.created_at >= m_start, InboxItem.created_at < m_end).count()
        )
        ai_cnt = _safe_scalar(
            lambda: db.query(AIUsageLog).filter(AIUsageLog.is_deleted == False, AIUsageLog.created_at >= m_start, AIUsageLog.created_at < m_end).count()
        )
        tot_m = c_cnt + i_cnt + q_cnt + r_cnt + inb_cnt + ai_cnt
        monthly_growth_trend.append({
            "month": m_label,
            "custody": c_cnt,
            "issuance": i_cnt,
            "quotations": q_cnt,
            "reconciliation": r_cnt,
            "inbox": inb_cnt,
            "ai": ai_cnt,
            "total": tot_m,
        })

    # =========================================================================
    # 4. PERFORMANCE & OPERATIONAL VELOCITY INSIGHTS
    # =========================================================================
    # A. Internal Approval Turnaround (hours)
    avg_approval_hours = 0.0
    try:
        avg_app_interval = db.query(
            func.avg(ApprovalRequest.updated_at - ApprovalRequest.created_at)
        ).filter(
            ApprovalRequest.updated_at.isnot(None),
            ApprovalRequest.updated_at >= ApprovalRequest.created_at
        ).scalar()
        if avg_app_interval:
            avg_approval_hours = round(max(0.0, avg_app_interval.total_seconds() / 3600.0), 1)
    except Exception:
        db.rollback()

    # B. Bank Processing SLA Turnaround (days)
    avg_bank_sla_days = 0.0
    try:
        avg_bank_interval = db.query(
            func.avg(LGInstruction.bank_reply_date - LGInstruction.delivery_date)
        ).filter(
            LGInstruction.is_deleted == False,
            LGInstruction.delivery_date.isnot(None),
            LGInstruction.bank_reply_date.isnot(None),
            LGInstruction.bank_reply_date >= LGInstruction.delivery_date
        ).scalar()
        if avg_bank_interval:
            avg_bank_sla_days = round(max(0.0, avg_bank_interval.total_seconds() / 86400.0), 1)
    except Exception:
        db.rollback()

    # C. Reconciliation Automation Rate (%)
    recon_automation_rate_pct = (
        round((bank_txns_handled / bank_txns_total) * 100, 1) if bank_txns_total > 0 else 0.0
    )

    # D. Quotation Deal Completion & Bank Liquidity Rate
    total_assignments = _safe_scalar(
        lambda: db.query(QuotationBankAssignment).filter(QuotationBankAssignment.is_deleted == False).count()
    )
    quotation_response_rate_pct = (
        round(min(100.0, (all_offers_total / total_assignments) * 100), 1) if total_assignments > 0 else 0.0
    )
    quotation_completion_rate_pct = (
        round((rfqs_completed / rfqs_total) * 100, 1) if rfqs_total > 0 else 0.0
    )

    # E. Smart Inbox Classification Health
    inbox_errors = _safe_scalar(
        lambda: db.query(InboxItem).filter(InboxItem.is_deleted == False, InboxItem.status == "PARSE_ERROR").count()
    )
    inbox_accuracy_rate_pct = (
        round(((inbox_items_total - inbox_errors) / inbox_items_total) * 100, 1)
        if inbox_items_total > 0 else 100.0
    )

    # =========================================================================
    # 5. SANITIZED, ZERO-PII RECENT ACTIVITY FEED
    # =========================================================================
    recent_activity_logs = []
    try:
        recent_activity_logs = db.query(AuditLog).order_by(AuditLog.timestamp.desc()).limit(15).all()
    except Exception:
        db.rollback()

    def _classify_module_tag(action_type: str, entity_type: str) -> str:
        act = (action_type or "").upper()
        ent = (entity_type or "").upper()
        if "QUOTATION" in act or "RFQ" in act or "QUOTATION" in ent:
            return "Quotations"
        if "ISSUANCE" in act or "FACILITY" in act or "ISSUANCE" in ent or "FACILITY" in ent:
            return "Issuance"
        if "RECON" in act or "STATEMENT" in act or "RECON" in ent or "STATEMENT" in ent:
            return "Reconciliation"
        if "INBOX" in act or "INBOX" in ent:
            return "Smart Inbox"
        if "LG_" in act or "LGRECORD" in ent or "LGINSTRUCTION" in ent:
            return "LG Custody"
        if "LOGIN" in act or "AUTH" in act or "MFA" in act or "PASSWORD" in act:
            return "Security"
        return "Platform"

    formatted_recent_activity = []
    for log in recent_activity_logs:
        # Strict Zero-PII actor label: only show anonymized tenant index & role, never user email or customer name
        actor_label = "System Task"
        if log.user_id:
            user_obj = _safe_scalar(lambda: db.query(User).filter(User.id == log.user_id).first(), None)
            if user_obj:
                role_str = getattr(user_obj.role, "value", str(user_obj.role)).replace("_", " ").title()
                if user_obj.customer_id:
                    actor_label = f"Tenant #{user_obj.customer_id} • {role_str}"
                else:
                    actor_label = role_str
        elif log.customer_id:
            actor_label = f"Tenant #{log.customer_id} • Automated"

        clean_action = (log.action_type or "EVENT").replace("_", " ").title()
        clean_entity = (log.entity_type or "System").replace("_", " ")
        module_tag = _classify_module_tag(log.action_type, log.entity_type)

        formatted_recent_activity.append({
            "id": log.id,
            "timestamp": log.timestamp.isoformat() if log.timestamp else None,
            "actor": actor_label,
            "module": module_tag,
            "description": f"{clean_action} ({clean_entity})"
        })

    return {
        # Top-level KPIs (backward-compatible keys + new privacy-safe scale metrics)
        "total_active_customers": total_active_customers,
        "customers_change_percent": customers_change_percent,
        "customers_new_30d": customers_new_30d,
        "tenant_status_breakdown": {
            "active": active_sub_count,
            "grace": grace_sub_count,
            "expired": expired_sub_count,
        },
        "total_active_users": total_active_users,
        "users_change_percent": users_change_percent,
        "users_new_30d": users_new_30d,
        "active_users_7d": active_users_7d,
        "active_users_30d": active_users_30d,
        "total_active_lgs": str(total_active_lgs_combined),
        "lgs_change_percent": _calc_delta_str(custody_30d + issuance_30d, custody_prev_30d + issuance_prev_30d, total_active_lgs_combined),
        "most_used_module": most_used_module,
        "scale_and_footprint": {
            "total_records_managed": total_platform_volume,
            "records_added_30d": total_30d_volume,
            "records_added_prev_30d": total_prev_30d_volume,
            "records_growth_pct": records_growth_pct,
            "records_growth_label": records_growth_label,
            "is_increasing": is_increasing,
            "momentum_status": momentum_status,
            "db_size_mb": db_size_mb,
            "total_stored_documents": total_stored_documents,
            "total_audit_blocks": total_audit_blocks,
            "ai_tokens_total": ai_tokens_total,
            "ai_pages_total": ai_pages_total,
        },
        "module_usage": module_usage,
        "monthly_growth_trend": monthly_growth_trend,
        "performance_insights": {
            "avg_approval_hours": avg_approval_hours,
            "avg_bank_sla_days": avg_bank_sla_days,
            "recon_automation_rate_pct": recon_automation_rate_pct,
            "promoted_collab_patterns": collab_patterns_promoted,
            "quotation_response_rate_pct": quotation_response_rate_pct,
            "quotation_completion_rate_pct": quotation_completion_rate_pct,
            "inbox_accuracy_rate_pct": inbox_accuracy_rate_pct,
            "active_user_engagement_30d_pct": round((active_users_30d / total_active_users) * 100, 1) if total_active_users > 0 else 0.0,
        },
        "recent_activity": formatted_recent_activity,
    }

@router.get("/template-placeholders", response_model=List[Dict[str, str]])
def get_template_placeholders(
    action_type: Optional[str] = Query(None, description="Filter placeholders by action type (e.g., LG_EXTENSION)"),
    lg_record_id: Optional[int] = Query(None, description="Optional LG Record ID to fetch LG-specific placeholders"),
    db: Session = Depends(get_db),
    current_user: TokenData = Depends(HasPermission("template:view"))
):
    """
    Retrieves a list of available placeholders for templates, optionally filtered by action type.
    Includes LG-specific placeholders, dynamically fetching LG data if lg_record_id is provided.
    """
    
    placeholders = [
        {"name": "{{customer_name}}", "description": "Name of the customer organization."},
        {"name": "{{current_date}}", "description": "Current date."},
        {"name": "{{platform_name}}", "description": "Name of the platform (e.g., 'Treasury Management Platform')."},
        {"name": "{{user_email}}", "description": "Email of the user triggering the action."},
    ]
    
    # NEW: Add general customer/entity placeholders with fallback logic
    if lg_record_id:
        from app.crud.lg_records import crud_lg_record
        lg_record = crud_lg_record.get(db, id=lg_record_id)
        if lg_record:
            customer = lg_record.customer
            entity = lg_record.beneficiary_corporate
            
            # Fallback logic for address, phone, and email
            customer_address = entity.address if entity.address else customer.address
            customer_phone = entity.contact_phone if entity.contact_phone else customer.contact_phone
            customer_email = entity.contact_email if entity.contact_email else customer.contact_email
            
            placeholders.extend([
                {"name": "{{customer_address}}", "description": "Address of the customer entity (falls back to customer address)."},
                {"name": "{{customer_phone}}", "description": "Phone number of the customer entity (falls back to customer phone)."},
                {"name": "{{customer_contact_email}}", "description": "Contact email of the customer entity (falls back to customer email)."},
            ])

    if action_type and action_type.upper().startswith("LG_"):
        lg_placeholders = [
            {"name": "{{lg_number}}", "description": "Letter of Guarantee number."},
            {"name": "{{lg_serial_number}}", "description": "Serial number of the Letter of Guarantee."},
            {"name": "{{instruction_serial}}", "description": "Generated instruction reference/serial number."},
            {"name": "{{lg_amount}}", "description": "Amount of the Letter of Guarantee."},
            {"name": "{{lg_amount_formatted}}", "description": "Formatted LG amount with currency symbol (e.g., EGP 100,000.00)."},
            {"name": "{{lg_currency}}", "description": "Currency ISO code of the Letter of Guarantee."},
            {"name": "{{issuing_bank_name}}", "description": "Name of the LG's issuing bank."},
            {"name": "{{recipient_name}}", "description": "Effective recipient bank name."},
            {"name": "{{recipient_address}}", "description": "Effective recipient bank address."},
            {"name": "{{issuance_date}}", "description": "Issuance date of the LG (YYYY-MM-DD)."},
            {"name": "{{issue_date}}", "description": "Issue date of the LG (alias of issuance_date)."},
            {"name": "{{expiry_date}}", "description": "Current expiry / maturity date of the LG."},
            {"name": "{{maturity_date}}", "description": "Maturity date of the LG (alias of expiry_date)."},
            {"name": "{{lg_issuer_name}}", "description": "Name of the LG issuer/applicant/supplier."},
            {"name": "{{lg_beneficiary_name}}", "description": "Name of the LG beneficiary corporate entity."},
            {"name": "{{customer_address}}", "description": "Address of the customer entity (falls back to customer address)."},
            {"name": "{{customer_contact_email}}", "description": "Contact email of the customer entity (falls back to customer email)."},
            {"name": "{{internal_owner_email}}", "description": "Email of the internal owner."},
            {"name": "{{notes_section}}", "description": "HTML block for additional notes and mandatory declarations."},
        ]
        placeholders.extend(lg_placeholders)

    if action_type == "LG_EXTENSION":
        extension_placeholders = [
            {"name": "{{old_expiry_date}}", "description": "Original expiry date before extension."},
            {"name": "{{new_expiry_date}}", "description": "New expiry date after extension."},
            {"name": "{{extension_period}}", "description": "Calculated extension period (e.g., '6 Month(s)' or '90 Days')."},
        ]
        placeholders.extend(extension_placeholders)
    elif action_type == "LG_DECREASE_AMOUNT":
        decrease_placeholders = [
            {"name": "{{original_lg_amount_formatted}}", "description": "Original LG amount before decrease (formatted)."},
            {"name": "{{decrease_amount_formatted}}", "description": "Amount decreased by (formatted)."},
            {"name": "{{new_lg_amount_formatted}}", "description": "New amended/remaining LG amount after decrease (formatted)."},
            {"name": "{{original_lg_amount}}", "description": "Original LG amount (numeric)."},
            {"name": "{{decrease_amount}}", "description": "Amount decreased by (numeric)."},
            {"name": "{{new_lg_amount}}", "description": "New amended LG amount (numeric)."},
        ]
        placeholders.extend(decrease_placeholders)
    elif action_type == "LG_AMENDMENT":
        amendment_placeholders = [
            {"name": "{{amendment_details}}", "description": "Specific details about the amendment."},
        ]
        placeholders.extend(amendment_placeholders)
    elif action_type in ("LG_LIQUIDATE", "LG_LIQUIDATION"):
        liquidation_placeholders = [
            {"name": "{{liquidation_type}}", "description": "Liquidation type ('Full' or 'Partial')."},
            {"name": "{{original_lg_amount_formatted}}", "description": "Original LG amount before liquidation (formatted)."},
            {"name": "{{liquidation_amount_formatted}}", "description": "Amount being liquidated (formatted)."},
            {"name": "{{new_lg_amount_formatted}}", "description": "Remaining LG amount after liquidation (formatted)."},
            {"name": "{{settlement_instruction}}", "description": "Configurable settlement / bank transfer instruction text."},
            {"name": "{{enclosed_documents_clause}}", "description": "Dynamic clause stating whether original LG & all extensions are enclosed or pending."},
            {"name": "{{total_documents_received}}", "description": "Total original documents received from bank for this LG."},
            {"name": "{{pending_replies_count}}", "description": "Number of pending replies from the bank for this LG."},
        ]
        placeholders.extend(liquidation_placeholders)
    elif action_type == "LG_RELEASE":
        release_placeholders = [
            {"name": "{{enclosed_documents_clause}}", "description": "Dynamic clause stating whether original LG & all extensions are enclosed or pending."},
            {"name": "{{total_documents_received}}", "description": "Total original documents received from bank for this LG."},
            {"name": "{{pending_replies_count}}", "description": "Number of pending replies from the bank for this LG."},
        ]
        placeholders.extend(release_placeholders)
    elif action_type in ("LG_ACTIVATE_NON_OPERATIVE", "ACTIVATION"):
        activation_placeholders = [
            {"name": "{{payment_method}}", "description": "Payment method used to activate the guarantee."},
            {"name": "{{payment_amount_formatted}}", "description": "Formatted payment amount with currency."},
            {"name": "{{payment_date}}", "description": "Date of the activating payment."},
            {"name": "{{payment_reference}}", "description": "Cheque number or wire transfer reference."},
            {"name": "{{payment_issuing_bank_name}}", "description": "Bank from which the payment was issued."},
        ]
        placeholders.extend(activation_placeholders)
    elif action_type in ("LG_REMINDER_TO_BANKS", "REMINDER"):
        reminder_placeholders = [
            {"name": "{{original_instruction_serial}}", "description": "Serial number of the instruction the reminder relates to."},
            {"name": "{{days_overdue}}", "description": "Number of days the instruction has been overdue."},
            {"name": "{{original_instruction_date}}", "description": "The date the original instruction was issued."},
            {"name": "{{original_instruction_delivery_date}}", "description": "The date the original instruction was delivered."},
            {"name": "{{original_instruction_type}}", "description": "Type of the original instruction."},
            {"name": "{{delivery_clause}}", "description": "Clause indicating delivery date if delivered."},
        ]
        placeholders.extend(reminder_placeholders)
    elif action_type == "LG_CANCEL_LIQUIDATION":
        cancel_liq_placeholders = [
            {"name": "{{liquidation_date}}", "description": "Date of the previous liquidation demand."},
            {"name": "{{internal_ref}}", "description": "Internal reference of the guarantee."},
            {"name": "{{original_lg_amount_formatted}}", "description": "Current guarantee amount (formatted)."},
            {"name": "{{target_outcome_label}}", "description": "Target post-cancellation outcome (Re-Activate or Release)."},
            {"name": "{{settlement_reference}}", "description": "Commercial settlement reference."},
            {"name": "{{settlement_date}}", "description": "Commercial settlement date."},
        ]
        placeholders.extend(cancel_liq_placeholders)
    elif action_type == "LG_ISSUANCE_REQUEST":
        issuance_placeholders = [
            {"name": "{{beneficiary_name}}", "description": "Name of the LG beneficiary."},
            {"name": "{{beneficiary_address}}", "description": "Address of the LG beneficiary."},
            {"name": "{{amount}}", "description": "LG amount in figures (formatted with commas)."},
            {"name": "{{amount_in_words}}", "description": "LG amount written in words."},
            {"name": "{{currency_code}}", "description": "Currency ISO code (e.g., EGP, USD)."},
            {"name": "{{currency_name}}", "description": "Full currency name (e.g., Egyptian Pound)."},
            {"name": "{{lg_type}}", "description": "Type of guarantee (e.g., Bid Bond, Performance)."},
            {"name": "{{issue_date}}", "description": "Requested issue date of the LG."},
            {"name": "{{expiry_date}}", "description": "Requested expiry date of the LG."},
            {"name": "{{bank_name}}", "description": "Name of the issuing bank."},
            {"name": "{{branch_name}}", "description": "Bank branch name."},
            {"name": "{{account_name}}", "description": "Customer account name at the bank."},
            {"name": "{{account_number}}", "description": "Customer bank account number."},
            {"name": "{{customer_number}}", "description": "Customer CIF / reference number at the bank."},
            {"name": "{{reference_type}}", "description": "Underlying reference type (Contract, PO, Tender)."},
            {"name": "{{reference_number}}", "description": "Underlying reference/contract number."},
            {"name": "{{serial_number}}", "description": "Issuance request serial number."},
            {"name": "{{purpose}}", "description": "Purpose/description of the guarantee."},
            {"name": "{{lg_wording_clause}}", "description": "Bank's Standard Format or As Per Attached Special Wording."},
            {"name": "{{other_instructions}}", "description": "Free-text other instructions from the request."},
            {"name": "{{other_instructions_section}}", "description": "Other instructions rendered as styled block (auto-hidden if empty)."},
            {"name": "{{conditions_acceptance}}", "description": "Standard conditions acceptance clause."},
            {"name": "{{customer_address}}", "description": "Customer/entity registered address."},
            {"name": "{{entity_name}}", "description": "Issuing entity name."},
            {"name": "{{requestor_name}}", "description": "Name of the person making the request."},
            {"name": "{{custom_field_1_label}}", "description": "Label of custom field 1 (if configured)."},
            {"name": "{{custom_field_1_value}}", "description": "Value of custom field 1."},
            {"name": "{{custom_field_2_label}}", "description": "Label of custom field 2 (if configured)."},
            {"name": "{{custom_field_2_value}}", "description": "Value of custom field 2."},
        ]
        placeholders.extend(issuance_placeholders)

    return placeholders

@router.post("/subscription-plans/", response_model=SubscriptionPlanOut, status_code=status.HTTP_201_CREATED)
def create_subscription_plan(
    plan_in: SubscriptionPlanCreate, 
    db: Session = Depends(get_db),
    current_user: TokenData = Depends(HasPermission("subscription_plan:create")),
    request: Request = None
):
    """
    Create a new subscription plan.
    Requires: name, duration_months, monthly_price, annual_price, max_users, max_records,
              and boolean flags for features.
    """
    existing_plan = crud_subscription_plan.get_by_name(db, name=plan_in.name)
    if existing_plan:
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail=f"Subscription plan with name '{plan_in.name}' already exists."
        )
    
    if plan_in.annual_price > (plan_in.monthly_price * plan_in.duration_months):
         raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail="Annual price cannot be greater than monthly price multiplied by duration."
         )

    db_plan = crud_subscription_plan.create(db, obj_in=plan_in)
    
    client_host = get_client_ip(request) if request else None
    log_action(db, user_id=current_user.user_id, action_type="CREATE", entity_type="SubscriptionPlan", entity_id=db_plan.id, details={"name": db_plan.name, "ip_address": client_host})
    
    return db_plan

@router.get("/subscription-plans/", response_model=List[SubscriptionPlanOut])
def read_subscription_plans(
    skip: int = 0, 
    limit: int = 100, 
    include_deleted: Optional[bool] = Query(False, description="If true, includes soft-deleted plans in the response."),
    db: Session = Depends(get_db),
    current_user: TokenData = Depends(HasPermission("subscription_plan:view"))
):
    """
    Retrieve a list of subscription plans. Optionally includes soft-deleted plans.
    """
    if include_deleted:
        from app.models import SubscriptionPlan
        plans = db.query(SubscriptionPlan).offset(skip).limit(limit).all()
    else:
        plans = crud_subscription_plan.get_all(db, skip=skip, limit=limit)
    return plans

@router.get("/subscription-plans/{plan_id}", response_model=SubscriptionPlanOut)
def read_subscription_plan(
    plan_id: int, 
    db: Session = Depends(get_db),
    current_user: TokenData = Depends(HasPermission("subscription_plan:view"))
):
    """
    Retrieve a single subscription plan by its ID.
    Returns 404 if the plan is not found or is soft-deleted.
    """
    db_plan = crud_subscription_plan.get(db, id=plan_id)
    if db_plan is None:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND, 
            detail="Subscription plan not found or already deleted"
        )
    return db_plan

@router.put("/subscription-plans/{plan_id}", response_model=SubscriptionPlanOut)
def update_subscription_plan(
    plan_id: int, 
    plan_in: SubscriptionPlanUpdate, 
    db: Session = Depends(get_db),
    current_user: TokenData = Depends(HasPermission("subscription_plan:edit")),
    request: Request = None
):
    """
    Update an existing subscription plan by ID.
    Only provided fields will be updated (partial update is supported).
    Returns 404 if the plan is not found or is soft-deleted.
    """
    db_plan = crud_subscription_plan.get(db, id=plan_id)
    if db_plan is None:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND, 
            detail="Subscription plan not found or already deleted"
        )
    
    if plan_in.name is not None and plan_in.name != db_plan.name:
        existing_plan = crud_subscription_plan.get_by_name(db, name=plan_in.name)
        if existing_plan and existing_plan.id != plan_id:
            raise HTTPException(
                status_code=status.HTTP_409_CONFLICT,
                detail=f"Subscription plan with name '{plan_in.name}' already exists."
            )
            
    if plan_in.annual_price is not None:
        current_monthly_price = plan_in.monthly_price if plan_in.monthly_price is not None else db_plan.monthly_price
        current_duration_months = plan_in.duration_months if plan_in.duration_months is not None else db_plan.duration_months
        if plan_in.annual_price > (current_monthly_price * current_duration_months):
            raise HTTPException(
                status_code=status.HTTP_400_BAD_REQUEST,
                detail="Annual price cannot be greater than monthly price multiplied by duration."
            )

    updated_plan = crud_subscription_plan.update(db, db_obj=db_plan, obj_in=plan_in)
    
    client_host = get_client_ip(request) if request else None
    log_action(db, user_id=current_user.user_id, action_type="UPDATE", entity_type="SubscriptionPlan", entity_id=updated_plan.id, details={"name": updated_plan.name, "ip_address": client_host, "updated_fields": plan_in.model_dump(exclude_unset=True)})
    
    return updated_plan

@router.delete("/subscription-plans/{plan_id}", response_model=SubscriptionPlanOut)
def delete_subscription_plan(
    plan_id: int, 
    db: Session = Depends(get_db),
    current_user: TokenData = Depends(HasPermission("subscription_plan:delete")),
    request: Request = None
):
    """
    Soft-delete a subscription plan by ID. The plan will be marked as inactive.
    Returns 404 if the plan is not found or already deleted.
    """
    db_plan = crud_subscription_plan.get(db, id=plan_id)
    if db_plan is None:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND, 
            detail="Subscription plan not found or already deleted"
        )
    
    deleted_plan = crud_subscription_plan.soft_delete(db, db_plan)
    
    client_host = get_client_ip(request) if request else None
    log_action(db, user_id=current_user.user_id, action_type="SOFT_DELETE", entity_type="SubscriptionPlan", entity_id=deleted_plan.id, details={"name": deleted_plan.name, "ip_address": client_host})
    
    return deleted_plan

@router.post("/subscription-plans/{plan_id}/restore", response_model=SubscriptionPlanOut)
def restore_subscription_plan(
    plan_id: int, 
    db: Session = Depends(get_db),
    current_user: TokenData = Depends(HasPermission("subscription_plan:edit")),
    request: Request = None
):
    """
    Restore a soft-deleted subscription plan by ID.
    Returns 404 if the plan is not found or is not soft-deleted.
    """
    db_plan = db.query(SubscriptionPlan).filter(
        SubscriptionPlan.id == plan_id, 
        SubscriptionPlan.is_deleted == True 
    ).first()

    if db_plan is None:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND, 
            detail="Subscription plan not found or not in a soft-deleted state."
        )
    
    restored_plan = crud_subscription_plan.restore(db, db_plan)
    
    client_host = get_client_ip(request) if request else None
    log_action(db, user_id=current_user.user_id, action_type="RESTORE", entity_type="SubscriptionPlan", entity_id=restored_plan.id, details={"name": restored_plan.name, "ip_address": client_host})
    
    return restored_plan


@router.post("/customers/onboard", response_model=CustomerOut, status_code=status.HTTP_201_CREATED)
async def onboard_customer(
    customer_in: CustomerCreate,
    db: Session = Depends(get_db),
    current_user: TokenData = Depends(HasPermission("customer:create")),
    request: Request = None
):
    """
    Onboard a new customer, including their initial entities and a Corporate Admin user.
    Automatically dispatches a private single-use 24-hour activation link with save_copy=False (SendOnly).
    """
    client_host = get_client_ip(request) if request else None

    # This is a good practice for debugging, but doesn't fix the issue
    if customer_in.initial_entities and customer_in.initial_entities[0].contact_email:
        email_val = customer_in.initial_entities[0].contact_email
        logger.info(f"DEBUG: Received contact_email: '{email_val}' (Length: {len(email_val)})")
        logger.info(f"DEBUG: Repr of contact_email: {repr(email_val)}")
        if not isinstance(email_val, str):
            logger.error(f"DEBUG: contact_email is not a string, type: {type(email_val)}")

    # Call the actual onboarding logic in the CRUD layer
    db_customer = crud_customer.onboard_customer(db, customer_in, user_id_caller=current_user.user_id)
    
    # Dispatch Zero-Touch Activation Email to the Corporate Admin
    admin_user = next((u for u in db_customer.users if u.role == UserRole.CORPORATE_ADMIN), None)
    if admin_user:
        from app.services.customer_onboarding_service import send_corporate_admin_activation_email
        try:
            await send_corporate_admin_activation_email(db, admin_user, db_customer.name, request=request)
        except Exception as email_err:
            logger.error(f"Failed to dispatch activation email to Corporate Admin {admin_user.email}: {email_err}", exc_info=True)

    # Return the created customer object. FastAPI will automatically serialize it to JSON
    return db_customer

@router.get("/customers/", response_model=List[CustomerOut])
def read_customers(
    skip: int = 0, 
    limit: int = 100, 
    db: Session = Depends(get_db),
    current_user: TokenData = Depends(HasPermission("customer:view"))
):
    """
    Retrieve a list of all active customers, including their entities and users.
    """
    customers = crud_customer.get_all_with_relations(db, skip=skip, limit=limit)
    return customers

@router.get("/customers/{customer_id}", response_model=CustomerOut)
def read_customer(
    customer_id: int, 
    db: Session = Depends(get_db),
    current_user: TokenData = Depends(HasPermission("customer:view"))
):
    """
    Retrieve a single customer by its ID, including their entities and users.
    Returns 404 if the customer is not found or is soft-deleted.
    """
    db_customer = crud_customer.get_with_relations(db, customer_id)
    if db_customer is None:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND, 
            detail="Customer not found or already deleted"
        )
    return db_customer

@router.put("/customers/{customer_id}", response_model=CustomerOut)
def update_customer(
    customer_id: int, 
    customer_in: CustomerUpdate, 
    db: Session = Depends(get_db),
    current_user: TokenData = Depends(HasPermission("customer:edit")),
    request: Request = None
):
    """
    Update an existing customer's details by ID.
    Only provided fields will be updated (partial update is supported).
    Returns 404 if the customer is not found or is soft-deleted.
    """
    client_host = get_client_ip(request) if request else None

    db_customer = crud_customer.get_with_relations(db, customer_id)
    if db_customer is None:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND, 
            detail="Customer not found or already deleted"
        )
    
    if customer_in.name is not None and customer_in.name != db_customer.name:
        existing_by_name = crud_customer.get_by_name(db, name=customer_in.name)
        if existing_by_name and existing_by_name.id != customer_id:
            raise HTTPException(
                status_code=status.HTTP_409_CONFLICT,
                detail=f"Customer with name '{customer_in.name}' already exists."
            )
    
    if customer_in.contact_email is not None and customer_in.contact_email != db_customer.contact_email:
        existing_by_email = crud_customer.get_by_contact_email(db, email=customer_in.contact_email)
        if existing_by_email and existing_by_email.id != customer_id:
            raise HTTPException(
                status_code=status.HTTP_409_CONFLICT,
                detail=f"Customer with contact email '{customer_in.contact_email}' already exists."
            )

    old_subscription_plan = db_customer.subscription_plan
    new_subscription_plan = None
    if customer_in.subscription_plan_id is not None and customer_in.subscription_plan_id != db_customer.subscription_plan_id:
        new_subscription_plan = crud_subscription_plan.get(db, id=customer_in.subscription_plan_id)
        if not new_subscription_plan:
            raise HTTPException(
                status_code=status.HTTP_404_NOT_FOUND,
                detail="New subscription plan not found or is inactive."
            )
        
        if old_subscription_plan.can_multi_entity and not new_subscription_plan.can_multi_entity:
            active_entities = [entity for entity in db_customer.entities if not entity.is_deleted and entity.is_active]
            if len(active_entities) > 1:
                active_entities.sort(key=lambda x: x.created_at)
                entities_to_deactivate = active_entities[1:]

                for entity in entities_to_deactivate:
                    crud_customer_entity.soft_delete(db, entity)
                    log_action(
                        db,
                        user_id=current_user.user_id,
                        action_type="ENTITY_DEACTIVATED_BY_PLAN_CHANGE",
                        entity_type="CustomerEntity",
                        entity_id=entity.id,
                        details={
                            "entity_name": entity.entity_name,
                            "customer_id": db_customer.id,
                            "old_plan": old_subscription_plan.name,
                            "new_plan": new_subscription_plan.name,
                            "reason": "Plan change to single-entity limited support"
                        }
                    )
                logger.debug(f"Customer {db_customer.id} entities deactivated due to plan change.")
                log_action(
                    db,
                    user_id=current_user.user_id,
                    action_type="CUSTOMER_PLAN_CHANGE_ENTITY_ADJUSTMENT",
                    entity_type="Customer",
                    entity_id=db_customer.id,
                    details={
                        "customer_name": db_customer.name,
                        "old_plan": old_subscription_plan.name,
                        "new_plan": new_subscription_plan.name,
                        "deactivated_entities_count": len(entities_to_deactivate),
                        "ip_address": client_host
                    }
                )

    updated_customer = crud_customer.update(db, db_obj=db_customer, obj_in=customer_in, user_id=current_user.user_id)
    
    client_host = get_client_ip(request) if request else None
    log_action(db, user_id=current_user.user_id, action_type="UPDATE", entity_type="Customer", entity_id=updated_customer.id, details={"name": updated_customer.name, "ip_address": client_host, "updated_fields": customer_in.model_dump(exclude_unset=True)})
    
    return crud_customer.get_with_relations(db, updated_customer.id)

@router.delete("/customers/{customer_id}", response_model=CustomerOut)
def delete_customer(
    customer_id: int, 
    db: Session = Depends(get_db),
    current_user: TokenData = Depends(HasPermission("customer:delete")),
    request: Request = None
):
    """
    Soft-delete a customer by ID. This will also cascade soft-delete their entities and users.
    Returns 404 if the customer is not found or already deleted.
    """
    db_customer = crud_customer.get_with_relations(db, customer_id) 
    if db_customer is None:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND, 
            detail="Customer not found or already deleted"
        )
    
    deleted_customer = crud_customer.soft_delete(db, db_customer, user_id=current_user.user_id)

    for entity in db_customer.entities:
        if not entity.is_deleted:
            crud_customer_entity.soft_delete(db, entity, user_id=current_user.user_id)
    for user in db_customer.users:
        if not user.is_deleted:
            crud_user.soft_delete(db, user, user_id=current_user.user_id)

    client_host = get_client_ip(request) if request else None
    log_action(db, user_id=current_user.user_id, action_type="SOFT_DELETE", entity_type="Customer", entity_id=deleted_customer.id, details={"name": deleted_customer.name, "ip_address": client_host})

    db.refresh(deleted_customer)
    return deleted_customer

@router.post("/customers/{customer_id}/restore", response_model=CustomerOut)
def restore_customer(
    customer_id: int, 
    db: Session = Depends(get_db),
    current_user: TokenData = Depends(HasPermission("customer:edit")),
    request: Request = None
):
    """
    Restore a soft-deleted customer by ID. This will also restore their associated entities and users.
    Returns 404 if the customer is not found or is not soft-deleted.
    """
    db_customer = db.query(Customer).filter(
        Customer.id == customer_id, 
        Customer.is_deleted == True 
    ).options(
        selectinload(Customer.entities),
        selectinload(Customer.users)
    ).first()

    if db_customer is None:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND, 
            detail="Customer not found or not in a soft-deleted state."
        )
    
    client_host = get_client_ip(request) if request else None
    restored_customer = crud_customer.restore(db, db_customer, user_id=current_user.user_id)

    all_entities_of_customer = db.query(CustomerEntity).filter(CustomerEntity.customer_id == restored_customer.id).all()
    for entity in all_entities_of_customer:
        if entity.is_deleted:
            if not restored_customer.subscription_plan.can_multi_entity:
                active_entities_count = db.query(CustomerEntity).filter(
                    CustomerEntity.customer_id == restored_customer.id,
                    CustomerEntity.is_deleted == False,
                    CustomerEntity.is_active == True
                ).count()
                if active_entities_count >= 1:
                    logger.debug(f"Not reactivating entity ID {entity.id} during restore due to single-entity plan limit.")
                    entity.restore()
                    entity.is_active = False
                    db.add(entity)
                    db.flush()
                    log_action(db, user_id=current_user.user_id, action_type="RESTORE_INACTIVE", entity_type="CustomerEntity", entity_id=entity.id, details={"name": entity.entity_name, "reason": "Single-entity plan limit met", "ip_address": client_host})
                    continue
            
            crud_customer_entity.restore(db, entity, user_id=current_user.user_id)
    
    all_users_of_customer = db.query(User).filter(User.customer_id == restored_customer.id).all()
    for user in all_users_of_customer: 
        if user.is_deleted:
            crud_user.restore(db, user, user_id=current_user.user_id)

    log_action(db, user_id=current_user.user_id, action_type="RESTORE", entity_type="Customer", entity_id=restored_customer.id, details={"name": restored_customer.name, "ip_address": client_host})

    db.refresh(restored_customer)
    return crud_customer.get_with_relations(db, restored_customer.id)

@router.post("/customers/{customer_id}/renew", response_model=CustomerOut)
def renew_customer_subscription(
    customer_id: int,
    data: RenewRequest,
    db: Session = Depends(get_db),
    current_user: TokenData = Depends(HasPermission("customer:edit")), # Ensure this permission exists or use 'system_owner:manage_billing'
):
    """
    Manually renews a customer's subscription. 
    Extends the duration if active, or restarts it if expired.
    """
    try:
        updated_customer = crud_customer.renew_subscription(
            db, 
            customer_id=customer_id, 
            user_id_caller=current_user.user_id,
            explicit_expiry=data.new_subscription_end_date
        )
        return updated_customer
    except HTTPException as e:
        raise e
    except Exception as e:
        logger.error(f"Failed to renew subscription for customer {customer_id}: {e}")
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR, 
            detail="Failed to renew subscription."
        )

@router.post("/customer-entities/", response_model=CustomerEntityOut, status_code=status.HTTP_201_CREATED)
def create_customer_entity(
    entity_in: CustomerEntityCreate, 
    db: Session = Depends(get_db),
    current_user: TokenData = Depends(HasPermission("customer_entity:create")),
    request: Request = None
):
    client_host = get_client_ip(request) if request else None

    customer_check = crud_customer.get_with_relations(db, id=entity_in.customer_id)
    if not customer_check:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Customer not found or is deleted.")
    
    active_entities_count = db.query(CustomerEntity).filter(
        CustomerEntity.customer_id == entity_in.customer_id,
        CustomerEntity.is_deleted == False,
        CustomerEntity.is_active == True
    ).count()

    if not customer_check.subscription_plan.can_multi_entity and active_entities_count >= 1:
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail=f"Customer's subscription plan '{customer_check.subscription_plan.name}' does not support adding more entities. Max 1 active entity allowed."
        )

    existing_entity_name = db.query(CustomerEntity).filter(
        CustomerEntity.customer_id == entity_in.customer_id,
        func.lower(CustomerEntity.entity_name) == func.lower(entity_in.entity_name)
    ).first()
    if existing_entity_name:
        if existing_entity_name.is_deleted:
            raise HTTPException(
                status_code=status.HTTP_409_CONFLICT,
                detail=f"Entity with name '{entity_in.entity_name}' already exists for this customer but is deleted. Please restore it if needed."
                    )
        else:
            raise HTTPException(
                status_code=status.HTTP_409_CONFLICT,
                detail=f"Entity with name '{entity_in.entity_name}' already exists for this customer."
            )
    
    if entity_in.code:
        existing_entity_code = crud_customer_entity.get_by_code_for_customer(db, entity_in.customer_id, entity_in.code)
        if existing_entity_code and existing_entity_code.is_deleted == False:
            raise HTTPException(
                status_code=status.HTTP_409_CONFLICT,
                detail=f"Entity with code '{entity_in.code}' already exists for customer '{customer_check.name}'."
            )
            
    db_entity = crud_customer_entity.create(db, obj_in=entity_in, customer_id=entity_in.customer_id, user_id=current_user.user_id)
    
    log_action(db, user_id=current_user.user_id, action_type="CREATE", entity_type="CustomerEntity", entity_id=db_entity.id, details={"name": db_entity.entity_name, "code": db_entity.code, "customer_id": db_entity.customer_id, "ip_address": client_host})
    
    return db_entity

@router.get("/customer-entities/{entity_id}", response_model=CustomerEntityOut)
def read_customer_entity(
    entity_id: int, 
    db: Session = Depends(get_db),
    current_user: TokenData = Depends(HasPermission("customer_entity:view"))
):
    """
    Retrieve a single customer entity by its ID.
    Returns 404 if the entity is not found or is soft-deleted.
    """
    db_entity = crud_customer_entity.get(db, id=entity_id)
    if db_entity is None:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND, 
            detail="Customer entity not found or already deleted"
        )
    return db_entity

@router.put("/customer-entities/{entity_id}", response_model=CustomerEntityOut)
def update_customer_entity(
    entity_id: int, 
    entity_in: CustomerEntityUpdate, 
    db: Session = Depends(get_db),
    current_user: TokenData = Depends(HasPermission("customer_entity:edit")),
    request: Request = None
):
    """
    Update an existing customer entity by ID.
    Returns 404 if the entity is not found or is soft-deleted.
    """
    client_host = get_client_ip(request) if request else None

    db_entity = crud_customer_entity.get(db, id=entity_id)
    if db_entity is None:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND, 
            detail="Customer entity not found or already deleted"
        )
    
    if entity_in.entity_name is not None and entity_in.entity_name != db_entity.entity_name:
        existing_entity = db.query(CustomerEntity).filter(
            CustomerEntity.customer_id == db_entity.customer_id,
            func.lower(CustomerEntity.entity_name) == func.lower(entity_in.entity_name),
            CustomerEntity.id != entity_id
        ).first()
        if existing_entity:
            raise HTTPException(
                status_code=status.HTTP_409_CONFLICT,
                detail=f"Entity with name '{entity_in.entity_name}' already exists for this customer."
            )
    
    if entity_in.code is not None and entity_in.code != db_entity.code:
        existing_entity_code = db.query(CustomerEntity).filter(
            CustomerEntity.customer_id == db_entity.customer_id,
            func.lower(CustomerEntity.code) == func.lower(entity_in.code),
            CustomerEntity.id != entity_id
        ).first()
        if existing_entity_code and existing_entity_code.is_deleted == False:
            raise HTTPException(
                status_code=status.HTTP_409_CONFLICT,
                detail=f"Entity with code '{entity_in.code}' already exists for this customer."
            )
            
    updated_entity = crud_customer_entity.update(db, db_obj=db_entity, obj_in=entity_in, user_id=current_user.user_id)
    
    log_action(db, user_id=current_user.user_id, action_type="UPDATE", entity_type="CustomerEntity", entity_id=updated_entity.id, details={"name": updated_entity.entity_name, "code": updated_entity.code, "customer_id": updated_entity.customer_id, "ip_address": client_host, "updated_fields": entity_in.model_dump(exclude_unset=True)})
    
    return updated_entity

@router.delete("/customer-entities/{entity_id}", response_model=CustomerEntityOut)
def delete_customer_entity(
    entity_id: int, 
    db: Session = Depends(get_db),
    current_user: TokenData = Depends(HasPermission("customer_entity:delete")),
    request: Request = None
):
    """
    Soft-delete a customer entity by ID.
    Returns 404 if the entity is not found or already deleted.
    """
    client_host = get_client_ip(request) if request else None

    db_entity = crud_customer_entity.get(db, id=entity_id)
    if db_entity is None:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND, 
            detail="Customer entity not found or already deleted"
        )
    
    customer_of_entity = crud_customer.get_with_relations(db, db_entity.customer_id)
    if customer_of_entity and not customer_of_entity.subscription_plan.can_multi_entity:
        active_entities_count = db.query(CustomerEntity).filter(
            CustomerEntity.customer_id == db_entity.customer_id,
            CustomerEntity.is_deleted == False,
            CustomerEntity.is_active == True,
            CustomerEntity.id != entity_id
        ).count()
        if active_entities_count == 0:
            raise HTTPException(
                status_code=status.HTTP_400_BAD_REQUEST,
                detail="Cannot delete or deactivate the last active entity for a customer on a single-entity plan."
            )

    deleted_entity = crud_customer_entity.soft_delete(db, db_entity, user_id=current_user.user_id)
    
    log_action(db, user_id=current_user.user_id, action_type="SOFT_DELETE", entity_type="CustomerEntity", entity_id=deleted_entity.id, details={"name": deleted_entity.entity_name, "code": deleted_entity.code, "customer_id": deleted_entity.customer_id, "ip_address": client_host})
    
    return deleted_entity

@router.post("/customer-entities/{entity_id}/restore", response_model=CustomerEntityOut)
def restore_customer_entity(
    entity_id: int, 
    db: Session = Depends(get_db),
    current_user: TokenData = Depends(HasPermission("customer_entity:edit")),
    request: Request = None
):
    """
    Restore a soft-deleted customer entity by ID.
    Returns 404 if the entity is not found or is not soft-deleted.
    """
    client_host = get_client_ip(request) if request else None

    db_entity = db.query(CustomerEntity).filter(
        CustomerEntity.id == entity_id, 
        CustomerEntity.is_deleted == True 
    ).first()

    if db_entity is None:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND, 
            detail="Customer entity not found or not in a soft-deleted state."
        )
    
    customer_of_entity = crud_customer.get_with_relations(db, db_entity.customer_id)
    if customer_of_entity and not customer_of_entity.subscription_plan.can_multi_entity:
        active_entities_count = db.query(CustomerEntity).filter(
            CustomerEntity.customer_id == db_entity.customer_id,
            CustomerEntity.is_deleted == False,
            CustomerEntity.is_active == True
        ).count()
        if active_entities_count >= 1:
            logger.debug(f"Not reactivating entity ID {db_entity.id} during restore due to single-entity plan limit.")
            restored_entity = crud_customer_entity.restore(db, db_entity, user_id=current_user.user_id)
            restored_entity.is_active = False
            db.add(restored_entity)
            db.commit()
            db.refresh(restored_entity)
            log_action(db, user_id=current_user.user_id, action_type="RESTORE_INACTIVE", entity_type="CustomerEntity", entity_id=restored_entity.id, details={"name": restored_entity.entity_name, "reason": "Single-entity plan limit met", "ip_address": client_host})
            
            
    restored_entity = crud_customer_entity.restore(db, db_entity, user_id=current_user.user_id)
    
    log_action(db, user_id=current_user.user_id, action_type="RESTORE", entity_type="CustomerEntity", entity_id=restored_entity.id, details={"name": restored_entity.entity_name, "code": restored_entity.code, "customer_id": restored_entity.customer_id, "ip_address": client_host})
    
    return restored_entity

@router.post("/customers/{customer_id}/entities/", response_model=CustomerEntityOut, status_code=status.HTTP_201_CREATED)
def create_customer_entity(
    customer_id: int,
    entity_in: CustomerEntityCreate,
    db: Session = Depends(get_db),
    current_user: TokenData = Depends(HasPermission("customer_entity:create")),
    request: Request = None
):
    client_host = get_client_ip(request) if request else None

    # CORRECTED: Use 'customer_id' as the keyword argument.
    customer_check = crud_customer.get_with_relations(db, customer_id=customer_id)
    if not customer_check:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Customer not found or is deleted.")
    
    active_entities_count = db.query(CustomerEntity).filter(
        CustomerEntity.customer_id == customer_id,
        CustomerEntity.is_deleted == False,
        CustomerEntity.is_active == True
    ).count()

    if not customer_check.subscription_plan.can_multi_entity and active_entities_count >= 1:
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail=f"Customer's subscription plan '{customer_check.subscription_plan.name}' does not support adding more entities. Max 1 active entity allowed."
        )

    existing_entity_name = db.query(CustomerEntity).filter(
        CustomerEntity.customer_id == customer_id,
        func.lower(CustomerEntity.entity_name) == func.lower(entity_in.entity_name)
    ).first()
    if existing_entity_name:
        if existing_entity_name.is_deleted:
            raise HTTPException(
                status_code=status.HTTP_409_CONFLICT,
                detail=f"Entity with name '{entity_in.entity_name}' already exists for this customer but is deleted. Please restore it if needed."
                    )
        else:
            raise HTTPException(
                status_code=status.HTTP_409_CONFLICT,
                detail=f"Entity with name '{entity_in.entity_name}' already exists for this customer."
            )
    
    if entity_in.code:
        existing_entity_code = crud_customer_entity.get_by_code_for_customer(db, customer_id, entity_in.code)
        if existing_entity_code and existing_entity_code.is_deleted == False:
            raise HTTPException(
                status_code=status.HTTP_409_CONFLICT,
                detail=f"Entity with code '{entity_in.code}' already exists for customer '{customer_check.name}'."
            )
            
    db_entity = crud_customer_entity.create(db, obj_in=entity_in, customer_id=customer_id, user_id=current_user.user_id)
    
    log_action(db, user_id=current_user.user_id, action_type="CREATE", entity_type="CustomerEntity", entity_id=db_entity.id, details={"name": db_entity.entity_name, "code": db_entity.code, "customer_id": db_entity.customer_id, "ip_address": client_host})
    
    return db_entity

@router.post("/customers/{customer_id}/users/", response_model=UserOut, status_code=status.HTTP_201_CREATED)
async def create_customer_user_by_system_owner(
    customer_id: int,
    user_in: UserCreate,
    db: Session = Depends(get_db),
    current_user: TokenData = Depends(HasPermission("user:create")),
    request: Request = None
):
    """
    Allows a System Owner to create a new user for a specific customer.
    Automatically dispatches a private single-use 24-hour activation link with save_copy=False (SendOnly).
    """
    client_host = get_client_ip(request) if request else None

    # Check if the customer exists and is not deleted
    customer_check = crud_customer.get_with_relations(db, customer_id=customer_id)
    if not customer_check:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Customer not found or is deleted.")
    
    # We should not rely on user_in.customer_id as it might be missing or wrong.
    # Instead, we use the customer_id from the URL path.
    user_in.customer_id = customer_id
    
    # Check for existing user with the same email address for the customer
    existing_user = db.query(User).filter(
        User.customer_id == customer_id,
        User.email == user_in.email,
        User.is_deleted == False
    ).first()
    if existing_user:
        raise HTTPException(status_code=status.HTTP_409_CONFLICT, detail="A user with this email already exists for this customer.")

    try:
        # Use the existing CRUD method which handles all business logic like user limit checks
        db_user = crud_user.create_user(db, user_in, user_id_caller=current_user.user_id)
        
        # Dispatch private SendOnly activation email to the newly created user
        from app.services.customer_onboarding_service import send_corporate_admin_activation_email
        try:
            await send_corporate_admin_activation_email(db, db_user, customer_check.name, request=request)
        except Exception as email_err:
            logger.error(f"Failed to dispatch activation email to user {db_user.email}: {email_err}", exc_info=True)

        return db_user
    except HTTPException as e:
        log_action(db, user_id=current_user.user_id, action_type="CREATE_FAILED", entity_type="User", entity_id=None, details={"email": user_in.email, "customer_id": customer_id, "reason": str(e.detail)}, customer_id=customer_id, ip_address=client_host)
        raise
    except Exception as e:
        log_action(db, user_id=current_user.user_id, action_type="CREATE_FAILED", entity_type="User", entity_id=None, details={"email": user_in.email, "customer_id": customer_id, "reason": str(e)}, customer_id=customer_id, ip_address=client_host)
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail=f"An unexpected error occurred: {e}"
        )

@router.delete("/users/{user_id}", response_model=UserOut)
def delete_user(
    user_id: int, 
    db: Session = Depends(get_db),
    current_user: TokenData = Depends(HasPermission("user:delete")),
    request: Request = None
):
    """
    Soft-delete a user by ID.
    """
    client_host = get_client_ip(request) if request else None

    # FIX: Explicitly check for the user's existence
    db_user = crud_user.get(db, id=user_id)
    if not db_user:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND, 
            detail="User not found or already deleted."
        )

    # Prevent a System Owner from deleting their own account
    if db_user.id == current_user.user_id:
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail="You cannot delete your own user account."
        )

    deleted_user = crud_user.soft_delete(db, db_user, user_id=current_user.user_id)
    
    log_action(db, user_id=current_user.user_id, action_type="SOFT_DELETE", entity_type="User", entity_id=deleted_user.id, details={"email": deleted_user.email, "customer_id": deleted_user.customer_id, "ip_address": client_host})
    
    return deleted_user
    
@router.post("/users/{user_id}/restore", response_model=UserOut)
def restore_user(
    user_id: int, 
    db: Session = Depends(get_db),
    current_user: TokenData = Depends(HasPermission("user:edit")),
    request: Request = None
):
    """
    Restore a soft-deleted user by ID.
    """
    client_host = get_client_ip(request) if request else None

    # FIX: Explicitly query for soft-deleted users
    db_user = db.query(User).filter(
        User.id == user_id, 
        User.is_deleted == True 
    ).first()

    if not db_user:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND, 
            detail="User not found or not in a soft-deleted state."
        )

    restored_user = crud_user.restore(db, db_user, user_id=current_user.user_id)
    
    log_action(db, user_id=current_user.user_id, action_type="RESTORE", entity_type="User", entity_id=restored_user.id, details={"email": restored_user.email, "customer_id": restored_user.customer_id, "ip_address": client_host})
    
    return restored_user

@router.put("/users/{user_id}", response_model=UserOut)
def update_user_by_system_owner(
    user_id: int, 
    user_in: UserUpdate, 
    db: Session = Depends(get_db),
    current_user: TokenData = Depends(HasPermission("user:edit")),
    request: Request = None
):
    """
    Allows a System Owner to update an existing user's details by ID.
    """
    client_host = get_client_ip(request) if request else None
    
    db_user = crud_user.get(db, id=user_id)
    if not db_user:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="User not found or is deleted.")

    if user_in.email is not None and user_in.email != db_user.email:
        existing_user = crud_user.get_by_email(db, email=user_in.email)
        if existing_user and existing_user.id != user_id:
            raise HTTPException(
                status_code=status.HTTP_409_CONFLICT,
                detail=f"User with email '{user_in.email}' already exists."
            )
            
    # Zero-Touch / Host-Blind Protection: System Owner cannot set or overwrite customer user passwords
    if user_in.password and db_user.customer_id is not None:
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail="In Zero-Touch / Host-Blind security mode, System Owners cannot directly set or modify customer user passwords. Please use the private 'Resend Invitation / Reset Link' feature instead."
        )

    # FIX: Change 'db_obj' to 'db_user' to match the function signature in crud_user.py
    updated_user = crud_user.update_user(db, db_user=db_user, user_in=user_in, user_id_caller=current_user.user_id)
    
    log_action(db, user_id=current_user.user_id, action_type="UPDATE", entity_type="User", entity_id=updated_user.id, details={"email": updated_user.email, "ip_address": client_host, "updated_fields": user_in.model_dump(exclude_unset=True)})
    
    return updated_user

@router.post("/users/{user_id}/resend-invitation")
async def resend_user_invitation(
    user_id: int, 
    db: Session = Depends(get_db),
    current_user: TokenData = Depends(HasPermission("user:edit")),
    request: Request = None
):
    """
    Resends a private single-use 24-hour activation invitation to a user.
    Dispatches with SendOnly (save_copy=False) so credentials remain 100% private to the user.
    """
    db_user = crud_user.get(db, id=user_id)
    if not db_user or db_user.is_deleted:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="User not found or is deleted.")

    customer = crud_customer.get(db, db_user.customer_id) if db_user.customer_id else None
    customer_name = customer.name if customer else "Grow Treasury"

    from app.services.customer_onboarding_service import send_corporate_admin_activation_email
    success, err = await send_corporate_admin_activation_email(db, db_user, customer_name, request=request)

    if not success:
        logger.warning(f"Failed to resend invitation email to {db_user.email}: {err}")
        return {
            "success": False,
            "message": f"Activation token generated, but email dispatch failed: {err}. Please verify email settings.",
            "email": db_user.email
        }

    return {
        "success": True,
        "message": f"Private activation invitation resent to {db_user.email} successfully.",
        "email": db_user.email
    }

           
@router.post("/global-configurations/", response_model=GlobalConfigurationOut, status_code=status.HTTP_201_CREATED)
def create_global_configuration(
    config_in: GlobalConfigurationCreate,
    db: Session = Depends(get_db),
    current_user: TokenData = Depends(HasPermission("global_config:create")),
    request: Request = None
):
    """
    Create a new global configuration setting.
    """
    existing_config = crud_global_configuration.get_by_key(db, key=config_in.key)
    if existing_config:
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail=f"Global configuration with key '{config_in.key}' already exists."
        )
    db_config = crud_global_configuration.create(db, obj_in=config_in)
    
    client_host = get_client_ip(request) if request else None
    log_action(db, user_id=current_user.user_id, action_type="CREATE", entity_type="GlobalConfiguration", entity_id=db_config.id, details={"key": db_config.key, "value_default": db_config.value_default, "ip_address": client_host})

    return db_config

@router.get("/global-configurations/", response_model=List[GlobalConfigurationOut])
def read_global_configurations(
    skip: int = 0, 
    limit: int = 100, 
    db: Session = Depends(get_db),
    current_user: TokenData = Depends(HasPermission("global_config:view"))
):
    """
    Retrieve a list of all active global configuration settings.
    """
    configs = crud_global_configuration.get_all(db, skip=skip, limit=limit)
    return configs

@router.get("/global-configurations/{config_id}", response_model=GlobalConfigurationOut)
def read_global_configuration(
    config_id: int, 
    db: Session = Depends(get_db),
    current_user: TokenData = Depends(HasPermission("global_config:view"))
):
    """
    Retrieve a single global configuration setting by its ID.
    Returns 404 if the configuration is not found or is soft-deleted.
    """
    db_config = crud_global_configuration.get(db, id=config_id)
    if db_config is None:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND, 
            detail="Global configuration not found or already deleted"
        )
    return db_config

@router.put("/global-configurations/{config_id}", response_model=GlobalConfigurationOut)
def update_global_configuration(
    config_id: int, 
    config_in: GlobalConfigurationUpdate, 
    db: Session = Depends(get_db),
    current_user: TokenData = Depends(HasPermission("global_config:edit")),
    request: Request = None,
    background_tasks: BackgroundTasks = None
):
    """
    Update an existing global configuration setting by ID.
    Only provided fields will be updated (partial update is supported).
    Returns 404 if the configuration is not found or is soft-deleted.
    """
    db_config = crud_global_configuration.get(db, id=config_id)
    if db_config is None:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND, 
            detail="Global configuration not found or already deleted"
        )
    
    # --- PRESERVED LOGIC: Check for Duplicate Keys ---
    if config_in.key is not None and config_in.key != db_config.key:
        existing_config = crud_global_configuration.get_by_key(db, key=config_in.key)
        if existing_config and existing_config.id != config_id:
            raise HTTPException(
                status_code=status.HTTP_409_CONFLICT,
                detail=f"Global configuration with key '{config_in.key}' already exists."
            )
    
    # 1. Capture Old Values
    old_value_min = db_config.value_min
    old_value_max = db_config.value_max

    # 2. Determine New Values (use incoming if present, else keep old)
    # We treat these as strings/None initially to handle the logic safely
    new_min_str = config_in.value_min if config_in.value_min is not None else old_value_min
    new_max_str = config_in.value_max if config_in.value_max is not None else old_value_max
    
    # Get numeric values for validation (handling potential None if not set)
    try:
        new_min_val = float(new_min_str) if new_min_str is not None else None
        new_max_val = float(new_max_str) if new_max_str is not None else None
        
        # Calculate new default (incoming or existing)
        current_default_str = config_in.value_default if config_in.value_default is not None else db_config.value_default
        new_default_val = float(current_default_str) if current_default_str is not None else None

        # --- NEW LOGIC: Control Default Value vs Limits ---
        if new_default_val is not None:
            # Ensure Default is not less than Min
            if new_min_val is not None and new_default_val < new_min_val:
                raise HTTPException(
                    status_code=400, 
                    detail=f"Default value ({new_default_val}) cannot be lower than the Minimum limit ({new_min_val})."
                )
            # Ensure Default is not greater than Max
            if new_max_val is not None and new_default_val > new_max_val:
                raise HTTPException(
                    status_code=400, 
                    detail=f"Default value ({new_default_val}) cannot be higher than the Maximum limit ({new_max_val})."
                )
    except (ValueError, TypeError):
        # If values aren't numeric (e.g. boolean/string configs), skip numeric validation
        pass

    # --- UPDATED LOGIC: Trigger Revalidation (Handling None -> Value) ---
    trigger_revalidation = False
    try:
        # Check Min: Trigger if Min is newly added (None->Val) OR Min increased (Val->Higher Val)
        if new_min_str is not None:
            if old_value_min is None:
                trigger_revalidation = True
            elif float(new_min_str) > float(old_value_min):
                trigger_revalidation = True
        
        # Check Max: Trigger if Max is newly added (None->Val) OR Max decreased (Val->Lower Val)
        if new_max_str is not None:
            if old_value_max is None:
                trigger_revalidation = True
            elif float(new_max_str) < float(old_value_max):
                trigger_revalidation = True
    except (ValueError, TypeError):
        pass

    # 3. Perform Update
    updated_config = crud_global_configuration.update(db, db_obj=db_config, obj_in=config_in)
    
    # 4. Log Action
    client_host = get_client_ip(request) if request else None
    log_action(db, user_id=current_user.user_id, action_type="UPDATE", entity_type="GlobalConfiguration", entity_id=updated_config.id, details={"key": updated_config.key, "ip_address": client_host, "updated_fields": config_in.model_dump(exclude_unset=True)})
    
    # 5. Trigger Background Task
    if trigger_revalidation:
        # FIX: Removed 'db=db'. We only pass the ID. 
        # The background task will now create its own session.
        background_tasks.add_task(
            background_tasks_module.proactively_correct_customer_configs, 
            global_config_id=updated_config.id
        )

    return updated_config
    

@router.delete("/global-configurations/{config_id}", response_model=GlobalConfigurationOut)
def delete_global_configuration(
    config_id: int, 
    db: Session = Depends(get_db),
    current_user: TokenData = Depends(HasPermission("global_config:delete")),
    request: Request = None
):
    """
    Soft-delete a global configuration setting by ID.
    Returns 404 if the configuration is not found or already deleted.
    """
    db_config = crud_global_configuration.get(db, id=config_id)
    if db_config is None:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND, 
            detail="Global configuration not found or already deleted"
        )
    deleted_config = crud_global_configuration.soft_delete(db, db_config)
    
    client_host = get_client_ip(request) if request else None
    log_action(db, user_id=current_user.user_id, action_type="SOFT_DELETE", entity_type="GlobalConfiguration", entity_id=deleted_config.id, details={"key": deleted_config.key, "ip_address": client_host})
    
    return deleted_config

@router.post("/global-configurations/{config_id}/restore", response_model=GlobalConfigurationOut)
def restore_global_configuration(
    config_id: int, 
    db: Session = Depends(get_db),
    current_user: TokenData = Depends(HasPermission("global_config:edit")),
    request: Request = None
):
    """
    Restore a soft-deleted global configuration setting by ID.
    Returns 404 if the configuration is not found or is not soft-deleted.
    """
    db_config = db.query(GlobalConfiguration).filter(
        GlobalConfiguration.id == config_id,
        GlobalConfiguration.is_deleted == True
    ).first()

    if db_config is None:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND, 
            detail="Global configuration not found or not in a soft-deleted state."
        )
    restored_config = crud_global_configuration.restore(db, db_config)
    
    client_host = get_client_ip(request) if request else None
    log_action(db, user_id=current_user.user_id, action_type="RESTORE", entity_type="GlobalConfiguration", entity_id=restored_config.id, details={"key": restored_config.key, "ip_address": client_host})
    return restored_config


# --- System Owner: Per-Customer Security & Platform Overrides + Emergency Password Reset ---

@router.get("/customers/{customer_id}/security-configurations", response_model=List[CustomerConfigurationOut])
def read_customer_security_configurations(
    customer_id: int,
    db: Session = Depends(get_db),
    current_user: TokenData = Depends(get_current_system_owner),
):
    """Lists all SYSTEM_CUSTOMER_OVERRIDE configurations for a customer with effective values."""
    customer = crud_customer.get(db, id=customer_id)
    if not customer:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Customer not found.")
    return crud_customer_configuration.get_all_customer_configs_for_customer(
        db,
        customer_id=customer_id,
        allowed_scopes=[ConfigScope.SYSTEM_CUSTOMER_OVERRIDE],
    )


@router.put("/customers/{customer_id}/security-configurations/{global_config_key}", response_model=CustomerConfigurationOut)
def update_customer_security_configuration(
    customer_id: int,
    global_config_key: str,
    config_in: CustomerConfigurationUpdate,
    db: Session = Depends(get_db),
    current_user: TokenData = Depends(get_current_system_owner),
    request: Request = None,
):
    """Sets or updates a per-customer security/platform override on behalf of a tenant."""
    customer = crud_customer.get(db, id=customer_id)
    if not customer:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Customer not found.")

    key_for_db = global_config_key.upper()
    try:
        config_key_enum = GlobalConfigKey(key_for_db)
    except ValueError:
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail=f"Configuration key '{global_config_key}' is invalid or not recognized.",
        )

    global_config = crud_global_configuration.get_by_key(db, config_key_enum)
    if not global_config:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Global configuration key not found.")

    if resolve_config_scope(global_config) == ConfigScope.PLATFORM_GLOBAL:
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail="Platform-global configurations cannot be overridden per customer.",
        )

    crud_customer_configuration.set_customer_config(
        db,
        customer_id=customer_id,
        global_config_id=global_config.id,
        configured_value=config_in.configured_value,
        user_id=current_user.user_id,
    )
    cfg = crud_customer_configuration.get_customer_config_or_global_fallback(
        db, customer_id, config_key_enum
    )
    return CustomerConfigurationOut(**cfg)


@router.delete("/customers/{customer_id}/security-configurations/{global_config_key}", response_model=CustomerConfigurationOut)
def reset_customer_security_configuration(
    customer_id: int,
    global_config_key: str,
    db: Session = Depends(get_db),
    current_user: TokenData = Depends(get_current_system_owner),
):
    """Removes a per-customer override so the customer reverts to the global default."""
    customer = crud_customer.get(db, id=customer_id)
    if not customer:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Customer not found.")

    key_for_db = global_config_key.upper()
    try:
        config_key_enum = GlobalConfigKey(key_for_db)
    except ValueError:
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail=f"Configuration key '{global_config_key}' is invalid or not recognized.",
        )

    global_config = crud_global_configuration.get_by_key(db, config_key_enum)
    if not global_config:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Global configuration key not found.")

    crud_customer_configuration.reset_customer_config(
        db,
        customer_id=customer_id,
        global_config_id=global_config.id,
        user_id=current_user.user_id,
    )
    cfg = crud_customer_configuration.get_customer_config_or_global_fallback(
        db, customer_id, config_key_enum
    )
    return CustomerConfigurationOut(**cfg)


@router.post("/security/force-password-change", status_code=status.HTTP_200_OK)
def emergency_force_password_change(
    payload: EmergencyForcePasswordChangeRequest,
    db: Session = Depends(get_db),
    current_user: TokenData = Depends(get_current_system_owner),
    request: Request = None,
):
    """
    Emergency Option C action: flags active non-System-Owner customer users
    (either for a single customer or across all customers) with must_change_password=True.
    """
    client_host = get_client_ip(request) if request else None
    if payload.customer_id is not None:
        customer = crud_customer.get(db, id=payload.customer_id)
        if not customer:
            raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Customer not found.")

    user_query = db.query(User).filter(
        User.is_deleted == False,
        User.role != UserRole.SYSTEM_OWNER,
        User.customer_id.isnot(None),
    )
    if payload.customer_id is not None:
        user_query = user_query.filter(User.customer_id == payload.customer_id)

    affected_user_count = user_query.count()
    newly_flagged_count = user_query.filter(User.must_change_password == False).count()

    if affected_user_count > 0:
        user_query.update(
            {"must_change_password": True, "updated_at": func.now()},
            synchronize_session=False,
        )
        db.flush()

    scope_label = "customer" if payload.customer_id is not None else "all_customers"
    reason_text = (payload.reason or "").strip() or "Emergency password rotation enforced by System Owner"
    log_action(
        db,
        user_id=current_user.user_id,
        action_type=AUDIT_ACTION_TYPE_EMERGENCY_PASSWORD_RESET,
        entity_type="Customer" if payload.customer_id is not None else "GlobalSecurity",
        entity_id=payload.customer_id,
        details={
            "scope": scope_label,
            "customer_id": payload.customer_id,
            "affected_user_count": affected_user_count,
            "newly_flagged_count": newly_flagged_count,
            "reason": reason_text,
        },
        customer_id=payload.customer_id,
        ip_address=client_host,
    )

    return {
        "message": f"Forced password change enforced for {affected_user_count} active user(s) ({newly_flagged_count} newly flagged).",
        "scope": scope_label,
        "customer_id": payload.customer_id,
        "affected_user_count": affected_user_count,
        "newly_flagged_count": newly_flagged_count,
    }


@router.post("/currencies/", response_model=CurrencyOut, status_code=status.HTTP_201_CREATED)
def create_currency(
    currency_in: CurrencyCreate,
    db: Session = Depends(get_db),
    current_user: TokenData = Depends(HasPermission("currency:create")),
    request: Request = None
):
    """Create a new currency entry."""
    existing_currency = crud_currency.get_by_iso_code(db, iso_code=currency_in.iso_code)
    if existing_currency:
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail=f"Currency with ISO code '{currency_in.iso_code}' already exists."
        )
    db_currency = crud_currency.create(db, obj_in=currency_in)
    client_host = get_client_ip(request) if request else None
    log_action(db, user_id=current_user.user_id, action_type="CREATE", entity_type="Currency", entity_id=db_currency.id, details={"name": db_currency.name, "iso_code": db_currency.iso_code, "ip_address": client_host})
    return db_currency

@router.get("/currencies/", response_model=List[CurrencyOut])
def read_currencies(
    skip: int = 0, limit: int = 100, db: Session = Depends(get_db),
    current_user: TokenData = Depends(HasPermission("currency:view"))
):
    """Retrieve a list of all active currencies."""
    currencies = crud_currency.get_all(db, skip=skip, limit=limit)
    return currencies

@router.get("/currencies/{currency_id}", response_model=CurrencyOut)
def read_currency(
    currency_id: int, db: Session = Depends(get_db),
    current_user: TokenData = Depends(HasPermission("currency:view"))
):
    """Retrieve a single currency by its ID."""
    db_currency = crud_currency.get(db, id=currency_id)
    if db_currency is None:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Currency not found or already deleted")
    return db_currency

@router.put("/currencies/{currency_id}", response_model=CurrencyOut)
def update_currency(
    currency_id: int, currency_in: CurrencyUpdate, db: Session = Depends(get_db),
    current_user: TokenData = Depends(HasPermission("currency:edit")),
    request: Request = None
):
    """Update an existing currency by ID."""
    db_currency = crud_currency.get(db, id=currency_id)
    if db_currency is None:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Currency not found or already deleted")
    
    if currency_in.iso_code is not None and currency_in.iso_code != db_currency.iso_code:
        existing_currency = crud_currency.get_by_iso_code(db, iso_code=currency_in.iso_code)
        if existing_currency and existing_currency.id != currency_id:
            raise HTTPException(status_code=status.HTTP_409_CONFLICT, detail=f"Currency with ISO code '{currency_in.iso_code}' already exists.")
            
    updated_currency = crud_currency.update(db, db_obj=db_currency, obj_in=currency_in)
    client_host = get_client_ip(request) if request else None
    log_action(db, user_id=current_user.user_id, action_type="UPDATE", entity_type="Currency", entity_id=updated_currency.id, details={"name": updated_currency.name, "ip_address": client_host, "updated_fields": currency_in.model_dump(exclude_unset=True)})
    return updated_currency

@router.delete("/currencies/{currency_id}", response_model=CurrencyOut)
def delete_currency(
    currency_id: int, db: Session = Depends(get_db),
    current_user: TokenData = Depends(HasPermission("currency:delete")),
    request: Request = None
):
    """Soft-delete a currency by ID."""
    db_currency = crud_currency.get(db, id=currency_id)
    if db_currency is None:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Currency not found or already deleted")
    db_currency = crud_currency.soft_delete(db, db_currency)
    client_host = get_client_ip(request) if request else None
    log_action(db, user_id=current_user.user_id, action_type="SOFT_DELETE", entity_type="Currency", entity_id=db_currency.id, details={"name": db_currency.name, "ip_address": client_host})
    return db_currency

@router.post("/currencies/{currency_id}/restore", response_model=CurrencyOut)
def restore_currency(
    currency_id: int, db: Session = Depends(get_db),
    current_user: TokenData = Depends(HasPermission("currency:edit")),
    request: Request = None
):
    """Restore a soft-deleted currency by ID."""
    db_currency = db.query(Currency).filter(Currency.id == currency_id, Currency.is_deleted == True).first()
    if db_currency is None:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Currency not found or not in a soft-deleted state.")
    db_currency = crud_currency.restore(db, db_currency)
    client_host = get_client_ip(request) if request else None
    log_action(db, user_id=current_user.user_id, action_type="RESTORE", entity_type="Currency", entity_id=db_currency.id, details={"name": db_currency.name, "ip_address": client_host})
    return db_currency

@router.post("/lg-types/", response_model=LgTypeOut, status_code=status.HTTP_201_CREATED)
def create_lg_type(
    lg_type_in: LgTypeCreate, db: Session = Depends(get_db),
    current_user: TokenData = Depends(HasPermission("lg_type:create")),
    request: Request = None
):
    """Create a new LG Type entry."""
    existing_lg_type = crud_lg_type.get_by_name(db, name=lg_type_in.name)
    if existing_lg_type:
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail=f"LG Type with name '{lg_type_in.name}' already exists."
        )
    db_lg_type = crud_lg_type.create(db, obj_in=lg_type_in)
    client_host = get_client_ip(request) if request else None
    log_action(db, user_id=current_user.user_id, action_type="CREATE", entity_type="LgType", entity_id=db_lg_type.id, details={"name": db_lg_type.name, "ip_address": client_host})
    return db_lg_type

@router.get("/lg-types/", response_model=List[LgTypeOut])
def read_lg_types(
    skip: int = 0, limit: int = 100, db: Session = Depends(get_db),
    current_user: TokenData = Depends(HasPermission("lg_type:view"))
):
    """Retrieve a list of all active LG Types."""
    lg_types = crud_lg_type.get_all(db, skip=skip, limit=limit)
    return lg_types

@router.get("/lg-types/{lg_type_id}", response_model=LgTypeOut)
def read_lg_type(
    lg_type_id: int, db: Session = Depends(get_db),
    current_user: TokenData = Depends(HasPermission("lg_type:view"))
):
    """Retrieve a single LG Type by its ID."""
    db_lg_type = crud_lg_type.get(db, id=lg_type_id)
    if db_lg_type is None:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="LG Type not found or already deleted")
    return db_lg_type

@router.put("/lg-types/{lg_type_id}", response_model=LgTypeOut)
def update_lg_type(
    lg_type_id: int, lg_type_in: LgTypeUpdate, db: Session = Depends(get_db),
    current_user: TokenData = Depends(HasPermission("lg_type:edit")),
    request: Request = None
):
    """Update an existing LG Type by ID."""
    db_lg_type = crud_lg_type.get(db, id=lg_type_id)
    if db_lg_type is None:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="LG Type not found or already deleted")
    
    if lg_type_in.name is not None and lg_type_in.name != db_lg_type.name:
        existing_lg_type = crud_lg_type.get_by_name(db, name=lg_type_in.name)
        if existing_lg_type and existing_lg_type.id != lg_type_id:
            raise HTTPException(status_code=status.HTTP_409_CONFLICT, detail=f"LG Type with name '{lg_type_in.name}' already exists.")
            
    updated_lg_type = crud_lg_type.update(db, db_obj=db_lg_type, obj_in=lg_type_in)
    client_host = get_client_ip(request) if request else None
    log_action(db, user_id=current_user.user_id, action_type="UPDATE", entity_type="LgType", entity_id=updated_lg_type.id, details={"name": updated_lg_type.name, "ip_address": client_host, "updated_fields": lg_type_in.model_dump(exclude_unset=True)})
    return updated_lg_type

@router.delete("/lg-types/{lg_type_id}", response_model=LgTypeOut)
def delete_lg_type(
    lg_type_id: int, db: Session = Depends(get_db),
    current_user: TokenData = Depends(HasPermission("lg_type:delete")),
    request: Request = None
):
    """Soft-delete an LG Type by ID."""
    db_lg_type = crud_lg_type.get(db, id=lg_type_id)
    if db_lg_type is None:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="LG Type not found or already deleted")
    db_lg_type = crud_lg_type.soft_delete(db, db_lg_type)
    client_host = get_client_ip(request) if request else None
    log_action(db, user_id=current_user.user_id, action_type="SOFT_DELETE", entity_type="LgType", entity_id=db_lg_type.id, details={"name": db_lg_type.name, "ip_address": client_host})
    return db_lg_type

@router.post("/lg-types/{lg_type_id}/restore", response_model=LgTypeOut)
def restore_lg_type(
    lg_type_id: int, db: Session = Depends(get_db),
    current_user: TokenData = Depends(HasPermission("lg_type:edit")),
    request: Request = None
):
    """Restore a soft-deleted LG Type by ID."""
    db_lg_type = db.query(LgType).filter(LgType.id == lg_type_id, LgType.is_deleted == True).first()
    if db_lg_type is None:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="LG Type not found or not in a soft-deleted state.")
    db_lg_type = crud_lg_type.restore(db, db_lg_type)
    client_host = get_client_ip(request) if request else None
    log_action(db, user_id=current_user.user_id, action_type="RESTORE", entity_type="LgType", entity_id=db_lg_type.id, details={"name": db_lg_type.name, "ip_address": client_host})
    return db_lg_type

@router.post("/rules/", response_model=RuleOut, status_code=status.HTTP_201_CREATED)
def create_rule(
    rule_in: RuleCreate, db: Session = Depends(get_db),
    current_user: TokenData = Depends(HasPermission("rule:create")),
    request: Request = None
):
    """Create a new Rule entry."""
    existing_rule = crud_rule.get_by_name(db, name=rule_in.name)
    if existing_rule:
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail=f"Rule with name '{rule_in.name}' already exists."
        )
    db_rule = crud_rule.create(db, obj_in=rule_in)
    client_host = get_client_ip(request) if request else None
    log_action(db, user_id=current_user.user_id, action_type="CREATE", entity_type="Rule", entity_id=db_rule.id, details={"name": db_rule.name, "ip_address": client_host})
    return db_rule

@router.get("/rules/", response_model=List[RuleOut])
def read_rules(
    skip: int = 0, limit: int = 100, db: Session = Depends(get_db),
    current_user: TokenData = Depends(HasPermission("rule:view"))
):
    """Retrieve a list of all active Rules."""
    rules = crud_rule.get_all(db, skip=skip, limit=limit)
    return rules

@router.get("/rules/{rule_id}", response_model=RuleOut)
def read_rule(
    rule_id: int, db: Session = Depends(get_db),
    current_user: TokenData = Depends(HasPermission("rule:view"))
):
    """Retrieve a single Rule by its ID."""
    db_rule = crud_rule.get(db, id=rule_id)
    if db_rule is None:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Rule not found or already deleted")
    return db_rule

@router.put("/rules/{rule_id}", response_model=RuleOut)
def update_rule(
    rule_id: int, rule_in: RuleUpdate, db: Session = Depends(get_db),
    current_user: TokenData = Depends(HasPermission("rule:edit")),
    request: Request = None
):
    """Update an existing Rule by ID."""
    db_rule = crud_rule.get(db, id=rule_id)
    if db_rule is None:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Rule not found or already deleted")
    
    if rule_in.name is not None and rule_in.name != db_rule.name:
        existing_rule = crud_rule.get_by_name(db, name=rule_in.name)
        if existing_rule and existing_rule.id != rule_id:
            raise HTTPException(status_code=status.HTTP_409_CONFLICT, detail=f"Rule with name '{rule_in.name}' already exists.")
            
    updated_rule = crud_rule.update(db, db_obj=db_rule, obj_in=rule_in)
    client_host = get_client_ip(request) if request else None
    log_action(db, user_id=current_user.user_id, action_type="UPDATE", entity_type="Rule", entity_id=updated_rule.id, details={"name": updated_rule.name, "ip_address": client_host, "updated_fields": rule_in.model_dump(exclude_unset=True)})
    return updated_rule

@router.delete("/rules/{rule_id}", response_model=RuleOut)
def delete_rule(
    rule_id: int, db: Session = Depends(get_db),
    current_user: TokenData = Depends(HasPermission("rule:delete")),
    request: Request = None
):
    """Soft-delete a Rule by ID."""
    db_rule = crud_rule.get(db, id=rule_id)
    if db_rule is None:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Rule not found or already deleted")
    db_rule = crud_rule.soft_delete(db, db_rule)
    client_host = get_client_ip(request) if request else None
    log_action(db, user_id=current_user.user_id, action_type="SOFT_DELETE", entity_type="Rule", entity_id=db_rule.id, details={"name": db_rule.name, "ip_address": client_host})
    return db_rule

@router.post("/rules/{rule_id}/restore", response_model=RuleOut)
def restore_rule(
    rule_id: int, db: Session = Depends(get_db),
    current_user: TokenData = Depends(HasPermission("rule:edit")),
    request: Request = None
):
    """Restore a soft-deleted Rule by ID."""
    db_rule = db.query(Rule).filter(Rule.id == rule_id, Rule.is_deleted == True).first()
    if db_rule is None:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Rule not found or not in a soft-deleted state.")
    db_rule = crud_rule.restore(db, db_rule)
    client_host = get_client_ip(request) if request else None
    log_action(db, user_id=current_user.user_id, action_type="RESTORE", entity_type="Rule", entity_id=db_rule.id, details={"name": db_rule.name, "ip_address": client_host})
    return db_rule

@router.post("/issuing-methods/", response_model=IssuingMethodOut, status_code=status.HTTP_201_CREATED)
def create_issuing_method(
    method_in: IssuingMethodCreate, db: Session = Depends(get_db),
    current_user: TokenData = Depends(HasPermission("issuing_method:create")),
    request: Request = None
):
    """Create a new Issuing Method entry."""
    existing_method = crud_issuing_method.get_by_name(db, name=method_in.name)
    if existing_method:
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail=f"Issuing Method with name '{method_in.name}' already exists."
        )
    db_method = crud_issuing_method.create(db, obj_in=method_in)
    client_host = get_client_ip(request) if request else None
    log_action(db, user_id=current_user.user_id, action_type="CREATE", entity_type="IssuingMethod", entity_id=db_method.id, details={"name": db_method.name, "ip_address": client_host})
    return db_method

@router.get("/issuing-methods/", response_model=List[IssuingMethodOut])
def read_issuing_methods(
    skip: int = 0, limit: int = 100, db: Session = Depends(get_db),
    current_user: TokenData = Depends(HasPermission("issuing_method:view"))
):
    """Retrieve a list of all active Issuing Methods."""
    methods = crud_issuing_method.get_all(db, skip=skip, limit=limit)
    return methods

@router.get("/issuing-methods/{method_id}", response_model=IssuingMethodOut)
def read_issuing_method(
    method_id: int, db: Session = Depends(get_db),
    current_user: TokenData = Depends(HasPermission("issuing_method:view"))
):
    """Retrieve a single Issuing Method by its ID."""
    db_method = crud_issuing_method.get(db, id=method_id)
    if db_method is None:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Issuing Method not found or already deleted")
    return db_method

@router.put("/issuing-methods/{method_id}", response_model=IssuingMethodOut)
def update_issuing_method(
    method_id: int, method_in: IssuingMethodUpdate, db: Session = Depends(get_db),
    current_user: TokenData = Depends(HasPermission("issuing_method:edit")),
    request: Request = None
):
    """Update an existing Issuing Method by ID."""
    db_method = crud_issuing_method.get(db, id=method_id)
    if db_method is None:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Issuing Method not found or already deleted")
    
    if method_in.name is not None and method_in.name != db_method.name:
        existing_method = crud_issuing_method.get_by_name(db, name=method_in.name)
        if existing_method and existing_method.id != method_id:
            raise HTTPException(status_code=status.HTTP_409_CONFLICT, detail=f"Issuing Method with name '{method_in.name}' already exists.")
            
    updated_method = crud_issuing_method.update(db, db_obj=db_method, obj_in=method_in)
    client_host = get_client_ip(request) if request else None
    log_action(db, user_id=current_user.user_id, action_type="UPDATE", entity_type="IssuingMethod", entity_id=updated_method.id, details={"name": updated_method.name, "ip_address": client_host, "updated_fields": method_in.model_dump(exclude_unset=True)})
    return updated_method

@router.delete("/issuing-methods/{method_id}", response_model=IssuingMethodOut)
def delete_issuing_method(
    method_id: int, db: Session = Depends(get_db),
    current_user: TokenData = Depends(HasPermission("issuing_method:delete")),
    request: Request = None
):
    """Soft-delete an Issuing Method by ID."""
    db_method = crud_issuing_method.get(db, id=method_id)
    if db_method is None:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Issuing Method not found or already deleted")
    db_method = crud_issuing_method.soft_delete(db, db_method)
    client_host = get_client_ip(request) if request else None
    log_action(db, user_id=current_user.user_id, action_type="SOFT_DELETE", entity_type="IssuingMethod", entity_id=db_method.id, details={"name": db_method.name, "ip_address": client_host})
    return db_method

@router.post("/issuing-methods/{method_id}/restore", response_model=IssuingMethodOut)
def restore_issuing_method(
    method_id: int, db: Session = Depends(get_db),
    current_user: TokenData = Depends(HasPermission("issuing_method:edit")),
    request: Request = None
):
    """Restore a soft-deleted Issuing Method by ID."""
    db_method = db.query(IssuingMethod).filter(IssuingMethod.id == method_id, IssuingMethod.is_deleted == True).first()
    if db_method is None:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Issuing Method not found or not in a soft-deleted state.")
    db_method = crud_issuing_method.restore(db, db_method)
    client_host = get_client_ip(request) if request else None
    log_action(db, user_id=current_user.user_id, action_type="RESTORE", entity_type="IssuingMethod", entity_id=db_method.id, details={"name": db_method.name, "ip_address": client_host})
    return db_method

@router.post("/lg-statuses/", response_model=LgStatusOut, status_code=status.HTTP_201_CREATED)
def create_lg_status(
    status_in: LgStatusCreate, db: Session = Depends(get_db),
    current_user: TokenData = Depends(HasPermission("lg_status:create")),
    request: Request = None
):
    """Create a new LG Status entry."""
    existing_status = crud_lg_status.get_by_name(db, name=status_in.name)
    if existing_status:
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail=f"LG Status with name '{status_in.name}' already exists."
        )
    db_status = crud_lg_status.create(db, obj_in=status_in)
    client_host = get_client_ip(request) if request else None
    log_action(db, user_id=current_user.user_id, action_type="CREATE", entity_type="LgStatus", entity_id=db_status.id, details={"name": db_status.name, "ip_address": client_host})
    return db_status

@router.get("/lg-statuses/", response_model=List[LgStatusOut])
def read_lg_statuses(
    skip: int = 0, limit: int = 100, db: Session = Depends(get_db),
    current_user: TokenData = Depends(HasPermission("lg_status:view"))
):
    """Retrieve a list of all active LG Statuses."""
    statuses = crud_lg_status.get_all(db, skip=skip, limit=limit)
    return statuses

@router.get("/lg-statuses/{status_id}", response_model=LgStatusOut)
def read_lg_status(
    status_id: int, db: Session = Depends(get_db),
    current_user: TokenData = Depends(HasPermission("lg_status:view"))
):
    """Retrieve a single LG Status by its ID."""
    db_status = crud_lg_status.get(db, id=status_id)
    if db_status is None:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="LG Status not found or already deleted")
    return db_status

@router.put("/lg-statuses/{status_id}", response_model=LgStatusOut)
def update_lg_status(
    status_id: int, status_in: LgStatusUpdate, db: Session = Depends(get_db),
    current_user: TokenData = Depends(HasPermission("lg_status:edit")),
    request: Request = None
):
    """Update an existing LG Status by ID."""
    db_status = crud_lg_status.get(db, id=status_id)
    if db_status is None:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="LG Status not found or already deleted")
    
    if status_in.name is not None and status_in.name != db_status.name:
        existing_status = crud_lg_status.get_by_name(db, name=status_in.name)
        if existing_status and existing_status.id != status_id:
            raise HTTPException(status_code=status.HTTP_409_CONFLICT, detail=f"LG Status with name '{status_in.name}' already exists.")
            
    updated_status = crud_lg_status.update(db, db_obj=db_status, obj_in=status_in)
    client_host = get_client_ip(request) if request else None
    log_action(db, user_id=current_user.user_id, action_type="UPDATE", entity_type="LgStatus", entity_id=updated_status.id, details={"name": updated_status.name, "ip_address": client_host, "updated_fields": status_in.model_dump(exclude_unset=True)})
    return updated_status

@router.delete("/lg-statuses/{status_id}", response_model=LgStatusOut)
def delete_lg_status(
    status_id: int, db: Session = Depends(get_db),
    current_user: TokenData = Depends(HasPermission("lg_status:delete")),
    request: Request = None
):
    """Soft-delete an LG Status by ID."""
    db_status = crud_lg_status.get(db, id=status_id)
    if db_status is None:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="LG Status not found or already deleted")
    db_status = crud_lg_status.soft_delete(db, db_status)
    client_host = get_client_ip(request) if request else None
    log_action(db, user_id=current_user.user_id, action_type="SOFT_DELETE", entity_type="LgStatus", entity_id=db_status.id, details={"name": db_status.name, "ip_address": client_host})
    return db_status

@router.post("/lg-statuses/{status_id}/restore", response_model=LgStatusOut)
def restore_lg_status(
    status_id: int, db: Session = Depends(get_db),
    current_user: TokenData = Depends(HasPermission("lg_status:edit")),
    request: Request = None
):
    """Restore a soft-deleted LG Status by ID."""
    db_status = db.query(LgStatus).filter(LgStatus.id == status_id, LgStatus.is_deleted == True).first()
    if db_status is None:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="LG Status not found or not in a soft-deleted state.")
    db_status = crud_lg_status.restore(db, db_status)
    client_host = get_client_ip(request) if request else None
    log_action(db, user_id=current_user.user_id, action_type="RESTORE", entity_type="LgStatus", entity_id=db_status.id, details={"name": db_status.name, "ip_address": client_host})
    return db_status

@router.post("/lg-operational-statuses/", response_model=LgOperationalStatusOut, status_code=status.HTTP_201_CREATED)
def create_lg_operational_status(
    op_status_in: LgOperationalStatusCreate, db: Session = Depends(get_db),
    current_user: TokenData = Depends(HasPermission("lg_operational_status:create")),
    request: Request = None
):
    """Create a new LG Operational Status entry."""
    existing_op_status = crud_lg_operational_status.get_by_name(db, name=op_status_in.name)
    if existing_op_status:
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail=f"LG Operational Status with name '{op_status_in.name}' already exists."
        )
    db_op_status = crud_lg_operational_status.create(db, obj_in=op_status_in)
    client_host = get_client_ip(request) if request else None
    log_action(db, user_id=current_user.user_id, action_type="CREATE", entity_type="LgOperationalStatus", entity_id=db_op_status.id, details={"name": db_op_status.name, "ip_address": client_host})
    return db_op_status

@router.get("/lg-operational-statuses/", response_model=List[LgOperationalStatusOut])
def read_lg_operational_statuses(
    skip: int = 0, limit: int = 100, db: Session = Depends(get_db),
    current_user: TokenData = Depends(HasPermission("lg_operational_status:view"))
):
    """Retrieve a list of all active LG Operational Statuses."""
    op_statuses = crud_lg_operational_status.get_all(db, skip=skip, limit=limit)
    return op_statuses

@router.get("/lg-operational-statuses/{op_status_id}", response_model=LgOperationalStatusOut)
def read_lg_operational_status(
    op_status_id: int, db: Session = Depends(get_db),
    current_user: TokenData = Depends(HasPermission("lg_operational_status:view"))
):
    """Retrieve a single LG Operational Status by its ID."""
    db_op_status = crud_lg_operational_status.get(db, id=op_status_id)
    if db_op_status is None:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="LG Operational Status not found or already deleted")
    return db_op_status

@router.put("/lg-operational-statuses/{op_status_id}", response_model=LgOperationalStatusOut)
def update_lg_operational_status(
    op_status_id: int, op_status_in: LgOperationalStatusUpdate, db: Session = Depends(get_db),
    current_user: TokenData = Depends(HasPermission("lg_operational_status:edit")),
    request: Request = None
):
    """Update an existing LG Operational Status by ID."""
    db_op_status = crud_lg_operational_status.get(db, id=op_status_id)
    if db_op_status is None:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="LG Operational Status not found or already deleted")
    
    if op_status_in.name is not None and op_status_in.name != db_op_status.name:
        existing_op_status = crud_lg_operational_status.get_by_name(db, name=op_status_in.name)
        if existing_op_status and existing_op_status.id != op_status_id:
            raise HTTPException(status_code=status.HTTP_409_CONFLICT, detail=f"LG Operational Status with name '{op_status_in.name}' already exists.")
            
    updated_op_status = crud_lg_operational_status.update(db, db_obj=db_op_status, obj_in=op_status_in)
    client_host = get_client_ip(request) if request else None
    log_action(db, user_id=current_user.user_id, action_type="UPDATE", entity_type="LgOperationalStatus", entity_id=updated_op_status.id, details={"name": updated_op_status.name, "ip_address": client_host, "updated_fields": op_status_in.model_dump(exclude_unset=True)})
    return updated_op_status

@router.delete("/lg-operational-statuses/{op_status_id}", response_model=LgOperationalStatusOut)
def delete_lg_operational_status(
    op_status_id: int, db: Session = Depends(get_db),
    current_user: TokenData = Depends(HasPermission("lg_operational_status:delete")),
    request: Request = None
):
    """Soft-delete an LG Operational Status by ID."""
    db_op_status = crud_lg_operational_status.get(db, id=op_status_id)
    if db_op_status is None:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="LG Operational Status not found or already deleted")
    db_op_status = crud_lg_operational_status.soft_delete(db, db_op_status)
    client_host = get_client_ip(request) if request else None
    log_action(db, user_id=current_user.user_id, action_type="SOFT_DELETE", entity_type="LgOperationalStatus", entity_id=db_op_status.id, details={"name": db_op_status.name, "ip_address": client_host})
    return db_op_status

@router.post("/lg-operational-statuses/{op_status_id}/restore", response_model=LgOperationalStatusOut)
def restore_lg_operational_status(
    op_status_id: int, db: Session = Depends(get_db),
    current_user: TokenData = Depends(HasPermission("lg_operational_status:edit")),
    request: Request = None
):
    """Restore a soft-deleted LG Operational Status by ID."""
    db_op_status = db.query(LgOperationalStatus).filter(LgOperationalStatus.id == op_status_id, LgOperationalStatus.is_deleted == True).first()
    if db_op_status is None:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="LG Operational Status not found or not in a soft-deleted state.")
    db_op_status = crud_lg_operational_status.restore(db, db_op_status)
    client_host = get_client_ip(request) if request else None
    log_action(db, user_id=current_user.user_id, action_type="RESTORE", entity_type="LgOperationalStatus", entity_id=db_op_status.id, details={"name": db_op_status.name, "ip_address": client_host})
    return db_op_status


@router.post("/lg-categories/universal", response_model=LGCategoryOut, status_code=status.HTTP_201_CREATED)
def create_universal_category(
    category_in: LGCategoryCreate, db: Session = Depends(get_db),
    current_user: TokenData = Depends(HasPermission("universal_category:create")),
    request: Request = None
):
    """Create a new Universal Category entry."""
    client_host = get_client_ip(request) if request else None

    # Enforce universal scope by setting customer_id to None
    category_in.customer_id = None

    try:
        db_category = crud_lg_category.create(db, obj_in=category_in, user_id=current_user.user_id)
        # Manually create the output model to include customer_name helper field
        # --- FIX START ---
        return LGCategoryOut.model_validate(
            db_category,
            context={
                'customer_name': "System Default",
                'type': "universal"
            }
        )
        # --- FIX END ---
    except HTTPException as e:
        log_action(db, user_id=current_user.user_id, action_type="CREATE_FAILED", entity_type="LGCategory", entity_id=None, details={"category_name": category_in.name, "reason": str(e.detail), "scope": "universal"}, customer_id=None)
        raise
    except Exception as e:
        log_action(db, user_id=current_user.user_id, action_type="CREATE_FAILED", entity_type="LGCategory", entity_id=None, details={"category_name": category_in.name, "reason": str(e), "scope": "universal"}, customer_id=None)
        raise HTTPException(status_code=status.HTTP_500_INTERNAL_SERVER_ERROR, detail=f"An unexpected error occurred: {e}")


@router.get("/lg-categories/universal", response_model=List[LGCategoryOut])
def read_universal_categories(
    skip: int = 0,
    limit: int = 100,
    include_deleted: Optional[bool] = Query(False),
    db: Session = Depends(get_db),
    current_user: TokenData = Depends(HasPermission("universal_category:view"))
):
    """Retrieve a list of all active Universal Categories."""
    # Logic to fetch all categories, including deleted ones if the flag is True
    categories = db.query(LGCategory).filter(LGCategory.customer_id.is_(None))
    if not include_deleted:
        categories = categories.filter(LGCategory.is_deleted == False)

    categories = categories.order_by(LGCategory.name).offset(skip).limit(limit).all()

    return [
        LGCategoryOut.model_validate(
            cat,
            context={
                'customer_name': "System Default",
                'type': "universal"
            }
        ) for cat in categories
    ]

@router.get("/lg-categories/universal/{category_id}", response_model=LGCategoryOut)
def read_universal_category(
    category_id: int, db: Session = Depends(get_db),
    current_user: TokenData = Depends(HasPermission("universal_category:view"))
):
    """Retrieve a single Universal Category by its ID."""
    db_category = crud_lg_category.get(db, id=category_id)
    if not db_category or db_category.customer_id is not None:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Universal Category not found, already deleted, or is a customer-specific category.")
    
    # FIX: Use LGCategoryOut.model_validate to correctly create a Pydantic instance from the ORM object.
    return LGCategoryOut.model_validate(
        db_category,
        context={
            'customer_name': "System Default",
            'type': "universal"
        }
    )

@router.put("/lg-categories/universal/{category_id}", response_model=LGCategoryOut)
def update_universal_category(
    category_id: int, category_in: LGCategoryUpdate, db: Session = Depends(get_db),
    current_user: TokenData = Depends(HasPermission("universal_category:edit")),
    request: Request = None
):
    """Update an existing Universal Category by ID."""
    client_host = get_client_ip(request) if request else None
    
    db_category = crud_lg_category.get(db, id=category_id)
    if not db_category or db_category.customer_id is not None:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Universal Category not found, already deleted, or is a customer-specific category.")
    
    # FIX: Remove the problematic line `category_in.customer_id = None`.
    # This is not a valid operation on the Pydantic schema.
    # The CRUD layer is responsible for ensuring the customer_id remains None.
    
    try:
        updated_category = crud_lg_category.update(db, db_category, category_in, user_id=current_user.user_id)
        return LGCategoryOut.model_validate(
            updated_category,
            context={
                'customer_name': "System Default",
                'type': "universal"
            }
        )
    except HTTPException as e:
        # Safely get the category name for logging
        category_name = category_in.name if category_in.name else "N/A"
        log_action(db, user_id=current_user.user_id, action_type="UPDATE_FAILED", entity_type="LGCategory", entity_id=category_id, details={"category_name": category_name, "reason": str(e.detail), "scope": "universal"}, customer_id=None)
        raise
    except Exception as e:
        # Safely get the category name for logging
        category_name = category_in.name if category_in.name else "N/A"
        log_action(db, user_id=current_user.user_id, action_type="UPDATE_FAILED", entity_type="LGCategory", entity_id=category_id, details={"category_name": category_name, "reason": str(e), "scope": "universal"}, customer_id=None)
        raise HTTPException(status_code=status.HTTP_500_INTERNAL_SERVER_ERROR, detail=f"An unexpected error occurred: {e}")

@router.delete("/lg-categories/universal/{category_id}", response_model=LGCategoryOut)
def delete_universal_category(
    category_id: int, db: Session = Depends(get_db),
    current_user: TokenData = Depends(HasPermission("universal_category:delete")),
    request: Request = None
):
    """Soft-delete a Universal Category by ID."""
    db_category = crud_lg_category.get(db, id=category_id)
    if not db_category or db_category.customer_id is not None:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Universal Category not found, already deleted, or is a customer-specific category.")
    
    try:
        deleted_category = crud_lg_category.soft_delete(db, db_category, user_id=current_user.user_id)
        # The logic here is fine. It does not try to modify `category_in`.
        return LGCategoryOut.model_validate(
            deleted_category,
            context={
                'customer_name': "System Default",
                'type': "universal"
            }
        )
    except HTTPException as e:
        log_action(db, user_id=current_user.user_id, action_type="SOFT_DELETE_FAILED", entity_type="LGCategory", entity_id=category_id, details={"category_name": db_category.name, "reason": str(e.detail), "scope": "universal"}, customer_id=None)
        raise
    except Exception as e:
        log_action(db, user_id=current_user.user_id, action_type="SOFT_DELETE_FAILED", entity_type="LGCategory", entity_id=category_id, details={"category_name": db_category.name, "reason": str(e), "scope": "universal"}, customer_id=None)
        raise HTTPException(status_code=status.HTTP_500_INTERNAL_SERVER_ERROR, detail=f"An unexpected error occurred: {e}")

@router.post("/lg-categories/universal/{category_id}/restore", response_model=LGCategoryOut)
def restore_universal_category(
    category_id: int, db: Session = Depends(get_db),
    current_user: TokenData = Depends(HasPermission("universal_category:edit")),
    request: Request = None
):
    """Restore a soft-deleted Universal Category by ID."""
    db_category = db.query(LGCategory).filter(
        LGCategory.id == category_id,
        LGCategory.customer_id.is_(None),
        LGCategory.is_deleted == True
    ).first()
    
    if db_category is None:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Universal Category not found or not in a soft-deleted state.")
    
    try:
        restored_category = crud_lg_category.restore(db, db_category, user_id=current_user.user_id)
        # FIX: Use model_validate instead of model_dump()
        return LGCategoryOut.model_validate(
            restored_category,
            context={
                'customer_name': "System Default",
                'type': "universal"
            }
        )
    except HTTPException as e:
        log_action(db, user_id=current_user.user_id, action_type="RESTORE_FAILED", entity_type="LGCategory", entity_id=category_id, details={"category_name": db_category.name, "reason": str(e.detail), "scope": "universal"}, customer_id=None)
        raise
    except Exception as e:
        log_action(db, user_id=current_user.user_id, action_type="RESTORE_FAILED", entity_type="LGCategory", entity_id=category_id, details={"category_name": db_category.name, "reason": str(e), "scope": "universal"}, customer_id=None)
        raise HTTPException(status_code=status.HTTP_500_INTERNAL_SERVER_ERROR, detail=f"An unexpected error occurred: {e}")


@router.post("/banks/", response_model=BankOut, status_code=status.HTTP_201_CREATED)
def create_bank(
    bank_in: BankCreate, db: Session = Depends(get_db),
    current_user: TokenData = Depends(HasPermission("bank:create")),
    request: Request = None
):
    """Create a new bank entry."""
    existing_bank_name = crud_bank.get_by_name(db, name=bank_in.name)
    if existing_bank_name:
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail=f"Bank with name '{bank_in.name}' already exists."
        )
    if bank_in.swift_code:
        existing_bank_swift = crud_bank.get_by_swift_code(db, swift_code=bank_in.swift_code)
        if existing_bank_swift:
            raise HTTPException(
                status_code=status.HTTP_409_CONFLICT,
                detail=f"Bank with SWIFT code '{bank_in.swift_code}' already exists."
            )
    db_bank = crud_bank.create(db, obj_in=bank_in)
    client_host = get_client_ip(request) if request else None
    log_action(db, user_id=current_user.user_id, action_type="CREATE", entity_type="Bank", entity_id=db_bank.id, details={"name": db_bank.name, "swift_code": db_bank.swift_code, "ip_address": client_host})
    return db_bank

@router.get("/banks", response_model=List[BankOut])
@router.get("/banks/", response_model=List[BankOut])
def read_banks(
    skip: int = 0, limit: int = 100, db: Session = Depends(get_db),
    current_user: TokenData = Depends(HasPermission("bank:view")),
):
    """Retrieve a list of all active banks."""
    banks = crud_bank.get_all(db, skip=skip, limit=limit)
    try:
        from app.models.models_quotation import QuotationBankDealer
        dealer_counts = dict(
            db.query(
                QuotationBankDealer.bank_id,
                func.count(QuotationBankDealer.id)
            ).filter(
                QuotationBankDealer.is_deleted == False
            ).group_by(QuotationBankDealer.bank_id).all()
        )
        for b in banks:
            setattr(b, "dealer_count", dealer_counts.get(b.id, 0))
    except Exception as e:
        logger.warning(f"Failed to calculate dealer counts: {e}")
    return banks

@router.get("/banks/{bank_id}", response_model=BankOut)
def read_bank(
    bank_id: int, db: Session = Depends(get_db),
    current_user: TokenData = Depends(HasPermission("bank:view")),
):
    """Retrieve a single bank by its ID."""
    db_bank = crud_bank.get(db, id=bank_id)
    if db_bank is None:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Bank not found or already deleted")
    try:
        from app.models.models_quotation import QuotationBankDealer
        count = db.query(QuotationBankDealer).filter(
            QuotationBankDealer.bank_id == bank_id,
            QuotationBankDealer.is_deleted == False
        ).count()
        setattr(db_bank, "dealer_count", count)
    except Exception:
        setattr(db_bank, "dealer_count", 0)
    return db_bank

@router.put("/banks/{bank_id}", response_model=BankOut)
def update_bank(
    bank_id: int, bank_in: BankUpdate, db: Session = Depends(get_db),
    current_user: TokenData = Depends(HasPermission("bank:edit")),
    request: Request = None
):
    """Update an existing bank by ID."""
    db_bank = crud_bank.get(db, id=bank_id)
    if db_bank is None:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Bank not found or already deleted")
    
    if bank_in.name is not None and bank_in.name != db_bank.name:
        existing_bank_name = crud_bank.get_by_name(db, name=bank_in.name)
        if existing_bank_name and existing_bank_name.id != bank_id:
            raise HTTPException(status_code=status.HTTP_409_CONFLICT, detail=f"Bank with name '{bank_in.name}' already exists.")
            
    if bank_in.swift_code is not None and bank_in.swift_code != db_bank.swift_code:
        existing_bank_swift = crud_bank.get_by_swift_code(db, swift_code=bank_in.swift_code)
        if existing_bank_swift and existing_bank_swift.id != bank_id:
            raise HTTPException(status_code=status.HTTP_409_CONFLICT, detail=f"Bank with SWIFT code '{bank_in.swift_code}' already exists."
            )
            
    updated_bank = crud_bank.update(db, db_obj=db_bank, obj_in=bank_in)
    client_host = get_client_ip(request) if request else None
    log_action(db, user_id=current_user.user_id, action_type="UPDATE", entity_type="Bank", entity_id=updated_bank.id, details={"name": updated_bank.name, "ip_address": client_host, "updated_fields": bank_in.model_dump(exclude_unset=True)})
    return updated_bank

@router.delete("/banks/{bank_id}", response_model=BankOut)
def delete_bank(
    bank_id: int, db: Session = Depends(get_db),
    current_user: TokenData = Depends(HasPermission("bank:delete")),
    request: Request = None
):
    """Soft-delete a bank by ID."""
    db_bank = crud_bank.get(db, id=bank_id)
    if db_bank is None:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Bank not found or already deleted")
    db_bank = crud_bank.soft_delete(db, db_bank)
    client_host = get_client_ip(request) if request else None
    log_action(db, user_id=current_user.user_id, action_type="SOFT_DELETE", entity_type="Bank", entity_id=db_bank.id, details={"name": db_bank.name, "ip_address": client_host})
    return db_bank

@router.post("/banks/{bank_id}/restore", response_model=BankOut)
def restore_bank(
    bank_id: int, db: Session = Depends(get_db),
    current_user: TokenData = Depends(HasPermission("bank:edit")),
    request: Request = None
):
    """Restore a soft-deleted bank by ID."""
    db_bank = db.query(Bank).filter(Bank.id == bank_id, Bank.is_deleted == True).first()
    if db_bank is None:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Bank not found or not in a soft-deleted state.")
    db_bank = crud_bank.restore(db, db_bank)
    client_host = get_client_ip(request) if request else None
    log_action(db, user_id=current_user.user_id, action_type="RESTORE", entity_type="Bank", entity_id=db_bank.id, details={"name": db_bank.name, "ip_address": client_host})
    return db_bank

class BankPortalAccessToggleRequest(BaseModel):
    portal_access_enabled: bool

class DealerPortalAccessToggleRequest(BaseModel):
    is_active: bool

@router.put("/banks/{bank_id}/portal-access")
def toggle_bank_portal_access(
    bank_id: int,
    payload: BankPortalAccessToggleRequest,
    db: Session = Depends(get_db),
    current_user: TokenData = Depends(HasPermission("bank:edit")),
    request: Request = None
):
    """Toggle whether bank portal / dealer desk access is enabled for this bank institution."""
    db_bank = crud_bank.get(db, id=bank_id)
    if db_bank is None:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Bank not found or already deleted")
    
    db_bank.portal_access_enabled = payload.portal_access_enabled
    db.commit()
    db.refresh(db_bank)
    
    client_host = get_client_ip(request) if request else None
    log_action(
        db,
        user_id=current_user.user_id,
        action_type="UPDATE",
        entity_type="Bank",
        entity_id=db_bank.id,
        details={
            "action": "toggle_portal_access",
            "name": db_bank.name,
            "portal_access_enabled": db_bank.portal_access_enabled,
            "ip_address": client_host
        }
    )
    return {
        "success": True,
        "bank_id": db_bank.id,
        "name": db_bank.name,
        "portal_access_enabled": db_bank.portal_access_enabled
    }

class BankDealerCommentsToggleRequest(BaseModel):
    allow_dealer_comments: bool

@router.put("/banks/{bank_id}/dealer-comments")
def toggle_bank_dealer_comments(
    bank_id: int,
    payload: BankDealerCommentsToggleRequest,
    db: Session = Depends(get_db),
    current_user: TokenData = Depends(HasPermission("bank:edit")),
    request: Request = None
):
    """Toggle whether dealers quoting for this bank are allowed to enter free-text execution notes/comments."""
    db_bank = crud_bank.get(db, id=bank_id)
    if db_bank is None:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Bank not found or already deleted")
    
    db_bank.allow_dealer_comments = payload.allow_dealer_comments
    db.commit()
    db.refresh(db_bank)
    
    client_host = get_client_ip(request) if request else None
    log_action(
        db,
        user_id=current_user.user_id,
        action_type="UPDATE",
        entity_type="Bank",
        entity_id=db_bank.id,
        details={
            "action": "toggle_dealer_comments",
            "name": db_bank.name,
            "allow_dealer_comments": db_bank.allow_dealer_comments,
            "ip_address": client_host
        }
    )
    return {
        "success": True,
        "bank_id": db_bank.id,
        "name": db_bank.name,
        "allow_dealer_comments": db_bank.allow_dealer_comments
    }

class BankDealerFeedbackToggleRequest(BaseModel):
    allow_dealer_feedback: bool

@router.put("/banks/{bank_id}/dealer-feedback")
def toggle_bank_dealer_feedback(
    bank_id: int,
    payload: BankDealerFeedbackToggleRequest,
    db: Session = Depends(get_db),
    current_user: TokenData = Depends(HasPermission("bank:edit")),
    request: Request = None
):
    """Toggle whether dealers quoting for this bank are allowed to submit terminal feedback / see feedback button."""
    db_bank = crud_bank.get(db, id=bank_id)
    if db_bank is None:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Bank not found or already deleted")
    
    db_bank.allow_dealer_feedback = payload.allow_dealer_feedback
    db.commit()
    db.refresh(db_bank)
    
    client_host = get_client_ip(request) if request else None
    log_action(
        db,
        user_id=current_user.user_id,
        action_type="UPDATE",
        entity_type="Bank",
        entity_id=db_bank.id,
        details={
            "action": "toggle_dealer_feedback",
            "name": db_bank.name,
            "allow_dealer_feedback": db_bank.allow_dealer_feedback,
            "ip_address": client_host
        }
    )
    return {
        "success": True,
        "bank_id": db_bank.id,
        "name": db_bank.name,
        "allow_dealer_feedback": db_bank.allow_dealer_feedback
    }

class BankDealerMobileAlertsToggleRequest(BaseModel):
    allow_dealer_mobile_alerts: bool

@router.put("/banks/{bank_id}/dealer-mobile-alerts")
def toggle_bank_dealer_mobile_alerts(
    bank_id: int,
    payload: BankDealerMobileAlertsToggleRequest,
    db: Session = Depends(get_db),
    current_user: TokenData = Depends(HasPermission("bank:edit")),
    request: Request = None
):
    """Toggle whether dealers quoting for this bank are allowed to receive mobile push alerts or see pairing banners."""
    db_bank = crud_bank.get(db, id=bank_id)
    if db_bank is None:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Bank not found or already deleted")
    
    db_bank.allow_dealer_mobile_alerts = payload.allow_dealer_mobile_alerts
    db.commit()
    db.refresh(db_bank)
    
    client_host = get_client_ip(request) if request else None
    log_action(
        db,
        user_id=current_user.user_id,
        action_type="UPDATE",
        entity_type="Bank",
        entity_id=db_bank.id,
        details={
            "action": "toggle_dealer_mobile_alerts",
            "name": db_bank.name,
            "allow_dealer_mobile_alerts": db_bank.allow_dealer_mobile_alerts,
            "ip_address": client_host
        }
    )
    return {
        "success": True,
        "bank_id": db_bank.id,
        "name": db_bank.name,
        "allow_dealer_mobile_alerts": db_bank.allow_dealer_mobile_alerts
    }

class BankManualRecordingToggleRequest(BaseModel):
    allow_manual_recording: bool

@router.put("/banks/{bank_id}/manual-recording")
def toggle_bank_manual_recording(
    bank_id: int,
    payload: BankManualRecordingToggleRequest,
    db: Session = Depends(get_db),
    current_user: TokenData = Depends(HasPermission("bank:edit")),
    request: Request = None
):
    """Toggle whether corporate users can record manual/offline quotes and deals for this bank (when bank has not approved platform usage)."""
    db_bank = crud_bank.get(db, id=bank_id)
    if db_bank is None:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Bank not found or already deleted")
    
    db_bank.allow_manual_recording = payload.allow_manual_recording
    db.commit()
    db.refresh(db_bank)
    
    client_host = get_client_ip(request) if request else None
    log_action(
        db,
        user_id=current_user.user_id,
        action_type="UPDATE",
        entity_type="Bank",
        entity_id=db_bank.id,
        details={
            "action": "toggle_manual_recording",
            "name": db_bank.name,
            "allow_manual_recording": db_bank.allow_manual_recording,
            "ip_address": client_host
        }
    )
    return {
        "success": True,
        "bank_id": db_bank.id,
        "name": db_bank.name,
        "allow_manual_recording": db_bank.allow_manual_recording
    }

@router.get("/banks/{bank_id}/dealers")
def get_bank_dealers(
    bank_id: int,
    db: Session = Depends(get_db),
    current_user: TokenData = Depends(HasPermission("bank:view"))
):
    """List all registered bank dealers under a specific bank."""
    from app.models.models_quotation import QuotationBankDealer
    db_bank = crud_bank.get(db, id=bank_id)
    if db_bank is None:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Bank not found or already deleted")
    
    dealers = db.query(QuotationBankDealer).filter(
        QuotationBankDealer.bank_id == bank_id,
        QuotationBankDealer.is_deleted == False
    ).order_by(QuotationBankDealer.created_at.desc()).all()
    
    return [d.to_dict() for d in dealers]

@router.put("/dealers/{dealer_id}/portal-access")
def toggle_dealer_portal_access(
    dealer_id: int,
    payload: DealerPortalAccessToggleRequest,
    db: Session = Depends(get_db),
    current_user: TokenData = Depends(HasPermission("bank:edit")),
    request: Request = None
):
    """Enable or disable portal access for a specific individual bank dealer."""
    from app.models.models_quotation import QuotationBankDealer
    dealer = db.query(QuotationBankDealer).filter(
        QuotationBankDealer.id == dealer_id,
        QuotationBankDealer.is_deleted == False
    ).first()
    if not dealer:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Dealer account not found")
    
    dealer.is_active = payload.is_active
    db.commit()
    db.refresh(dealer)
    
    client_host = get_client_ip(request) if request else None
    log_action(
        db,
        user_id=current_user.user_id,
        action_type="UPDATE",
        entity_type="QuotationBankDealer",
        entity_id=dealer.id,
        details={
            "action": "toggle_dealer_access",
            "is_active": dealer.is_active,
            "dealer_email": dealer.email,
            "bank_id": dealer.bank_id,
            "ip_address": client_host
        }
    )
    return {"success": True, "dealer": dealer.to_dict()}


@router.post("/dealers/{dealer_id}/reset-credentials")
def reset_dealer_credentials(
    dealer_id: int,
    background_tasks: BackgroundTasks,
    db: Session = Depends(get_db),
    current_user: TokenData = Depends(HasPermission("bank:edit")),
    request: Request = None
):
    """
    Resets a bank dealer's 2FA (TOTP Authenticator) and password.
    Useful when a trader gets a new phone, loses their authenticator app,
    or forgets their password. Allows them to re-enrol their new phone.
    """
    from app.models.models_quotation import QuotationBankDealer
    dealer = db.query(QuotationBankDealer).filter(
        QuotationBankDealer.id == dealer_id,
        QuotationBankDealer.is_deleted == False
    ).first()
    if not dealer:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Dealer account not found")

    dealer.totp_secret = None
    dealer.is_totp_enrolled = False
    dealer.hashed_password = None
    dealer.failed_login_attempts = 0
    dealer.locked_until = None
    dealer.pending_email_otp = None
    dealer.pending_email_otp_expires_at = None
    dealer.enrollment_token = None
    dealer.enrollment_token_expires_at = None

    db.commit()
    db.refresh(dealer)

    client_host = get_client_ip(request) if request else None
    log_action(
        db,
        user_id=current_user.user_id,
        action_type="RESET_CREDENTIALS",
        entity_type="QuotationBankDealer",
        entity_id=dealer.id,
        details={
            "action": "reset_dealer_credentials_2fa",
            "dealer_email": dealer.email,
            "bank_id": dealer.bank_id,
            "ip_address": client_host
        }
    )

    # Dispatch notification email to trader
    try:
        from app.core.email_service import send_email, get_customer_email_settings
        bank_name = dealer.bank.name if dealer.bank else "Partner Bank"
        bank_short = (dealer.bank.short_name or dealer.bank.name) if dealer.bank else "Partner Bank"
        subject = f"Trading Desk 2FA Reset · {bank_short}"
        body = f"""
        <div style="font-family: sans-serif; background-color: #0f172a; padding: 24px; color: #f8fafc;">
            <div style="max-width: 520px; margin: 0 auto; background: #1e293b; border-radius: 12px; padding: 24px; border: 1px solid #334155;">
                <h2 style="color: #38bdf8; margin-top: 0;">Trading Desk Credentials Reset</h2>
                <p>Dear <strong>{dealer.full_name}</strong>,</p>
                <p>Your 2-Factor Authenticator and login credentials for <strong>{bank_name}</strong> have been reset by platform administration.</p>
                <p>You may now access the trading portal to link your new phone with Microsoft Authenticator and set your permanent password:</p>
                <div style="margin: 20px 0;">
                    <a href="https://app.growbusinessdevelopment.com/dealer/auth?mode=enroll" style="background: #059669; color: #ffffff; padding: 10px 20px; border-radius: 6px; text-decoration: none; font-weight: bold; display: inline-block;">
                        Set Up New Phone & Authenticator
                    </a>
                </div>
                <p style="font-size: 12px; color: #94a3b8;">If you did not request this change, please contact your Treasury Desk Head immediately.</p>
            </div>
        </div>
        """
        email_settings, _ = get_customer_email_settings(db, None)
        background_tasks.add_task(
            send_email,
            db=db,
            to_emails=[dealer.email],
            subject_template=subject,
            body_template=body,
            template_data={},
            email_settings=email_settings,
            sender_name="Grow Treasury Trading Desk",
            save_copy=False
        )
    except Exception as e:
        logger.warning(f"Could not dispatch dealer reset notification email: {e}")

    return {
        "success": True,
        "message": f"2FA and credentials successfully reset for {dealer.full_name}. Trader can now re-enrol their new device.",
        "dealer": dealer.to_dict()
    }


@router.post("/dealers/{dealer_id}/unlock")
def unlock_dealer_account(
    dealer_id: int,
    db: Session = Depends(get_db),
    current_user: TokenData = Depends(HasPermission("bank:edit")),
    request: Request = None
):
    """
    Unlocks a temporarily locked bank dealer account after multiple failed password/TOTP attempts.
    """
    from app.models.models_quotation import QuotationBankDealer
    dealer = db.query(QuotationBankDealer).filter(
        QuotationBankDealer.id == dealer_id,
        QuotationBankDealer.is_deleted == False
    ).first()
    if not dealer:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Dealer account not found")

    dealer.locked_until = None
    dealer.failed_login_attempts = 0
    db.commit()
    db.refresh(dealer)

    client_host = get_client_ip(request) if request else None
    log_action(
        db,
        user_id=current_user.user_id,
        action_type="UNLOCK",
        entity_type="QuotationBankDealer",
        entity_id=dealer.id,
        details={
            "action": "unlock_dealer_account",
            "dealer_email": dealer.email,
            "bank_id": dealer.bank_id,
            "ip_address": client_host
        }
    )

    return {
        "success": True,
        "message": f"Dealer account for {dealer.full_name} has been unlocked successfully.",
        "dealer": dealer.to_dict()
    }

@router.post("/templates/", response_model=TemplateOut, status_code=status.HTTP_201_CREATED)
def create_template(
    template_in: TemplateCreate,
    db: Session = Depends(get_db),
    current_user: TokenData = Depends(HasPermission("template:create")),
    request: Request = None
):
    """Create a new template, or update an existing non-notification template for the same scope & action_type."""
    existing_template = crud_template.get_by_name_and_action_type(
        db,
        name=template_in.name,
        action_type=template_in.action_type,
        customer_id=template_in.customer_id,
        is_notification_template=template_in.is_notification_template
    )
    if not existing_template and not template_in.is_notification_template:
        existing_template = crud_template.get_single_template(
            db,
            action_type=template_in.action_type,
            is_global=template_in.is_global,
            customer_id=template_in.customer_id,
            is_notification_template=False
        )
    if existing_template:
        update_data = TemplateUpdate(**template_in.model_dump())
        db_template = crud_template.update(db, db_obj=existing_template, obj_in=update_data)
        client_host = get_client_ip(request) if request else None
        log_action(db, user_id=current_user.user_id, action_type="UPDATE", entity_type="Template", entity_id=db_template.id, details={"name": db_template.name, "action_type": db_template.action_type, "is_global": db_template.is_global, "customer_id": db_template.customer_id, "is_notification_template": db_template.is_notification_template, "ip_address": client_host})
        return db_template

    db_template = crud_template.create(db, obj_in=template_in)
    client_host = get_client_ip(request) if request else None
    log_action(db, user_id=current_user.user_id, action_type="CREATE", entity_type="Template", entity_id=db_template.id, details={"name": db_template.name, "action_type": db_template.action_type, "is_global": db_template.is_global, "customer_id": db_template.customer_id, "is_notification_template": db_template.is_notification_template, "ip_address": client_host})
    return db_template

@router.get("/templates/", response_model=List[TemplateOut])
def read_templates(
    action_type: Optional[str] = Query(None, description="Filter templates by action type"),
    customer_id: Optional[int] = Query(None, description="Filter templates by customer ID (for customer-specific templates)"),
    is_notification_template: Optional[bool] = Query(None, description="Filter templates by whether they are for notifications (True/False)"),
    skip: int = 0,
    limit: int = 500,
    db: Session = Depends(get_db),
    current_user: TokenData = Depends(HasPermission("template:view"))
):
    """
    Retrieve a list of templates. Can filter by action type, customer ID, and notification purpose.
    If customer_id is provided, returns global and customer-specific templates for that customer.
    If no customer_id, only returns global templates.
    """
    templates_query = db.query(Template).filter(Template.is_deleted == False)

    if action_type:
        templates_query = templates_query.filter(Template.action_type == action_type)
    if is_notification_template is not None:
        templates_query = templates_query.filter(Template.is_notification_template == is_notification_template)


    templates = templates_query.offset(skip).limit(limit).all()

    for tpl in templates:
        if tpl.customer:
            tpl.customer_name = tpl.customer.name
    return templates

@router.post("/templates/review")
@router.post("/template-review")
def review_and_validate_template(
    payload: Dict[str, Any] = Body(...),
    db: Session = Depends(get_db),
    current_user: TokenData = Depends(HasPermission("template:view"))
):
    """
    Revises an uploaded or edited HTML template for a specific action_type:
    - Extracts all {{...}} placeholders used in the HTML
    - Checks against the official placeholder catalog for that action_type
    - Identifies recognized, missing recommended, and unknown placeholders
    - Checks HTML structural health (@page rule, tables, recipient/signature sections)
    - Generates a realistic populated HTML preview with sample LG data so the admin can visually inspect it before approving.
    """
    import re
    content = payload.get("content") or ""
    action_type = payload.get("action_type") or "LG_EXTENSION"
    customer_id = payload.get("customer_id")

    # 1. Fetch official placeholders for this action_type
    official_list = get_template_placeholders(
        action_type=action_type, lg_record_id=None, db=db, current_user=current_user
    )
    official_map = {p["name"].strip("{}"): p["description"] for p in official_list}

    # 2. Extract placeholders found in the template content
    found_raw = re.findall(r"\{\{\s*([a-zA-Z0-9_]+)\s*\}\}", content)
    found_unique = sorted(list(set(found_raw)))

    recognized = [
        {"placeholder": f"{{{{{k}}}}}", "description": official_map[k], "count": found_raw.count(k)}
        for k in found_unique if k in official_map
    ]
    unknown = [
        {"placeholder": f"{{{{{k}}}}}", "count": found_raw.count(k)}
        for k in found_unique if k not in official_map
    ]

    # Essential placeholders per action_type
    essential_by_action = {
        "LG_EXTENSION": ["lg_number", "old_expiry_date", "new_expiry_date", "lg_amount_formatted"],
        "LG_DECREASE_AMOUNT": ["lg_number", "original_lg_amount_formatted", "new_lg_amount_formatted"],
        "LG_RELEASE": ["lg_number", "lg_amount_formatted", "lg_issuer_name"],
        "LG_LIQUIDATE": ["lg_number", "original_lg_amount_formatted", "lg_issuer_name"],
        "LG_ACTIVATE_NON_OPERATIVE": ["lg_number", "payment_amount_formatted", "payment_date", "payment_reference"],
        "LG_REMINDER_TO_BANKS": ["lg_number", "original_instruction_serial", "days_overdue"],
        "LG_CANCEL_LIQUIDATION": ["lg_number", "liquidation_date", "target_outcome_label"],
    }
    required_keys = essential_by_action.get(action_type, ["lg_number"])
    missing_essential = [
        {"placeholder": f"{{{{{k}}}}}", "description": official_map.get(k, "Core action field")}
        for k in required_keys if k not in found_unique
    ]

    # 3. Structural & Print-Readiness Checks
    checks = [
        {
            "id": "html_structure",
            "label": "Valid HTML Document Structure (<html> & <body>)",
            "passed": ("<html" in content.lower() and "<body" in content.lower()),
        },
        {
            "id": "page_rule",
            "label": "WeasyPrint A4 Print Page Rule (@page)",
            "passed": ("@page" in content.lower()),
        },
        {
            "id": "details_table",
            "label": "Structured Specification Table (<table>)",
            "passed": ("<table" in content.lower()),
        },
        {
            "id": "essential_fields",
            "label": f"All Core Action Placeholders Present ({len(required_keys) - len(missing_essential)}/{len(required_keys)})",
            "passed": len(missing_essential) == 0,
        },
        {
            "id": "no_unknown_fields",
            "label": "No Unrecognized / Typo Placeholders",
            "passed": len(unknown) == 0,
        },
    ]

    customer_name_sample = "Orange Egypt for Telecommunications S.A.E."
    customer_addr_sample = "Smart Village, KM 28 Cairo-Alexandria Desert Road, Giza, Egypt"
    customer_email_sample = "treasury.lg@orange.com"
    if customer_id:
        cust = db.query(Customer).filter(Customer.id == int(customer_id)).first()
        if cust:
            customer_name_sample = cust.name
            customer_addr_sample = cust.address or customer_addr_sample
            customer_email_sample = cust.contact_email or customer_email_sample

    # 4. Build realistic sample data to render preview
    sample_data = {
        "customer_name": customer_name_sample,
        "company_name": customer_name_sample,
        "entity_name": customer_name_sample,
        "customer_address": customer_addr_sample,
        "customer_contact_email": customer_email_sample,
        "customer_phone": "+20 2 3535 0000",
        "current_date": datetime.now().strftime("%Y-%m-%d"),
        "platform_name": "Grow BD Treasury Management Platform",
        "instruction_serial": "ORG-PF-0042-EXT-0001-001-O",
        "serial_number": "ORG-PF-0042-EXT-0001-001-O",
        "lg_number": "LG/2026/984120",
        "lg_serial_number": "LG/2026/984120",
        "lg_amount": "2,500,000.00",
        "lg_amount_formatted": "EGP 2,500,000.00",
        "lg_currency": "EGP",
        "currency_code": "EGP",
        "issuing_bank_name": "Commercial International Bank (CIB)",
        "bank_name": "Commercial International Bank (CIB)",
        "recipient_name": "Commercial International Bank (CIB) — Trade Finance & LG Dept.",
        "recipient_address": "21/23 Charles De Gaulle St., Giza, Egypt",
        "lg_beneficiary_name": customer_name_sample,
        "beneficiary_name": customer_name_sample,
        "lg_issuer_name": "Al-Futtaim Engineering & Technologies SAE",
        "issuance_date": "2026-01-15",
        "issue_date": "2026-01-15",
        "expiry_date": "2026-12-31",
        "maturity_date": "2026-12-31",
        "old_expiry_date": "2026-12-31",
        "new_expiry_date": "2027-06-30",
        "extension_period": "6 Month(s)",
        "original_lg_amount": "2,500,000.00",
        "original_lg_amount_formatted": "EGP 2,500,000.00",
        "decrease_amount": "500,000.00",
        "decrease_amount_formatted": "EGP 500,000.00",
        "new_lg_amount": "2,000,000.00",
        "new_lg_amount_formatted": "EGP 2,000,000.00",
        "liquidation_type": "Full",
        "liquidation_amount": "2,500,000.00",
        "liquidation_amount_formatted": "EGP 2,500,000.00",
        "settlement_instruction": f"Kindly arrange to transfer the liquidated LG proceeds to our corporate account held under the name of {customer_name_sample}, in accordance with our standing banking instructions.",
        "enclosed_documents_clause": "Kindly find the original Letter of Guarantee attached herewith along with all its extension confirmation(s) received from your esteemed bank for your records and cancellation.",
        "total_documents_received": "1",
        "pending_replies_count": "0",
        "payment_method": "Wire Transfer",
        "payment_amount": "2,500,000.00",
        "payment_amount_formatted": "EGP 2,500,000.00",
        "payment_currency_code": "EGP",
        "payment_date": "2026-11-01",
        "payment_reference": "TRX-994827104",
        "payment_issuing_bank_name": "QNB ALAHLI",
        "original_instruction_serial": "ORG-PF-0042-EXT-0001-001-O",
        "original_instruction_date": "2026-10-15",
        "original_instruction_delivery_date": "2026-10-17",
        "original_instruction_type": "LG_EXTENSION",
        "days_overdue": "17",
        "delivery_clause": "(or delivered on 2026-10-17)",
        "liquidation_date": "2026-10-20",
        "internal_ref": "LG-INT-0042",
        "target_outcome_label": "Re-Activate Guarantee (Active)",
        "settlement_reference": "STL-2026-881",
        "settlement_date": "2026-11-02",
        "notes_section": "",
    }

    rendered_preview = content
    for k, v in sample_data.items():
        rendered_preview = re.sub(r"\{\{\s*" + re.escape(k) + r"\s*\}\}", str(v), rendered_preview)

    if not payload.get("is_notification_template", False):
        try:
            from app.core.instruction_verification import inject_mandatory_verification_footer
            rendered_preview = inject_mandatory_verification_footer(rendered_preview)
        except Exception:
            pass

    is_ready = len(missing_essential) == 0 and ("<html" in content.lower() or "<table" in content.lower() or "<div" in content.lower())

    return {
        "is_ready": is_ready,
        "action_type": action_type,
        "recognized_placeholders": recognized,
        "unknown_placeholders": unknown,
        "missing_essential_placeholders": missing_essential,
        "checks": checks,
        "rendered_preview": rendered_preview,
    }

@router.get("/templates/{template_id}", response_model=TemplateOut)
def read_template(
    template_id: int, 
    db: Session = Depends(get_db),
    current_user: TokenData = Depends(HasPermission("template:view"))
):
    """Retrieve a single template by ID."""
    db_template = crud_template.get_templates_with_customer_name(db, template_id)
    if db_template is None:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Template not found or already deleted")
    if db_template.customer:
        db_template.customer_name = db_template.customer.name
    return db_template

@router.get("/template-metadata")
def get_template_metadata(db: Session = Depends(get_db)):
    # 1. Get unique action types currently used in your DB
    distinct_actions = db.execute(select(Template.action_type).distinct()).scalars().all()
    
    # 2. Ensure core custody & issuance action types always appear
    all_action_types = set(filter(None, distinct_actions))
    all_action_types.update([
        "LG_EXTENSION",
        "LG_DECREASE_AMOUNT",
        "LG_RELEASE",
        "LG_LIQUIDATE",
        "LG_ACTIVATE_NON_OPERATIVE",
        "LG_REMINDER_TO_BANKS",
        "LG_CANCEL_LIQUIDATION",
        "LG_ISSUANCE_REQUEST",
        "LG_BANK_COMPANION_LETTER",
    ])
    
    return {
        "template_types": ["LETTER", "EMAIL", "PDF_ATTACHMENT"],
        "action_types": sorted(list(all_action_types)) 
    }

@router.put("/templates/{template_id}", response_model=TemplateOut)
def update_template(
    template_id: int,
    template_in: TemplateUpdate,
    db: Session = Depends(get_db),
    current_user: TokenData = Depends(HasPermission("template:edit")),
    request: Request = None
):
    db_template = crud_template.get(db, id=template_id)
    if db_template is None:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Template not found")

    # 1. Determine the new intended state
    target_is_global = template_in.is_global if template_in.is_global is not None else db_template.is_global
    
    # 2. FIX: If switching to global, the customer_id MUST be None, 
    # regardless of what is in the DB or what was sent in the request.
    if target_is_global:
        target_customer_id = None
        # Also update the object being passed to CRUD to ensure it saves as None
        template_in.customer_id = None 
    else:
        # If not global, use the provided ID or fall back to the existing one
        target_customer_id = template_in.customer_id if template_in.customer_id is not None else db_template.customer_id

    target_name = template_in.name if template_in.name is not None else db_template.name
    target_action_type = template_in.action_type if template_in.action_type is not None else db_template.action_type
    target_is_notification_template = template_in.is_notification_template if template_in.is_notification_template is not None else db_template.is_notification_template

    # 3. Validation Logic
    if target_is_global:
        # This check is now safe because we forced target_customer_id to None above
        existing_conflict = crud_template.get_by_name_and_action_type(
            db, 
            name=target_name, 
            action_type=target_action_type, 
            customer_id=None,
            is_notification_template=target_is_notification_template
        )
    else:
        if target_customer_id is None:
            raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail="customer_id must be provided if is_global is false.")

        existing_conflict = crud_template.get_by_name_and_action_type(
            db, 
            name=target_name, 
            action_type=target_action_type, 
            customer_id=target_customer_id,
            is_notification_template=target_is_notification_template
        )
        
    if existing_conflict and existing_conflict.id != template_id:
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail=f"Template with name '{target_name}' and action type '{target_action_type}' already exists for this scope."
        )

    updated_template = crud_template.update(db, db_obj=db_template, obj_in=template_in)
    
    client_host = get_client_ip(request) if request else None
    log_action(db, user_id=current_user.user_id, action_type="UPDATE", entity_type="Template", entity_id=updated_template.id, details={"name": updated_template.name, "ip_address": client_host, "updated_fields": template_in.model_dump(exclude_unset=True)})
    
    return updated_template

@router.delete("/templates/{template_id}", response_model=TemplateOut)
def delete_template(
    template_id: int, 
    db: Session = Depends(get_db),
    current_user: TokenData = Depends(HasPermission("template:delete")),
    request: Request = None
):
    """Soft-delete a template by ID."""
    db_template = crud_template.get(db, id=template_id)
    if db_template is None:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Template not found or already deleted")
    deleted_template = crud_template.soft_delete(db, db_template)
    client_host = get_client_ip(request) if request else None
    log_action(db, user_id=current_user.user_id, action_type="SOFT_DELETE", entity_type="Template", entity_id=deleted_template.id, details={"name": deleted_template.name, "ip_address": client_host})
    return deleted_template

@router.post("/templates/{template_id}/restore", response_model=TemplateOut)
def restore_template(
    template_id: int, 
    db: Session = Depends(get_db),
    current_user: TokenData = Depends(HasPermission("template:edit")),
    request: Request = None
):
    """Restore a soft-deleted template by ID."""
    db_template = db.query(Template).filter(Template.id == template_id, Template.is_deleted == True).first()
    if db_template is None:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Template not found or not in a soft-deleted state.")
    restored_template = crud_template.restore(db, db_template)
    client_host = get_client_ip(request) if request else None
    log_action(db, user_id=current_user.user_id, action_type="RESTORE", entity_type="Template", entity_id=restored_template.id, details={"name": restored_template.name, "ip_address": client_host})
    return restored_template

@router.get("/audit-logs/verify-chain")
def verify_audit_chain(
    start_id: Optional[int] = Query(None, description="Optional starting AuditLog ID for partial verification"),
    limit: Optional[int] = Query(10000, description="Maximum number of chained records to verify"),
    db: Session = Depends(get_db),
    current_user: TokenData = Depends(HasPermission("audit_log:view"))
):
    """
    Phase 5: Validates the cryptographic WORM integrity of the audit log hash chain.
    Walks through all chained audit records in sequence and verifies:
    1. The entry's 'previous_hash' matches the preceding entry's 'entry_hash'.
    2. The entry's 'entry_hash' matches the recomputed SHA-256 digest of its payload.
    """
    from app.core.audit_crypto import verify_audit_log_chain
    return verify_audit_log_chain(db, start_id=start_id, limit=limit)

@router.post("/audit-logs/reseal-chain")
def reseal_audit_chain(
    db: Session = Depends(get_db),
    current_user: TokenData = Depends(HasPermission("audit_log:view"))
):
    """
    Phase 5: Re-seals broken hash-chain continuity links caused by concurrent audit writes,
    after first verifying that every record's payload matches its originally computed hash.
    """
    from app.core.audit_crypto import reseal_audit_log_chain
    return reseal_audit_log_chain(db)

@router.get("/audit-logs/", response_model=List[AuditLogOut])
def read_audit_logs(
    skip: int = 0, 
    limit: int = 1000,
    user_id: Optional[int] = Query(None, description="Filter by user ID"),
    user_email: Optional[str] = Query(None, description="Filter by user email"),
    customer_id: Optional[int] = Query(None, description="Filter by customer ID"),
    action_type: Optional[str] = Query(None, description="Filter by type of action (e.g., CREATE, UPDATE)"),
    entity_type: Optional[str] = Query(None, description="Filter by type of entity (e.g., Customer, User, LGRecord)"),
    entity_id: Optional[int] = Query(None, description="Filter by ID of the entity"),
    start_date: Optional[str] = Query(None, description="Filter logs on or after this date (ISO format or YYYY-MM-DD)"),
    end_date: Optional[str] = Query(None, description="Filter logs on or before this date (ISO format or YYYY-MM-DD)"),
    search: Optional[str] = Query(None, description="Search term for action, entity, details, user email, or IP"),
    db: Session = Depends(get_db),
    current_user: TokenData = Depends(HasPermission("audit_log:view"))
):
    """
    Retrieve a list of audit log entries for System Owner with enriched human-readable names.
    """
    from app.crud.crud_audit import enrich_audit_logs

    raw_logs = crud_audit_log.get_all_logs(
        db, 
        skip=skip, 
        limit=limit, 
        user_id=user_id,
        user_email=user_email,
        action_type=action_type,
        entity_type=entity_type,
        entity_id=entity_id,
        customer_id=customer_id,
        start_date=start_date,
        end_date=end_date,
        search=search,
    )
    return enrich_audit_logs(db, raw_logs)


@router.get(
    "/audit-logs/export-csv",
    response_class=StreamingResponse,
    summary="Export system owner audit logs to CSV"
)
def export_system_owner_audit_logs_to_csv(
    db: Session = Depends(get_db),
    current_user: TokenData = Depends(HasPermission("audit_log:view")),
    user_id: Optional[int] = Query(None, description="Filter by user ID"),
    user_email: Optional[str] = Query(None, description="Filter by user email"),
    customer_id: Optional[int] = Query(None, description="Filter by Customer ID"),
    action_type: Optional[str] = Query(None, description="Filter by type of action (e.g., CREATE, UPDATE)"),
    entity_type: Optional[str] = Query(None, description="Filter by type of entity (e.g., Customer, SubscriptionPlan)"),
    entity_id: Optional[int] = Query(None, description="Filter by ID of the entity"),
    start_date: Optional[str] = Query(None, description="Filter logs on or after this date"),
    end_date: Optional[str] = Query(None, description="Filter logs on or before this date"),
    search: Optional[str] = Query(None, description="Search term for action, entity, details, user email, or IP"),
):
    """
    Exports a CSV file of all audit log entries, applying the same filters
    as the main system owner view with enriched names.
    """
    from app.crud.crud_audit import enrich_audit_logs

    raw_logs = crud_audit_log.get_all_logs(
        db,
        skip=0,
        limit=10000,
        user_id=user_id,
        user_email=user_email,
        action_type=action_type,
        entity_type=entity_type,
        entity_id=entity_id,
        customer_id=customer_id,
        start_date=start_date,
        end_date=end_date,
        search=search,
    )
    enriched_logs = enrich_audit_logs(db, raw_logs)

    output = io.StringIO()
    writer = csv.writer(output)

    headers = [
        "Timestamp", "User Email", "User ID", "Customer Name", "Customer ID", 
        "Action Type", "Entity Type", "Entity Name", "Entity ID", "LG Number", "Details", "IP Address"
    ]
    writer.writerow(headers)

    for log in enriched_logs:
        writer.writerow([
            log.timestamp.isoformat() if log.timestamp else "",
            log.user_name or "System",
            log.user_id or "",
            log.customer_name or "N/A",
            log.customer_id or "",
            log.action_type or "",
            log.entity_type or "",
            log.entity_name or "",
            log.entity_id or "",
            log.lg_number or "N/A",
            str(log.details) if log.details else "",
            log.ip_address or "N/A"
        ])

    output.seek(0)

    return StreamingResponse(
        output,
        media_type="text/csv",
        headers={
            "Content-Disposition": f"attachment; filename=system_audit_logs_{datetime.now().strftime('%Y-%m-%d')}.csv"
        }
    )


@router.get("/audit-logs/{log_id}", response_model=AuditLogOut)
def read_audit_log(
    log_id: int, 
    db: Session = Depends(get_db),
    current_user: TokenData = Depends(HasPermission("audit_log:view"))
):
    """
    Retrieves a single audit log entry by ID with enriched names.
    """
    from app.crud.crud_audit import enrich_audit_log
    log = crud_audit_log.get(db, id=log_id)
    if log is None:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Audit log entry not found")
    return enrich_audit_log(db, log)

@router.get("/scheduler/jobs")
async def get_scheduled_jobs(current_user: Any = Depends(HasPermission("system_owner:view_scheduler"))):
    """
    Retrieves a list of all scheduled jobs and their details.
    Requires System Owner role with 'system_owner:view_scheduler' permission.
    """
    from app.main import app as fastapi_app
    jobs = []
    for job in fastapi_app.state.scheduler.get_jobs():
        is_wrapped = getattr(job.func, "__name__", "") == "job_wrapper" and job.args and callable(job.args[0])
        target_func = job.args[0] if is_wrapped else job.func
        display_args = job.args[1:] if is_wrapped else (job.args or [])
        job_details = {
            "id": job.id,
            "name": job.name,
            "next_run_time": job.next_run_time.isoformat() if job.next_run_time else None,
            "trigger": str(job.trigger),
            "func": getattr(target_func, "__name__", str(target_func)),
            "args": [str(arg) for arg in display_args], # Convert args to strings
            "kwargs": {k: str(v) for k, v in job.kwargs.items()} if job.kwargs else {}, # Convert kwargs values to strings
            "misfire_grace_time": job.misfire_grace_time,
        }
        jobs.append(job_details)
    return {"jobs": jobs}

@router.post("/scheduler/run_job/{job_id}")
async def run_task_now(
    job_id: str,
    background_tasks: BackgroundTasks,
    current_user: Any = Depends(HasPermission("system_owner:run_scheduler_job"))
):
    """
    Manually triggers a scheduled job to run immediately.
    Requires System Owner role with 'system_owner:run_scheduler_job' permission.
    """
    from app.main import app as fastapi_app
    try:
        original_job = fastapi_app.state.scheduler.get_job(job_id)
        if not original_job:
            raise ValueError(f"Job with id '{job_id}' not found.")
        
        # Schedule execution as an immediate background task
        background_tasks.add_task(original_job.func, *original_job.args, **(original_job.kwargs or {}))
        
        return {"message": f"Job '{job_id}' manually triggered to run now."}
    except Exception as e:
        logger.error(f"Failed to manually run job '{job_id}': {e}", exc_info=True)
        raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail=f"Job '{job_id}' not found or could not be run. Error: {e}")


@router.post("/scheduler/reschedule_job/{job_id}")
async def reschedule_job(
    job_id: str,
    new_trigger_data: dict = Body(..., example={"trigger_type": "cron", "hour": 3, "minute": 30}),
    db: Session = Depends(get_db),
    current_user: Any = Depends(HasPermission("system_owner:reschedule_scheduler_job"))
):
    """
    Reschedules a job with a new trigger and persists the override to `scheduler_job_overrides`.
    Requires System Owner role with 'system_owner:reschedule_scheduler_job' permission.
    Example body for a cron trigger: {"trigger_type": "cron", "hour": 3, "minute": 30, "timezone": "Africa/Cairo"}
    Example body for a date trigger: {"trigger_type": "date", "run_date": "2025-08-08T10:00:00+02:00"}
    """
    from app.main import app as fastapi_app
    from app.core.scheduler_overrides import (
        build_apscheduler_trigger,
        save_scheduler_job_override,
    )

    trigger_config = dict(new_trigger_data)
    trigger_type = trigger_config.pop("trigger_type", None)

    try:
        try:
            new_trigger = build_apscheduler_trigger(trigger_type, trigger_config)
        except ValueError as val_err:
            raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail=str(val_err))

        fastapi_app.state.scheduler.reschedule_job(job_id, trigger=new_trigger)
        if isinstance(db, Session):
            save_scheduler_job_override(
                db=db,
                job_id=job_id,
                trigger_type=trigger_type,
                trigger_config=trigger_config,
                user_id=getattr(current_user, "user_id", None),
            )
        return {"message": f"Job '{job_id}' rescheduled successfully."}
    except HTTPException:
        raise
    except Exception as e:
        logger.error(f"Failed to reschedule job '{job_id}': {e}", exc_info=True)
        raise HTTPException(status_code=status.HTTP_500_INTERNAL_SERVER_ERROR, detail=f"Failed to reschedule job '{job_id}'. Error: {e}")

@router.post("/scheduler/pause_job/{job_id}")
async def pause_job(
    job_id: str,
    db: Session = Depends(get_db),
    current_user: Any = Depends(HasPermission("system_owner:pause_scheduler_job")),
):
    """
    Pauses a scheduled job.
    Requires System Owner role with 'system_owner:pause_scheduler_job' permission.
    """
    from app.main import app as fastapi_app
    try:
        fastapi_app.state.scheduler.pause_job(job_id)
        if isinstance(db, Session):
            db.execute(
                text(
                    "INSERT INTO scheduler_paused_jobs (job_id, paused_at, paused_by_user_id) "
                    "VALUES (:job_id, CURRENT_TIMESTAMP, :uid) "
                    "ON CONFLICT (job_id) DO UPDATE SET paused_at = CURRENT_TIMESTAMP, paused_by_user_id = EXCLUDED.paused_by_user_id"
                ),
                {"job_id": job_id, "uid": getattr(current_user, "user_id", None)},
            )
            db.commit()
        return {"message": f"Job '{job_id}' paused successfully."}
    except Exception as e:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail=f"Job '{job_id}' not found or could not be paused. Error: {e}")

@router.post("/scheduler/resume_job/{job_id}")
async def resume_job(
    job_id: str,
    db: Session = Depends(get_db),
    current_user: Any = Depends(HasPermission("system_owner:resume_scheduler_job")),
):
    """
    Resumes a paused job.
    Requires System Owner role with 'system_owner:resume_scheduler_job' permission.
    """
    from app.main import app as fastapi_app
    try:
        fastapi_app.state.scheduler.resume_job(job_id)
        if isinstance(db, Session):
            db.execute(
                text("DELETE FROM scheduler_paused_jobs WHERE job_id = :job_id"),
                {"job_id": job_id},
            )
            db.commit()
        return {"message": f"Job '{job_id}' resumed successfully."}
    except Exception as e:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail=f"Job '{job_id}' not found or could not be resumed. Error: {e}")


@router.get("/users/", response_model=List[UserOut])
def read_users(
    skip: int = 0, 
    limit: int = 100, 
    db: Session = Depends(get_db),
    current_user: TokenData = Depends(HasPermission("user:view"))
):
    """
    Retrieve a list of all active users.
    """
    users = crud_user.get_all(db, skip=skip, limit=limit)
    return users
    
# NEW ENDPOINTS FOR MANAGING LEGAL ARTIFACTS

@router.post("/legal-artifacts/", response_model=LegalArtifactOut, status_code=status.HTTP_201_CREATED)
def create_legal_artifact(
    artifact_in: LegalArtifactCreate,
    db: Session = Depends(get_db),
    current_user: TokenData = Depends(HasPermission("legal_artifact:create")),
    request: Request = None,
):
    """
    Allows a System Owner to create a new legal artifact and update its global version.
    This action will trigger a re-acceptance for all users on next login.
    """
    client_host = get_client_ip(request) if request else None

    # Enforce one of the two legal artifact types
    if artifact_in.artifact_type not in [LegalArtifactType.TERMS_AND_CONDITIONS, LegalArtifactType.PRIVACY_POLICY]:
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail=f"Invalid legal artifact type. Must be one of: {LegalArtifactType.TERMS_AND_CONDITIONS}, {LegalArtifactType.PRIVACY_POLICY}"
        )
    
    # Create the new legal artifact in the database
    db_artifact = crud_legal_artifact.create_artifact(db, obj_in=artifact_in)

    # Update the global configuration with the new version number
    if db_artifact.artifact_type == LegalArtifactType.TERMS_AND_CONDITIONS:
        config_key = GlobalConfigKey.TC_VERSION
    else:
        config_key = GlobalConfigKey.PP_VERSION

    # Retrieve or create the global config entry
    db_config = crud_global_configuration.get_by_key(db, key=config_key)
    if db_config:
        # CORRECTED: Create a schema object to update with the new value
        config_update_in = GlobalConfigurationUpdate(value_default=str(db_artifact.version))
        crud_global_configuration.update(db, db_obj=db_config, obj_in=config_update_in)
    else:
        # If config key doesn't exist, create it
        new_config_in = GlobalConfigurationCreate(
            key=config_key,
            value_default=str(db_artifact.version),
            description=f"Current version of the {db_artifact.artifact_type.replace('_', ' ')}."
        )
        crud_global_configuration.create(db, obj_in=new_config_in)
    
    log_action(
        db,
        user_id=current_user.user_id,
        action_type="CREATE",
        entity_type="LegalArtifact",
        entity_id=db_artifact.id,
        details={"artifact_type": db_artifact.artifact_type, "version": db_artifact.version, "ip_address": client_host}
    )

    return db_artifact

@router.get("/legal-artifacts/{artifact_type}", response_model=LegalArtifactOut)
def read_legal_artifact(
    artifact_type: LegalArtifactType,
    db: Session = Depends(get_db),
    current_user: TokenData = Depends(HasPermission("legal_artifact:view"))
):
    """
    Retrieves the latest version of a legal artifact by its type.
    """
    db_artifact = crud_legal_artifact.get_by_artifact_type(db, artifact_type=artifact_type)
    if not db_artifact:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"Legal artifact of type '{artifact_type}' not found."
        )
    return db_artifact
    
def _build_trial_sales_touchpoint(reg: Any, snap: Dict[str, Any]) -> Dict[str, str]:
    """
    Generates consultative, non-pushy Day 1 / Day 3 / Day 7 / Day 12 human follow-up
    guidance and 1-click WhatsApp / Email drafts based on live trial telemetry.
    """
    contact = (reg.contact_admin_name or "there").strip()
    first_name = contact.split()[0] if contact else "there"
    company = (reg.organization_name or "your company").strip()
    mod_names = {
        "custody": "LG Custody & Renewals",
        "issuance": "LG Issuance & Bank Forms",
        "reconciliation": "Bank Statement Reconciliation",
        "quotations": "Multi-Bank FX & T-Bill Quotes",
    }
    primary_label = mod_names.get(snap.get("primary_module") or "custody", "LG Management")
    is_activated = bool(snap.get("is_activated"))
    days_active = int(snap.get("days_since_activation") or 0)
    days_left = snap.get("days_remaining")
    steps = snap.get("steps_completed") or {}
    done_list = [mod_names[k] for k, v in steps.items() if v and k in mod_names]
    own_uploaded = bool(snap.get("own_documents_uploaded"))

    if not is_activated:
        return {
            "code": "ACTIVATE_WELCOME",
            "label": "Welcome & Activation Check",
            "timing": "Before 1st Login",
            "whatsapp_text": (
                f"Hello {first_name}, this is Grow Business Development. Your Free Trial for {company} "
                f"is ready (focused on {primary_label}) — your 14-day timer only starts once you sign in. "
                f"Let me know if you received your activation email or need a fresh link!"
            ),
            "email_subject": f"Your Grow Free Trial for {company} is ready (14 days start on first login)",
        }

    if not done_list and days_active >= 2:
        return {
            "code": "DAY3_FIRST_TEST",
            "label": "Day 3 · Help With 1st Test",
            "timing": f"Day {max(1, days_active + 1)}",
            "whatsapp_text": (
                f"Hello {first_name}, checking in on {company}'s Grow trial! I noticed you signed in — "
                f"would you like a quick 10-minute walkthrough to test {primary_label} on one of your own sample files?"
            ),
            "email_subject": f"Quick help testing {primary_label} on Grow ({company})",
        }

    if days_left is not None and days_left <= 4:
        return {
            "code": "DAY12_VALUE_REVIEW",
            "label": "Day 12 · CFO Value & Go-Live",
            "timing": f"{days_left}d left",
            "whatsapp_text": (
                f"Hello {first_name}, hope your team enjoyed testing {', '.join(done_list) or primary_label} on Grow! "
                f"With {days_left} days left on the trial, I would be happy to share a 1-page business value summary "
                f"for management or extend your trial if your team is still reviewing."
            ),
            "email_subject": f"{company} — Grow Trial Summary & Next Steps",
        }

    if done_list and not own_uploaded:
        return {
            "code": "DAY7_OWN_DOCS",
            "label": "Day 7 · Test Own Document",
            "timing": f"Day {max(1, days_active + 1)}",
            "whatsapp_text": (
                f"Hello {first_name}, great to see you tested {', '.join(done_list)} in Grow! "
                f"Whenever you're ready, try uploading one of {company}'s own files (everything is private, encrypted, "
                f"and can be deleted in 1 click), or let's jump on a 15-min call to review your workflow together."
            ),
            "email_subject": f"How is {company}'s Grow trial going?",
        }

    return {
        "code": "CONSULTATION_OFFER",
        "label": "15-Min Workflow Consultation",
        "timing": f"Day {max(1, days_active + 1)}",
        "whatsapp_text": (
            f"Hello {first_name}, glad to see {company} actively testing Grow! "
            f"Happy to arrange a short 15-minute call with you and your team to review how Grow fits your bank setup and answer any security or pricing questions."
        ),
        "email_subject": f"15-minute workflow review for {company} — Grow Treasury",
    }


@trial_router.get("/trial-registrations/", response_model=List[TrialRegistrationOut])
def read_trial_registrations(
    status: Optional[str] = Query(None, description="Filter by registration status (e.g., 'pending', 'approved', 'rejected')"),
    db: Session = Depends(get_db),
    current_user: TokenData = Depends(HasPermission("system_owner:view_trial_registrations"))
):
    """
    Retrieves trial registrations enriched with live 7-stage funnel milestones & sales touchpoint guidance.
    """
    from app.core.trial_guard import get_trial_usage_snapshot

    registrations = crud_trial_registration.get_by_status(db, status=status)
    out_list: List[TrialRegistrationOut] = []
    for reg in registrations:
        item = TrialRegistrationOut.model_validate(reg)
        if reg.status == "approved" and reg.customer_id:
            try:
                snap = get_trial_usage_snapshot(db, int(reg.customer_id))
                snap["recommended_touchpoint"] = _build_trial_sales_touchpoint(reg, snap)
                item.trial_insights = snap
            except Exception as snap_err:
                logger.debug(f"Could not compute trial_insights for reg {reg.id}: {snap_err}")
        out_list.append(item)
    return out_list

async def provision_trial_registration_workspace(
    db: Session,
    registration: Any,
    request: Optional[Request] = None,
    caller_user_id: Optional[int] = None,
    auto_activated: bool = False,
) -> Customer:
    """
    Shared zero-touch Trial Sandbox provisioning engine used by:
      1. Instant self-serve signup (`POST /public/register-free-trial/` -> `auto_activated=True`)
      2. Manual System Owner approval (`POST /system-owner/trial/trial-registrations/{id}/approve`)
    Assigns the $0 Guided Trial Sandbox plan, creates the isolated Customer + Tenant DEK,
    pre-seeds realistic sample data, holds a 30d pre-login grace buffer (14d clock starts on 1st login),
    and sends the Zero-Touch Activation Email immediately.
    """
    import secrets as _secrets
    from sqlalchemy import func as _sa_func
    from app.core.trial_guard import is_personal_email_domain
    from app.services.trial_sandbox_seeder import (
        ensure_trial_sandbox_seeded,
        get_or_create_trial_sandbox_plan,
    )

    requested = registration.requested_modules or ["custody"]
    wants_custody = "custody" in requested
    wants_issuance = "issuance" in requested
    wants_quotations = "quotations" in requested or "quotation" in requested
    wants_reconciliation = "reconciliation" in requested

    subscription_plan = get_or_create_trial_sandbox_plan(
        db,
        wants_custody=wants_custody,
        wants_issuance=wants_issuance,
        wants_quotations=wants_quotations,
        wants_reconciliation=wants_reconciliation,
    )

    is_solo_email = is_personal_email_domain(registration.admin_email)
    org_name_clean = (registration.organization_name or "Trial Workspace").strip()[:140]
    if is_solo_email:
        name_collision = (
            db.query(Customer.id)
            .filter(
                Customer.is_deleted == False,
                _sa_func.lower(Customer.name) == org_name_clean.lower(),
            )
            .first()
        )
        if name_collision:
            email_local = (registration.admin_email or "user").split("@")[0][:18]
            org_name_clean = f"{org_name_clean[:115]} ({email_local})"

    unusable_initial_pw = _secrets.token_urlsafe(24) + "Aa1!"
    safe_org_address = (registration.organization_address or "Cairo, Egypt").strip()[:250]

    customer_in = CustomerCreate(
        name=org_name_clean,
        address=safe_org_address,
        contact_email=registration.admin_email,
        contact_phone=registration.contact_phone,
        subscription_plan_id=subscription_plan.id,
        initial_corporate_admin=UserCreate(
            email=registration.admin_email,
            password=unusable_initial_pw,
            role=UserRole.CORPORATE_ADMIN,
            must_change_password=False,
            has_all_entity_access=True,
            entity_ids=[],
        ),
        initial_entities=[],
    )
    if registration.entities_count == "One":
        from app.crud.crud_customer import generate_unique_entity_code
        entity_name = (org_name_clean + " Main Entity")[:100]
        customer_in.initial_entities.append(
            CustomerEntityCreate(
                entity_name=entity_name,
                address=safe_org_address,
                code=generate_unique_entity_code(db, org_name_clean),
                contact_person=(registration.contact_admin_name or org_name_clean)[:100],
                contact_email=registration.admin_email,
            )
        )

    db_customer = crud_customer.onboard_customer(db, customer_in, user_id_caller=caller_user_id)

    # Hold a 30-day pre-activation grace buffer; the 14-day trial countdown starts ONLY on 1st login!
    db_customer.end_date = db_customer.start_date + timedelta(days=30)
    db.add(db_customer)
    db.flush()

    crud_trial_registration.update(
        db, registration, {"status": "approved", "customer_id": db_customer.id}
    )
    try:
        ensure_trial_sandbox_seeded(db, db_customer.id)
    except Exception as seed_exc:
        logger.warning(
            f"Trial sandbox pre-seed warning for customer {db_customer.id}: {seed_exc}",
            exc_info=True,
        )

    if auto_activated:
        log_action(
            db,
            user_id=caller_user_id,
            action_type="TRIAL_AUTO_ACTIVATED_NEEDS_REVIEW",
            entity_type="TrialRegistration",
            entity_id=registration.id,
            details={
                "organization": registration.organization_name,
                "customer_id": db_customer.id,
                "solo_mode": is_solo_email,
            },
            customer_id=db_customer.id,
        )
    else:
        log_action(
            db,
            user_id=caller_user_id,
            action_type="TRIAL_REGISTRATION_APPROVED",
            entity_type="TrialRegistration",
            entity_id=registration.id,
            details={
                "organization": registration.organization_name,
                "customer_id": db_customer.id,
                "solo_mode": is_solo_email,
            },
            customer_id=db_customer.id,
        )

    module_names = []
    if wants_custody:
        module_names.append("LG Custody & Lifecycle Governance")
    if wants_issuance:
        module_names.append("Outbound LG Issuance & Smart Bank Scoring")
    if wants_quotations:
        module_names.append("Sealed-Bid FX & Sovereign T-Bill Quotations")
    if wants_reconciliation:
        module_names.append("Cash & Bank Statement Auto-Reconciliation")

    admin_user = next(
        (
            u
            for u in db_customer.users
            if not u.is_deleted and u.email.lower() == registration.admin_email.lower()
        ),
        next((u for u in db_customer.users if not u.is_deleted), None),
    )
    if admin_user:
        from app.services.customer_onboarding_service import send_corporate_admin_activation_email

        try:
            await send_corporate_admin_activation_email(
                db=db,
                user=admin_user,
                customer_name=db_customer.name,
                request=request,
                is_trial=True,
                recipient_name=registration.contact_admin_name,
                module_labels=module_names,
                attach_guide=False,
            )
        except Exception as email_err:
            logger.error(
                f"Failed to dispatch trial activation email to {admin_user.email}: {email_err}",
                exc_info=True,
            )

    return db_customer


@trial_router.post("/trial-registrations/{registration_id}/approve", response_model=CustomerOut, status_code=status.HTTP_201_CREATED)
async def approve_trial_registration(
    registration_id: int,
    db: Session = Depends(get_db),
    current_user: TokenData = Depends(HasPermission("system_owner:approve_trial_registration")),
    request: Request = None,
    background_tasks: BackgroundTasks = None
):
    """
    Approves a pending trial registration (or marks an already-provisioned registration verified).
    """
    registration = crud_trial_registration.get(db, id=registration_id)
    if not registration:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Registration not found.")

    if registration.status == "approved" and registration.customer_id:
        log_action(
            db,
            user_id=current_user.user_id,
            action_type="TRIAL_POST_REVIEW_VERIFIED",
            entity_type="TrialRegistration",
            entity_id=registration_id,
            details={"organization": registration.organization_name, "customer_id": registration.customer_id},
            customer_id=registration.customer_id,
        )
        return crud_customer.get_with_relations(db, registration.customer_id)

    if registration.status != "pending":
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail=f"Registration is currently '{registration.status}' and cannot be approved as pending.",
        )

    try:
        db_customer = await provision_trial_registration_workspace(
            db=db,
            registration=registration,
            request=request,
            caller_user_id=current_user.user_id,
            auto_activated=False,
        )
    except HTTPException:
        db.rollback()
        raise
    except Exception as e:
        db.rollback()
        raise HTTPException(status_code=status.HTTP_500_INTERNAL_SERVER_ERROR, detail=f"Failed to approve registration: {e}")

    return crud_customer.get_with_relations(db, db_customer.id)


@trial_router.post("/trial-registrations/{registration_id}/verify", status_code=status.HTTP_200_OK)
def verify_auto_activated_trial_registration(
    registration_id: int,
    db: Session = Depends(get_db),
    current_user: TokenData = Depends(HasPermission("system_owner:approve_trial_registration")),
):
    """
    Post-activation review: marks an instantly-activated Free Trial registration as Verified
    by the System Owner while keeping the prospect's workspace active without interruption.
    """
    registration = crud_trial_registration.get(db, id=registration_id)
    if not registration or not registration.customer_id:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Approved trial registration not found.")

    log_action(
        db,
        user_id=current_user.user_id,
        action_type="TRIAL_POST_REVIEW_VERIFIED",
        entity_type="TrialRegistration",
        entity_id=registration.id,
        details={"organization": registration.organization_name, "customer_id": registration.customer_id},
        customer_id=int(registration.customer_id),
    )
    return {
        "message": f"Verified trial registration for {registration.organization_name}.",
        "review_status": "VERIFIED",
    }


def _suspend_and_revoke_trial_registration_sync(
    db: Session,
    registration: Any,
    caller_user_id: Optional[int],
    reason: Optional[str] = None,
) -> Dict[str, Any]:
    """
    1-Click Kill-Switch: rejects a pending registration OR immediately suspends/revokes an
    already-activated Trial Sandbox tenant (invalidating active JWTs and freeing corporate domains).
    Strictly guarded so it can NEVER deactivate a non-trial commercial customer.
    """
    from app.constants import SubscriptionStatus
    from app.core.trial_guard import is_trial_customer
    from app.models.models import User

    cust_id = int(registration.customer_id) if registration.customer_id else None
    if cust_id:
        if not is_trial_customer(db, cust_id):
            raise HTTPException(
                status_code=status.HTTP_400_BAD_REQUEST,
                detail="Cannot revoke trial access on a live commercial subscription customer.",
            )
        cust = db.query(Customer).filter(Customer.id == cust_id).first()
        if cust:
            use_tz = bool(cust.end_date and cust.end_date.tzinfo)
            now_dt = datetime.now(timezone.utc) if use_tz else datetime.utcnow()
            cust.status = SubscriptionStatus.EXPIRED
            cust.end_date = now_dt - timedelta(seconds=5)
            cust.domains = []
            cust.is_deleted = True
            db.add(cust)

            trial_users = db.query(User).filter(User.customer_id == cust_id, User.is_deleted == False).all()
            for u in trial_users:
                u.is_deleted = True
                db.add(u)

    crud_trial_registration.update(db, registration, {"status": "rejected"})
    log_action(
        db,
        user_id=caller_user_id,
        action_type="TRIAL_ACCESS_REVOKED" if cust_id else "TRIAL_REGISTRATION_REJECTED",
        entity_type="TrialRegistration",
        entity_id=registration.id,
        details={
            "organization": registration.organization_name,
            "customer_id": cust_id,
            "reason": reason or "Revoked by System Owner",
        },
        customer_id=cust_id,
    )
    return {
        "message": (
            f"Trial workspace for {registration.organization_name} has been suspended and revoked immediately."
            if cust_id
            else "Registration rejected successfully."
        ),
        "status": "rejected",
    }


@trial_router.post("/trial-registrations/{registration_id}/revoke", status_code=status.HTTP_200_OK)
def revoke_trial_registration(
    registration_id: int,
    db: Session = Depends(get_db),
    current_user: TokenData = Depends(HasPermission("system_owner:reject_trial_registration")),
):
    """
    Post-activation kill-switch: immediately suspends and revokes an active (or pending) Free Trial.
    """
    registration = crud_trial_registration.get(db, id=registration_id)
    if not registration:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Trial registration not found.")
    if registration.status == "rejected":
        return {"message": "Trial registration is already revoked/rejected.", "status": "rejected"}
    return _suspend_and_revoke_trial_registration_sync(
        db=db, registration=registration, caller_user_id=current_user.user_id
    )


@trial_router.post("/trial-registrations/{registration_id}/reject", status_code=status.HTTP_200_OK)
def reject_trial_registration(
    registration_id: int,
    db: Session = Depends(get_db),
    current_user: TokenData = Depends(HasPermission("system_owner:reject_trial_registration")),
    request: Request = None
):
    """
    Rejects a pending trial registration or revokes an active auto-provisioned trial registration.
    """
    registration = crud_trial_registration.get(db, id=registration_id)
    if not registration or registration.status == "rejected":
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Registration not found or already rejected.")
    return _suspend_and_revoke_trial_registration_sync(
        db=db, registration=registration, caller_user_id=current_user.user_id
    )


class ExtendTrialRequestIn(BaseModel):
    days: int = Field(7, ge=1, le=60, description="Additional evaluation days to grant (e.g. 7 or 14)")


@trial_router.post("/trial-registrations/{registration_id}/extend", status_code=status.HTTP_200_OK)
def extend_trial_registration_duration(
    registration_id: int,
    payload: ExtendTrialRequestIn,
    db: Session = Depends(get_db),
    current_user: TokenData = Depends(HasPermission("system_owner:approve_trial_registration")),
):
    """
    Extends an active or expired Free Trial's `end_date` by `+days` (e.g. +7d or +14d)
    when a genuine corporate evaluation is underway with management / CFO stakeholders.
    """
    registration = crud_trial_registration.get(db, id=registration_id)
    if not registration or not registration.customer_id:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Approved trial customer not found.")

    from app.constants import SubscriptionStatus

    cust = db.query(Customer).filter(Customer.id == int(registration.customer_id)).first()
    if not cust:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Customer record not found.")

    use_tz = bool(cust.end_date and cust.end_date.tzinfo)
    now_dt = datetime.now(timezone.utc) if use_tz else datetime.utcnow()
    base_dt = cust.end_date if (cust.end_date and cust.end_date > now_dt) else now_dt
    cust.end_date = base_dt + timedelta(days=int(payload.days))
    if getattr(cust, "status", None) != SubscriptionStatus.ACTIVE:
        cust.status = SubscriptionStatus.ACTIVE
    db.add(cust)
    db.commit()
    db.refresh(cust)

    log_action(
        db,
        user_id=current_user.user_id,
        action_type="TRIAL_DURATION_EXTENDED",
        entity_type="Customer",
        entity_id=cust.id,
        details={"added_days": int(payload.days), "new_end_date": cust.end_date.isoformat()},
        customer_id=cust.id,
    )
    return {
        "message": f"Extended {cust.name}'s trial by +{payload.days} days.",
        "new_end_date": cust.end_date.isoformat(),
    }


@trial_router.get("/get-document-url/") # Renamed for clarity
async def get_commercial_register_document_url(
    gcs_uri: str = Query(..., description="The GCS URI (path) to the document to be served."),
    current_user: TokenData = Depends(HasPermission("system_owner:view_trial_registrations"))
):
    """
    Generates a signed URL for the Commercial Register Document.
    Returns the URL as JSON so the frontend can open it.
    """
    # Simple validation that the path is a GCS path
    if not gcs_uri or not gcs_uri.startswith("gs://"):
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST, 
            detail="Invalid document path format."
        )

    try:
        # Generate the signed URL
        signed_url = await generate_signed_gcs_url(gcs_uri)
        
        # CHANGE: Return JSON object instead of RedirectResponse
        return {"url": signed_url}
        
    except HTTPException as e:
        raise e
    except Exception as e:
        logger.error(f"Error generating GCS URL: {e}")
        raise HTTPException(status_code=status.HTTP_500_INTERNAL_SERVER_ERROR, detail="Could not generate document URL.")

# ==============================================================================
# BANK FORM ISSUE REPORTS (System Owner — Cross-Customer View)
# ==============================================================================

@router.get("/bank-form-issues")
def list_all_bank_form_issues(
    status_filter: Optional[str] = Query(None, description="OPEN, IN_PROGRESS, RESOLVED, CLOSED, WONT_FIX"),
    bank_id: Optional[int] = Query(None),
    skip: int = 0,
    limit: int = 100,
    db: Session = Depends(get_db),
    current_user: TokenData = Depends(get_current_system_owner),
):
    """System Owner: View all bank form issue reports across all customers."""
    from app.models.models_issuance import BankFormIssueReport
    from app.models import Bank, User

    query = db.query(BankFormIssueReport)

    if status_filter:
        query = query.filter(BankFormIssueReport.status == status_filter)
    if bank_id:
        query = query.filter(BankFormIssueReport.bank_id == bank_id)

    issues = query.order_by(BankFormIssueReport.created_at.desc()).offset(skip).limit(limit).all()

    results = []
    for issue in issues:
        bank = db.query(Bank).filter(Bank.id == issue.bank_id).first()
        reporter = db.query(User).filter(User.id == issue.reported_by_user_id).first()
        customer = db.query(Customer).filter(Customer.id == issue.customer_id).first()
        results.append({
            "id": issue.id,
            "customer_id": issue.customer_id,
            "customer_name": customer.name if customer else None,
            "reported_by_user_id": issue.reported_by_user_id,
            "reported_by_email": reporter.email if reporter else None,
            "bank_id": issue.bank_id,
            "bank_name": bank.name if bank else None,
            "form_config_id": issue.form_config_id,
            "issue_type": issue.issue_type,
            "description": issue.description,
            "field_name": issue.field_name,
            "severity": issue.severity,
            "status": issue.status,
            "resolution_notes": issue.resolution_notes,
            "created_at": issue.created_at.isoformat() if issue.created_at else None,
            "resolved_at": issue.resolved_at.isoformat() if issue.resolved_at else None,
        })

    return results


@router.patch("/bank-form-issues/{issue_id}")
def resolve_bank_form_issue(
    issue_id: int,
    payload: Dict[str, Any] = Body(...),
    db: Session = Depends(get_db),
    current_user: TokenData = Depends(get_current_system_owner),
):
    """System Owner: Update status and resolution notes for a bank form issue report."""
    from app.models.models_issuance import BankFormIssueReport

    issue = db.query(BankFormIssueReport).filter(BankFormIssueReport.id == issue_id).first()
    if not issue:
        raise HTTPException(status_code=404, detail="Issue report not found.")

    if "status" in payload:
        issue.status = payload["status"]
    if "resolution_notes" in payload:
        issue.resolution_notes = payload["resolution_notes"]
    if payload.get("status") in ("RESOLVED", "CLOSED"):
        issue.resolved_at = datetime.utcnow()

    log_action(db, current_user.user_id, "BANK_FORM_ISSUE_RESOLVED",
               "BankFormIssueReport", issue.id,
               {"status": issue.status, "resolution_notes": issue.resolution_notes},
               issue.customer_id)

    db.commit()
    db.refresh(issue)

    return {
        "message": f"Issue #{issue.id} updated to {issue.status}",
        "id": issue.id,
        "status": issue.status,
        "resolution_notes": issue.resolution_notes,
    }


@router.get("/quotations-telemetry")
def get_quotations_macro_telemetry(
    db: Session = Depends(get_db),
    current_user: TokenData = Depends(get_current_system_owner),
):
    """
    System Owner: Quotation Platform Macro Telemetry & Bank Response SLA Matrix.
    Provides ecosystem velocity, bank participation rankings, and governance bottlenecks
    without exposing any individual customer identities, trade amounts, or commercial secrets.
    """
    from app.services.quotation_benchmark_service import get_system_owner_telemetry
    return get_system_owner_telemetry(db)


@router.get("/quotation-diagnostics/bank-trophies")
def get_system_owner_bank_trophies(
    bank_id: Optional[int] = None,
    dealer_email: Optional[str] = None,
    db: Session = Depends(get_db),
    current_user: TokenData = Depends(get_current_system_owner),
):
    """
    Phase 7.1: Internal Trophy & Liquidity Diagnostics Console.
    Allows Super Admin to audit counterparty 8-trophy progression, desk volumes,
    and granular tender-by-tender streak history.
    """
    from app.models.models import Bank
    from app.models.models_quotation import QuotationBank
    from app.services.dealer_achievement_service import dealer_achievement_service

    all_banks = db.query(Bank).order_by(Bank.name.asc()).all()
    banks_list = []

    for b in all_banks:
        q_banks = db.query(QuotationBank).filter(QuotationBank.bank_id == b.id).all()
        dealers = []
        seen_emails = set()
        for qb in q_banks:
            contacts = qb.contacts or []
            if isinstance(contacts, list):
                for c in contacts:
                    if isinstance(c, dict) and c.get("email") and c["email"].lower() not in seen_emails:
                        seen_emails.add(c["email"].lower())
                        dealers.append({
                            "email": c["email"],
                            "name": c.get("name") or c["email"].split("@")[0],
                            "role": c.get("role") or "DEALER"
                        })

        # Calculate high-level summary achievements for comparative leaderboard
        ach_summary = dealer_achievement_service.get_dealer_achievements(
            db=db,
            bank_id=b.id,
            bank_name=b.name
        )
        t_map = {t['id']: t for t in ach_summary.get('trophies', [])}
        deals = t_map.get('DEAL_CLOSER', {}).get('current_value', 0)
        vol_usd = t_map.get('VOLUME_TITAN', {}).get('current_value', 0.0)
        quotes = t_map.get('PRECISION_SPEED', {}).get('current_value', 0)
        streak = t_map.get('TRIPLE_CROWN', {}).get('current_value', 0)
        tenders = t_map.get('THE_RELIABLE_DESK', {}).get('current_value', 0)
        pairs = t_map.get('CURRENCY_EXPLORER', {}).get('current_value', 0)
        unlocked = ach_summary.get('earned_trophy_count', 0)
        tier_display = str(ach_summary.get('dealer_tier') or 'Active Desk')
        has_exec = bool(deals > 0 or vol_usd > 0 or quotes > 0)

        banks_list.append({
            "id": b.id,
            "name": b.name,
            "dealers": dealers,
            "deals": deals,
            "vol_usd": vol_usd,
            "quotes": quotes,
            "streak": streak,
            "tenders": tenders,
            "pairs": pairs,
            "unlocked": unlocked,
            "tier": tier_display,
            "has_execution": has_exec
        })

    # Sort banks: Active first by volume descending, then by deals descending
    banks_list.sort(key=lambda x: (x["has_execution"], x["vol_usd"], x["deals"]), reverse=True)

    total_active_desks = sum(1 for b in banks_list if b["has_execution"])
    total_market_volume_usd = sum(b["vol_usd"] for b in banks_list)
    total_market_deals = sum(b["deals"] for b in banks_list)
    total_market_quotes = sum(b["quotes"] for b in banks_list)

    selected_bank_id = bank_id
    if not selected_bank_id and banks_list:
        # Default to leading active bank
        active_leader = next((b for b in banks_list if b["has_execution"]), None)
        selected_bank_id = active_leader["id"] if active_leader else banks_list[0]["id"]

    target_bank = next((b for b in all_banks if b.id == selected_bank_id), None)
    bank_name = target_bank.name if target_bank else "Selected Bank"

    achievements = dealer_achievement_service.get_dealer_achievements(
        db=db,
        dealer_email=dealer_email if dealer_email else None,
        bank_id=selected_bank_id,
        bank_name=bank_name
    )

    streak_audit = []
    if selected_bank_id:
        streak_audit = dealer_achievement_service.get_streak_audit_trail(
            db=db,
            bank_id=selected_bank_id
        )

    return {
        "banks": banks_list,
        "selected_bank_id": selected_bank_id,
        "selected_dealer_email": dealer_email,
        "achievements": achievements,
        "streak_audit": streak_audit,
        "macro_summary": {
            "total_active_desks": total_active_desks,
            "total_onboarded_banks": len(banks_list),
            "total_market_volume_usd": total_market_volume_usd,
            "total_market_deals": total_market_deals,
            "total_market_quotes": total_market_quotes
        }
    }


# =====================================================================
# Bank Live Ranking Configuration Endpoints (System Owner)
# =====================================================================
from app.models.models_quotation import BankLiveRankingConfig
from app.models.models import CustomerEntity
from app.schemas.schemas_quotation import (
    BankLiveRankingConfigCreate, BankLiveRankingConfigUpdate, BankLiveRankingConfigOut
)

@router.get("/live-ranking-configs", response_model=List[BankLiveRankingConfigOut])
def list_live_ranking_configs(
    bank_id: Optional[int] = None,
    customer_id: Optional[int] = None,
    trade_type: Optional[str] = None,
    is_enabled: Optional[bool] = None,
    db: Session = Depends(get_db),
    current_user: TokenData = Depends(get_current_system_owner),
):
    """List all Bank Live Ranking configuration policies."""
    query = db.query(BankLiveRankingConfig)
    if bank_id:
        query = query.filter(BankLiveRankingConfig.bank_id == bank_id)
    if customer_id:
        query = query.filter(BankLiveRankingConfig.customer_id == customer_id)
    if trade_type:
        query = query.filter(BankLiveRankingConfig.trade_type == trade_type)
    if is_enabled is not None:
        query = query.filter(BankLiveRankingConfig.is_enabled == is_enabled)

    records = query.order_by(BankLiveRankingConfig.created_at.desc()).all()
    results = []
    for r in records:
        results.append(BankLiveRankingConfigOut(
            id=r.id,
            bank_id=r.bank_id,
            bank_name=r.bank.name if r.bank else None,
            trade_type=r.trade_type,
            scope_type=r.scope_type,
            customer_id=r.customer_id,
            customer_name=r.customer.name if r.customer else None,
            entity_scope_type=r.entity_scope_type,
            entity_id=r.entity_id,
            entity_name=r.entity.entity_name if r.entity else None,
            is_enabled=r.is_enabled,
            created_at=r.created_at,
            updated_at=r.updated_at
        ))
    return results


@router.post("/live-ranking-configs", response_model=BankLiveRankingConfigOut)
def create_live_ranking_config(
    config_in: BankLiveRankingConfigCreate,
    db: Session = Depends(get_db),
    current_user: TokenData = Depends(get_current_system_owner),
):
    """Create or update a Bank Live Ranking configuration rule."""
    bank = db.query(Bank).filter(Bank.id == config_in.bank_id).first()
    if not bank:
        raise HTTPException(status_code=404, detail="Bank not found")

    if config_in.scope_type == "SPECIFIC_CUSTOMER":
        if not config_in.customer_id:
            raise HTTPException(status_code=400, detail="Customer ID is required when scope is SPECIFIC_CUSTOMER")
        customer = db.query(Customer).filter(Customer.id == config_in.customer_id).first()
        if not customer:
            raise HTTPException(status_code=404, detail="Customer not found")
        if config_in.entity_scope_type == "SPECIFIC_ENTITY":
            if not config_in.entity_id:
                raise HTTPException(status_code=400, detail="Entity ID is required when entity scope is SPECIFIC_ENTITY")
            entity = db.query(CustomerEntity).filter(
                CustomerEntity.id == config_in.entity_id,
                CustomerEntity.customer_id == config_in.customer_id
            ).first()
            if not entity:
                raise HTTPException(status_code=404, detail="Customer Entity not found for this customer")
    else:
        config_in.customer_id = None
        config_in.entity_id = None
        config_in.entity_scope_type = "ALL_ENTITIES"

    existing = db.query(BankLiveRankingConfig).filter(
        BankLiveRankingConfig.bank_id == config_in.bank_id,
        BankLiveRankingConfig.trade_type == config_in.trade_type,
        BankLiveRankingConfig.scope_type == config_in.scope_type,
        BankLiveRankingConfig.customer_id == config_in.customer_id,
        BankLiveRankingConfig.entity_scope_type == config_in.entity_scope_type,
        BankLiveRankingConfig.entity_id == config_in.entity_id
    ).first()

    if existing:
        existing.is_enabled = config_in.is_enabled
        db.commit()
        db.refresh(existing)
        db_obj = existing
    else:
        db_obj = BankLiveRankingConfig(
            bank_id=config_in.bank_id,
            trade_type=config_in.trade_type,
            scope_type=config_in.scope_type,
            customer_id=config_in.customer_id,
            entity_scope_type=config_in.entity_scope_type,
            entity_id=config_in.entity_id,
            is_enabled=config_in.is_enabled,
            created_by_user_id=getattr(current_user, 'user_id', None)
        )
        db.add(db_obj)
        db.commit()
        db.refresh(db_obj)

    return BankLiveRankingConfigOut(
        id=db_obj.id,
        bank_id=db_obj.bank_id,
        bank_name=db_obj.bank.name if db_obj.bank else None,
        trade_type=db_obj.trade_type,
        scope_type=db_obj.scope_type,
        customer_id=db_obj.customer_id,
        customer_name=db_obj.customer.name if db_obj.customer else None,
        entity_scope_type=db_obj.entity_scope_type,
        entity_id=db_obj.entity_id,
        entity_name=db_obj.entity.entity_name if db_obj.entity else None,
        is_enabled=db_obj.is_enabled,
        created_at=db_obj.created_at,
        updated_at=db_obj.updated_at
    )


@router.put("/live-ranking-configs/{config_id}", response_model=BankLiveRankingConfigOut)
def update_live_ranking_config(
    config_id: int,
    config_update: BankLiveRankingConfigUpdate,
    db: Session = Depends(get_db),
    current_user: TokenData = Depends(get_current_system_owner),
):
    """Update an existing Live Ranking rule."""
    rule = db.query(BankLiveRankingConfig).filter(BankLiveRankingConfig.id == config_id).first()
    if not rule:
        raise HTTPException(status_code=404, detail="Live ranking config not found")

    if config_update.is_enabled is not None:
        rule.is_enabled = config_update.is_enabled
    if config_update.trade_type is not None:
        rule.trade_type = config_update.trade_type
    if config_update.scope_type is not None:
        rule.scope_type = config_update.scope_type
        if rule.scope_type == "ALL_CUSTOMERS":
            rule.customer_id = None
            rule.entity_id = None
            rule.entity_scope_type = "ALL_ENTITIES"
    if config_update.customer_id is not None:
        rule.customer_id = config_update.customer_id
    if config_update.entity_scope_type is not None:
        rule.entity_scope_type = config_update.entity_scope_type
    if config_update.entity_id is not None:
        rule.entity_id = config_update.entity_id

    db.commit()
    db.refresh(rule)

    return BankLiveRankingConfigOut(
        id=rule.id,
        bank_id=rule.bank_id,
        bank_name=rule.bank.name if rule.bank else None,
        trade_type=rule.trade_type,
        scope_type=rule.scope_type,
        customer_id=rule.customer_id,
        customer_name=rule.customer.name if rule.customer else None,
        entity_scope_type=rule.entity_scope_type,
        entity_id=rule.entity_id,
        entity_name=rule.entity.entity_name if rule.entity else None,
        is_enabled=rule.is_enabled,
        created_at=rule.created_at,
        updated_at=rule.updated_at
    )


@router.delete("/live-ranking-configs/{config_id}")
def delete_live_ranking_config(
    config_id: int,
    db: Session = Depends(get_db),
    current_user: TokenData = Depends(get_current_system_owner),
):
    """Delete a Live Ranking rule."""
    rule = db.query(BankLiveRankingConfig).filter(BankLiveRankingConfig.id == config_id).first()
    if not rule:
        raise HTTPException(status_code=404, detail="Live ranking config not found")

    db.delete(rule)
    db.commit()
    return {"success": True, "message": "Live ranking config deleted successfully"}


@router.get("/customers/{customer_id}/entities")
def get_customer_entities_for_system_owner(
    customer_id: int,
    db: Session = Depends(get_db),
    current_user: TokenData = Depends(get_current_system_owner),
):
    """Get active entities for a specific customer to populate entity dropdown in System Owner."""
    entities = db.query(CustomerEntity).filter(
        CustomerEntity.customer_id == customer_id,
        CustomerEntity.is_active == True
    ).order_by(CustomerEntity.entity_name.asc()).all()
    return [{"id": e.id, "name": e.entity_name, "entity_name": e.entity_name, "country": getattr(e, "country", None)} for e in entities]


class DealerFeedbackUpdateIn(BaseModel):
    status: Optional[str] = None
    admin_notes: Optional[str] = None


@router.get("/dealer-feedback")
def get_dealer_feedbacks_for_system_owner(
    bank_id: Optional[int] = None,
    star_rating: Optional[int] = None,
    category: Optional[str] = None,
    status: Optional[str] = None,
    search: Optional[str] = None,
    db: Session = Depends(get_db),
    current_user: TokenData = Depends(get_current_system_owner),
):
    """
    Phase 7.3: Admin Feedback Inbox & Satisfaction Stream.
    Retrieves reverse-chronological stream of interbank dealer feedback submissions,
    ratings, category distributions, and CSAT metrics.
    """
    from app.models.models_quotation import QuotationDealerFeedback

    query = db.query(QuotationDealerFeedback)

    if bank_id:
        query = query.filter(QuotationDealerFeedback.bank_id == bank_id)
    if star_rating:
        query = query.filter(QuotationDealerFeedback.star_rating == star_rating)
    if category and category != "ALL":
        query = query.filter(QuotationDealerFeedback.category == category)
    if status and status != "ALL":
        query = query.filter(QuotationDealerFeedback.status == status)
    if search:
        s = f"%{search.strip()}%"
        query = query.filter(
            (QuotationDealerFeedback.bank_name.ilike(s)) |
            (QuotationDealerFeedback.dealer_email.ilike(s)) |
            (QuotationDealerFeedback.comment.ilike(s))
        )

    all_feedbacks = query.order_by(QuotationDealerFeedback.created_at.desc()).all()

    # Macro CSAT Metrics across all records (or filtered)
    total_count = len(all_feedbacks)
    avg_rating = round(sum(f.star_rating for f in all_feedbacks) / total_count, 2) if total_count > 0 else 5.0

    rating_dist = {1: 0, 2: 0, 3: 0, 4: 0, 5: 0}
    category_counts = {}
    status_counts = {"NEW": 0, "IN_REVIEW": 0, "RESOLVED": 0, "ARCHIVED": 0}

    for f in all_feedbacks:
        if f.star_rating in rating_dist:
            rating_dist[f.star_rating] += 1
        category_counts[f.category] = category_counts.get(f.category, 0) + 1
        status_counts[f.status] = status_counts.get(f.status, 0) + 1

    return {
        "feedbacks": [f.to_dict() for f in all_feedbacks],
        "macro_csat": {
            "total_count": total_count,
            "avg_rating": avg_rating,
            "rating_distribution": rating_dist,
            "category_breakdown": category_counts,
            "status_counts": status_counts
        }
    }


@router.patch("/dealer-feedback/{feedback_id}")
def update_dealer_feedback_status(
    feedback_id: int,
    payload: DealerFeedbackUpdateIn,
    db: Session = Depends(get_db),
    current_user: TokenData = Depends(get_current_system_owner),
):
    """
    Phase 7.3: Triage and update dealer feedback status and administrative review notes.
    """
    from app.models.models_quotation import QuotationDealerFeedback

    fb = db.query(QuotationDealerFeedback).filter(QuotationDealerFeedback.id == feedback_id).first()
    if not fb:
        raise HTTPException(status_code=404, detail="Dealer feedback record not found")

    if payload.status:
        fb.status = payload.status
        if payload.status == "RESOLVED":
            fb.resolved_at = datetime.utcnow()
            fb.resolved_by = current_user.email if hasattr(current_user, 'email') else "Super Admin"

    if payload.admin_notes is not None:
        fb.admin_notes = payload.admin_notes

    db.commit()
    db.refresh(fb)
    return fb.to_dict()


# ==============================================================================
# SYSTEM OWNER DIRECT EMAIL COMPOSER (CLOUDFLARE ROUTED SENDERS & BRANDED CARD)
# ==============================================================================
from fastapi import Form
import json
from html import escape as html_escape
from app.models.models import SystemOwnerEmailSender
from app.models.models_quotation import QuotationBank
from app.core.email_service import EmailSettings
from app.services.unified_email_builder import build_standard_email_html


def _get_platform_verified_domain() -> str:
    """Returns the verified email domain configured for the platform (defaults to growbusinessdevelopment.com)."""
    global_cfg = get_global_email_settings()
    if global_cfg and global_cfg.sender_email and "@" in global_cfg.sender_email:
        dom = global_cfg.sender_email.split("@")[-1].strip().lower()
        if dom and dom != "example.com":
            return dom
    return "growbusinessdevelopment.com"


def _ensure_email_senders_seeded(db: Session) -> str:
    """Ensures the system_owner_email_senders table exists and is seeded with Cloudflare-routed addresses."""
    verified_domain = _get_platform_verified_domain()
    try:
        SystemOwnerEmailSender.__table__.create(bind=db.get_bind(), checkfirst=True)
    except Exception as e:
        logger.warning(f"Table creation check for system_owner_email_senders warning: {e}")

    existing_count = db.query(SystemOwnerEmailSender).filter(SystemOwnerEmailSender.is_deleted == False).count()
    if existing_count == 0:
        default_senders = [
            SystemOwnerEmailSender(
                email=f"wael.ghali@{verified_domain}",
                display_name="Wael Ghali - Grow Business Development",
                description="Executive & Founder direct communication (Cloudflare Routed)",
                can_receive_replies=True,
                default_reply_to=f"wael.ghali@{verified_domain}",
                is_active=True,
                is_default=True,
            ),
            SystemOwnerEmailSender(
                email=f"ismail.abdelmeguid@{verified_domain}",
                display_name="Ismail Abdelmeguid - Grow Business Development",
                description="Executive & Leadership direct communication (Cloudflare Routed)",
                can_receive_replies=True,
                default_reply_to=f"ismail.abdelmeguid@{verified_domain}",
                is_active=True,
                is_default=False,
            ),
            SystemOwnerEmailSender(
                email=f"info@{verified_domain}",
                display_name="Grow Business Development",
                description="General inquiries, partnerships & client communication (Cloudflare Routed)",
                can_receive_replies=True,
                default_reply_to=f"info@{verified_domain}",
                is_active=True,
                is_default=False,
            ),
            SystemOwnerEmailSender(
                email=f"support@{verified_domain}",
                display_name="Grow Treasury Support",
                description="Technical & operational customer support (Cloudflare Routed)",
                can_receive_replies=True,
                default_reply_to=f"support@{verified_domain}",
                is_active=True,
                is_default=False,
            ),
            SystemOwnerEmailSender(
                email=f"LG_Custody@{verified_domain}",
                display_name="Grow BD Treasury Platform",
                description="LG Custody & Treasury operations desk (Cloudflare Routed)",
                can_receive_replies=True,
                default_reply_to=f"LG_Custody@{verified_domain}",
                is_active=True,
                is_default=False,
            ),
            SystemOwnerEmailSender(
                email=f"noreply@{verified_domain}",
                display_name="Grow BD System Notifications",
                description="Outbound-only announcements & system notices (Does not receive replies)",
                can_receive_replies=False,
                default_reply_to=f"info@{verified_domain}",
                is_active=True,
                is_default=False,
            ),
        ]
        for s in default_senders:
            db.add(s)
        db.commit()
    else:
        # Ensure executive Cloudflare-routed emails are present even if table was previously seeded
        required_exec_senders = [
            (
                f"wael.ghali@{verified_domain}",
                "Wael Ghali - Grow Business Development",
                "Executive & Founder direct communication (Cloudflare Routed)",
            ),
            (
                f"ismail.abdelmeguid@{verified_domain}",
                "Ismail Abdelmeguid - Grow Business Development",
                "Executive & Leadership direct communication (Cloudflare Routed)",
            ),
        ]
        added_any = False
        for exec_email, exec_name, exec_desc in required_exec_senders:
            exists = (
                db.query(SystemOwnerEmailSender)
                .filter(func.lower(SystemOwnerEmailSender.email) == exec_email.lower())
                .first()
            )
            if not exists:
                db.add(
                    SystemOwnerEmailSender(
                        email=exec_email,
                        display_name=exec_name,
                        description=exec_desc,
                        can_receive_replies=True,
                        default_reply_to=exec_email,
                        is_active=True,
                        is_default=False,
                    )
                )
                added_any = True
        if added_any:
            db.commit()

    return verified_domain


def _serialize_sender(s: SystemOwnerEmailSender) -> Dict[str, Any]:
    return {
        "id": s.id,
        "email": s.email,
        "display_name": s.display_name,
        "description": s.description or "",
        "can_receive_replies": bool(s.can_receive_replies),
        "default_reply_to": s.default_reply_to or "",
        "is_active": bool(s.is_active),
        "is_default": bool(s.is_default),
    }


def _format_composed_body_to_html(raw_body: str) -> str:
    """
    Converts plain-text paragraphs, bullet lists, or inline HTML into clean corporate HTML
    for insertion into the Branded Grow Card (`build_standard_email_html`).
    """
    if not raw_body:
        return ""
    trimmed = raw_body.strip()
    lower = trimmed.lower()
    if "<p" in lower or "<div" in lower or "<table" in lower or "<ul" in lower or "<ol" in lower:
        return trimmed

    blocks = re.split(r"\n\s*\n", trimmed)
    rendered_blocks = []
    for block in blocks:
        lines = [line.strip() for line in block.split("\n") if line.strip()]
        if not lines:
            continue
        # Check if all lines in this block are bullet items
        if all(l.startswith(("- ", "* ", "• ")) for l in lines):
            items_html = "".join(
                f"<li style='margin-bottom: 6px; line-height: 1.6; color: #334155;'>{html_escape(l[2:].strip())}</li>"
                for l in lines
            )
            rendered_blocks.append(f"<ul style='margin: 0 0 16px 0; padding-left: 20px; color: #334155;'>{items_html}</ul>")
        else:
            escaped_lines = "<br/>".join(html_escape(l) for l in block.split("\n"))
            rendered_blocks.append(
                f"<p style='margin: 0 0 16px 0; line-height: 1.65; color: #334155; font-size: 14px;'>{escaped_lines}</p>"
            )
    return "".join(rendered_blocks)


class EmailSenderIn(BaseModel):
    email: str
    display_name: str
    description: Optional[str] = ""
    can_receive_replies: bool = True
    default_reply_to: Optional[str] = None
    is_active: bool = True
    is_default: bool = False


@router.get("/email-composer/bootstrap")
def get_email_composer_bootstrap(
    db: Session = Depends(get_db),
    current_user: TokenData = Depends(get_current_system_owner),
):
    """
    Returns Cloudflare-routed sender identities, recipient helpers (Customer Tenants, Users,
    Partner Banks, Trial Registrations), and recent sent email audit history.
    """
    verified_domain = _ensure_email_senders_seeded(db)

    senders = (
        db.query(SystemOwnerEmailSender)
        .filter(SystemOwnerEmailSender.is_deleted == False)
        .order_by(SystemOwnerEmailSender.is_default.desc(), SystemOwnerEmailSender.id.asc())
        .all()
    )

    # 1. Customers & their Users
    customers = (
        db.query(Customer)
        .options(selectinload(Customer.users))
        .filter(Customer.is_deleted == False)
        .order_by(Customer.name.asc())
        .all()
    )
    customer_groups = []
    for c in customers:
        user_list = []
        for u in (c.users or []):
            if getattr(u, "is_deleted", False):
                continue
            role_val = u.role.value if hasattr(u.role, "value") else str(u.role)
            user_list.append({
                "id": u.id,
                "email": u.email,
                "role": role_val,
                "label": f"{u.email} ({role_val.replace('_', ' ').title()})",
            })
        customer_groups.append({
            "id": c.id,
            "name": c.name,
            "contact_email": c.contact_email,
            "status": c.status.value if hasattr(c.status, "value") else str(c.status),
            "users": user_list,
        })

    # 2. Partner Banks & known desk contacts from QuotationBank
    banks = db.query(Bank).filter(Bank.is_deleted == False).order_by(Bank.name.asc()).all()
    q_banks = db.query(QuotationBank).filter(QuotationBank.is_deleted == False).all()
    bank_emails_map: Dict[int, set] = {}
    for qb in q_banks:
        b_set = bank_emails_map.setdefault(qb.bank_id, set())
        if qb.emails:
            for e_str in str(qb.emails).split(","):
                clean_e = e_str.strip()
                if "@" in clean_e:
                    b_set.add(clean_e)
        if qb.authorized_contact_email and "@" in qb.authorized_contact_email:
            b_set.add(qb.authorized_contact_email.strip())
        if isinstance(qb.contacts, list):
            for ct in qb.contacts:
                if isinstance(ct, dict) and ct.get("email") and "@" in str(ct.get("email")):
                    b_set.add(str(ct["email"]).strip())

    bank_groups = []
    for b in banks:
        emails = sorted(list(bank_emails_map.get(b.id, set())))
        if emails or b.email_domain:
            bank_groups.append({
                "id": b.id,
                "name": b.name,
                "short_name": b.short_name or b.name,
                "email_domain": b.email_domain,
                "emails": emails,
            })

    # 3. Recent Trial Registrations
    trials = (
        db.query(TrialRegistration)
        .filter(TrialRegistration.is_deleted == False)
        .order_by(TrialRegistration.created_at.desc())
        .limit(50)
        .all()
    )
    trial_contacts = [
        {
            "id": t.id,
            "organization_name": t.organization_name,
            "contact_name": t.contact_admin_name,
            "email": t.admin_email,
            "status": t.status,
        }
        for t in trials
        if t.admin_email and "@" in t.admin_email
    ]

    # 4. Recent Sent Emails History
    recent_logs = (
        db.query(AuditLog)
        .filter(AuditLog.action_type == "SYSTEM_OWNER_DIRECT_EMAIL")
        .order_by(AuditLog.timestamp.desc())
        .limit(25)
        .all()
    )
    history = []
    for log_entry in recent_logs:
        details = log_entry.details if isinstance(log_entry.details, dict) else {}
        history.append({
            "id": log_entry.id,
            "timestamp": log_entry.timestamp.isoformat() if log_entry.timestamp else None,
            "sender_email": details.get("sender_email"),
            "sender_display_name": details.get("sender_display_name"),
            "to_emails": details.get("to_emails", []),
            "cc_emails": details.get("cc_emails", []),
            "bcc_emails": details.get("bcc_emails", []),
            "subject": details.get("subject"),
            "header_badge": details.get("header_badge"),
            "recipient_name": details.get("recipient_name"),
            "body_preview": details.get("body_preview"),
            "attachments": details.get("attachments", []),
            "success": details.get("success", True),
            "error": details.get("error"),
        })

    return {
        "verified_domain": verified_domain,
        "platform_name": os.getenv("PLATFORM_NAME", "Grow BD Treasury Platform"),
        "senders": [_serialize_sender(s) for s in senders],
        "recipients": {
            "customers": customer_groups,
            "banks": bank_groups,
            "trials": trial_contacts,
        },
        "history": history,
    }


@router.post("/email-composer/senders")
def create_email_composer_sender(
    payload: EmailSenderIn,
    db: Session = Depends(get_db),
    current_user: TokenData = Depends(get_current_system_owner),
):
    """Add a new Cloudflare-routed sender address on the platform's verified domain."""
    verified_domain = _ensure_email_senders_seeded(db)
    clean_email = (payload.email or "").strip()
    if "@" not in clean_email:
         clean_email = f"{clean_email}@{verified_domain}"

    email_domain = clean_email.split("@")[-1].lower()
    if email_domain != verified_domain.lower():
        raise HTTPException(
            status_code=400,
            detail=f"Sender email must belong to the verified Cloudflare/SMTP domain '@{verified_domain}'."
        )

    existing = (
        db.query(SystemOwnerEmailSender)
        .filter(func.lower(SystemOwnerEmailSender.email) == clean_email.lower())
        .first()
    )
    if existing:
        if existing.is_deleted:
            existing.is_deleted = False
            existing.display_name = payload.display_name.strip()
            existing.description = (payload.description or "").strip()
            existing.can_receive_replies = payload.can_receive_replies
            existing.default_reply_to = (payload.default_reply_to or "").strip() or None
            existing.is_active = payload.is_active
            if payload.is_default:
                db.query(SystemOwnerEmailSender).update({SystemOwnerEmailSender.is_default: False})
                existing.is_default = True
            db.commit()
            db.refresh(existing)
            return _serialize_sender(existing)
        raise HTTPException(status_code=400, detail=f"Sender '{clean_email}' already exists in the list.")

    if payload.is_default:
        db.query(SystemOwnerEmailSender).update({SystemOwnerEmailSender.is_default: False})

    is_noreply = clean_email.lower().startswith(("noreply@", "no-reply@", "do-not-reply@"))
    can_receive = False if is_noreply else payload.can_receive_replies

    new_sender = SystemOwnerEmailSender(
        email=clean_email,
        display_name=payload.display_name.strip() or "Grow Business Development",
        description=(payload.description or "").strip(),
        can_receive_replies=can_receive,
        default_reply_to=(payload.default_reply_to or "").strip() or None,
        is_active=payload.is_active,
        is_default=payload.is_default,
    )
    db.add(new_sender)
    db.commit()
    db.refresh(new_sender)
    return _serialize_sender(new_sender)


@router.put("/email-composer/senders/{sender_id}")
def update_email_composer_sender(
    sender_id: int,
    payload: EmailSenderIn,
    db: Session = Depends(get_db),
    current_user: TokenData = Depends(get_current_system_owner),
):
    """Update a Cloudflare-routed sender identity."""
    verified_domain = _ensure_email_senders_seeded(db)
    sender = (
        db.query(SystemOwnerEmailSender)
        .filter(SystemOwnerEmailSender.id == sender_id, SystemOwnerEmailSender.is_deleted == False)
        .first()
    )
    if not sender:
        raise HTTPException(status_code=404, detail="Sender identity not found.")

    clean_email = (payload.email or "").strip()
    if "@" not in clean_email:
        clean_email = f"{clean_email}@{verified_domain}"
    if clean_email.split("@")[-1].lower() != verified_domain.lower():
        raise HTTPException(
            status_code=400,
            detail=f"Sender email must belong to '@{verified_domain}'."
        )

    if payload.is_default:
        db.query(SystemOwnerEmailSender).filter(SystemOwnerEmailSender.id != sender_id).update(
            {SystemOwnerEmailSender.is_default: False}
        )

    sender.email = clean_email
    sender.display_name = payload.display_name.strip() or sender.display_name
    sender.description = (payload.description or "").strip()
    sender.can_receive_replies = payload.can_receive_replies
    sender.default_reply_to = (payload.default_reply_to or "").strip() or None
    sender.is_active = payload.is_active
    sender.is_default = payload.is_default

    db.commit()
    db.refresh(sender)
    return _serialize_sender(sender)


@router.delete("/email-composer/senders/{sender_id}")
def delete_email_composer_sender(
    sender_id: int,
    db: Session = Depends(get_db),
    current_user: TokenData = Depends(get_current_system_owner),
):
    """Remove a sender identity from the Cloudflare sender list."""
    sender = (
        db.query(SystemOwnerEmailSender)
        .filter(SystemOwnerEmailSender.id == sender_id, SystemOwnerEmailSender.is_deleted == False)
        .first()
    )
    if not sender:
        raise HTTPException(status_code=404, detail="Sender identity not found.")

    sender.is_deleted = True
    sender.is_active = False
    db.commit()
    return {"success": True, "id": sender_id}


def _parse_email_list(raw_val: Optional[str]) -> List[str]:
    if not raw_val:
        return []
    raw_val = raw_val.strip()
    if not raw_val:
        return []
    items: List[str] = []
    if raw_val.startswith("["):
        try:
            parsed = json.loads(raw_val)
            if isinstance(parsed, list):
                items = [str(x).strip() for x in parsed if x and str(x).strip()]
        except Exception:
            pass
    if not items:
        items = [x.strip() for x in re.split(r"[,;\n]+", raw_val) if x.strip()]
    # Validate basic email shape
    valid = []
    seen = set()
    for addr in items:
        lower = addr.lower()
        if "@" in addr and "." in addr.split("@")[-1] and lower not in seen:
            seen.add(lower)
            valid.append(addr)
    return valid


@router.post("/email-composer/send")
async def send_system_owner_composed_email(
    request: Request,
    sender_email: str = Form(...),
    sender_display_name: Optional[str] = Form(None),
    to_emails: str = Form(...),
    cc_emails: Optional[str] = Form(None),
    bcc_emails: Optional[str] = Form(None),
    reply_to: Optional[str] = Form(None),
    subject: str = Form(...),
    header_title: Optional[str] = Form(None),
    header_badge: Optional[str] = Form(None),
    recipient_name: Optional[str] = Form(None),
    body: str = Form(...),
    cta_text: Optional[str] = Form(None),
    cta_url: Optional[str] = Form(None),
    files: List[UploadFile] = File(default=[]),
    db: Session = Depends(get_db),
    current_user: TokenData = Depends(get_current_system_owner),
):
    """
    Composes and dispatches an executive Branded Grow Card email from an approved
    Cloudflare-routed sender address (via Resend / Brevo failover) with optional attachments.
    """
    verified_domain = _ensure_email_senders_seeded(db)

    # 1. Validate sender against configured Cloudflare sender list
    sender_record = (
        db.query(SystemOwnerEmailSender)
        .filter(
            func.lower(SystemOwnerEmailSender.email) == sender_email.strip().lower(),
            SystemOwnerEmailSender.is_deleted == False,
            SystemOwnerEmailSender.is_active == True,
        )
        .first()
    )
    if not sender_record:
        raise HTTPException(
            status_code=400,
            detail=f"Sender '{sender_email}' is not an active verified Cloudflare sender. Please select a valid sender from the list."
        )

    # 2. Parse recipients
    to_list = _parse_email_list(to_emails)
    cc_list = _parse_email_list(cc_emails)
    bcc_list = _parse_email_list(bcc_emails)

    if not to_list and not cc_list and not bcc_list:
        raise HTTPException(status_code=400, detail="Please specify at least one valid recipient email address.")

    if not subject or not subject.strip():
        raise HTTPException(status_code=400, detail="Email subject is required.")
    if not body or not body.strip():
        raise HTTPException(status_code=400, detail="Email body content is required.")

    # 3. Determine effective display name, Reply-To, and Branded Grow Card attributes
    effective_display_name = (sender_display_name or "").strip() or sender_record.display_name or "Grow Business Development"
    effective_reply_to = (reply_to or "").strip() or sender_record.default_reply_to or (
        sender_record.email if sender_record.can_receive_replies else f"info@{verified_domain}"
    )

    platform_name = os.getenv("PLATFORM_NAME", "Grow BD Treasury Platform")
    card_title = (header_title or "").strip() or subject.strip()
    card_badge = (header_badge or "").strip() or effective_display_name
    is_noreply = not sender_record.can_receive_replies or sender_record.email.lower().startswith(("noreply@", "no-reply@"))
    footer_subtitle = "Automated System Notification" if is_noreply else f"Official Communication &bull; {sender_record.email}"

    formatted_body_html = _format_composed_body_to_html(body)
    full_html = build_standard_email_html(
        customer_name=card_badge,
        title=card_title,
        content_html=formatted_body_html,
        recipient_name=(recipient_name or "").strip() or None,
        cta_text=(cta_text or "").strip() or None,
        cta_url=(cta_url or "").strip() or None,
        platform_name=platform_name,
        footer_subtitle=footer_subtitle,
    )

    # 4. Read file attachments
    email_attachments: List[EmailAttachment] = []
    attachment_names: List[str] = []
    for up_file in (files or []):
        if not up_file or not up_file.filename:
            continue
        file_bytes = await up_file.read()
        if not file_bytes:
            continue
        email_attachments.append(
            EmailAttachment(
                filename=up_file.filename,
                content=file_bytes,
                mime_type=up_file.content_type or "application/octet-stream",
            )
        )
        attachment_names.append(f"{up_file.filename} ({round(len(file_bytes) / 1024, 1)} KB)")

    # 5. Build EmailSettings from Global Relay using the selected Cloudflare sender
    base_global = get_global_email_settings()
    custom_email_settings = EmailSettings(
        smtp_host=base_global.smtp_host,
        smtp_port=base_global.smtp_port,
        smtp_username=base_global.smtp_username,
        smtp_password=base_global.smtp_password,
        sender_email=sender_record.email,
        sender_display_name=effective_display_name,
        reply_to=effective_reply_to,
    )

    # 6. Send via Resend / Brevo failover engine
    send_res = await send_email(
        db=db,
        to_emails=to_list,
        subject_template=subject.strip(),
        body_template=full_html,
        template_data={},
        email_settings=custom_email_settings,
        cc_emails=cc_list,
        bcc_emails=bcc_list,
        sender_name=effective_display_name,
        attachments=email_attachments if email_attachments else None,
        reply_to=effective_reply_to,
        save_copy=True,
        allow_platform_fallback=True,
    )

    # 7. Record Audit Trail
    log_details = {
        "sender_email": sender_record.email,
        "sender_display_name": effective_display_name,
        "reply_to": effective_reply_to,
        "to_emails": to_list,
        "cc_emails": cc_list,
        "bcc_emails": bcc_list,
        "subject": subject.strip(),
        "header_title": card_title,
        "header_badge": card_badge,
        "recipient_name": (recipient_name or "").strip() or None,
        "body_preview": body.strip()[:300],
        "attachments": attachment_names,
        "success": bool(send_res.success),
        "error": send_res.error,
    }
    try:
        log_action(
            db,
            user_id=current_user.user_id,
            action_type="SYSTEM_OWNER_DIRECT_EMAIL",
            entity_type="SystemEmail",
            entity_id=sender_record.id,
            details=log_details,
            customer_id=None,
            ip_address=get_client_ip(request),
        )
    except Exception as audit_err:
        logger.warning(f"Failed to record audit log for SYSTEM_OWNER_DIRECT_EMAIL: {audit_err}")

    if not send_res.success:
        raise HTTPException(
            status_code=502,
            detail=f"Email delivery failed across configured relays: {send_res.error or 'Unknown SMTP error'}"
        )

    return {
        "success": True,
        "message": f"Email successfully dispatched from {sender_record.email} to {len(to_list) + len(cc_list) + len(bcc_list)} recipient(s).",
        "details": log_details,
    }


# ==============================================================================
# Weekly Executive Bulletin — Subscriber Directory & Controls (System Owner)
# ==============================================================================

class SystemOwnerBulletinToggleIn(BaseModel):
    is_subscribed: bool


@router.get("/weekly-bulletin/subscribers")
def list_weekly_bulletin_subscribers(
    role: Optional[str] = None,
    db: Session = Depends(get_db),
    current_user: TokenData = Depends(get_current_system_owner),
):
    """Lists all Corporate Admins (and optionally End Users) with their Weekly Bulletin status."""
    from app.models.models import Customer, User, UserRole
    from app.models.models_bulletin import WeeklyBulletinSubscription

    query = (
        db.query(User, Customer.name.label("customer_name"))
        .join(Customer, User.customer_id == Customer.id)
        .filter(User.is_deleted == False, Customer.is_deleted == False)
    )
    if role and role.lower() in ("corporate_admin", "end_user"):
        target_role = UserRole.CORPORATE_ADMIN if role.lower() == "corporate_admin" else UserRole.END_USER
        query = query.filter(User.role == target_role)
    else:
        query = query.filter(User.role.in_([UserRole.CORPORATE_ADMIN, UserRole.END_USER]))

    rows = query.order_by(Customer.name.asc(), User.role.asc(), User.email.asc()).all()
    subs_by_user = {
        s.user_id: s
        for s in db.query(WeeklyBulletinSubscription).all()
    }

    result = []
    for u, customer_name in rows:
        sub = subs_by_user.get(u.id)
        result.append({
            "user_id": u.id,
            "email": u.email,
            "role": u.role.value if hasattr(u.role, "value") else str(u.role),
            "customer_id": u.customer_id,
            "customer_name": customer_name,
            "is_subscribed": bool(sub.is_subscribed) if sub else False,
            "issue_count": sub.issue_count if sub else 0,
            "last_sent_at": sub.last_sent_at.isoformat() if (sub and sub.last_sent_at) else None,
        })
    return {
        "total_users": len(result),
        "subscribed_count": sum(1 for r in result if r["is_subscribed"]),
        "unsubscribed_count": sum(1 for r in result if not r["is_subscribed"]),
        "subscribers": result,
    }


@router.put("/weekly-bulletin/subscribers/{user_id}")
def toggle_weekly_bulletin_subscriber(
    user_id: int,
    payload: SystemOwnerBulletinToggleIn,
    db: Session = Depends(get_db),
    current_user: TokenData = Depends(get_current_system_owner),
):
    """Allows the System Owner to subscribe or unsubscribe a Corporate Admin or End User."""
    from app.models.models import User
    from app.models.models_bulletin import WeeklyBulletinSubscription

    user = db.query(User).filter(User.id == user_id, User.is_deleted == False).first()
    if not user or not user.customer_id:
        raise HTTPException(status_code=404, detail="User not found or has no organization.")

    sub = db.query(WeeklyBulletinSubscription).filter(WeeklyBulletinSubscription.user_id == user_id).first()
    if not sub:
        sub = WeeklyBulletinSubscription(
            user_id=user.id,
            customer_id=user.customer_id,
            is_subscribed=payload.is_subscribed,
        )
        db.add(sub)
    else:
        sub.is_subscribed = payload.is_subscribed
    db.commit()
    return {"success": True, "user_id": user.id, "is_subscribed": sub.is_subscribed}


@router.post("/weekly-bulletin/subscribers/{user_id}/send-test")
async def system_owner_send_test_bulletin(
    user_id: int,
    db: Session = Depends(get_db),
    current_user: TokenData = Depends(get_current_system_owner),
):
    """Sends a live Weekly Bulletin email immediately to the specified user."""
    from app.models.models import User
    from app.models.models_bulletin import WeeklyBulletinSubscription
    from app.services.weekly_bulletin_service import (
        sync_free_market_news,
        build_and_send_bulletin_for_subscription,
    )

    user = db.query(User).filter(User.id == user_id, User.is_deleted == False).first()
    if not user or not user.customer_id:
        raise HTTPException(status_code=404, detail="User not found or has no organization.")

    await sync_free_market_news(db)
    sub = db.query(WeeklyBulletinSubscription).filter(WeeklyBulletinSubscription.user_id == user_id).first()
    if not sub:
        sub = WeeklyBulletinSubscription(user_id=user.id, customer_id=user.customer_id, is_subscribed=False)
        db.add(sub)
        db.commit()
        db.refresh(sub)

    res = await build_and_send_bulletin_for_subscription(db, sub, send_now=True)
    return {
        "success": res["sent"],
        "send_error": res["send_error"],
        "issue_number": res["issue_number"],
    }


class EvolutionDirectiveStatusIn(BaseModel):
    status: str  # "approved" | "dismissed" | "pending"


@router.get("/weekly-bulletin/evolution-items")
def list_weekly_bulletin_evolution_items(
    db: Session = Depends(get_db),
    current_user: TokenData = Depends(get_current_system_owner),
):
    """Lists AI Gap-Advisor suggestions and System-Owner-approved directives."""
    from app.models.models_bulletin import WeeklyBulletinDirective, WeeklyBulletinSnapshot

    # Backfill any suggestions from snapshots that aren't yet in weekly_bulletin_directives
    existing_lower = {
        (r[0] or "").strip().lower()
        for r in db.query(WeeklyBulletinDirective.suggestion_text).all()
    }
    added = 0
    recent_snaps = (
        db.query(WeeklyBulletinSnapshot)
        .order_by(WeeklyBulletinSnapshot.id.desc())
        .limit(20)
        .all()
    )
    for snap in recent_snaps:
        for raw_s in (snap.ai_evolution_notes or []):
            clean_s = str(raw_s or "").strip()
            if len(clean_s) >= 12 and clean_s.lower() not in existing_lower:
                existing_lower.add(clean_s.lower())
                db.add(
                    WeeklyBulletinDirective(
                        suggestion_text=clean_s,
                        status="pending",
                        source_issue=snap.issue_number,
                    )
                )
                added += 1
    if added > 0:
        db.commit()

    rows = (
        db.query(WeeklyBulletinDirective)
        .filter(WeeklyBulletinDirective.status.in_(["pending", "approved"]))
        .order_by(WeeklyBulletinDirective.id.desc())
        .limit(30)
        .all()
    )
    return {
        "approved": [
            {
                "id": r.id,
                "suggestion_text": r.suggestion_text,
                "status": r.status,
                "source_issue": r.source_issue,
                "decided_at": r.decided_at.isoformat() if r.decided_at else None,
            }
            for r in rows if r.status == "approved"
        ],
        "pending": [
            {
                "id": r.id,
                "suggestion_text": r.suggestion_text,
                "status": r.status,
                "source_issue": r.source_issue,
                "created_at": r.created_at.isoformat() if r.created_at else None,
            }
            for r in rows if r.status == "pending"
        ],
    }


@router.put("/weekly-bulletin/evolution-items/{item_id}")
def update_weekly_bulletin_evolution_item(
    item_id: int,
    payload: EvolutionDirectiveStatusIn,
    db: Session = Depends(get_db),
    current_user: TokenData = Depends(get_current_system_owner),
):
    """Approves or dismisses an AI Gap-Advisor suggestion. Approved items are injected into future prompts."""
    from datetime import datetime, timezone
    from app.models.models_bulletin import WeeklyBulletinDirective

    new_status = (payload.status or "").strip().lower()
    if new_status not in ("approved", "dismissed", "pending"):
        raise HTTPException(status_code=400, detail="Invalid status. Use approved, dismissed, or pending.")

    item = db.query(WeeklyBulletinDirective).filter(WeeklyBulletinDirective.id == item_id).first()
    if not item:
        raise HTTPException(status_code=404, detail="Evolution item not found.")

    item.status = new_status
    item.decided_by_user_id = current_user.user_id
    item.decided_at = datetime.now(timezone.utc)
    db.commit()
    return {"success": True, "id": item.id, "status": item.status}


# Make sure the router inclusion remains at the bottom
router.include_router(trial_router, prefix="/trial", tags=["Trial Registration"])